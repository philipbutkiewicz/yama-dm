// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! SFTP. Each connection serves one piece at a time, with many reads in flight
//! so that the round trip does not limit the speed.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{FuturesOrdered, StreamExt};
use percent_encoding::percent_decode_str;
use russh::client::{self, Handle, Handler, KeyboardInteractiveAuthResponse};
use russh::keys::agent::AgentIdentity;
use russh::keys::agent::client::AgentClient;
use russh::keys::known_hosts::{known_host_keys_path, learn_known_hosts_path};
use russh::keys::{
    HashAlg, PrivateKey, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate, check_known_hosts_path,
    load_public_key, load_secret_key, parse_public_key_base64,
};
use russh_sftp::client::RawSftpSession;
use russh_sftp::client::error::Error as SftpError;
use russh_sftp::protocol::{Data, FileAttributes, OpenFlags, SftpHandle, StatusCode};
use url::Url;

use crate::cli::{Config, redact};
use crate::net::{Dialer, host_of, port_of};
use crate::prompt;
use crate::source::{Body, FetchError, RemoteInfo, Source};
use crate::sys;

/// Bytes asked for at once; every server allows this much.
const READ: u64 = 32 << 10;
/// Reads in flight on one connection, 4 MiB in all.
const DEPTH: usize = 128;

/// The files `ssh` reads: the user's and the system's.
fn known_hosts_files() -> [PathBuf; 2] {
    [
        std::env::home_dir().unwrap_or_default().join(".ssh/known_hosts"),
        sys::system_known_hosts(),
    ]
}

/// A key marked `@revoked` is refused whatever host the line names.
fn is_revoked(files: &[PathBuf], key: &PublicKey) -> bool {
    files.iter().filter_map(|f| std::fs::read_to_string(f).ok()).any(|text| {
        text.lines().any(|line| {
            let mut words = line.split_whitespace();
            words.next() == Some("@revoked")
                && words
                    .nth(2)
                    .and_then(|k| parse_public_key_base64(k).ok())
                    .is_some_and(|k| k.key_data() == key.key_data())
        })
    })
}

#[derive(Debug)]
struct Refusal {
    /// Merely not on record, so the user may add it.
    unknown: bool,
    why: String,
}

impl Refusal {
    fn final_(why: String) -> Refusal {
        Refusal { unknown: false, why }
    }
}

/// Whether the server's key is one on record; if not, why.
fn judge_host_key(files: &[PathBuf], host: &str, port: u16, key: &PublicKey) -> Result<(), Refusal> {
    let fingerprint = key.fingerprint(HashAlg::Sha256);
    if is_revoked(files, key) {
        return Err(Refusal::final_(format!("the host key of {host}:{port} ({fingerprint}) is marked as revoked")));
    }
    let mut changed = None;
    for file in files {
        match check_known_hosts_path(host, port, key, file) {
            Ok(true) => return Ok(()),
            Ok(false) => {}
            Err(russh::keys::Error::KeyChanged { line }) => {
                changed.get_or_insert_with(|| {
                    format!(
                        "the host key of {host}:{port} has changed (now {fingerprint}, \
                         expected line {line} of {})",
                        file.display()
                    )
                });
            }
            Err(e) => {
                return Err(Refusal::final_(format!("cannot check the host key against {}: {e}", file.display())));
            }
        }
    }
    if let Some(why) = changed {
        return Err(Refusal::final_(why));
    }
    let why = format!(
        "the host key of {host}:{port} is not in {} (its fingerprint is {fingerprint}); \
         run yama-dm in a terminal to add it, or use --check-host-key=false",
        files.first().map(|f| f.display().to_string()).unwrap_or_default()
    );
    Err(Refusal { unknown: true, why })
}

/// Keys opened with a passphrase, and `None` for those given up on.
static UNLOCKED: Mutex<BTreeMap<PathBuf, Option<Arc<PrivateKey>>>> = Mutex::new(BTreeMap::new());
/// Hosts the user would not trust, so as not to ask twice.
static DECLINED: Mutex<Vec<(String, u16)>> = Mutex::new(Vec::new());
/// One question at a time, and answers are reused by those waiting.
static ASKING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn unlocked(path: &Path) -> Option<Option<Arc<PrivateKey>>> {
    UNLOCKED.lock().unwrap_or_else(|e| e.into_inner()).get(path).cloned()
}

/// Why a connection attempt stopped.
enum Stop {
    Failed(FetchError),
    UnknownHost(Box<PublicKey>, String),
    LockedKey(PathBuf),
}

impl From<FetchError> for Stop {
    fn from(e: FetchError) -> Stop {
        Stop::Failed(e)
    }
}

type Refused = Arc<Mutex<Option<(Refusal, Option<PublicKey>)>>>;

struct Verifier {
    host: String,
    port: u16,
    check: bool,
    known_hosts: [PathBuf; 2],
    /// Why the key was refused, and the key.
    refused: Refused,
}

impl Handler for Verifier {
    type Error = russh::Error;

    async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool, Self::Error> {
        if !self.check {
            return Ok(true);
        }
        let PublicKeyOrCertificate::PublicKey { key, .. } = key else {
            let refusal = Refusal::final_("host certificates are not supported".into());
            *self.refused.lock().unwrap_or_else(|e| e.into_inner()) = Some((refusal, None));
            return Ok(false);
        };
        match judge_host_key(&self.known_hosts, &self.host, self.port, key) {
            Ok(()) => Ok(true),
            Err(refusal) => {
                *self.refused.lock().unwrap_or_else(|e| e.into_inner()) = Some((refusal, Some(key.clone())));
                Ok(false)
            }
        }
    }
}

struct Session {
    sftp: RawSftpSession,
    /// The open file.
    file: SftpHandle,
    /// Dropping this would close the connection.
    _ssh: Handle<Verifier>,
}

type Idle = Arc<Mutex<Vec<Arc<Session>>>>;

pub struct SftpSource {
    /// Without user name and password.
    url: Url,
    user: String,
    password: Option<String>,
    path: String,
    private_key: Option<PathBuf>,
    check_host_key: bool,
    dialer: Dialer,
    timeout: Duration,
    idle: Idle,
}

/// `/a/b` is absolute; `/~/a` is relative to the home folder.
fn remote_path(url_path: &str) -> String {
    let decoded = percent_decode_str(url_path).decode_utf8_lossy().into_owned();
    match decoded.strip_prefix("/~/") {
        Some(relative) => relative.to_string(),
        None => decoded,
    }
}

impl SftpSource {
    pub fn new(config: &Config, mut url: Url) -> SftpSource {
        let decode = |s: &str| percent_decode_str(s).decode_utf8_lossy().into_owned();
        let user = match url.username() {
            "" => sys::user_name(),
            user => decode(user),
        };
        let password = url.password().map(decode);
        let dialer = Dialer::new(config, &url);
        let _ = url.set_username("");
        let _ = url.set_password(None);
        SftpSource {
            path: remote_path(url.path()),
            url,
            user,
            password,
            private_key: config.private_key.clone(),
            check_host_key: config.check_host_key,
            dialer,
            timeout: config.timeout,
            idle: Idle::default(),
        }
    }

    fn fatal(&self, what: impl std::fmt::Display) -> FetchError {
        FetchError::Fatal(format!("{}: {what}", redact(self.url.as_str())))
    }

    fn retry(&self, what: impl std::fmt::Display) -> FetchError {
        FetchError::Retry(format!("{}: {what}", redact(self.url.as_str())))
    }

    fn sftp_error(&self, error: SftpError) -> FetchError {
        match &error {
            SftpError::Status(s) => match s.status_code {
                StatusCode::NoSuchFile => self.fatal("no such file"),
                StatusCode::PermissionDenied => self.fatal("permission denied"),
                _ => self.fatal(&error),
            },
            _ => self.retry(error),
        }
    }

    /// "keyboard-interactive": some servers ask for the password only this way.
    async fn answer_prompts(&self, ssh: &mut Handle<Verifier>, password: &str) -> Result<bool, FetchError> {
        let mut reply = ssh
            .authenticate_keyboard_interactive_start(&self.user, None::<String>)
            .await
            .map_err(|e| self.retry(e))?;
        // A few rounds; a server may follow the password with an empty one.
        for _ in 0..3 {
            let answers = match reply {
                KeyboardInteractiveAuthResponse::Success => return Ok(true),
                KeyboardInteractiveAuthResponse::Failure { .. } => return Ok(false),
                KeyboardInteractiveAuthResponse::InfoRequest { prompts, .. } => {
                    // Two secrets mean something else is wanted too, such as a code.
                    if prompts.iter().filter(|p| !p.echo).count() > 1 {
                        return Ok(false);
                    }
                    prompts.iter().map(|p| if p.echo { String::new() } else { password.to_string() }).collect()
                }
            };
            reply = ssh.authenticate_keyboard_interactive_respond(answers).await.map_err(|e| self.retry(e))?;
        }
        Ok(false)
    }

    async fn login(&self, ssh: &mut Handle<Verifier>) -> Result<(), Stop> {
        if let Some(password) = &self.password {
            let result = ssh.authenticate_password(&self.user, password).await.map_err(|e| self.retry(e))?;
            if result.success() || self.answer_prompts(ssh, password).await? {
                return Ok(());
            }
            return Err(self.fatal("authentication failed: the password was refused").into());
        }
        let rsa_hash = ssh.best_supported_rsa_hash().await.map_err(|e| self.retry(e))?.flatten();
        if self.use_agent(ssh, rsa_hash).await {
            return Ok(());
        }
        let keys = match &self.private_key {
            Some(path) => vec![path.clone()],
            None => {
                let ssh_folder = std::env::home_dir().unwrap_or_default().join(".ssh");
                ["id_ed25519", "id_ecdsa", "id_rsa"].iter().map(|n| ssh_folder.join(n)).filter(|p| p.exists()).collect()
            }
        };
        if keys.is_empty() {
            let why = "no SSH key found; pass --private-key, use ssh-agent or give a password in the URL";
            return Err(self.fatal(why).into());
        }
        let mut locked = None;
        let mut unreadable = None;
        for path in &keys {
            let key = match unlocked(path) {
                Some(Some(key)) => key,
                Some(None) => continue,
                None => match load_secret_key(path, None) {
                    Ok(key) => Arc::new(key),
                    Err(russh::keys::Error::KeyIsEncrypted) => {
                        locked.get_or_insert_with(|| path.clone());
                        continue;
                    }
                    Err(e) => {
                        unreadable = Some(format!("cannot read key {} ({e})", path.display()));
                        continue;
                    }
                },
            };
            let key = PrivateKeyWithHashAlg::new(key, rsa_hash);
            let result = ssh.authenticate_publickey(&self.user, key).await.map_err(|e| self.retry(e))?;
            if result.success() {
                return Ok(());
            }
        }
        if let Some(path) = locked {
            return Err(Stop::LockedKey(path));
        }
        let why = unreadable.unwrap_or_else(|| "authentication failed: the server refused the key".into());
        Err(self.fatal(why).into())
    }

    /// Offers what `ssh-agent` holds; with `--private-key`, only that one.
    async fn use_agent(&self, ssh: &mut Handle<Verifier>, rsa_hash: Option<HashAlg>) -> bool {
        #[cfg(unix)]
        let found = AgentClient::connect_env().await;
        // The agent that comes with Windows' OpenSSH listens on a named pipe.
        #[cfg(windows)]
        let found = AgentClient::connect_named_pipe(
            std::env::var_os("SSH_AUTH_SOCK").unwrap_or_else(|| r"\\.\pipe\openssh-ssh-agent".into()),
        )
        .await;
        let Ok(mut agent) = found else {
            return false;
        };
        let Ok(identities) = agent.request_identities().await else {
            return false;
        };
        let wanted = self.private_key.as_ref().map(|path| {
            let mut public = path.clone().into_os_string();
            public.push(".pub");
            load_public_key(PathBuf::from(public)).ok()
        });
        for identity in identities {
            let AgentIdentity::PublicKey { key, .. } = identity else {
                continue;
            };
            if let Some(wanted) = &wanted
                && wanted.as_ref().is_none_or(|w| w.key_data() != key.key_data())
            {
                continue;
            }
            let hash = rsa_hash.filter(|_| key.algorithm().is_rsa());
            let result = ssh.authenticate_publickey_with(&self.user, key, hash, &mut agent).await;
            if result.is_ok_and(|r| r.success()) {
                return true;
            }
        }
        false
    }

    /// Asks whether to add a new server to `known_hosts`, as `ssh` does.
    async fn confirm_host(&self, key: PublicKey, why: String) -> Result<(), FetchError> {
        if !prompt::interactive() {
            return Err(self.fatal(why));
        }
        let (host, port) = (host_of(&self.url), port_of(&self.url));
        let _one = ASKING.lock().await;
        let files = known_hosts_files();
        if judge_host_key(&files, &host, port, &key).is_ok() {
            return Ok(());
        }
        let place = (host.clone(), port);
        let declined = || self.fatal("the host key was not accepted");
        if DECLINED.lock().unwrap_or_else(|e| e.into_inner()).contains(&place) {
            return Err(declined());
        }
        let question = format!(
            "The server {host}:{port} is not known yet.\n{} key fingerprint: {}\n\
             Trust it and add it to known_hosts? (yes/no) ",
            key.algorithm(),
            key.fingerprint(HashAlg::Sha256)
        );
        let answer = prompt::ask(question, false).await.map_err(|e| self.fatal(e))?;
        if !answer.trim().eq_ignore_ascii_case("yes") {
            DECLINED.lock().unwrap_or_else(|e| e.into_inner()).push(place);
            return Err(declined());
        }
        learn_known_hosts_path(&host, port, &key, &files[0])
            .map_err(|e| self.fatal(format!("cannot write {}: {e}", files[0].display())))
    }

    /// Asks for the passphrase of a key, three times at most.
    async fn unlock(&self, path: PathBuf) -> Result<(), FetchError> {
        let shown = path.display();
        if !prompt::interactive() {
            return Err(self.fatal(format!(
                "key {shown} needs a passphrase; add it to ssh-agent or run yama-dm in a terminal"
            )));
        }
        let _one = ASKING.lock().await;
        match unlocked(&path) {
            Some(Some(_)) => return Ok(()),
            Some(None) => return Err(self.fatal(format!("key {shown} was not unlocked"))),
            None => {}
        }
        let remember = |key| UNLOCKED.lock().unwrap_or_else(|e| e.into_inner()).insert(path.clone(), key);
        for _ in 0..3 {
            let question = format!("Enter passphrase for key {shown}: ");
            let passphrase = prompt::ask(question, true).await.map_err(|e| self.fatal(e))?;
            match load_secret_key(&path, Some(&passphrase)) {
                Ok(key) => {
                    remember(Some(Arc::new(key)));
                    return Ok(());
                }
                Err(_) if passphrase.is_empty() => break,
                Err(_) => {}
            }
        }
        remember(None);
        Err(self.fatal(format!("wrong passphrase for key {shown}")))
    }

    async fn connect(&self) -> Result<Arc<Session>, FetchError> {
        // After a question, a new connection: the server will not have waited,
        // and the time limit does not apply to the person answering.
        loop {
            match self.attempt().await {
                Ok(session) => return Ok(session),
                Err(Stop::Failed(e)) => return Err(e),
                Err(Stop::UnknownHost(key, why)) => self.confirm_host(*key, why).await?,
                Err(Stop::LockedKey(path)) => self.unlock(path).await?,
            }
        }
    }

    async fn attempt(&self) -> Result<Arc<Session>, Stop> {
        let (host, port) = (host_of(&self.url), port_of(&self.url));
        let socket = self.dialer.dial(&host, port).await.map_err(|e| match e.kind() {
            std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::InvalidInput => self.fatal(e),
            _ => self.retry(e),
        })?;
        let known_hosts = known_hosts_files();
        let mut config = client::Config { window_size: 16 << 20, maximum_packet_size: 65535, ..Default::default() };
        // Ask for the kind of host key that is on record, as ssh does.
        let recorded: Vec<_> = known_hosts
            .iter()
            .filter_map(|file| known_host_keys_path(&host, port, file).ok())
            .flatten()
            .collect();
        if !recorded.is_empty() {
            let mut preferred = config.preferred.key.to_vec();
            preferred.sort_by_key(|a| {
                !recorded.iter().any(|(_, k)| std::mem::discriminant(&k.algorithm()) == std::mem::discriminant(a))
            });
            config.preferred.key = Cow::Owned(preferred);
        }
        let refused = Arc::new(Mutex::new(None));
        let verifier =
            Verifier { host, port, check: self.check_host_key, known_hosts, refused: refused.clone() };
        let work = async {
            let mut ssh = match client::connect_stream(Arc::new(config), socket, verifier).await {
                Ok(ssh) => ssh,
                Err(e) => {
                    return Err(match refused.lock().unwrap_or_else(|e| e.into_inner()).take() {
                        Some((Refusal { unknown: true, why }, Some(key))) => Stop::UnknownHost(Box::new(key), why),
                        Some((refusal, _)) => self.fatal(refusal.why).into(),
                        // Servers drop connections when too many arrive at once.
                        None => FetchError::Refused(format!("{}: {e}", redact(self.url.as_str()))).into(),
                    });
                }
            };
            self.login(&mut ssh).await?;
            let channel = ssh.channel_open_session().await.map_err(|e| FetchError::Refused(e.to_string()))?;
            channel.request_subsystem(true, "sftp").await.map_err(|e| self.retry(e))?;
            let sftp = RawSftpSession::new(channel.into_stream());
            sftp.set_timeout(self.timeout.as_secs());
            sftp.init().await.map_err(|e| self.sftp_error(e))?;
            let attributes = self.stat(&sftp).await?;
            if attributes.is_dir() {
                return Err(self.fatal("is a folder, and only single files can be downloaded").into());
            }
            let file = sftp
                .open(self.path.as_str(), OpenFlags::READ, FileAttributes::empty())
                .await
                .map_err(|e| self.sftp_error(e))?
                .handle;
            Ok::<_, Stop>(Arc::new(Session { sftp, file, _ssh: ssh }))
        };
        tokio::time::timeout(self.timeout, work).await.map_err(|_| Stop::Failed(self.retry("no answer in time")))?
    }

    async fn stat(&self, sftp: &RawSftpSession) -> Result<FileAttributes, FetchError> {
        Ok(sftp.stat(self.path.as_str()).await.map_err(|e| self.sftp_error(e))?.attrs)
    }

    async fn check(&self, session: &Session, info: &RemoteInfo) -> Result<(), FetchError> {
        let attributes = self.stat(&session.sftp).await?;
        if attributes.size != info.size || attributes.mtime.map(|t| t.to_string()) != info.validator {
            return Err(FetchError::Changed);
        }
        Ok(())
    }

    fn put_idle(&self, session: Arc<Session>) {
        self.idle.lock().unwrap_or_else(|e| e.into_inner()).push(session);
    }

    async fn session(&self) -> Result<Arc<Session>, FetchError> {
        let idle = self.idle.lock().unwrap_or_else(|e| e.into_inner()).pop();
        match idle {
            Some(session) => Ok(session),
            None => self.connect().await,
        }
    }
}

type Read = BoxFuture<'static, (u64, Result<Data, SftpError>)>;

pub struct SftpBody {
    session: Arc<Session>,
    idle: Idle,
    /// Where the next request starts.
    ask: u64,
    /// Where the next returned byte belongs.
    at: u64,
    end: u64,
    reads: FuturesOrdered<Read>,
    healthy: bool,
    timeout: Duration,
    shown: String,
}

impl Drop for SftpBody {
    fn drop(&mut self) {
        if self.healthy {
            self.idle.lock().unwrap_or_else(|e| e.into_inner()).push(self.session.clone());
        }
    }
}

impl Body for SftpBody {
    async fn chunk(&mut self) -> Result<Option<Bytes>, FetchError> {
        while self.reads.len() < DEPTH && self.ask < self.end {
            let (offset, length) = (self.ask, READ.min(self.end - self.ask));
            let session = self.session.clone();
            self.reads.push_back(Box::pin(async move {
                (length, session.sftp.read(session.file.clone(), offset, length as u32).await)
            }));
            self.ask += length;
        }
        let next = tokio::time::timeout(self.timeout, self.reads.next()).await;
        let Ok(next) = next else {
            self.healthy = false;
            return Err(FetchError::Retry(format!("{}: connection went quiet", self.shown)));
        };
        let Some((wanted, result)) = next else {
            return Ok(None);
        };
        let data = match result {
            Ok(data) => data.data,
            Err(SftpError::Status(s)) if s.status_code == StatusCode::Eof => return Ok(None),
            Err(e) => {
                self.healthy = false;
                return Err(FetchError::Retry(format!("{}: {e}", self.shown)));
            }
        };
        if data.len() as u64 > wanted {
            self.healthy = false;
            return Err(FetchError::Fatal(format!("{}: server sent more than was asked for", self.shown)));
        }
        if data.is_empty() {
            return Ok(None);
        }
        self.at += data.len() as u64;
        // A short answer leaves a gap before the reads already under way.
        if (data.len() as u64) < wanted {
            self.reads = FuturesOrdered::new();
            self.ask = self.at;
        }
        Ok(Some(data.into()))
    }
}

impl Source for SftpSource {
    type Body = SftpBody;

    async fn probe(&self) -> Result<RemoteInfo, FetchError> {
        let session = self.session().await?;
        let attributes = self.stat(&session.sftp).await?;
        self.put_idle(session);
        Ok(RemoteInfo {
            url: self.url.clone(),
            origin_url: self.url.clone(),
            size: attributes.size,
            resumable: attributes.size.is_some(),
            validator: attributes.mtime.map(|t| t.to_string()),
            disposition: None,
            checksum: None,
        })
    }

    async fn verify(&self, info: &RemoteInfo) -> Result<(), FetchError> {
        let session = self.session().await?;
        self.check(&session, info).await?;
        self.put_idle(session);
        Ok(())
    }

    async fn open(&self, info: &RemoteInfo, range: Option<Range<u64>>) -> Result<SftpBody, FetchError> {
        let (start, end) = match range {
            Some(r) => (r.start, r.end),
            None => (0, info.size.unwrap_or(u64::MAX)),
        };
        let mut session = self.session().await?;
        match self.check(&session, info).await {
            Ok(()) => {}
            // A pooled connection may have been closed since.
            Err(FetchError::Retry(_)) => {
                session = self.connect().await?;
                self.check(&session, info).await?;
            }
            Err(e) => return Err(e),
        }
        Ok(SftpBody {
            session,
            idle: self.idle.clone(),
            ask: start,
            at: start,
            end,
            reads: FuturesOrdered::new(),
            healthy: true,
            timeout: self.timeout,
            shown: redact(self.url.as_str()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    fn public_key(dir: &std::path::Path, name: &str) -> (russh::keys::PublicKey, String) {
        let path = dir.join(name);
        let made = std::process::Command::new("/usr/bin/ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "", "-f"])
            .arg(&path)
            .status()
            .unwrap();
        assert!(made.success());
        let text = std::fs::read_to_string(path.with_extension("pub")).unwrap();
        let line: Vec<&str> = text.split_whitespace().take(2).collect();
        // Without the comment, as a server presents it.
        (parse_public_key_base64(line[1]).unwrap(), line.join(" "))
    }

    #[cfg(unix)]
    #[test]
    fn known_hosts_files() {
        let dir = tempfile::tempdir().unwrap();
        let (key, line) = public_key(dir.path(), "a");
        let (_, other) = public_key(dir.path(), "b");
        let (user, system) = (dir.path().join("user"), dir.path().join("system"));
        let files = [user.clone(), system.clone()];
        let verdict = |user_text: &str, system_text: &str| {
            std::fs::write(&user, user_text).unwrap();
            std::fs::write(&system, system_text).unwrap();
            judge_host_key(&files, "h", 22, &key)
        };
        assert!(verdict(&format!("h {line}\n"), "").is_ok());
        assert!(verdict("", &format!("h {line}\n")).is_ok(), "system file ignored");
        assert!(verdict(&format!("h {other}\n"), &format!("h {line}\n")).is_ok());
        assert!(verdict("", "").unwrap_err().why.contains("not in"));
        assert!(verdict("", &format!("h {other}\n")).unwrap_err().why.contains("changed"));
        for marked in [format!("@revoked * {line}\n"), format!("@revoked h {line}\n")] {
            let err = verdict(&format!("h {line}\n"), &marked).unwrap_err();
            assert!(err.why.contains("revoked") && !err.unknown, "{err:?}");
        }
        assert!(verdict(&format!("h {line}\n"), &format!("@revoked * {other}\n")).is_ok());
    }

    #[test]
    fn paths() {
        assert_eq!(remote_path("/srv/a%20b"), "/srv/a b");
        assert_eq!(remote_path("/~/a/b"), "a/b");
    }
}
