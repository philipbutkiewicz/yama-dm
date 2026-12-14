// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! A small FTP/FTPS server with switchable misbehaviour.
#![allow(dead_code)]

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;

#[derive(Clone, Copy, PartialEq, Default)]
pub enum Tls {
    #[default]
    None,
    Explicit,
    Implicit,
}

#[derive(Clone, Default)]
pub struct FtpBehavior {
    pub tls: Tls,
    pub no_rest: bool,
    pub no_size: bool,
    /// The first transfers stop half way; the reply says so (426) or not (226).
    pub truncate_first_n: usize,
    pub truncated_reply_is_success: bool,
    pub max_sessions: Option<usize>,
    pub login: Option<(String, String)>,
    pub delay_per_chunk: Option<Duration>,
    /// The file is replaced once the first transfer has been served.
    pub changes: bool,
    /// The first `REST 0` questions get "try later".
    pub busy_rest_first_n: usize,
    /// Only the first transfer is slowed, so the others take over its work.
    pub slow_first: Option<Duration>,
    /// Logins beyond this many are refused with 530.
    pub max_logins: Option<usize>,
}

#[derive(Default)]
struct Stats {
    commands: Mutex<Vec<String>>,
    sessions: AtomicUsize,
    transfers: AtomicUsize,
    sent: AtomicU64,
    rest_questions: AtomicUsize,
}

pub struct FtpServer {
    addr: std::net::SocketAddr,
    stats: Arc<Stats>,
    tls: Tls,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for FtpServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

fn acceptor() -> TlsAcceptor {
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).unwrap();
    let key = PrivateKeyDer::try_from(cert.signing_key.serialize_der()).unwrap();
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.cert.der().clone()], key)
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

impl FtpServer {
    pub async fn start(data: Vec<u8>, behavior: FtpBehavior) -> FtpServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stats = Arc::new(Stats::default());
        let (data, b, st, tls) = (Arc::new(data), Arc::new(behavior.clone()), stats.clone(), acceptor());
        let task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let (data, b, st, tls) = (data.clone(), b.clone(), st.clone(), tls.clone());
                tokio::spawn(async move {
                    let stream: Box<dyn Stream> = if b.tls == Tls::Implicit {
                        let Ok(s) = tls.accept(socket).await else { return };
                        Box::new(s)
                    } else {
                        Box::new(socket)
                    };
                    let number = st.sessions.fetch_add(1, SeqCst) + 1;
                    let _ = session(stream, number, data, b, &st, tls).await;
                    st.sessions.fetch_sub(1, SeqCst);
                });
            }
        });
        FtpServer { addr, stats, tls: behavior.tls, task }
    }

    pub fn addr(&self) -> std::net::SocketAddr {
        self.addr
    }

    pub fn url(&self) -> String {
        self.url_for("file.bin")
    }

    pub fn url_for(&self, path: &str) -> String {
        let scheme = if self.tls == Tls::Implicit { "ftps" } else { "ftp" };
        format!("{scheme}://{}/{path}", self.addr)
    }

    pub fn commands(&self) -> Vec<String> {
        self.stats.commands.lock().unwrap().clone()
    }

    pub fn bytes_sent(&self) -> u64 {
        self.stats.sent.load(SeqCst)
    }
}

async fn session(
    stream: Box<dyn Stream>,
    number: usize,
    data: Arc<Vec<u8>>,
    b: Arc<FtpBehavior>,
    st: &Stats,
    tls: TlsAcceptor,
) -> std::io::Result<()> {
    let mut control = BufReader::new(stream);
    macro_rules! say {
        ($($arg:tt)*) => {{
            control.get_mut().write_all(format!($($arg)*).as_bytes()).await?;
            control.get_mut().flush().await?;
        }};
    }
    if b.max_sessions.is_some_and(|m| number > m) {
        say!("421 Too many connections\r\n");
        return Ok(());
    }
    say!("220 ready\r\n");
    let (mut user, mut rest, mut protect) = (String::new(), 0usize, b.tls == Tls::Implicit);
    let mut passive: Option<TcpListener> = None;
    loop {
        let mut line = String::new();
        if control.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        let line = line.trim_end().to_string();
        st.commands.lock().unwrap().push(line.clone());
        let (command, argument) = line.split_once(' ').unwrap_or((&line, ""));
        let missing = argument.ends_with("missing");
        match command.to_ascii_uppercase().as_str() {
            "AUTH" if b.tls == Tls::Explicit => {
                say!("234 go\r\n");
                let Ok(secure) = tls.accept(control.into_inner()).await else { return Ok(()) };
                control = BufReader::new(Box::new(secure));
            }
            "PBSZ" => say!("200 ok\r\n"),
            "PROT" => {
                protect = argument == "P";
                say!("200 ok\r\n");
            }
            "USER" => {
                user = argument.to_string();
                say!("331 password\r\n");
            }
            "PASS" if b.max_logins.is_some_and(|m| number > m) => say!("530 too many users\r\n"),
            "PASS" => match &b.login {
                Some((u, p)) if (u.as_str(), p.as_str()) != (user.as_str(), argument) => say!("530 no\r\n"),
                _ => say!("230 in\r\n"),
            },
            "TYPE" => say!("200 ok\r\n"),
            "SIZE" if b.no_size => say!("502 not implemented\r\n"),
            "SIZE" if missing => say!("550 no such file\r\n"),
            "SIZE" => say!("213 {}\r\n", data.len()),
            "MDTM" if b.changes && st.transfers.load(SeqCst) > 0 => say!("213 20260202000000\r\n"),
            "MDTM" => say!("213 20260101000000\r\n"),
            "REST" if b.no_rest => say!("502 not implemented\r\n"),
            "REST" if argument == "0" && st.rest_questions.fetch_add(1, SeqCst) < b.busy_rest_first_n => {
                say!("450 try later\r\n");
            }
            "REST" => {
                rest = argument.parse().unwrap_or(0);
                say!("350 ok\r\n");
            }
            "PASV" | "EPSV" => {
                let listener = TcpListener::bind("127.0.0.1:0").await?;
                let port = listener.local_addr()?.port();
                passive = Some(listener);
                if command.eq_ignore_ascii_case("EPSV") {
                    say!("229 ok (|||{port}|)\r\n");
                } else {
                    // A wrong address, which the client has to ignore.
                    say!("227 ok (10,9,8,7,{},{})\r\n", port / 256, port % 256);
                }
            }
            "RETR" if missing => say!("550 no such file\r\n"),
            "RETR" => {
                let Some(listener) = passive.take() else {
                    say!("425 no data connection\r\n");
                    continue;
                };
                say!("150 sending\r\n");
                let (socket, _) = listener.accept().await?;
                let mut out: Box<dyn Stream> = if protect && b.tls != Tls::None {
                    let Ok(s) = tls.accept(socket).await else { return Ok(()) };
                    Box::new(s)
                } else {
                    Box::new(socket)
                };
                let start = std::mem::take(&mut rest).min(data.len());
                let number = st.transfers.fetch_add(1, SeqCst) + 1;
                let cut = number <= b.truncate_first_n;
                let changed: Vec<u8>;
                let body = if b.changes && number > 1 {
                    changed = data[start..].iter().map(|b| !b).collect();
                    &changed[..]
                } else {
                    &data[start..]
                };
                let body = if cut { &body[..body.len() / 2] } else { body };
                let mut whole = true;
                for chunk in body.chunks(16 << 10) {
                    if let Some(d) = b.delay_per_chunk.or(b.slow_first.filter(|_| number == 1)) {
                        tokio::time::sleep(d).await;
                    }
                    if out.write_all(chunk).await.is_err() {
                        whole = false;
                        break;
                    }
                    st.sent.fetch_add(chunk.len() as u64, SeqCst);
                }
                let _ = out.shutdown().await;
                drop(out);
                if !whole || (cut && !b.truncated_reply_is_success) {
                    say!("426 transfer cut\r\n");
                } else {
                    say!("226 done\r\n");
                }
            }
            "ABOR" => say!("226 aborted\r\n"),
            "NOOP" => say!("200 ok\r\n"),
            "QUIT" => {
                say!("221 bye\r\n");
                return Ok(());
            }
            _ => say!("502 not implemented\r\n"),
        }
    }
}
