// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! The system's OpenSSH server on a local port, with its own keys and nothing
//! from the user's `~/.ssh`.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

pub struct Sshd {
    pub port: u16,
    /// Stands in for the home folder: `.ssh/` holds the client's key and
    /// `known_hosts`; files to serve are under `files/`.
    pub home: tempfile::TempDir,
    server: Child,
}

impl Drop for Sshd {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}

/// Where this system keeps OpenSSH's file server.
fn sftp_server() -> &'static str {
    ["/usr/libexec/sftp-server", "/usr/lib/openssh/sftp-server", "/usr/lib/ssh/sftp-server"]
        .into_iter()
        .find(|p| Path::new(p).exists())
        .expect("OpenSSH's sftp-server is not installed")
}

fn keygen(path: &Path) {
    let status = Command::new("/usr/bin/ssh-keygen")
        .args(["-q", "-t", "ed25519", "-N", "", "-f"])
        .arg(path)
        .status()
        .unwrap();
    assert!(status.success());
}

impl Sshd {
    pub fn start() -> Sshd {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().to_path_buf();
        let ssh = root.join(".ssh");
        std::fs::create_dir_all(&ssh).unwrap();
        std::fs::create_dir_all(root.join("files")).unwrap();
        keygen(&root.join("host_key"));
        keygen(&ssh.join("id_ed25519"));
        std::fs::copy(ssh.join("id_ed25519.pub"), root.join("authorized_keys")).unwrap();
        // A free port; sshd takes it a moment later.
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let config = format!(
            "Port {port}\nListenAddress 127.0.0.1\nHostKey {0}/host_key\n\
             AuthorizedKeysFile {0}/authorized_keys\nPidFile {0}/pid\n\
             PasswordAuthentication no\nKbdInteractiveAuthentication no\nUsePAM no\n\
             StrictModes no\nPermitRootLogin yes\nMaxStartups 200\nMaxSessions 100\n\
             Subsystem sftp {1}\n",
            root.display(),
            sftp_server()
        );
        std::fs::write(root.join("sshd_config"), config).unwrap();
        let server = Command::new("/usr/sbin/sshd")
            .args(["-D", "-f"])
            .arg(root.join("sshd_config"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("sshd");
        let sshd = Sshd { port, home, server };
        for _ in 0..500 {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                sshd.trust(&std::fs::read_to_string(root.join("host_key.pub")).unwrap());
                return sshd;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("sshd did not start");
    }

    /// Replaces `known_hosts` with this public key for the server.
    pub fn trust(&self, public_key: &str) {
        let mut words = public_key.split_whitespace();
        let (kind, key) = (words.next().unwrap(), words.next().unwrap());
        let line = format!("[127.0.0.1]:{} {kind} {key}\n", self.port);
        std::fs::write(self.home.path().join(".ssh/known_hosts"), line).unwrap();
    }

    pub fn forget(&self) {
        std::fs::write(self.home.path().join(".ssh/known_hosts"), "").unwrap();
    }

    /// Makes a key pair and returns the private key's path.
    pub fn new_key(&self, name: &str) -> PathBuf {
        let path = self.home.path().join(name);
        keygen(&path);
        path
    }

    pub fn file(&self, name: &str, data: &[u8]) -> String {
        std::fs::write(self.home.path().join("files").join(name), data).unwrap();
        self.url(name)
    }

    pub fn url(&self, name: &str) -> String {
        let user = std::env::var("USER").unwrap();
        format!("sftp://{user}@127.0.0.1:{}{}/files/{name}", self.port, self.home.path().display())
    }
}

/// A private SSH agent.
pub struct Agent {
    pub socket: PathBuf,
    process: Child,
}

impl Drop for Agent {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Sshd {
    pub fn known_hosts(&self) -> String {
        std::fs::read_to_string(self.home.path().join(".ssh/known_hosts")).unwrap_or_default()
    }

    /// Puts a passphrase on the client's usual key.
    pub fn lock_key(&self, passphrase: &str) {
        let status = Command::new("/usr/bin/ssh-keygen")
            .args(["-q", "-p", "-P", "", "-N", passphrase, "-f"])
            .arg(self.home.path().join(".ssh/id_ed25519"))
            .stdout(Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
    }

    /// An agent holding the client's usual key. Call before locking it.
    pub fn agent(&self) -> Agent {
        let socket = self.home.path().join("agent");
        let process = Command::new("/usr/bin/ssh-agent")
            .args(["-D", "-a"])
            .arg(&socket)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("ssh-agent");
        let agent = Agent { socket, process };
        for _ in 0..500 {
            if agent.socket.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let added = Command::new("/usr/bin/ssh-add")
            .env("SSH_AUTH_SOCK", &agent.socket)
            .arg(self.home.path().join(".ssh/id_ed25519"))
            .stderr(Stdio::null())
            .status()
            .unwrap();
        assert!(added.success());
        agent
    }
}
