// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! An SFTP server that takes a password, either the plain way or only by
//! "keyboard-interactive". It serves one file from memory, under any name.
#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::Arc;

use russh::keys::load_secret_key;
use russh::server::{self, Auth, Msg, Response, Session};
use russh::{Channel, ChannelId};
use russh_sftp::protocol::{Attrs, Data, FileAttributes, Handle, OpenFlags, SftpHandle, SftpString, Status, StatusCode, Version};
use tokio::net::TcpListener;

pub const PASSWORD: &str = "pa ss";

pub struct PasswordServer {
    addr: std::net::SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for PasswordServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl PasswordServer {
    pub async fn start(data: Vec<u8>, interactive_only: bool) -> PasswordServer {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("host_key");
        let made = std::process::Command::new("/usr/bin/ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "", "-f"])
            .arg(&path)
            .status()
            .unwrap();
        assert!(made.success());
        let config = Arc::new(server::Config {
            keys: vec![load_secret_key(&path, None).unwrap()],
            auth_rejection_time: std::time::Duration::from_millis(1),
            auth_rejection_time_initial: Some(std::time::Duration::from_millis(1)),
            ..Default::default()
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let data = Arc::new(data);
        let task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let handler = Connection { data: data.clone(), interactive_only, channels: HashMap::new() };
                let config = config.clone();
                tokio::spawn(async move {
                    if let Ok(running) = server::run_stream(config, socket, handler).await {
                        let _ = running.await;
                    }
                });
            }
        });
        PasswordServer { addr, task }
    }

    pub fn url(&self, password: &str) -> String {
        format!("sftp://me:{}@{}/file.bin", password.replace(' ', "%20"), self.addr)
    }
}

struct Connection {
    data: Arc<Vec<u8>>,
    interactive_only: bool,
    channels: HashMap<ChannelId, Channel<Msg>>,
}

impl server::Handler for Connection {
    type Error = russh::Error;

    async fn auth_password(&mut self, user: &str, password: &str) -> Result<Auth, Self::Error> {
        let ok = !self.interactive_only && user == "me" && password == PASSWORD;
        Ok(if ok { Auth::Accept } else { Auth::reject() })
    }

    async fn auth_keyboard_interactive<'a>(
        &'a mut self,
        user: &str,
        _: &str,
        response: Option<Response<'a>>,
    ) -> Result<Auth, Self::Error> {
        let Some(mut response) = response else {
            return Ok(Auth::Partial {
                name: "login".into(),
                instructions: "".into(),
                prompts: vec![("Password: ".into(), false)].into(),
            });
        };
        let ok = user == "me" && response.next().is_some_and(|a| a == PASSWORD.as_bytes());
        Ok(if ok { Auth::Accept } else { Auth::reject() })
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: server::ChannelOpenHandle,
        _: &mut Session,
    ) -> Result<(), Self::Error> {
        self.channels.insert(channel.id(), channel);
        reply.accept().await;
        Ok(())
    }

    async fn subsystem_request(&mut self, id: ChannelId, name: &str, session: &mut Session) -> Result<(), Self::Error> {
        match self.channels.remove(&id) {
            Some(channel) if name == "sftp" => {
                session.channel_success(id)?;
                russh_sftp::server::run(channel.into_stream(), Files(self.data.clone())).await;
            }
            _ => session.channel_failure(id)?,
        }
        Ok(())
    }
}

struct Files(Arc<Vec<u8>>);

impl russh_sftp::server::Handler for Files {
    type Error = StatusCode;

    fn unimplemented(&self) -> StatusCode {
        StatusCode::OpUnsupported
    }

    async fn init(&mut self, _: u32, _: HashMap<String, String>) -> Result<Version, StatusCode> {
        Ok(Version::new())
    }

    async fn stat(&mut self, id: u32, _: SftpString) -> Result<Attrs, StatusCode> {
        let mut attrs = FileAttributes::empty();
        attrs.size = Some(self.0.len() as u64);
        attrs.permissions = Some(0o100644);
        attrs.mtime = Some(1);
        Ok(Attrs { id, attrs })
    }

    async fn open(&mut self, id: u32, _: SftpString, _: OpenFlags, _: FileAttributes) -> Result<Handle, StatusCode> {
        Ok(Handle { id, handle: SftpHandle::from(b"f".to_vec()) })
    }

    async fn read(&mut self, id: u32, _: SftpHandle, offset: u64, len: u32) -> Result<Data, StatusCode> {
        let start = (offset as usize).min(self.0.len());
        if start == self.0.len() {
            return Err(StatusCode::Eof);
        }
        let end = (start + len as usize).min(self.0.len());
        Ok(Data { id, data: self.0[start..end].to_vec() })
    }

    async fn close(&mut self, id: u32, _: SftpHandle) -> Result<Status, StatusCode> {
        Ok(Status { id, status_code: StatusCode::Ok, error_message: "".into(), language_tag: "".into() })
    }
}
