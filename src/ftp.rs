// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! FTP and FTPS. Each connection to the server serves one piece at a time.

use std::net::SocketAddr;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use percent_encoding::percent_decode_str;
use suppaftp::tokio::{AsyncRustlsConnector, AsyncRustlsFtpStream, AsyncRustlsStream, TransferStream};
use suppaftp::types::FileType;
use suppaftp::{FtpError, Mode, Status};
use tokio::io::AsyncReadExt;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::ClientConfig;
use url::Url;

use crate::cli::{Config, redact};
use crate::net::{Dialer, host_of, port_of};
use crate::source::{Body, FetchError, RemoteInfo, Source};
use crate::tls;

type Stream = AsyncRustlsFtpStream;
/// Connections that finished cleanly and can be used again.
type Idle = Arc<Mutex<Vec<Stream>>>;

pub struct FtpSource {
    /// Without user name and password.
    url: Url,
    user: String,
    password: String,
    path: String,
    implicit: bool,
    explicit: bool,
    tls: Arc<ClientConfig>,
    dialer: Dialer,
    timeout: Duration,
    idle: Idle,
    /// Some login has worked, so a later refusal is about their number.
    logged_in: AtomicBool,
}

/// Percent-decodes, refusing anything that could end an FTP command early.
fn decode(text: &str, shown: &str) -> Result<String, FetchError> {
    let decoded = percent_decode_str(text).decode_utf8_lossy().into_owned();
    if decoded.chars().any(|c| matches!(c, '\r' | '\n' | '\0')) {
        return Err(FetchError::Fatal(format!("{shown}: URL contains line breaks")));
    }
    Ok(decoded)
}

fn code(status: Status) -> u32 {
    status.code()
}

/// What an FTP failure means for retrying.
fn ftp_error(shown: &str, error: FtpError) -> FetchError {
    let message = format!("{shown}: {}", error.to_string().trim());
    match error {
        FtpError::UnexpectedResponse(response) => match code(response.status) {
            421 => FetchError::Refused(message),
            400..=499 => FetchError::Retry(message),
            _ => FetchError::Fatal(message),
        },
        FtpError::SecureError(_) if message.to_ascii_lowercase().contains("certificate") => {
            FetchError::Fatal(format!("{message} (--check-certificates=false skips this check)"))
        }
        FtpError::SecureError(_) | FtpError::ConnectionError(_) | FtpError::BadResponse => FetchError::Retry(message),
        _ => FetchError::Fatal(message),
    }
}

impl FtpSource {
    pub fn new(config: &Config, mut url: Url) -> Result<FtpSource, FetchError> {
        let shown = redact(url.as_str());
        let user = match url.username() {
            "" => "anonymous".to_string(),
            user => decode(user, &shown)?,
        };
        let password = match url.password() {
            Some(password) => decode(password, &shown)?,
            None => "anonymous@".to_string(),
        };
        // Relative to the folder the login lands in.
        let path = decode(url.path().strip_prefix('/').unwrap_or(url.path()), &shown)?;
        let dialer = Dialer::new(config, &url);
        let _ = url.set_username("");
        let _ = url.set_password(None);
        let tls = tls::client_config(config.check_certificates)
            .map_err(|e| FetchError::Fatal(format!("cannot set up TLS: {e}")))?;
        Ok(FtpSource {
            implicit: url.scheme() == "ftps",
            explicit: url.scheme() == "ftp" && config.ftp_ssl,
            url,
            user,
            password,
            path,
            tls,
            dialer,
            timeout: config.timeout,
            idle: Idle::default(),
            logged_in: AtomicBool::new(false),
        })
    }

    fn shown(&self) -> String {
        redact(self.url.as_str())
    }

    async fn within<T>(&self, work: impl Future<Output = Result<T, FtpError>>) -> Result<T, FetchError> {
        match tokio::time::timeout(self.timeout, work).await {
            Err(_) => Err(FetchError::Retry(format!("{}: no answer in time", self.shown()))),
            Ok(result) => result.map_err(|e| ftp_error(&self.shown(), e)),
        }
    }

    async fn connect(&self) -> Result<Stream, FetchError> {
        let host = host_of(&self.url);
        let socket = self.dialer.dial(&host, port_of(&self.url)).await.map_err(|e| {
            let message = format!("{}: {e}", self.shown());
            match e.kind() {
                std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::InvalidInput => FetchError::Fatal(message),
                _ => FetchError::Retry(message),
            }
        })?;
        let ipv6 = host.contains(':') || (self.dialer.is_direct() && socket.peer_addr().is_ok_and(|a| a.is_ipv6()));
        let connector = || AsyncRustlsConnector::from(TlsConnector::from(self.tls.clone()));
        let stream = self
            .within(async {
                if self.implicit {
                    Stream::connect_secure_implicit_with_stream(socket, connector(), &host).await
                } else {
                    let plain = Stream::connect_with_stream(socket).await?;
                    if self.explicit { plain.into_secure(connector(), &host).await } else { Ok(plain) }
                }
            })
            .await?;

        // The data connection goes to the same host as the control connection.
        // The address the server names is often wrong behind NAT, and could
        // point anywhere.
        let (dialer, data_host) = (self.dialer.clone(), host.clone());
        let mut stream = stream.passive_stream_builder(move |named: SocketAddr| {
            let (dialer, host) = (dialer.clone(), data_host.clone());
            let dial = tokio::spawn(async move { dialer.dial(&host, named.port()).await });
            Box::pin(async move {
                dial.await
                    .map_err(|e| FtpError::ConnectionError(std::io::Error::other(e)))?
                    .map_err(FtpError::ConnectionError)
            })
        });
        if ipv6 {
            stream.set_mode(Mode::ExtendedPassive);
        }
        self.within(stream.login(self.user.as_str(), self.password.as_str())).await.map_err(|e| match e {
            // Many servers answer 530, not 421, when full.
            FetchError::Fatal(m) if m.contains("[530]") && self.logged_in.load(Ordering::Relaxed) => {
                FetchError::Refused(m)
            }
            e => e,
        })?;
        self.logged_in.store(true, Ordering::Relaxed);
        self.within(stream.transfer_type(FileType::Binary)).await?;
        Ok(stream)
    }

    /// The answer to a question the server may not support: `None` if it says
    /// so. Anything else wrong is an error, never taken as "no".
    async fn ask<T>(&self, question: impl Future<Output = Result<T, FtpError>>) -> Result<Option<T>, FetchError> {
        match self.within(question).await {
            Ok(answer) => Ok(Some(answer)),
            Err(FetchError::Fatal(m)) if ["[500]", "[502]", "[504]"].iter().any(|c| m.contains(c)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Size and modification time, as far as the server tells.
    async fn describe(&self, stream: &mut Stream) -> Result<(Option<u64>, Option<String>), FetchError> {
        let size = self.ask(stream.size(&self.path)).await?.map(|s| s as u64);
        let modified = match self.ask(stream.mdtm(&self.path)).await {
            // Some servers will not tell the time of a file they will send.
            Err(FetchError::Fatal(m)) if m.contains("[550]") => None,
            answer => answer?.map(|t| t.to_string()),
        };
        Ok((size, modified))
    }

    async fn check(&self, stream: &mut Stream, info: &RemoteInfo) -> Result<(), FetchError> {
        let (size, modified) = self.describe(stream).await?;
        if size != info.size || modified != info.validator {
            return Err(FetchError::Changed);
        }
        Ok(())
    }

    async fn idle_or_new(&self) -> Result<Stream, FetchError> {
        match self.take_idle() {
            Some(mut stream) => match self.within(stream.noop()).await {
                Ok(()) => Ok(stream),
                // Closed by the server since it was last used.
                Err(_) => self.connect().await,
            },
            None => self.connect().await,
        }
    }

    fn put_idle(&self, stream: Stream) {
        self.idle.lock().unwrap_or_else(|e| e.into_inner()).push(stream);
    }

    fn take_idle(&self) -> Option<Stream> {
        self.idle.lock().unwrap_or_else(|e| e.into_inner()).pop()
    }

    /// Starts sending the file from `start`.
    async fn retrieve(
        &self,
        mut stream: Stream,
        start: u64,
    ) -> Result<(Stream, TransferStream<AsyncRustlsStream>), FetchError> {
        self.within(stream.resume_transfer(start as usize)).await?;
        let data = self.within(stream.retr_as_stream(&self.path)).await?;
        Ok((stream, data))
    }
}

pub struct FtpBody {
    control: Option<Stream>,
    data: Option<TransferStream<AsyncRustlsStream>>,
    idle: Idle,
    buffer: BytesMut,
    timeout: Duration,
    shown: String,
    /// The piece runs to the end of the file, so the transfer ends by itself.
    to_end: bool,
}

impl Body for FtpBody {
    async fn done(mut self) {
        if self.to_end {
            // Read the end and the server's reply, which pools the connection.
            while let Ok(Some(_)) = self.chunk().await {}
            return;
        }
        let (Some(mut control), Some(data)) = (self.control.take(), self.data.take()) else {
            return;
        };
        // Stopping the transfer is far cheaper than logging in again. If the
        // server had already finished, a reply is left over; the check made
        // before reuse sees that and drops the connection.
        let limit = self.timeout.min(Duration::from_secs(5));
        if matches!(tokio::time::timeout(limit, control.abort(data)).await, Ok(Ok(()))) {
            self.idle.lock().unwrap_or_else(|e| e.into_inner()).push(control);
        }
    }

    async fn chunk(&mut self) -> Result<Option<Bytes>, FetchError> {
        let Some(data) = self.data.as_mut() else {
            return Ok(None);
        };
        self.buffer.reserve(64 << 10);
        let quiet = || FetchError::Retry(format!("{}: connection went quiet", self.shown));
        let read = tokio::time::timeout(self.timeout, data.read_buf(&mut self.buffer))
            .await
            .map_err(|_| quiet())?;
        match read {
            Ok(n) if n > 0 => return Ok(Some(self.buffer.split().freeze())),
            Ok(_) => {}
            // Some servers close TLS without saying goodbye. The reply below,
            // and the length, still show whether everything came.
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {}
            Err(e) => return Err(FetchError::Retry(format!("{}: connection broke: {e}", self.shown))),
        }
        let data = self.data.take().expect("present above");
        tokio::time::timeout(self.timeout, data.finish())
            .await
            .map_err(|_| quiet())?
            .map_err(|e| ftp_error(&self.shown, e))?;
        if let Some(control) = self.control.take() {
            self.idle.lock().unwrap_or_else(|e| e.into_inner()).push(control);
        }
        Ok(None)
    }
}

impl Source for FtpSource {
    type Body = FtpBody;

    /// Restarting means a new login, so ordered pieces are larger.
    fn ordered_piece(&self) -> u64 {
        16 << 20
    }

    async fn probe(&self) -> Result<RemoteInfo, FetchError> {
        // A connection that fails part way is dropped, never pooled: it may
        // still owe a reply.
        let mut stream = self.idle_or_new().await?;
        let (size, validator) = self.describe(&mut stream).await?;
        let resumable = size.is_some()
            && self.ask(stream.custom_command("REST 0", &[Status::RequestFilePending])).await?.is_some();
        self.put_idle(stream);
        Ok(RemoteInfo {
            url: self.url.clone(),
            origin_url: self.url.clone(),
            size,
            resumable,
            validator,
            disposition: None,
            checksum: None,
        })
    }

    async fn verify(&self, info: &RemoteInfo) -> Result<(), FetchError> {
        let mut stream = self.idle_or_new().await?;
        self.check(&mut stream, info).await?;
        self.put_idle(stream);
        Ok(())
    }

    async fn open(&self, info: &RemoteInfo, range: Option<Range<u64>>) -> Result<FtpBody, FetchError> {
        let to_end = range.as_ref().is_none_or(|r| Some(r.end) == info.size);
        let start = range.map_or(0, |r| r.start);
        let mut stream = self.idle_or_new().await?;
        self.check(&mut stream, info).await?;
        let (control, data) = self.retrieve(stream, start).await?;
        Ok(FtpBody {
            control: Some(control),
            data: Some(data),
            idle: self.idle.clone(),
            buffer: BytesMut::new(),
            timeout: self.timeout,
            shown: self.shown(),
            to_end,
        })
    }
}
