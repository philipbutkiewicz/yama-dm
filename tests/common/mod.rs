// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! A local HTTP server with switchable misbehaviour.
#![allow(dead_code)]

pub mod ftp;
#[cfg(unix)]
pub mod sshd;
#[cfg(unix)]
pub mod pty;
#[cfg(unix)]
pub mod ssh_password;

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Sleep;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;

#[derive(Clone, Default)]
pub struct Behavior {
    pub no_ranges: bool,
    pub no_length: bool,
    pub ignore_range_after_probe: bool,
    pub wrong_content_range: bool,
    pub truncate_first_n: usize,
    pub extra_bytes: usize,
    /// (status, how many data requests get it)
    pub status_first_n: Option<(u16, usize)>,
    pub max_connections: Option<usize>,
    pub redirect: bool,
    pub etag: Option<String>,
    pub disposition: Option<String>,
    pub delay_per_chunk: Option<Duration>,
    /// Delays the answer to requests for this path.
    pub slow_path: Option<(String, Duration)>,
    pub missing_path: Option<String>,
    pub basic_auth: Option<(String, String)>,
    /// A range answer covers at most this many bytes.
    pub capped_ranges: Option<usize>,
    /// Redirect to a signed link good for this many data requests.
    pub link_uses: Option<usize>,
}

#[derive(Default)]
struct Stats {
    requests: Mutex<Vec<(String, Option<String>)>>,
    active: AtomicUsize,
    peak: AtomicUsize,
    data_requests: AtomicUsize,
    sent: AtomicU64,
    links: AtomicUsize,
    link_used: Mutex<std::collections::HashMap<String, usize>>,
}

pub struct TestServer {
    addr: std::net::SocketAddr,
    scheme: &'static str,
    behavior: Behavior,
    stats: Arc<Stats>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub fn pseudo_random(len: usize) -> Vec<u8> {
    let mut x = 0x9e37_79b9_7f4a_7c15u64;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

impl TestServer {
    pub async fn start(data: Vec<u8>, behavior: Behavior) -> TestServer {
        Self::launch(data, behavior, None).await
    }

    /// HTTPS with a self-signed certificate.
    pub async fn start_tls(data: Vec<u8>, behavior: Behavior) -> TestServer {
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).unwrap();
        let key = PrivateKeyDer::try_from(cert.signing_key.serialize_der()).unwrap();
        let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.cert.der().clone()], key)
            .unwrap();
        Self::launch(data, behavior, Some(TlsAcceptor::from(Arc::new(config)))).await
    }

    async fn launch(data: Vec<u8>, behavior: Behavior, tls: Option<TlsAcceptor>) -> TestServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stats = Arc::new(Stats::default());
        let data = Bytes::from(data);
        let secure = tls.is_some();
        let (b, st) = (Arc::new(behavior.clone()), stats.clone());
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (data, b, st, tls) = (data.clone(), b.clone(), st.clone(), tls.clone());
                tokio::spawn(async move {
                    let service = service_fn(move |req| {
                        let (data, b, st) = (data.clone(), b.clone(), st.clone());
                        async move { Ok::<_, Infallible>(answer(req, data, b, st).await) }
                    });
                    let http = hyper::server::conn::http1::Builder::new();
                    match tls {
                        None => {
                            let _ = http.serve_connection(TokioIo::new(stream), service).await;
                        }
                        Some(tls) => {
                            if let Ok(stream) = tls.accept(stream).await {
                                let _ = http.serve_connection(TokioIo::new(stream), service).await;
                            }
                        }
                    }
                });
            }
        });
        let scheme = if secure { "https" } else { "http" };
        TestServer { addr, scheme, behavior, stats, task }
    }

    pub fn addr(&self) -> std::net::SocketAddr {
        self.addr
    }

    pub fn url(&self) -> String {
        let redirects = self.behavior.redirect || self.behavior.link_uses.is_some();
        let path = if redirects { "start" } else { "file.bin" };
        self.url_for(path)
    }

    pub fn url_for(&self, path: &str) -> String {
        format!("{}://{}/{path}", self.scheme, self.addr)
    }

    /// (path, Range header) of every request.
    pub fn requests(&self) -> Vec<(String, Option<String>)> {
        self.stats.requests.lock().unwrap().clone()
    }

    /// Most data responses in flight at once.
    pub fn peak_connections(&self) -> usize {
        self.stats.peak.load(SeqCst)
    }

    pub fn bytes_sent(&self) -> u64 {
        self.stats.sent.load(SeqCst)
    }
}

pub struct TestBody {
    data: Bytes,
    fail_after: Option<usize>,
    sent: usize,
    delay: Option<Duration>,
    sleep: Option<Pin<Box<Sleep>>>,
    exact: bool,
    stats: Option<Arc<Stats>>,
}

impl Drop for TestBody {
    fn drop(&mut self) {
        if let Some(s) = &self.stats {
            s.active.fetch_sub(1, SeqCst);
        }
    }
}

impl Body for TestBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if let Some(delay) = self.delay {
            let sleep = self.sleep.get_or_insert_with(|| Box::pin(tokio::time::sleep(delay)));
            if sleep.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.sleep = None;
        }
        if self.fail_after.is_some_and(|n| self.sent >= n) {
            return Poll::Ready(Some(Err(std::io::Error::other("cut"))));
        }
        if self.data.is_empty() {
            return Poll::Ready(None);
        }
        let n = self.data.len().min(16 << 10);
        let chunk = self.data.split_to(n);
        self.sent += n;
        if let Some(s) = &self.stats {
            s.sent.fetch_add(n as u64, SeqCst);
        }
        Poll::Ready(Some(Ok(Frame::data(chunk))))
    }

    fn size_hint(&self) -> SizeHint {
        if self.exact { SizeHint::with_exact(self.data.len() as u64) } else { SizeHint::default() }
    }
}

fn plain(data: Bytes) -> TestBody {
    TestBody { data, fail_after: None, sent: 0, delay: None, sleep: None, exact: true, stats: None }
}

fn status(code: u16) -> Response<TestBody> {
    Response::builder().status(code).body(plain(Bytes::new())).unwrap()
}

async fn answer(req: Request<Incoming>, data: Bytes, b: Arc<Behavior>, st: Arc<Stats>) -> Response<TestBody> {
    let path = req.uri().path().to_string();
    let header = |name: &str| req.headers().get(name).map(|v| v.to_str().unwrap().to_string());
    let range = header("range");
    st.requests.lock().unwrap().push((path.clone(), range.clone()));

    if let Some((user, pass)) = &b.basic_auth {
        let expected = format!("Basic {}", base64(format!("{user}:{pass}").as_bytes()));
        if header("authorization") != Some(expected) {
            return status(401);
        }
    }
    if let Some((slow, delay)) = &b.slow_path
        && path.ends_with(slow)
    {
        tokio::time::sleep(*delay).await;
    }
    if b.missing_path.as_ref().is_some_and(|m| path.ends_with(m)) {
        return status(404);
    }
    if b.redirect && path == "/start" {
        return Response::builder().status(302).header("location", "/file.bin").body(plain(Bytes::new())).unwrap();
    }

    let probe = range.as_deref() == Some("bytes=0-0");
    if let Some(uses) = b.link_uses {
        if path == "/start" {
            let link = st.links.fetch_add(1, SeqCst);
            let location = format!("/file.bin?token={link}");
            return Response::builder().status(302).header("location", location).body(plain(Bytes::new())).unwrap();
        }
        if !probe {
            let token = req.uri().query().unwrap_or("").to_string();
            let mut used = st.link_used.lock().unwrap();
            let count = used.entry(token).or_insert(0);
            *count += 1;
            if *count > uses {
                return status(403);
            }
        }
    }
    let number = if probe { 0 } else { st.data_requests.fetch_add(1, SeqCst) + 1 };
    if let Some((code, n)) = b.status_first_n
        && !probe
        && number <= n
    {
        return status(code);
    }
    let active = if probe { 0 } else { st.active.fetch_add(1, SeqCst) + 1 };
    if b.max_connections.is_some_and(|m| active > m) {
        st.active.fetch_sub(1, SeqCst);
        return status(503);
    }
    if !probe {
        st.peak.fetch_max(active, SeqCst);
    }

    let total = data.len();
    let if_range_fails = header("if-range").is_some_and(|v| Some(&v) != b.etag.as_ref());
    let wanted = range
        .filter(|_| !b.no_ranges && !if_range_fails && !(b.ignore_range_after_probe && !probe))
        .and_then(|r| {
            let (a, z) = r.strip_prefix("bytes=")?.split_once('-')?;
            let start: usize = a.parse().ok()?;
            let end = z.parse::<usize>().map_or(total, |z| (z + 1).min(total));
            let end = b.capped_ranges.map_or(end, |cap| end.min(start + cap));
            Some((start, end))
        });

    let mut response = Response::builder();
    if let Some(etag) = &b.etag {
        response = response.header("etag", etag);
    }
    if let Some(d) = &b.disposition {
        response = response.header("content-disposition", d);
    }
    let slice = match wanted {
        Some((start, end)) if start >= end => {
            response = response.status(416).header("content-range", format!("bytes */{total}"));
            Bytes::new()
        }
        Some((start, end)) => {
            let shift = usize::from(b.wrong_content_range && !probe);
            response = response
                .status(206)
                .header("content-range", format!("bytes {}-{}/{total}", start + shift, end - 1 + shift));
            data.slice(start..end)
        }
        None => data.clone(),
    };
    let mut body = plain(slice);
    if !probe {
        if b.extra_bytes > 0 {
            let mut longer = body.data.to_vec();
            longer.resize(longer.len() + b.extra_bytes, 0xee);
            body.data = longer.into();
        }
        if number <= b.truncate_first_n {
            body.fail_after = Some(body.data.len() / 2);
        }
        body.delay = b.delay_per_chunk;
        body.stats = Some(st.clone());
    }
    body.exact = !b.no_length;
    response.body(body).unwrap()
}

pub fn base64(input: &[u8]) -> String {
    const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in input.chunks(3) {
        let mut b = [0u8; 3];
        b[..chunk.len()].copy_from_slice(chunk);
        let n = u32::from_be_bytes([0, b[0], b[1], b[2]]);
        for i in 0..4 {
            out.push(if i <= chunk.len() { T[(n >> (18 - 6 * i)) as usize & 63] as char } else { '=' });
        }
    }
    out
}

/// An HTTP or SOCKS5 proxy that notes where it was asked to go.
pub struct Proxy {
    addr: std::net::SocketAddr,
    log: Arc<Mutex<Vec<String>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Proxy {
    pub async fn http(auth: Option<(&str, &str)>) -> Proxy {
        let expected = auth.map(|(u, p)| format!("Basic {}", base64(format!("{u}:{p}").as_bytes())));
        Self::launch(move |stream, log| {
            let expected = expected.clone();
            async move { http_proxy(stream, log, expected).await }
        })
        .await
    }

    /// A SOCKS5 proxy that passes data back slowly.
    pub async fn slow_socks5(pause: Duration) -> Proxy {
        Self::launch(move |stream, log| async move { socks_proxy(stream, log, None, Some(pause)).await }).await
    }

    pub async fn socks5(auth: Option<(&str, &str)>) -> Proxy {
        let expected = auth.map(|(u, p)| (u.to_string(), p.to_string()));
        Self::launch(move |stream, log| {
            let expected = expected.clone();
            async move { socks_proxy(stream, log, expected, None).await }
        })
        .await
    }

    async fn launch<F, Fut>(serve: F) -> Proxy
    where
        F: Fn(TcpStream, Arc<Mutex<Vec<String>>>) -> Fut + Send + 'static,
        Fut: Future<Output = std::io::Result<()>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let log = Arc::new(Mutex::new(Vec::new()));
        let shared = log.clone();
        let task = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(serve(stream, shared.clone()));
            }
        });
        Proxy { addr, log, task }
    }

    pub fn addr(&self) -> std::net::SocketAddr {
        self.addr
    }

    pub fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
}

async fn http_proxy(mut client: TcpStream, log: Arc<Mutex<Vec<String>>>, auth: Option<String>) -> std::io::Result<()> {
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(client.read_u8().await?);
    }
    let text = String::from_utf8_lossy(&head).into_owned();
    if let Some(expected) = auth {
        let ok = text.lines().any(|l| {
            l.split_once(": ").is_some_and(|(k, v)| k.eq_ignore_ascii_case("proxy-authorization") && v == expected)
        });
        if !ok {
            return client.write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\ncontent-length: 0\r\n\r\n").await;
        }
    }
    let mut words = text.split_whitespace();
    let (method, target) = (words.next().unwrap_or(""), words.next().unwrap_or(""));
    log.lock().unwrap().push(format!("{method} {target}"));
    let connect = method == "CONNECT";
    let host = if connect {
        target.to_string()
    } else {
        target.trim_start_matches("http://").split('/').next().unwrap_or("").to_string()
    };
    let mut server = TcpStream::connect(host).await?;
    if connect {
        client.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n").await?;
    } else {
        server.write_all(&head).await?;
    }
    tokio::io::copy_bidirectional(&mut client, &mut server).await?;
    Ok(())
}

async fn socks_proxy(
    mut client: TcpStream,
    log: Arc<Mutex<Vec<String>>>,
    auth: Option<(String, String)>,
    pause: Option<Duration>,
) -> std::io::Result<()> {
    async fn field(s: &mut TcpStream) -> std::io::Result<String> {
        let mut bytes = vec![0; s.read_u8().await? as usize];
        s.read_exact(&mut bytes).await?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    client.read_u8().await?;
    let mut methods = vec![0; client.read_u8().await? as usize];
    client.read_exact(&mut methods).await?;
    match auth {
        None => client.write_all(&[5, 0]).await?,
        Some((user, pass)) => {
            client.write_all(&[5, 2]).await?;
            client.read_u8().await?;
            let given = (field(&mut client).await?, field(&mut client).await?);
            if given != (user, pass) {
                return client.write_all(&[1, 1]).await;
            }
            client.write_all(&[1, 0]).await?;
        }
    }
    let mut request = [0; 4];
    client.read_exact(&mut request).await?;
    let host = match request[3] {
        1 => std::net::Ipv4Addr::from(client.read_u32().await?).to_string(),
        3 => field(&mut client).await?,
        other => return Err(std::io::Error::other(format!("address type {other}"))),
    };
    let target = format!("{host}:{}", client.read_u16().await?);
    log.lock().unwrap().push(format!("SOCKS {target}"));
    let mut server = TcpStream::connect(target).await?;
    client.write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0]).await?;
    let Some(pause) = pause else {
        tokio::io::copy_bidirectional(&mut client, &mut server).await?;
        return Ok(());
    };
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let up = tokio::spawn(async move { tokio::io::copy(&mut from_client, &mut to_server).await });
    let mut buffer = vec![0; 16 << 10];
    loop {
        let n = from_server.read(&mut buffer).await?;
        if n == 0 || to_client.write_all(&buffer[..n]).await.is_err() {
            break;
        }
        tokio::time::sleep(pause).await;
    }
    up.abort();
    Ok(())
}
