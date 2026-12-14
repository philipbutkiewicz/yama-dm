// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! TCP connections for FTP and SFTP, directly or through a proxy.
//! (HTTP has its own handling in `reqwest`.)

use std::io;
use std::time::Duration;

use percent_encoding::percent_decode_str;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_socks::tcp::Socks5Stream;
use url::Url;

use crate::cli::Config;

/// The port a URL means, including schemes the URL library does not know.
pub fn port_of(url: &Url) -> u16 {
    url.port_or_known_default().unwrap_or(match url.scheme() {
        "ftps" => 990,
        "sftp" => 22,
        _ => 0,
    })
}

/// The host of a URL without the brackets of an IPv6 address.
pub fn host_of(url: &Url) -> String {
    url.host_str().unwrap_or("").trim_start_matches('[').trim_end_matches(']').to_string()
}

#[derive(Clone)]
pub struct Dialer {
    proxy: Option<Url>,
    timeout: Duration,
}

/// The proxy named by the environment for `scheme`, unless `host` is exempt.
fn from_environment(scheme: &str, host: &str, var: impl Fn(&str) -> Option<String>) -> Option<Url> {
    let get = |name: &str| {
        var(name).or_else(|| var(&name.to_uppercase())).filter(|v| !v.is_empty())
    };
    let exempt = get("no_proxy").is_some_and(|list| {
        list.split(',').map(str::trim).filter(|e| !e.is_empty()).any(|entry| {
            let domain = entry.trim_start_matches('.');
            entry == "*" || host == domain || host.ends_with(&format!(".{domain}"))
        })
    });
    if exempt {
        return None;
    }
    let names: &[&str] = match scheme {
        "ftp" => &["ftp_proxy", "all_proxy"],
        "ftps" => &["ftps_proxy", "ftp_proxy", "all_proxy"],
        _ => &["all_proxy"],
    };
    let value = names.iter().find_map(|n| get(n))?;
    let value = if value.contains("://") { value } else { format!("http://{value}") };
    // One that cannot be used must fail, not be skipped for a direct connection.
    Url::parse(&value).or_else(|_| Url::parse("unreadable://proxy")).ok()
}

impl Dialer {
    pub fn new(config: &Config, url: &Url) -> Dialer {
        let proxy = config
            .proxy
            .clone()
            .or_else(|| from_environment(url.scheme(), &host_of(url), |n| std::env::var(n).ok()));
        Dialer { proxy, timeout: config.timeout }
    }

    pub fn is_direct(&self) -> bool {
        self.proxy.is_none()
    }

    /// Fails with `PermissionDenied` if the proxy refuses the credentials.
    pub async fn dial(&self, host: &str, port: u16) -> io::Result<TcpStream> {
        tokio::time::timeout(self.timeout, self.connect(host, port))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no answer in time"))?
    }

    async fn connect(&self, host: &str, port: u16) -> io::Result<TcpStream> {
        let Some(proxy) = &self.proxy else {
            return TcpStream::connect((host, port)).await;
        };
        if !matches!(proxy.scheme(), "http" | "socks5" | "socks5h") {
            let message = "unsupported proxy in the environment: use http://, socks5:// or socks5h://";
            return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
        }
        let at = (host_of(proxy), proxy.port_or_known_default().unwrap_or(1080));
        let decode = |s: &str| percent_decode_str(s).decode_utf8_lossy().into_owned();
        let auth = (!proxy.username().is_empty())
            .then(|| (decode(proxy.username()), decode(proxy.password().unwrap_or(""))));
        let at = (at.0.as_str(), at.1);
        match proxy.scheme() {
            "http" => tunnel(at, host, port, auth).await,
            scheme => {
                // socks5 looks the name up here; socks5h leaves it to the proxy.
                let looked_up;
                let target = if scheme == "socks5" {
                    looked_up = tokio::net::lookup_host((host, port))
                        .await?
                        .next()
                        .ok_or_else(|| io::Error::other("unknown host"))?;
                    (looked_up.ip().to_string(), port)
                } else {
                    (host.to_string(), port)
                };
                let target = (target.0.as_str(), target.1);
                let stream = match &auth {
                    Some((user, pass)) => Socks5Stream::connect_with_password(at, target, user, pass).await,
                    None => Socks5Stream::connect(at, target).await,
                };
                stream.map(Socks5Stream::into_inner).map_err(|e| {
                    let kind = match e {
                        tokio_socks::Error::PasswordAuthFailure(_) => io::ErrorKind::PermissionDenied,
                        _ => io::ErrorKind::Other,
                    };
                    io::Error::new(kind, format!("SOCKS proxy: {e}"))
                })
            }
        }
    }
}

/// An HTTP `CONNECT` tunnel.
async fn tunnel(proxy: (&str, u16), host: &str, port: u16, auth: Option<(String, String)>) -> io::Result<TcpStream> {
    let mut stream = TcpStream::connect(proxy).await?;
    let target = if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") };
    let mut request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n");
    if let Some((user, pass)) = auth {
        request.push_str(&format!("Proxy-Authorization: Basic {}\r\n", base64(format!("{user}:{pass}").as_bytes())));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await?;
    // Byte by byte, so nothing belonging to the tunnel is read.
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        if head.len() > 16 << 10 {
            return Err(io::Error::other("proxy sent an endless answer"));
        }
        head.push(stream.read_u8().await?);
    }
    let status = String::from_utf8_lossy(&head).split_whitespace().nth(1).unwrap_or("").to_string();
    match status.as_str() {
        "200" => Ok(stream),
        "407" => Err(io::Error::new(io::ErrorKind::PermissionDenied, "proxy refused the user name or password")),
        _ => Err(io::Error::other(format!("proxy answered {status} to CONNECT"))),
    }
}

fn base64(input: &[u8]) -> String {
    const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in input.chunks(3) {
        let mut b = [0u8; 3];
        b[..chunk.len()].copy_from_slice(chunk);
        let n = u32::from_be_bytes([0, b[0], b[1], b[2]]);
        for i in 0..4 {
            out.push(if i <= chunk.len() { TABLE[(n >> (18 - 6 * i)) as usize & 63] as char } else { '=' });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_from_the_environment() {
        let env = |name: &str| match name {
            "FTP_PROXY" => Some("p:8080".to_string()),
            "all_proxy" => Some("socks5h://s:1".to_string()),
            "no_proxy" => Some(".internal, exact.org".to_string()),
            _ => None,
        };
        let pick = |scheme: &str, host: &str| from_environment(scheme, host, env).map(|u| u.to_string());
        assert_eq!(pick("ftp", "h").as_deref(), Some("http://p:8080/"));
        assert_eq!(pick("sftp", "h").as_deref(), Some("socks5h://s:1"));
        assert_eq!(pick("ftp", "a.internal"), None);
        assert_eq!(pick("ftp", "exact.org"), None);
        assert!(pick("ftp", "notexact.org").is_some());
    }

    #[tokio::test]
    async fn an_unusable_proxy_is_not_bypassed() {
        let env = |name: &str| (name == "all_proxy").then(|| "socks4://p:1".to_string());
        let proxy = from_environment("ftp", "h", env);
        let dialer = Dialer { proxy, timeout: Duration::from_secs(1) };
        let error = dialer.dial("127.0.0.1", 1).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{error}");
    }

    #[test]
    fn ports_and_base64() {
        let port = |u: &str| port_of(&Url::parse(u).unwrap());
        assert_eq!((port("ftp://h/"), port("ftps://h/"), port("sftp://h/"), port("sftp://h:9/")), (21, 990, 22, 9));
        assert_eq!(base64(b"me:pw"), "bWU6cHc=");
    }
}
