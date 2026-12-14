// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! HTTP and HTTPS.

use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use percent_encoding::percent_decode_str;
use reqwest::{Client, Response, StatusCode, header};
use url::Url;

use crate::cli::{Config, redact};
use crate::source::{Body, FetchError, RemoteInfo, Source};

pub fn build_client(cfg: &Config) -> Result<Client, FetchError> {
    let mut builder = Client::builder()
        .user_agent(concat!("yama-dm/", env!("CARGO_PKG_VERSION")))
        // One TCP connection per segment.
        .http1_only()
        .referer(false)
        .connect_timeout(cfg.timeout)
        .tls_danger_accept_invalid_certs(!cfg.check_certificates);
    if let Some(proxy) = &cfg.proxy {
        let proxy = reqwest::Proxy::all(proxy.as_str())
            .map_err(|e| FetchError::Fatal(format!("bad proxy: {}", e.without_url())))?;
        builder = builder.proxy(proxy);
    }
    builder
        .build()
        .map_err(|e| FetchError::Fatal(format!("cannot set up HTTP: {e}")))
}

pub struct HttpSource {
    client: Client,
    /// Without user name and password.
    url: Url,
    auth: Option<(String, String)>,
    timeout: Duration,
}

impl HttpSource {
    pub fn new(client: Client, mut url: Url, timeout: Duration) -> HttpSource {
        let decode = |s: &str| percent_decode_str(s).decode_utf8_lossy().into_owned();
        let auth = (!url.username().is_empty() || url.password().is_some())
            .then(|| (decode(url.username()), decode(url.password().unwrap_or(""))));
        // Both only fail for URLs that cannot carry credentials.
        let _ = url.set_username("");
        let _ = url.set_password(None);
        HttpSource { client, url, auth, timeout }
    }

    async fn get(&self, url: &Url, range: Option<&str>, if_range: Option<&str>) -> Result<Response, FetchError> {
        let mut request = self.client.get(url.clone()).header(header::ACCEPT_ENCODING, "identity");
        if let Some(range) = range {
            request = request.header(header::RANGE, range);
        }
        if let Some(validator) = if_range {
            request = request.header(header::IF_RANGE, validator);
        }
        // Credentials never follow a redirect to another server.
        if let Some((user, pass)) = &self.auth
            && url.origin() == self.url.origin()
        {
            request = request.basic_auth(user, Some(pass));
        }
        let shown = redact(url.as_str());
        match tokio::time::timeout(self.timeout, request.send()).await {
            Err(_) => Err(FetchError::Retry(format!("{shown}: no answer in time"))),
            Ok(Err(e)) => Err(transport_error(&shown, e)),
            Ok(Ok(response)) => Ok(response),
        }
    }
}

fn transport_error(shown: &str, e: reqwest::Error) -> FetchError {
    let fatal = e.is_builder() || e.is_redirect();
    let e = e.without_url();
    let mut message = format!("{shown}: {e}");
    let mut cause = std::error::Error::source(&e);
    while let Some(c) = cause {
        message = format!("{message}: {c}");
        cause = c.source();
    }
    if message.to_ascii_lowercase().contains("certificate") {
        return FetchError::Fatal(format!(
            "{message} (--check-certificates=false skips this check)"
        ));
    }
    if fatal { FetchError::Fatal(message) } else { FetchError::Retry(message) }
}

fn status_error(shown: &str, status: StatusCode) -> FetchError {
    let message = format!("{shown}: server answered {status}");
    match status.as_u16() {
        429 | 503 => FetchError::Refused(message),
        408 | 500..=599 => FetchError::Retry(message),
        _ => FetchError::Fatal(message),
    }
}

fn text(response: &Response, name: header::HeaderName) -> Option<String> {
    let value = response.headers().get(name)?;
    Some(String::from_utf8_lossy(value.as_bytes()).into_owned())
}

/// `bytes 0-9/100` as the bytes carried (0..10) and the total.
fn content_range(response: &Response) -> (Option<Range<u64>>, Option<u64>) {
    let Some(value) = text(response, header::CONTENT_RANGE) else {
        return (None, None);
    };
    let Some((range, total)) = value.trim_start_matches("bytes").trim().split_once('/') else {
        return (None, None);
    };
    let carried = range.split_once('-').and_then(|(a, b)| {
        let (start, last) = (a.parse::<u64>().ok()?, b.parse::<u64>().ok()?);
        (last >= start).then(|| start..last.saturating_add(1))
    });
    (carried, total.parse().ok())
}

pub struct HttpBody {
    response: Response,
    promised: Option<u64>,
    timeout: Duration,
}

impl Body for HttpBody {
    fn promised(&self) -> Option<u64> {
        self.promised
    }

    async fn chunk(&mut self) -> Result<Option<Bytes>, FetchError> {
        match tokio::time::timeout(self.timeout, self.response.chunk()).await {
            Err(_) => Err(FetchError::Retry("connection went quiet".into())),
            Ok(Err(e)) => Err(FetchError::Retry(format!("connection broke: {}", e.without_url()))),
            Ok(Ok(chunk)) => Ok(chunk),
        }
    }
}

impl Source for HttpSource {
    type Body = HttpBody;

    async fn probe(&self) -> Result<RemoteInfo, FetchError> {
        let response = self.get(&self.url, Some("bytes=0-0"), None).await?;
        let status = response.status();
        let (size, resumable) = match status {
            StatusCode::PARTIAL_CONTENT => {
                let total = content_range(&response).1;
                (total, total.is_some())
            }
            StatusCode::OK => (response.content_length(), false),
            // Nothing to send from an empty file.
            StatusCode::RANGE_NOT_SATISFIABLE if content_range(&response).1 == Some(0) => (Some(0), false),
            _ => return Err(status_error(&redact(self.url.as_str()), status)),
        };
        let validator = text(&response, header::ETAG)
            .filter(|tag| !tag.starts_with("W/"))
            .or_else(|| text(&response, header::LAST_MODIFIED));
        Ok(RemoteInfo {
            url: response.url().clone(),
            origin_url: self.url.clone(),
            size,
            resumable,
            validator,
            disposition: text(&response, header::CONTENT_DISPOSITION),
            checksum: None,
        })
    }

    async fn open(&self, info: &RemoteInfo, range: Option<Range<u64>>) -> Result<HttpBody, FetchError> {
        let shown = redact(info.url.as_str());
        let header = range.as_ref().map(|r| format!("bytes={}-{}", r.start, r.end.saturating_sub(1)));
        let validator = range.as_ref().and(info.validator.as_deref());
        let response = self.get(&info.url, header.as_deref(), validator).await?;
        let status = response.status();
        if matches!(status.as_u16(), 401 | 403 | 410) && info.url != self.url {
            return Err(FetchError::Expired(format!("{shown}: server answered {status}")));
        }
        let mut promised = None;
        match (&range, status) {
            (None, StatusCode::OK) => {}
            (Some(wanted), StatusCode::PARTIAL_CONTENT) => {
                let (carried, total) = content_range(&response);
                if total.is_some() && total != info.size {
                    return Err(FetchError::Changed);
                }
                promised = carried.as_ref().map(|c| c.end - c.start);
                if carried.map(|c| c.start) != Some(wanted.start) {
                    return Err(FetchError::Fatal(format!("{shown}: server sent the wrong range")));
                }
            }
            // With If-Range, a whole file means ours is out of date.
            (Some(_), StatusCode::OK) if validator.is_some() => return Err(FetchError::Changed),
            (Some(_), StatusCode::OK) => {
                return Err(FetchError::Fatal(format!("{shown}: server ignored the requested range")));
            }
            (Some(_), StatusCode::RANGE_NOT_SATISFIABLE) => return Err(FetchError::Changed),
            _ => return Err(status_error(&shown, status)),
        }
        Ok(HttpBody { response, promised, timeout: self.timeout })
    }
}
