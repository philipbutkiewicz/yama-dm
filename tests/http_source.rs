// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

mod common;

use std::time::Duration;

use yama_dm::cli::config_from;
use yama_dm::http::{HttpSource, build_client};
use yama_dm::source::{Body, FetchError, RemoteInfo, Source};
use common::{Behavior, TestServer, pseudo_random};

const LEN: usize = 100_000;

fn source(url: &str) -> HttpSource {
    let cfg = config_from(["yama-dm".to_string(), url.to_string()], u64::MAX).unwrap();
    HttpSource::new(build_client(&cfg).unwrap(), cfg.urls[0].clone(), Duration::from_secs(5))
}

async fn server(b: Behavior) -> TestServer {
    TestServer::start(pseudo_random(LEN), b).await
}

async fn read(s: &HttpSource, info: &RemoteInfo, range: Option<std::ops::Range<u64>>) -> Result<Vec<u8>, FetchError> {
    let mut body = s.open(info, range).await?;
    let mut out = Vec::new();
    while let Some(chunk) = body.chunk().await? {
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

async fn open_error(b: Behavior) -> FetchError {
    let srv = server(b).await;
    let s = source(&srv.url());
    let info = s.probe().await.unwrap();
    read(&s, &info, Some(100..200)).await.unwrap_err()
}

#[tokio::test]
async fn probe_with_ranges() {
    let srv = server(Behavior { etag: Some("\"v1\"".into()), ..Default::default() }).await;
    let info = source(&srv.url()).probe().await.unwrap();
    assert_eq!((info.size, info.resumable, info.validator.as_deref()), (Some(LEN as u64), true, Some("\"v1\"")));
}

#[tokio::test]
async fn probe_without_ranges_or_length() {
    let srv = server(Behavior { no_ranges: true, ..Default::default() }).await;
    let info = source(&srv.url()).probe().await.unwrap();
    assert_eq!((info.size, info.resumable), (Some(LEN as u64), false));

    let srv = server(Behavior { no_ranges: true, no_length: true, ..Default::default() }).await;
    let s = source(&srv.url());
    let info = s.probe().await.unwrap();
    assert_eq!((info.size, info.resumable), (None, false));
    assert_eq!(read(&s, &info, None).await.unwrap().len(), LEN);
}

#[tokio::test]
async fn probe_empty_file() {
    let srv = TestServer::start(Vec::new(), Behavior::default()).await;
    let info = source(&srv.url()).probe().await.unwrap();
    assert_eq!(info.size, Some(0));
}

#[tokio::test]
async fn redirect_and_disposition() {
    let srv = server(Behavior {
        redirect: true,
        disposition: Some("attachment; filename=x.iso".into()),
        ..Default::default()
    })
    .await;
    let info = source(&srv.url()).probe().await.unwrap();
    assert_eq!(info.url.path(), "/file.bin");
    assert_eq!(info.disposition.as_deref(), Some("attachment; filename=x.iso"));
}

#[tokio::test]
async fn exact_range() {
    let srv = server(Behavior::default()).await;
    let s = source(&srv.url());
    let info = s.probe().await.unwrap();
    assert_eq!(read(&s, &info, Some(100..200)).await.unwrap(), pseudo_random(LEN)[100..200]);
}

#[tokio::test]
async fn credentials_from_url() {
    let srv = server(Behavior { basic_auth: Some(("me".into(), "p@ss".into())), ..Default::default() }).await;
    let url = srv.url().replace("http://", "http://me:p%40ss@");
    assert_eq!(source(&url).probe().await.unwrap().size, Some(LEN as u64));
    let wrong = srv.url().replace("http://", "http://me:hunter2@");
    let err = source(&wrong).probe().await.unwrap_err();
    assert!(matches!(err, FetchError::Fatal(_)));
    assert!(!err.to_string().contains("hunter2"), "{err}");
}

#[tokio::test]
async fn ignored_range_is_never_accepted() {
    let err = open_error(Behavior { ignore_range_after_probe: true, ..Default::default() }).await;
    assert!(matches!(err, FetchError::Fatal(_)), "{err}");
    let err = open_error(Behavior {
        ignore_range_after_probe: true,
        etag: Some("\"v1\"".into()),
        ..Default::default()
    })
    .await;
    assert!(matches!(err, FetchError::Changed), "{err}");
}

#[tokio::test]
async fn shifted_content_range_is_fatal() {
    let err = open_error(Behavior { wrong_content_range: true, ..Default::default() }).await;
    assert!(matches!(err, FetchError::Fatal(_)), "{err}");
}

#[tokio::test]
async fn statuses() {
    for (code, check) in [
        (503, (|e| matches!(e, FetchError::Refused(_))) as fn(&FetchError) -> bool),
        (429, |e| matches!(e, FetchError::Refused(_))),
        (404, |e| matches!(e, FetchError::Fatal(_))),
        (500, |e| matches!(e, FetchError::Retry(_))),
    ] {
        let err = open_error(Behavior { status_first_n: Some((code, 1)), ..Default::default() }).await;
        assert!(check(&err), "{code}: {err}");
    }
}

#[tokio::test]
async fn connection_refused_is_retried_without_leaking_password() {
    let err = source("http://me:hunter2@127.0.0.1:1/f").probe().await.unwrap_err();
    assert!(matches!(err, FetchError::Retry(_)), "{err}");
    assert!(!err.to_string().contains("hunter2"), "{err}");
}
