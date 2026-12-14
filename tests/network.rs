// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

mod common;

use std::process::{Command, Output};

use common::{Behavior, Proxy, TestServer, pseudo_random};

const LEN: usize = 2 << 20;
const PROXY_VARS: [&str; 8] =
    ["http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY", "no_proxy", "NO_PROXY"];

async fn yama(args: &[&str], env: &[(&str, String)]) -> (Output, Option<Vec<u8>>) {
    let dir = tempfile::tempdir().unwrap();
    let mut c = Command::new(env!("CARGO_BIN_EXE_yama-dm"));
    c.arg("-d").arg(dir.path()).args(["--max-tries=2"]).args(args);
    for v in PROXY_VARS {
        c.env_remove(v);
    }
    c.envs(env.iter().map(|(k, v)| (*k, v)));
    let out = tokio::task::spawn_blocking(move || c.output().unwrap()).await.unwrap();
    (out, std::fs::read(dir.path().join("file.bin")).ok())
}

fn assert_downloaded((out, file): (Output, Option<Vec<u8>>)) {
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(0), "{err}");
    assert!(file.unwrap() == pseudo_random(LEN));
}

async fn http() -> TestServer {
    TestServer::start(pseudo_random(LEN), Behavior::default()).await
}

async fn https() -> TestServer {
    TestServer::start_tls(pseudo_random(LEN), Behavior::default()).await
}

#[tokio::test]
async fn self_signed_certificate() {
    let srv = https().await;
    let (out, file) = yama(&[&srv.url()], &[]).await;
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(err.contains("--check-certificates=false"), "{err}");
    assert!(file.is_none());
    assert_downloaded(yama(&["--check-certificates=false", &srv.url()], &[]).await);
}

#[tokio::test]
async fn through_proxies() {
    let (plain, secure) = (http().await, https().await);
    for (scheme, proxy) in [("http", Proxy::http(None).await), ("socks5", Proxy::socks5(None).await), ("socks5h", Proxy::socks5(None).await)] {
        let flag = format!("--proxy={scheme}://{}", proxy.addr());
        for srv in [&plain, &secure] {
            let before = proxy.log().len();
            assert_downloaded(yama(&[&flag, "--check-certificates=false", &srv.url()], &[]).await);
            let seen = proxy.log()[before..].to_vec();
            assert!(!seen.is_empty(), "{scheme}: nothing went through the proxy");
            assert!(seen.iter().all(|l| l.contains(&srv.addr().to_string())), "{seen:?}");
        }
    }
}

#[tokio::test]
async fn proxy_passwords() {
    let srv = http().await;
    for (scheme, proxy) in [
        ("http", Proxy::http(Some(("me", "secret"))).await),
        ("socks5", Proxy::socks5(Some(("me", "secret"))).await),
    ] {
        let good = format!("--proxy={scheme}://me:secret@{}", proxy.addr());
        assert_downloaded(yama(&[&good, &srv.url()], &[]).await);
        let bad = format!("--proxy={scheme}://me:hunter2@{}", proxy.addr());
        let (out, _) = yama(&[&bad, &srv.url()], &[]).await;
        assert_eq!(out.status.code(), Some(1));
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(!said.contains("hunter2"), "{said}");
    }
}

#[tokio::test]
async fn proxy_from_environment() {
    let srv = http().await;
    let secure = https().await;
    let (env_proxy, flag_proxy) = (Proxy::http(None).await, Proxy::http(None).await);
    let env = [
        ("http_proxy", format!("http://{}", env_proxy.addr())),
        ("https_proxy", format!("http://{}", env_proxy.addr())),
    ];
    assert_downloaded(yama(&[&srv.url()], &env).await);
    assert!(!env_proxy.log().is_empty());
    let before = env_proxy.log().len();
    assert_downloaded(yama(&["--check-certificates=false", &secure.url()], &env).await);
    assert!(env_proxy.log()[before..].iter().any(|l| l.starts_with("CONNECT")));

    let before = env_proxy.log().len();
    let flag = format!("--proxy=http://{}", flag_proxy.addr());
    assert_downloaded(yama(&[&flag, &srv.url()], &env).await);
    assert_eq!(env_proxy.log().len(), before);
    assert!(!flag_proxy.log().is_empty());
}
