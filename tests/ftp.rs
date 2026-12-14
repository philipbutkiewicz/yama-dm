// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

#[cfg(unix)]
use yama_dm::naming::{data_path, state_path};
#[cfg(unix)]
use yama_dm::state::State;
use common::ftp::{FtpBehavior, FtpServer, Tls};
use common::{Proxy, pseudo_random};

const LEN: usize = 6 << 20;

async fn server(b: FtpBehavior) -> FtpServer {
    FtpServer::start(pseudo_random(LEN), b).await
}

fn command(dir: &Path, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_yama-dm"));
    c.arg("-d").arg(dir).args(["--no-logo", "--timeout=10"]).args(args);
    c.stdout(Stdio::piped()).stderr(Stdio::piped());
    for v in ["ftp_proxy", "FTP_PROXY", "ftps_proxy", "FTPS_PROXY", "all_proxy", "ALL_PROXY", "no_proxy", "NO_PROXY"] {
        c.env_remove(v);
    }
    c
}

async fn run(mut c: Command) -> Output {
    tokio::task::spawn_blocking(move || c.output().unwrap()).await.unwrap()
}

fn said(o: &Output) -> String {
    format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

async fn downloads(b: FtpBehavior, args: &[&str]) -> FtpServer {
    let srv = server(b).await;
    let dir = tempfile::tempdir().unwrap();
    let url = srv.url();
    let o = run(command(dir.path(), &[args, &[url.as_str()]].concat())).await;
    assert_eq!(o.status.code(), Some(0), "{}\n{:?}", said(&o), srv.commands());
    assert!(std::fs::read(dir.path().join("file.bin")).unwrap() == pseudo_random(LEN), "content differs");
    srv
}

async fn fails(b: FtpBehavior, args: &[&str], path: &str) -> String {
    let srv = server(b).await;
    let dir = tempfile::tempdir().unwrap();
    let url = srv.url_for(path);
    let o = run(command(dir.path(), &[args, &[url.as_str()]].concat())).await;
    assert_eq!(o.status.code(), Some(1), "{}", said(&o));
    assert!(!dir.path().join(path).exists());
    said(&o)
}

#[tokio::test]
async fn segmented_over_ftp() {
    let srv = downloads(FtpBehavior::default(), &["-s4"]).await;
    let commands = srv.commands();
    assert!(commands.iter().any(|c| c.starts_with("REST ") && c != "REST 0"), "not segmented: {commands:?}");
    assert!(commands.contains(&"USER anonymous".to_string()));
}

#[tokio::test]
async fn without_rest_or_size() {
    downloads(FtpBehavior { no_rest: true, ..Default::default() }, &[]).await;
    downloads(FtpBehavior { no_size: true, ..Default::default() }, &[]).await;
}

#[tokio::test]
async fn cut_transfers_are_not_accepted() {
    downloads(FtpBehavior { truncate_first_n: 3, ..Default::default() }, &[]).await;
    // Size unknown: only the reply shows that the file is incomplete.
    downloads(FtpBehavior { truncate_first_n: 1, no_size: true, ..Default::default() }, &[]).await;
    let lying = FtpBehavior { truncate_first_n: 2, truncated_reply_is_success: true, ..Default::default() };
    downloads(lying, &[]).await;
}

#[tokio::test]
async fn server_that_allows_few_connections() {
    let delay = Some(Duration::from_millis(1));
    downloads(FtpBehavior { max_sessions: Some(3), delay_per_chunk: delay, ..Default::default() }, &[]).await;
}

#[tokio::test]
async fn login() {
    let login = Some(("me".to_string(), "p@ss w".to_string()));
    let srv = server(FtpBehavior { login: login.clone(), ..Default::default() }).await;
    let dir = tempfile::tempdir().unwrap();
    let url = srv.url().replace("ftp://", "ftp://me:p%40ss%20w@");
    let log = dir.path().join("log");
    let o = run(command(dir.path(), &["-l", log.to_str().unwrap(), &url])).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!(!std::fs::read_to_string(&log).unwrap().contains("p%40ss"));

    let url = srv.url().replace("ftp://", "ftp://me:hunter2@");
    let o = run(command(dir.path(), &["--overwrite=true", &url])).await;
    assert_eq!(o.status.code(), Some(1));
    assert!(!said(&o).contains("hunter2"), "{}", said(&o));
}

#[tokio::test]
async fn missing_file_and_injected_commands() {
    assert!(fails(FtpBehavior::default(), &[], "missing").await.contains("550"));
    let srv = server(FtpBehavior::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let o = run(command(dir.path(), &[&srv.url_for("a%0D%0ADELE%20x")])).await;
    assert_eq!(o.status.code(), Some(1), "{}", said(&o));
    assert!(!srv.commands().iter().any(|c| c.starts_with("DELE")), "{:?}", srv.commands());
}

#[tokio::test]
async fn explicit_and_implicit_tls() {
    let explicit = FtpBehavior { tls: Tls::Explicit, ..Default::default() };
    let srv = downloads(explicit.clone(), &["--ftp-ssl", "--check-certificates=false"]).await;
    assert!(srv.commands().contains(&"PROT P".to_string()));
    let implicit = FtpBehavior { tls: Tls::Implicit, ..Default::default() };
    downloads(implicit.clone(), &["--check-certificates=false"]).await;
    for (b, args) in [(explicit, vec!["--ftp-ssl"]), (implicit, vec![])] {
        let out = fails(b, &args, "file.bin").await;
        assert!(out.contains("--check-certificates=false"), "{out}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn stop_and_resume() {
    let slow = FtpBehavior { delay_per_chunk: Some(Duration::from_millis(20)), ..Default::default() };
    let srv = server(slow).await;
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("file.bin");
    let url = srv.url();
    let args = ["--memory-buffer-size=1MiB", url.as_str()];
    let child = command(dir.path(), &args).spawn().unwrap();
    for _ in 0..500 {
        if State::load(&state_path(&target)).is_ok_and(|s| s.done.covered() > 0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // SAFETY: signals the child just started.
    unsafe { libc::kill(child.id() as i32, libc::SIGINT) };
    let o = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap()).await.unwrap();
    assert_eq!(o.status.code(), Some(130), "{}", said(&o));
    assert!(data_path(&target).exists());

    let before = srv.bytes_sent();
    let o = run(command(dir.path(), &args)).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!(std::fs::read(&target).unwrap() == pseudo_random(LEN));
    assert!(srv.bytes_sent() - before < LEN as u64, "downloaded everything again");
}

#[tokio::test]
async fn through_proxies() {
    for (scheme, proxy) in [("http", Proxy::http(None).await), ("socks5h", Proxy::socks5(None).await)] {
        let flag = format!("--proxy={scheme}://{}", proxy.addr());
        downloads(FtpBehavior::default(), &[&flag, "-s2"]).await;
        // The control and the data connections both went through it.
        assert!(proxy.log().len() >= 2, "{scheme}: {:?}", proxy.log());
    }
    let proxy = Proxy::http(Some(("me", "pw"))).await;
    let flag = format!("--proxy=http://me:pw@{}", proxy.addr());
    downloads(FtpBehavior::default(), &[&flag]).await;

    let proxy = Proxy::socks5(None).await;
    let srv = server(FtpBehavior::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let mut c = command(dir.path(), &[&srv.url()]);
    c.env("ftp_proxy", format!("socks5://{}", proxy.addr()));
    assert_eq!(run(c).await.status.code(), Some(0));
    assert!(!proxy.log().is_empty());
}

#[tokio::test]
async fn file_that_changes_mid_download_is_not_spliced() {
    let b = FtpBehavior { changes: true, truncate_first_n: 1, ..Default::default() };
    let out = fails(b, &["-s1"], "file.bin").await;
    assert!(out.contains("changed"), "{out}");
}

#[cfg(unix)]
#[tokio::test]
async fn passing_trouble_does_not_throw_away_a_partial_download() {
    let slow = FtpBehavior { delay_per_chunk: Some(Duration::from_millis(20)), ..Default::default() };
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("file.bin");
    let first = server(slow).await;
    let child = command(dir.path(), &["-s1", "--memory-buffer-size=1MiB", &first.url()]).spawn().unwrap();
    for _ in 0..500 {
        if State::load(&state_path(&target)).is_ok_and(|s| s.done.covered() > 0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // SAFETY: signals the child just started.
    unsafe { libc::kill(child.id() as i32, libc::SIGINT) };
    tokio::task::spawn_blocking(move || child.wait_with_output().unwrap()).await.unwrap();
    let saved = State::load(&state_path(&target)).unwrap().done.covered();

    let srv = server(FtpBehavior { busy_rest_first_n: 1, ..Default::default() }).await;
    // Another port, so another URL: the modification time shows it is the
    // same file.
    let o = run(command(dir.path(), &["-s1", &srv.url()])).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!(std::fs::read(&target).unwrap() == pseudo_random(LEN));
    assert!(srv.bytes_sent() <= LEN as u64 - saved, "{} sent with {saved} on disk", srv.bytes_sent());
}

#[tokio::test]
async fn login_limit_answered_with_530() {
    let delay = Some(Duration::from_millis(1));
    downloads(FtpBehavior { max_logins: Some(2), delay_per_chunk: delay, ..Default::default() }, &["-s4"]).await;
}

// Drives written in order, as NTFS is, take too few pieces for this.
#[cfg(unix)]
#[tokio::test]
async fn a_new_piece_does_not_need_a_new_login() {
    let data = pseudo_random(32 << 20);
    let slow_first = Some(Duration::from_millis(5));
    for tls in [Tls::None, Tls::Explicit] {
        let srv = FtpServer::start(data.clone(), FtpBehavior { tls, slow_first, ..Default::default() }).await;
        let dir = tempfile::tempdir().unwrap();
        let mut args = vec!["-s4", "--check-certificates=false"];
        if tls == Tls::Explicit {
            args.push("--ftp-ssl");
        }
        let url = srv.url();
        args.push(&url);
        let o = run(command(dir.path(), &args)).await;
        assert_eq!(o.status.code(), Some(0), "{}", said(&o));
        assert!(std::fs::read(dir.path().join("file.bin")).unwrap() == data);
        let commands = srv.commands();
        let pieces = commands.iter().filter(|c| c.starts_with("RETR")).count();
        let logins = commands.iter().filter(|c| c.starts_with("USER")).count();
        assert!(pieces > 4, "no extra pieces to test with: {pieces}");
        assert!(logins <= 4, "{logins} logins for {pieces} pieces");
    }
}
