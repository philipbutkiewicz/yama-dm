// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use yama_dm::naming::state_path;
#[cfg(unix)]
use yama_dm::state::State;
use common::{Behavior, TestServer, pseudo_random};

const LEN: usize = 4 << 20;

async fn server(b: Behavior) -> TestServer {
    TestServer::start(pseudo_random(LEN), b).await
}

fn command(dir: &Path, args: &[String]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_yama-dm"));
    c.arg("-d").arg(dir).args(args).stdout(Stdio::piped()).stderr(Stdio::piped());
    for v in ["http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "all_proxy", "ALL_PROXY"] {
        c.env_remove(v);
    }
    c
}

async fn yama(dir: &Path, args: &[String]) -> Output {
    let mut c = command(dir, args);
    tokio::task::spawn_blocking(move || c.output().unwrap()).await.unwrap()
}

fn strings(args: &[&str]) -> Vec<String> {
    args.iter().map(|s| s.to_string()).collect()
}

fn read(dir: &Path, name: &str) -> Vec<u8> {
    std::fs::read(dir.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
}

fn said(o: &Output) -> String {
    format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

#[tokio::test]
async fn input_file() {
    let srv = server(Behavior::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let list = dir.path().join("list.txt");
    std::fs::write(&list, format!("# files\n{}\n\n{}\n", srv.url_for("a"), srv.url_for("b"))).unwrap();
    let out = dir.path().join("out");
    let o = yama(&out, &strings(&["-i", list.to_str().unwrap()])).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert_eq!(read(&out, "a"), pseudo_random(LEN));
    assert_eq!(read(&out, "b"), pseudo_random(LEN));
}

#[tokio::test]
async fn one_failure_does_not_stop_the_others() {
    let srv = server(Behavior { missing_path: Some("gone".into()), ..Default::default() }).await;
    let dir = tempfile::tempdir().unwrap();
    let o = yama(dir.path(), &[srv.url_for("a"), srv.url_for("gone"), srv.url_for("c")]).await;
    assert_eq!(o.status.code(), Some(1));
    assert!(said(&o).contains("404"), "{}", said(&o));
    assert_eq!(read(dir.path(), "a").len(), LEN);
    assert_eq!(read(dir.path(), "c").len(), LEN);
}

#[tokio::test]
async fn concurrent_downloads_are_limited() {
    let srv = server(Behavior { delay_per_chunk: Some(Duration::from_millis(1)), ..Default::default() }).await;
    let dir = tempfile::tempdir().unwrap();
    let mut args = strings(&["-j3", "-s1"]);
    args.extend((0..6).map(|i| srv.url_for(&format!("f{i}"))));
    let o = yama(dir.path(), &args).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!((2..=3).contains(&srv.peak_connections()), "{}", srv.peak_connections());
}

#[tokio::test]
async fn connections_per_server_are_shared() {
    let srv = server(Behavior { delay_per_chunk: Some(Duration::from_millis(1)), ..Default::default() }).await;
    let dir = tempfile::tempdir().unwrap();
    let mut args = strings(&["-x2", "-j3"]);
    args.extend((0..3).map(|i| srv.url_for(&format!("f{i}"))));
    let o = yama(dir.path(), &args).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert_eq!(srv.peak_connections(), 2);
}

#[tokio::test]
async fn same_names_are_numbered_in_list_order() {
    let first = TestServer::start(
        vec![1; 100],
        Behavior { slow_path: Some(("f".into(), Duration::from_millis(300))), ..Default::default() },
    )
    .await;
    let second = TestServer::start(vec![2; 200], Behavior::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let args = [vec!["-j2".to_string()], vec![first.url_for("f"), second.url_for("f")]].concat();
    for _ in 0..2 {
        let o = yama(dir.path(), &args).await;
        assert_eq!(o.status.code(), Some(0), "{}", said(&o));
        assert_eq!(read(dir.path(), "f"), vec![1; 100]);
        assert_eq!(read(dir.path(), "f.1"), vec![2; 200]);
    }
}

#[cfg(unix)]
#[tokio::test]
async fn ctrl_c_saves_and_exits_130() {
    let srv = server(Behavior { delay_per_chunk: Some(Duration::from_millis(40)), ..Default::default() }).await;
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("file.bin");
    let args = [strings(&["--memory-buffer-size=1MiB"]), vec![srv.url()]].concat();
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
    let saved = State::load(&state_path(&target)).unwrap().done.covered();
    assert!(saved > 0 && saved < LEN as u64, "{saved}");

    let o = yama(dir.path(), &args).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert_eq!(read(dir.path(), "file.bin"), pseudo_random(LEN));
}

#[tokio::test]
async fn password_is_never_shown_or_saved() {
    let srv = server(Behavior {
        basic_auth: Some(("me".into(), "hunter2".into())),
        status_first_n: Some((500, 1000)),
        ..Default::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let url = srv.url().replace("http://", "http://me:hunter2@");
    let o = yama(dir.path(), &[strings(&["--max-tries=1"]), vec![url]].concat()).await;
    assert_eq!(o.status.code(), Some(1));
    assert!(!said(&o).contains("hunter2"), "{}", said(&o));
    let state = std::fs::read_to_string(state_path(&dir.path().join("file.bin"))).unwrap();
    assert!(!state.contains("hunter2"), "{state}");
}

#[tokio::test]
async fn banner_can_be_skipped() {
    let srv = server(Behavior::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let banner = concat!("yama-dm v", env!("CARGO_PKG_VERSION"));
    let o = yama(dir.path(), &[srv.url_for("a")]).await;
    assert!(said(&o).contains(banner), "{}", said(&o));
    for flag in ["--no-logo", "-q"] {
        let o = yama(dir.path(), &[flag.to_string(), srv.url_for("b")]).await;
        assert!(!said(&o).contains(banner), "{flag}: {}", said(&o));
    }
}

#[tokio::test]
async fn log_records_what_happened_without_secrets() {
    let srv = server(Behavior {
        basic_auth: Some(("me".into(), "hunter2".into())),
        missing_path: Some("gone".into()),
        ..Default::default()
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("logs/run.log");
    let base = format!("http://me:hunter2@{}", srv.addr());
    let args = [
        strings(&["-l", log.to_str().unwrap()]),
        vec![format!("{base}/a?token=SECRET"), format!("{base}/gone")],
    ]
    .concat();
    yama(dir.path(), &args).await;
    yama(dir.path(), &args).await;
    let text = std::fs::read_to_string(&log).unwrap();
    for wanted in ["started", "/a", "done", "404", "already downloaded", "finished"] {
        assert!(text.contains(wanted), "no {wanted} in:\n{text}");
    }
    assert_eq!(text.matches("started").count(), 2, "not appended:\n{text}");
    assert!(!text.contains("hunter2") && !text.contains("SECRET"), "{text}");
    assert!(text.lines().all(|l| l.starts_with("20") && l.as_bytes()[10] == b' '), "{text}");
}
