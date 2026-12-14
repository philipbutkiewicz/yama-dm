// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use yama_dm::buffer::BufferPool;
use yama_dm::cli::config_from;
use yama_dm::download::{Ctx, DownloadError, Outcome, Progress, ServerLimits, download, probe, server_key};
use yama_dm::http::{HttpSource, build_client};
use yama_dm::naming::{data_path, state_path};
use yama_dm::state::State;
use common::{Behavior, TestServer, pseudo_random};
use tokio_util::sync::CancellationToken;

const LEN: usize = 16 << 20;

fn data() -> Vec<u8> {
    pseudo_random(LEN)
}

async fn server(b: Behavior) -> TestServer {
    TestServer::start(data(), b).await
}

fn slow() -> Behavior {
    Behavior { delay_per_chunk: Some(Duration::from_millis(5)), ..Default::default() }
}

struct Run {
    cancel: CancellationToken,
    progress: Arc<Progress>,
    handle: tokio::task::JoinHandle<Result<Outcome, DownloadError>>,
}

fn start(url: &str, target: &Path, args: &[&str]) -> Run {
    let mut all = vec!["yama-dm", "--memory-buffer-size=1MiB"];
    all.extend(args);
    all.push(url);
    let config = Arc::new(config_from(all.into_iter().map(String::from), u64::MAX).unwrap());
    let cancel = CancellationToken::new();
    let progress = Arc::new(Progress::default());
    let ctx = Ctx {
        pool: BufferPool::new(config.buffer_size, config.buffer_count),
        limits: Arc::new(ServerLimits::new(config.per_server)),
        cancel: cancel.clone(),
        config: config.clone(),
    };
    let source = Arc::new(HttpSource::new(build_client(&config).unwrap(), config.urls[0].clone(), config.timeout));
    let (target, p) = (target.to_path_buf(), progress.clone());
    let key = server_key(&config.urls[0]);
    let handle = tokio::spawn(async move {
        let info = probe(source.as_ref(), &key, &ctx).await?;
        download(source, info, target, ctx, p).await
    });
    Run { cancel, progress, handle }
}

async fn run(url: &str, target: &Path, args: &[&str]) -> Result<Outcome, DownloadError> {
    tokio::time::timeout(Duration::from_secs(60), start(url, target, args).handle)
        .await
        .expect("timed out")
        .unwrap()
}

fn temp() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("file.bin");
    (dir, target)
}

fn assert_complete(target: &Path) {
    assert!(std::fs::read(target).unwrap() == data(), "content differs");
    assert!(!data_path(target).exists() && !state_path(target).exists());
}

async fn downloads_intact(behavior: Behavior, args: &[&str]) {
    let srv = server(behavior).await;
    let (_dir, target) = temp();
    assert_eq!(run(&srv.url(), &target, args).await.unwrap(), Outcome::Done);
    assert_complete(&target);
}

/// Starts a slow download and cancels it part way.
async fn interrupted(target: &Path, behavior: Behavior) {
    let srv = server(behavior).await;
    let r = start(&srv.url(), target, &[]);
    while r.progress.received().covered() < 4 << 20 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    r.cancel.cancel();
    assert_eq!(r.handle.await.unwrap().unwrap(), Outcome::Interrupted);
}

#[tokio::test]
async fn plain() {
    downloads_intact(Behavior::default(), &[]).await;
}

#[tokio::test]
async fn one_segment_and_many() {
    downloads_intact(Behavior::default(), &["-s1", "--memory-buffer-max-count=1"]).await;
    downloads_intact(Behavior::default(), &["-s64", "--file-allocation=zeros"]).await;
}

#[tokio::test]
async fn without_ranges_or_length_and_redirected() {
    downloads_intact(Behavior { no_ranges: true, ..Default::default() }, &[]).await;
    downloads_intact(Behavior { no_ranges: true, no_length: true, ..Default::default() }, &[]).await;
    downloads_intact(Behavior { redirect: true, ..Default::default() }, &[]).await;
}

#[tokio::test]
async fn short_and_long_bodies() {
    downloads_intact(Behavior { truncate_first_n: 3, ..Default::default() }, &[]).await;
    downloads_intact(Behavior { extra_bytes: 100_000, ..Default::default() }, &[]).await;
    downloads_intact(Behavior { truncate_first_n: 1, no_ranges: true, ..Default::default() }, &[]).await;
}

#[tokio::test]
async fn server_with_fewer_connections() {
    downloads_intact(Behavior { max_connections: Some(2), ..slow() }, &[]).await;
}

#[tokio::test]
async fn gives_up_and_keeps_partial_files() {
    let srv = server(Behavior { status_first_n: Some((500, 1000)), ..Default::default() }).await;
    let (_dir, target) = temp();
    assert!(run(&srv.url(), &target, &["--max-tries=2"]).await.is_err());
    assert!(!target.exists() && data_path(&target).exists() && state_path(&target).exists());
}

#[tokio::test]
async fn resume_after_cancel() {
    let (_dir, target) = temp();
    let tagged = || Some("\"v1\"".to_string());
    interrupted(&target, Behavior { etag: tagged(), ..slow() }).await;
    let state = State::load(&state_path(&target)).unwrap();
    assert!(state.done.covered() > 0);
    let partial = std::fs::read(data_path(&target)).unwrap();
    let mut missing = state.done.missing(LEN as u64).into_iter();
    let original = data();
    let mut at = 0;
    let end = std::iter::once(LEN as u64..LEN as u64);
    for gap in missing.by_ref().chain(end) {
        let done = at..gap.start as usize;
        assert!(partial[done.clone()] == original[done], "state claims wrong bytes");
        at = gap.end as usize;
    }

    // Another address: the version marker shows it is the same file.
    let srv = server(Behavior { etag: tagged(), ..Default::default() }).await;
    assert_eq!(run(&srv.url(), &target, &[]).await.unwrap(), Outcome::Done);
    assert_complete(&target);
    assert!(srv.bytes_sent() < LEN as u64, "downloaded everything again");
}

#[tokio::test]
async fn changed_file_is_not_mixed() {
    let (_dir, target) = temp();
    let v = |tag: &str| Behavior { etag: Some(format!("\"{tag}\"")), ..slow() };
    interrupted(&target, v("v1")).await;
    let before = std::fs::read(data_path(&target)).unwrap();
    let srv = server(v("v2")).await;
    let err = run(&srv.url(), &target, &[]).await.unwrap_err();
    assert!(err.to_string().contains("changed"), "{err}");
    assert!(std::fs::read(data_path(&target)).unwrap() == before);
}

#[tokio::test]
async fn smaller_file_is_not_appended_to() {
    let srv = server(Behavior::default()).await;
    let (_dir, target) = temp();
    std::fs::write(&target, "mine").unwrap();
    assert!(run(&srv.url(), &target, &[]).await.is_err());
    assert_eq!(std::fs::read(&target).unwrap(), b"mine");
    assert!(!data_path(&target).exists());
}

#[tokio::test]
async fn complete_file_is_left_as_is() {
    let srv = server(Behavior::default()).await;
    let (_dir, target) = temp();
    run(&srv.url(), &target, &[]).await.unwrap();
    assert_eq!(run(&srv.url(), &target, &[]).await.unwrap(), Outcome::AlreadyDownloaded);
    assert!(!data_path(&target).exists());
}

#[tokio::test]
async fn stop_during_preallocation_then_rerun() {
    let srv = server(Behavior::default()).await;
    let (_dir, target) = temp();
    let r = start(&srv.url(), &target, &["--file-allocation=zeros"]);
    // Before the download task has had a chance to run.
    r.cancel.cancel();
    assert_eq!(r.handle.await.unwrap().unwrap(), Outcome::Interrupted);
    assert_eq!(std::fs::metadata(data_path(&target)).unwrap().len(), 0, "kept filling");
    assert_eq!(run(&srv.url(), &target, &["--file-allocation=zeros"]).await.unwrap(), Outcome::Done);
    assert_complete(&target);
}

#[tokio::test]
async fn refuse_leaves_nothing_behind() {
    let srv = server(Behavior::default()).await;
    let (dir, target) = temp();
    assert_eq!(run(&srv.url(), &target, &["--resume=false"]).await.unwrap(), Outcome::Done);
    assert!(run(&srv.url(), &target, &["--resume=false"]).await.is_err());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn overwrite_keeps_old_file_until_done() {
    let (_dir, target) = temp();
    std::fs::write(&target, "old").unwrap();
    let srv = server(Behavior { status_first_n: Some((404, 1000)), ..Default::default() }).await;
    assert!(run(&srv.url(), &target, &["--overwrite=true"]).await.is_err());
    assert_eq!(std::fs::read(&target).unwrap(), b"old");
    let srv = server(Behavior::default()).await;
    run(&srv.url(), &target, &["--overwrite=true"]).await.unwrap();
    assert_complete(&target);
}

#[tokio::test]
async fn file_appearing_during_download_is_kept() {
    let srv = server(slow()).await;
    let (_dir, target) = temp();
    let r = start(&srv.url(), &target, &[]);
    while r.progress.received().covered() < 1 << 20 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    std::fs::write(&target, "mine").unwrap();
    assert!(r.handle.await.unwrap().is_err());
    assert_eq!(std::fs::read(&target).unwrap(), b"mine");
    assert!(std::fs::read(data_path(&target)).unwrap() == data());
}

#[tokio::test]
async fn second_process_is_locked_out() {
    let (_dir, target) = temp();
    interrupted(&target, slow()).await;
    // Read first: on Windows a locked file cannot be read by others.
    let before = std::fs::read(data_path(&target)).unwrap();
    let holder = std::fs::File::open(data_path(&target)).unwrap();
    holder.try_lock().unwrap();
    let srv = server(Behavior::default()).await;
    let err = run(&srv.url(), &target, &["--overwrite=true"]).await.unwrap_err();
    assert!(err.to_string().contains("another"), "{err}");
    drop(holder);
    assert!(std::fs::read(data_path(&target)).unwrap() == before);
}

#[tokio::test]
async fn empty_file() {
    let srv = TestServer::start(Vec::new(), Behavior::default()).await;
    let (dir, target) = temp();
    assert_eq!(run(&srv.url(), &target, &[]).await.unwrap(), Outcome::Done);
    assert_eq!(std::fs::metadata(&target).unwrap().len(), 0);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn server_that_caps_ranges_is_not_slowed() {
    let srv = server(Behavior { capped_ranges: Some(1 << 20), ..Default::default() }).await;
    let (_dir, target) = temp();
    let r = start(&srv.url(), &target, &["-s1"]);
    let outcome = tokio::time::timeout(Duration::from_secs(5), r.handle).await.expect("pausing between pieces");
    assert_eq!(outcome.unwrap().unwrap(), Outcome::Done);
    assert_complete(&target);
}

#[tokio::test]
async fn interrupted_download_without_ranges_starts_again() {
    let (_dir, target) = temp();
    let no_ranges = Behavior { no_ranges: true, ..slow() };
    interrupted(&target, no_ranges.clone()).await;
    let srv = server(Behavior { no_ranges: true, ..Default::default() }).await;
    let r = start(&srv.url(), &target, &[]);
    let progress = r.progress.clone();
    assert_eq!(r.handle.await.unwrap().unwrap(), Outcome::Done);
    assert!(progress.take_notices().iter().any(|n| n.contains("from the beginning")));
    assert_complete(&target);
}

#[tokio::test]
async fn expired_redirect_link_is_renewed() {
    downloads_intact(Behavior { link_uses: Some(6), ..Default::default() }, &[]).await;
    downloads_intact(Behavior { link_uses: Some(6), capped_ranges: Some(1 << 20), ..Default::default() }, &[]).await;
}

#[tokio::test]
async fn forbidden_without_redirect_still_fails_at_once() {
    let srv = server(Behavior { status_first_n: Some((403, 1000)), ..Default::default() }).await;
    let (_dir, target) = temp();
    assert!(run(&srv.url(), &target, &["-s1"]).await.is_err());
    assert_eq!(srv.requests().len(), 2, "{:?}", srv.requests());
}

#[tokio::test]
async fn without_a_version_marker_only_the_same_url_resumes() {
    let (_dir, target) = temp();
    let srv = server(slow()).await;
    let r = start(&srv.url(), &target, &[]);
    while r.progress.received().covered() < 4 << 20 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    r.cancel.cancel();
    r.handle.await.unwrap().unwrap();
    let err = run(&srv.url_for("other.bin"), &target, &[]).await.unwrap_err();
    assert!(err.to_string().contains("different URL"), "{err}");
    assert_eq!(run(&srv.url(), &target, &[]).await.unwrap(), Outcome::Done);
    assert_complete(&target);
}
