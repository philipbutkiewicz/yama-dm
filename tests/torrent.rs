// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! A torrent downloaded from a seeding peer on this computer, found through a
//! tracker that is also local. Nothing leaves the machine.

mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;

use common::{Behavior, TestServer, pseudo_random};
use librqbit::{AddTorrent, AddTorrentOptions, ListenerMode, ListenerOptions, Session, SessionOptions};

struct Swarm {
    torrent: Vec<u8>,
    info_hash: String,
    tracker: TestServer,
    _seeder: Arc<Session>,
    _source: tempfile::TempDir,
    files: Vec<(&'static str, Vec<u8>)>,
}

/// Two files in a folder, the second starting part way through a piece.
async fn swarm() -> Swarm {
    swarm_serving(None).await
}

/// `upload_bps` slows the seeder, to catch a download part way.
async fn swarm_serving(upload_bps: Option<u32>) -> Swarm {
    let source = tempfile::tempdir().unwrap();
    let folder = source.path().join("set");
    std::fs::create_dir_all(folder.join("sub")).unwrap();
    let files = vec![("a.bin", pseudo_random(3_000_001)), ("sub/b.bin", pseudo_random(1_500_000))];
    for (name, data) in &files {
        std::fs::write(folder.join(name), data).unwrap();
    }

    // The seeder's port is needed by the tracker, so the seeder starts first.
    let seeder = Session::new_with_opts(
        source.path().to_path_buf(),
        SessionOptions {
            dht: None,
            disable_local_service_discovery: true,
            ratelimits: librqbit::limits::LimitsConfig {
                upload_bps: upload_bps.and_then(std::num::NonZeroU32::new),
                download_bps: None,
            },
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: "127.0.0.1:0".parse().unwrap(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let port = seeder.listen_addr().unwrap().port();
    let mut answer = b"d8:intervali1800e5:peers6:".to_vec();
    answer.extend([127, 0, 0, 1]);
    answer.extend(port.to_be_bytes());
    answer.push(b'e');
    let tracker = TestServer::start(answer, Behavior::default()).await;

    let made = librqbit::create_torrent(
        &folder,
        librqbit::CreateTorrentOptions {
            name: Some("set"),
            trackers: vec![tracker.url_for("announce")],
            piece_length: Some(65536),
        },
        &librqbit::spawn_utils::BlockingSpawner::new(1),
    )
    .await
    .unwrap();
    let torrent = made.as_bytes().unwrap().to_vec();
    let info_hash = made.info_hash().as_string();
    let seeding = seeder
        .add_torrent(
            AddTorrent::from_bytes(torrent.clone()),
            Some(AddTorrentOptions {
                output_folder: Some(folder.to_str().unwrap().into()),
                overwrite: true,
                disable_trackers: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    seeding.wait_until_completed().await.unwrap();
    Swarm { torrent, info_hash, tracker, _seeder: seeder, _source: source, files }
}

async fn yama(dir: &Path, args: &[&str]) -> Output {
    let mut c = Command::new(env!("CARGO_BIN_EXE_yama-dm"));
    c.arg("-d").arg(dir).args(["--no-logo", "--enable-dht=false"]).args(args);
    c.stdout(Stdio::piped()).stderr(Stdio::piped());
    for v in ["http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY"] {
        c.env_remove(v);
    }
    let run = tokio::task::spawn_blocking(move || c.output().unwrap());
    tokio::time::timeout(std::time::Duration::from_secs(60), run).await.expect("yama-dm did not stop").unwrap()
}

fn said(o: &Output) -> String {
    format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

fn assert_complete(dir: &Path, swarm: &Swarm) {
    for (name, data) in &swarm.files {
        let path = dir.join("set").join(name);
        assert!(std::fs::read(&path).unwrap() == *data, "{name} differs");
        assert!(!yama_dm::naming::data_path(&path).exists(), "{name}.yama-dm left behind");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn torrent_file_and_url() {
    let swarm = swarm().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("set.torrent");
    std::fs::write(&file, &swarm.torrent).unwrap();
    let out = dir.path().join("out");
    let o = yama(&out, &["--memory-buffer-size=1MiB", file.to_str().unwrap()]).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert_complete(&out, &swarm);

    let o = yama(&out, &[file.to_str().unwrap()]).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!(said(&o).contains("already downloaded"), "{}", said(&o));

    // By URL, and without ever uploading.
    let host = TestServer::start(swarm.torrent.clone(), Behavior::default()).await;
    let out = dir.path().join("out2");
    let o = yama(&out, &["--no-seed", &host.url_for("set.torrent")]).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert_complete(&out, &swarm);
}

#[tokio::test(flavor = "multi_thread")]
async fn magnet_link() {
    let swarm = swarm().await;
    let dir = tempfile::tempdir().unwrap();
    let magnet = format!("magnet:?xt=urn:btih:{}&tr={}", swarm.info_hash, swarm.tracker.url_for("announce"));
    let o = yama(dir.path(), &[&magnet]).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert_complete(dir.path(), &swarm);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partial_download_is_finished_and_a_stranger_is_left_alone() {
    let swarm = swarm().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("set.torrent");
    std::fs::write(&file, &swarm.torrent).unwrap();

    // Half of one file is already there.
    let out = dir.path().join("out");
    std::fs::create_dir_all(out.join("set")).unwrap();
    let mut half = swarm.files[0].1.clone();
    half[1_500_000..].fill(0);
    std::fs::write(yama_dm::naming::data_path(&out.join("set/a.bin")), half).unwrap();
    let o = yama(&out, &[file.to_str().unwrap()]).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert_complete(&out, &swarm);

    // A file under the final name that is not what the torrent holds.
    let out = dir.path().join("out2");
    std::fs::create_dir_all(out.join("set")).unwrap();
    std::fs::write(out.join("set/a.bin"), "mine").unwrap();
    let o = yama(&out, &[file.to_str().unwrap()]).await;
    assert_eq!(o.status.code(), Some(1), "{}", said(&o));
    assert_eq!(std::fs::read(out.join("set/a.bin")).unwrap(), b"mine");

    let o = yama(&out, &["--overwrite=true", file.to_str().unwrap()]).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert_complete(&out, &swarm);
}

#[tokio::test]
async fn refused_behind_a_proxy() {
    let dir = tempfile::tempdir().unwrap();
    let magnet = format!("magnet:?xt=urn:btih:{}", "1".repeat(40));
    let o = yama(dir.path(), &["--proxy=socks5://127.0.0.1:1", &magnet]).await;
    assert_eq!(o.status.code(), Some(1));
    assert!(said(&o).contains("proxy"), "{}", said(&o));
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn stop_and_resume() {
    let swarm = swarm_serving(Some(1 << 20)).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("set.torrent");
    std::fs::write(&file, &swarm.torrent).unwrap();
    let out = dir.path().join("out");
    let args = ["--no-logo", "--enable-dht=false", "--memory-buffer-size=1MiB"];
    let mut command = Command::new(env!("CARGO_BIN_EXE_yama-dm"));
    command.arg("-d").arg(&out).args(args).arg(&file).stdout(Stdio::piped()).stderr(Stdio::piped());
    let child = command.spawn().unwrap();
    let part = yama_dm::naming::data_path(&out.join("set/a.bin"));
    for _ in 0..1000 {
        if std::fs::read(&part).is_ok_and(|d| d.iter().any(|&b| b != 0)) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    // SAFETY: signals the child just started.
    unsafe { libc::kill(child.id() as i32, libc::SIGINT) };
    let o = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap()).await.unwrap();
    assert_eq!(o.status.code(), Some(130), "{}", said(&o));
    assert!(part.exists() && !out.join("set/a.bin").exists());

    let o = yama(&out, &[file.to_str().unwrap()]).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert_complete(&out, &swarm);
}
