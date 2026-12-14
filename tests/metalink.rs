// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};

use common::{Behavior, TestServer, pseudo_random};
use sha2::{Digest, Sha256};

const LEN: usize = 12 << 20;

fn sha256(data: &[u8]) -> String {
    Sha256::digest(data).iter().map(|b| format!("{b:02x}")).collect()
}

async fn mirror(b: Behavior) -> TestServer {
    TestServer::start(pseudo_random(LEN), b).await
}

fn meta4(name: &str, size: usize, hash: &str, urls: &[String]) -> String {
    let urls: String = urls.iter().enumerate().map(|(i, u)| format!("<url priority=\"{}\">{u}</url>", i + 1)).collect();
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<metalink xmlns=\"urn:ietf:params:xml:ns:metalink\">\
         <file name=\"{name}\"><size>{size}</size><hash type=\"sha-256\">{hash}</hash>{urls}</file></metalink>"
    )
}

async fn yama(dir: &Path, args: &[&str]) -> Output {
    let mut c = Command::new(env!("CARGO_BIN_EXE_yama-dm"));
    c.arg("-d").arg(dir).args(["--no-logo", "--max-tries=2"]).args(args);
    c.stdout(Stdio::piped()).stderr(Stdio::piped());
    for v in ["http_proxy", "HTTP_PROXY", "all_proxy", "ALL_PROXY"] {
        c.env_remove(v);
    }
    tokio::task::spawn_blocking(move || c.output().unwrap()).await.unwrap()
}

fn said(o: &Output) -> String {
    format!("{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
}

/// Writes the description, runs yama-dm on it, and returns the output folder.
async fn run(xml: &str) -> (tempfile::TempDir, Output) {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("list.meta4");
    std::fs::write(&file, xml).unwrap();
    let out = yama(&dir.path().join("out"), &[file.to_str().unwrap()]).await;
    (dir, out)
}

fn read(dir: &tempfile::TempDir, name: &str) -> Vec<u8> {
    std::fs::read(dir.path().join("out").join(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
}

#[tokio::test]
async fn uses_all_mirrors_and_checks_the_result() {
    let (a, b) = (mirror(Behavior::default()).await, mirror(Behavior::default()).await);
    let xml = meta4("sub/file.bin", LEN, &sha256(&pseudo_random(LEN)), &[a.url(), b.url()]);
    let (dir, o) = run(&xml).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!(read(&dir, "sub/file.bin") == pseudo_random(LEN));
    assert!(a.bytes_sent() > 0 && b.bytes_sent() > 0, "{} {}", a.bytes_sent(), b.bytes_sent());

    let file = dir.path().join("list.meta4");
    let again = yama(&dir.path().join("out"), &[file.to_str().unwrap()]).await;
    assert!(said(&again).contains("already downloaded"), "{}", said(&again));
}

#[tokio::test]
async fn bad_mirrors_are_passed_over() {
    let gone = mirror(Behavior { missing_path: Some("file.bin".into()), ..Default::default() }).await;
    let short = TestServer::start(pseudo_random(100), Behavior::default()).await;
    let good = mirror(Behavior::default()).await;
    let xml = meta4("f", LEN, &sha256(&pseudo_random(LEN)), &[gone.url(), short.url(), good.url()]);
    let (dir, o) = run(&xml).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!(read(&dir, "f") == pseudo_random(LEN));
}

#[tokio::test]
async fn wrong_checksum_leaves_nothing() {
    let a = mirror(Behavior::default()).await;
    let (dir, o) = run(&meta4("f", LEN, &sha256(b"other"), &[a.url()])).await;
    assert_eq!(o.status.code(), Some(1));
    assert!(said(&o).contains("checksum"), "{}", said(&o));
    assert_eq!(std::fs::read_dir(dir.path().join("out")).unwrap().count(), 0);

    // An existing file of the right size is checked too.
    std::fs::write(dir.path().join("out/f"), vec![0; LEN]).unwrap();
    let file = dir.path().join("list.meta4");
    let o = yama(&dir.path().join("out"), &[file.to_str().unwrap()]).await;
    assert_eq!(o.status.code(), Some(1), "{}", said(&o));
    assert_eq!(read(&dir, "f"), vec![0; LEN], "the user's file was touched");
}

#[tokio::test]
async fn old_format_and_remote_description() {
    let a = mirror(Behavior::default()).await;
    let xml = format!(
        "<metalink version=\"3.0\" xmlns=\"http://www.metalinker.org/\"><files><file name=\"old.bin\">\
         <size>{LEN}</size><verification><hash type=\"sha1\">{}</hash></verification><resources>\
         <url type=\"bittorrent\" preference=\"100\">http://127.0.0.1:1/x.torrent</url>\
         <url type=\"http\" preference=\"90\">{}</url></resources></file></files></metalink>",
        {
            use sha1::Sha1;
            Sha1::digest(pseudo_random(LEN)).iter().map(|b| format!("{b:02x}")).collect::<String>()
        },
        a.url()
    );
    let host = TestServer::start(xml.clone().into_bytes(), Behavior::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let o = yama(dir.path(), &[&host.url_for("list.metalink")]).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!(std::fs::read(dir.path().join("old.bin")).unwrap() == pseudo_random(LEN));
    assert!(!dir.path().join("list.metalink").exists());

    let o = yama(dir.path(), &["--follow-metalink=false", &host.url_for("list.metalink")]).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert_eq!(std::fs::read_to_string(dir.path().join("list.metalink")).unwrap(), xml);
}

#[tokio::test]
async fn names_cannot_leave_the_folder() {
    let a = mirror(Behavior::default()).await;
    let (dir, o) = run(&meta4("../../escaped", LEN, &sha256(&pseudo_random(LEN)), &[a.url()])).await;
    assert!(!dir.path().join("escaped").exists(), "{}", said(&o));
    assert!(!dir.path().parent().unwrap().join("escaped").exists());
}
