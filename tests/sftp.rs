// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Against OpenSSH, which these tests run as a Unix program.
#![cfg(unix)]

mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use yama_dm::naming::{data_path, state_path};
use yama_dm::state::State;
use common::ssh_password::{PASSWORD, PasswordServer};
use common::pty::run_in_terminal;
use common::sshd::Sshd;
use common::{Proxy, pseudo_random};

const LEN: usize = 12 << 20;

fn command(sshd: &Sshd, dir: &Path, args: &[&str]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_yama-dm"));
    c.env("HOME", sshd.home.path());
    c.arg("-d").arg(dir).args(["--no-logo", "--timeout=10"]).args(args);
    c.stdout(Stdio::piped()).stderr(Stdio::piped());
    // Never the developer's own agent.
    for v in ["all_proxy", "ALL_PROXY", "no_proxy", "NO_PROXY", "SSH_AUTH_SOCK"] {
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

async fn downloads(sshd: &Sshd, args: &[&str], data: &[u8]) {
    let url = sshd.file("file.bin", data);
    let dir = tempfile::tempdir().unwrap();
    let o = run(command(sshd, dir.path(), &[args, &[url.as_str()]].concat())).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!(std::fs::read(dir.path().join("file.bin")).unwrap() == data, "content differs");
}

async fn fails(sshd: &Sshd, args: &[&str], url: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let o = run(command(sshd, dir.path(), &[args, &[url, "--max-tries=2"]].concat())).await;
    assert_eq!(o.status.code(), Some(1), "{}", said(&o));
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0, "{}", said(&o));
    said(&o)
}

#[tokio::test]
async fn segmented_with_the_default_key() {
    let sshd = Sshd::start();
    downloads(&sshd, &[], &pseudo_random(LEN)).await;
    downloads(&sshd, &["-s1"], &pseudo_random(1_234_567)).await;
    downloads(&sshd, &[], b"").await;
}

#[tokio::test]
async fn named_key_and_wrong_key() {
    let sshd = Sshd::start();
    let key = sshd.home.path().join(".ssh/id_ed25519");
    let moved = sshd.home.path().join("elsewhere");
    std::fs::rename(&key, &moved).unwrap();
    let url = sshd.file("file.bin", b"abc");
    assert!(fails(&sshd, &[], &url).await.contains("key"));
    downloads(&sshd, &["--private-key", moved.to_str().unwrap()], b"abc").await;
    let other = sshd.new_key("other");
    let out = fails(&sshd, &["--private-key", other.to_str().unwrap()], &url).await;
    assert!(out.contains("authentication"), "{out}");
}

#[tokio::test]
async fn host_key_is_checked() {
    let sshd = Sshd::start();
    let url = sshd.file("file.bin", b"abc");
    sshd.forget();
    let out = fails(&sshd, &[], &url).await;
    assert!(out.contains("SHA256:") && out.contains("not in"), "{out}");
    downloads(&sshd, &["--check-host-key=false"], b"abc").await;

    let other = sshd.new_key("impostor");
    sshd.trust(&std::fs::read_to_string(other.with_extension("pub")).unwrap());
    let out = fails(&sshd, &[], &url).await;
    assert!(out.contains("changed"), "{out}");
}

#[tokio::test]
async fn missing_file_and_folder() {
    let sshd = Sshd::start();
    assert!(fails(&sshd, &[], &sshd.url("nothing")).await.to_lowercase().contains("no such file"));
    std::fs::create_dir(sshd.home.path().join("files/sub")).unwrap();
    assert!(fails(&sshd, &[], &sshd.url("sub")).await.contains("folder"));
}

#[tokio::test]
async fn stop_resume_and_proxy() {
    let sshd = Sshd::start();
    let data = pseudo_random(LEN);
    let url = sshd.file("file.bin", &data);
    let proxy = Proxy::slow_socks5(Duration::from_millis(10)).await;
    let flag = format!("--proxy=socks5h://{}", proxy.addr());
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("file.bin");
    let args = ["--memory-buffer-size=1MiB", flag.as_str(), url.as_str()];
    let child = command(&sshd, dir.path(), &args).spawn().unwrap();
    for _ in 0..1000 {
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
    assert!(saved > 0 && saved < LEN as u64 && data_path(&target).exists(), "{saved}");
    assert!(!proxy.log().is_empty());

    let o = run(command(&sshd, dir.path(), &[url.as_str()])).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!(std::fs::read(&target).unwrap() == data);
}

#[tokio::test]
async fn file_that_changes_mid_download_is_not_accepted() {
    let sshd = Sshd::start();
    let url = sshd.file("file.bin", &pseudo_random(LEN));
    let proxy = Proxy::slow_socks5(Duration::from_millis(10)).await;
    let flag = format!("--proxy=socks5h://{}", proxy.addr());
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("file.bin");
    let args = ["--memory-buffer-size=1MiB", flag.as_str(), url.as_str()];
    let child = command(&sshd, dir.path(), &args).spawn().unwrap();
    for _ in 0..1000 {
        if State::load(&state_path(&target)).is_ok_and(|s| s.done.covered() > 0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    sshd.file("file.bin", &vec![7; LEN + 1]);
    let o = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap()).await.unwrap();
    assert_eq!(o.status.code(), Some(1), "{}", said(&o));
    assert!(said(&o).contains("changed"), "{}", said(&o));
    assert!(!target.exists());
}

async fn with_password(interactive_only: bool) {
    let data = pseudo_random(3 << 20);
    let server = PasswordServer::start(data.clone(), interactive_only).await;
    let home = tempfile::tempdir().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let run_with = |url: String, args: &[&str]| {
        let mut c = Command::new(env!("CARGO_BIN_EXE_yama-dm"));
        c.env("HOME", home.path()).env_remove("SSH_AUTH_SOCK").arg("-d").arg(dir.path());
        c.args(["--no-logo", "--timeout=10", "--max-tries=2", "--check-host-key=false"]).args(args).arg(url);
        c.stdout(Stdio::piped()).stderr(Stdio::piped());
        run(c)
    };
    let o = run_with(server.url("wrong-secret"), &[]).await;
    assert_eq!(o.status.code(), Some(1));
    assert!(said(&o).contains("authentication failed") && !said(&o).contains("wrong-secret"), "{}", said(&o));
    let o = run_with(server.url(PASSWORD), &[]).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
    assert!(std::fs::read(dir.path().join("file.bin")).unwrap() == data);
}

#[tokio::test]
async fn password_login() {
    with_password(false).await;
}

#[tokio::test]
async fn keyboard_interactive_login() {
    with_password(true).await;
}

const TRUST: &str = "(yes/no)";
const UNLOCK: &str = "Enter passphrase";

#[tokio::test]
async fn asks_before_trusting_a_new_server() {
    let sshd = Sshd::start();
    let data = pseudo_random(LEN);
    let url = sshd.file("file.bin", &data);
    sshd.forget();
    let dir = tempfile::tempdir().unwrap();

    let (code, shown) = run_in_terminal(command(&sshd, dir.path(), &[&url]), &[(TRUST, "no")]).await;
    assert_eq!(code, Some(1), "{shown}");
    assert!(shown.contains("SHA256:"), "{shown}");
    assert_eq!(sshd.known_hosts(), "");

    let (code, shown) = run_in_terminal(command(&sshd, dir.path(), &[&url]), &[(TRUST, "yes")]).await;
    assert_eq!(code, Some(0), "{shown}");
    assert_eq!(shown.matches(TRUST).count(), 1, "{shown}");
    assert!(std::fs::read(dir.path().join("file.bin")).unwrap() == data);
    assert!(sshd.known_hosts().contains(&format!("[127.0.0.1]:{} ssh-ed25519", sshd.port)));

    // Remembered: no terminal is needed now.
    let o = run(command(&sshd, dir.path(), &["--overwrite=true", &url])).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
}

#[tokio::test]
async fn a_changed_key_is_not_up_for_discussion() {
    let sshd = Sshd::start();
    let url = sshd.file("file.bin", b"abc");
    let other = sshd.new_key("impostor");
    sshd.trust(&std::fs::read_to_string(other.with_extension("pub")).unwrap());
    let dir = tempfile::tempdir().unwrap();
    let (code, shown) = run_in_terminal(command(&sshd, dir.path(), &[&url]), &[(TRUST, "yes")]).await;
    assert_eq!(code, Some(1), "{shown}");
    assert!(shown.contains("changed") && !shown.contains(TRUST), "{shown}");
}

#[tokio::test]
async fn asks_for_a_passphrase_once() {
    let sshd = Sshd::start();
    let data = pseudo_random(LEN);
    let url = sshd.file("file.bin", &data);
    sshd.lock_key("open sesame");
    let dir = tempfile::tempdir().unwrap();
    let (code, shown) = run_in_terminal(command(&sshd, dir.path(), &[&url]), &[(UNLOCK, "open sesame")]).await;
    assert_eq!(code, Some(0), "{shown}");
    assert_eq!(shown.matches(UNLOCK).count(), 1, "{shown}");
    assert!(!shown.contains("open sesame"), "echoed: {shown}");
    assert!(std::fs::read(dir.path().join("file.bin")).unwrap() == data);
}

#[tokio::test]
async fn gives_up_on_a_wrong_passphrase() {
    let sshd = Sshd::start();
    let url = sshd.file("file.bin", b"abc");
    sshd.lock_key("right");
    let dir = tempfile::tempdir().unwrap();
    let answers = [(UNLOCK, "a"), (UNLOCK, "b"), (UNLOCK, "c")];
    let (code, shown) = run_in_terminal(command(&sshd, dir.path(), &[&url]), &answers).await;
    assert_eq!(code, Some(1), "{shown}");
    assert_eq!(shown.matches(UNLOCK).count(), 3, "{shown}");

    let out = fails(&sshd, &[], &url).await;
    assert!(out.contains("passphrase") && out.contains("ssh-agent"), "{out}");
}

#[tokio::test]
async fn keys_from_the_agent() {
    let sshd = Sshd::start();
    let data = pseudo_random(LEN);
    let url = sshd.file("file.bin", &data);
    let agent = sshd.agent();
    let key = sshd.home.path().join(".ssh/id_ed25519");

    // The file is locked, the agent has it open: nothing to ask.
    sshd.lock_key("secret");
    for named in [vec![], vec!["--private-key", key.to_str().unwrap()]] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = command(&sshd, dir.path(), &[named.as_slice(), &[url.as_str()]].concat());
        c.env("SSH_AUTH_SOCK", &agent.socket);
        let o = run(c).await;
        assert_eq!(o.status.code(), Some(0), "{}", said(&o));
        assert!(std::fs::read(dir.path().join("file.bin")).unwrap() == data);
    }

    // No key files at all.
    std::fs::remove_file(&key).unwrap();
    std::fs::remove_file(key.with_extension("pub")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut c = command(&sshd, dir.path(), &[&url]);
    c.env("SSH_AUTH_SOCK", &agent.socket);
    let o = run(c).await;
    assert_eq!(o.status.code(), Some(0), "{}", said(&o));
}

#[tokio::test]
async fn ctrl_c_at_a_question_stops() {
    let sshd = Sshd::start();
    let url = sshd.file("file.bin", b"abc");
    sshd.lock_key("secret");
    let dir = tempfile::tempdir().unwrap();
    // Then ask the terminal itself whether echo came back.
    let mut shell = Command::new("/bin/sh");
    let app = command(&sshd, dir.path(), &[&url]);
    shell.args(["-c", "trap '' INT; \"$@\"; echo \"exit $?\"; stty -a", "sh"]);
    shell.arg(app.get_program()).args(app.get_args());
    for (name, value) in app.get_envs() {
        match value {
            Some(value) => shell.env(name, value),
            None => shell.env_remove(name),
        };
    }
    let (_, shown) = run_in_terminal(shell, &[(UNLOCK, "\u{3}")]).await;
    assert!(shown.contains("exit 130"), "{shown}");
    assert!(shown.split_whitespace().any(|w| w == "echo"), "echo left off: {shown}");
}
