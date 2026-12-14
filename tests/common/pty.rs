// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Runs a program in a pseudo-terminal and answers its questions.
#![allow(dead_code)]

use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::{FromRawFd, IntoRawFd};
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::time::Duration;

/// Returns the exit code and everything shown. Each `(prompt, answer)` is
/// typed once, in order, when the prompt appears.
pub async fn run_in_terminal(mut command: Command, answers: &[(&str, &str)]) -> (Option<i32>, String) {
    let answers: Vec<(String, String)> = answers.iter().map(|(p, a)| (p.to_string(), a.to_string())).collect();
    tokio::task::spawn_blocking(move || {
        let (mut master, mut slave) = (0, 0);
        let mut size = libc::winsize { ws_row: 40, ws_col: 100, ws_xpixel: 0, ws_ypixel: 0 };
        // macOS declares this `*mut` and Linux `*const`; a `*mut` suits both.
        let size: *mut libc::winsize = &mut size;
        // SAFETY: openpty fills in two new descriptors.
        let opened = unsafe {
            libc::openpty(&mut master, &mut slave, std::ptr::null_mut(), std::ptr::null_mut(), size)
        };
        assert_eq!(opened, 0, "openpty");
        // SAFETY: both descriptors are open and owned from here on.
        let (mut master, slave) = unsafe { (File::from_raw_fd(master), File::from_raw_fd(slave)) };
        command.stdin(slave.try_clone().unwrap()).stdout(slave.try_clone().unwrap()).stderr(slave);
        // SAFETY: only async-signal-safe calls between fork and exec.
        unsafe {
            command.pre_exec(|| {
                libc::setsid();
                libc::ioctl(0, libc::TIOCSCTTY as _, 0);
                Ok(())
            });
        }
        let mut child = command.spawn().unwrap();
        // The command still holds the terminal's other end.
        drop(command);
        let id = child.id() as i32;
        let (finished, watch) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            if watch.recv_timeout(Duration::from_secs(40)) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
                // SAFETY: the child is still ours; it has not been reported done.
                unsafe { libc::kill(id, libc::SIGKILL) };
            }
        });
        let mut shown = Vec::new();
        let (mut next, mut seen) = (0, 0);
        let mut buffer = [0; 4096];
        while let Ok(n) = master.read(&mut buffer) {
            if n == 0 {
                break;
            }
            shown.extend_from_slice(&buffer[..n]);
            if let Some((prompt, answer)) = answers.get(next)
                && String::from_utf8_lossy(&shown[seen..]).contains(prompt)
            {
                // Time for echo to be switched off.
                std::thread::sleep(Duration::from_millis(100));
                // Ctrl-C acts by itself; an Enter after it could answer the
                // question before the signal is seen.
                let enter = if answer == "\u{3}" { "" } else { "\n" };
                master.write_all(format!("{answer}{enter}").as_bytes()).unwrap();
                seen = shown.len();
                next += 1;
            }
        }
        let status = child.wait().unwrap();
        drop(finished);
        let _ = master.into_raw_fd();
        (status.code(), String::from_utf8_lossy(&shown).into_owned())
    })
    .await
    .unwrap()
}
