// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! The `--log` file: one timestamped line per event.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::{Mutex, OnceLock};

static LOG: OnceLock<Mutex<File>> = OnceLock::new();

/// Appends to `path` from now on.
pub fn open(path: &Path) -> io::Result<()> {
    if let Some(folder) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(folder)?;
    }
    let file = OpenOptions::new().create(true).append(true).open(path)?;
    let _ = LOG.set(Mutex::new(file));
    Ok(())
}

/// Writes a line, if a log was asked for. Never pass it credentials.
pub fn line(message: &str) {
    let Some(log) = LOG.get() else { return };
    let message = scrub(&message.replace(['\r', '\n'], " "));
    let mut file = log.lock().unwrap_or_else(|e| e.into_inner());
    let _ = writeln!(file, "{} {message}", crate::sys::local_time());
}

/// Drops the query of every URL in `message`; it may hold a token.
fn scrub(message: &str) -> String {
    message
        .split(' ')
        .map(|word| match word.find("://").and_then(|at| word[at..].find('?').map(|q| at + q)) {
            Some(query) => {
                let colon = if word.ends_with(':') { ":" } else { "" };
                format!("{}{colon}", &word[..query])
            }
            None => word.to_string(),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries_never_reach_the_log() {
        assert_eq!(
            scrub("connection problem: http://h/f?token=SECRET: 500, then https://h/g?a=b done"),
            "connection problem: http://h/f: 500, then https://h/g done"
        );
        assert_eq!(scrub("what? nothing here"), "what? nothing here");
    }
}
