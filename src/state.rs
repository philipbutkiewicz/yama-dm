// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! The `<name>.yama-dm.state` file: which ranges are safely on disk.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::ranges::RangeSet;

const VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    pub version: u32,
    pub url: String,
    pub size: u64,
    pub validator: Option<String>,
    pub done: RangeSet,
    /// False only marks a partial file that has to start over.
    #[serde(default = "yes")]
    pub resumable: bool,
}

fn yes() -> bool {
    true
}

#[derive(Debug, thiserror::Error)]
pub enum StateError {
    #[error("state file: {0}")]
    Io(#[from] io::Error),
    #[error("state file is damaged: {0}")]
    Damaged(String),
}

impl State {
    pub fn new(url: String, size: u64, validator: Option<String>) -> Self {
        Self { version: VERSION, url, size, validator, done: RangeSet::default(), resumable: true }
    }

    pub fn load(path: &Path) -> Result<State, StateError> {
        let damaged = |m: String| StateError::Damaged(m);
        let state: State = serde_json::from_slice(&std::fs::read(path)?).map_err(|e| damaged(e.to_string()))?;
        if state.version != VERSION {
            return Err(damaged(format!("unknown version {}", state.version)));
        }
        if state.done.covered() != state.done.covered_in(0..state.size) {
            return Err(damaged("ranges go beyond the file size".into()));
        }
        Ok(state)
    }

    /// Replaces the file in one step, so a crash leaves the old or the new one.
    pub fn save(&self, path: &Path) -> Result<(), StateError> {
        let mut tmp = path.as_os_str().to_owned();
        tmp.push(".tmp");
        let tmp = PathBuf::from(tmp);
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(&serde_json::to_vec(self).map_err(io::Error::from)?)?;
        crate::sys::sync_file(&file)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_atomic_replace() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.yama-dm.state");
        let mut state = State::new("http://h/f".into(), 100, Some("\"abc\"".into()));
        state.save(&path).unwrap();
        state.done.insert(0..40);
        state.save(&path).unwrap();
        assert_eq!(State::load(&path).unwrap(), state);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1, "temp file left behind");
    }

    #[test]
    fn damaged_or_unknown_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s");
        std::fs::write(&path, "{\"version\":1,\"url\":").unwrap();
        assert!(State::load(&path).is_err());
        std::fs::write(&path, r#"{"version":9,"url":"u","size":1,"validator":null,"done":[]}"#).unwrap();
        assert!(State::load(&path).is_err());
        std::fs::write(&path, r#"{"version":1,"url":"u","size":1,"validator":null,"done":[[0,9]]}"#).unwrap();
        assert!(State::load(&path).is_err(), "done beyond size");
    }
}
