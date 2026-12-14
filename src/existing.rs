// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! What to do when files from an earlier run are already there.

use std::path::Path;

use crate::cli::ExistingMode;
use crate::naming::{data_path, state_path};
use crate::state::{State, StateError};

#[derive(Debug)]
pub enum Action {
    Fresh,
    /// Fill in what the state says is missing.
    Resume(State),
    AlreadyDownloaded,
}

#[derive(Debug, thiserror::Error)]
pub enum ExistingError {
    #[error("{0} already exists (use --overwrite=true to replace it)")]
    Exists(String),
    #[error("the file on the server has changed; use --overwrite=true to start again")]
    Changed,
    #[error("{0}; use --overwrite=true to start again")]
    Unusable(String),
    #[error(transparent)]
    State(#[from] StateError),
}

/// An empty data file without state is what a crash at startup leaves.
fn holds_work(data: &Path, target: &Path) -> bool {
    std::fs::metadata(data).is_ok_and(|m| m.len() > 0) || (data.exists() && state_path(target).exists())
}

/// Looks at what is on disk. Modifies nothing.
pub fn decide(
    target: &Path,
    size: Option<u64>,
    validator: Option<&str>,
    url: &str,
    resumable: bool,
    mode: ExistingMode,
) -> Result<Action, ExistingError> {
    let data = data_path(target);
    let found = std::fs::metadata(target).ok();
    let shown = target.display().to_string();
    let unusable = |why: &str| Err(ExistingError::Unusable(format!("{shown} {why}")));
    if found.as_ref().is_some_and(|m| !m.is_file()) {
        return unusable("is not a regular file");
    }

    match mode {
        ExistingMode::Overwrite => return Ok(Action::Fresh),
        ExistingMode::Refuse if found.is_some() => return Err(ExistingError::Exists(shown)),
        ExistingMode::Refuse if holds_work(&data, target) => {
            return Err(ExistingError::Exists(data.display().to_string()));
        }
        ExistingMode::Refuse => return Ok(Action::Fresh),
        ExistingMode::Resume => {}
    }

    let length = found.map(|m| m.len());
    if length.is_some() && length == size {
        return Ok(Action::AlreadyDownloaded);
    }

    let has_state = state_path(target).exists();
    let data_length = std::fs::metadata(&data).map(|m| m.len()).ok();
    // An empty data file without state is what a crash at startup leaves.
    if data_length.is_some_and(|n| n > 0 || has_state) {
        if !has_state {
            return unusable("has a partial download without its state file");
        }
        if length.is_some() {
            return unusable("and its unfinished .yama-dm both exist (move one of them away)");
        }
        let state = State::load(&state_path(target))?;
        if !resumable || !state.resumable {
            return Ok(Action::Fresh);
        }
        if size != Some(state.size) || validator != state.validator.as_deref() {
            return Err(ExistingError::Changed);
        }
        // Size alone cannot tell two files apart.
        if validator.is_none() && state.url != url {
            return unusable(
                "was started from a different URL, and the server gives no way to check it is the same file",
            );
        }
        let claimed = state.size - state.done.missing(state.size).last().filter(|g| g.end == state.size).map_or(0, |g| g.end - g.start);
        if data_length.unwrap_or(0) < claimed {
            return unusable("has a .yama-dm file shorter than its state file says");
        }
        return Ok(Action::Resume(state));
    }

    // A file with no state file may be anything, so it is never added to.
    match (length, size) {
        (None, _) => Ok(Action::Fresh),
        (Some(_), Some(_)) => unusable("exists and is not the same size as the file on the server"),
        (Some(_), None) => unusable("exists and the server does not say how large the file is"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::ExistingMode::{self, Overwrite, Refuse, Resume};
    use crate::naming::{data_path, state_path};
    use crate::state::State;
    use std::path::PathBuf;

    struct Dir(tempfile::TempDir);

    impl Dir {
        fn new() -> Self {
            Dir(tempfile::tempdir().unwrap())
        }
        fn target(&self) -> PathBuf {
            self.0.path().join("f")
        }
        fn file(&self, len: usize) -> &Self {
            std::fs::write(self.target(), vec![0; len]).unwrap();
            self
        }
        fn data(&self, len: usize) -> &Self {
            std::fs::write(data_path(&self.target()), vec![0; len]).unwrap();
            self
        }
        fn state(&self, size: u64, validator: &str) -> &Self {
            State::new("u".into(), size, Some(validator.into())).save(&state_path(&self.target())).unwrap();
            self
        }
        fn decide(&self, size: Option<u64>, resumable: bool, mode: ExistingMode) -> Result<Action, ExistingError> {
            decide(&self.target(), size, Some("v1"), "u", resumable, mode)
        }
        fn err(&self, size: Option<u64>, mode: ExistingMode) -> String {
            self.decide(size, true, mode).unwrap_err().to_string()
        }
    }

    #[test]
    fn nothing_there() {
        for mode in [Resume, Refuse, Overwrite] {
            assert!(matches!(Dir::new().decide(Some(10), true, mode), Ok(Action::Fresh)));
        }
    }

    #[test]
    fn complete_file() {
        let d = Dir::new();
        assert!(matches!(d.file(10).decide(Some(10), true, Resume), Ok(Action::AlreadyDownloaded)));
    }

    #[test]
    fn unfinished_with_state() {
        let d = Dir::new();
        d.data(10).state(10, "v1");
        assert!(matches!(d.decide(Some(10), true, Resume), Ok(Action::Resume(s)) if s.size == 10));
        assert!(matches!(d.decide(Some(10), false, Resume), Ok(Action::Fresh)));
    }

    #[test]
    fn server_file_changed() {
        let d = Dir::new();
        d.data(10).state(10, "v1");
        assert!(d.err(Some(11), Resume).contains("--overwrite=true"));
        d.state(10, "v0");
        assert!(d.err(Some(10), Resume).contains("--overwrite=true"));
    }

    #[test]
    fn data_without_state_is_not_trusted() {
        let d = Dir::new();
        d.data(10);
        assert!(d.err(Some(10), Resume).contains("state"));
        // Left by a crash before anything was written.
        d.data(0);
        assert!(matches!(d.decide(Some(10), true, Resume), Ok(Action::Fresh)));
    }

    #[test]
    fn state_claiming_more_than_the_data_holds() {
        let d = Dir::new();
        d.data(3);
        let mut state = State::new("u".into(), 10, Some("v1".into()));
        state.done.insert(0..8);
        state.save(&state_path(&d.target())).unwrap();
        assert!(d.err(Some(10), Resume).contains("shorter"));
    }

    #[test]
    fn refuse_ignores_an_empty_data_file() {
        let d = Dir::new();
        d.data(0);
        assert!(matches!(d.decide(Some(10), true, Refuse), Ok(Action::Fresh)));
    }

    #[test]
    fn marker_of_a_download_that_cannot_resume() {
        let d = Dir::new();
        d.data(3);
        let mut state = State::new("u".into(), 0, None);
        state.resumable = false;
        state.save(&state_path(&d.target())).unwrap();
        assert!(matches!(d.decide(Some(10), true, Resume), Ok(Action::Fresh)));
    }

    #[test]
    fn damaged_state() {
        let d = Dir::new();
        d.data(10);
        std::fs::write(state_path(&d.target()), "junk").unwrap();
        assert!(d.err(Some(10), Resume).contains("damaged"));
    }

    #[test]
    fn shorter_file_is_left_alone() {
        let d = Dir::new();
        d.file(4);
        assert!(d.err(Some(10), Resume).contains("--overwrite=true"));
    }

    #[test]
    fn larger_or_unknown_size() {
        let d = Dir::new();
        d.file(20);
        assert!(d.decide(Some(10), true, Resume).is_err());
        assert!(d.decide(None, false, Resume).is_err());
    }

    #[test]
    fn both_file_and_unfinished_download() {
        let d = Dir::new();
        d.file(4).data(10).state(10, "v1");
        assert!(d.decide(Some(10), true, Resume).is_err());
    }

    #[test]
    fn refuse_and_overwrite() {
        let d = Dir::new();
        d.file(10);
        assert!(d.err(Some(10), Refuse).contains("exists"));
        assert!(matches!(d.decide(Some(10), true, Overwrite), Ok(Action::Fresh)));
        let d = Dir::new();
        d.data(10);
        assert!(d.err(Some(10), Refuse).contains("exists"));
        assert!(matches!(d.decide(Some(10), true, Overwrite), Ok(Action::Fresh)));
    }

    #[test]
    fn folder_in_the_way() {
        let d = Dir::new();
        std::fs::create_dir(d.target()).unwrap();
        assert!(d.decide(Some(10), true, Overwrite).is_err());
    }

    #[test]
    fn deciding_changes_nothing() {
        let d = Dir::new();
        d.file(4);
        assert!(d.decide(Some(10), true, Resume).is_err());
        assert!(d.target().exists() && !data_path(&d.target()).exists());
    }
}
