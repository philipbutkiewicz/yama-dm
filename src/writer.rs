// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! The disk thread: writes sealed buffers, syncs, then records what is safe.

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::Receiver;

use crate::buffer::{Buffer, Extent, FileId, FileResult, Shared, WriteError};
use crate::state::State;
use crate::sys;

/// Where one file's bytes go.
pub trait Sink: Send + 'static {
    fn write_at(&self, data: &[u8], offset: u64) -> io::Result<()>;
    fn sync(&self) -> io::Result<()>;
}

impl Sink for File {
    fn write_at(&self, data: &[u8], offset: u64) -> io::Result<()> {
        sys::write_all_at(self, data, offset)
    }

    fn sync(&self) -> io::Result<()> {
        sys::sync_file(self)
    }
}

pub(crate) enum Msg {
    Register(FileId, Box<dyn Sink>, Option<(PathBuf, State)>),
    Write(Buffer, u64),
    Close(FileId),
}

struct Target {
    sink: Box<dyn Sink>,
    state: Option<(PathBuf, State)>,
    failed: bool,
}

/// Largest single write assembled from separate pieces.
const JOIN_LIMIT: usize = 8 << 20;

pub(crate) fn run(rx: Receiver<Msg>, shared: Arc<Shared>) {
    let mut targets: HashMap<FileId, Target> = HashMap::new();
    let mut scratch = Vec::new();
    while let Ok(msg) = rx.recv() {
        match msg {
            Msg::Register(id, sink, state) => {
                targets.insert(id, Target { sink, state, failed: false });
            }
            Msg::Close(id) => {
                targets.remove(&id);
            }
            Msg::Write(mut buffer, seq) => {
                let results = write_buffer(&mut targets, &mut buffer, &mut scratch);
                buffer.data.clear();
                buffer.extents.clear();
                shared.written(buffer, seq, results);
            }
        }
    }
}

fn write_buffer(targets: &mut HashMap<FileId, Target>, buffer: &mut Buffer, scratch: &mut Vec<u8>) -> Vec<FileResult> {
    buffer.extents.sort_unstable_by_key(|e| (e.file, e.offset));
    let mut results = Vec::new();
    for extents in buffer.extents.chunk_by(|a, b| a.file == b.file) {
        let id = extents[0].file;
        let Some(target) = targets.get_mut(&id).filter(|t| !t.failed) else {
            continue;
        };
        let result = write_file(target, &buffer.data, extents, scratch);
        target.failed = result.is_err();
        results.push((id, result.map_err(WriteError::from)));
    }
    results
}

/// Writes one file's pieces, joining neighbours, then syncs and saves state.
fn write_file(target: &mut Target, data: &[u8], extents: &[Extent], scratch: &mut Vec<u8>) -> io::Result<Vec<Range<u64>>> {
    let mut done = Vec::new();
    let mut i = 0;
    while i < extents.len() {
        let start = extents[i].offset;
        let mut end = start;
        let mut j = i;
        while j < extents.len() && extents[j].offset == end && (j == i || (end - start) as usize + extents[j].len <= JOIN_LIMIT) {
            end += extents[j].len as u64;
            j += 1;
        }
        let run = &extents[i..j];
        // Pieces that are also neighbours in memory need no copy.
        if run.windows(2).all(|w| w[0].at + w[0].len == w[1].at) {
            let from = run[0].at;
            target.sink.write_at(&data[from..from + (end - start) as usize], start)?;
        } else {
            scratch.clear();
            for e in run {
                scratch.extend_from_slice(&data[e.at..e.at + e.len]);
            }
            target.sink.write_at(scratch, start)?;
        }
        done.push(start..end);
        i = j;
    }
    target.sink.sync()?;
    if let Some((path, state)) = &mut target.state {
        for r in &done {
            state.done.insert(r.clone());
        }
        state.save(path).map_err(io::Error::other)?;
    }
    Ok(done)
}
