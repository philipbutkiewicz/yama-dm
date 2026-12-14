// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Rolling write-back buffers for torrents, whose pieces arrive in any order
//! and are read back (to be checked, and shared) before they reach the disk.
//!
//! Writes collect in the filling buffer. A full one goes to the disk thread
//! while a new one fills; with all of them waiting, `write` blocks.

use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::io;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use crate::ranges::RangeSet;
use crate::sys;

/// No single write is larger than this, which bounds the search for overlaps.
const LARGEST: u64 = 1 << 20;

type Writes = BTreeMap<(usize, u64), Vec<u8>>;

#[derive(Default)]
struct State {
    filling: Writes,
    bytes: usize,
    /// Full buffers, oldest first; the front one is being written.
    queue: VecDeque<Arc<Writes>>,
    files: Vec<Option<Arc<File>>>,
    written: Vec<RangeSet>,
    total_written: u64,
    error: Option<(io::ErrorKind, String)>,
    closed: bool,
}

#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    changed: Condvar,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wait<'a>(&self, state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        self.changed.wait(state).unwrap_or_else(|e| e.into_inner())
    }
}

pub struct WriteCache {
    size: usize,
    count: usize,
    shared: Arc<Shared>,
}

fn failure(state: &State) -> io::Result<()> {
    match &state.error {
        Some((kind, message)) => Err(io::Error::new(*kind, format!("writing to disk failed: {message}"))),
        None => Ok(()),
    }
}

/// Copies what `writes` holds of `offset..` of `file` over `buffer`.
fn overlay(writes: &Writes, file: usize, offset: u64, buffer: &mut [u8]) {
    let end = offset + buffer.len() as u64;
    for (&(_, at), data) in writes.range((file, offset.saturating_sub(LARGEST))..(file, end)) {
        let from = at.max(offset);
        let to = (at + data.len() as u64).min(end);
        if from < to {
            buffer[(from - offset) as usize..(to - offset) as usize]
                .copy_from_slice(&data[(from - at) as usize..(to - at) as usize]);
        }
    }
}

impl WriteCache {
    pub fn new(size: usize, count: usize) -> WriteCache {
        WriteCache { size: size.max(1), count: count.max(1), shared: Arc::default() }
    }

    /// Takes a file to write to and returns its number.
    pub fn add(&self, file: File) -> usize {
        let mut s = self.shared.lock();
        s.files.push(Some(Arc::new(file)));
        s.written.push(RangeSet::default());
        let id = s.files.len() - 1;
        if id == 0 {
            let shared = self.shared.clone();
            // A failure to start shows up as a flush that never needed it.
            let spawned = std::thread::Builder::new().name("yama-dm-cache".into()).spawn(move || disk_thread(&shared));
            if let Err(e) = spawned {
                s.error = Some((e.kind(), e.to_string()));
            }
        }
        id
    }

    pub fn write(&self, file: usize, offset: u64, data: &[u8]) -> io::Result<()> {
        for (i, chunk) in data.chunks(LARGEST as usize).enumerate() {
            let at = offset + i as u64 * LARGEST;
            let mut s = self.shared.lock();
            while s.queue.len() >= self.count && s.error.is_none() {
                s = self.shared.wait(s);
            }
            failure(&s)?;
            s.bytes += chunk.len();
            if let Some(old) = s.filling.insert((file, at), chunk.to_vec()) {
                s.bytes -= old.len();
            }
            if s.bytes >= self.size {
                self.seal(&mut s);
            }
        }
        Ok(())
    }

    fn seal(&self, s: &mut State) {
        if !s.filling.is_empty() {
            let full = std::mem::take(&mut s.filling);
            s.queue.push_back(Arc::new(full));
            s.bytes = 0;
            self.shared.changed.notify_all();
        }
    }

    /// Fills `buffer` with what the file holds at `offset`, written or not.
    pub fn read(&self, file: usize, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        // Taken before the disk is read: what leaves the queue after this is
        // then either on disk or still in these copies.
        let (handle, queued, filling) = {
            let s = self.shared.lock();
            let handle = s.files.get(file).cloned().flatten().ok_or_else(|| io::Error::other("file is closed"))?;
            let mut filling = vec![0; buffer.len()];
            let mut covered = vec![0; buffer.len()];
            overlay(&s.filling, file, offset, &mut filling);
            let marks: Writes = s
                .filling
                .range((file, offset.saturating_sub(LARGEST))..(file, offset + buffer.len() as u64))
                .map(|(k, v)| (*k, vec![1; v.len()]))
                .collect();
            overlay(&marks, file, offset, &mut covered);
            (handle, s.queue.iter().cloned().collect::<Vec<_>>(), (filling, covered))
        };
        let mut have = 0;
        while have < buffer.len() {
            match sys::read_at(&handle, &mut buffer[have..], offset + have as u64) {
                Ok(0) => break,
                Ok(n) => have += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        buffer[have..].fill(0);
        for writes in &queued {
            overlay(writes, file, offset, buffer);
        }
        let (filling, covered) = filling;
        for ((byte, new), is_new) in buffer.iter_mut().zip(filling).zip(covered) {
            if is_new == 1 {
                *byte = new;
            }
        }
        Ok(())
    }

    /// Writes out everything and waits until it is synced.
    pub fn flush(&self) -> io::Result<()> {
        let mut s = self.shared.lock();
        self.seal(&mut s);
        while !s.queue.is_empty() && s.error.is_none() {
            s = self.shared.wait(s);
        }
        failure(&s)?;
        // Only those written to: Windows will not sync a file opened to read.
        let files: Vec<Arc<File>> = s
            .files
            .iter()
            .zip(&s.written)
            .filter(|(_, written)| written.covered() > 0)
            .filter_map(|(file, _)| file.clone())
            .collect();
        drop(s);
        files.iter().try_for_each(|f| sys::sync_file(f))
    }

    /// Drops the cache's handle on a file. Flush first.
    pub fn close(&self, file: usize) {
        if let Some(slot) = self.shared.lock().files.get_mut(file) {
            *slot = None;
        }
    }

    /// Ranges of `file` that have reached the disk.
    pub fn written(&self, file: usize) -> RangeSet {
        self.shared.lock().written.get(file).cloned().unwrap_or_default()
    }

    pub fn bytes_written(&self) -> u64 {
        self.shared.lock().total_written
    }
}

impl Drop for WriteCache {
    fn drop(&mut self) {
        self.shared.lock().closed = true;
        self.shared.changed.notify_all();
    }
}

fn disk_thread(shared: &Shared) {
    let mut joined = Vec::new();
    loop {
        let (writes, files) = {
            let mut s = shared.lock();
            while s.queue.is_empty() {
                if s.closed {
                    return;
                }
                s = shared.wait(s);
            }
            (s.queue[0].clone(), s.files.clone())
        };
        // Neighbouring pieces are written as one.
        let mut done = Vec::new();
        let mut result = Ok(());
        let mut entries = writes.iter().peekable();
        while let Some((&(file, at), data)) = entries.next() {
            joined.clear();
            joined.extend_from_slice(data);
            while joined.len() < 8 << 20
                && let Some((_, next)) = entries.next_if(|(k, _)| **k == (file, at + joined.len() as u64))
            {
                joined.extend_from_slice(next);
            }
            let Some(Some(handle)) = files.get(file) else { continue };
            if let Err(e) = sys::write_all_at(handle, &joined, at) {
                result = Err(e);
                break;
            }
            done.push((file, at..at + joined.len() as u64));
        }
        let mut s = shared.lock();
        if let Err(e) = result {
            s.error = Some((e.kind(), e.to_string()));
        }
        for (file, range) in done {
            s.total_written += range.end - range.start;
            s.written[file].insert(range);
        }
        s.queue.pop_front();
        drop(s);
        shared.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Seek, SeekFrom, Write};

    fn file_with(data: &[u8]) -> (File, File) {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(data).unwrap();
        (file.try_clone().unwrap(), file)
    }

    fn on_disk(mut file: &File) -> Vec<u8> {
        let mut out = Vec::new();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.read_to_end(&mut out).unwrap();
        out
    }

    #[test]
    fn reads_see_what_is_not_written_yet() {
        let cache = WriteCache::new(1 << 20, 2);
        let (ours, theirs) = file_with(b"0123456789");
        let id = cache.add(ours);
        cache.write(id, 2, b"ab").unwrap();
        cache.write(id, 6, b"cd").unwrap();
        cache.write(id, 6, b"CD").unwrap();
        let mut got = [0; 8];
        cache.read(id, 1, &mut got).unwrap();
        assert_eq!(&got, b"1ab45CD8");
        assert_eq!(on_disk(&theirs), b"0123456789", "written before the buffer was full");
        cache.flush().unwrap();
        assert_eq!(on_disk(&theirs), b"01ab45CD89");
        assert_eq!(cache.written(id).covered(), 4);
    }

    #[test]
    fn reads_from_several_threads_do_not_disturb_each_other() {
        let data: Vec<u8> = (0..64u8).flat_map(|i| [i; 4096]).collect();
        let cache = WriteCache::new(1 << 20, 1);
        let (ours, _) = file_with(&data);
        let id = cache.add(ours);
        std::thread::scope(|scope| {
            for t in 0..8u64 {
                let cache = &cache;
                scope.spawn(move || {
                    for i in 0..2000u64 {
                        let block = (t * 7 + i * 13) % 64;
                        let mut got = [0; 4096];
                        cache.read(id, block * 4096, &mut got).unwrap();
                        assert!(got.iter().all(|&b| b == block as u8), "read block {} as {}", block, got[0]);
                    }
                });
            }
        });
    }

    #[test]
    fn full_buffers_are_written_while_new_ones_fill() {
        let cache = WriteCache::new(64, 2);
        let (ours, theirs) = file_with(&[0; 1000]);
        let id = cache.add(ours);
        for i in (0..100u64).rev() {
            cache.write(id, i * 10, &[i as u8; 10]).unwrap();
            let mut got = [0; 10];
            cache.read(id, i * 10, &mut got).unwrap();
            assert_eq!(got, [i as u8; 10]);
        }
        cache.flush().unwrap();
        let expected: Vec<u8> = (0..100u8).flat_map(|i| [i; 10]).collect();
        assert_eq!(on_disk(&theirs), expected);
    }

    #[cfg(unix)]
    #[test]
    fn a_failed_write_is_reported() {
        let cache = WriteCache::new(4, 1);
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("f"), "x").unwrap();
        // Opened for reading only, so writing to it fails.
        let id = cache.add(File::open(dir.path().join("f")).unwrap());
        cache.write(id, 0, b"12345678").unwrap();
        assert!(cache.flush().unwrap_err().to_string().contains("writing to disk failed"));
        assert!(cache.write(id, 0, b"1").is_err());
    }
}
