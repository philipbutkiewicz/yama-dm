// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Rolling write-back buffers shared by all downloads.
//!
//! Incoming bytes are appended to the filling buffer. A full buffer goes to the
//! disk thread while a free one takes over; with none free, `push` waits.

use std::collections::HashMap;
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::Notify;

use crate::ranges::RangeSet;
use crate::state::State;
use crate::writer::{self, Msg, Sink};

pub type FileId = u64;

/// Ranges made durable for one file by one buffer, or why not.
pub(crate) type FileResult = (FileId, Result<Vec<Range<u64>>, WriteError>);

#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct WriteError {
    message: String,
}

impl From<io::Error> for WriteError {
    fn from(e: io::Error) -> Self {
        Self { message: format!("writing to disk failed: {e}") }
    }
}

impl WriteError {
    fn new(message: &str) -> Self {
        Self { message: message.into() }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BufferStatus {
    Free,
    /// Percent full.
    Filling(u8),
    Writing,
}

pub(crate) struct Extent {
    pub file: FileId,
    pub offset: u64,
    /// Position in the buffer.
    pub at: usize,
    pub len: usize,
}

pub(crate) struct Buffer {
    pub data: Vec<u8>,
    pub extents: Vec<Extent>,
}

#[derive(Default)]
struct FileEntry {
    error: Option<WriteError>,
    written: RangeSet,
}

#[derive(Default)]
struct PoolState {
    filling: Option<Buffer>,
    free: Vec<Buffer>,
    allocated: usize,
    writing: usize,
    sealed: u64,
    completed: u64,
    bytes_written: u64,
    next_file: FileId,
    files: HashMap<FileId, FileEntry>,
}

pub(crate) struct Shared {
    state: Mutex<PoolState>,
    changed: Notify,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, PoolState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Called by the disk thread when a buffer is finished.
    pub(crate) fn written(&self, buffer: Buffer, seq: u64, results: Vec<FileResult>) {
        let buffer_length = results
            .iter()
            .filter_map(|(_, r)| r.as_ref().ok())
            .flatten()
            .map(|r| r.end - r.start)
            .sum::<u64>();
        let mut s = self.lock();
        for (id, result) in results {
            let Some(entry) = s.files.get_mut(&id) else { continue };
            match result {
                Ok(ranges) => ranges.into_iter().for_each(|r| entry.written.insert(r)),
                Err(e) => entry.error = Some(e),
            }
        }
        s.bytes_written += buffer_length;
        s.completed = seq;
        s.writing -= 1;
        s.free.push(buffer);
        drop(s);
        self.changed.notify_waiters();
    }
}

/// Cheap to clone; all clones are the same pool.
#[derive(Clone)]
pub struct BufferPool {
    size: usize,
    count: usize,
    shared: Arc<Shared>,
    tx: Sender<Msg>,
}

impl BufferPool {
    pub fn new(size: usize, count: usize) -> BufferPool {
        let shared = Arc::new(Shared { state: Mutex::default(), changed: Notify::new() });
        let (tx, rx) = channel();
        let for_writer = shared.clone();
        std::thread::Builder::new()
            .name("yama-dm-disk".into())
            .spawn(move || writer::run(rx, for_writer))
            .expect("cannot start the disk thread");
        BufferPool { size: size.max(1), count: count.max(1), shared, tx }
    }

    pub fn register(&self, sink: Box<dyn Sink>, state: Option<(PathBuf, State)>) -> FileId {
        let mut s = self.shared.lock();
        let id = s.next_file;
        s.next_file += 1;
        s.files.insert(id, FileEntry::default());
        // Sent under the lock so it precedes any write for this file.
        let _ = self.tx.send(Msg::Register(id, sink, state));
        id
    }

    /// Copies `data`, bound for `offset` of `file`, into the buffers.
    pub async fn push(&self, file: FileId, mut offset: u64, mut data: &[u8]) -> Result<(), WriteError> {
        while !data.is_empty() {
            let changed = self.shared.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut s = self.shared.lock();
                Self::check(&s, file)?;
                if let Some(mut buffer) = self.take_filling(&mut s)? {
                    let at = buffer.data.len();
                    let len = data.len().min(self.size - at);
                    buffer.data.extend_from_slice(&data[..len]);
                    match buffer.extents.last_mut() {
                        Some(e) if e.file == file && e.offset + e.len as u64 == offset => e.len += len,
                        _ => buffer.extents.push(Extent { file, offset, at, len }),
                    }
                    offset += len as u64;
                    data = &data[len..];
                    if buffer.data.len() == self.size {
                        self.seal(&mut s, buffer)?;
                    } else {
                        s.filling = Some(buffer);
                    }
                    continue;
                }
            }
            changed.await;
        }
        Ok(())
    }

    fn check(s: &PoolState, file: FileId) -> Result<(), WriteError> {
        match s.files.get(&file) {
            Some(FileEntry { error: Some(e), .. }) => Err(e.clone()),
            Some(_) => Ok(()),
            None => Err(WriteError::new("file is not registered")),
        }
    }

    /// The filling buffer, a free one, or a new one; `None` if all are in use.
    fn take_filling(&self, s: &mut PoolState) -> Result<Option<Buffer>, WriteError> {
        if let Some(buffer) = s.filling.take().or_else(|| s.free.pop()) {
            return Ok(Some(buffer));
        }
        if s.allocated == self.count {
            return Ok(None);
        }
        let mut data = Vec::new();
        data.try_reserve_exact(self.size)
            .map_err(|_| WriteError::new("out of memory allocating a buffer; lower --memory-buffer-size"))?;
        s.allocated += 1;
        Ok(Some(Buffer { data, extents: Vec::new() }))
    }

    fn seal(&self, s: &mut PoolState, buffer: Buffer) -> Result<(), WriteError> {
        s.sealed += 1;
        s.writing += 1;
        self.tx.send(Msg::Write(buffer, s.sealed)).map_err(|_| WriteError::new("the disk thread has stopped"))
    }

    /// Writes whatever `file` still has in memory and waits until it is synced.
    pub async fn flush(&self, file: FileId) -> Result<(), WriteError> {
        let target = {
            let mut s = self.shared.lock();
            if s.filling.as_ref().is_some_and(|b| b.extents.iter().any(|e| e.file == file)) {
                let buffer = s.filling.take().expect("checked above");
                self.seal(&mut s, buffer)?;
            }
            s.sealed
        };
        loop {
            let changed = self.shared.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let s = self.shared.lock();
                if s.completed >= target {
                    return Self::check(&s, file);
                }
            }
            changed.await;
        }
    }

    pub fn written(&self, file: FileId) -> RangeSet {
        self.shared.lock().files.get(&file).map(|f| f.written.clone()).unwrap_or_default()
    }

    /// Bytes made durable so far.
    pub fn bytes_written(&self) -> u64 {
        self.shared.lock().bytes_written
    }

    pub fn buffers(&self) -> Vec<BufferStatus> {
        let s = self.shared.lock();
        let mut out = vec![BufferStatus::Writing; s.writing];
        if let Some(b) = &s.filling {
            out.push(BufferStatus::Filling((b.data.len() * 100 / self.size) as u8));
        }
        out.resize(self.count, BufferStatus::Free);
        out
    }

    /// Forgets a file and drops its sink. Flush it first.
    pub fn close(&self, file: FileId) {
        self.shared.lock().files.remove(&file);
        let _ = self.tx.send(Msg::Close(file));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::State;
    use crate::writer::Sink;
    use std::io;
    use std::sync::{Arc, Condvar, Mutex};
    use std::time::Duration;

    const M: usize = 1 << 20;

    #[derive(Default)]
    struct Fake {
        writes: Mutex<Vec<(u64, Vec<u8>)>>,
        blocked: Mutex<bool>,
        unblock: Condvar,
        fail: bool,
        state_path: Option<std::path::PathBuf>,
        done_at_sync: Mutex<Vec<u64>>,
    }

    #[derive(Clone, Default)]
    struct FakeSink(Arc<Fake>);

    impl FakeSink {
        fn set_blocked(&self, v: bool) {
            *self.0.blocked.lock().unwrap() = v;
            self.0.unblock.notify_all();
        }
        fn writes(&self) -> Vec<(u64, usize)> {
            self.0.writes.lock().unwrap().iter().map(|(o, d)| (*o, d.len())).collect()
        }
    }

    impl Sink for FakeSink {
        fn write_at(&self, data: &[u8], offset: u64) -> io::Result<()> {
            let mut blocked = self.0.blocked.lock().unwrap();
            while *blocked {
                blocked = self.0.unblock.wait(blocked).unwrap();
            }
            if self.0.fail {
                return Err(io::Error::new(io::ErrorKind::StorageFull, "no space left on device"));
            }
            self.0.writes.lock().unwrap().push((offset, data.to_vec()));
            Ok(())
        }
        fn sync(&self) -> io::Result<()> {
            if let Some(p) = &self.0.state_path {
                self.0.done_at_sync.lock().unwrap().push(State::load(p).unwrap().done.covered());
            }
            Ok(())
        }
    }

    async fn within<F: Future>(f: F) -> F::Output {
        tokio::time::timeout(Duration::from_secs(2), f).await.expect("timed out")
    }

    async fn pends<F: Future>(f: std::pin::Pin<&mut F>) -> bool {
        tokio::time::timeout(Duration::from_millis(200), f).await.is_err()
    }

    #[tokio::test]
    async fn writes_only_when_full() {
        let pool = BufferPool::new(M, 2);
        let sink = FakeSink::default();
        let f = pool.register(Box::new(sink.clone()), None);
        pool.push(f, 0, &vec![1; M / 2]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(sink.writes(), []);
        assert_eq!(pool.buffers(), [BufferStatus::Filling(50), BufferStatus::Free]);
        pool.push(f, (M / 2) as u64, &vec![2; M / 2]).await.unwrap();
        within(pool.flush(f)).await.unwrap();
        assert_eq!(sink.writes(), [(0, M)]);
        assert_eq!(pool.buffers(), [BufferStatus::Free, BufferStatus::Free]);
    }

    #[tokio::test]
    async fn flush_writes_partial() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s");
        let state = State::new("u".into(), 100, None);
        state.save(&path).unwrap();
        let pool = BufferPool::new(M, 1);
        let f = pool.register(Box::new(FakeSink::default()), Some((path.clone(), state)));
        pool.push(f, 0, &[7; 10]).await.unwrap();
        within(pool.flush(f)).await.unwrap();
        assert_eq!(pool.written(f).covered_in(0..10), 10);
        assert_eq!(State::load(&path).unwrap().done.covered(), 10);
    }

    #[tokio::test]
    async fn interleaved_pieces_are_joined() {
        let pool = BufferPool::new(M, 1);
        let sink = FakeSink::default();
        let f = pool.register(Box::new(sink.clone()), None);
        pool.push(f, 100, b"cc").await.unwrap();
        pool.push(f, 0, b"aa").await.unwrap();
        pool.push(f, 102, b"dd").await.unwrap();
        pool.push(f, 2, b"bb").await.unwrap();
        within(pool.flush(f)).await.unwrap();
        let writes = sink.0.writes.lock().unwrap().clone();
        assert_eq!(writes, [(0, b"aabb".to_vec()), (100, b"ccdd".to_vec())]);
    }

    #[tokio::test]
    async fn network_continues_while_writing() {
        let pool = BufferPool::new(M, 2);
        let sink = FakeSink::default();
        sink.set_blocked(true);
        let f = pool.register(Box::new(sink.clone()), None);
        within(pool.push(f, 0, &vec![0; 2 * M])).await.unwrap();
        let mut third = std::pin::pin!(pool.push(f, 2 * M as u64, &[1]));
        assert!(pends(third.as_mut()).await);
        assert_eq!(pool.buffers(), [BufferStatus::Writing, BufferStatus::Writing]);
        sink.set_blocked(false);
        within(third).await.unwrap();
    }

    #[tokio::test]
    async fn count_one_waits() {
        let pool = BufferPool::new(M, 1);
        let sink = FakeSink::default();
        sink.set_blocked(true);
        let f = pool.register(Box::new(sink.clone()), None);
        within(pool.push(f, 0, &vec![0; M])).await.unwrap();
        let mut next = std::pin::pin!(pool.push(f, M as u64, &[1]));
        assert!(pends(next.as_mut()).await);
        sink.set_blocked(false);
        within(next).await.unwrap();
    }

    #[tokio::test]
    async fn disk_full_poisons_only_that_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s");
        let state = State::new("u".into(), 100, None);
        state.save(&path).unwrap();
        let pool = BufferPool::new(M, 1);
        let bad = FakeSink(Arc::new(Fake { fail: true, ..Fake::default() }));
        let good = FakeSink::default();
        let a = pool.register(Box::new(bad), Some((path.clone(), state)));
        let b = pool.register(Box::new(good.clone()), None);
        pool.push(a, 0, &[1; 10]).await.unwrap();
        pool.push(b, 0, &[2; 10]).await.unwrap();
        let err = within(pool.flush(a)).await.unwrap_err();
        assert!(err.to_string().to_lowercase().contains("space"), "{err}");
        assert!(within(pool.push(a, 10, &[1])).await.is_err());
        assert_eq!(State::load(&path).unwrap().done.covered(), 0);
        within(pool.flush(b)).await.unwrap();
        assert_eq!(good.writes(), [(0, 10)]);
    }

    #[tokio::test]
    async fn state_after_sync() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s");
        let state = State::new("u".into(), 100, None);
        state.save(&path).unwrap();
        let pool = BufferPool::new(M, 1);
        let sink = FakeSink(Arc::new(Fake { state_path: Some(path.clone()), ..Fake::default() }));
        let f = pool.register(Box::new(sink.clone()), Some((path.clone(), state)));
        pool.push(f, 0, &[1; 10]).await.unwrap();
        within(pool.flush(f)).await.unwrap();
        assert_eq!(*sink.0.done_at_sync.lock().unwrap(), [0]);
        assert_eq!(State::load(&path).unwrap().done.covered(), 10);
    }
}
