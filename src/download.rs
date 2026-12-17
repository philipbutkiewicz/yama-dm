// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! One download from probe to renamed file.

use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::alloc::{allocate, needs_in_order};
use crate::buffer::{BufferPool, FileId, WriteError};
use crate::cli::{Config, ExistingMode};
use crate::log;
use crate::existing::{Action, ExistingError, decide};
use crate::naming::{data_path, state_path};
use crate::ranges::RangeSet;
use crate::scheduler::{Claim, Scheduler, ordered_piece};
use crate::source::{Body, FetchError, RemoteInfo, Source};
use crate::state::{State, StateError};
use crate::sys::rename_new;

/// Smallest piece worth taking from a busy connection.
const MIN_PIECE: u64 = 1 << 20;


fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Done,
    AlreadyDownloaded,
    Interrupted,
}

#[derive(Debug, thiserror::Error)]
pub enum DownloadError {
    #[error(transparent)]
    Existing(#[from] ExistingError),
    #[error(transparent)]
    Fetch(#[from] FetchError),
    #[error(transparent)]
    Write(#[from] WriteError),
    #[error(transparent)]
    State(#[from] StateError),
    #[error("{0}: {1}")]
    Io(String, io::Error),
    #[error("{0} is being downloaded by another yama-dm process")]
    Locked(String),
    #[error("checksum mismatch: the downloaded data was wrong and has been removed")]
    Checksum,
    #[error("{0} exists but its checksum differs (use --overwrite=true to replace it)")]
    ExistingChecksum(String),
    #[error("{0} appeared during the download; the data is kept in the .yama-dm file")]
    TargetAppeared(String),
}

fn io_at(path: &Path) -> impl FnOnce(io::Error) -> DownloadError + '_ {
    move |e| DownloadError::Io(path.display().to_string(), e)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Status {
    #[default]
    Waiting,
    Allocating(u64),
    Verifying,
    Downloading,
    Finished(Outcome),
    Failed(String),
}

#[derive(Default)]
struct Shown {
    name: String,
    size: Option<u64>,
    status: Status,
    received: RangeSet,
    /// On disk from earlier runs, or everything once the file is closed.
    written: RangeSet,
    file: Option<(BufferPool, FileId)>,
    notices: Vec<String>,
    samples: VecDeque<(Instant, u64)>,
}

/// What the display may ask about one download.
#[derive(Default)]
pub struct Progress {
    shown: Mutex<Shown>,
    fetched: AtomicU64,
}

impl Progress {
    pub fn name(&self) -> String {
        lock(&self.shown).name.clone()
    }

    pub fn set_name(&self, name: &str) {
        lock(&self.shown).name = name.to_string();
    }

    pub fn size(&self) -> Option<u64> {
        lock(&self.shown).size
    }

    pub fn status(&self) -> Status {
        lock(&self.shown).status.clone()
    }

    pub fn set_status(&self, status: Status) {
        lock(&self.shown).status = status;
    }

    pub fn received(&self) -> RangeSet {
        lock(&self.shown).received.clone()
    }

    pub fn written(&self) -> RangeSet {
        let shown = lock(&self.shown);
        let mut written = shown.written.clone();
        if let Some((pool, id)) = &shown.file {
            for (start, end) in <Vec<(u64, u64)>>::from(pool.written(*id)) {
                written.insert(start..end);
            }
        }
        written
    }

    /// Bytes per second over the last few seconds.
    pub fn speed(&self) -> u64 {
        let now = Instant::now();
        let total = self.fetched.load(Ordering::Relaxed);
        let samples = &mut lock(&self.shown).samples;
        samples.push_back((now, total));
        while samples.len() > 2 && now - samples[1].0 >= Duration::from_secs(3) {
            samples.pop_front();
        }
        let (then, before) = samples[0];
        let seconds = (now - then).as_secs_f64();
        if seconds < 0.05 { 0 } else { ((total - before) as f64 / seconds) as u64 }
    }

    fn notice(&self, message: String) {
        log::line(&message);
        lock(&self.shown).notices.push(message);
    }

    pub fn take_notices(&self) -> Vec<String> {
        std::mem::take(&mut lock(&self.shown).notices)
    }

    /// For downloads that report where they stand as a whole.
    pub(crate) fn show(&self, size: u64, received: RangeSet, written: RangeSet) {
        let mut shown = lock(&self.shown);
        shown.size = Some(size);
        shown.received = received;
        shown.written = written;
    }

    pub(crate) fn got(&self, at: u64, len: u64) {
        lock(&self.shown).received.insert(at..at + len);
        self.fetched.fetch_add(len, Ordering::Relaxed);
    }
}

/// Connection counts per `host:port`, shared by all downloads.
pub struct ServerLimits {
    per_server: usize,
    /// (limit, in use)
    servers: Mutex<HashMap<String, (usize, usize)>>,
    changed: Notify,
}

pub struct Permit {
    limits: Arc<ServerLimits>,
    key: String,
}

impl Drop for Permit {
    fn drop(&mut self) {
        if let Some(server) = lock(&self.limits.servers).get_mut(&self.key) {
            server.1 -= 1;
        }
        self.limits.changed.notify_waiters();
    }
}

impl ServerLimits {
    pub fn new(per_server: usize) -> ServerLimits {
        ServerLimits { per_server: per_server.max(1), servers: Mutex::default(), changed: Notify::new() }
    }

    pub async fn acquire(self: &Arc<Self>, key: &str) -> Permit {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut servers = lock(&self.servers);
                let server = servers.entry(key.to_string()).or_insert((self.per_server, 0));
                if server.1 < server.0 {
                    server.1 += 1;
                    return Permit { limits: self.clone(), key: key.to_string() };
                }
            }
            changed.await;
        }
    }

    /// The server turned a connection away. Call while still holding its
    /// permit. Returns false if the limit could not go lower.
    pub fn refused(&self, key: &str) -> bool {
        let mut servers = lock(&self.servers);
        let Some(server) = servers.get_mut(key) else {
            return false;
        };
        let lower = server.0.min(server.1).saturating_sub(1).max(1);
        let reduced = lower < server.0;
        server.0 = lower;
        reduced
    }
}

pub fn server_key(url: &Url) -> String {
    format!("{}:{}", url.host_str().unwrap_or(""), crate::net::port_of(url))
}

#[derive(Clone)]
pub struct Ctx {
    pub config: Arc<Config>,
    pub pool: BufferPool,
    pub limits: Arc<ServerLimits>,
    pub cancel: CancellationToken,
}

/// Counts attempts that made no progress and says how long to wait.
struct Tries {
    failed: u32,
    max: u32,
}

impl Tries {
    fn new(max: u32) -> Tries {
        Tries { failed: 0, max }
    }

    fn after(&mut self, error: FetchError, lowered_limit: bool) -> Result<Duration, FetchError> {
        log::line(&format!("connection problem (attempt {} of {}): {error}", self.failed + 1, self.max));
        match error {
            FetchError::Refused(_) if lowered_limit => Ok(Duration::from_secs(1)),
            FetchError::Retry(_) | FetchError::Refused(_) | FetchError::Expired(_) => {
                self.failed += 1;
                if self.failed >= self.max {
                    return Err(error);
                }
                // A renewed link is worth using at once.
                if matches!(error, FetchError::Expired(_)) && self.failed == 1 {
                    return Ok(Duration::ZERO);
                }
                Ok(Duration::from_secs(1 << (self.failed - 1).min(5)).min(Duration::from_secs(30)))
            }
            fatal => Err(fatal),
        }
    }
}

/// Asks the server about the file, retrying like any other request.
pub async fn probe<S: Source>(source: &S, key: &str, ctx: &Ctx) -> Result<RemoteInfo, DownloadError> {
    let mut tries = Tries::new(ctx.config.max_tries);
    loop {
        let permit = ctx.limits.acquire(key).await;
        let error = match source.probe().await {
            Ok(info) => return Ok(info),
            Err(e) => e,
        };
        let lowered = matches!(error, FetchError::Refused(_)) && ctx.limits.refused(key);
        drop(permit);
        tokio::time::sleep(tries.after(error, lowered)?).await;
    }
}

/// Everything the connections of one download share.
struct Job<S> {
    source: Arc<S>,
    /// The latest answer from the server, numbered so it is renewed only once.
    info: Mutex<(u64, RemoteInfo)>,
    renewing: tokio::sync::Mutex<()>,
    ctx: Ctx,
    progress: Arc<Progress>,
    file: FileId,
    key: String,
    scheduler: Mutex<Scheduler>,
    /// Stops the other connections once one has failed.
    abort: CancellationToken,
}

enum PieceError {
    Fetch(FetchError),
    Write(WriteError),
}

impl<S: Source> Job<S> {
    async fn verify(&self) -> Result<(), DownloadError> {
        let (_, info) = self.current();
        let mut tries = Tries::new(self.ctx.config.max_tries);
        loop {
            let permit = self.ctx.limits.acquire(&self.key).await;
            let error = match self.source.verify(&info).await {
                Ok(()) => return Ok(()),
                Err(e) => e,
            };
            let lowered = matches!(error, FetchError::Refused(_)) && self.ctx.limits.refused(&self.key);
            drop(permit);
            tokio::time::sleep(tries.after(error, lowered)?).await;
        }
    }

    fn current(&self) -> (u64, RemoteInfo) {
        lock(&self.info).clone()
    }

    /// Follows the redirect again if `error` says the link from answer
    /// `number` has expired. Returns the error to count.
    async fn renew(&self, error: FetchError, number: u64) -> FetchError {
        if !matches!(error, FetchError::Expired(_)) {
            return error;
        }
        let _one_at_a_time = self.renewing.lock().await;
        let (latest, old) = self.current();
        if latest != number {
            return error;
        }
        match self.source.probe().await {
            Ok(new) if new.size == old.size && new.validator == old.validator => {
                *lock(&self.info) = (latest + 1, new);
                error
            }
            Ok(_) => FetchError::Changed,
            Err(probe_error) => probe_error,
        }
    }

    async fn connection(self: Arc<Self>) -> Result<(), DownloadError> {
        let mut tries = Tries::new(self.ctx.config.max_tries);
        loop {
            let permit = self.ctx.limits.acquire(&self.key).await;
            let Some(claim) = lock(&self.scheduler).claim() else {
                return Ok(());
            };
            let mut received = 0;
            let (number, info) = self.current();
            let result = self.piece(&info, claim, &mut received).await;
            lock(&self.scheduler).release(claim.id);
            if received > 0 {
                tries = Tries::new(self.ctx.config.max_tries);
            }
            match result {
                Ok(()) => {}
                Err(PieceError::Write(e)) => return Err(e.into()),
                Err(PieceError::Fetch(e)) => {
                    let e = self.renew(e, number).await;
                    let lowered = matches!(e, FetchError::Refused(_)) && self.ctx.limits.refused(&self.key);
                    drop(permit);
                    tokio::time::sleep(tries.after(e, lowered)?).await;
                }
            }
        }
    }

    async fn piece(&self, info: &RemoteInfo, claim: Claim, received: &mut u64) -> Result<(), PieceError> {
        let end = lock(&self.scheduler).end_of(claim.id);
        let mut body = self.source.open(info, Some(claim.start..end)).await.map_err(PieceError::Fetch)?;
        let mut at = claim.start;
        loop {
            let Some(chunk) = body.chunk().await.map_err(PieceError::Fetch)? else { break };
            // Another connection may have taken the tail of this piece.
            let (accepted, end) = {
                let mut scheduler = lock(&self.scheduler);
                (scheduler.advance(claim.id, chunk.len() as u64), scheduler.end_of(claim.id))
            };
            if accepted > 0 {
                self.ctx.pool.push(self.file, at, &chunk[..accepted as usize]).await.map_err(PieceError::Write)?;
                self.progress.got(at, accepted);
                at += accepted;
                *received += accepted;
            }
            if at >= end {
                body.done().await;
                return Ok(());
            }
        }
        // A server may answer with less than asked; the rest is asked for next.
        if *received > 0 && body.promised() == Some(*received) {
            return Ok(());
        }
        Err(PieceError::Fetch(FetchError::Retry("connection closed early".into())))
    }

    async fn segmented(self: Arc<Self>) -> Result<(), DownloadError> {
        let mut connections = JoinSet::new();
        for _ in 0..self.ctx.config.split {
            let job = self.clone();
            connections.spawn(async move {
                let abort = job.abort.clone();
                tokio::select! {
                    _ = abort.cancelled() => Ok(()),
                    result = job.connection() => result,
                }
            });
        }
        let mut first_error = None;
        while let Some(joined) = connections.join_next().await {
            let result = joined.unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
            if let Err(e) = result {
                self.abort.cancel();
                first_error.get_or_insert(e);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// One stream from the start, for servers without ranges. Returns the length.
    async fn whole(&self) -> Result<u64, DownloadError> {
        let mut tries = Tries::new(self.ctx.config.max_tries);
        loop {
            let permit = self.ctx.limits.acquire(&self.key).await;
            let (number, info) = self.current();
            let error = match self.stream(&info).await {
                Ok(length) => return Ok(length),
                Err(PieceError::Write(e)) => return Err(e.into()),
                Err(PieceError::Fetch(e)) => self.renew(e, number).await,
            };
            let lowered = matches!(error, FetchError::Refused(_)) && self.ctx.limits.refused(&self.key);
            drop(permit);
            tokio::time::sleep(tries.after(error, lowered)?).await;
            // Keep the writes of two attempts apart.
            self.ctx.pool.flush(self.file).await?;
        }
    }

    async fn stream(&self, info: &RemoteInfo) -> Result<u64, PieceError> {
        let mut body = self.source.open(info, None).await.map_err(PieceError::Fetch)?;
        let limit = info.size.unwrap_or(u64::MAX);
        let mut at = 0;
        while let Some(chunk) = body.chunk().await.map_err(PieceError::Fetch)? {
            let accepted = (chunk.len() as u64).min(limit - at);
            self.ctx.pool.push(self.file, at, &chunk[..accepted as usize]).await.map_err(PieceError::Write)?;
            self.progress.got(at, accepted);
            at += accepted;
            if at == limit {
                break;
            }
        }
        if info.size.is_some_and(|size| at < size) {
            return Err(PieceError::Fetch(FetchError::Retry("connection closed early".into())));
        }
        Ok(at)
    }
}

/// Whether `path` still names the open `file`.
fn still_at(file: &File, path: &Path) -> bool {
    let open = file.try_clone().and_then(same_file::Handle::from_file);
    matches!((open, same_file::Handle::from_path(path)), (Ok(a), Ok(b)) if a == b)
}

fn open_locked(path: &Path) -> Result<File, DownloadError> {
    loop {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(io_at(path))?;
        match file.try_lock() {
            // Its owner may have renamed it away before letting go, and what
            // is locked would then be their finished file.
            Ok(()) if still_at(&file, path) => return Ok(file),
            Ok(()) => continue,
            Err(std::fs::TryLockError::WouldBlock) => return Err(DownloadError::Locked(path.display().to_string())),
            Err(std::fs::TryLockError::Error(e)) => return Err(io_at(path)(e)),
        }
    }
}

/// Releases the lock however the download ends. Closing alone would not: the
/// disk thread holds a copy of the file and drops it in its own time.
struct Unlock(File);

impl Drop for Unlock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// The data file, locked, and what to do with it; `None` if nothing is left
/// to download.
fn claim(
    data: &Path,
    look: impl Fn() -> Result<Action, ExistingError>,
) -> Result<Option<(File, Action)>, DownloadError> {
    if matches!(look()?, Action::AlreadyDownloaded) {
        return Ok(None);
    }
    let created = !data.exists();
    let file = open_locked(data)?;
    let discard = || {
        if created {
            let _ = std::fs::remove_file(data);
        }
    };
    // Look again now that no other yama-dm can change the answer.
    match look() {
        Ok(Action::AlreadyDownloaded) => {
            discard();
            Ok(None)
        }
        Ok(action) => Ok(Some((file, action))),
        Err(e) => {
            discard();
            Err(e.into())
        }
    }
}

fn prepare(info: &RemoteInfo, target: &Path, config: &Config) -> Result<Option<(File, Action)>, DownloadError> {
    let validator = info.validator.as_deref();
    claim(&data_path(target), || {
        decide(target, info.size, validator, info.origin_url.as_str(), info.resumable, config.existing)
    })
}

/// Compares a file with the expected checksum: `None` if there is none, and
/// `false` also when stopped before the end. `locked` is the handle to read if
/// this download holds the file; `path` names it.
async fn check(
    info: &RemoteInfo,
    path: &Path,
    locked: Option<&File>,
    ctx: &Ctx,
    progress: &Progress,
) -> Result<Option<bool>, DownloadError> {
    let Some(expected) = info.checksum.clone() else {
        return Ok(None);
    };
    progress.set_status(Status::Verifying);
    let file = match locked {
        Some(handle) => handle.try_clone(),
        None => File::open(path),
    }
    .map_err(io_at(path))?;
    let cancel = ctx.cancel.clone();
    let matched = tokio::task::spawn_blocking(move || expected.matches(&file, &|| cancel.is_cancelled()))
        .await
        .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
    match matched {
        Ok(matched) => Ok(Some(matched)),
        Err(e) if e.kind() == io::ErrorKind::Interrupted => Ok(Some(false)),
        Err(e) => Err(io_at(path)(e)),
    }
}

pub async fn download<S: Source>(
    source: Arc<S>,
    info: RemoteInfo,
    target: PathBuf,
    ctx: Ctx,
    progress: Arc<Progress>,
) -> Result<Outcome, DownloadError> {
    let result = transfer(source, info, target, ctx, progress.clone()).await;
    progress.set_status(match &result {
        Ok(outcome) => Status::Finished(*outcome),
        Err(e) => Status::Failed(e.to_string()),
    });
    result
}

async fn transfer<S: Source>(
    source: Arc<S>,
    info: RemoteInfo,
    target: PathBuf,
    ctx: Ctx,
    progress: Arc<Progress>,
) -> Result<Outcome, DownloadError> {
    let config = ctx.config.clone();
    lock(&progress.shown).size = info.size;
    let Some((file, action)) = prepare(&info, &target, &config)? else {
        return match check(&info, &target, None, &ctx, &progress).await? {
            Some(true) | None => Ok(Outcome::AlreadyDownloaded),
            Some(false) if ctx.cancel.is_cancelled() => Ok(Outcome::Interrupted),
            Some(false) => Err(DownloadError::ExistingChecksum(target.display().to_string())),
        };
    };
    let data = data_path(&target);
    let _lock = Unlock(file.try_clone().map_err(io_at(&data))?);
    let state_file = state_path(&target);
    // Pieces can only be tracked when they can be asked for again.
    let segmented = info.resumable && info.size.is_some();

    let mut fresh = false;
    let state = match action {
        Action::Resume(state) => Some(state),
        _ => {
            fresh = true;
            if !info.resumable && state_file.exists() {
                progress.notice(format!("{}: the server cannot resume; starting from the beginning", target.display()));
            }
            file.set_len(0).map_err(io_at(&data))?;
            info.size
                .filter(|_| segmented)
                .map(|size| State::new(info.origin_url.to_string(), size, info.validator.clone()))
        }
    };
    match &state {
        Some(state) => state.save(&state_file)?,
        // Marks the .yama-dm file as ours, so a rerun may start it over.
        None => {
            let mut marker = State::new(info.origin_url.to_string(), 0, None);
            marker.resumable = false;
            marker.save(&state_file)?;
        }
    }

    let done = state.as_ref().map(|s| s.done.clone()).unwrap_or_default();
    // Nothing to lose yet, so a stopped or failed preallocation is done again.
    if (fresh || done.covered() == 0) && let Some(size) = info.size {
        // Drops space an earlier run reserved, which APFS would zero-fill.
        file.set_len(0).map_err(io_at(&data))?;
        let handle = file.try_clone().map_err(io_at(&data))?;
        let (path, mode, shown, cancel) = (data.clone(), config.allocation, progress.clone(), ctx.cancel.clone());
        let allocated = tokio::task::spawn_blocking(move || {
            allocate(&handle, &path, size, mode, &|done| {
                shown.set_status(Status::Allocating(done));
                !cancel.is_cancelled()
            })
        })
        .await
        .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
        match allocated {
            Err(e) if e.kind() == io::ErrorKind::Interrupted && ctx.cancel.is_cancelled() => {
                return Ok(Outcome::Interrupted);
            }
            result => result.map_err(io_at(&data))?,
        }
    }

    let sink = Box::new(file.try_clone().map_err(io_at(&data))?);
    let id = ctx.pool.register(sink, state.map(|s| (state_file.clone(), s)));
    {
        let mut shown = lock(&progress.shown);
        shown.status = Status::Downloading;
        shown.received = done.clone();
        shown.written = done.clone();
        shown.file = Some((ctx.pool.clone(), id));
    }

    if let Some(have) = Some(done.covered()).filter(|&n| n > 0) {
        log::line(&format!("{}: resuming with {have} bytes on disk", target.display()));
    }
    let total = info.size.filter(|_| segmented).unwrap_or(0);
    let scheduler = if segmented && needs_in_order(&file) {
        progress.notice(format!(
            "{}: this drive cannot skip ahead without writing zeros, so downloading in order",
            target.display()
        ));
        let piece = ordered_piece(total, config.split, source.ordered_piece());
        Scheduler::in_order(total, &done, piece)
    } else {
        Scheduler::new(total, &done, config.split, MIN_PIECE)
    };

    let job = Arc::new(Job {
        source,
        key: server_key(&info.url),
        scheduler: Mutex::new(scheduler),
        info: Mutex::new((0, info.clone())),
        renewing: tokio::sync::Mutex::new(()),
        ctx: ctx.clone(),
        progress: progress.clone(),
        file: id,
        abort: CancellationToken::new(),
    });
    let size = info.size;
    let fetch = async {
        if size == Some(0) {
            Ok(0)
        } else if segmented {
            job.clone().segmented().await.map(|()| size.unwrap_or(0))
        } else {
            job.whole().await
        }
    };
    let fetched = tokio::select! {
        _ = ctx.cancel.cancelled() => None,
        result = fetch => Some(result),
    };
    job.abort.cancel();

    // Whatever arrived is saved, however the download ended.
    let flushed = ctx.pool.flush(id).await;
    let written = progress.written();
    {
        let mut shown = lock(&progress.shown);
        shown.written = written;
        shown.file = None;
    }
    ctx.pool.close(id);

    let Some(fetched) = fetched else {
        flushed?;
        return Ok(Outcome::Interrupted);
    };
    let length = fetched?;
    flushed?;
    // Asked once more, so that a late change does not pass as a finished file.
    if size != Some(0) {
        job.verify().await?;
    }

    file.set_len(length).map_err(io_at(&data))?;
    let (_, info) = job.current();
    if check(&info, &data, Some(&file), &ctx, &progress).await? == Some(false) {
        if ctx.cancel.is_cancelled() {
            return Ok(Outcome::Interrupted);
        }
        // Resuming would only find it all there and wrong again.
        let _ = std::fs::remove_file(&data);
        let _ = std::fs::remove_file(&state_file);
        return Err(DownloadError::Checksum);
    }
    if config.existing == ExistingMode::Overwrite {
        std::fs::rename(&data, &target).map_err(io_at(&target))?;
    } else {
        rename_new(&data, &target).map_err(|e| match e.kind() {
            io::ErrorKind::AlreadyExists => DownloadError::TargetAppeared(target.display().to_string()),
            _ => io_at(&target)(e),
        })?;
    }
    let _ = std::fs::remove_file(&state_file);
    Ok(Outcome::Done)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    fn temp() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        (dir, path)
    }

    /// Another yama-dm finishes between the first look and the lock.
    #[test]
    fn finished_by_another_process_while_starting() {
        let (_dir, target) = temp();
        let data = data_path(&target);
        let looks = Cell::new(0);
        let claimed = claim(&data, || {
            looks.set(looks.get() + 1);
            Ok(if looks.get() == 1 { Action::Fresh } else { Action::AlreadyDownloaded })
        })
        .unwrap();
        assert!(claimed.is_none());
        assert!(!data.exists(), "left a .yama-dm behind");
    }

    #[test]
    fn a_lock_on_a_renamed_file_is_noticed() {
        let (_dir, path) = temp();
        let file = File::create(&path).unwrap();
        assert!(still_at(&file, &path));
        std::fs::rename(&path, path.with_extension("moved")).unwrap();
        assert!(!still_at(&file, &path));
        File::create(&path).unwrap();
        assert!(!still_at(&file, &path));
    }

    #[test]
    fn final_rename_never_replaces() {
        let (_dir, target) = temp();
        let data = data_path(&target);
        std::fs::write(&data, "new").unwrap();
        std::fs::write(&target, "mine").unwrap();
        let err = rename_new(&data, &target).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&target).unwrap(), b"mine");
        assert!(data.exists());
        std::fs::remove_file(&target).unwrap();
        rename_new(&data, &target).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"new");
        assert!(!data.exists());
    }
}
