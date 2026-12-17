// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! BitTorrent, by way of `librqbit`, with our own storage so that pieces pass
//! through the memory buffers. Uploading happens only while downloading.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use librqbit::api::Api;
use librqbit::storage::{StorageFactory, StorageFactoryExt, TorrentStorage};
use librqbit::{
    AddTorrent, AddTorrentOptions, ListenerMode, ListenerOptions, ManagedTorrentShared, Session, SessionOptions,
    TorrentMetadata,
};

use crate::alloc::allocate;
use crate::cli::{Config, ExistingMode};
use crate::download::{Ctx, Outcome, Progress, Status};
use crate::log;
use crate::naming::{clean, data_path};
use crate::ranges::RangeSet;
use crate::sys;
use crate::writecache::WriteCache;

/// Where a torrent is described.
pub enum Spec {
    Magnet(String),
    /// The contents of a `.torrent` file.
    File(Vec<u8>),
}

/// One file of the torrent on disk.
struct Part {
    /// Its final name.
    target: PathBuf,
    offset: u64,
    length: u64,
    /// Set up once; `None` for the padding some torrents carry.
    open: Option<Open>,
}

struct Open {
    /// Held so that no other yama-dm writes the same file.
    handle: File,
    /// Number in the write cache.
    id: usize,
    /// Already under its final name, so only to be read.
    complete: bool,
}

struct Layout {
    cache: Arc<WriteCache>,
    config: Arc<Config>,
    progress: Arc<Progress>,
    parts: OnceLock<Vec<Part>>,
    wrote: AtomicBool,
    /// Why the files could not be used, which the library reports vaguely.
    refused: Mutex<Option<String>>,
}

#[derive(Clone)]
struct Storage(Arc<Layout>);

struct Factory(Arc<Layout>, Arc<OnceLock<u64>>);

impl StorageFactory for Factory {
    type Storage = Storage;

    fn create(&self, _: &ManagedTorrentShared, metadata: &TorrentMetadata) -> anyhow::Result<Storage> {
        let _ = self.1.set(u64::from(metadata.info.info().piece_length));
        Ok(Storage(self.0.clone()))
    }

    fn clone_box(&self) -> librqbit::storage::BoxStorageFactory {
        Factory(self.0.clone(), self.1.clone()).boxed()
    }
}

/// `name` made of safe parts only; a torrent is not to be trusted with paths.
fn safe(name: &Path) -> anyhow::Result<PathBuf> {
    let mut out = PathBuf::new();
    for part in name.components() {
        let text = part.as_os_str().to_string_lossy();
        out.push(clean(&text).ok_or_else(|| anyhow::anyhow!("unsafe file name in the torrent"))?);
    }
    anyhow::ensure!(!out.as_os_str().is_empty(), "empty file name in the torrent");
    Ok(out)
}

/// Opens the file the data goes to, as the existing-file rules allow.
fn open_part(layout: &Layout, target: &Path, length: u64) -> anyhow::Result<Open> {
    let data = data_path(target);
    let mode = layout.config.existing;
    let found = std::fs::metadata(target).ok();
    let shown = target.display();
    if mode == ExistingMode::Refuse {
        anyhow::ensure!(found.is_none() && !data.exists(), "{shown} already exists");
    }
    if let Some(found) = found
        && mode == ExistingMode::Resume
    {
        anyhow::ensure!(
            found.is_file() && found.len() == length,
            "{shown} already exists and is not the torrent's file (use --overwrite=true to replace it)"
        );
        let handle = File::open(target)?;
        let id = layout.cache.add(handle.try_clone()?);
        return Ok(Open { handle, id, complete: true });
    }
    if let Some(folder) = data.parent() {
        std::fs::create_dir_all(folder)?;
    }
    let handle = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(mode == ExistingMode::Overwrite)
        .open(&data)?;
    handle.try_lock().map_err(|_| anyhow::anyhow!("{} is in use by another yama-dm", data.display()))?;
    let id = layout.cache.add(handle.try_clone()?);
    Ok(Open { handle, id, complete: false })
}

impl Storage {
    fn part(&self, file_id: usize) -> anyhow::Result<&Part> {
        let parts = self.0.parts.get().ok_or_else(|| anyhow::anyhow!("storage is not set up"))?;
        parts.get(file_id).ok_or_else(|| anyhow::anyhow!("no file number {file_id}"))
    }

    fn set_up(&self, metadata: &TorrentMetadata) -> anyhow::Result<()> {
        let layout = &self.0;
        let info = &metadata.info;
        let mut folder = layout.config.dir.clone();
        // A torrent of several files has a folder of its own.
        if info.info().files.is_some() {
            let name = info.name().ok_or_else(|| anyhow::anyhow!("the torrent has no name"))?;
            folder.push(safe(Path::new(name.as_ref()))?);
        }
        let mut parts = Vec::new();
        for file in metadata.file_infos.iter() {
            let target = folder.join(safe(&file.relative_filename)?);
            let padding = file.attrs.padding;
            let open = if padding { None } else { Some(open_part(layout, &target, file.len)?) };
            parts.push(Part { target, offset: file.offset_in_torrent, length: file.len, open });
        }
        let _ = layout.parts.set(parts);
        Ok(())
    }
}

impl TorrentStorage for Storage {
    fn init(&mut self, _: &ManagedTorrentShared, metadata: &TorrentMetadata) -> anyhow::Result<()> {
        if self.0.parts.get().is_some() {
            return Ok(());
        }
        self.set_up(metadata).inspect_err(|e| {
            *self.0.refused.lock().unwrap_or_else(|p| p.into_inner()) = Some(format!("{e:#}"));
        })
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        match &self.part(file_id)?.open {
            Some(open) => Ok(self.0.cache.read(open.id, offset, buf)?),
            None => {
                buf.fill(0);
                Ok(())
            }
        }
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let part = self.part(file_id)?;
        let Some(open) = &part.open else {
            return Ok(());
        };
        if open.complete {
            let why = format!(
                "{} exists but differs from the torrent (use --overwrite=true to replace it)",
                part.target.display()
            );
            *self.0.refused.lock().unwrap_or_else(|p| p.into_inner()) = Some(why.clone());
            anyhow::bail!(why);
        }
        self.0.wrote.store(true, Ordering::Relaxed);
        self.0.cache.write(open.id, offset, buf)?;
        self.0.progress.got(part.offset + offset, buf.len() as u64);
        Ok(())
    }

    fn remove_file(&self, _: usize, _: &Path) -> anyhow::Result<()> {
        // Nothing is ever deleted on the user's behalf.
        Ok(())
    }

    fn remove_directory_if_empty(&self, _: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        if let Some(open) = &self.part(file_id)?.open
            && !open.complete
            && open.handle.metadata()?.len() != length
        {
            if open.handle.metadata()?.len() > length {
                open.handle.set_len(length)?;
            } else {
                allocate(&open.handle, &self.part(file_id)?.target, length, self.0.config.allocation, &|_| true)?;
            }
        }
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(self.clone()))
    }
}

impl Layout {
    /// What has arrived and what is on disk, along the whole torrent.
    fn ranges(&self, have: &RangeSet) -> (RangeSet, RangeSet) {
        let mut received = have.clone();
        let mut written = RangeSet::default();
        for part in self.parts.get().map(Vec::as_slice).unwrap_or_default() {
            let Some(open) = &part.open else { continue };
            for (start, end) in <Vec<(u64, u64)>>::from(self.cache.written(open.id)) {
                written.insert(part.offset + start..part.offset + end);
            }
        }
        // Pieces that were here before this run are on disk already.
        for (start, end) in <Vec<(u64, u64)>>::from(have.clone()) {
            if !self.wrote.load(Ordering::Relaxed) {
                written.insert(start..end);
            }
        }
        for (start, end) in <Vec<(u64, u64)>>::from(written.clone()) {
            received.insert(start..end);
        }
        (received, written)
    }

    /// Writes everything out and gives each finished file its name.
    fn finish(&self) -> io::Result<()> {
        self.cache.flush()?;
        for part in self.parts.get().map(Vec::as_slice).unwrap_or_default() {
            let Some(open) = &part.open else { continue };
            self.cache.close(open.id);
            if open.complete {
                continue;
            }
            open.handle.set_len(part.length)?;
            let data = data_path(&part.target);
            if self.config.existing == ExistingMode::Overwrite {
                std::fs::rename(&data, &part.target)?;
            } else {
                sys::rename_new(&data, &part.target)?;
            }
            let _ = open.handle.unlock();
        }
        Ok(())
    }

    /// Gives up the files, keeping what arrived.
    fn abandon(&self) -> io::Result<()> {
        let flushed = self.cache.flush();
        for part in self.parts.get().map(Vec::as_slice).unwrap_or_default() {
            if let Some(open) = &part.open {
                self.cache.close(open.id);
                let _ = open.handle.unlock();
            }
        }
        flushed
    }
}

fn session_options(config: &Config) -> SessionOptions {
    let dht = config.enable_dht.then(|| librqbit::DhtSessionConfig { persistence: None, ..Default::default() });
    // Others cannot connect to us when nothing is to be sent.
    let listen = (!config.no_seed).then(|| ListenerOptions {
        mode: ListenerMode::TcpOnly,
        listen_addr: std::net::SocketAddr::from(([0, 0, 0, 0], 0)),
        ..Default::default()
    });
    SessionOptions {
        dht,
        listen,
        disable_upload: config.no_seed,
        disable_local_service_discovery: true,
        persistence: None,
        fastresume: false,
        ..Default::default()
    }
}

/// Which parts of the torrent the library has verified.
fn verified(api: &Api, id: usize, piece_length: u64, total: u64) -> RangeSet {
    let mut set = RangeSet::default();
    if let Ok((have, _)) = api.api_dump_haves(id.into()) {
        for (i, bit) in have.iter().enumerate() {
            if *bit {
                let start = i as u64 * piece_length;
                set.insert(start.min(total)..(start + piece_length).min(total));
            }
        }
    }
    set
}

pub async fn download(
    spec: Spec,
    ctx: Ctx,
    cache: Arc<WriteCache>,
    progress: Arc<Progress>,
) -> Result<Outcome, String> {
    let result = transfer(spec, ctx, cache, &progress).await;
    progress.set_status(match &result {
        Ok(outcome) => Status::Finished(*outcome),
        Err(e) => Status::Failed(e.clone()),
    });
    result
}

async fn transfer(spec: Spec, ctx: Ctx, cache: Arc<WriteCache>, progress: &Arc<Progress>) -> Result<Outcome, String> {
    let config = ctx.config.clone();
    // Peers, trackers and the DHT cannot all be sent through a proxy, and a
    // partly proxied torrent would give away the address it was meant to hide.
    let environment = ["all_proxy", "ALL_PROXY"].iter().any(|v| std::env::var_os(v).is_some_and(|v| !v.is_empty()));
    if config.proxy.is_some() || environment {
        return Err("torrents cannot be kept behind a proxy, so yama-dm does not download them with one set".into());
    }
    std::fs::create_dir_all(&config.dir).map_err(|e| format!("cannot create {}: {e}", config.dir.display()))?;

    let layout = Arc::new(Layout {
        cache,
        config: config.clone(),
        progress: progress.clone(),
        parts: OnceLock::new(),
        wrote: AtomicBool::new(false),
        refused: Mutex::default(),
    });
    let piece_length = Arc::new(OnceLock::new());
    let refused = |otherwise: String| layout.refused.lock().unwrap_or_else(|p| p.into_inner()).clone().unwrap_or(otherwise);
    let failed = |e: anyhow::Error| refused(format!("{e:#}"));

    let session = Session::new_with_opts(config.dir.clone(), session_options(&config)).await.map_err(failed)?;
    let source = match spec {
        Spec::Magnet(link) => AddTorrent::from_url(link),
        Spec::File(bytes) => AddTorrent::from_bytes(bytes),
    };
    let options = AddTorrentOptions {
        overwrite: true,
        storage_factory: Some(Factory(layout.clone(), piece_length.clone()).boxed()),
        ..Default::default()
    };
    progress.set_status(Status::Waiting);
    // A magnet link first has to find someone who can say what it names.
    let added = tokio::select! {
        _ = ctx.cancel.cancelled() => None,
        added = session.add_torrent(source, Some(options)) => Some(added),
    };
    let Some(added) = added else {
        session.stop().await;
        return Ok(Outcome::Interrupted);
    };
    let torrent = added.map_err(failed)?.into_handle().ok_or("the torrent was not added")?;
    if let Some(name) = torrent.name() {
        progress.set_name(&name);
    }
    log::line(&format!("torrent {} added", progress.name()));

    let api = Api::new(session.clone(), None);
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    let mut cancelled = false;
    let problem = loop {
        tokio::select! {
            _ = ctx.cancel.cancelled() => {
                cancelled = true;
                break None;
            }
            _ = tick.tick() => {}
        }
        let stats = torrent.stats();
        let have = verified(&api, torrent.id(), piece_length.get().copied().unwrap_or(1), stats.total_bytes);
        let (received, written) = layout.ranges(&have);
        progress.show(stats.total_bytes, received, written);
        if let Some(error) = stats.error {
            break Some(refused(error));
        }
        if stats.finished {
            break None;
        }
        progress.set_status(Status::Downloading);
    };
    // Stops the uploading too: this is a downloader.
    session.stop().await;

    if cancelled || problem.is_some() {
        layout.abandon().map_err(|e| e.to_string())?;
        return match problem {
            Some(problem) => Err(problem),
            None => Ok(Outcome::Interrupted),
        };
    }
    let new = layout.parts.get().is_some_and(|p| p.iter().any(|p| p.open.as_ref().is_some_and(|o| !o.complete)));
    let shared = layout.clone();
    tokio::task::spawn_blocking(move || shared.finish())
        .await
        .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()))
        .map_err(|e| format!("cannot finish the files: {e}"))?;
    Ok(if new { Outcome::Done } else { Outcome::AlreadyDownloaded })
}
