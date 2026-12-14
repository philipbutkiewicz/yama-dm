// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Runs the list of downloads.

use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use tokio::sync::{Semaphore, oneshot};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::buffer::BufferPool;
use crate::checksum::Checksum;
use crate::cli::{Config, redact};
use crate::download::{Ctx, Outcome, Progress, ServerLimits, Status, download, probe, server_key};
use crate::http::build_client;
use crate::log;
use crate::metalink;
use crate::mirrors::Mirrors;
use crate::naming::{file_name, with_suffix};
use crate::protocols::AnySource;
use crate::torrent;
use crate::writecache::WriteCache;
use crate::source::{Body, FetchError, Source};

/// What the display reads.
pub struct Board {
    started: Mutex<Vec<Arc<Progress>>>,
    queued: AtomicUsize,
    pub pool: BufferPool,
    /// Buffers for torrents, only filled if there are any.
    pub cache: Arc<WriteCache>,
}

impl Board {
    pub fn new(config: &Config) -> Board {
        Board {
            started: Mutex::default(),
            queued: AtomicUsize::new(config.urls.len()),
            pool: BufferPool::new(config.buffer_size, config.buffer_count),
            cache: Arc::new(WriteCache::new(config.buffer_size, config.buffer_count)),
        }
    }

    pub fn downloads(&self) -> Vec<Arc<Progress>> {
        self.started.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn queued(&self) -> usize {
        self.queued.load(Ordering::Relaxed)
    }

    fn expect(&self, downloads: usize) {
        self.queued.store(downloads, Ordering::Relaxed);
    }

    fn start(&self, progress: Arc<Progress>) {
        self.started.lock().unwrap_or_else(|e| e.into_inner()).push(progress);
        self.queued.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A URL for the log: no password, and no query, which may hold a token.
fn loggable(url: &Url) -> String {
    let mut url = url.clone();
    url.set_query(None);
    redact(url.as_str())
}

/// One file to download.
struct Item {
    /// The addresses of the same file, best first.
    urls: Vec<Url>,
    /// Given by a metalink; otherwise the server is asked.
    name: Option<String>,
    size: Option<u64>,
    checksum: Option<Checksum>,
    torrent: Option<torrent::Spec>,
}

impl Item {
    fn plain(url: Url) -> Item {
        Item { urls: vec![url], name: None, size: None, checksum: None, torrent: None }
    }
}

/// The largest metalink worth reading.
const METALINK_LIMIT: usize = 10 << 20;

/// A metalink or torrent file, from disk or a server.
async fn read_description(url: &Url, client: &reqwest::Client, ctx: &Ctx) -> Result<Vec<u8>, String> {
    let too_large = || "the file is larger than 10 MiB".to_string();
    let data = if url.scheme() == "file" {
        let path = url.to_file_path().map_err(|()| "not a file path".to_string())?;
        std::fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?
    } else {
        let source = AnySource::new(&ctx.config, client, url.clone()).map_err(|e| e.to_string())?;
        let info = probe(&source, &server_key(url), ctx).await.map_err(|e| e.to_string())?;
        let mut body = source.open(&info, None).await.map_err(|e| e.to_string())?;
        let mut data = Vec::new();
        while let Some(chunk) = body.chunk().await.map_err(|e| e.to_string())? {
            data.extend_from_slice(&chunk);
            if data.len() > METALINK_LIMIT {
                return Err(too_large());
            }
        }
        data
    };
    if data.len() > METALINK_LIMIT {
        return Err(too_large());
    }
    Ok(data)
}

/// The list of files to download, with metalinks replaced by their contents.
/// What cannot be read is reported on the board; returns false if any was.
async fn expand(client: &reqwest::Client, ctx: &Ctx, board: &Board) -> (Vec<Item>, bool) {
    let config = &ctx.config;
    let mut items = Vec::new();
    let mut complete = true;
    let mut report = |url: &Url, message: String| {
        complete = false;
        log::line(&format!("{}: failed: {message}", loggable(url)));
        let progress = Arc::new(Progress::default());
        progress.set_name(&redact(url.as_str()));
        progress.set_status(Status::Failed(message));
        board.start(progress);
    };
    for url in &config.urls {
        let is_torrent = url.scheme() == "magnet"
            || (config.follow_torrent && url.path().to_ascii_lowercase().ends_with(".torrent"));
        if is_torrent && config.out.is_some() {
            report(url, "-o cannot be used with a torrent, which names its own files".into());
            continue;
        }
        if url.scheme() == "magnet" {
            let spec = torrent::Spec::Magnet(url.to_string());
            items.push(Item { torrent: Some(spec), ..Item::plain(url.clone()) });
            continue;
        }
        if !is_torrent && !(config.follow_metalink && metalink::is_metalink(url.path())) {
            items.push(Item::plain(url.clone()));
            continue;
        }
        let read = tokio::select! {
            _ = ctx.cancel.cancelled() => break,
            read = read_description(url, client, ctx) => read,
        };
        if is_torrent {
            match read {
                Ok(bytes) => {
                    let spec = torrent::Spec::File(bytes);
                    items.push(Item { torrent: Some(spec), ..Item::plain(url.clone()) });
                }
                Err(message) => report(url, message),
            }
            continue;
        }
        let text = read.and_then(|d| String::from_utf8(d).map_err(|_| "the metalink is not text".into()));
        match text.and_then(|text| metalink::parse(&text)) {
            Err(message) => report(url, message),
            Ok(entries) if config.out.is_some() && entries.len() > 1 => {
                report(url, "-o cannot be used with a metalink of several files".into());
            }
            Ok(entries) => {
                for entry in entries {
                    match entry {
                        Ok(e) => items.push(Item {
                            urls: e.urls,
                            name: Some(e.name),
                            size: e.size,
                            checksum: e.checksum,
                            torrent: None,
                        }),
                        Err(message) => report(url, message),
                    }
                }
            }
        }
    }
    (items, complete)
}

/// Picks `name`, or the next numbered form nothing else in this run has.
fn reserve(taken: &mut HashSet<String>, name: &str) -> String {
    // macOS and Windows treat names differing only in case as the same file.
    let key = |n: &str| if cfg!(any(target_os = "macos", windows)) { n.to_lowercase() } else { n.to_string() };
    let mut candidate = name.to_string();
    let mut n = 0;
    while !taken.insert(key(&candidate)) {
        n += 1;
        candidate = with_suffix(name, n);
    }
    candidate
}

/// Downloads everything and returns the exit status.
pub async fn run(config: Arc<Config>, cancel: CancellationToken, board: Arc<Board>) -> u8 {
    let setup = std::fs::create_dir_all(&config.dir)
        .map_err(|e| format!("cannot create {}: {e}", config.dir.display()))
        .and_then(|()| build_client(&config).map_err(|e| e.to_string()));
    let client = match setup {
        Ok(client) => client,
        Err(message) => {
            let progress = Arc::new(Progress::default());
            progress.set_status(Status::Failed(message));
            board.start(progress);
            return 1;
        }
    };
    let ctx = Ctx {
        pool: board.pool.clone(),
        limits: Arc::new(ServerLimits::new(config.per_server)),
        cancel: cancel.clone(),
        config: config.clone(),
    };
    let slots = Arc::new(Semaphore::new(config.jobs));
    let taken = Arc::new(Mutex::new(HashSet::new()));
    let mut jobs = JoinSet::new();
    // Each download passes this turn on once it has its name.
    let (first, mut turn) = oneshot::channel::<()>();
    let _ = first.send(());

    let (items, complete) = expand(&client, &ctx, &board).await;
    board.expect(items.len());

    for item in items {
        let slot = tokio::select! {
            _ = cancel.cancelled() => break,
            slot = slots.clone().acquire_owned() => slot.expect("never closed"),
        };
        let (pass, next) = oneshot::channel();
        let my_turn = std::mem::replace(&mut turn, next);
        let progress = Arc::new(Progress::default());
        progress.set_name(item.name.as_deref().unwrap_or(&redact(item.urls[0].as_str())));
        board.start(progress.clone());
        let (ctx, taken, client) = (ctx.clone(), taken.clone(), client.clone());
        let cache = board.cache.clone();
        jobs.spawn(async move {
            let _slot = slot;
            if let Some(spec) = item.torrent {
                // Its files name themselves; only the turn is passed on.
                let _ = my_turn.await;
                let _ = pass.send(());
                return torrent_one(spec, ctx, cache, progress).await;
            }
            let turns = Turns { taken, mine: my_turn, pass };
            let url = item.urls[0].clone();
            let source = |url: &Url| AnySource::new(&ctx.config, &client, url.clone());
            // A plain URL; anything with mirrors or a checksum goes the other way.
            if item.urls.len() == 1 && item.checksum.is_none() && item.size.is_none() {
                one(source(&url), url, item.name, ctx, progress, turns).await
            } else {
                let mirrors = item
                    .urls
                    .iter()
                    .filter_map(|u| source(u).ok())
                    .collect::<Vec<_>>();
                let mirrors = Mirrors::new(mirrors, url.clone(), item.size, item.checksum);
                one(Ok(mirrors), url, item.name, ctx, progress, turns).await
            }
        });
    }

    let mut failed = !complete;
    while let Some(joined) = jobs.join_next().await {
        failed |= !joined.unwrap_or(false);
    }
    if cancel.is_cancelled() {
        130
    } else {
        u8::from(failed)
    }
}

async fn torrent_one(spec: torrent::Spec, ctx: Ctx, cache: Arc<WriteCache>, progress: Arc<Progress>) -> bool {
    progress.set_name("torrent");
    let began = Instant::now();
    let result = torrent::download(spec, ctx, cache, progress.clone()).await;
    let (name, seconds) = (progress.name(), began.elapsed().as_secs_f64());
    match &result {
        Ok(outcome) => log::line(&format!("{name}: {outcome:?} after {seconds:.1} s")),
        Err(e) => log::line(&format!("{name}: failed: {e}")),
    }
    result.is_ok()
}

/// What keeps names unique and in list order.
struct Turns {
    taken: Arc<Mutex<HashSet<String>>>,
    mine: oneshot::Receiver<()>,
    pass: oneshot::Sender<()>,
}

/// One entry of the list. Returns false if it failed.
async fn one<S: Source>(
    source: Result<S, FetchError>,
    url: Url,
    given_name: Option<String>,
    ctx: Ctx,
    progress: Arc<Progress>,
    turns: Turns,
) -> bool {
    let Turns { taken, mine: my_turn, pass } = turns;
    let cancel = ctx.cancel.clone();
    let source = match source {
        Ok(source) => Arc::new(source),
        Err(e) => {
            log::line(&format!("{}: failed: {e}", loggable(&url)));
            progress.set_status(Status::Failed(e.to_string()));
            let _ = my_turn.await;
            let _ = pass.send(());
            return false;
        }
    };
    let key = server_key(&url);
    let probed = tokio::select! {
        _ = cancel.cancelled() => return true,
        probed = probe(source.as_ref(), &key, &ctx) => probed,
    };
    let _ = my_turn.await;
    let info = match probed {
        Ok(info) => info,
        Err(e) => {
            log::line(&format!("{}: failed: {e}", loggable(&url)));
            progress.set_status(Status::Failed(e.to_string()));
            let _ = pass.send(());
            return false;
        }
    };
    let name = match (ctx.config.out.as_deref(), given_name) {
        (None, Some(name)) => name,
        (out, _) => file_name(out, info.disposition.as_deref(), &info.url),
    };
    let name = reserve(&mut taken.lock().unwrap_or_else(|e| e.into_inner()), &name);
    let _ = pass.send(());
    progress.set_name(&name);
    let target = ctx.config.dir.join(name);
    // A metalink may put a file in a folder of its own.
    if let Some(folder) = target.parent()
        && let Err(e) = std::fs::create_dir_all(folder)
    {
        progress.set_status(Status::Failed(format!("cannot create {}: {e}", folder.display())));
        return false;
    }
    let size = info.size.map_or_else(|| "unknown size".into(), |s| format!("{s} bytes"));
    log::line(&format!(
        "{}: {} -> {} ({size}, {})",
        progress.name(),
        loggable(&url),
        target.display(),
        if info.resumable { "resumable" } else { "cannot resume" }
    ));
    let name = progress.name();
    let began = Instant::now();
    let result = download(source, info, target, ctx, progress).await;
    let seconds = began.elapsed().as_secs_f64();
    match &result {
        Ok(Outcome::Done) => log::line(&format!("{name}: done in {seconds:.1} s")),
        Ok(Outcome::AlreadyDownloaded) => log::line(&format!("{name}: already downloaded")),
        Ok(Outcome::Interrupted) => log::line(&format!("{name}: stopped after {seconds:.1} s")),
        Err(e) => log::line(&format!("{name}: failed: {e}")),
    }
    result.is_ok()
}
