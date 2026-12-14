// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Several addresses for one file, used side by side.

use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use tokio::sync::Mutex;
use url::Url;

use crate::checksum::Checksum;
use crate::protocols::{AnyBody, AnySource};
use crate::source::{FetchError, RemoteInfo, Source};

struct Mirror {
    source: AnySource,
    info: Mutex<Option<RemoteInfo>>,
    /// Gave an answer that will not change.
    bad: AtomicBool,
}

pub struct Mirrors {
    mirrors: Vec<Mirror>,
    next: AtomicUsize,
    size: Option<u64>,
    checksum: Option<Checksum>,
    /// The first listed address, which identifies the download between runs.
    origin: Url,
}

impl Mirrors {
    pub fn new(sources: Vec<AnySource>, origin: Url, size: Option<u64>, checksum: Option<Checksum>) -> Mirrors {
        let mirrors = sources
            .into_iter()
            .map(|source| Mirror { source, info: Mutex::new(None), bad: AtomicBool::new(false) })
            .collect();
        Mirrors { mirrors, next: AtomicUsize::new(0), size, checksum, origin }
    }

    /// What a mirror says about the file, asked once.
    async fn info(&self, mirror: &Mirror) -> Result<RemoteInfo, FetchError> {
        let mut known = mirror.info.lock().await;
        if let Some(info) = &*known {
            return Ok(info.clone());
        }
        let info = mirror.source.probe().await?;
        *known = Some(info.clone());
        Ok(info)
    }

    /// Whether a mirror's size fits what is expected of the file.
    fn fits(&self, found: Option<u64>, expected: Option<u64>) -> bool {
        expected.or(self.size).is_none_or(|size| found == Some(size))
    }
}

/// The error to report when no mirror would do: a passing one if there was
/// any, so that it is tried again.
fn keep(last: &mut Option<FetchError>, error: FetchError) {
    let passing = |e: &FetchError| matches!(e, FetchError::Retry(_) | FetchError::Refused(_));
    if !last.as_ref().is_some_and(passing) {
        *last = Some(error);
    }
}

fn none_left(last: Option<FetchError>) -> FetchError {
    last.unwrap_or_else(|| FetchError::Fatal("no mirror has the file as described".into()))
}

impl Source for Mirrors {
    type Body = AnyBody;

    fn ordered_piece(&self) -> u64 {
        self.mirrors.iter().map(|m| m.source.ordered_piece()).max().unwrap_or(4 << 20)
    }

    async fn probe(&self) -> Result<RemoteInfo, FetchError> {
        let mut last = None;
        let mut whole_only = None;
        for mirror in &self.mirrors {
            if mirror.bad.load(Ordering::Relaxed) {
                continue;
            }
            match self.info(mirror).await {
                Ok(info) if self.fits(info.size, None) => {
                    if info.resumable {
                        whole_only = Some(info);
                        break;
                    }
                    whole_only.get_or_insert(info);
                }
                Ok(info) => {
                    mirror.bad.store(true, Ordering::Relaxed);
                    let url = crate::cli::redact(info.url.as_str());
                    keep(&mut last, FetchError::Fatal(format!("{url}: size differs from the metalink's")));
                }
                Err(e) => {
                    if matches!(e, FetchError::Fatal(_)) {
                        mirror.bad.store(true, Ordering::Relaxed);
                    }
                    keep(&mut last, e);
                }
            }
        }
        let Some(info) = whole_only else {
            return Err(none_left(last));
        };
        Ok(RemoteInfo {
            origin_url: self.origin.clone(),
            validator: self.checksum.as_ref().map(Checksum::to_string),
            checksum: self.checksum.clone(),
            disposition: None,
            ..info
        })
    }

    async fn open(&self, whole: &RemoteInfo, range: Option<Range<u64>>) -> Result<AnyBody, FetchError> {
        // Each piece starts at the next mirror, which spreads them.
        let first = self.next.fetch_add(1, Ordering::Relaxed);
        let mut last = None;
        for k in 0..self.mirrors.len() {
            let mirror = &self.mirrors[(first + k) % self.mirrors.len()];
            if mirror.bad.load(Ordering::Relaxed) {
                continue;
            }
            let info = match self.info(mirror).await {
                Ok(info) => info,
                Err(e) => {
                    if matches!(e, FetchError::Fatal(_)) {
                        mirror.bad.store(true, Ordering::Relaxed);
                    }
                    keep(&mut last, e);
                    continue;
                }
            };
            if !self.fits(info.size, whole.size) || (range.is_some() && !info.resumable) {
                mirror.bad.store(true, Ordering::Relaxed);
                continue;
            }
            match mirror.source.open(&info, range.clone()).await {
                Ok(body) => return Ok(body),
                Err(e @ (FetchError::Fatal(_) | FetchError::Changed | FetchError::Expired(_))) => {
                    mirror.bad.store(true, Ordering::Relaxed);
                    keep(&mut last, FetchError::Fatal(e.to_string()));
                }
                // Passing trouble: the retry will start at another mirror.
                Err(e) => return Err(e),
            }
        }
        Err(none_left(last))
    }
}
