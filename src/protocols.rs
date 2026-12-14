// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Picks the source for a URL.

use std::ops::Range;

use bytes::Bytes;
use url::Url;

use crate::cli::Config;
use crate::ftp::{FtpBody, FtpSource};
use crate::http::{HttpBody, HttpSource};
use crate::sftp::{SftpBody, SftpSource};
use crate::source::{Body, FetchError, RemoteInfo, Source};

pub enum AnySource {
    Http(HttpSource),
    Ftp(Box<FtpSource>),
    Sftp(Box<SftpSource>),
}

pub enum AnyBody {
    Http(HttpBody),
    Ftp(Box<FtpBody>),
    Sftp(Box<SftpBody>),
}

impl AnySource {
    pub fn new(config: &Config, http: &reqwest::Client, url: Url) -> Result<AnySource, FetchError> {
        Ok(match url.scheme() {
            "ftp" | "ftps" => AnySource::Ftp(Box::new(FtpSource::new(config, url)?)),
            "sftp" => AnySource::Sftp(Box::new(SftpSource::new(config, url))),
            _ => AnySource::Http(HttpSource::new(http.clone(), url, config.timeout)),
        })
    }
}

impl Body for AnyBody {
    async fn done(self) {
        match self {
            AnyBody::Http(b) => b.done().await,
            AnyBody::Ftp(b) => b.done().await,
            AnyBody::Sftp(b) => b.done().await,
        }
    }

    fn promised(&self) -> Option<u64> {
        match self {
            AnyBody::Http(b) => b.promised(),
            AnyBody::Ftp(b) => b.promised(),
            AnyBody::Sftp(b) => b.promised(),
        }
    }

    async fn chunk(&mut self) -> Result<Option<Bytes>, FetchError> {
        match self {
            AnyBody::Http(b) => b.chunk().await,
            AnyBody::Ftp(b) => b.chunk().await,
            AnyBody::Sftp(b) => b.chunk().await,
        }
    }
}

impl Source for AnySource {
    type Body = AnyBody;

    fn ordered_piece(&self) -> u64 {
        match self {
            AnySource::Http(s) => s.ordered_piece(),
            AnySource::Ftp(s) => s.ordered_piece(),
            AnySource::Sftp(s) => s.ordered_piece(),
        }
    }

    async fn verify(&self, info: &RemoteInfo) -> Result<(), FetchError> {
        match self {
            AnySource::Http(s) => s.verify(info).await,
            AnySource::Ftp(s) => s.verify(info).await,
            AnySource::Sftp(s) => s.verify(info).await,
        }
    }

    async fn probe(&self) -> Result<RemoteInfo, FetchError> {
        match self {
            AnySource::Http(s) => s.probe().await,
            AnySource::Ftp(s) => s.probe().await,
            AnySource::Sftp(s) => s.probe().await,
        }
    }

    async fn open(&self, info: &RemoteInfo, range: Option<Range<u64>>) -> Result<AnyBody, FetchError> {
        match self {
            AnySource::Http(s) => s.open(info, range).await.map(AnyBody::Http),
            AnySource::Ftp(s) => s.open(info, range).await.map(|b| AnyBody::Ftp(Box::new(b))),
            AnySource::Sftp(s) => s.open(info, range).await.map(|b| AnyBody::Sftp(Box::new(b))),
        }
    }
}
