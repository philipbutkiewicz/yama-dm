// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! What a protocol has to provide.

use std::ops::Range;

use bytes::Bytes;
use url::Url;

use crate::checksum::Checksum;

#[derive(Clone, Debug)]
pub struct RemoteInfo {
    /// After redirects.
    pub url: Url,
    /// The address that was asked for, without user name or password.
    pub origin_url: Url,
    pub size: Option<u64>,
    pub resumable: bool,
    /// Changes when the file does.
    pub validator: Option<String>,
    pub disposition: Option<String>,
    /// What the whole file has to add up to, where something says.
    pub checksum: Option<Checksum>,
}

#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    /// Worth trying again.
    #[error("{0}")]
    Retry(String),
    /// The server wants fewer connections.
    #[error("{0}")]
    Refused(String),
    #[error("the file on the server has changed; use --overwrite=true to start again")]
    Changed,
    /// A redirected link stopped working; asking again may give a new one.
    #[error("{0}")]
    Expired(String),
    #[error("{0}")]
    Fatal(String),
}

/// The bytes of one response.
pub trait Body: Send {
    /// How many bytes this response said it carries, which may be fewer than
    /// were asked for.
    fn promised(&self) -> Option<u64> {
        None
    }

    /// Called instead of dropping the body when enough of it has been read.
    fn done(self) -> impl Future<Output = ()> + Send
    where
        Self: Sized,
    {
        async {}
    }

    fn chunk(&mut self) -> impl Future<Output = Result<Option<Bytes>, FetchError>> + Send;
}

pub trait Source: Send + Sync + 'static {
    type Body: Body;

    /// Piece size when a drive has to be written from the front.
    fn ordered_piece(&self) -> u64 {
        4 << 20
    }

    /// Fails with `Changed` if the file is no longer the one `info` describes,
    /// for protocols whose transfers do not check that themselves.
    fn verify(&self, _info: &RemoteInfo) -> impl Future<Output = Result<(), FetchError>> + Send {
        async { Ok(()) }
    }

    fn probe(&self) -> impl Future<Output = Result<RemoteInfo, FetchError>> + Send;

    /// The half-open `range`, or the whole file for `None`.
    fn open(
        &self,
        info: &RemoteInfo,
        range: Option<Range<u64>>,
    ) -> impl Future<Output = Result<Self::Body, FetchError>> + Send;
}
