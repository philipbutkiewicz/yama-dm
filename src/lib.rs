// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

pub mod alloc;
pub mod buffer;
pub mod checksum;
pub mod cli;
pub mod download;
pub mod existing;
pub mod ftp;
pub mod http;
pub mod log;
pub mod metalink;
pub mod mirrors;
pub mod naming;
pub mod net;
pub mod prompt;
pub mod protocols;
pub mod queue;
pub mod ranges;
pub mod scheduler;
pub mod sftp;
pub mod source;
pub mod state;
pub mod sys;
pub mod tls;
pub mod torrent;
pub mod writecache;
pub mod writer;
pub mod ui;
