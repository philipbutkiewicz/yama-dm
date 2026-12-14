// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Everything that differs between operating systems.
//!
//! Each half provides the same functions: `physical_memory`, `local_time`,
//! `write_all_at`, `sync_file`, `preallocate`, `filesystem_name`, `rename_new`,
//! `system_known_hosts`, `user_name` and `Terminal`.

#[cfg(unix)]
mod unix;
#[cfg(unix)]
pub use unix::*;

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub use windows::*;
