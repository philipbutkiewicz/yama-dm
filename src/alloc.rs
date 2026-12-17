// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Reserving disk space before a download.

use std::fs::File;
use std::io;
use std::path::Path;

use sysinfo::{Disk, DiskKind, DiskRefreshKind, Disks};

use crate::cli::FileAllocation;
use crate::sys;

/// Makes `file`, found at `path`, `len` bytes long, reserving the space as
/// `mode` says. `progress` is told how far zero filling has got and returns
/// false to stop it, which gives an `Interrupted` error.
pub fn allocate(
    file: &File,
    path: &Path,
    len: u64,
    mode: FileAllocation,
    progress: &dyn Fn(u64) -> bool,
) -> io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    match mode {
        FileAllocation::Auto => auto(file, path, len),
        FileAllocation::None => file.set_len(len),
        FileAllocation::Falloc => sys::preallocate(file, len).map_err(|e| match e.kind() {
            io::ErrorKind::Unsupported => io::Error::other(
                "this filesystem cannot preallocate; use --file-allocation=none or zeros",
            ),
            _ => e,
        }),
        FileAllocation::Zeros => {
            let zeros = vec![0; 4 << 20];
            let mut at = 0;
            while at < len {
                if !progress(at) {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                let n = (len - at).min(zeros.len() as u64);
                sys::write_all_at(file, &zeros[..n as usize], at)?;
                at += n;
            }
            progress(at);
            file.set_len(len)
        }
    }
}

/// Sparse where preallocating gains nothing or stalls, preallocated elsewhere.
fn auto(file: &File, path: &Path, len: u64) -> io::Result<()> {
    let disks = Disks::new_with_refreshed_list_specifics(DiskRefreshKind::nothing().with_kind().with_storage()).ok();
    let disk = disks.as_ref().and_then(|disks| disk_of(disks, path));
    let kind = disk.map_or(DiskKind::Unknown(-1), Disk::kind);
    if !prefers_sparse(sys::filesystem_name(file).as_deref(), kind) {
        return match sys::preallocate(file, len) {
            Err(e) if e.kind() == io::ErrorKind::Unsupported => file.set_len(len),
            result => result,
        };
    }
    // Nothing is reserved, so at least refuse what cannot fit.
    let missing = len.saturating_sub(file.metadata()?.len());
    if disk.is_some_and(|d| d.available_space() < missing) {
        return Err(io::ErrorKind::StorageFull.into());
    }
    file.set_len(len)
}

/// The drive mounted closest above `path`.
fn disk_of<'a>(disks: &'a [Disk], path: &Path) -> Option<&'a Disk> {
    // Windows' canonical form does not start like its mount points do.
    #[cfg(windows)]
    let path = std::path::absolute(path).ok()?;
    #[cfg(not(windows))]
    let path = std::path::absolute(path).ok()?.ancestors().find_map(|p| p.canonicalize().ok())?;
    disks
        .iter()
        .filter(|d| path.starts_with(d.mount_point()))
        .max_by_key(|d| d.mount_point().as_os_str().len())
}

/// An SSD has no seeking to save. APFS, on any drive, zero-fills reserved
/// space at the first sync: minutes of an uninterruptible call for a large
/// file.
fn prefers_sparse(filesystem: Option<&str>, kind: DiskKind) -> bool {
    kind == DiskKind::SSD || filesystem.is_some_and(|name| name.eq_ignore_ascii_case("apfs"))
}

/// Filesystems without sparse files: writing past the end of what has been
/// written makes the system fill the gap with zeros first.
fn fills_holes(filesystem: &str) -> bool {
    matches!(
        filesystem.to_ascii_lowercase().as_str(),
        "exfat" | "msdos" | "msdosfs" | "vfat" | "fat" | "fat32" | "hfs" | "ntfs" | "ufsd_ntfs" | "fuseblk"
    )
}

/// Whether `file` sits on a drive that has to be written from the front.
pub fn needs_in_order(file: &File) -> bool {
    sys::filesystem_name(file).is_some_and(|name| fills_holes(&name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn each_mode_sets_the_length() {
        let len: u64 = (9 << 20) + 3;
        for mode in [FileAllocation::None, FileAllocation::Falloc, FileAllocation::Zeros] {
            let file = tempfile::tempfile().unwrap();
            let last = AtomicU64::new(0);
            allocate(&file, Path::new("."), len, mode, &|n| {
                last.store(n, Ordering::Relaxed);
                true
            })
            .unwrap();
            let meta = file.metadata().unwrap();
            assert_eq!(meta.len(), len, "{mode:?}");
            // Only these are sure to have reserved it: ZFS, for one, cannot.
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            if matches!(mode, FileAllocation::Falloc | FileAllocation::Zeros) {
                use std::os::unix::fs::MetadataExt;
                assert!(meta.blocks() * 512 >= len, "{mode:?} reserved {}", meta.blocks() * 512);
            }
            if mode == FileAllocation::Zeros {
                assert_eq!(last.load(Ordering::Relaxed), len);
            }
        }
    }

    #[test]
    fn what_gets_a_sparse_file() {
        assert!(prefers_sparse(Some("ext4"), DiskKind::SSD));
        assert!(prefers_sparse(Some("apfs"), DiskKind::HDD));
        assert!(prefers_sparse(Some("apfs"), DiskKind::Unknown(-1)));
        assert!(!prefers_sparse(Some("ext4"), DiskKind::HDD));
        assert!(!prefers_sparse(None, DiskKind::Unknown(-1)));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn auto_reserves_nothing_on_apfs() {
        use std::os::unix::fs::MetadataExt;

        let file = tempfile::NamedTempFile::new().unwrap();
        allocate(file.as_file(), file.path(), 64 << 20, FileAllocation::Auto, &|_| true).unwrap();
        let meta = file.as_file().metadata().unwrap();
        assert_eq!((meta.len(), meta.blocks()), (64 << 20, 0));
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn a_file_too_big_for_the_drive_is_refused() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let err = allocate(file.as_file(), file.path(), 1 << 60, FileAllocation::Auto, &|_| true).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::StorageFull, "{err}");
    }

    #[test]
    fn zero_filling_can_be_stopped() {
        let file = tempfile::tempfile().unwrap();
        let err = allocate(&file, Path::new("."), 64 << 20, FileAllocation::Zeros, &|_| false).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::Interrupted);
        assert!(file.metadata().unwrap().len() < 64 << 20);
    }

    #[test]
    fn drives_that_fill_holes_with_zeros() {
        for name in ["exfat", "msdos", "hfs", "ntfs", "ufsd_NTFS", "NTFS", "exFAT", "FAT32", "msdosfs"] {
            assert!(fills_holes(name), "{name}");
        }
        for name in ["apfs", "ufs", "zfs", "ReFS", "ext4"] {
            assert!(!fills_holes(name), "{name}");
        }
        // The temporary folder is on the system disk.
        #[cfg(unix)]
        let file = tempfile::tempfile().unwrap();
        #[cfg(unix)]
        assert!(!needs_in_order(&file));
    }

    #[test]
    fn empty_file_is_fine() {
        for mode in [FileAllocation::None, FileAllocation::Falloc, FileAllocation::Zeros] {
            let file = tempfile::tempfile().unwrap();
            allocate(&file, Path::new("."), 0, mode, &|_| true).unwrap();
            assert_eq!(file.metadata().unwrap().len(), 0);
        }
    }
}
