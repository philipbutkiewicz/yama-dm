// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Reserving disk space before a download.

use std::fs::File;
use std::io;

use crate::cli::FileAllocation;
use crate::sys;

/// Makes `file` `len` bytes long, reserving the space as `mode` says.
/// `progress` is told how far zero filling has got and returns false to stop
/// it, which gives an `Interrupted` error.
pub fn allocate(file: &File, len: u64, mode: FileAllocation, progress: &dyn Fn(u64) -> bool) -> io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    match mode {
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
            allocate(&file, len, mode, &|n| {
                last.store(n, Ordering::Relaxed);
                true
            })
            .unwrap();
            let meta = file.metadata().unwrap();
            assert_eq!(meta.len(), len, "{mode:?}");
            // Only these are sure to have reserved it: ZFS, for one, cannot.
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            if mode != FileAllocation::None {
                use std::os::unix::fs::MetadataExt;
                assert!(meta.blocks() * 512 >= len, "{mode:?} reserved {}", meta.blocks() * 512);
            }
            if mode == FileAllocation::Zeros {
                assert_eq!(last.load(Ordering::Relaxed), len);
            }
        }
    }

    #[test]
    fn zero_filling_can_be_stopped() {
        let file = tempfile::tempfile().unwrap();
        let err = allocate(&file, 64 << 20, FileAllocation::Zeros, &|_| false).unwrap_err();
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
            allocate(&file, 0, mode, &|_| true).unwrap();
            assert_eq!(file.metadata().unwrap().len(), 0);
        }
    }
}
