// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! macOS, Linux and FreeBSD.

use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub fn physical_memory() -> u64 {
    // SAFETY: sysconf only reads system configuration.
    let (pages, page) = unsafe { (libc::sysconf(libc::_SC_PHYS_PAGES), libc::sysconf(libc::_SC_PAGESIZE)) };
    if pages <= 0 || page <= 0 {
        return u64::MAX;
    }
    (pages as u64).saturating_mul(page as u64)
}

/// Local time as `2026-12-14 09:30:00`.
pub fn local_time() -> String {
    let mut text = [0u8; 32];
    // SAFETY: `tm` is filled by localtime_r before use, and strftime is told
    // the size of the buffer it writes into.
    let length = unsafe {
        let seconds = libc::time(std::ptr::null_mut());
        let mut tm: libc::tm = std::mem::zeroed();
        libc::localtime_r(&seconds, &mut tm);
        libc::strftime(text.as_mut_ptr().cast(), text.len(), c"%Y-%m-%d %H:%M:%S".as_ptr(), &tm)
    };
    String::from_utf8_lossy(&text[..length]).into_owned()
}

/// Reads at `offset`, leaving the file's own position out of it.
pub fn read_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    file.read_at(buffer, offset)
}

pub fn write_all_at(file: &File, data: &[u8], offset: u64) -> io::Result<()> {
    file.write_all_at(data, offset)
}

/// Survives a crash of this program. Std's `sync_data` would also flush the
/// drive's own cache on macOS, which costs far more and is not promised.
pub fn sync_file(file: &File) -> io::Result<()> {
    // SAFETY: the descriptor belongs to `file`, which outlives the call.
    if unsafe { libc::fsync(file.as_raw_fd()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Reserves space for `len` bytes and makes the file that long.
#[cfg(target_os = "macos")]
pub fn preallocate(file: &File, len: u64) -> io::Result<()> {
    use std::os::unix::fs::MetadataExt;

    // Allocation counts from the end of what is already reserved.
    let missing = len.saturating_sub(file.metadata()?.blocks() * 512);
    if missing > 0 {
        let mut store = libc::fstore_t {
            fst_flags: libc::F_ALLOCATECONTIG | libc::F_ALLOCATEALL,
            fst_posmode: libc::F_PEOFPOSMODE,
            fst_offset: 0,
            fst_length: missing as libc::off_t,
            fst_bytesalloc: 0,
        };
        // SAFETY: the descriptor is open and `store` is a valid fstore_t.
        if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &mut store) } == -1 {
            store.fst_flags = libc::F_ALLOCATEALL;
            // SAFETY: as above.
            if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &mut store) } == -1 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    file.set_len(len)
}

#[cfg(target_os = "linux")]
pub fn preallocate(file: &File, len: u64) -> io::Result<()> {
    // SAFETY: the descriptor is open for the duration of the call.
    if unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, len as libc::off_t) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// ZFS, FreeBSD's usual filesystem, cannot reserve space; there the length is
/// only set.
#[cfg(target_os = "freebsd")]
pub fn preallocate(file: &File, len: u64) -> io::Result<()> {
    // SAFETY: the descriptor is open for the duration of the call.
    match unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, len as libc::off_t) } {
        0 => Ok(()),
        libc::EINVAL | libc::EOPNOTSUPP => file.set_len(len),
        code => Err(io::Error::from_raw_os_error(code)),
    }
}

#[cfg(any(target_os = "macos", target_os = "freebsd"))]
pub fn filesystem_name(file: &File) -> Option<String> {
    // SAFETY: statfs is plain data, and the descriptor is open.
    let mut info: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: as above.
    if unsafe { libc::fstatfs(file.as_raw_fd(), &mut info) } != 0 {
        return None;
    }
    // SAFETY: the system NUL-terminates the name within the array.
    let name = unsafe { std::ffi::CStr::from_ptr(info.f_fstypename.as_ptr()) };
    Some(name.to_string_lossy().into_owned())
}

#[cfg(target_os = "linux")]
pub fn filesystem_name(file: &File) -> Option<String> {
    // SAFETY: statfs is plain data, and the descriptor is open.
    let mut info: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: as above.
    if unsafe { libc::fstatfs(file.as_raw_fd(), &mut info) } != 0 {
        return None;
    }
    let name = match info.f_type as u32 {
        0x2011_BAB0 => "exfat",
        0x4d44 => "vfat",
        0x5346_544e | 0x7366_746e => "ntfs",
        0x6573_5546 => "fuseblk",
        _ => return None,
    };
    Some(name.into())
}

/// Renames `from` to `to`, failing with `AlreadyExists` if `to` exists.
pub fn rename_new(from: &Path, to: &Path) -> io::Result<()> {
    let c = |p: &Path| CString::new(p.as_os_str().as_bytes()).map_err(io::Error::other);
    let (old, new) = (c(from)?, c(to)?);
    #[cfg(target_os = "macos")]
    // SAFETY: both are valid NUL-terminated paths.
    let status = i64::from(unsafe { libc::renamex_np(old.as_ptr(), new.as_ptr(), libc::RENAME_EXCL) });
    #[cfg(target_os = "linux")]
    // SAFETY: both are valid NUL-terminated paths.
    let status = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            old.as_ptr(),
            libc::AT_FDCWD,
            new.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    // FreeBSD has no such rename, but a new hard link refuses in the same way.
    #[cfg(target_os = "freebsd")]
    // SAFETY: both are valid NUL-terminated paths.
    let status = match unsafe { libc::link(old.as_ptr(), new.as_ptr()) } {
        0 => return std::fs::remove_file(from),
        status => status,
    };
    if status == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    // Some network and FAT volumes lack the operation; check then rename.
    let unsupported = [libc::ENOTSUP, libc::EOPNOTSUPP, libc::EINVAL, libc::ENOSYS, libc::EPERM];
    if error.raw_os_error().is_some_and(|code| unsupported.contains(&code)) {
        if to.symlink_metadata().is_ok() {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        return std::fs::rename(from, to);
    }
    Err(error)
}

pub fn system_known_hosts() -> PathBuf {
    PathBuf::from("/etc/ssh/ssh_known_hosts")
}

pub fn user_name() -> String {
    std::env::var("USER").unwrap_or_default()
}

/// The terminal's settings while echo is off.
static SAVED: Mutex<Option<libc::termios>> = Mutex::new(None);

/// The controlling terminal, whatever the standard streams are.
pub struct Terminal(File);

impl Terminal {
    pub fn open() -> io::Result<Terminal> {
        OpenOptions::new().read(true).write(true).open("/dev/tty").map(Terminal)
    }

    pub fn hide_input(&self) -> io::Result<()> {
        // SAFETY: termios is plain data, filled in by tcgetattr.
        let mut settings: libc::termios = unsafe { std::mem::zeroed() };
        // SAFETY: the descriptor is open for both calls.
        if unsafe { libc::tcgetattr(self.0.as_raw_fd(), &mut settings) } != 0 {
            return Err(io::Error::last_os_error());
        }
        *SAVED.lock().unwrap_or_else(|e| e.into_inner()) = Some(settings);
        settings.c_lflag &= !libc::ECHO;
        // SAFETY: as above.
        if unsafe { libc::tcsetattr(self.0.as_raw_fd(), libc::TCSAFLUSH, &settings) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Puts echo back, if it was turned off.
    pub fn restore() {
        let saved = SAVED.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let (Some(settings), Ok(tty)) = (saved, File::open("/dev/tty")) {
            // SAFETY: `settings` came from tcgetattr on this terminal.
            unsafe { libc::tcsetattr(tty.as_raw_fd(), libc::TCSAFLUSH, &settings) };
        }
    }
}

impl Read for Terminal {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.0.read(buffer)
    }
}

impl Write for Terminal {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.write(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}
