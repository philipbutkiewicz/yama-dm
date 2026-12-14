// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Windows.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::FileExt;
use std::os::windows::io::AsRawHandle;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use windows_sys::Win32::Foundation::{ERROR_ALREADY_EXISTS, ERROR_FILE_EXISTS, SYSTEMTIME};
use windows_sys::Win32::Storage::FileSystem::{GetVolumeInformationByHandleW, MoveFileExW};
use windows_sys::Win32::System::Console::{ENABLE_ECHO_INPUT, GetConsoleMode, SetConsoleMode};
use windows_sys::Win32::System::SystemInformation::{GetLocalTime, GlobalMemoryStatusEx, MEMORYSTATUSEX};

pub fn physical_memory() -> u64 {
    // SAFETY: the structure is plain data with its length filled in.
    let mut status: MEMORYSTATUSEX = unsafe { std::mem::zeroed() };
    status.dwLength = std::mem::size_of::<MEMORYSTATUSEX>() as u32;
    // SAFETY: as above.
    if unsafe { GlobalMemoryStatusEx(&mut status) } == 0 {
        return u64::MAX;
    }
    status.ullTotalPhys
}

/// Local time as `2026-12-14 09:30:00`.
pub fn local_time() -> String {
    // SAFETY: SYSTEMTIME is plain data, filled in by the call.
    let mut t: SYSTEMTIME = unsafe { std::mem::zeroed() };
    // SAFETY: as above.
    unsafe { GetLocalTime(&mut t) };
    format!("{:04}-{:02}-{:02} {:02}:{:02}:{:02}", t.wYear, t.wMonth, t.wDay, t.wHour, t.wMinute, t.wSecond)
}

/// Reads at `offset`; each call says where, so none disturbs another.
pub fn read_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    file.seek_read(buffer, offset)
}

pub fn write_all_at(file: &File, mut data: &[u8], mut offset: u64) -> io::Result<()> {
    while !data.is_empty() {
        match file.seek_write(data, offset) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                data = &data[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub fn sync_file(file: &File) -> io::Result<()> {
    file.sync_data()
}

/// NTFS reserves the clusters when a file that is not sparse is lengthened.
pub fn preallocate(file: &File, len: u64) -> io::Result<()> {
    file.set_len(len)
}

pub fn filesystem_name(file: &File) -> Option<String> {
    let mut name = [0u16; 64];
    // SAFETY: the handle is open, and the one buffer asked for has the length given.
    let ok = unsafe {
        GetVolumeInformationByHandleW(
            file.as_raw_handle().cast(),
            std::ptr::null_mut(),
            0,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            name.as_mut_ptr(),
            name.len() as u32,
        )
    };
    if ok == 0 {
        return None;
    }
    let length = name.iter().position(|&c| c == 0).unwrap_or(name.len());
    Some(String::from_utf16_lossy(&name[..length]))
}

/// Renames `from` to `to`, failing with `AlreadyExists` if `to` exists.
pub fn rename_new(from: &Path, to: &Path) -> io::Result<()> {
    let wide = |p: &Path| p.as_os_str().encode_wide().chain([0]).collect::<Vec<u16>>();
    let (old, new) = (wide(from), wide(to));
    // SAFETY: both are NUL-terminated. No flags: an existing target is an error.
    if unsafe { MoveFileExW(old.as_ptr(), new.as_ptr(), 0) } != 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    let exists = [ERROR_ALREADY_EXISTS as i32, ERROR_FILE_EXISTS as i32];
    if error.raw_os_error().is_some_and(|code| exists.contains(&code)) {
        return Err(io::ErrorKind::AlreadyExists.into());
    }
    Err(error)
}

pub fn system_known_hosts() -> PathBuf {
    let data = std::env::var_os("ProgramData").unwrap_or_else(|| r"C:\ProgramData".into());
    PathBuf::from(data).join("ssh").join("ssh_known_hosts")
}

pub fn user_name() -> String {
    std::env::var("USERNAME").unwrap_or_default()
}

/// The console mode from before echo was turned off.
static SAVED: Mutex<Option<u32>> = Mutex::new(None);

fn console(name: &str) -> io::Result<File> {
    OpenOptions::new().read(true).write(true).open(name)
}

/// The console, whatever the standard streams are.
pub struct Terminal {
    input: File,
    output: File,
}

impl Terminal {
    pub fn open() -> io::Result<Terminal> {
        Ok(Terminal { input: console("CONIN$")?, output: console("CONOUT$")? })
    }

    pub fn hide_input(&self) -> io::Result<()> {
        let handle = self.input.as_raw_handle().cast();
        let mut mode = 0;
        // SAFETY: the handle is an open console input.
        if unsafe { GetConsoleMode(handle, &mut mode) } == 0 {
            return Err(io::Error::last_os_error());
        }
        *SAVED.lock().unwrap_or_else(|e| e.into_inner()) = Some(mode);
        // SAFETY: as above.
        if unsafe { SetConsoleMode(handle, mode & !ENABLE_ECHO_INPUT) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    /// Puts echo back, if it was turned off.
    pub fn restore() {
        let saved = SAVED.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let (Some(mode), Ok(input)) = (saved, console("CONIN$")) {
            // SAFETY: the handle is an open console input.
            unsafe { SetConsoleMode(input.as_raw_handle().cast(), mode) };
        }
    }
}

impl Read for Terminal {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.input.read(buffer)
    }
}

impl Write for Terminal {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.output.write(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}
