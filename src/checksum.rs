// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! A whole-file checksum to compare a download against.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};

use sha2::digest::Digest;

/// Weakest first, so the greatest is the one to prefer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    Md5,
    Sha1,
    Sha256,
    Sha512,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checksum {
    pub kind: Kind,
    /// Lower-case hexadecimal.
    hex: String,
}

impl std::fmt::Display for Checksum {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}:{}", self.kind, self.hex)
    }
}

impl Checksum {
    /// `name` as Metalink spells it. `None` for unknown kinds or bad values.
    pub fn new(name: &str, value: &str) -> Option<Checksum> {
        let (kind, length) = match name.to_ascii_lowercase().replace('-', "").as_str() {
            "md5" => (Kind::Md5, 32),
            "sha1" => (Kind::Sha1, 40),
            "sha256" => (Kind::Sha256, 64),
            "sha512" => (Kind::Sha512, 128),
            _ => return None,
        };
        let hex = value.trim().to_ascii_lowercase();
        (hex.len() == length && hex.bytes().all(|b| b.is_ascii_hexdigit())).then_some(Checksum { kind, hex })
    }

    /// Reads the whole of an open file. Fails with `Interrupted` once `stop`
    /// says so. Takes the handle, not the name, so that a file this program has
    /// locked can still be read on Windows.
    pub fn matches(&self, mut file: &File, stop: &dyn Fn() -> bool) -> io::Result<bool> {
        file.seek(SeekFrom::Start(0))?;
        let found = match self.kind {
            Kind::Md5 => hash::<md5::Md5>(file, stop),
            Kind::Sha1 => hash::<sha1::Sha1>(file, stop),
            Kind::Sha256 => hash::<sha2::Sha256>(file, stop),
            Kind::Sha512 => hash::<sha2::Sha512>(file, stop),
        }?;
        Ok(found == self.hex)
    }
}

fn hash<D: Digest>(mut file: &File, stop: &dyn Fn() -> bool) -> io::Result<String> {
    let mut digest = D::new();
    let mut buffer = vec![0; 1 << 20];
    loop {
        if stop() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => digest.update(&buffer[..n]),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(digest.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_values() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        std::fs::write(&path, "abc").unwrap();
        // Read through the handle, from the start, wherever it was left: on
        // Windows a locked file cannot be opened a second time and read.
        let mut file = File::open(&path).unwrap();
        std::io::Seek::seek(&mut file, std::io::SeekFrom::End(0)).unwrap();
        for (name, value) in [
            ("md5", "900150983cd24fb0d6963f7d28e17f72"),
            ("sha-1", "a9993e364706816aba3e25717850c26c9cd0d89d"),
            ("SHA-256", "BA7816BF8F01CFEA414140DE5DAE2223B00361A396177A9CB410FF61F20015AD"),
        ] {
            assert!(Checksum::new(name, value).unwrap().matches(&file, &|| false).unwrap(), "{name}");
        }
        assert!(Checksum::new("sha-256", "ab").is_none());
        assert!(Checksum::new("crc32", "abcdabcd").is_none());
    }
}
