// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Choosing file names.

use std::path::{Path, PathBuf};

use percent_encoding::percent_decode_str;
use url::Url;

/// Room is left for `.yama-dm.state.tmp` and a number within a 255 byte name.
const MAX_NAME: usize = 200;

/// `-o`, else the server's name, else the URL's last part, else `index.html`.
pub fn file_name(out: Option<&str>, disposition: Option<&str>, url: &Url) -> String {
    if let Some(out) = out {
        return out.to_string();
    }
    let from_url = || {
        let last = url.path().rsplit('/').next().unwrap_or("");
        clean(&percent_decode_str(last).decode_utf8_lossy())
    };
    disposition
        .and_then(disposition_name)
        .and_then(|n| clean(&n))
        .or_else(from_url)
        .unwrap_or_else(|| "index.html".into())
}

/// Strips any path and control characters; `None` if nothing usable is left.
pub(crate) fn clean(name: &str) -> Option<String> {
    let last = name.rsplit(['/', '\\']).next().unwrap_or("");
    let mut out = String::new();
    for c in last.chars().filter(|c| !c.is_control()) {
        if out.len() + c.len_utf8() > MAX_NAME {
            break;
        }
        out.push(c);
    }
    if cfg!(windows) && !matches!(out.trim(), "" | "." | "..") {
        out = windows_safe(&out);
    }
    (!matches!(out.trim(), "" | "." | "..")).then_some(out)
}

/// A name Windows accepts. Without this, `C:x` would leave the download folder
/// and `a:b` would write a hidden stream of `a`.
fn windows_safe(name: &str) -> String {
    let replaced: String = name
        .chars()
        .map(|c| if c.is_control() || r#"<>:"/\|?*"#.contains(c) { '_' } else { c })
        .collect();
    let trimmed = replaced.trim_end_matches(['.', ' ']);
    if trimmed.is_empty() {
        return "_".into();
    }
    let stem = trimmed.split('.').next().unwrap_or("").trim_end().to_ascii_uppercase();
    let device = matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || (stem.len() == 4
            && (stem.starts_with("COM") || stem.starts_with("LPT"))
            && stem.ends_with(|c: char| c.is_ascii_digit()));
    if device { format!("_{trimmed}") } else { trimmed.to_string() }
}

fn disposition_name(header: &str) -> Option<String> {
    let mut plain = None;
    for (key, value) in parameters(header) {
        if key.eq_ignore_ascii_case("filename*") {
            // charset'language'percent-encoded
            if let Some(encoded) = value.splitn(3, '\'').nth(2) {
                return Some(percent_decode_str(encoded).decode_utf8_lossy().into_owned());
            }
        } else if key.eq_ignore_ascii_case("filename") {
            plain = Some(value);
        }
    }
    plain
}

/// The `key=value` parts after the first `;`, with quoting removed.
fn parameters(header: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut chars = header.chars().peekable();
    chars.by_ref().find(|&c| c == ';');
    while chars.peek().is_some() {
        let mut key = String::new();
        let mut has_value = false;
        for c in chars.by_ref() {
            match c {
                '=' => {
                    has_value = true;
                    break;
                }
                ';' => break,
                c => key.push(c),
            }
        }
        if !has_value {
            continue;
        }
        let mut value = String::new();
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        if chars.next_if_eq(&'"').is_some() {
            while let Some(c) = chars.next() {
                match c {
                    '"' => break,
                    '\\' => value.extend(chars.next()),
                    c => value.push(c),
                }
            }
            chars.by_ref().find(|&c| c == ';');
        } else {
            value.extend(std::iter::from_fn(|| chars.next_if(|&c| c != ';')));
            chars.next();
        }
        out.push((key.trim().to_string(), value.trim().to_string()));
    }
    out
}

/// `a.iso`, 1 gives `a.1.iso`.
pub fn with_suffix(name: &str, n: u32) -> String {
    match name.rfind('.') {
        Some(dot) if dot > 0 => format!("{}.{n}{}", &name[..dot], &name[dot..]),
        _ => format!("{name}.{n}"),
    }
}

fn appended(path: &Path, extension: &str) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(extension);
    PathBuf::from(s)
}

/// Where data goes while downloading.
pub fn data_path(target: &Path) -> PathBuf {
    appended(target, ".yama-dm")
}

pub fn state_path(target: &Path) -> PathBuf {
    appended(target, ".yama-dm.state")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use url::Url;

    fn name(out: Option<&str>, disposition: Option<&str>, url: &str) -> String {
        file_name(out, disposition, &Url::parse(url).unwrap())
    }

    #[test]
    fn sources_in_order() {
        assert_eq!(name(Some("mine"), Some("attachment; filename=theirs"), "http://h/x"), "mine");
        assert_eq!(name(None, Some("attachment; filename=\"../../etc/x\""), "http://h/y"), "x");
        assert_eq!(name(None, Some("attachment; filename=plain.iso; size=1"), "http://h/y"), "plain.iso");
        assert_eq!(name(None, Some("attachment; filename=\"a;b\""), "http://h/y"), "a;b");
        assert_eq!(name(None, Some("attachment; filename=no; filename*=UTF-8''a%20b"), "http://h/y"), "a b");
        assert_eq!(name(None, Some("inline"), "http://h/p/a%20b?q=1"), "a b");
    }

    #[test]
    fn hostile_or_empty_names() {
        assert_eq!(name(None, None, "http://h/"), "index.html");
        assert_eq!(name(None, Some("attachment; filename=\"..\""), "http://h/"), "index.html");
        assert_eq!(name(None, Some("attachment; filename=\".\""), "http://h/f"), "f");
        assert_eq!(name(None, None, "http://h/a%2F..%2Fb%00c"), "bc");
        assert_eq!(name(None, Some("attachment; filename=\"a\\\\..\\\\z\""), "http://h/"), "z");
        let long = name(None, None, &format!("http://h/{}", "é".repeat(300)));
        assert!(long.len() <= 200, "{}", long.len());
    }

    #[test]
    fn names_windows_cannot_hold() {
        for (from, to) in [
            ("a:b", "a_b"),
            ("C:evil.exe", "C_evil.exe"),
            ("what?<>|*\".txt", "what______.txt"),
            ("trailing. . ", "trailing"),
            ("con", "_con"),
            ("NUL.tar.gz", "_NUL.tar.gz"),
            ("COM7", "_COM7"),
            ("console.log", "console.log"),
            ("...", "_"),
        ] {
            assert_eq!(windows_safe(from), to, "{from}");
        }
    }

    #[test]
    fn suffixes_and_paths() {
        assert_eq!(with_suffix("a.iso", 1), "a.1.iso");
        assert_eq!(with_suffix("f", 2), "f.2");
        assert_eq!(with_suffix(".rc", 1), ".rc.1");
        assert_eq!(data_path(Path::new("d/a.iso")), Path::new("d/a.iso.yama-dm"));
        assert_eq!(state_path(Path::new("d/a.iso")), Path::new("d/a.iso.yama-dm.state"));
    }
}
