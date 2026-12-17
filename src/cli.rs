// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Command line, validation and the `-i` list.

use std::path::PathBuf;
use std::time::Duration;

use clap::{ArgAction, Parser, ValueEnum};
use url::Url;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum FileAllocation {
    Auto,
    None,
    Falloc,
    Zeros,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExistingMode {
    Resume,
    Refuse,
    Overwrite,
}

#[derive(Debug)]
pub struct Config {
    pub urls: Vec<Url>,
    pub dir: PathBuf,
    pub out: Option<String>,
    pub split: usize,
    pub per_server: usize,
    pub jobs: usize,
    pub buffer_size: usize,
    pub buffer_count: usize,
    pub allocation: FileAllocation,
    pub existing: ExistingMode,
    pub check_certificates: bool,
    pub proxy: Option<Url>,
    pub max_tries: u32,
    pub timeout: Duration,
    pub quiet: bool,
    pub logo: bool,
    pub follow_metalink: bool,
    pub follow_torrent: bool,
    pub enable_dht: bool,
    pub no_seed: bool,
    pub ftp_ssl: bool,
    pub private_key: Option<PathBuf>,
    pub check_host_key: bool,
    pub log: Option<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub enum CliError {
    #[error(transparent)]
    Args(#[from] clap::Error),
    #[error("{0}")]
    Invalid(String),
}

fn invalid(msg: impl Into<String>) -> CliError {
    CliError::Invalid(msg.into())
}

#[derive(Parser)]
#[command(name = "yama-dm", version, about = "Segmented, resumable downloader", before_help = crate::ui::banner(false))]
struct Args {
    /// URLs to download, each a separate file
    urls: Vec<String>,
    /// File with one URL per line
    #[arg(short = 'i', long = "input-file")]
    input_file: Option<PathBuf>,
    /// Folder to download into
    #[arg(short = 'd', long, default_value = ".")]
    dir: PathBuf,
    /// File name (single URL only)
    #[arg(short = 'o', long)]
    out: Option<String>,
    /// Segments per file (1-64)
    #[arg(short = 's', long, default_value_t = 8, value_parser = clap::value_parser!(u64).range(1..=64))]
    split: u64,
    /// Connections per server (1-256)
    #[arg(short = 'x', long, default_value_t = 32, value_parser = clap::value_parser!(u64).range(1..=256))]
    max_connections_per_server: u64,
    /// Files downloaded at once (1-32)
    #[arg(short = 'j', long, default_value_t = 1, value_parser = clap::value_parser!(u64).range(1..=32))]
    max_concurrent_downloads: u64,
    /// Size of one memory buffer (1MiB-4GiB)
    #[arg(long, default_value = "256MiB", value_parser = buffer_size_arg)]
    memory_buffer_size: u64,
    /// Number of memory buffers (1-16)
    #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u64).range(1..=16))]
    memory_buffer_max_count: u64,
    #[arg(long, value_enum, default_value_t = FileAllocation::Auto)]
    file_allocation: FileAllocation,
    /// Continue unfinished files [default: true]
    #[arg(long, action = ArgAction::Set)]
    resume: Option<bool>,
    /// Replace existing files
    #[arg(long, action = ArgAction::Set, default_value_t = false)]
    overwrite: bool,
    /// Verify TLS certificates
    #[arg(long, action = ArgAction::Set, default_value_t = true)]
    check_certificates: bool,
    /// http://, socks5:// or socks5h:// proxy [default: from environment]
    #[arg(long)]
    proxy: Option<String>,
    /// Attempts per piece without progress
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..=1000))]
    max_tries: u64,
    /// Seconds of silence before a connection is retried
    #[arg(long, default_value = "30", value_parser = timeout_arg)]
    timeout: u64,
    /// Print errors only
    #[arg(short = 'q', long)]
    quiet: bool,
    /// Use TLS (explicit FTPS) on ftp:// URLs
    #[arg(long)]
    ftp_ssl: bool,
    /// Key for SFTP [default: the usual files in ~/.ssh]
    #[arg(long, value_name = "FILE")]
    private_key: Option<PathBuf>,
    /// Refuse SFTP servers not in ~/.ssh/known_hosts
    #[arg(long, action = ArgAction::Set, default_value_t = true)]
    check_host_key: bool,
    /// Download what a .meta4 or .metalink file describes
    #[arg(long, action = ArgAction::Set, default_value_t = true)]
    follow_metalink: bool,
    /// Download what a .torrent file describes
    #[arg(long, action = ArgAction::Set, default_value_t = true)]
    follow_torrent: bool,
    /// Find torrent peers without a tracker
    #[arg(long, action = ArgAction::Set, default_value_t = true)]
    enable_dht: bool,
    /// Never upload to torrent peers, not even while downloading
    #[arg(long)]
    no_seed: bool,
    /// Do not print the banner
    #[arg(long)]
    no_logo: bool,
    /// Append a log of what happens to this file
    #[arg(short = 'l', long, value_name = "FILE")]
    log: Option<PathBuf>,
}

fn buffer_size_arg(s: &str) -> Result<u64, String> {
    let n = parse_size(s).map_err(|e| e.to_string())?;
    if !(1 << 20..=4 << 30).contains(&n) {
        return Err("must be between 1MiB and 4GiB".into());
    }
    Ok(n)
}

fn timeout_arg(s: &str) -> Result<u64, String> {
    match s.strip_suffix('s').unwrap_or(s).parse() {
        Ok(n) if (1..=86_400).contains(&n) => Ok(n),
        _ => Err("expected seconds, from 1 to 86400".into()),
    }
}

/// Parses `100`, `16K`, `256MiB`, `2G`. All units are binary.
pub fn parse_size(s: &str) -> Result<u64, CliError> {
    let digits = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (number, unit) = s.split_at(digits);
    let shift = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 0,
        "k" | "kib" => 10,
        "m" | "mib" => 20,
        "g" | "gib" => 30,
        _ => return Err(invalid(format!("unknown size unit in '{s}'"))),
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(1 << shift))
        .ok_or_else(|| invalid(format!("invalid size '{s}'")))
}

/// Lines of a `-i` file, without blanks and `#` comments.
pub fn parse_list(text: &str) -> Vec<&str> {
    text.trim_start_matches('\u{feff}')
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect()
}

pub fn check_memory(size: u64, count: u64, physical: u64) -> Result<(), CliError> {
    let total = size.saturating_mul(count);
    if total > physical {
        return Err(invalid(format!(
            "memory buffers need {} MiB ({count} x {} MiB) but this machine has {} MiB of RAM; \
             lower --memory-buffer-size or --memory-buffer-max-count",
            total >> 20,
            size >> 20,
            physical >> 20
        )));
    }
    Ok(())
}

pub use crate::sys::physical_memory;

/// A URL made safe to print: without user name, password, query or fragment,
/// any of which may be a secret.
pub fn redact(url: &str) -> String {
    let Some(start) = url.find("://").map(|i| i + 3) else {
        return without_query(url);
    };
    let end = url[start..].find(['/', '?', '#']).map_or(url.len(), |i| start + i);
    let after_user = url[start..end].rfind('@').map_or(start, |at| start + at + 1);
    format!("{}{}", &url[..start], without_query(&url[after_user..]))
}

fn without_query(text: &str) -> String {
    text[..text.find(['?', '#']).unwrap_or(text.len())].to_string()
}

/// For text that could not be parsed, where the end of the password is a
/// guess: everything up to the last `@` goes.
fn redact_unparsed(text: &str) -> String {
    let start = text.find("://").map_or(0, |i| i + 3);
    let after_user = text[start..].rfind('@').map_or(start, |at| start + at + 1);
    format!("{}{}", &text[..start], without_query(&text[after_user..]))
}

/// A `/` in a password ends the address early, leaving `user:digits` to be
/// read as host and port, and the rest of the password as the path.
fn looks_like_cut_password(url: &Url) -> bool {
    let bare_host = url.host_str().is_some_and(|h| !h.contains(['.', ':']) && h != "localhost");
    url.username().is_empty() && url.port().is_some() && bare_host && url.path().contains('@')
}

fn parse_url(s: &str) -> Result<Url, CliError> {
    // A metalink or torrent may also be a file on this computer.
    if (crate::metalink::is_metalink(s) || s.to_ascii_lowercase().ends_with(".torrent"))
        && let Ok(path) = std::path::absolute(s)
        && path.is_file()
        && let Ok(url) = Url::from_file_path(path)
    {
        return Ok(url);
    }
    let url = Url::parse(s).map_err(|e| {
        invalid(format!("invalid URL '{}': {e} (write /, ? and # in a password as %2F, %3F, %23)", redact_unparsed(s)))
    })?;
    if looks_like_cut_password(&url) {
        return Err(invalid(format!(
            "ambiguous URL '{}': write / in a password as %2F, or @ in a path as %40",
            redact_unparsed(s)
        )));
    }
    let file_protocol = matches!(url.scheme(), "ftp" | "ftps" | "sftp");
    if file_protocol && (url.query().is_some() || url.fragment().is_some()) {
        return Err(invalid(format!("write ? as %3F and # as %23 in {}", redact_unparsed(s))));
    }
    match url.scheme() {
        "magnet" => Ok(url),
        "http" | "https" | "ftp" | "ftps" | "sftp" if url.host_str().is_some_and(|h| !h.is_empty()) => Ok(url),
        "ftp" | "ftps" | "sftp" => Err(invalid(format!("URL has no host: {}", redact(s)))),
        _ => Err(invalid(format!("unsupported protocol: {}", redact(s)))),
    }
}

pub fn config_from<I: IntoIterator<Item = String>>(args: I, physical: u64) -> Result<Config, CliError> {
    let a = Args::try_parse_from(args)?;

    let mut urls = a.urls.iter().map(|u| parse_url(u)).collect::<Result<Vec<_>, _>>()?;
    if let Some(path) = &a.input_file {
        let text = std::fs::read_to_string(path)
            .map_err(|e| invalid(format!("cannot read {}: {e}", path.display())))?;
        for line in parse_list(&text) {
            urls.push(parse_url(line)?);
        }
    }
    if urls.is_empty() {
        return Err(invalid("no URL given (see --help)"));
    }
    if a.out.is_some() && urls.len() > 1 {
        return Err(invalid("-o can only be used with a single URL"));
    }

    let existing = match (a.overwrite, a.resume) {
        (true, Some(true)) => return Err(invalid("--overwrite=true and --resume=true cannot be combined")),
        (true, _) => ExistingMode::Overwrite,
        (false, Some(false)) => ExistingMode::Refuse,
        (false, _) => ExistingMode::Resume,
    };

    let proxy = match &a.proxy {
        None => None,
        Some(p) => {
            let url = Url::parse(p).map_err(|e| invalid(format!("invalid proxy '{}': {e}", redact_unparsed(p))))?;
            if !matches!(url.scheme(), "http" | "socks5" | "socks5h") {
                return Err(invalid("--proxy must start with http://, socks5:// or socks5h://"));
            }
            Some(url)
        }
    };

    check_memory(a.memory_buffer_size, a.memory_buffer_max_count, physical)?;

    Ok(Config {
        urls,
        dir: a.dir,
        out: a.out,
        split: a.split as usize,
        per_server: a.max_connections_per_server as usize,
        jobs: a.max_concurrent_downloads as usize,
        buffer_size: usize::try_from(a.memory_buffer_size).map_err(|_| invalid("buffer too large for this system"))?,
        buffer_count: a.memory_buffer_max_count as usize,
        allocation: a.file_allocation,
        existing,
        check_certificates: a.check_certificates,
        proxy,
        max_tries: a.max_tries as u32,
        timeout: Duration::from_secs(a.timeout),
        quiet: a.quiet,
        logo: !a.no_logo,
        follow_metalink: a.follow_metalink,
        follow_torrent: a.follow_torrent,
        enable_dht: a.enable_dht,
        no_seed: a.no_seed,
        ftp_ssl: a.ftp_ssl,
        private_key: a.private_key,
        check_host_key: a.check_host_key,
        log: a.log,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(args: &[&str]) -> Result<Config, CliError> {
        config_from(std::iter::once("yama-dm").chain(args.iter().copied()).map(String::from), 32 << 30)
    }

    #[test]
    fn defaults() {
        let c = cfg(&["http://h/f"]).unwrap();
        assert_eq!((c.split, c.per_server, c.jobs, c.buffer_size, c.buffer_count), (8, 32, 1, 256 << 20, 4));
        assert!(matches!((c.allocation, c.existing), (FileAllocation::Auto, ExistingMode::Resume)));
        assert!(c.check_certificates);
        assert_eq!((c.max_tries, c.timeout.as_secs()), (5, 30));
    }

    #[test]
    fn limits() {
        for bad in [
            "-s0", "-s65", "-x257", "-x0", "-j33", "-j0", "--memory-buffer-size=1023KiB",
            "--memory-buffer-size=4097MiB", "--memory-buffer-max-count=17", "--max-tries=0",
        ] {
            assert!(cfg(&[bad, "http://h/f"]).is_err(), "{bad}");
        }
        assert!(cfg(&["-s64", "-x256", "-j32", "--memory-buffer-size=1MiB", "http://h/f"]).is_ok());
    }

    #[test]
    fn overwrite_and_resume() {
        assert!(matches!(cfg(&["--overwrite=true", "http://h/f"]).unwrap().existing, ExistingMode::Overwrite));
        assert!(cfg(&["--overwrite=true", "--resume=true", "http://h/f"]).is_err());
        assert!(matches!(cfg(&["--resume=false", "http://h/f"]).unwrap().existing, ExistingMode::Refuse));
        assert!(!cfg(&["--check-certificates=false", "http://h/f"]).unwrap().check_certificates);
    }

    #[test]
    fn connections_logo_and_log() {
        assert_eq!(cfg(&["--max-connections-per-server=9", "http://h/f"]).unwrap().per_server, 9);
        assert!(cfg(&["--max-connection-per-server=9", "http://h/f"]).is_err());
        let c = cfg(&["http://h/f"]).unwrap();
        assert!(c.logo && c.log.is_none());
        let c = cfg(&["--no-logo", "-l", "a.log", "http://h/f"]).unwrap();
        assert!(!c.logo);
        assert_eq!(c.log.as_deref(), Some(std::path::Path::new("a.log")));
        assert!(cfg(&["--log=b.log", "http://h/f"]).unwrap().log.is_some());
    }

    #[test]
    fn protocol_options() {
        let c = cfg(&["http://h/f"]).unwrap();
        assert!(!c.ftp_ssl && c.check_host_key && c.private_key.is_none());
        let c = cfg(&["--ftp-ssl", "--check-host-key=false", "--private-key", "k", "sftp://h/f"]).unwrap();
        assert!(c.ftp_ssl && !c.check_host_key && c.private_key.is_some());
    }

    #[test]
    fn badly_written_passwords_stay_secret() {
        for url in ["ftp://me:pa#sSECRET@host/f", "ftp://me:pa?sSECRET@h.org/f", "ftp://me:12/34SECRET@host.org/f"] {
            let err = cfg(&[url]).unwrap_err().to_string();
            assert!(!err.contains("SECRET"), "{err}");
        }
        assert!(cfg(&["http://localhost:8080/@scope/pkg"]).is_ok());
        assert!(cfg(&["http://h.org:8080/a@b"]).is_ok());
    }

    #[test]
    fn hash_and_question_mark_in_ftp_names() {
        for url in ["ftp://h/a#1", "sftp://h/a?b"] {
            assert!(cfg(&[url]).unwrap_err().to_string().contains("%23"), "{url}");
        }
        assert!(cfg(&["http://h/a?b#c"]).is_ok());
    }

    #[test]
    fn printed_urls_have_no_query() {
        assert_eq!(redact("https://u:p@h/f?token=SECRET#x"), "https://h/f");
        assert_eq!(redact("http://h/a@b?q=1"), "http://h/a@b");
        let err = cfg(&["gopher://h/f?token=SECRET"]).unwrap_err().to_string();
        assert!(!err.contains("SECRET"), "{err}");
        let err = cfg(&["http://h:bad/f?token=SECRET"]).unwrap_err().to_string();
        assert!(!err.contains("SECRET"), "{err}");
    }

    #[test]
    fn memory() {
        assert!(check_memory(4 << 30, 16, 32 << 30).is_err());
        assert!(check_memory(4 << 30, 8, 32 << 30).is_ok());
        assert!(physical_memory() > 1 << 28);
    }

    #[test]
    fn sizes() {
        assert_eq!(parse_size("256MiB").unwrap(), 256 << 20);
        assert_eq!(parse_size("2G").unwrap(), 2 << 30);
        assert_eq!(parse_size("16kib").unwrap(), 16 << 10);
        assert_eq!(parse_size("100").unwrap(), 100);
        assert!(parse_size("12parsecs").is_err());
        assert!(parse_size("99999999999999999999G").is_err());
    }

    #[test]
    fn list() {
        assert_eq!(parse_list("\u{feff}http://a\r\n\n# x\n  http://b \n"), ["http://a", "http://b"]);
    }

    #[test]
    fn urls() {
        assert!(cfg(&[]).is_err());
        assert!(cfg(&["-o", "x", "http://h/a", "http://h/b"]).is_err());
        for ok in ["ftp://h/f", "ftps://h/f", "sftp://h/f"] {
            assert!(cfg(&[ok]).is_ok(), "{ok}");
        }
        let err = cfg(&["gopher://h/f"]).unwrap_err().to_string();
        assert!(err.contains("unsupported protocol"), "{err}");
    }

    #[test]
    fn input_file_adds_urls() {
        let dir = tempfile::tempdir().unwrap();
        let list = dir.path().join("l.txt");
        std::fs::write(&list, "http://h/a\n# no\nhttps://h/b\n").unwrap();
        let c = cfg(&["-i", list.to_str().unwrap(), "http://h/c"]).unwrap();
        assert_eq!(c.urls.len(), 3);
    }

    #[test]
    fn bad_url_error_hides_password() {
        let err = cfg(&["gopher://user:hunter2@h/f"]).unwrap_err().to_string();
        assert!(!err.contains("hunter2"), "{err}");
    }
}
