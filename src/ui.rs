// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! The live file map, or plain lines when not on a terminal.

use std::collections::{HashSet, VecDeque};
use std::io::{IsTerminal, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::style::{Color, Stylize};
use tokio_util::sync::CancellationToken;

use crate::buffer::BufferStatus;
use crate::prompt;
use crate::download::{Outcome, Progress, Status};
use crate::queue::Board;
use crate::ranges::RangeSet;

/// One download as it is right now.
pub struct Item {
    pub name: String,
    pub size: Option<u64>,
    pub status: Status,
    pub received: RangeSet,
    pub written: RangeSet,
    pub speed: u64,
}

pub struct BoardSnapshot {
    pub active: Vec<Item>,
    pub buffers: Vec<BufferStatus>,
    pub queued: usize,
    /// A first Ctrl-C has been received.
    pub stopping: bool,
    /// Bytes per second reaching the disk.
    pub disk_speed: u64,
}

/// `█` on disk, `▓` received but in memory, `░` mostly not received.
pub fn file_map(size: u64, received: &RangeSet, written: &RangeSet, width: usize) -> String {
    let at = |i: usize| (size as u128 * i as u128 / width as u128) as u64;
    (0..width)
        .map(|i| {
            if size == 0 {
                return '█';
            }
            let start = at(i);
            // A file shorter than the bar has cells covering less than a byte.
            let cell = start..at(i + 1).max(start + 1);
            let length = cell.end - cell.start;
            let got = received.covered_in(cell.clone());
            if got < length.div_ceil(2) {
                '░'
            } else if written.covered_in(cell) < got {
                '▓'
            } else {
                '█'
            }
        })
        .collect()
}

fn bytes(n: u64) -> String {
    let units = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = n as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < units.len() {
        value /= 1024.0;
        unit += 1;
    }
    let decimals = usize::from(unit > 0 && value < 100.0);
    format!("{value:.decimals$} {}", units[unit])
}

fn duration(seconds: u64) -> String {
    let (h, m, s) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    if h > 0 { format!("{h}:{m:02}:{s:02}") } else { format!("{m}:{s:02}") }
}

fn percent(item: &Item, size: u64) -> u64 {
    (item.received.covered() as u128 * 100).checked_div(size as u128).unwrap_or(100) as u64
}

/// The name and version, printed at start and above the help.
pub fn banner(color: bool) -> String {
    let text = concat!("yama-dm v", env!("CARGO_PKG_VERSION"));
    if color { text.with(Color::Cyan).bold().to_string() } else { text.to_string() }
}

/// Whether to use colour on a stream; see https://no-color.org
pub fn color_on(terminal: bool) -> bool {
    let wanted = terminal && std::env::var_os("NO_COLOR").is_none_or(|v| v.is_empty());
    // Older Windows consoles need colour switched on, and may refuse.
    #[cfg(windows)]
    let wanted = wanted && crossterm::ansi_support::supports_ansi();
    wanted
}

/// What a stretch of text is, which decides its colour.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Style {
    Plain,
    Name,
    Dim,
    Disk,
    Memory,
    Speed,
    Warning,
}

impl Style {
    fn color(self) -> Option<Color> {
        match self {
            Style::Plain => None,
            Style::Name => Some(Color::Cyan),
            Style::Dim => Some(Color::DarkGrey),
            Style::Disk => Some(Color::Green),
            Style::Memory => Some(Color::Yellow),
            Style::Speed => Some(Color::Magenta),
            Style::Warning => Some(Color::Red),
        }
    }
}

pub type Line = Vec<(Style, String)>;

fn span(style: Style, text: impl Into<String>) -> (Style, String) {
    (style, text.into())
}

pub fn paint(line: &Line, color: bool) -> String {
    line.iter()
        .map(|(style, text)| match style.color().filter(|_| color) {
            Some(c) => text.as_str().with(c).to_string(),
            None => text.clone(),
        })
        .collect()
}

fn summary(item: &Item) -> Line {
    let name = span(Style::Name, item.name.clone());
    let speed = span(Style::Speed, format!("  ↓ {}/s", bytes(item.speed)));
    match (&item.status, item.size) {
        (Status::Waiting, _) => vec![name, span(Style::Dim, "  connecting")],
        (Status::Verifying, _) => vec![name, span(Style::Memory, "  verifying checksum")],
        (Status::Allocating(done), Some(size)) => {
            let text = format!("  preallocating {} of {}", bytes(*done), bytes(size));
            vec![name, span(Style::Memory, text)]
        }
        (_, Some(size)) => {
            let left = size.saturating_sub(item.received.covered());
            let eta = left.checked_div(item.speed).map_or_else(|| "--".into(), duration);
            vec![
                name,
                span(Style::Plain, format!("  {}", bytes(size))),
                span(Style::Disk, format!("  {}%", percent(item, size))),
                speed,
                span(Style::Dim, format!("  ETA {eta}")),
            ]
        }
        (_, None) => vec![name, span(Style::Plain, format!("  {}", bytes(item.received.covered()))), speed],
    }
}

/// The file map with each run of one kind of cell coloured.
fn bar(size: u64, item: &Item, width: usize) -> Line {
    let mut line = vec![span(Style::Dim, "[")];
    for cell in file_map(size, &item.received, &item.written, width).chars() {
        let style = match cell {
            '█' => Style::Disk,
            '▓' => Style::Memory,
            _ => Style::Dim,
        };
        match line.last_mut() {
            Some((last, text)) if *last == style && !text.ends_with('[') => text.push(cell),
            _ => line.push(span(style, cell)),
        }
    }
    line.push(span(Style::Dim, "]"));
    line
}

fn buffer_line(buffers: &[BufferStatus]) -> Line {
    let mut line = vec![span(Style::Plain, "buffers")];
    let mut writing = false;
    for (i, buffer) in buffers.iter().enumerate() {
        line.push(span(Style::Plain, if i == 0 { "  " } else { " " }));
        line.push(match buffer {
            BufferStatus::Free => span(Style::Dim, "[free]"),
            BufferStatus::Filling(p) => span(Style::Name, format!("[filling {p}%]")),
            // The disk thread takes one at a time.
            BufferStatus::Writing if !writing => {
                writing = true;
                span(Style::Memory, "[full → disk]")
            }
            BufferStatus::Writing => span(Style::Dim, "[queued]"),
        });
    }
    line
}

fn total_line(board: &BoardSnapshot) -> Line {
    let down: u64 = board.active.iter().map(|i| i.speed).sum();
    let mut line = vec![
        span(Style::Plain, "total"),
        span(Style::Speed, format!("  ↓ {}/s", bytes(down))),
        span(Style::Disk, format!("  disk {}/s", bytes(board.disk_speed))),
    ];
    if board.queued > 0 {
        line.push(span(Style::Dim, format!("  {} waiting", board.queued)));
    }
    line
}

fn truncate(line: Line, width: usize) -> Line {
    let mut room = width;
    let mut out = Line::new();
    for (style, text) in line {
        if room == 0 {
            break;
        }
        let kept: String = text.chars().take(room).collect();
        room -= kept.chars().count();
        out.push((style, kept));
    }
    out
}

/// The part of the screen that is redrawn.
pub fn layout(board: &BoardSnapshot, width: usize) -> Vec<Line> {
    let mut lines = Vec::new();
    for item in &board.active {
        lines.push(summary(item));
        if let Some(size) = item.size
            && width > 2
        {
            lines.push(bar(size, item, width - 2));
        }
    }
    if !board.active.is_empty() {
        if !board.buffers.is_empty() {
            lines.push(buffer_line(&board.buffers));
        }
        lines.push(total_line(board));
    } else if board.queued > 0 {
        lines.push(vec![span(Style::Dim, format!("{} waiting", board.queued))]);
    }
    if board.stopping {
        let text = "stopping: saving buffered data (Ctrl-C again to quit now)";
        lines.push(vec![span(Style::Warning, text)]);
    }
    lines.into_iter().map(|l| truncate(l, width)).collect()
}

/// `layout` without colour.
pub fn render(board: &BoardSnapshot, width: usize) -> Vec<String> {
    layout(board, width).iter().map(|l| paint(l, false)).collect()
}

/// Columns and rows, with the usual guess where the terminal gives none.
fn screen_size(reported: Option<(u16, u16)>) -> (usize, usize) {
    let (width, height) = reported.unwrap_or((0, 0));
    let or = |n: u16, default: usize| if n == 0 { default } else { usize::from(n) };
    (or(width, 80), or(height, 24))
}

/// The line left behind once a download is over.
pub fn final_line(item: &Item) -> Option<String> {
    let name = &item.name;
    let size = item.size.map(bytes).unwrap_or_else(|| bytes(item.received.covered()));
    match &item.status {
        Status::Finished(Outcome::Done) => Some(format!("{name}  {size}  done")),
        Status::Finished(Outcome::AlreadyDownloaded) => Some(format!("{name}  already downloaded")),
        Status::Finished(Outcome::Interrupted) => Some(format!("{name}  stopped, run again to resume")),
        Status::Failed(message) => Some(format!("yama-dm: {name}: failed: {message}")),
        _ => None,
    }
}

fn snapshot(progress: &Progress) -> Item {
    Item {
        name: progress.name(),
        size: progress.size(),
        status: progress.status(),
        // Order matters: what is on disk must not look newer than what arrived.
        written: progress.written(),
        received: progress.received(),
        speed: progress.speed(),
    }
}

#[derive(Default)]
struct Screen {
    reported: HashSet<usize>,
    said_stopping: bool,
    color: bool,
    color_errors: bool,
    /// (when, bytes on disk)
    disk: VecDeque<(Instant, u64)>,
}

impl Screen {
    fn disk_speed(&mut self, total: u64) -> u64 {
        let now = Instant::now();
        self.disk.push_back((now, total));
        while self.disk.len() > 2 && now - self.disk[1].0 >= Duration::from_secs(3) {
            self.disk.pop_front();
        }
        let (then, before) = self.disk[0];
        let seconds = (now - then).as_secs_f64();
        if seconds < 0.05 { 0 } else { ((total - before) as f64 / seconds) as u64 }
    }

    /// Prints what is new for good, then the live block.
    fn update(&mut self, board: &Board, drawn: &mut u16, live: bool, plain_due: bool, quiet: bool, stopping: bool) {
        prompt::erase(drawn);
        let mut out = std::io::stdout();
        let mut active = Vec::new();
        for (i, progress) in board.downloads().iter().enumerate() {
            if self.reported.contains(&i) {
                continue;
            }
            for notice in progress.take_notices() {
                if !quiet {
                    let _ = writeln!(out, "yama-dm: {notice}");
                }
            }
            let item = snapshot(progress);
            match final_line(&item) {
                Some(line) => {
                    self.reported.insert(i);
                    let style = match item.status {
                        Status::Failed(_) => Style::Warning,
                        Status::Finished(Outcome::Interrupted) => Style::Memory,
                        _ => Style::Disk,
                    };
                    let line = vec![span(style, line)];
                    if matches!(item.status, Status::Failed(_)) {
                        let _ = out.flush();
                        eprintln!("{}", paint(&line, self.color_errors));
                    } else if !quiet {
                        let _ = writeln!(out, "{}", paint(&line, self.color));
                    }
                }
                None => active.push(item),
            }
        }
        if quiet {
            return;
        }
        let disk_speed = self.disk_speed(board.pool.bytes_written() + board.cache.bytes_written());
        if live {
            let (width, height) = screen_size(crossterm::terminal::size().ok());
            let snapshot = BoardSnapshot { active, buffers: board.pool.buffers(), queued: board.queued(), stopping, disk_speed };
            // One column spare, so no line wraps and upsets the redraw.
            let mut lines = layout(&snapshot, width.saturating_sub(1));
            // Only what fits on screen can be redrawn.
            let room = height.saturating_sub(1).max(1);
            if lines.len() > room {
                lines.truncate(room - 1);
                lines.push(vec![span(Style::Dim, "…")]);
            }
            for line in &lines {
                let _ = writeln!(out, "{}", paint(line, self.color));
            }
            *drawn = lines.len() as u16;
        } else if stopping && !self.said_stopping {
            self.said_stopping = true;
            let _ = writeln!(out, "stopping: saving buffered data (Ctrl-C again to quit now)");
        } else if plain_due {
            for item in &active {
                let _ = writeln!(out, "{}", paint(&summary(item), false));
            }
            if !active.is_empty() {
                let snapshot = BoardSnapshot {
                    active,
                    buffers: Vec::new(),
                    queued: board.queued(),
                    stopping,
                    disk_speed,
                };
                let _ = writeln!(out, "{}", paint(&total_line(&snapshot), false));
            }
        }
        let _ = out.flush();
    }
}

/// Keeps the screen up to date until `finished`.
pub async fn watch(board: Arc<Board>, quiet: bool, stop: CancellationToken, finished: CancellationToken) {
    let live = std::io::stdout().is_terminal();
    let mut screen = Screen {
        color: color_on(live),
        color_errors: color_on(std::io::stderr().is_terminal()),
        ..Screen::default()
    };
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    let mut plain = Instant::now();
    loop {
        let last = tokio::select! {
            _ = tick.tick() => false,
            _ = finished.cancelled() => true,
        };
        let plain_due = !last && plain.elapsed() >= Duration::from_secs(5);
        if plain_due {
            plain = Instant::now();
        }
        let stopping = stop.is_cancelled() && !last;
        match prompt::screen() {
            Some(mut drawn) => {
                screen.update(&board, &mut drawn, live, plain_due, quiet, stopping);
                if last {
                    prompt::erase(&mut drawn);
                }
            }
            // A question is on screen. At the very end it is abandoned.
            None if last => screen.update(&board, &mut 0, false, false, quiet, stopping),
            None => {}
        }
        if last {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buffer::BufferStatus;
    use crate::download::{Outcome, Status};
    use crate::ranges::RangeSet;

    fn set(end: u64) -> RangeSet {
        let mut s = RangeSet::default();
        s.insert(0..end);
        s
    }

    fn item(size: Option<u64>) -> Item {
        Item {
            name: "a-rather-long-file-name-for-a-narrow-terminal.iso".into(),
            size,
            status: Status::Downloading,
            received: set(3 << 20),
            written: set(1 << 20),
            speed: 1 << 20,
        }
    }

    #[test]
    fn map_cells() {
        assert_eq!(file_map(100, &set(60), &set(40), 10), "████▓▓░░░░");
    }

    #[test]
    fn map_edges() {
        assert_eq!(file_map(0, &set(0), &set(0), 4), "████");
        assert_eq!(file_map(2, &set(1), &set(1), 4), "██░░");
        assert_eq!(file_map(10, &set(4), &set(4), 1), "░");
        assert_eq!(file_map(10, &set(5), &set(0), 1), "▓");
        assert_eq!(file_map(u64::MAX, &set(u64::MAX), &set(u64::MAX), 3), "███");
    }

    #[test]
    fn amounts() {
        assert_eq!(bytes(999), "999 B");
        assert_eq!(bytes(4_509_715_661), "4.2 GiB");
        assert_eq!(bytes(112 << 20), "112 MiB");
        assert_eq!(duration(15), "0:15");
        assert_eq!(duration(3_725), "1:02:05");
    }

    #[test]
    fn lines_in_order() {
        let snapshot = BoardSnapshot {
            active: vec![item(Some(10 << 20))],
            buffers: vec![BufferStatus::Writing, BufferStatus::Filling(42), BufferStatus::Free],
            queued: 2,
            stopping: false,
            disk_speed: 2 << 20,
        };
        let lines = render(&snapshot, 100);
        assert!(lines[0].contains("30%") && lines[0].contains("1.0 MiB/s") && lines[0].contains("ETA 0:07"), "{lines:?}");
        assert!(lines[1].starts_with('[') && lines[1].ends_with(']'));
        assert_eq!(lines[2], "buffers  [full → disk] [filling 42%] [free]");
        assert_eq!(lines[3], "total  ↓ 1.0 MiB/s  disk 2.0 MiB/s  2 waiting");
    }

    #[test]
    fn total_adds_every_download() {
        let snapshot = BoardSnapshot {
            active: vec![item(None), item(None), item(None)],
            buffers: vec![BufferStatus::Writing, BufferStatus::Writing],
            queued: 0,
            stopping: false,
            disk_speed: 0,
        };
        let lines = render(&snapshot, 100);
        assert_eq!(lines[3], "buffers  [full → disk] [queued]");
        assert_eq!(lines[4], "total  ↓ 3.0 MiB/s  disk 0 B/s");
    }

    #[test]
    fn colour_changes_nothing_but_colour() {
        let snapshot = BoardSnapshot {
            active: vec![item(Some(10 << 20))],
            buffers: vec![BufferStatus::Filling(5)],
            queued: 1,
            stopping: false,
            disk_speed: 0,
        };
        let lines = layout(&snapshot, 60);
        let strip = |s: String| {
            let mut out = String::new();
            let mut in_escape = false;
            for c in s.chars() {
                match c {
                    '\x1b' => in_escape = true,
                    'm' if in_escape => in_escape = false,
                    c if !in_escape => out.push(c),
                    _ => {}
                }
            }
            out
        };
        for (line, plain) in lines.iter().zip(render(&snapshot, 60)) {
            assert_eq!(paint(line, false), plain);
            assert_eq!(strip(paint(line, true)), plain);
        }
        assert!(paint(&lines[1], true).contains('\x1b'));
    }

    #[test]
    fn says_it_is_stopping() {
        let snapshot = BoardSnapshot { active: vec![item(None)], buffers: vec![], queued: 0, stopping: true, disk_speed: 0 };
        let last = render(&snapshot, 100).pop().unwrap();
        assert!(last.contains("Ctrl-C again"), "{last}");
    }

    #[test]
    fn unknown_size_has_no_bar() {
        let snapshot = BoardSnapshot { active: vec![item(None)], buffers: vec![], queued: 0, stopping: false, disk_speed: 0 };
        let lines = render(&snapshot, 100);
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[0].contains("3.0 MiB") && !lines[0].contains('%'));
    }

    #[test]
    fn never_wider_than_the_terminal() {
        let snapshot = BoardSnapshot {
            active: vec![item(Some(10 << 20)), item(None)],
            buffers: vec![BufferStatus::Writing; 16],
            queued: 1,
            stopping: true,
            disk_speed: 1,
        };
        for width in [1, 20, 80, 200] {
            for line in render(&snapshot, width) {
                assert!(line.chars().count() <= width, "{width}: {line}");
            }
        }
    }

    #[test]
    fn terminals_that_report_no_size() {
        assert_eq!(screen_size(Some((0, 0))), (80, 24));
        assert_eq!(screen_size(None), (80, 24));
        assert_eq!(screen_size(Some((120, 0))), (120, 24));
    }

    #[test]
    fn finished_lines() {
        let mut i = item(Some(10 << 20));
        for (status, words) in [
            (Status::Finished(Outcome::Done), "done"),
            (Status::Finished(Outcome::AlreadyDownloaded), "already downloaded"),
            (Status::Finished(Outcome::Interrupted), "run again to resume"),
            (Status::Failed("404".into()), "failed: 404"),
        ] {
            i.status = status;
            assert!(final_line(&i).unwrap().contains(words));
        }
        i.status = Status::Downloading;
        assert_eq!(final_line(&i), None);
    }
}
