// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

//! Questions on the terminal, asked without the progress display drawing over
//! them.

use std::io::{self, IsTerminal, Read, Write};
use std::sync::{Mutex, MutexGuard};

use crossterm::cursor::MoveToPreviousLine;
use crossterm::terminal::{Clear, ClearType};

use crate::sys::Terminal;

/// Lines of the live display now on screen. Whoever holds this owns the
/// terminal.
static SCREEN: Mutex<u16> = Mutex::new(0);

/// The display's turn, unless a question is waiting for its answer.
pub fn screen() -> Option<MutexGuard<'static, u16>> {
    match SCREEN.try_lock() {
        Ok(guard) => Some(guard),
        Err(std::sync::TryLockError::Poisoned(e)) => Some(e.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => None,
    }
}

/// Takes the live display off the screen.
pub fn erase(drawn: &mut u16) {
    if *drawn > 0 {
        let _ = crossterm::execute!(io::stdout(), MoveToPreviousLine(*drawn), Clear(ClearType::FromCursorDown));
        *drawn = 0;
    }
}

/// Whether there is someone to ask.
pub fn interactive() -> bool {
    io::stdin().is_terminal() && io::stderr().is_terminal()
}

/// Puts echo back if a question was interrupted. Call before exiting.
pub fn restore_terminal() {
    Terminal::restore();
}

fn read_answer(question: &str, secret: bool) -> io::Result<String> {
    let mut drawn = SCREEN.lock().unwrap_or_else(|e| e.into_inner());
    erase(&mut drawn);
    let mut tty = Terminal::open()?;
    if secret {
        tty.hide_input()?;
    }
    tty.write_all(question.as_bytes())?;
    let mut answer = Vec::new();
    let mut byte = [0];
    let result = loop {
        match tty.read(&mut byte) {
            Ok(0) => break Ok(()),
            Ok(_) if byte[0] == b'\n' => break Ok(()),
            Ok(_) => answer.push(byte[0]),
            Err(e) => break Err(e),
        }
    };
    if secret {
        restore_terminal();
        let _ = tty.write_all(b"\n");
    }
    result.map(|()| String::from_utf8_lossy(&answer).trim_end_matches('\r').to_string())
}

/// Asks and waits for a line. `secret` input is not shown.
pub async fn ask(question: String, secret: bool) -> io::Result<String> {
    // Its own thread, so that stopping the program need not wait for Enter.
    let (reply, answer) = tokio::sync::oneshot::channel();
    std::thread::Builder::new().name("yama-dm-ask".into()).spawn(move || {
        let _ = reply.send(read_answer(&question, secret));
    })?;
    answer.await.map_err(|_| io::Error::other("the question was not answered"))?
}
