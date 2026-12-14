// yama-dm - A fast, segmented downloader for HTTP, HTTPS, FTP, FTPS, SFTP, Metalink and BitTorrent.
// Copyright (c) 2026 by Filip Butkiewicz <https://github.com/philipbutkiewicz> and contributors.

use std::io::IsTerminal;
use std::process::ExitCode;
use std::sync::Arc;

use yama_dm::cli::{CliError, config_from, physical_memory};
use yama_dm::queue::{Board, run};
use yama_dm::ui::{banner, color_on, watch};
use tokio_util::sync::CancellationToken;

fn main() -> ExitCode {
    let config = match config_from(std::env::args(), physical_memory()) {
        Ok(config) => Arc::new(config),
        Err(CliError::Args(e)) => e.exit(),
        Err(e) => {
            eprintln!("yama-dm: {e}");
            return ExitCode::FAILURE;
        }
    };
    if let Some(path) = &config.log
        && let Err(e) = yama_dm::log::open(path)
    {
        eprintln!("yama-dm: cannot write the log {}: {e}", path.display());
        return ExitCode::FAILURE;
    }
    if config.logo && !config.quiet {
        println!("{}", banner(color_on(std::io::stdout().is_terminal())));
    }
    yama_dm::log::line(&format!(
        "started yama-dm {} with {} download(s) into {}",
        env!("CARGO_PKG_VERSION"),
        config.urls.len(),
        config.dir.display()
    ));
    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("yama-dm: cannot start: {e}");
            return ExitCode::FAILURE;
        }
    };
    let status = runtime.block_on(async move {
        let cancel = CancellationToken::new();
        stop_on_signals(cancel.clone());
        let board = Arc::new(Board::new(&config));
        let finished = CancellationToken::new();
        let display = tokio::spawn(watch(board.clone(), config.quiet, cancel.clone(), finished.clone()));
        let status = run(config, cancel, board).await;
        finished.cancel();
        let _ = display.await;
        yama_dm::log::line(&format!("finished with exit status {status}"));
        status
    });
    yama_dm::prompt::restore_terminal();
    ExitCode::from(status)
}

/// The first signal saves and stops; a second quits at once.
fn stop(cancel: &CancellationToken) {
    if cancel.is_cancelled() {
        yama_dm::prompt::restore_terminal();
        std::process::exit(130);
    }
    cancel.cancel();
}

/// A closed terminal or a plain `kill` count too, so buffered data is not
/// thrown away.
#[cfg(unix)]
fn stop_on_signals(cancel: CancellationToken) {
    use tokio::signal::unix::{SignalKind, signal};

    for kind in [SignalKind::interrupt(), SignalKind::terminate(), SignalKind::hangup()] {
        let Ok(mut signals) = signal(kind) else { continue };
        let cancel = cancel.clone();
        tokio::spawn(async move {
            while signals.recv().await.is_some() {
                stop(&cancel);
            }
        });
    }
}

/// Ctrl-C, Ctrl-Break, and closing the console window.
#[cfg(windows)]
fn stop_on_signals(cancel: CancellationToken) {
    use tokio::signal::windows::{ctrl_break, ctrl_c, ctrl_close};

    macro_rules! watch {
        ($signal:expr) => {
            if let Ok(mut signals) = $signal {
                let cancel = cancel.clone();
                tokio::spawn(async move {
                    while signals.recv().await.is_some() {
                        stop(&cancel);
                    }
                });
            }
        };
    }
    watch!(ctrl_c());
    watch!(ctrl_break());
    watch!(ctrl_close());
}
