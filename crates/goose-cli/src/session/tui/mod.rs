mod agents;
mod app;
mod composer;
mod dialog;
mod markdown;
mod queue;
mod screen;
mod text;
mod transcript;

use anyhow::{bail, Result};
use goose::config::Config;
use std::io::IsTerminal;

/// Whether to use the TUI: an explicit request needs a terminal, while the
/// configured default falls back to the classic prompt when output is piped.
pub fn enabled(requested: bool) -> Result<bool> {
    let terminal = std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
    if requested && !terminal {
        bail!("--tui requires an interactive terminal");
    }
    Ok(terminal
        && (requested
            || Config::global()
                .get_param::<bool>("GOOSE_CLI_TUI")
                .unwrap_or(false)))
}
