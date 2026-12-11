use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;

use crate::config::Config;
use crate::logging::error;
use crate::server::{Server, StartOptions};
use crate::shutdown;

/// Parsed `varved` command line.
#[derive(Debug, Clone, PartialEq, Eq, Parser)]
#[command(
    name = "varved",
    version,
    about = "Varve server: append-only log over io_uring"
)]
pub struct Args {
    /// TOML config file
    ///
    /// Given more than once, the last one wins.
    #[arg(short, long, value_name = "FILE", overrides_with = "config")]
    pub config: PathBuf,
    /// Truncate topic NAME at its first invalid batch (loses data; this run only)
    ///
    /// Recovers topic NAME (or, for __offsets, every core's offsets log)
    /// by truncating at the first invalid batch, even if valid data follows
    /// it. Loses that data. Applies to this run only. Repeatable.
    #[arg(long, value_name = "NAME")]
    pub force_truncate: Vec<String>,
}

pub fn parse<I, T>(argv: I) -> Result<Args, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    Args::try_parse_from(argv)
}

/// Exit code for a start that can't succeed until the operator changes
/// something: an unreadable or invalid config, an unknown
/// `--force-truncate` name, or a preflight refusal. It is `EX_CONFIG`
/// from `sysexits.h`; the systemd unit lists it in
/// `RestartPreventExitStatus=` so a supervisor doesn't retry in a loop.
/// Other start failures exit 1 and may be retried.
pub const EXIT_CONFIG: u8 = 78;

pub fn main() -> ExitCode {
    let Args {
        config: path,
        force_truncate,
    } = match parse(std::env::args_os()) {
        Ok(a) => a,
        Err(e) => {
            let _ = e.print();
            return ExitCode::from(e.exit_code() as u8);
        }
    };
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) => {
            error!("reading {}: {e}", path.display());
            return ExitCode::from(EXIT_CONFIG);
        }
    };
    let config = match Config::parse(&text) {
        Ok(c) => c,
        Err(e) => {
            error!("{}: {e}", path.display());
            return ExitCode::from(EXIT_CONFIG);
        }
    };
    let timeout = config.shutdown_timeout;
    // Before any thread starts, so every thread inherits the blocked mask
    // and only the signal thread receives SIGTERM/SIGINT.
    if let Err(e) = shutdown::block_signals() {
        error!("blocking signals: {e}");
        return ExitCode::FAILURE;
    }
    let server = match Server::start(
        config,
        StartOptions {
            force_truncate,
            ..StartOptions::default()
        },
    ) {
        Ok(s) => s,
        Err(e) => {
            error!("{e}");
            return if e.is_permanent() {
                ExitCode::from(EXIT_CONFIG)
            } else {
                ExitCode::FAILURE
            };
        }
    };
    shutdown::run_until_signalled(server, timeout);
    ExitCode::SUCCESS
}
