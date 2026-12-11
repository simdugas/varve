//! `varve`: the command-line tool for Varve (ADR 0015), over
//! `varve-client`, with a load generator (`varve bench`). Linux with
//! io_uring only, like the server.
//!
//! Exit codes: 0 success; 1 the operation failed (an unacked record, a
//! server error such as `UNKNOWN_TOPIC` or `CONSUMER_BUSY`); 2 usage;
//! 3 server unreachable or timeout; 130 interrupted by Ctrl-C. Errors go
//! to stderr as one line, `varve: <message>`.

pub mod args;
mod bench;
mod consume;
mod info;
mod output;
mod produce;
mod signal;
mod util;

use std::process::ExitCode;

use clap::CommandFactory;

use crate::args::{Args, Command, Shell};
use crate::util::Failure;

pub fn main() -> ExitCode {
    let args = match args::parse(std::env::args_os()) {
        Ok(a) => a,
        Err(e) => {
            let _ = e.print();
            return ExitCode::from(e.exit_code() as u8);
        }
    };
    let code = match run(args) {
        Ok(code) => code,
        Err(f) => {
            if let Some(m) = &f.message {
                eprintln!("varve: {m}");
            }
            f.code
        }
    };
    ExitCode::from(code)
}

fn run(args: Args) -> Result<u8, Failure> {
    if let Command::Completions(c) = &args.command {
        let shell = match c.shell {
            Shell::Bash => clap_complete::Shell::Bash,
            Shell::Zsh => clap_complete::Shell::Zsh,
            Shell::Fish => clap_complete::Shell::Fish,
        };
        let mut script = Vec::new();
        clap_complete::generate(shell, &mut Args::command(), "varve", &mut script);
        output::write_stdout(&script)?;
        return Ok(0);
    }
    if let Command::Bench(b) = &args.command {
        return bench::run(&args, b);
    }
    let mut rt = util::runtime()?;
    rt.block_on(async move {
        match &args.command {
            Command::Produce(p) => produce::run(&args, p).await,
            Command::Consume(c) => consume::run(&args, c).await,
            Command::Topics => info::topics(&args).await,
            Command::Offsets(o) => info::offsets(&args, o).await,
            Command::Stats(s) => info::stats(&args, s).await,
            Command::Completions(_) | Command::Bench(_) => unreachable!("handled above"),
        }
    })
}
