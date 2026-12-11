use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use clap::error::ErrorKind;
use varve_cli::args::{
    Args, Codec, Command, Consume, Cpus, Field, Output, Produce, Shell, Start, parse,
};

static ENV: Mutex<()> = Mutex::new(());

fn env() -> MutexGuard<'static, ()> {
    let guard = ENV.lock().unwrap_or_else(|e| e.into_inner());
    // SAFETY: every test touching the environment holds `ENV`, and clap
    // reads it through std's accessors; nothing here calls C's getenv.
    unsafe { std::env::remove_var("VARVE_ADDR") };
    guard
}

fn parse_argv(argv: &[&str]) -> Result<Args, clap::Error> {
    let mut v = vec!["varve"];
    v.extend_from_slice(argv);
    parse(v)
}

fn ok_locked(argv: &[&str]) -> Args {
    match parse_argv(argv) {
        Ok(a) => a,
        Err(e) => panic!("{argv:?} should parse: {e}"),
    }
}

fn ok(argv: &[&str]) -> Args {
    let _env = env();
    ok_locked(argv)
}

fn err(argv: &[&str]) -> ErrorKind {
    let _env = env();
    match parse_argv(argv) {
        Ok(a) => panic!("{argv:?} should fail, got {a:?}"),
        Err(e) => e.kind(),
    }
}

fn produce(argv: &[&str]) -> Produce {
    match ok(argv).command {
        Command::Produce(p) => p,
        c => panic!("not produce: {c:?}"),
    }
}

fn consume(argv: &[&str]) -> Consume {
    match ok(argv).command {
        Command::Consume(c) => c,
        c => panic!("not consume: {c:?}"),
    }
}

#[test]
fn global_flag_defaults_and_varve_addr() {
    let _env = env();
    let a = ok_locked(&["topics"]);
    assert_eq!(a.addr, "127.0.0.1:7400");
    assert_eq!(a.output, Output::Text);
    assert_eq!(a.connect_timeout, Duration::from_secs(5));
    assert_eq!(a.request_timeout, Duration::from_secs(30));
    assert_eq!(a.command, Command::Topics);

    // SAFETY: we hold `ENV` (see `env`).
    unsafe { std::env::set_var("VARVE_ADDR", "/tmp/varve.sock") };
    assert_eq!(ok_locked(&["topics"]).addr, "/tmp/varve.sock");
    assert_eq!(
        ok_locked(&["topics", "-a", "127.0.0.1:1"]).addr,
        "127.0.0.1:1"
    );
    // SAFETY: as above.
    unsafe { std::env::remove_var("VARVE_ADDR") };
}

#[test]
fn global_flags_go_before_or_after_the_command() {
    let a = ok(&["-a", "/run/varve/core-0.sock", "-o", "json", "topics"]);
    assert_eq!(a.addr, "/run/varve/core-0.sock");
    assert_eq!(a.output, Output::Json);
    let a = ok(&[
        "topics",
        "--addr",
        "10.0.0.1:9000",
        "--output=json",
        "--connect-timeout",
        "250ms",
        "--request-timeout",
        "1m",
    ]);
    assert_eq!(a.addr, "10.0.0.1:9000");
    assert_eq!(a.output, Output::Json);
    assert_eq!(a.connect_timeout, Duration::from_millis(250));
    assert_eq!(a.request_timeout, Duration::from_secs(60));
    assert_eq!(err(&["topics", "-o", "yaml"]), ErrorKind::InvalidValue);
    assert_eq!(
        err(&["topics", "--connect-timeout", "soon"]),
        ErrorKind::ValueValidation
    );
}

#[test]
fn produce_flags() {
    let p = produce(&["produce", "t"]);
    assert_eq!(p.topic, "t");
    assert_eq!(p.value, None);
    assert_eq!(p.key, None);
    assert_eq!(p.key_sep, None);
    assert!(!p.null && !p.raw);
    assert_eq!(p.linger, Duration::from_millis(5));
    assert_eq!(p.batch_bytes, 1 << 20);
    assert_eq!(p.compression, Codec::Lz4);

    let p = produce(&[
        "produce",
        "t",
        "v",
        "--key",
        "k",
        "--linger",
        "20ms",
        "--batch-bytes",
        "4096",
        "--compression",
        "none",
    ]);
    assert_eq!(p.value.as_deref(), Some("v".as_ref()));
    assert_eq!(p.key.as_deref(), Some("k".as_ref()));
    assert_eq!(p.linger, Duration::from_millis(20));
    assert_eq!(p.batch_bytes, 4096);
    assert_eq!(p.compression, Codec::None);

    let p = produce(&["produce", "t", "-0", "--key-sep", "="]);
    assert!(p.null);
    assert_eq!(p.key_sep.as_deref(), Some("=".as_ref()));
    assert!(produce(&["produce", "t", "--raw"]).raw);
}

#[test]
fn produce_rejects_conflicting_inputs() {
    assert_eq!(err(&["produce"]), ErrorKind::MissingRequiredArgument);
    assert_eq!(
        err(&["produce", "t", "v", "--raw"]),
        ErrorKind::ArgumentConflict
    );
    assert_eq!(
        err(&["produce", "t", "v", "-0"]),
        ErrorKind::ArgumentConflict
    );
    assert_eq!(
        err(&["produce", "t", "--raw", "-0"]),
        ErrorKind::ArgumentConflict
    );
    assert_eq!(
        err(&["produce", "t", "--raw", "--key-sep", "="]),
        ErrorKind::ArgumentConflict
    );
    assert_eq!(
        err(&["produce", "t", "--key", "k", "--key-sep", "="]),
        ErrorKind::ArgumentConflict
    );
    assert_eq!(
        err(&["produce", "t", "--compression", "zstd"]),
        ErrorKind::InvalidValue
    );
    assert_eq!(
        err(&["produce", "t", "--batch-bytes", "0"]),
        ErrorKind::ValueValidation
    );
}

#[test]
fn consume_flags() {
    let c = consume(&["consume", "t"]);
    assert_eq!(c.topic, "t");
    assert_eq!(c.name, None);
    assert_eq!(c.from, None);
    assert!(!c.follow && !c.no_commit && !c.raw_values);
    assert_eq!(c.count, None);
    assert!(c.print.is_empty());

    let c = consume(&[
        "consume",
        "t",
        "--name",
        "app",
        "--from",
        "latest",
        "-f",
        "-n",
        "10",
        "--no-commit",
        "--print",
        "offset,ts,key",
    ]);
    assert_eq!(c.name.as_deref(), Some("app"));
    assert_eq!(c.from, Some(Start::Latest));
    assert!(c.follow && c.no_commit);
    assert_eq!(c.count, Some(10));
    assert_eq!(c.print, vec![Field::Offset, Field::Ts, Field::Key]);

    assert_eq!(
        consume(&["consume", "t", "--from", "earliest"]).from,
        Some(Start::Earliest)
    );
    assert_eq!(
        consume(&["consume", "t", "--from", "42"]).from,
        Some(Start::Offset(42))
    );
    assert!(consume(&["consume", "t", "-n", "1", "--raw-values"]).raw_values);
}

#[test]
fn consume_rejects_bad_flags() {
    assert_eq!(
        err(&["consume", "t", "--from", "middle"]),
        ErrorKind::ValueValidation
    );
    assert_eq!(
        err(&["consume", "t", "--name", ""]),
        ErrorKind::InvalidValue
    );
    assert_eq!(
        err(&["consume", "t", "--print", "value"]),
        ErrorKind::InvalidValue
    );
    assert_eq!(
        err(&["consume", "t", "-n", "many"]),
        ErrorKind::ValueValidation
    );
}

#[test]
fn raw_values_needs_exactly_one_record_and_text_output() {
    assert_eq!(
        err(&["consume", "t", "--raw-values"]),
        ErrorKind::MissingRequiredArgument
    );
    assert_eq!(
        err(&["consume", "t", "-n", "2", "--raw-values"]),
        ErrorKind::MissingRequiredArgument
    );
    assert_eq!(
        err(&["consume", "t", "-n", "1", "--raw-values", "--print", "key"]),
        ErrorKind::ArgumentConflict
    );
    assert_eq!(
        err(&["-o", "json", "consume", "t", "-n", "1", "--raw-values"]),
        ErrorKind::ArgumentConflict
    );
}

#[test]
fn other_commands() {
    match ok(&["offsets", "t", "--name", "app"]).command {
        Command::Offsets(o) => {
            assert_eq!(o.topic, "t");
            assert_eq!(o.name.as_deref(), Some("app"));
        }
        c => panic!("{c:?}"),
    }
    match ok(&["stats"]).command {
        Command::Stats(s) => assert_eq!(s.core, None),
        c => panic!("{c:?}"),
    }
    match ok(&["stats", "--core", "3"]).command {
        Command::Stats(s) => assert_eq!(s.core, Some(3)),
        c => panic!("{c:?}"),
    }
    for (arg, shell) in [
        ("bash", Shell::Bash),
        ("zsh", Shell::Zsh),
        ("fish", Shell::Fish),
    ] {
        match ok(&["completions", arg]).command {
            Command::Completions(c) => assert_eq!(c.shell, shell),
            c => panic!("{c:?}"),
        }
    }
    assert_eq!(err(&["completions", "powershell"]), ErrorKind::InvalidValue);
    assert_eq!(err(&["offsets"]), ErrorKind::MissingRequiredArgument);
}

#[test]
fn usage_errors_help_and_version() {
    assert_eq!(
        err(&[]),
        ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
    );
    assert_eq!(err(&["frobnicate"]), ErrorKind::InvalidSubcommand);
    assert_eq!(err(&["topics", "--bogus"]), ErrorKind::UnknownArgument);
    assert_eq!(err(&["--help"]), ErrorKind::DisplayHelp);
    assert_eq!(err(&["consume", "-h"]), ErrorKind::DisplayHelp);
    assert_eq!(err(&["-V"]), ErrorKind::DisplayVersion);
}

fn bench(argv: &[&str]) -> varve_cli::args::Bench {
    match ok(argv).command {
        Command::Bench(b) => b,
        c => panic!("not bench: {c:?}"),
    }
}

#[test]
fn bench_defaults() {
    let b = bench(&["bench", "t"]);
    assert_eq!(b.topics, ["t"]);
    assert_eq!(b.producers, 1);
    assert_eq!(b.consumers, None);
    assert_eq!(b.message_size, 100);
    assert_eq!(b.duration, Duration::from_secs(10));
    assert_eq!(b.warmup, Duration::from_secs(2));
    assert_eq!(b.rate, None);
    assert!(!b.max);
    assert_eq!(b.step, Duration::from_secs(5));
    assert_eq!(b.max_rate, None);
    assert_eq!(b.slo, None);
    assert!(!b.compressible);
    assert_eq!(b.cpus, None);
    let p = produce(&["produce", "t"]);
    assert_eq!(b.linger, p.linger);
    assert_eq!(b.batch_bytes, p.batch_bytes);
    assert_eq!(b.compression, p.compression);
}

#[test]
fn bench_flags() {
    let b = bench(&[
        "bench",
        "a",
        "b",
        "--producers",
        "4",
        "--consumers",
        "0",
        "-s",
        "4KiB",
        "--duration",
        "1m",
        "--warmup",
        "0s",
        "--rate",
        "50000",
        "--linger",
        "1ms",
        "--batch-bytes",
        "65536",
        "--compression",
        "none",
        "--compressible",
        "--cpus",
        "4-7,10",
    ]);
    assert_eq!(b.topics, ["a", "b"]);
    assert_eq!(b.producers, 4);
    assert_eq!(b.consumers, Some(0));
    assert_eq!(b.message_size, 4096);
    assert_eq!(b.duration, Duration::from_secs(60));
    assert_eq!(b.warmup, Duration::ZERO);
    assert_eq!(b.rate, Some(50_000));
    assert_eq!(b.linger, Duration::from_millis(1));
    assert_eq!(b.batch_bytes, 65536);
    assert_eq!(b.compression, Codec::None);
    assert!(b.compressible);
    assert_eq!(b.cpus, Some(Cpus(vec![4, 5, 6, 7, 10])));

    let b = bench(&[
        "bench",
        "a",
        "--max",
        "--step",
        "500ms",
        "--max-rate",
        "64000",
        "--slo",
        "5ms",
    ]);
    assert!(b.max);
    assert_eq!(b.step, Duration::from_millis(500));
    assert_eq!(b.max_rate, Some(64_000));
    assert_eq!(b.slo, Some(Duration::from_millis(5)));
}

#[test]
fn bench_message_size_units_and_minimum() {
    let size = |s: &str| bench(&["bench", "t", "-s", s]).message_size;
    assert_eq!(size("8"), 8);
    assert_eq!(size("100B"), 100);
    assert_eq!(size("4KiB"), 4096);
    assert_eq!(size("1MiB"), 1 << 20);
    assert_eq!(
        bench(&["bench", "t", "--record-size", "2KiB"]).message_size,
        2048
    );
    assert_eq!(
        bench(&["bench", "t", "--message-size", "16"]).message_size,
        16
    );
    for bad in ["7", "0", "", "4kb", "1.5KiB", "KiB", "2GiB"] {
        assert_eq!(
            err(&["bench", "t", "-s", bad]),
            ErrorKind::ValueValidation,
            "{bad:?}"
        );
    }
}

#[test]
fn bench_usage_errors() {
    assert_eq!(err(&["bench"]), ErrorKind::MissingRequiredArgument);
    assert_eq!(
        err(&["bench", "t", "--producers", "0"]),
        ErrorKind::ValueValidation
    );
    assert_eq!(
        err(&["bench", "t", "--rate", "0"]),
        ErrorKind::ValueValidation
    );
    assert_eq!(
        err(&["bench", "t", "--max", "--rate", "10"]),
        ErrorKind::ArgumentConflict
    );
    assert_eq!(
        err(&["bench", "t", "--max", "--duration", "1s"]),
        ErrorKind::ArgumentConflict
    );
    for flag in [["--step", "1s"], ["--max-rate", "1000"], ["--slo", "1ms"]] {
        assert_eq!(
            err(&["bench", "t", flag[0], flag[1]]),
            ErrorKind::MissingRequiredArgument,
            "{flag:?}"
        );
    }
    assert_eq!(
        err(&["bench", "t", "--max", "--max-rate", "0"]),
        ErrorKind::ValueValidation
    );
    for bad in ["", "7-4", "a", "1,", "1-"] {
        assert_eq!(
            err(&["bench", "t", "--cpus", bad]),
            ErrorKind::ValueValidation,
            "{bad:?}"
        );
    }
}
