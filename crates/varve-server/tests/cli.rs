use std::path::PathBuf;

use clap::error::ErrorKind;
use varve_server::cli::{Args, parse};

fn argv(args: &[&str]) -> Vec<String> {
    std::iter::once("varved")
        .chain(args.iter().copied())
        .map(String::from)
        .collect()
}

fn ok(args: &[&str]) -> Args {
    parse(argv(args)).unwrap_or_else(|e| panic!("{args:?}: {e}"))
}

fn err(args: &[&str]) -> ErrorKind {
    match parse(argv(args)) {
        Ok(a) => panic!("{args:?} parsed as {a:?}"),
        Err(e) => e.kind(),
    }
}

#[test]
fn short_and_long_config() {
    let want = Args {
        config: PathBuf::from("varve.toml"),
        force_truncate: vec![],
    };
    assert_eq!(ok(&["-c", "varve.toml"]), want);
    assert_eq!(ok(&["--config", "varve.toml"]), want);
    assert_eq!(ok(&["--config=varve.toml"]), want);
    assert_eq!(ok(&["-cvarve.toml"]), want);
}

#[test]
fn config_is_required() {
    assert_eq!(err(&[]), ErrorKind::MissingRequiredArgument);
    assert_eq!(
        err(&["--force-truncate", "t"]),
        ErrorKind::MissingRequiredArgument
    );
}

#[test]
fn config_needs_a_value() {
    assert_eq!(err(&["--config"]), ErrorKind::InvalidValue);
}

#[test]
fn last_config_wins() {
    assert_eq!(
        ok(&["-c", "a.toml", "--config", "b.toml"]).config,
        PathBuf::from("b.toml")
    );
}

#[test]
fn force_truncate_repeats_in_order() {
    let args = ok(&[
        "--force-truncate",
        "events",
        "-c",
        "varve.toml",
        "--force-truncate=__offsets",
    ]);
    assert_eq!(args.config, PathBuf::from("varve.toml"));
    assert_eq!(args.force_truncate, ["events", "__offsets"]);
}

#[test]
fn force_truncate_needs_a_value() {
    assert_eq!(
        err(&["-c", "varve.toml", "--force-truncate"]),
        ErrorKind::InvalidValue
    );
}

#[test]
fn unknown_flag_and_stray_argument() {
    assert_eq!(
        err(&["-c", "varve.toml", "--verbose"]),
        ErrorKind::UnknownArgument
    );
    assert_eq!(
        err(&["-c", "varve.toml", "extra"]),
        ErrorKind::UnknownArgument
    );
}

#[test]
fn help_and_version() {
    for flag in ["-h", "--help"] {
        assert_eq!(err(&[flag]), ErrorKind::DisplayHelp);
    }
    for flag in ["-V", "--version"] {
        assert_eq!(err(&[flag]), ErrorKind::DisplayVersion);
    }
    assert_eq!(
        err(&["--force-truncate", "t", "-h"]),
        ErrorKind::DisplayHelp
    );
}

#[test]
fn help_and_version_text() {
    let help = parse(argv(&["--help"])).unwrap_err().to_string();
    assert!(help.contains("--config <FILE>"), "{help}");
    assert!(help.contains("--force-truncate <NAME>"), "{help}");
    assert!(help.contains("Loses that data"), "{help}");
    assert!(help.contains("this run only"), "{help}");
    let short = parse(argv(&["-h"])).unwrap_err().to_string();
    assert!(short.contains("loses data; this run only"), "{short}");
    let version = parse(argv(&["-V"])).unwrap_err().to_string();
    assert_eq!(
        version.trim_end(),
        format!("varved {}", env!("CARGO_PKG_VERSION"))
    );
}
