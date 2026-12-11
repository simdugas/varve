use std::path::{Path, PathBuf};

use varve_server::cli;
use varve_server::config::{Config, Durability};

fn packaging(file: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../packaging/systemd")
        .join(file);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

#[test]
fn the_sample_config_parses_with_the_unit_directories() {
    let config = Config::parse_for_cpus(&packaging("varved.toml"), 4).expect("sample parses");
    assert_eq!(config.durability, Durability::GroupCommit);
    assert_eq!(config.data_dir, Some(PathBuf::from("/var/lib/varve")));
    assert_eq!(config.listen.uds_dir, Some(PathBuf::from("/run/varve")));
}

#[test]
fn the_unit_starts_varved_with_the_sample_config() {
    let unit = packaging("varved.service");
    let exec = unit
        .lines()
        .find_map(|l| l.strip_prefix("ExecStart="))
        .expect("ExecStart");
    let argv: Vec<&str> = exec.split_whitespace().collect();
    assert_eq!(argv[0], "/usr/bin/varved");
    let args = cli::parse(argv).expect("ExecStart parses");
    assert_eq!(args.config, PathBuf::from("/etc/varve/varved.toml"));
    assert!(args.force_truncate.is_empty());
}
