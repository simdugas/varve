use std::net::{IpAddr, Ipv4Addr};
use std::path::PathBuf;
use std::time::Duration;

use varve_server::config::{Config, Durability};

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

const ADR_EXAMPLE: &str = r#"
data_dir = "/var/lib/varve"
durability = "group_commit"          # "memory" | "group_commit" | "fsync" (ADR 0008)
cores = 3                            # default: available_cpus - 1
memory_pool_bytes = "512MiB"         # ADR 0007
max_batch_bytes = "1MiB"             # ADR 0010

[listen]
tcp_bind = "127.0.0.1"
tcp_base_port = 7400                 # core i listens on base + i
uds_dir = "/run/varve"         # core i listens on core-<i>.sock

[group_commit]
interval = "2ms"
max_pending_bytes = "1MiB"

[[topic]]
name = "telemetry"
segment_bytes = "64MiB"
retention_bytes = "4GiB"
retention_age = "7d"

[[topic]]
name = "alarms"
core = 0
retention_age = "30d"
"#;

fn parse(text: &str) -> Config {
    Config::parse(text).unwrap_or_else(|e| panic!("config should parse: {e}"))
}

fn error(text: &str) -> String {
    match Config::parse(text) {
        Ok(c) => panic!("config should be rejected, got {c:?}"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn the_adr_example_parses() {
    let c = parse(ADR_EXAMPLE);
    assert_eq!(c.data_dir, Some(PathBuf::from("/var/lib/varve")));
    assert_eq!(c.durability, Durability::GroupCommit);
    assert_eq!(c.cores, 3);
    assert_eq!(c.memory_pool_bytes, 512 * MIB);
    assert_eq!(c.max_batch_bytes, 1 << 20);
    assert_eq!(c.listen.tcp_bind, IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_eq!(c.listen.tcp_base_port, 7400);
    assert_eq!(c.listen.uds_dir, Some(PathBuf::from("/run/varve")));
    assert_eq!(c.group_commit.interval, Duration::from_millis(2));
    assert_eq!(c.group_commit.max_pending_bytes, MIB);

    assert_eq!(c.topics.len(), 2);
    let t = &c.topics[0];
    assert_eq!(t.name, "telemetry");
    assert_eq!(t.segment_bytes, 64 * MIB);
    assert_eq!(t.retention_bytes, Some(4 * GIB));
    assert_eq!(t.retention_age, Some(Duration::from_secs(7 * 86_400)));
    let a = &c.topics[1];
    assert_eq!(a.name, "alarms");
    assert_eq!(a.core, 0);
    assert_eq!(a.retention_bytes, None);
    assert_eq!(a.retention_age, Some(Duration::from_secs(30 * 86_400)));
}

#[test]
fn a_minimal_config_gets_the_documented_defaults() {
    let c = Config::parse_for_cpus("data_dir = \"/d\"", 4).unwrap();
    assert_eq!(c.durability, Durability::GroupCommit);
    assert_eq!(c.cores, 3, "available_cpus - 1");
    assert_eq!(c.max_batch_bytes, 1 << 20);
    assert_eq!(c.listen.tcp_bind, IpAddr::V4(Ipv4Addr::LOCALHOST));
    assert_eq!(c.listen.tcp_base_port, 7400);
    assert_eq!(c.listen.uds_dir, None);
    assert_eq!(c.group_commit.interval, Duration::from_millis(2));
    assert_eq!(c.group_commit.max_pending_bytes, MIB);
    assert_eq!(c.consumer_lease, Duration::from_secs(30));
    assert_eq!(c.shutdown_timeout, Duration::from_secs(10));
    assert_eq!(c.offsets_segment_bytes, 4 * MIB);
    assert_eq!(c.retention_check_interval, Duration::from_secs(30));
    assert_eq!(c.memory_mode_max_bytes, GIB);
    assert!(c.topics.is_empty());

    let one_cpu = Config::parse_for_cpus("data_dir = \"/d\"", 1).unwrap();
    assert_eq!(one_cpu.cores, 1, "at least one core");
}

#[test]
fn topics_default_their_segment_size_and_have_no_retention() {
    let c = parse("data_dir = \"/d\"\n[[topic]]\nname = \"t\"");
    assert_eq!(c.topics[0].segment_bytes, 64 * MIB);
    assert_eq!(c.topics[0].retention_bytes, None);
    assert_eq!(c.topics[0].retention_age, None);
}

#[test]
fn unpinned_topics_are_assigned_round_robin_in_declaration_order() {
    let c = parse(
        r#"
        data_dir = "/d"
        cores = 3
        [[topic]]
        name = "a"
        [[topic]]
        name = "pinned"
        core = 2
        [[topic]]
        name = "b"
        [[topic]]
        name = "c"
        [[topic]]
        name = "d"
        "#,
    );
    let cores: Vec<(&str, u16)> = c.topics.iter().map(|t| (t.name.as_str(), t.core)).collect();
    assert_eq!(
        cores,
        [("a", 0), ("pinned", 2), ("b", 1), ("c", 2), ("d", 0)]
    );
}

#[test]
fn memory_mode_needs_no_data_dir() {
    let c = parse("durability = \"memory\"");
    assert_eq!(c.durability, Durability::Memory);
    assert_eq!(c.data_dir, None);
    assert_eq!(
        parse("durability = \"fsync\"\ndata_dir = \"/d\"").durability,
        Durability::Fsync
    );
}

#[test]
fn retention_settings_parse() {
    let c = parse(
        r#"
        durability = "memory"
        cores = 1
        retention_check_interval = "250ms"
        memory_mode_max_bytes = "2GiB"
        [[topic]]
        name = "t"
        retention_bytes = "1GiB"
        retention_age = "1h"
        "#,
    );
    assert_eq!(c.retention_check_interval, Duration::from_millis(250));
    assert_eq!(c.memory_mode_max_bytes, 2 * GIB);
    assert_eq!(c.topics[0].retention_bytes, Some(GIB));
    assert_eq!(c.topics[0].retention_age, Some(Duration::from_secs(3600)));
}

#[test]
fn the_memory_cap_must_hold_every_active_segment_and_one_roll() {
    let text = |cap: &str| {
        format!(
            "durability = \"memory\"\ncores = 1\nmemory_mode_max_bytes = \"{cap}\"\n\
             [[topic]]\nname = \"t\""
        )
    };
    assert_eq!(parse(&text("132MiB")).memory_mode_max_bytes, 132 * MIB);
    assert!(error(&text("131MiB")).contains("memory_mode_max_bytes"));
    let durable =
        "data_dir = \"/d\"\ncores = 1\nmemory_mode_max_bytes = \"1MiB\"\n[[topic]]\nname = \"t\"";
    assert_eq!(parse(durable).memory_mode_max_bytes, MIB);
}

#[test]
fn sizes_and_durations_accept_every_unit() {
    let c = parse(
        r#"
        data_dir = "/d"
        cores = 1
        memory_pool_bytes = 67108864
        consumer_lease = "1h"
        shutdown_timeout = "5m"
        [group_commit]
        interval = "500us"
        max_pending_bytes = "64KiB"
        [[topic]]
        name = "t"
        segment_bytes = "1GiB"
        retention_bytes = "2TiB"
        retention_age = "90s"
        "#,
    );
    assert_eq!(c.memory_pool_bytes, 64 * MIB);
    assert_eq!(c.consumer_lease, Duration::from_secs(3600));
    assert_eq!(c.shutdown_timeout, Duration::from_secs(300));
    assert_eq!(c.group_commit.interval, Duration::from_micros(500));
    assert_eq!(c.group_commit.max_pending_bytes, 64 << 10);
    assert_eq!(c.topics[0].segment_bytes, GIB);
    assert_eq!(c.topics[0].retention_bytes, Some(2 << 40));
    assert_eq!(c.topics[0].retention_age, Some(Duration::from_secs(90)));
}

#[test]
fn invalid_configs_are_rejected_with_the_offending_key() {
    let cases: &[(&str, &str)] = &[
        ("data_dir = ", "invalid TOML"),
        ("durability = \"group_commit\"", "data_dir"),
        (
            "data_dir = \"/d\"\ndurability = \"sometimes\"",
            "durability",
        ),
        ("data_dir = \"/d\"\ncores = 0", "cores"),
        (
            "data_dir = \"/d\"\nretention_check_interval = \"0s\"",
            "retention_check_interval",
        ),
        ("data_dir = \"/d\"\ncores = \"two\"", "cores"),
        (
            "data_dir = \"/d\"\nmax_batch_bytes = \"1 parsec\"",
            "max_batch_bytes",
        ),
        (
            "data_dir = \"/d\"\nmemory_pool_bytes = \"1MiB\"",
            "memory_pool_bytes",
        ),
        ("data_dir = \"/d\"\ndata_dri = \"/e\"", "data_dri"),
        (
            "data_dir = \"/d\"\n[listen]\ntcp_bind = \"localhost:1\"",
            "listen.tcp_bind",
        ),
        (
            "data_dir = \"/d\"\ncores = 2\n[listen]\ntcp_base_port = 65535",
            "listen.tcp_base_port",
        ),
        ("data_dir = \"/d\"\n[listen]\nport = 1", "listen.port"),
        (
            "data_dir = \"/d\"\n[group_commit]\ninterval = \"0ms\"",
            "group_commit.interval",
        ),
        (
            "data_dir = \"/d\"\n[group_commit]\ninterval = 2",
            "group_commit.interval",
        ),
        ("data_dir = \"/d\"\n[[topic]]\ncore = 0", "name"),
        ("data_dir = \"/d\"\n[[topic]]\nname = \"a/b\"", "a/b"),
        ("data_dir = \"/d\"\n[[topic]]\nname = \"..\"", ".."),
        (
            "data_dir = \"/d\"\n[[topic]]\nname = \"__offsets\"",
            "reserved",
        ),
        (
            "data_dir = \"/d\"\n[[topic]]\nname = \"t\"\n[[topic]]\nname = \"t\"",
            "twice",
        ),
        (
            "data_dir = \"/d\"\ncores = 2\n[[topic]]\nname = \"t\"\ncore = 2",
            "core 2",
        ),
        (
            "data_dir = \"/d\"\n[[topic]]\nname = \"t\"\nsegment_bytes = 5000",
            "segment_bytes",
        ),
        (
            "data_dir = \"/d\"\n[[topic]]\nname = \"t\"\nsegment_bytes = \"512KiB\"",
            "segment_bytes",
        ),
        (
            "data_dir = \"/d\"\n[[topic]]\nname = \"t\"\nretention_age = \"7 weeks\"",
            "retention_age",
        ),
        (
            "data_dir = \"/d\"\n[[topic]]\nname = \"t\"\nreplicas = 3",
            "replicas",
        ),
    ];
    for (text, needle) in cases {
        let e = error(text);
        assert!(
            e.contains(needle),
            "{text:?}: error {e:?} should mention {needle:?}"
        );
    }
}

#[test]
fn the_default_pool_scales_with_the_core_count() {
    let c = Config::parse_for_cpus("data_dir = \"/d\"", 65).unwrap();
    assert_eq!(c.cores, 64);
    assert_eq!(c.memory_pool_bytes, 512 * MIB);
    assert_eq!(
        parse("data_dir = \"/d\"\ncores = 1").memory_pool_bytes,
        64 * MIB
    );
}
