mod support;

use support::e2e::{TOPICS, client, config, data_dir, run, start};
use varve_server::config::Config;
use varve_server::preflight::{self, Facts, RingProbe};

const EXT4: i64 = 0xEF53;
const TMPFS: i64 = 0x0102_1994;
const NFS: i64 = 0x6969;

const OP_STATX: u8 = 21;

const EPERM: i32 = 1;
const ENOMEM: i32 = 12;
const EINVAL: i32 = 22;
const ENOSYS: i32 = 38;

fn good() -> Facts {
    Facts {
        kernel_release: "6.8.0-45-generic".into(),
        io_uring_disabled: Some(0),
        io_uring_group: None,
        groups: vec![1000],
        cap_sys_admin: false,
        ring: RingProbe::Opcodes((0..=60).collect()),
        memlock: Some(8 << 20),
        nofile: Some(65_536),
        data_dir_fs: Some(EXT4),
    }
}

fn cfg(text: &str) -> Config {
    Config::parse_for_cpus(text, 4).expect("test config parses")
}

fn durable() -> Config {
    cfg(r#"
        data_dir = "/var/lib/varve"
        cores = 2
        [[topic]]
        name = "a"
        "#)
}

fn refusal(facts: &Facts, config: &Config) -> String {
    let r = preflight::check(facts, config).expect_err("refused");
    let msg = r.to_string();
    assert!(!msg.contains('\n'), "one line: {msg:?}");
    msg
}

fn warnings(facts: &Facts, config: &Config) -> Vec<String> {
    let w = preflight::check(facts, config).expect("not refused");
    for line in &w {
        assert!(!line.contains('\n'), "one line: {line:?}");
    }
    w
}

#[test]
fn a_good_machine_passes_without_warnings() {
    assert_eq!(warnings(&good(), &durable()), Vec::<String>::new());
}

#[test]
fn kernels_from_5_10_on_pass() {
    for release in [
        "5.10.0",
        "5.10.0-rpi7-rpi-v8",
        "5.15.0-1034-raspi",
        "6.1.21-v8+",
        "7.0.0-44-generic",
        "10.2",
    ] {
        let facts = Facts {
            kernel_release: release.into(),
            ..good()
        };
        assert!(preflight::check(&facts, &durable()).is_ok(), "{release}");
    }
}

#[test]
fn kernels_before_5_10_are_refused() {
    for release in [
        "5.9.16",
        "5.4.0-150-generic",
        "4.19.0-rt",
        "3.10.0-1160.el7.x86_64",
    ] {
        let facts = Facts {
            kernel_release: release.into(),
            ..good()
        };
        let msg = refusal(&facts, &durable());
        assert!(msg.contains(release), "{msg}");
        assert!(msg.contains("5.10"), "{msg}");
    }
}

#[test]
fn an_unparseable_release_only_warns() {
    let facts = Facts {
        kernel_release: "custom".into(),
        ..good()
    };
    let w = warnings(&facts, &durable());
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("\"custom\""), "{w:?}");
}

#[test]
fn io_uring_disabled_2_is_refused() {
    let facts = Facts {
        io_uring_disabled: Some(2),
        cap_sys_admin: true,
        ..good()
    };
    let msg = refusal(&facts, &durable());
    assert!(msg.contains("kernel.io_uring_disabled = 2"), "{msg}");
    assert!(
        msg.contains("sysctl -w kernel.io_uring_disabled=0"),
        "{msg}"
    );
}

#[test]
fn io_uring_disabled_1_needs_the_group_or_cap_sys_admin() {
    for groups in [vec![998], vec![1000, 998]] {
        let facts = Facts {
            io_uring_disabled: Some(1),
            io_uring_group: Some(998),
            groups,
            ..good()
        };
        assert!(preflight::check(&facts, &durable()).is_ok());
    }
    for group in [None, Some(998)] {
        let facts = Facts {
            io_uring_disabled: Some(1),
            io_uring_group: group,
            cap_sys_admin: true,
            ..good()
        };
        assert!(preflight::check(&facts, &durable()).is_ok());
    }
    let facts = Facts {
        io_uring_disabled: Some(1),
        io_uring_group: Some(998),
        ..good()
    };
    let msg = refusal(&facts, &durable());
    assert!(msg.contains("kernel.io_uring_disabled = 1"), "{msg}");
    assert!(msg.contains("998"), "{msg}");
    assert!(msg.contains("kernel.io_uring_group"), "{msg}");
    let facts = Facts {
        io_uring_disabled: Some(1),
        io_uring_group: None,
        ..good()
    };
    let msg = refusal(&facts, &durable());
    assert!(msg.contains("no kernel.io_uring_group"), "{msg}");
}

#[test]
fn a_failed_ring_setup_is_refused_with_its_likely_cause() {
    let refused = |errno, release: &str| {
        let facts = Facts {
            kernel_release: release.into(),
            ring: RingProbe::SetupFailed(errno),
            ..good()
        };
        refusal(&facts, &durable())
    };
    let msg = refused(ENOSYS, "6.8.0");
    assert!(msg.contains("CONFIG_IO_URING"), "{msg}");
    let msg = refused(EPERM, "6.8.0");
    assert!(msg.contains("seccomp"), "{msg}");
    assert!(msg.contains("io_uring_setup"), "{msg}");
    let msg = refused(ENOMEM, "5.10.0");
    assert!(msg.contains("RLIMIT_MEMLOCK"), "{msg}");
    assert!(msg.contains("LimitMEMLOCK=infinity"), "{msg}");
    let msg = refused(ENOMEM, "6.8.0");
    assert!(!msg.contains("RLIMIT_MEMLOCK"), "{msg}");
    assert!(msg.contains("io_uring_setup"), "{msg}");
    let msg = refused(EINVAL, "6.8.0");
    assert!(msg.contains("io_uring_setup"), "{msg}");
}

#[test]
fn a_ring_that_cant_list_its_opcodes_is_refused() {
    let facts = Facts {
        kernel_release: "custom".into(),
        ring: RingProbe::ProbeFailed(EINVAL),
        ..good()
    };
    let msg = refusal(&facts, &durable());
    assert!(msg.contains("IORING_REGISTER_PROBE"), "{msg}");
}

#[test]
fn a_missing_opcode_is_refused_by_name() {
    let facts = Facts {
        ring: RingProbe::Opcodes((0..=60).filter(|&op| op != OP_STATX).collect()),
        ..good()
    };
    let msg = refusal(&facts, &durable());
    assert!(
        msg.contains("varved needs: STATX;"),
        "only the missing ones: {msg}"
    );
}

#[test]
fn a_low_memlock_warns_before_5_12_only() {
    let facts = |release: &str, memlock| Facts {
        kernel_release: release.into(),
        memlock,
        ..good()
    };
    let w = warnings(&facts("5.10.0", Some(64 << 10)), &durable());
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("RLIMIT_MEMLOCK"), "{w:?}");
    assert!(w[0].contains("LimitMEMLOCK=infinity"), "{w:?}");
    assert!(warnings(&facts("5.12.0", Some(64 << 10)), &durable()).is_empty());
    assert!(warnings(&facts("5.11.22", None), &durable()).is_empty());
    assert!(warnings(&facts("5.11.22", Some(64 << 20)), &durable()).is_empty());
    let many = cfg(r#"
        data_dir = "/var/lib/varve"
        cores = 64
        "#);
    assert_eq!(warnings(&facts("5.10.0", Some(1 << 20)), &many).len(), 1);
    assert!(warnings(&facts("5.10.0", Some(1 << 20)), &durable()).is_empty());
}

#[test]
fn an_rlimit_nofile_below_what_the_config_implies_warns() {
    let big = cfg(r#"
        data_dir = "/var/lib/varve"
        cores = 2
        [[topic]]
        name = "a"
        segment_bytes = "64MiB"
        retention_bytes = "4TiB"
        "#);
    let facts = |nofile| Facts { nofile, ..good() };
    let w = warnings(&facts(Some(65_536)), &big);
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("RLIMIT_NOFILE"), "{w:?}");
    assert!(w[0].contains("65536"), "{w:?}");
    assert!(w[0].contains("LimitNOFILE"), "{w:?}");
    assert!(warnings(&facts(Some(1 << 20)), &big).is_empty());
    assert!(warnings(&facts(None), &big).is_empty());
    assert!(warnings(&facts(Some(1024)), &durable()).is_empty());
    assert_eq!(warnings(&facts(Some(64)), &durable()).len(), 1);
    let memory = cfg(r#"
        durability = "memory"
        cores = 2
        memory_mode_max_bytes = "8TiB"
        [[topic]]
        name = "a"
        segment_bytes = "64MiB"
        retention_bytes = "4TiB"
        "#);
    assert!(warnings(&facts(Some(1024)), &memory).is_empty());
}

#[test]
fn a_data_dir_on_tmpfs_or_a_network_filesystem_warns_in_durable_modes() {
    let facts = |fs| Facts {
        data_dir_fs: Some(fs),
        ..good()
    };
    let w = warnings(&facts(TMPFS), &durable());
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("/var/lib/varve"), "{w:?}");
    assert!(w[0].contains("tmpfs"), "{w:?}");
    let w = warnings(&facts(NFS), &durable());
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("nfs"), "{w:?}");
    let memory = cfg(r#"
        durability = "memory"
        data_dir = "/dev/shm/varve"
        "#);
    assert!(warnings(&facts(TMPFS), &memory).is_empty());
    let unknown = Facts {
        data_dir_fs: None,
        ..good()
    };
    assert!(warnings(&unknown, &durable()).is_empty());
}

#[test]
fn a_normal_start_on_this_machine_passes_the_preflight() {
    let dir = data_dir("preflight");
    let config = config(&dir, "group_commit", TOPICS);
    let facts = preflight::gather(&config);
    assert!(
        matches!(&facts.ring, RingProbe::Opcodes(ops) if !ops.is_empty()),
        "{facts:?}"
    );
    let w = preflight::check(&facts, &config).unwrap_or_else(|e| panic!("refused: {e}"));
    eprintln!("preflight warnings on this machine: {w:?}");
    let server = start(config);
    run(async {
        let c = client(&server).await;
        for r in c.produce(&[("a", &support::batch("x", 1, 0))]).await {
            r.expect("produce is acked");
        }
    });
    server.shutdown();
}
