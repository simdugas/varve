mod support;

use std::cell::RefCell;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::rc::Rc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use support::batch;
use support::crash::{self, Ledger, Load, NoWatch};
use support::e2e::{client, config, data_dir, files, run};
use support::varved::{Varved, work_dir};
use varve_client::{Client, ConsumerConfig};
use varve_server::config::Config;
use varve_server::server::{Server, StartError, StartOptions};

static LOGS: Mutex<String> = Mutex::new(String::new());

fn logs() -> std::sync::MutexGuard<'static, String> {
    LOGS.lock().unwrap_or_else(|e| e.into_inner())
}

fn try_start(config: Config, force_truncate: &[&str]) -> Result<Server, StartError> {
    try_start_with(
        config,
        StartOptions {
            force_truncate: force_truncate.iter().map(|s| s.to_string()).collect(),
            ..StartOptions::default()
        },
    )
}

fn try_start_with(config: Config, options: StartOptions) -> Result<Server, StartError> {
    varve_server::logging::set_sink(|line| {
        eprint!("{line}");
        logs().push_str(line);
    });
    Server::start(config, options)
}

fn start(config: Config) -> Server {
    try_start(config, &[]).expect("server starts")
}

fn logged(level: &str, words: &[&str]) -> usize {
    logs()
        .lines()
        .filter(|l| l.contains(level) && words.iter().all(|w| l.contains(w)))
        .count()
}

fn lowered(topic: &str, consumer: &str, was: u64, end: u64) -> String {
    format!(
        "topic {topic:?}: consumer {consumer:?} committed offset {was} is above the log end \
         {end}; lowered to {end}"
    )
}

async fn produce(c: &Client, topic: &str, b: &[u8]) {
    for r in c.produce(&[(topic, b)]).await {
        r.expect("produce is acked");
    }
}

async fn offsets(c: &Client, consumer: &str, topic: &str) -> (u64, Option<u64>) {
    let o = c.list_offsets(consumer, &[topic]).await.remove(0).unwrap();
    (o.end, o.committed)
}

async fn consume(c: &Client, consumer: &str, topic: &str) -> Vec<(u64, Vec<u8>)> {
    let config = ConsumerConfig {
        max_wait: Duration::from_millis(50),
        ..Default::default()
    };
    let mut con = c.consumer(topic, consumer, config).await.unwrap();
    let got = con.poll().await.unwrap();
    got.records()
        .unwrap()
        .into_iter()
        .map(|r| (r.offset, r.value.unwrap()))
        .collect()
}

fn one_topic(name: &str) -> String {
    format!("[[topic]]\nname = \"{name}\"\nsegment_bytes = \"4MiB\"\n")
}

#[test]
fn a_second_server_on_the_same_data_dir_waits_then_refuses() {
    let dir = data_dir("lock");
    let cfg = config(&dir, "group_commit", &one_topic("locked"));
    let first = start(cfg.clone());
    let wait = Duration::from_millis(300);
    let began = Instant::now();
    let err = try_start_with(
        cfg.clone(),
        StartOptions {
            lock_wait: Some(wait),
            ..StartOptions::default()
        },
    )
    .expect_err("the data dir is taken");
    assert!(
        began.elapsed() >= wait,
        "refused after {:?}",
        began.elapsed()
    );
    let msg = err.to_string();
    assert!(msg.contains(&dir.display().to_string()), "{msg}");
    assert!(msg.contains("another"), "{msg}");
    assert!(!err.is_permanent(), "{msg}");
    let shown = dir.display().to_string();
    assert_eq!(logged("WARN", &["waiting", "lock", &shown]), 1);
    run(async {
        let c = client(&first).await;
        produce(&c, "locked", &batch("x", 1, 0)).await;
    });
    first.shutdown();
    start(cfg).shutdown();
}

fn ring_registered_files(pid: u32) -> Vec<Vec<String>> {
    let mut rings = Vec::new();
    for e in std::fs::read_dir(format!("/proc/{pid}/fd")).unwrap() {
        let e = e.unwrap();
        let Ok(target) = std::fs::read_link(e.path()) else {
            continue;
        };
        if target.to_str() != Some("anon_inode:[io_uring]") {
            continue;
        }
        let info = format!("/proc/{pid}/fdinfo/{}", e.file_name().to_str().unwrap());
        // The kernel lists registered files only when it gets the ring's
        // lock at once; an idle ring's is free, so a few tries do.
        let text = (0..100)
            .map(|_| std::fs::read_to_string(&info).unwrap())
            .find(|t| t.contains("UserFiles:"))
            .expect("fdinfo lists the registered files");
        let files = text
            .lines()
            .skip_while(|l| !l.starts_with("UserFiles:"))
            .skip(1)
            .take_while(|l| !l.starts_with("UserBufs:"))
            .map(|l| l.split_once(": ").unwrap().1.to_string())
            .collect();
        rings.push(files);
    }
    rings
}

#[test]
fn every_core_ring_holds_the_data_dir_lock() {
    let work = work_dir("lock_rings");
    let data = work.join("data");
    let v = Varved::start(&work, &data, "group_commit");
    let lock = data.join("varved.lock").canonicalize().unwrap();
    let rings = ring_registered_files(v.pid());
    let want = vec![lock.display().to_string()];
    assert_eq!(rings, vec![want.clone(), want], "registered files by ring");
    v.stop();

    let v = Varved::start(&work, &work.join("mem"), "memory");
    assert_eq!(
        ring_registered_files(v.pid()),
        vec![Vec::<String>::new(); 2]
    );
    v.stop();
}

#[test]
fn a_second_varved_waits_10s_then_exits_1() {
    let work = work_dir("lock");
    let data = work.join("data");
    let other = work.join("other");
    std::fs::create_dir_all(&other).unwrap();
    let mut first = Varved::start(&work, &data, "group_commit");
    let began = Instant::now();
    let err = Varved::try_start(&other, &data, "group_commit").expect_err("the data dir is taken");
    let waited = began.elapsed();
    assert!(
        waited >= Duration::from_secs(10),
        "refused after {waited:?}"
    );
    assert!(err.contains("another varved"), "{err}");
    assert!(err.contains("waiting"), "{err}");
    assert!(err.contains("exit status: 1"), "{err}");
    assert!(err.contains(&data.display().to_string()), "{err}");
    first.kill();
    Varved::start(&work, &data, "group_commit").stop();
}

#[test]
fn a_restart_right_after_sigterm_starts_without_the_long_wait() {
    let work = work_dir("lock_sigterm");
    let data = work.join("data");
    let ledger = Rc::new(RefCell::new(Ledger::default()));
    for id in 0..3 {
        let began = Instant::now();
        let v = Varved::start(&work, &data, "group_commit");
        let took = began.elapsed();
        assert!(took < Duration::from_secs(5), "start {id} took {took:?}");
        let load = Load {
            id,
            records: 50,
            seed: u64::from(id),
        };
        assert!(crash::drive(v.addr(), &ledger, load, Rc::new(NoWatch)));
        v.stop();
    }
    let _ = std::fs::remove_dir_all(&work);
}

#[test]
fn commits_above_a_deleted_topics_end_drop_to_the_new_end() {
    let dir = data_dir("lowered");
    let cfg = config(&dir, "group_commit", &one_topic("gone"));
    let server = start(cfg.clone());
    run(async {
        let c = client(&server).await;
        produce(&c, "gone", &batch("old", 5, 0)).await;
        c.commit("gone", "c1", 5).await.unwrap();
        c.commit("gone", "c2", 3).await.unwrap();
    });
    server.shutdown();
    std::fs::remove_dir_all(dir.join("topics/gone")).unwrap();

    let server = start(cfg.clone());
    assert_eq!(logged("WARN", &[&lowered("gone", "c1", 5, 0)]), 1);
    assert_eq!(logged("WARN", &[&lowered("gone", "c2", 3, 0)]), 1);
    run(async {
        let c = client(&server).await;
        assert_eq!(offsets(&c, "c1", "gone").await, (0, Some(0)));
        assert_eq!(offsets(&c, "c2", "gone").await, (0, Some(0)));
        produce(&c, "gone", &batch("new", 2, 0)).await;
        let got = consume(&c, "c1", "gone").await;
        assert_eq!(got, vec![(0, b"new-0".to_vec()), (1, b"new-1".to_vec())]);
    });
    server.kill();
    let server = start(cfg);
    assert_eq!(logged("WARN", &["\"gone\"", "\"c1\""]), 1, "lowered once");
    run(async {
        let c = client(&server).await;
        assert_eq!(offsets(&c, "c1", "gone").await, (2, Some(0)));
    });
    server.shutdown();
}

fn corrupt_start(path: &Path) {
    let mut f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(&[0xA5; 64]).unwrap();
    f.sync_all().unwrap();
}

#[test]
fn force_truncate_lowers_commits_above_the_truncated_end() {
    let dir = data_dir("force_lowered");
    let cfg = config(&dir, "fsync", &one_topic("torn"));
    let server = start(cfg.clone());
    run(async {
        let c = client(&server).await;
        for tag in ["x", "y", "z"] {
            produce(&c, "torn", &batch(tag, 1, 0)).await;
        }
        c.commit("torn", "c1", 3).await.unwrap();
    });
    server.shutdown();
    let seg_dir = dir.join("topics/torn");
    corrupt_start(&seg_dir.join(&files(&seg_dir, ".log")[0]));

    let err = try_start(cfg.clone(), &[]).expect_err("mid-log corruption");
    assert!(err.to_string().contains("torn"), "{err}");
    let server = try_start(cfg, &["torn"]).expect("--force-truncate recovers");
    assert_eq!(logged("WARN", &[&lowered("torn", "c1", 3, 0)]), 1);
    run(async {
        let c = client(&server).await;
        assert_eq!(offsets(&c, "c1", "torn").await, (0, Some(0)));
        produce(&c, "torn", &batch("w", 1, 0)).await;
        assert_eq!(consume(&c, "c1", "torn").await, vec![(0, b"w-0".to_vec())]);
    });
    server.shutdown();
}

#[test]
fn force_truncate_with_an_unknown_name_refuses_to_start() {
    let dir = data_dir("force_unknown");
    let topics = format!("{}{}", one_topic("ft1"), one_topic("ft2"));
    let cfg = config(&dir, "group_commit", &topics);
    let err = try_start(cfg.clone(), &["ft1", "nope"]).expect_err("unknown name");
    let msg = err.to_string();
    assert!(err.is_permanent(), "{msg}");
    for word in ["\"nope\"", "\"ft1\"", "\"ft2\"", "\"__offsets\""] {
        assert!(msg.contains(word), "{word} in {msg}");
    }
    assert!(!dir.join("varved.lock").exists());
    assert!(!dir.join("topics").exists());
    try_start(cfg, &["ft2", "__offsets"])
        .expect("known names start")
        .shutdown();
}

#[test]
fn memory_topics_without_retention_get_a_warning() {
    let dir = data_dir("memory_warn");
    let topics = format!(
        "{}{}retention_bytes = \"1MiB\"\n{}retention_age = \"1h\"\n",
        one_topic("mem_unbounded"),
        one_topic("mem_by_size"),
        one_topic("mem_by_age"),
    );
    start(config(&dir, "memory", &topics)).shutdown();
    assert_eq!(logged("WARN", &["\"mem_unbounded\"", "retention"]), 1);
    assert_eq!(logged("WARN", &["\"mem_by_size\""]), 0);
    assert_eq!(logged("WARN", &["\"mem_by_age\""]), 0);

    let dir = data_dir("memory_warn_durable");
    start(config(&dir, "group_commit", &one_topic("disk_unbounded"))).shutdown();
    assert_eq!(logged("WARN", &["\"disk_unbounded\""]), 0);
}

fn varved_exit(args: &[&std::ffi::OsStr]) -> Option<i32> {
    std::process::Command::new(env!("CARGO_BIN_EXE_varved"))
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("running varved")
        .code()
}

#[test]
fn start_failures_that_need_a_change_exit_78() {
    let work = work_dir("exit_codes");
    let config = work.join("varved.toml");
    let flag = std::ffi::OsStr::new("--config");

    let missing = work.join("missing.toml");
    assert_eq!(varved_exit(&[flag, missing.as_os_str()]), Some(78));

    std::fs::write(&config, "cores = \"many\"\n").unwrap();
    assert_eq!(varved_exit(&[flag, config.as_os_str()]), Some(78));

    std::fs::write(
        &config,
        support::crash::config_toml(&work.join("data"), "group_commit", "info", None),
    )
    .unwrap();
    let force = std::ffi::OsStr::new("--force-truncate");
    let nope = std::ffi::OsStr::new("nope");
    assert_eq!(
        varved_exit(&[flag, config.as_os_str(), force, nope]),
        Some(78)
    );

    assert_eq!(varved_exit(&[std::ffi::OsStr::new("--bogus")]), Some(2));
}
