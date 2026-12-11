mod support;

use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use support::e2e::{TOPICS, client, config, connect, data_dir, files, run, start};
use support::varved::{Varved, work_dir};
use support::{Rng, batch};
use varve_client::{Client, Offsets};
use varve_server::config::Config;

async fn counter(c: &Client, core: u16, name: &str, label: &str) -> u64 {
    let s = c.stats(core).await.expect("stats");
    s.counter(name, label)
        .unwrap_or_else(|| panic!("counter {name}{{{label}}} on core {core}"))
}

async fn produce(c: &Client, topic: &str, b: &[u8]) {
    for r in c.produce(&[(topic, b)]).await {
        r.expect("produce is acked");
    }
}

async fn committed(c: &Client, consumer: &str, topic: &str) -> Option<u64> {
    let r = c.list_offsets(consumer, &[topic]).await;
    let Offsets { committed, .. } = r.into_iter().next().unwrap().expect("list_offsets");
    committed
}

#[test]
fn small_acked_writes_add_flush_padding_in_durable_modes() {
    for mode in ["group_commit", "fsync"] {
        let dir = data_dir(&format!("pad_{mode}"));
        let server = start(config(&dir, mode, TOPICS));
        run(async {
            let c = client(&server).await;
            assert_eq!(counter(&c, 0, "flush_padding_bytes", "a").await, 0);
            produce(&c, "a", &batch("x", 1, 0)).await;
            let first = counter(&c, 0, "flush_padding_bytes", "a").await;
            assert!(first > 0, "{mode}: a small acked write is padded");
            produce(&c, "a", &batch("y", 1, 0)).await;
            let second = counter(&c, 0, "flush_padding_bytes", "a").await;
            assert!(second > first, "{mode}: padding grows ({first} → {second})");
            c.commit("a", "c1", 1).await.unwrap();
            assert!(counter(&c, 0, "flush_padding_bytes", "__offsets").await > 0);
            assert_eq!(counter(&c, 1, "flush_padding_bytes", "b").await, 0);
        });
        server.shutdown();
    }
}

fn data_end(path: &Path) -> u64 {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .unwrap()
        .read_to_end(&mut bytes)
        .unwrap();
    let last = bytes
        .chunks(4096)
        .rposition(|b| b.iter().any(|&x| x != 0))
        .expect("the segment has data");
    (last as u64 + 1) * 4096
}

fn write_garbage(path: &Path, at: u64, len: usize) {
    let mut rng = Rng::new(7);
    let garbage: Vec<u8> = (0..len).map(|_| (rng.below(255) + 1) as u8).collect();
    let mut f = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    f.seek(SeekFrom::Start(at)).unwrap();
    f.write_all(&garbage).unwrap();
    f.sync_all().unwrap();
}

#[test]
fn a_torn_tail_shows_up_as_truncated_bytes_after_a_restart() {
    let dir = data_dir("truncated");
    let cfg = config(&dir, "group_commit", TOPICS);
    let server = start(cfg.clone());
    run(async {
        let c = client(&server).await;
        produce(&c, "a", &batch("x", 3, 100)).await;
        c.commit("a", "c1", 2).await.unwrap();
        assert_eq!(counter(&c, 0, "recovery_truncated_bytes", "a").await, 0);
    });
    server.shutdown();

    let seg = dir
        .join("topics/a")
        .join(&files(&dir.join("topics/a"), ".log")[0]);
    write_garbage(&seg, data_end(&seg), 8192);
    let off = dir
        .join("offsets/core-0")
        .join(&files(&dir.join("offsets/core-0"), ".log")[0]);
    write_garbage(&off, data_end(&off), 4096);

    let server = start(cfg.clone());
    run(async {
        let c = client(&server).await;
        assert_eq!(counter(&c, 0, "recovery_truncated_bytes", "a").await, 8192);
        assert_eq!(
            counter(&c, 0, "recovery_truncated_bytes", "__offsets").await,
            4096
        );
        assert_eq!(counter(&c, 1, "recovery_truncated_bytes", "b").await, 0);
        assert_eq!(
            counter(&c, 1, "recovery_truncated_bytes", "__offsets").await,
            0
        );
        let r = c.list_offsets("c1", &["a"]).await.remove(0).unwrap();
        assert_eq!((r.end, r.committed), (3, Some(2)));
    });
    server.shutdown();

    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        assert_eq!(counter(&c, 0, "recovery_truncated_bytes", "a").await, 0);
    });
    server.shutdown();
}

fn three_topics(dir: &Path, cores: u16) -> Config {
    let topics = format!(
        "max_batch_bytes = \"4KiB\"\noffsets_segment_bytes = \"8KiB\"\nretention_check_interval = \"1h\"\n{TOPICS}\n[[topic]]\nname = \"c\"\nsegment_bytes = \"4MiB\"\n"
    );
    let mut cfg = config(dir, "group_commit", &topics);
    cfg.cores = cores;
    for (i, t) in cfg.topics.iter_mut().enumerate() {
        t.core = i as u16 % cores;
    }
    cfg
}

async fn commit_all(c: &Client, rounds: u64) -> Vec<(&'static str, &'static str, u64)> {
    let mut last = Vec::new();
    for topic in ["a", "b", "c"] {
        produce(c, topic, &batch("x", 50, 0)).await;
        for consumer in ["c1", "c2"] {
            for i in 0..rounds {
                c.commit(topic, consumer, i).await.unwrap();
            }
            last.push((topic, consumer, rounds - 1));
        }
    }
    last
}

async fn check_offsets(c: &Client, want: &[(&str, &str, u64)]) {
    for &(topic, consumer, offset) in want {
        assert_eq!(
            committed(c, consumer, topic).await,
            Some(offset),
            "{topic}/{consumer}"
        );
    }
}

fn core_dirs(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir.join("offsets"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    v.sort();
    v
}

#[test]
fn offsets_logs_of_removed_cores_are_deleted_once_their_offsets_moved() {
    let dir = data_dir("orphans");
    let server = start(three_topics(&dir, 3));
    let want = run(async {
        let c = client(&server).await;
        commit_all(&c, 20).await
    });
    server.shutdown();
    assert_eq!(core_dirs(&dir), ["core-0", "core-1", "core-2"]);
    assert!(files(&dir.join("offsets/core-2"), ".log").len() > 1);

    let server = start(three_topics(&dir, 1));
    assert_eq!(core_dirs(&dir), ["core-0"], "removed cores' logs are gone");
    run(async { check_offsets(&client(&server).await, &want).await });
    server.shutdown();

    let server = start(three_topics(&dir, 1));
    run(async { check_offsets(&client(&server).await, &want).await });
    server.shutdown();

    let server = start(three_topics(&dir, 3));
    run(async {
        let c = client(&server).await;
        assert_eq!(c.owner("c"), Some(2));
        check_offsets(&c, &want).await;
    });
    server.shutdown();
}

#[test]
fn a_half_deleted_offsets_dir_of_a_removed_core_does_not_stop_startup() {
    type Damage = fn(&Path);
    let cases: [(&str, Damage); 3] = [
        ("oldest_gone", |d| {
            let logs = files(d, ".log");
            for name in &logs[..logs.len() - 1] {
                let _ = std::fs::remove_file(d.join(name.replace(".log", ".idx")));
                std::fs::remove_file(d.join(name)).unwrap();
            }
        }),
        ("index_left", |d| {
            let logs = files(d, ".log");
            for name in &logs[..logs.len() - 1] {
                std::fs::remove_file(d.join(name)).unwrap();
            }
        }),
        ("empty", |d| {
            for e in std::fs::read_dir(d).unwrap() {
                std::fs::remove_file(e.unwrap().path()).unwrap();
            }
        }),
    ];
    for (name, damage) in cases {
        let dir = data_dir(&format!("half_{name}"));
        let server = start(three_topics(&dir, 3));
        let want = run(async { commit_all(&client(&server).await, 20).await });
        server.shutdown();
        let saved = dir.join("saved");
        copy_tree(&dir.join("offsets/core-2"), &saved);
        start(three_topics(&dir, 1)).shutdown();
        copy_tree(&saved, &dir.join("offsets/core-2"));
        damage(&dir.join("offsets/core-2"));
        let server = start(three_topics(&dir, 1));
        assert_eq!(core_dirs(&dir), ["core-0"], "{name}");
        run(async { check_offsets(&client(&server).await, &want).await });
        server.shutdown();
    }
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        if e.file_type().unwrap().is_dir() {
            copy_tree(&e.path(), &to.join(e.file_name()));
        } else {
            std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

fn varved_toml(work: &Path, cores: u16) -> String {
    let mut text = format!(
        r#"
        data_dir = "{data}"
        durability = "group_commit"
        cores = {cores}
        log_level = "info"
        max_batch_bytes = "4KiB"
        memory_pool_bytes = "4MiB"
        offsets_segment_bytes = "8KiB"
        retention_check_interval = "1h"
        [listen]
        tcp_base_port = 0
        uds_dir = "{sock}"
        "#,
        data = work.join("data").display(),
        sock = Varved::sock_dir(work).display(),
    );
    for (i, name) in ["a", "b", "c"].iter().enumerate() {
        let core = i as u16 % cores;
        text +=
            &format!("[[topic]]\nname = \"{name}\"\ncore = {core}\nsegment_bytes = \"64KiB\"\n");
    }
    text
}

fn spawn_varved(work: &Path, cores: u16) -> Varved {
    Varved::spawn_with(work, &varved_toml(work, cores))
}

fn start_varved(work: &Path, cores: u16) -> Varved {
    Varved::start_with(work, &varved_toml(work, cores))
}

const KILLS: usize = 4;

#[test]
fn a_kill_while_deleting_removed_cores_offsets_loses_no_offsets() {
    let mut partial = 0;
    for seed in 1..=3u64 {
        let work = work_dir(&format!("orphans-{seed}"));
        let offsets = work.join("data/offsets");
        let server = start_varved(&work, 3);
        let want = run(async { commit_all(&connect(server.addr()).await, 40).await });
        server.stop();
        let segments = files(&offsets.join("core-2"), ".log").len();
        assert!(segments > 2, "core 2's log rolled ({segments} segments)");

        let copy = work_dir(&format!("orphans-{seed}-copy"));
        copy_tree(&work.join("data"), &copy.join("data"));
        let t = Instant::now();
        start_varved(&copy, 1).stop();
        let window = t.elapsed().as_micros() as u64;

        let mut rng = Rng::new(seed);
        for _ in 0..KILLS {
            let child = spawn_varved(&work, 1);
            std::thread::sleep(Duration::from_micros(rng.below(window)));
            drop(child);
            let left = offsets.join("core-2");
            if left.exists() && files(&left, ".log").len() < segments {
                partial += 1;
            }
        }
        let server = start_varved(&work, 1);
        assert_eq!(core_dirs(&work.join("data")), ["core-0"], "seed {seed}");
        run(async { check_offsets(&connect(server.addr()).await, &want).await });
        server.stop();
    }
    eprintln!("{partial} kills left a partly deleted directory");
}
