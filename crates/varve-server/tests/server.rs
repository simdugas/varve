mod support;

use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::{Duration, Instant};

use support::e2e::{
    TOPICS, client, config, config_cores, connect, data_dir, eventually, files, run, start,
};
use support::{ReadBatch, batch, decode};
use varve_client::{Client, Error, FetchOptions, Fetched, Offsets};
use varve_proto::error::ErrorCode;
use varve_server::config::Config;

fn code(e: Error) -> ErrorCode {
    e.code()
        .unwrap_or_else(|| panic!("expected a server error, got {e}"))
}

async fn produce(c: &Client, entries: &[(&str, &[u8])]) -> Vec<Result<u64, ErrorCode>> {
    c.produce(entries)
        .await
        .into_iter()
        .map(|r| r.map_err(code))
        .collect()
}

fn batches(f: &Fetched) -> Vec<ReadBatch> {
    f.batches().flat_map(|b| decode(b.as_bytes())).collect()
}

async fn fetch(
    c: &Client,
    topic: &str,
    consumer: &str,
    offset: u64,
) -> Result<(u64, u64, Vec<ReadBatch>), ErrorCode> {
    let f = c
        .fetch(&FetchOptions::new(topic, consumer, offset))
        .await
        .map_err(code)?;
    Ok((f.log_start(), f.end_offset(), batches(&f)))
}

async fn commit(c: &Client, topic: &str, consumer: &str, offset: u64) -> Result<(), ErrorCode> {
    c.commit(topic, consumer, offset).await.map_err(code)
}

type Range = (u64, u64, Option<u64>);

async fn list_offsets(
    c: &Client,
    consumer: &str,
    topics: &[&str],
) -> Vec<Result<Range, ErrorCode>> {
    c.list_offsets(consumer, topics)
        .await
        .into_iter()
        .map(|r| {
            r.map(
                |Offsets {
                     log_start,
                     end,
                     committed,
                 }| (log_start, end, committed),
            )
            .map_err(code)
        })
        .collect()
}

async fn counter(c: &Client, name: &str, label: &str) -> u64 {
    let s = c.stats(0).await.expect("stats");
    s.counter(name, label)
        .unwrap_or_else(|| panic!("counter {name}{{{label}}}"))
}

#[test]
fn metadata_is_answered_by_every_core_over_tcp_and_uds() {
    let dir = data_dir("metadata");
    let server = start(config(&dir, "group_commit", TOPICS));
    let eps = server.endpoints().to_vec();
    assert_eq!(eps.len(), 2);
    run(async {
        for ep in &eps {
            let clients = [
                connect(ep.tcp).await,
                connect(ep.uds.clone().unwrap()).await,
            ];
            for c in clients {
                let m = c.metadata().await.unwrap();
                assert_eq!(m.cores.len(), 2);
                for (i, core) in m.cores.iter().enumerate() {
                    assert_eq!(core.core as usize, i);
                    assert_eq!(core.tcp, eps[i].tcp.to_string());
                    assert_eq!(PathBuf::from(&core.uds), *eps[i].uds.as_ref().unwrap());
                }
                assert_eq!(m.topics, [("a".to_string(), 0), ("b".to_string(), 1)]);
                assert_eq!((c.owner("a"), c.owner("b")), (Some(0), Some(1)));
            }
        }
    });
    server.shutdown();
}

#[test]
fn produced_batches_are_fetched_back_at_their_offsets() {
    let dir = data_dir("produce_fetch");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        let (b1, b2) = (batch("x", 3, 10), batch("y", 2, 10));
        assert_eq!(produce(&c, &[("a", &b1), ("a", &b2)]).await, [Ok(0), Ok(3)]);

        let (start, end, got) = fetch(&c, "a", "c1", 0).await.unwrap();
        assert_eq!((start, end), (0, 5));
        assert_eq!(
            got.iter().map(|b| b.base_offset).collect::<Vec<_>>(),
            [0, 3]
        );
        assert_eq!(got[0].values[2], b"x-2..........");
        assert_eq!(got[1].values[0], b"y-0..........");

        let f = c.fetch(&FetchOptions::new("a", "c1", 4)).await.unwrap();
        assert_eq!(
            batches(&f)
                .iter()
                .map(|b| b.base_offset)
                .collect::<Vec<_>>(),
            [3]
        );
        let records = f.records().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].offset, 4);
        assert_eq!(records[0].value.as_deref(), Some(&b"y-1.........."[..]));
        assert_eq!(f.next_offset(), 5);
    });
    server.shutdown();
}

#[test]
fn each_topic_is_sent_to_its_owner_and_unknown_topics_are_refused() {
    let dir = data_dir("routing");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        let b = batch("x", 1, 0);
        assert_eq!(
            produce(&c, &[("b", &b), ("a", &b), ("nope", &b), ("b", &b)]).await,
            [Ok(0), Ok(0), Err(ErrorCode::UnknownTopic), Ok(1)]
        );
        assert_eq!(fetch(&c, "b", "c", 0).await.unwrap().1, 2);
        assert_eq!(
            fetch(&c, "nope", "c", 0).await,
            Err(ErrorCode::UnknownTopic)
        );
        assert_eq!(counter(&c, "produce_batches", "a").await, 1);
        let s1 = c.stats(1).await.unwrap();
        assert_eq!(s1.core, 1);
        assert_eq!(s1.counter("produce_batches", "b"), Some(2));
    });
    server.shutdown();
}

#[test]
fn invalid_and_oversized_batches_are_rejected_and_not_stored() {
    let dir = data_dir("bad_batches");
    let server = start(config(
        &dir,
        "group_commit",
        &format!("max_batch_bytes = \"64KiB\"\n{TOPICS}"),
    ));
    run(async {
        let c = client(&server).await;
        let mut corrupt = batch("x", 2, 0);
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0xFF;
        let huge = batch("h", 1, 70 << 10);
        let good = batch("g", 1, 0);
        assert_eq!(
            produce(
                &c,
                &[("a", &corrupt), ("a", &huge), ("a", b"junk"), ("a", &good)]
            )
            .await,
            [
                Err(ErrorCode::CorruptBatch),
                Err(ErrorCode::BatchTooLarge),
                Err(ErrorCode::CorruptBatch),
                Ok(0)
            ]
        );
        let (_, end, got) = fetch(&c, "a", "c", 0).await.unwrap();
        assert_eq!(end, 1);
        assert_eq!(got.len(), 1);
    });
    server.shutdown();
}

#[test]
fn fetching_past_the_end_is_out_of_range() {
    let dir = data_dir("out_of_range");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        produce(&c, &[("a", &batch("x", 2, 0))]).await;
        let r = c.fetch(&FetchOptions::new("a", "c", 3)).await;
        assert!(
            matches!(r, Err(Error::OffsetOutOfRange { log_start: 0 })),
            "{r:?}"
        );
        let f = c.fetch(&FetchOptions::new("a", "c", 2)).await.unwrap();
        assert!(f.is_empty());
        assert_eq!(f.next_offset(), 2);
    });
    server.shutdown();
}

#[test]
fn commits_are_listed_per_consumer_and_bounded_by_the_log_end() {
    let dir = data_dir("commits");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        produce(&c, &[("a", &batch("x", 4, 0))]).await;
        assert_eq!(list_offsets(&c, "c1", &["a"]).await, [Ok((0, 4, None))]);
        assert_eq!(commit(&c, "a", "c1", 3).await, Ok(()));
        assert_eq!(
            commit(&c, "a", "c1", 5).await,
            Err(ErrorCode::OffsetOutOfRange),
            "past the end"
        );
        assert_eq!(commit(&c, "b", "c1", 0).await, Ok(()));
        assert_eq!(
            list_offsets(&c, "c1", &["a", "b", "zz"]).await,
            [
                Ok((0, 4, Some(3))),
                Ok((0, 0, Some(0))),
                Err(ErrorCode::UnknownTopic)
            ]
        );
        assert_eq!(list_offsets(&c, "c2", &["a"]).await, [Ok((0, 4, None))]);
        assert_eq!(list_offsets(&c, "", &["a"]).await, [Ok((0, 4, None))]);

        let mut f = FetchOptions::new("a", "c1", 4);
        f.commit = Some(4);
        assert!(c.fetch(&f).await.unwrap().is_empty());
        assert_eq!(list_offsets(&c, "c1", &["a"]).await, [Ok((0, 4, Some(4)))]);
        f.commit = Some(9);
        assert_eq!(
            c.fetch(&f).await.map_err(code).err(),
            Some(ErrorCode::OffsetOutOfRange)
        );
    });
    server.shutdown();
}

#[test]
fn a_consumer_has_one_session_until_its_connection_closes() {
    let dir = data_dir("leases");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let first = client(&server).await;
        produce(&first, &[("a", &batch("x", 2, 0))]).await;
        assert!(fetch(&first, "a", "c1", 0).await.is_ok());

        let second = client(&server).await;
        assert_eq!(
            fetch(&second, "a", "c1", 0).await,
            Err(ErrorCode::ConsumerBusy)
        );
        assert_eq!(
            commit(&second, "a", "c1", 1).await,
            Err(ErrorCode::ConsumerBusy)
        );
        assert!(
            fetch(&second, "a", "other", 0).await.is_ok(),
            "names are independent"
        );
        assert!(
            fetch(&first, "a", "c1", 0).await.is_ok(),
            "the holder renews"
        );

        drop(first);
        eventually("the lease to be released", || {
            let second = &second;
            async move {
                (fetch(second, "a", "c1", 0).await != Err(ErrorCode::ConsumerBusy)).then_some(())
            }
        })
        .await;
    });
    server.shutdown();
}

#[test]
fn consumers_resume_from_their_commit_after_a_restart() {
    let dir = data_dir("resume");
    let cfg = config(&dir, "group_commit", TOPICS);
    let server = start(cfg.clone());
    run(async {
        let c = client(&server).await;
        produce(&c, &[("a", &batch("x", 5, 0)), ("b", &batch("y", 3, 0))]).await;
        let mut c1 = c.consumer("a", "c1", Default::default()).await.unwrap();
        assert_eq!(c1.position(), 0);
        assert_eq!(c1.poll().await.unwrap().records().unwrap().len(), 5);
        c1.commit(2);
        c1.commit_now().await.unwrap();
        c1.commit(4);
        c1.commit_now().await.unwrap();
        commit(&c, "a", "c2", 5).await.unwrap();
        commit(&c, "b", "c1", 3).await.unwrap();
    });
    server.shutdown();

    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        assert_eq!(list_offsets(&c, "c1", &["a"]).await, [Ok((0, 5, Some(4)))]);
        assert_eq!(list_offsets(&c, "c2", &["a"]).await, [Ok((0, 5, Some(5)))]);
        assert_eq!(list_offsets(&c, "c1", &["b"]).await, [Ok((0, 3, Some(3)))]);
        let mut c1 = c.consumer("a", "c1", Default::default()).await.unwrap();
        assert_eq!(c1.position(), 4);
        let got = c1.poll().await.unwrap();
        assert_eq!(
            batches(&got)[0].values.len(),
            5,
            "the whole batch comes back"
        );
        let offsets: Vec<u64> = got.records().unwrap().iter().map(|r| r.offset).collect();
        assert_eq!(offsets, [4], "records before the commit are skipped");
    });
    server.shutdown();
}

#[test]
fn committed_offsets_follow_a_topic_to_its_new_core() {
    let dir = data_dir("reassign");
    let topics =
        |core: u16| format!("[[topic]]\nname = \"a\"\nsegment_bytes = \"4MiB\"\ncore = {core}\n");
    let server = start(config(&dir, "group_commit", &topics(0)));
    run(async {
        let c = client(&server).await;
        produce(&c, &[("a", &batch("x", 3, 0))]).await;
        commit(&c, "a", "c1", 2).await.unwrap();
    });
    server.shutdown();

    let server = start(config(&dir, "group_commit", &topics(1)));
    run(async {
        let c = client(&server).await;
        assert_eq!(c.owner("a"), Some(1));
        assert_eq!(list_offsets(&c, "c1", &["a"]).await, [Ok((0, 3, Some(2)))]);
        commit(&c, "a", "c1", 3).await.unwrap();
    });
    server.shutdown();

    let server = start(config(&dir, "group_commit", &topics(0)));
    run(async {
        let c = client(&server).await;
        assert_eq!(list_offsets(&c, "c1", &["a"]).await, [Ok((0, 3, Some(3)))]);
    });
    server.shutdown();

    let one_core = Config {
        cores: 1,
        ..config(&dir, "group_commit", &topics(0))
    };
    let server = start(one_core);
    run(async {
        let c = client(&server).await;
        assert_eq!(list_offsets(&c, "c1", &["a"]).await, [Ok((0, 3, Some(3)))]);
    });
    server.shutdown();
}

#[test]
fn a_long_poll_answers_when_data_arrives_or_at_max_wait() {
    let dir = data_dir("long_poll");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let consumer = client(&server).await;
        let producer = client(&server).await;

        let started = Instant::now();
        let mut req = FetchOptions::new("a", "c", 0);
        req.max_wait = Duration::from_millis(150);
        assert!(consumer.fetch(&req).await.unwrap().is_empty());
        assert!(
            started.elapsed() >= Duration::from_millis(150),
            "waited for max_wait"
        );

        let poll = monoio::spawn({
            let consumer = consumer.clone();
            async move {
                let mut req = FetchOptions::new("a", "c", 0);
                req.max_wait = Duration::from_secs(10);
                consumer.fetch(&req).await
            }
        });
        eventually("the long poll", || {
            let producer = &producer;
            async move { (counter(producer, "fetch_requests", "a").await == 2).then_some(()) }
        })
        .await;
        produce(&producer, &[("a", &batch("x", 2, 0))]).await;
        let started = Instant::now();
        let f = poll.await.unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "answered on arrival"
        );
        assert_eq!(batches(&f).len(), 1);

        let mut req = FetchOptions::new("a", "c", 0);
        req.min_bytes = 1 << 20;
        req.max_wait = Duration::from_millis(100);
        let f = consumer.fetch(&req).await.unwrap();
        assert_eq!(batches(&f).len(), 1, "at max_wait, whatever is there");
    });
    server.shutdown();
}

fn slow_group_commit(dir: &Path) -> Config {
    config(
        dir,
        "group_commit",
        &format!("[group_commit]\ninterval = \"400ms\"\n{TOPICS}"),
    )
}

#[test]
fn group_commit_acks_only_after_the_covering_fsync() {
    let dir = data_dir("ack_after_fsync");
    let server = start(slow_group_commit(&dir));
    run(async {
        let c = client(&server).await;
        let started = Instant::now();
        assert_eq!(produce(&c, &[("a", &batch("x", 2, 0))]).await, [Ok(0)]);
        assert!(
            started.elapsed() >= Duration::from_millis(350),
            "acked after {:?}, before the group commit interval",
            started.elapsed()
        );

        let lost = monoio::spawn({
            let c = c.clone();
            let b = batch("lost", 1, 0);
            async move { c.produce(&[("a", &b)]).await }
        });
        eventually("the second produce", || {
            let c = &c;
            async move { (counter(c, "produce_requests", "a").await == 2).then_some(()) }
        })
        .await;
        server.kill();
        let r = lost.await;
        assert!(matches!(r[..], [Err(Error::Io(_))]), "{r:?}");
    });

    let server = start(slow_group_commit(&dir));
    run(async {
        let c = client(&server).await;
        let (_, end, got) = fetch(&c, "a", "c", 0).await.unwrap();
        assert_eq!(end, 2, "the acked batch survived, the unacked one is gone");
        assert_eq!(got.len(), 1);
    });
    server.shutdown();
}

#[test]
fn group_commit_flushes_early_when_enough_bytes_are_pending() {
    let dir = data_dir("max_pending");
    let cfg = config(
        &dir,
        "group_commit",
        &format!("[group_commit]\ninterval = \"10s\"\nmax_pending_bytes = \"16KiB\"\n{TOPICS}"),
    );
    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        let started = Instant::now();
        assert_eq!(
            produce(&c, &[("a", &batch("x", 1, 20 << 10))]).await,
            [Ok(0)]
        );
        assert!(started.elapsed() < Duration::from_secs(5));
    });
    server.shutdown();
}

#[test]
fn acked_data_and_commits_survive_a_kill_in_every_durable_mode() {
    for mode in ["group_commit", "fsync"] {
        let dir = data_dir(&format!("kill_{mode}"));
        let cfg = config(&dir, mode, TOPICS);
        let server = start(cfg.clone());
        run(async {
            let c = client(&server).await;
            for i in 0..20 {
                assert_eq!(
                    produce(&c, &[("a", &batch("x", 3, 100))]).await,
                    [Ok(i * 3)]
                );
            }
            commit(&c, "a", "c1", 30).await.unwrap();
            server.kill();
        });

        let server = start(cfg);
        run(async {
            let c = client(&server).await;
            assert_eq!(
                list_offsets(&c, "c1", &["a"]).await,
                [Ok((0, 60, Some(30)))],
                "{mode}"
            );
            let (_, _, got) = fetch(&c, "a", "c1", 0).await.unwrap();
            let bases: Vec<u64> = got.iter().map(|b| b.base_offset).collect();
            assert_eq!(bases, (0..20).map(|i| i * 3).collect::<Vec<_>>(), "{mode}");
        });
        server.shutdown();
    }
}

#[test]
fn memory_mode_acks_at_once_and_keeps_nothing_across_restarts() {
    let dir = data_dir("memory");
    let cfg = config(
        &dir,
        "memory",
        &format!("[group_commit]\ninterval = \"10s\"\n{TOPICS}"),
    );
    let server = start(cfg.clone());
    run(async {
        let c = client(&server).await;
        let started = Instant::now();
        assert_eq!(produce(&c, &[("a", &batch("x", 2, 0))]).await, [Ok(0)]);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "an ack means visible"
        );
        assert_eq!(fetch(&c, "a", "c", 0).await.unwrap().2.len(), 1);
        commit(&c, "a", "c", 2).await.unwrap();
        assert!(!dir.join("topics").exists(), "memory mode touches no disk");
    });
    server.shutdown();

    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        assert_eq!(list_offsets(&c, "c", &["a"]).await, [Ok((0, 0, None))]);
    });
    server.shutdown();
}

#[test]
fn graceful_shutdown_drains_in_flight_acks_and_refuses_new_requests() {
    let dir = data_dir("drain");
    let server = start(slow_group_commit(&dir));
    run(async {
        let c = client(&server).await;
        let acked = monoio::spawn({
            let c = c.clone();
            let b = batch("x", 2, 0);
            async move { c.produce(&[("a", &b)]).await }
        });
        eventually("the produce", || {
            let c = &c;
            async move { (counter(c, "produce_requests", "a").await == 1).then_some(()) }
        })
        .await;
        server.shutdown_handle().begin();
        eventually("refusals", || {
            let c = &c;
            async move {
                match c.stats(0).await {
                    Ok(_) => None,
                    Err(Error::Server(ErrorCode::ShuttingDown)) => Some(()),
                    Err(e) => panic!("{e}"),
                }
            }
        })
        .await;
        let r = acked.await;
        assert!(matches!(r[..], [Ok(0)]), "{r:?}");
    });
    server.wait();

    let server = start(slow_group_commit(&dir));
    run(async {
        let c = client(&server).await;
        assert_eq!(list_offsets(&c, "", &["a"]).await, [Ok((0, 2, None))]);
    });
    server.shutdown();
}

#[test]
fn pipelined_produce_acks_of_a_topic_come_back_in_offset_order() {
    let dir = data_dir("pipelining");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        let b = Rc::new(batch("x", 2, 50));
        let tasks: Vec<_> = (0..100)
            .map(|_| {
                let (c, b) = (c.clone(), b.clone());
                monoio::spawn(async move { c.produce(&[("a", &b)]).await })
            })
            .collect();
        for (i, t) in tasks.into_iter().enumerate() {
            let r = t.await;
            assert!(matches!(r[..], [Ok(o)] if o == i as u64 * 2), "{i}: {r:?}");
        }
        assert_eq!(counter(&c, "produce_requests", "a").await, 100);
    });
    server.shutdown();
}

#[test]
fn a_full_staging_area_makes_producers_wait_not_fail() {
    let dir = data_dir("backpressure");
    let cfg = config(
        &dir,
        "group_commit",
        &format!(
            "max_batch_bytes = \"64KiB\"\nmemory_pool_bytes = \"2MiB\"\n\
             [group_commit]\ninterval = \"200ms\"\nmax_pending_bytes = \"1GiB\"\n{TOPICS}"
        ),
    );
    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        let b = batch("x", 1, 60 << 10);
        let entries: Vec<(&str, &[u8])> = (0..20).map(|_| ("a", &b[..])).collect();
        let results = produce(&c, &entries).await;
        assert_eq!(results, (0..20).map(Ok).collect::<Vec<_>>());
        let (_, end, _) = fetch(&c, "a", "c", 0).await.unwrap();
        assert_eq!(end, 20);
        assert!(counter(&c, "backpressure_waits", "").await > 0);
    });
    server.shutdown();
}

#[test]
fn the_offsets_log_rolls_with_snapshots_and_replays_them() {
    let dir = data_dir("offsets_roll");
    let cfg = config(
        &dir,
        "group_commit",
        &format!("max_batch_bytes = \"16KiB\"\noffsets_segment_bytes = \"24KiB\"\n{TOPICS}"),
    );
    let server = start(cfg.clone());
    run(async {
        let c = client(&server).await;
        produce(&c, &[("a", &batch("x", 200, 0))]).await;
        for i in 0..30u64 {
            commit(&c, "a", "c1", i).await.unwrap();
            commit(&c, "a", "c2", 100 + i).await.unwrap();
        }
        server.kill();
    });
    let segments = files(&dir.join("offsets/core-0"), ".log").len();
    assert!(segments > 2, "the offsets log rolled ({segments} segments)");

    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        assert_eq!(
            list_offsets(&c, "c1", &["a"]).await,
            [Ok((0, 200, Some(29)))]
        );
        assert_eq!(
            list_offsets(&c, "c2", &["a"]).await,
            [Ok((0, 200, Some(129)))]
        );
    });
    server.shutdown();
}

#[test]
fn stats_report_per_topic_counters_and_consumer_lag() {
    let dir = data_dir("stats");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        produce(&c, &[("a", &batch("x", 3, 0)), ("a", &batch("y", 2, 0))]).await;
        fetch(&c, "a", "c1", 0).await.unwrap();
        commit(&c, "a", "c1", 1).await.unwrap();
        let s = c.stats(0).await.unwrap();
        assert_eq!(s.core, 0);
        let get = |name: &str, label: &str| {
            s.counter(name, label)
                .unwrap_or_else(|| panic!("counter {name}{{{label}}}"))
        };
        assert_eq!(get("produce_requests", "a"), 1);
        assert_eq!(get("produce_batches", "a"), 2);
        assert_eq!(get("produce_records", "a"), 5);
        assert_eq!(get("fetch_requests", "a"), 1);
        assert_eq!(get("fetch_records", "a"), 5);
        assert!(get("fsyncs", "a") >= 1);
        assert_eq!(get("consumer_committed_offset", "a/c1"), 1);
        assert_eq!(get("consumer_lag", "a/c1"), 4);
        let h = s
            .histograms
            .iter()
            .find(|h| h.name == "fsync_latency_us" && h.label == "a")
            .unwrap();
        assert_eq!(
            h.buckets.iter().map(|b| b.1).sum::<u64>(),
            get("fsyncs", "a")
        );
    });
    server.shutdown();
}

#[test]
fn acks_of_a_topic_stay_in_offset_order_when_requests_span_topics() {
    let dir = data_dir("ack_order");
    let cfg = config(
        &dir,
        "group_commit",
        &format!(
            "[group_commit]\ninterval = \"400ms\"\nmax_pending_bytes = \"8KiB\"\n{TOPICS}\
             [[topic]]\nname = \"c\"\ncore = 0\nsegment_bytes = \"4MiB\"\n"
        ),
    );
    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        let order = Rc::new(RefCell::new(Vec::new()));
        let send = |n: u8, entries: Vec<(&'static str, Vec<u8>)>| {
            let (c, order) = (c.clone(), order.clone());
            monoio::spawn(async move {
                let e: Vec<(&str, &[u8])> = entries.iter().map(|(t, b)| (*t, &b[..])).collect();
                let r = c.produce(&e).await;
                assert!(r.iter().all(Result::is_ok), "{r:?}");
                order.borrow_mut().push(n);
            })
        };
        let first = send(1, vec![("a", batch("s", 1, 0)), ("c", batch("s", 1, 0))]);
        let second = send(2, vec![("a", batch("b", 1, 16 << 10))]);
        first.await;
        second.await;
        assert_eq!(*order.borrow(), [1, 2], "a's acks must follow a's offsets");
    });
    server.shutdown();
}

#[test]
fn offsets_of_a_removed_topic_come_back_with_it() {
    let dir = data_dir("removed_topic");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        produce(&c, &[("b", &batch("x", 2, 0))]).await;
        commit(&c, "b", "c1", 2).await.unwrap();
    });
    server.shutdown();

    let only_a = "[[topic]]\nname = \"a\"\nsegment_bytes = \"4MiB\"\n";
    let server = start(config(&dir, "group_commit", only_a));
    run(async {
        let c = client(&server).await;
        assert_eq!(
            list_offsets(&c, "c1", &["b"]).await,
            [Err(ErrorCode::UnknownTopic)]
        );
    });
    server.shutdown();

    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        assert_eq!(list_offsets(&c, "c1", &["b"]).await, [Ok((0, 2, Some(2)))]);
    });
    server.shutdown();
}

const RETENTION: &str = r#"
    max_batch_bytes = "16KiB"
    offsets_segment_bytes = "64KiB"
    retention_check_interval = "20ms"
"#;

#[test]
fn size_retention_deletes_old_segments_and_lagging_consumers_get_out_of_range() {
    let dir = data_dir("retention_size");
    let cfg = config(
        &dir,
        "group_commit",
        &format!(
            "{RETENTION}
            [[topic]]
            name = \"a\"
            segment_bytes = \"64KiB\"
            retention_bytes = \"128KiB\"
            [[topic]]
            name = \"b\""
        ),
    );
    let server = start(cfg.clone());
    let topic_dir = dir.join("topics/a");
    let (log_start, end) = run(async {
        let c = client(&server).await;
        let reader = client(&server).await;
        commit(&c, "a", "slow", 0).await.unwrap();
        let mut end = 0;
        for i in 0..150 {
            end += 4;
            assert_eq!(
                produce(&c, &[("a", &batch(&format!("p{i}"), 4, 1000))]).await,
                [Ok(end - 4)]
            );
            let start = list_offsets(&reader, "", &["a"]).await[0].unwrap().0;
            match fetch(&reader, "a", "reader", start).await {
                Ok((_, _, batches)) => assert_eq!(batches[0].base_offset, start),
                Err(e) => assert_eq!(e, ErrorCode::OffsetOutOfRange),
            }
        }

        let log_start = eventually("size retention", || {
            let (c, topic_dir) = (&c, &topic_dir);
            async move {
                let (start, e, committed) = list_offsets(c, "slow", &["a"]).await[0].unwrap();
                assert_eq!((e, committed), (end, Some(0)));
                let bytes: u64 = files(topic_dir, ".log")
                    .iter()
                    .map(|n| std::fs::metadata(topic_dir.join(n)).unwrap().len())
                    .sum();
                (start > 0 && bytes <= (128 + 64) << 10).then_some(start)
            }
        })
        .await;
        let first = format!("{log_start:020}.log");
        assert_eq!(files(&topic_dir, ".log")[0], first);
        assert!(
            files(&topic_dir, ".idx")
                .iter()
                .all(|n| n[..20].parse::<u64>().unwrap() >= log_start),
            "indexes of deleted segments are deleted too"
        );

        let mut slow = c.consumer("a", "slow", Default::default()).await.unwrap();
        assert_eq!(slow.position(), 0);
        let s = match slow.poll().await {
            Err(Error::OffsetOutOfRange { log_start: s }) => s,
            other => panic!("expected OFFSET_OUT_OF_RANGE, got {other:?}"),
        };
        assert!(s >= log_start);
        assert_eq!(slow.position(), 0, "a failed poll doesn't move");
        slow.seek(s);
        let got = slow.poll().await.unwrap();
        assert!(got.log_start() >= s);
        if got.log_start() == s {
            assert_eq!(got.records().unwrap()[0].offset, s);
        }
        assert!(counter(&c, "retention_segments_deleted", "a").await > 0);
        assert!(counter(&c, "retention_bytes_reclaimed", "a").await >= 64 << 10);
        (log_start, end)
    });
    server.shutdown();

    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        let (s, e, committed) = list_offsets(&c, "slow", &["a"]).await[0].unwrap();
        assert!(s >= log_start);
        assert_eq!((e, committed), (end, Some(0)));
    });
    server.shutdown();
}

#[test]
fn age_retention_rolls_an_idle_topic_and_then_expires_it() {
    let dir = data_dir("retention_age");
    let cfg = config(
        &dir,
        "group_commit",
        &format!(
            "{RETENTION}
            [[topic]]
            name = \"a\"
            segment_bytes = \"64KiB\"
            retention_age = \"300ms\"
            [[topic]]
            name = \"b\""
        ),
    );
    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        for i in 0..3 {
            produce(&c, &[("a", &batch(&format!("x{i}"), 2, 0))]).await;
        }
        let topic_dir = dir.join("topics/a");
        eventually("age retention", || {
            let (c, topic_dir) = (&c, &topic_dir);
            async move {
                let (start, end, _) = list_offsets(c, "", &["a"]).await[0].unwrap();
                (start == 6 && end == 6 && files(topic_dir, ".log") == [format!("{:020}.log", 6)])
                    .then_some(())
            }
        })
        .await;
        assert!(counter(&c, "retention_age_rolls", "a").await >= 1);
        assert!(counter(&c, "retention_segments_deleted", "a").await >= 1);
        assert_eq!(produce(&c, &[("a", &batch("y", 1, 0))]).await, [Ok(6)]);
        let (start, _, batches) = fetch(&c, "a", "c", 6).await.unwrap();
        assert_eq!((start, batches[0].base_offset), (6, 6));
    });
    server.shutdown();
}

#[test]
fn retention_deletes_offsets_segments_older_than_the_latest_snapshot() {
    let dir = data_dir("retention_offsets");
    let cfg = config(
        &dir,
        "group_commit",
        &format!("{RETENTION}\noffsets_segment_bytes = \"24KiB\"\n{TOPICS}")
            .replace("offsets_segment_bytes = \"64KiB\"", ""),
    );
    let server = start(cfg.clone());
    run(async {
        let c = client(&server).await;
        produce(&c, &[("a", &batch("x", 200, 0))]).await;
        for i in 0..60u64 {
            commit(&c, "a", "c1", i).await.unwrap();
            commit(&c, "a", "c2", 100 + i).await.unwrap();
        }
        let offsets_dir = dir.join("offsets/core-0");
        eventually("offsets retention", || {
            let offsets_dir = &offsets_dir;
            async move { (files(offsets_dir, ".log").len() == 1).then_some(()) }
        })
        .await;
        server.kill();
    });

    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        assert_eq!(
            list_offsets(&c, "c1", &["a"]).await,
            [Ok((0, 200, Some(59)))]
        );
        assert_eq!(
            list_offsets(&c, "c2", &["a"]).await,
            [Ok((0, 200, Some(159)))]
        );
    });
    server.shutdown();
}

async fn memory_waits(c: &Client, core: u16) -> u64 {
    let s = c.stats(core).await.expect("stats");
    let n = |name| {
        s.counter(name, "")
            .unwrap_or_else(|| panic!("counter {name}"))
    };
    n("backpressure_waits") - n("pool_staging_full")
}

#[test]
fn memory_mode_caps_segment_memory_and_retention_makes_room() {
    let dir = data_dir("memory_cap");
    const SEGMENT: u64 = 64 << 10;
    let cfg = config_cores(
        &dir,
        "memory",
        1,
        &format!(
            "{RETENTION}
            memory_mode_max_bytes = \"256KiB\"
            [[topic]]
            name = \"a\"
            segment_bytes = \"64KiB\"
            retention_bytes = \"64KiB\"
            [[topic]]
            name = \"b\"
            segment_bytes = \"64KiB\""
        ),
    );
    let server = start(cfg);
    run(async {
        let c = client(&server).await;
        let obs = client(&server).await;
        let mut end = 0;
        for i in 0..256 {
            assert_eq!(
                produce(&c, &[("a", &batch(&format!("p{i}"), 4, 1000))]).await,
                [Ok(end)]
            );
            end += 4;
        }
        let blocked = loop {
            let waits = memory_waits(&obs, 0).await;
            let mut req = monoio::spawn({
                let c = c.clone();
                let b = batch("q", 4, 1000);
                async move { c.produce(&[("b", &b)]).await }
            });
            let deadline = Instant::now() + Duration::from_secs(20);
            let acked = loop {
                if let Ok(r) = monoio::time::timeout(Duration::from_millis(5), &mut req).await {
                    break Some(r);
                }
                let full = counter(&obs, "produce_bytes", "b").await > SEGMENT;
                if full && memory_waits(&obs, 0).await > waits {
                    break None;
                }
                assert!(
                    Instant::now() < deadline,
                    "neither acked nor waiting for memory"
                );
            };
            match acked {
                Some(r) => assert!(matches!(r[..], [Ok(_)]), "{r:?}"),
                None => break req,
            }
        };
        server.shutdown();
        let r = blocked.await;
        assert!(matches!(r[..], [Err(Error::Io(_))]), "never acked: {r:?}");
    });
}
