mod support;

use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use support::batch;
use support::e2e::{TOPICS, client, config, connect, data_dir, run, sleep, start, tcp};
use varve_client::{
    Address, Client, ClientConfig, ConsumerConfig, Error, FetchOptions, Producer, ProducerConfig,
    Reset,
};
use varve_proto::compression::Compression;
use varve_proto::error::{DecodeError, ErrorCode};

fn producer(c: &Client, linger: Duration, max_batch_bytes: usize) -> Producer {
    c.producer(ProducerConfig {
        linger,
        max_batch_bytes,
        compression: Compression::None,
        ..Default::default()
    })
}

async fn stored_batches(c: &Client, topic: &str) -> Vec<(u64, u32)> {
    let f = c
        .fetch(&FetchOptions::new(topic, "check", 0))
        .await
        .unwrap();
    f.batches()
        .map(|b| (b.header().base_offset, b.header().record_count))
        .collect()
}

#[test]
fn producers_batch_until_linger_compress_and_report_each_records_offset() {
    let dir = data_dir("producer_linger");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        let p = c.producer(ProducerConfig {
            linger: Duration::from_millis(100),
            compression: Compression::Lz4,
            ..Default::default()
        });
        let started = Instant::now();
        let mut deliveries = Vec::new();
        for i in 0..50 {
            let v = format!("v{i}-{}", ".".repeat(200));
            deliveries.push(p.send("a", Some(b"k"), Some(v.as_bytes())).await.unwrap());
        }
        for (i, d) in deliveries.into_iter().enumerate() {
            assert_eq!(d.await.unwrap(), i as u64);
        }
        assert!(started.elapsed() >= Duration::from_millis(100), "lingered");

        let f = c.fetch(&FetchOptions::new("a", "c", 0)).await.unwrap();
        let stored: Vec<_> = f.batches().collect();
        assert_eq!(stored.len(), 1, "one batch, sent after linger");
        assert_eq!(stored[0].compression(), Compression::Lz4);
        let records = f.records().unwrap();
        assert_eq!(records.len(), 50);
        assert_eq!(records[7].key.as_deref(), Some(&b"k"[..]));
        assert!(records[7].value.as_deref().unwrap().starts_with(b"v7-."));
    });
    server.shutdown();
}

#[test]
fn a_full_batch_leaves_without_waiting_for_linger() {
    let dir = data_dir("producer_full");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        let p = producer(&c, Duration::from_secs(30), 4096);
        let value = vec![b'x'; 1000];
        let mut deliveries = Vec::new();
        for _ in 0..10 {
            deliveries.push(p.send("a", None, Some(&value)).await.unwrap());
        }
        let started = Instant::now();
        assert_eq!(deliveries.remove(0).await.unwrap(), 0);
        assert!(started.elapsed() < Duration::from_secs(5));
        p.flush().await;
        for (i, d) in deliveries.into_iter().enumerate() {
            assert_eq!(d.await.unwrap(), i as u64 + 1);
        }
        let batches = stored_batches(&c, "a").await;
        assert!(batches.len() >= 3, "{batches:?}");
        let f = c.fetch(&FetchOptions::new("a", "c", 0)).await.unwrap();
        assert!(
            f.batches().all(|b| b.len() <= 4096),
            "within max_batch_bytes"
        );
        assert_eq!(f.records().unwrap().len(), 10);
    });
    server.shutdown();
}

#[test]
fn flush_sends_every_open_batch_and_waits_for_the_acks() {
    let dir = data_dir("producer_flush");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        let p = producer(&c, Duration::from_secs(30), 1 << 20);
        let a0 = p.send("a", None, Some(b"1")).await.unwrap();
        let b0 = p.send("b", None, Some(b"2")).await.unwrap();
        let a1 = p.send("a", None, Some(b"3")).await.unwrap();
        sleep(Duration::from_millis(100)).await;
        assert!(stored_batches(&c, "a").await.is_empty(), "lingering");
        p.flush().await;
        assert_eq!(stored_batches(&c, "a").await, [(0, 2)]);
        assert_eq!(stored_batches(&c, "b").await, [(0, 1)]);
        assert_eq!(
            (a0.await.unwrap(), a1.await.unwrap(), b0.await.unwrap()),
            (0, 1, 0)
        );
        assert!(matches!(
            p.send("nope", None, Some(b"x")).await,
            Err(Error::Server(ErrorCode::UnknownTopic))
        ));
    });
    server.shutdown();
}

#[test]
fn a_producer_waits_while_too_many_bytes_are_unacked() {
    let dir = data_dir("producer_buffer");
    let server = start(config(
        &dir,
        "group_commit",
        &format!("[group_commit]\ninterval = \"300ms\"\n{TOPICS}"),
    ));
    run(async {
        let c = client(&server).await;
        let p = c.producer(ProducerConfig {
            linger: Duration::from_secs(30),
            max_batch_bytes: 1024,
            compression: Compression::None,
            max_buffered_bytes: 1024,
            ..Default::default()
        });
        let value = vec![b'x'; 1000];
        let started = Instant::now();
        let first = p.send("a", None, Some(&value)).await.unwrap();
        let second = p.send("a", None, Some(&value)).await.unwrap();
        assert!(
            started.elapsed() >= Duration::from_millis(250),
            "sent after {:?}",
            started.elapsed()
        );
        assert_eq!(first.await.unwrap(), 0);
        assert_eq!(second.await.unwrap(), 1);
    });
    server.shutdown();
}

#[test]
fn a_consumer_piggybacks_its_commits_and_resumes_from_them() {
    let dir = data_dir("consumer");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        let b = batch("x", 3, 0);
        c.produce(&[("a", &b), ("a", &b)]).await;
        let config = ConsumerConfig {
            max_wait: Duration::from_millis(50),
            ..Default::default()
        };

        let mut con = c.consumer("a", "c1", config).await.unwrap();
        let got = con.poll().await.unwrap();
        assert_eq!(got.records().unwrap().len(), 6);
        assert_eq!(con.position(), 6);
        con.commit(6);
        assert_eq!(
            c.list_offsets("c1", &["a"]).await[0]
                .as_ref()
                .unwrap()
                .committed,
            None
        );
        assert!(con.poll().await.unwrap().is_empty());
        assert_eq!(con.staged_commit(), None);
        assert_eq!(
            c.list_offsets("c1", &["a"]).await[0]
                .as_ref()
                .unwrap()
                .committed,
            Some(6)
        );
        drop(con);

        c.produce(&[("a", &b)]).await;
        drop(c);
        let c = client(&server).await;
        let mut con = loop {
            let mut con = c.consumer("a", "c1", config).await.unwrap();
            match con.poll().await {
                Err(Error::Server(ErrorCode::ConsumerBusy)) => {
                    sleep(Duration::from_millis(10)).await
                }
                r => {
                    let offsets: Vec<u64> = r
                        .unwrap()
                        .records()
                        .unwrap()
                        .iter()
                        .map(|r| r.offset)
                        .collect();
                    assert_eq!(offsets, [6, 7, 8]);
                    break con;
                }
            }
        };
        con.seek(4);
        let offsets: Vec<u64> = con
            .poll()
            .await
            .unwrap()
            .records()
            .unwrap()
            .iter()
            .map(|r| r.offset)
            .collect();
        assert_eq!(offsets, [4, 5, 6, 7, 8]);
        con.commit(9);
        con.commit_now().await.unwrap();
        assert_eq!(
            c.list_offsets("c1", &["a"]).await[0]
                .as_ref()
                .unwrap()
                .committed,
            Some(9)
        );

        con.commit(100);
        assert!(matches!(
            con.poll().await,
            Err(Error::OffsetOutOfRange { log_start: 0 })
        ));
        assert_eq!(con.staged_commit(), None, "dropped, not resent forever");
        assert!(con.poll().await.is_ok());

        let latest = ConsumerConfig {
            reset: Reset::Latest,
            ..config
        };
        assert_eq!(c.consumer("a", "new", latest).await.unwrap().position(), 9);
        assert_eq!(c.consumer("a", "new2", config).await.unwrap().position(), 0);
    });
    server.shutdown();
}

#[test]
fn the_client_reconnects_and_follows_not_owner_after_a_topic_moves() {
    let dir = data_dir("not_owner_redirect");
    let topics =
        |core: u16| format!("[[topic]]\nname = \"a\"\nsegment_bytes = \"4MiB\"\ncore = {core}\n");
    let server = start(config(&dir, "group_commit", &topics(0)));
    let uds = server.endpoints()[0].uds.clone().unwrap();
    run(async {
        let c = connect(uds).await;
        assert_eq!(c.owner("a"), Some(0));
        assert!(matches!(
            c.produce(&[("a", &batch("x", 2, 0))]).await[..],
            [Ok(0)]
        ));

        server.shutdown();
        let server = start(config(&dir, "group_commit", &topics(1)));
        assert_eq!(c.owner("a"), Some(0));
        let r = c.produce(&[("a", &batch("y", 1, 0))]).await;
        assert!(matches!(r[..], [Ok(2)]), "{r:?}");
        assert_eq!(c.owner("a"), Some(1), "NOT_OWNER moved it");
        let s = c.stats(1).await.unwrap();
        assert_eq!(s.counter("produce_batches", "a"), Some(1));
        server.shutdown();
    });
}

#[test]
fn a_producer_splits_what_it_sealed_into_requests_the_server_accepts() {
    let dir = data_dir("producer_split");
    let server = start(config(
        &dir,
        "group_commit",
        &format!("max_batch_bytes = \"64KiB\"\nmax_request_bytes = \"256KiB\"\n{TOPICS}"),
    ));
    run(async {
        let c = client(&server).await;
        let p = c.producer(ProducerConfig {
            linger: Duration::from_secs(30),
            max_batch_bytes: 60 << 10,
            compression: Compression::None,
            max_request_bytes: 256 << 10,
            ..Default::default()
        });
        let value = vec![b'x'; 50 << 10];
        let mut deliveries = Vec::new();
        for _ in 0..40 {
            deliveries.push(p.send("a", None, Some(&value)).await.unwrap());
        }
        p.flush().await;
        for (i, d) in deliveries.into_iter().enumerate() {
            assert_eq!(d.await.unwrap(), i as u64);
        }
        let s = c.stats(0).await.unwrap();
        assert!(s.counter("produce_requests", "a").unwrap() >= 8);
    });
    server.shutdown();
}

#[test]
fn a_cancelled_connect_does_not_block_later_requests() {
    let dir = data_dir("cancel_connect");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        let mut first = Box::pin(c.stats(1));
        std::future::poll_fn(|cx| {
            assert!(first.as_mut().poll(cx).is_pending(), "still connecting");
            std::task::Poll::Ready(())
        })
        .await;
        drop(first);
        let s = monoio::time::timeout(Duration::from_secs(5), c.stats(1))
            .await
            .expect("not stuck behind the cancelled attempt");
        assert_eq!(s.unwrap().core, 1);
    });
    server.shutdown();
}

#[test]
fn a_client_allows_one_live_consumer_per_topic_and_name() {
    let dir = data_dir("consumer_guard");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        c.produce(&[("a", &batch("x", 2, 0))]).await;
        let config = ConsumerConfig {
            max_wait: Duration::from_millis(10),
            ..Default::default()
        };
        let busy = |r: Result<_, Error>| matches!(r, Err(Error::Server(ErrorCode::ConsumerBusy)));

        let mut first = c.consumer("a", "c1", config).await.unwrap();
        assert!(busy(c.consumer("a", "c1", config).await), "same client");
        let clone = c.clone();
        assert!(busy(clone.consumer("a", "c1", config).await), "a clone");

        let mut other_name = c.consumer("a", "c2", config).await.unwrap();
        let mut other_topic = clone.consumer("b", "c1", config).await.unwrap();
        assert_eq!(other_name.poll().await.unwrap().records().unwrap().len(), 2);
        assert!(other_topic.poll().await.unwrap().is_empty());

        assert_eq!(first.poll().await.unwrap().records().unwrap().len(), 2);
        first.commit(2);
        first.commit_now().await.unwrap();
        drop(first);
        let second = clone.consumer("a", "c1", config).await.unwrap();
        assert_eq!(second.position(), 2);
    });
    server.shutdown();
}

const BIG: &str = r#"
    [[topic]]
    name = "big"
    segment_bytes = "64MiB"
"#;

fn value_for(offset: u64, len: usize) -> Vec<u8> {
    let mut v = offset.to_le_bytes().to_vec();
    v.extend((0..len - 8).map(|i| (offset as usize + i) as u8));
    v
}

async fn fill_big(c: &Client, count: u64, len: usize) {
    let p = producer(c, Duration::from_millis(1), 64 << 10);
    let mut deliveries = Vec::new();
    for i in 0..count {
        let v = value_for(i, len);
        deliveries.push(p.send("big", None, Some(&v)).await.unwrap());
    }
    p.flush().await;
    for (i, d) in deliveries.into_iter().enumerate() {
        assert_eq!(d.await.unwrap(), i as u64);
    }
}

#[test]
fn large_fetches_arrive_whole_amid_pipelined_requests_over_tcp_and_uds() {
    let dir = data_dir("large_fetch");
    let server = start(config(&dir, "memory", BIG));
    let (count, len) = (3000u64, 3000usize);
    let uds = server.endpoints()[0].uds.clone().unwrap();
    for (i, addr) in [Address::from(tcp(&server, 0)), Address::from(uds)]
        .into_iter()
        .enumerate()
    {
        run(async {
            let c = connect(addr).await;
            if i == 0 {
                fill_big(&c, count, len).await;
            }
            let core = c.owner("big").unwrap();
            let small: Vec<_> = (0..16)
                .map(|_| {
                    let c = c.clone();
                    monoio::spawn(async move { c.stats(core).await.map(|s| s.core) })
                })
                .collect();
            let opts = FetchOptions {
                max_bytes: 16 << 20,
                ..FetchOptions::new("big", "", 0)
            };
            let (f, offsets) = (c.fetch(&opts).await.unwrap(), c.list_offsets("", &["big"]));
            for s in small {
                assert_eq!(s.await.unwrap(), core);
            }
            assert_eq!(offsets.await.pop().unwrap().unwrap().end, count);
            let mut next = 0;
            f.for_each(|r| {
                assert_eq!(r.offset, next);
                assert_eq!(r.value.unwrap(), value_for(next, len));
                next += 1;
            })
            .unwrap();
            assert_eq!(next, count);
            assert_eq!(f.next_offset(), count);
        });
    }
    server.shutdown();
}

#[test]
fn a_response_over_max_response_bytes_fails_and_the_client_goes_on() {
    let dir = data_dir("max_response");
    let server = start(config(&dir, "memory", BIG));
    run(async {
        let c = Client::connect(ClientConfig {
            max_response_bytes: 256 << 10,
            ..ClientConfig::new(tcp(&server, 0))
        })
        .await
        .unwrap();
        fill_big(&c, 1000, 1000).await;
        let big = FetchOptions {
            max_bytes: 4 << 20,
            ..FetchOptions::new("big", "", 0)
        };
        let r = c.fetch(&big).await;
        assert!(
            matches!(r, Err(Error::Protocol(DecodeError::FrameTooLarge(n))) if n > 256 << 10),
            "{r:?}"
        );
        let one = FetchOptions {
            max_bytes: 1,
            ..FetchOptions::new("big", "", 0)
        };
        let f = c.fetch(&one).await.unwrap();
        assert_eq!(f.records().unwrap()[0].value, Some(value_for(0, 1000)));
    });
    server.shutdown();
}

#[test]
fn connecting_to_an_address_that_does_not_answer_times_out() {
    // The kernel completes the TCP handshake, but nothing ever answers
    // `HANDSHAKE`.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = silent.local_addr().unwrap();
    run(async {
        let config = ClientConfig {
            connect_timeout: Duration::from_millis(200),
            ..ClientConfig::new(addr)
        };
        let started = Instant::now();
        let r = Client::connect(config).await;
        assert!(matches!(r, Err(Error::Timeout)), "{r:?}");
        assert!(started.elapsed() >= Duration::from_millis(200));
        assert!(started.elapsed() < Duration::from_secs(5));
    });
    drop(silent);
}

#[test]
fn a_server_that_stops_answering_times_out_then_recovers_if_it_comes_back() {
    let dir = data_dir("request_timeout");
    let server = start(config(&dir, "group_commit", TOPICS));
    let proxy = Proxy::start(server.endpoints()[0].uds.as_deref().unwrap());
    run(async {
        let c = Client::connect(ClientConfig {
            connect_timeout: Duration::from_millis(200),
            request_timeout: Duration::from_millis(200),
            retries: 4,
            ..ClientConfig::new(proxy.path.clone())
        })
        .await
        .unwrap();
        assert!(matches!(
            c.produce(&[("a", &batch("x", 1, 0))]).await[..],
            [Ok(0)]
        ));

        let mut wait = FetchOptions::new("a", "c", 1);
        wait.max_wait = Duration::from_millis(600);
        let started = Instant::now();
        assert!(c.fetch(&wait).await.unwrap().is_empty());
        assert!(started.elapsed() >= Duration::from_millis(600));

        proxy.pause(true);
        let started = Instant::now();
        let r = c.produce(&[("a", &batch("y", 1, 0))]).await;
        assert!(matches!(r[..], [Err(Error::Timeout)]), "{r:?}");
        assert!(started.elapsed() >= Duration::from_millis(5 * 200));
        assert!(matches!(c.stats(0).await, Err(Error::Timeout)));

        let resume = std::thread::spawn({
            let proxy = proxy.clone();
            move || {
                std::thread::sleep(Duration::from_millis(300));
                proxy.pause(false);
            }
        });
        let r = c.produce(&[("a", &batch("z", 1, 0))]).await;
        resume.join().unwrap();
        let Ok(at) = r[0] else { panic!("{r:?}") };
        let f = c.fetch(&FetchOptions::new("a", "c", 0)).await.unwrap();
        let values: Vec<Vec<u8>> = f
            .records()
            .unwrap()
            .into_iter()
            .map(|r| r.value.unwrap())
            .collect();
        assert_eq!(values[0], b"x-0");
        assert_eq!(
            values.get(at as usize).map(Vec::as_slice),
            Some(&b"z-0"[..])
        );
        assert!(
            values[1..].iter().all(|v| v == b"y-0" || v == b"z-0"),
            "{values:?}"
        );
    });
    proxy.pause(false);
    server.shutdown();
}

#[derive(Clone)]
struct Proxy {
    path: PathBuf,
    paused: Arc<AtomicBool>,
}

impl Proxy {
    fn start(path: &Path) -> Proxy {
        let real = path.with_extension("real");
        std::fs::rename(path, &real).unwrap();
        let listener = UnixListener::bind(path).unwrap();
        let paused = Arc::new(AtomicBool::new(false));
        let p = paused.clone();
        std::thread::spawn(move || {
            for down in listener.incoming() {
                let Ok(down) = down else { return };
                let Ok(up) = UnixStream::connect(&real) else {
                    continue;
                };
                pipe(
                    down.try_clone().unwrap(),
                    up.try_clone().unwrap(),
                    p.clone(),
                );
                pipe(up, down, p.clone());
            }
        });
        Proxy {
            path: path.to_path_buf(),
            paused,
        }
    }

    fn pause(&self, paused: bool) {
        self.paused.store(paused, Ordering::SeqCst);
    }
}

fn pipe(mut from: UnixStream, mut to: UnixStream, paused: Arc<AtomicBool>) {
    std::thread::spawn(move || {
        let mut buf = vec![0; 64 << 10];
        loop {
            let n = match from.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            while paused.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            if to.write_all(&buf[..n]).is_err() {
                break;
            }
        }
        let _ = to.shutdown(Shutdown::Write);
    });
}

/// The lines of `/proc/net/tcp` for connections to or from `ports` on
/// 127.0.0.1 not yet closed on this host's side (neither listening nor in
/// TIME_WAIT). The table is host-wide: other addresses can use the same
/// port numbers.
fn open_connections(ports: &[u16]) -> Vec<String> {
    let ours: Vec<String> = ports.iter().map(|p| format!("0100007F:{p:04X}")).collect();
    std::fs::read_to_string("/proc/net/tcp")
        .unwrap()
        .lines()
        .skip(1)
        .filter(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            f[3] != "0A"
                && f[3] != "06"
                && (ours.contains(&f[1].to_string()) || ours.contains(&f[2].to_string()))
        })
        .map(str::to_string)
        .collect()
}

#[test]
fn a_closed_client_leaves_nothing_open_when_its_runtime_ends() {
    let dir = data_dir("close_at_runtime_end");
    let server = start(config(&dir, "group_commit", TOPICS));
    let ports = [tcp(&server, 0).port(), tcp(&server, 1).port()];
    for _ in 0..10 {
        run(async {
            let c = client(&server).await;
            let p = producer(&c, Duration::ZERO, 1 << 20);
            for t in ["a", "b"] {
                p.send(t, None, Some(b"v")).await.unwrap().await.unwrap();
            }
            c.clone().close().await;
        });
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    while !open_connections(&ports).is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(20));
    }
    let open = open_connections(&ports);
    assert!(
        open.is_empty(),
        "connections left open:\n{}",
        open.join("\n")
    );
    server.shutdown();
}

#[test]
fn a_client_used_after_close_opens_new_connections() {
    let dir = data_dir("use_after_close");
    let server = start(config(&dir, "group_commit", TOPICS));
    run(async {
        let c = client(&server).await;
        let p = producer(&c, Duration::ZERO, 1 << 20);
        assert_eq!(
            p.send("b", None, Some(b"x")).await.unwrap().await.unwrap(),
            0
        );
        c.close().await;
        assert_eq!(
            p.send("b", None, Some(b"y")).await.unwrap().await.unwrap(),
            1
        );
        c.close().await;
    });
    server.shutdown();
}
