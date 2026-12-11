mod support;

use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use support::batch;
use support::e2e::{TOPICS, client, config, data_dir, eventually, run, sleep, start};
use varve_client::{Client, ConsumerConfig, Error, FetchOptions, Fetched, ProducerConfig};
use varve_proto::compression::Compression;

fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed << 32;
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = x;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        out.extend_from_slice(&(z ^ (z >> 31)).to_le_bytes());
    }
    out.truncate(len);
    out
}

async fn codecs(c: &Client, topic: &str) -> Vec<Compression> {
    let f = c
        .fetch(&FetchOptions {
            max_bytes: 64 << 20,
            ..FetchOptions::new(topic, "", 0)
        })
        .await
        .unwrap();
    f.batches().map(|b| b.compression()).collect()
}

#[test]
fn a_producer_stops_trying_lz4_on_a_topic_where_it_does_not_pay_and_tries_again() {
    let dir = data_dir("lz4_backoff");
    let server = start(config(&dir, "memory", TOPICS));
    run(async {
        let c = client(&server).await;
        let p = c.producer(ProducerConfig {
            linger: Duration::from_secs(3600),
            compression: Compression::Lz4,
            ..Default::default()
        });
        let text = b"temperature=21.5C humidity=40% status=ok ".repeat(3);
        let mut seed = 0;
        let mut send = async |topic: &str, compressible: bool| {
            for _ in 0..50 {
                seed += 1;
                let v = if compressible {
                    text.clone()
                } else {
                    noise(100, seed)
                };
                p.send(topic, None, Some(&v)).await.unwrap();
            }
        };
        for i in 0..100 {
            send("a", false).await;
            if i < 10 {
                send("b", true).await;
            }
            p.flush().await;
        }
        for _ in 0..80 {
            send("a", true).await;
            p.flush().await;
        }

        let b = codecs(&c, "b").await;
        assert_eq!(
            b,
            [Compression::Lz4; 10],
            "another topic's misses don't count"
        );
        let a = codecs(&c, "a").await;
        assert_eq!(a.len(), 180);
        assert_eq!(a[..100], [Compression::None; 100]);
        let after = &a[100..];
        assert_eq!(after[0], Compression::None, "{a:?}");
        let back = after
            .iter()
            .position(|&c| c == Compression::Lz4)
            .unwrap_or_else(|| panic!("LZ4 never came back: {a:?}"));
        assert!(back <= 64, "{a:?}");
        assert!(
            after[back..].iter().all(|&c| c == Compression::Lz4),
            "{a:?}"
        );
    });
    server.shutdown();
}

async fn fill(c: &Client, offsets: u32) {
    for i in 0..offsets / 10 {
        let b = batch(&format!("r{i}"), 10, 1024);
        c.produce(&[("a", &b)]).await[0].as_ref().unwrap();
    }
}

async fn fetches(c: &Client) -> u64 {
    let s = c.stats(0).await.unwrap();
    s.counter("fetch_requests", "a").unwrap()
}

async fn quiet(c: &Client) -> u64 {
    let mut last = fetches(c).await;
    loop {
        sleep(Duration::from_millis(50)).await;
        let now = fetches(c).await;
        if now == last {
            return now;
        }
        last = now;
    }
}

async fn settles_at(c: &Client, n: u64) {
    eventually("the fetch in flight", || async {
        (fetches(c).await >= n).then_some(())
    })
    .await;
    sleep(Duration::from_millis(50)).await;
    assert_eq!(fetches(c).await, n);
}

fn offsets(f: &Fetched) -> Vec<u64> {
    f.records().unwrap().iter().map(|r| r.offset).collect()
}

const ONE_BATCH: ConsumerConfig = ConsumerConfig {
    min_bytes: 1,
    max_bytes: 1,
    max_wait: Duration::from_millis(50),
    reset: varve_client::Reset::Earliest,
};

#[test]
fn a_consumer_catching_up_keeps_one_fetch_in_flight_and_commits_as_before() {
    let dir = data_dir("consumer_in_flight");
    let server = start(config(&dir, "memory", TOPICS));
    run(async {
        let c = client(&server).await;
        fill(&c, 200).await;
        let committed = async || {
            c.list_offsets("c1", &["a"]).await[0]
                .as_ref()
                .unwrap()
                .committed
        };
        let mut con = c.consumer("a", "c1", ONE_BATCH).await.unwrap();

        let before = fetches(&c).await;
        assert_eq!(
            offsets(&con.poll().await.unwrap()),
            (0..10).collect::<Vec<_>>()
        );
        settles_at(&c, before + 2).await;

        con.commit(10);
        assert_eq!(offsets(&con.poll().await.unwrap())[0], 10);
        assert_eq!(con.staged_commit(), None);
        assert_eq!(committed().await, Some(10));

        assert_eq!(offsets(&con.poll().await.unwrap())[0], 20);
        con.seek(5);
        assert_eq!(
            offsets(&con.poll().await.unwrap()),
            (5..10).collect::<Vec<_>>()
        );
        let at = quiet(&c).await;
        con.seek(con.position());
        assert_eq!(offsets(&con.poll().await.unwrap())[0], 10);
        settles_at(&c, at + 1).await;

        con.seek(15);
        {
            let mut cancelled = pin!(con.poll());
            let first = poll_fn(|cx| Poll::Ready(cancelled.as_mut().poll(cx).is_pending())).await;
            assert!(first, "the answer can't be there yet");
        }
        assert_eq!(
            offsets(&con.poll().await.unwrap()),
            (15..20).collect::<Vec<_>>()
        );

        let at = quiet(&c).await;
        con.commit(1_000_000);
        assert!(matches!(
            con.poll().await,
            Err(Error::OffsetOutOfRange { log_start: 0 })
        ));
        assert_eq!(con.staged_commit(), None, "dropped, not resent forever");
        assert_eq!(con.position(), 20, "the failed poll moved nothing");
        assert_eq!(offsets(&con.poll().await.unwrap())[0], 20);
        settles_at(&c, at + 1).await;

        let mut seen = Vec::new();
        while con.position() < 200 {
            let f = con.poll().await.unwrap();
            seen.extend(offsets(&f));
            con.commit(con.position());
        }
        assert_eq!(seen, (30..200).collect::<Vec<_>>());
        let at = fetches(&c).await;
        sleep(Duration::from_millis(50)).await;
        assert_eq!(fetches(&c).await, at, "caught up: nothing in flight");
        assert_eq!(committed().await, Some(190), "the last commit is staged");
        con.commit_now().await.unwrap();
        assert_eq!(committed().await, Some(200));
        assert_eq!(con.staged_commit(), None);
    });
    server.shutdown();
}

#[test]
fn a_reader_catches_up_with_a_fetch_in_flight_and_never_commits() {
    let dir = data_dir("reader_in_flight");
    let server = start(config(&dir, "memory", TOPICS));
    run(async {
        let c = client(&server).await;
        fill(&c, 100).await;
        let mut r = c.reader("a", 0, ONE_BATCH);
        let mut again = c.reader("a", 50, ONE_BATCH);
        let before = fetches(&c).await;
        assert_eq!(offsets(&r.poll().await.unwrap())[0], 0);
        assert_eq!(offsets(&again.poll().await.unwrap())[0], 50);
        settles_at(&c, before + 4).await;

        let mut seen = (0..10).collect::<Vec<u64>>();
        while r.position() < 100 {
            seen.extend(offsets(&r.poll().await.unwrap()));
        }
        assert_eq!(seen, (0..100).collect::<Vec<_>>());

        r.seek(1_000);
        assert!(matches!(
            r.poll().await,
            Err(Error::OffsetOutOfRange { .. })
        ));
        assert_eq!(r.position(), 1_000);
        r.seek(90);
        assert_eq!(offsets(&r.poll().await.unwrap())[0], 90);
    });
    server.shutdown();
}
