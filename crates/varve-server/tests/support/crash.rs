use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use varve_client::{
    Address, Client, ClientConfig, Compression, ConsumerConfig, Error, FetchOptions, ProducerConfig,
};
use varve_proto::batch::{BatchBuilder, batches};
use varve_server::retention::{Policy, SegmentInfo, evaluate};

use super::Rng;
use super::e2e::connect;

pub const TOPICS: [(&str, bool); 4] = [("a", true), ("b", false), ("c", false), ("d", true)];

pub const RETENTION_BYTES: u64 = 32 << 10;

pub fn core_of(topic: &str) -> usize {
    TOPICS
        .iter()
        .position(|&(t, _)| t == topic)
        .expect("a test topic")
        % 2
}

pub fn policy(topic: &str) -> Policy {
    let retention = TOPICS.iter().any(|&(t, r)| t == topic && r);
    Policy {
        max_bytes: retention.then_some(RETENTION_BYTES),
        max_age: None,
    }
}

pub fn segment_base(name: &str) -> Option<u64> {
    name.strip_suffix(".log")?.parse().ok()
}

pub fn segments(files: &[(&str, &[u8])], block: u64, staged: u64) -> Vec<SegmentInfo> {
    let mut logs: Vec<(u64, &[u8])> = files
        .iter()
        .filter_map(|&(n, data)| Some((segment_base(n)?, data)))
        .collect();
    logs.sort_by_key(|&(base, _)| base);
    let last = logs.len().saturating_sub(1);
    logs.iter()
        .enumerate()
        .map(|(i, &(base, data))| {
            let bytes = if i < last {
                data.len() as u64
            } else {
                let written: usize = batches(data).map_while(Result::ok).map(|b| b.len()).sum();
                match written {
                    0 => staged,
                    n => (n as u64).next_multiple_of(block),
                }
            };
            SegmentInfo {
                base_offset: base,
                bytes,
                oldest_ts: None,
                newest_ts: None,
                closed: i < last,
            }
        })
        .collect()
}

pub fn retention_floor(topic: &str, segments: &[SegmentInfo]) -> Option<u64> {
    let first = segments.first()?.base_offset;
    Some(
        evaluate(segments, &policy(topic), 0)
            .drop_before
            .unwrap_or(first),
    )
}

pub fn commit_bytes(topic: &str, consumer: &str, offset: u64) -> Vec<u8> {
    let mut key = (topic.len() as u16).to_le_bytes().to_vec();
    key.extend_from_slice(topic.as_bytes());
    key.extend_from_slice(consumer.as_bytes());
    let value = offset.to_le_bytes();
    let mut b = BatchBuilder::new_control();
    b.push(0, Some(&key), Some(&value));
    let batch = b.finish(varve_proto::compression::Compression::None);
    let find = |needle: &[u8], from: usize| {
        batch[from..]
            .windows(needle.len())
            .position(|w| w == needle)
            .map(|i| from + i)
            .expect("the record holds its key and value")
    };
    let k = find(&key, 0);
    let v = find(&value, k + key.len());
    batch[k..v + value.len()].to_vec()
}

pub fn config_toml(
    data_dir: &Path,
    durability: &str,
    log_level: &str,
    uds_dir: Option<&Path>,
) -> String {
    let mut text = format!(
        r#"
        data_dir = "{data_dir}"
        durability = "{durability}"
        cores = 2
        log_level = "{log_level}"
        max_batch_bytes = "4KiB"
        memory_pool_bytes = "4MiB"
        offsets_segment_bytes = "8KiB"
        retention_check_interval = "5ms"
        memory_mode_max_bytes = "1MiB"
        [group_commit]
        interval = "1ms"
        [listen]
        tcp_base_port = 0
        "#,
        data_dir = data_dir.display()
    );
    if let Some(dir) = uds_dir {
        writeln!(text, "uds_dir = \"{}\"", dir.display()).unwrap();
    }
    for (name, retention) in TOPICS {
        text += &format!(
            "[[topic]]\nname = \"{name}\"\ncore = {}\nsegment_bytes = \"16KiB\"\n",
            core_of(name)
        );
        if retention {
            text += &format!("retention_bytes = {RETENTION_BYTES}\n");
        }
    }
    text
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ack {
    Record {
        topic: String,
        offset: u64,
        value: Vec<u8>,
    },
    Commit {
        topic: String,
        consumer: String,
        offset: u64,
    },
}

#[derive(Debug, Default)]
pub struct Ledger {
    pub records: BTreeMap<String, BTreeMap<u64, Vec<u8>>>,
    pub commits: BTreeMap<(String, String), u64>,
    pub acks: Vec<Ack>,
}

impl Ledger {
    pub fn add(&mut self, ack: Ack) {
        match &ack {
            Ack::Record {
                topic,
                offset,
                value,
            } => {
                let prev = self
                    .records
                    .entry(topic.clone())
                    .or_default()
                    .insert(*offset, value.clone());
                assert!(prev.is_none(), "offset {offset} of {topic} acked twice");
            }
            Ack::Commit {
                topic,
                consumer,
                offset,
            } => {
                let c = self
                    .commits
                    .entry((topic.clone(), consumer.clone()))
                    .or_default();
                *c = (*c).max(*offset);
            }
        }
        self.acks.push(ack);
    }

    pub fn acked_records(&self) -> usize {
        self.records.values().map(BTreeMap::len).sum()
    }

    pub fn to_text(&self) -> String {
        let mut s = String::new();
        for ack in &self.acks {
            match ack {
                Ack::Record {
                    topic,
                    offset,
                    value,
                } => {
                    write!(s, "r {topic} {offset} ").unwrap();
                    for b in value {
                        write!(s, "{b:02x}").unwrap();
                    }
                    s.push('\n');
                }
                Ack::Commit {
                    topic,
                    consumer,
                    offset,
                } => writeln!(s, "c {topic} {consumer} {offset}").unwrap(),
            }
        }
        s
    }

    pub fn from_text(text: &str, n: usize) -> Ledger {
        let mut ledger = Ledger::default();
        for line in text.lines().take(n) {
            let f: Vec<&str> = line.split(' ').collect();
            let num = |s: &str| s.parse::<u64>().expect("ledger offset");
            let ack = match f.as_slice() {
                ["r", topic, offset, hex] => Ack::Record {
                    topic: topic.to_string(),
                    offset: num(offset),
                    value: (0..hex.len())
                        .step_by(2)
                        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("ledger hex"))
                        .collect(),
                },
                ["c", topic, consumer, offset] => Ack::Commit {
                    topic: topic.to_string(),
                    consumer: consumer.to_string(),
                    offset: num(offset),
                },
                _ => panic!("bad ledger line {line:?}"),
            };
            ledger.add(ack);
        }
        ledger
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Load {
    pub id: u32,
    pub records: u32,
    pub seed: u64,
}

pub trait Watch {
    fn produced(&self, _topic: &str, _offset: u64, _value: &[u8]) {}

    fn committed(&self, _topic: &str, _consumer: &str, _offset: u64) {}

    fn acked(&self, _acks: u64, _ledger: &Ledger) {}
}

pub struct NoWatch;

impl Watch for NoWatch {}

struct Run {
    ledger: Rc<RefCell<Ledger>>,
    watch: Rc<dyn Watch>,
    acks: Cell<u64>,
    producers_done: Cell<usize>,
}

impl Run {
    fn ack(&self, ack: Ack) {
        self.ledger.borrow_mut().add(ack);
        self.acks.set(self.acks.get() + 1);
        self.watch.acked(self.acks.get(), &self.ledger.borrow());
    }
}

pub fn drive(
    addr: impl Into<Address>,
    ledger: &Rc<RefCell<Ledger>>,
    load: Load,
    watch: Rc<dyn Watch>,
) -> bool {
    let addr = addr.into();
    let run = Rc::new(Run {
        ledger: ledger.clone(),
        watch,
        acks: Cell::new(0),
        producers_done: Cell::new(0),
    });
    super::e2e::run(async move {
        let work = async {
            let Ok(client) = Client::connect(ClientConfig::new(addr.clone())).await else {
                return false;
            };
            let producer = client.producer(ProducerConfig {
                linger: Duration::from_millis(1),
                max_batch_bytes: 2048,
                max_request_bytes: 64 << 10,
                compression: Compression::None,
                ..ProducerConfig::default()
            });
            let mut tasks = Vec::new();
            for (i, (topic, _)) in TOPICS.iter().enumerate() {
                let rng = Rng::new(load.seed ^ ((i as u64 + 1) * 0x1000));
                tasks.push(monoio::spawn(produce(
                    run.clone(),
                    producer.clone(),
                    topic,
                    load,
                    rng,
                )));
                let Ok(c) = Client::connect(ClientConfig::new(addr.clone())).await else {
                    continue;
                };
                let rng = Rng::new(load.seed ^ ((i as u64 + 1) * 0x100_0000));
                tasks.push(monoio::spawn(consume(run.clone(), c, topic, rng)));
            }
            for t in tasks {
                t.await;
            }
            true
        };
        let deadline = Duration::from_secs(30);
        monoio::time::timeout(deadline, work)
            .await
            .unwrap_or_else(|_| panic!("round {} didn't finish within {deadline:?}", load.id))
    })
}

async fn produce(
    run: Rc<Run>,
    producer: varve_client::Producer,
    topic: &'static str,
    load: Load,
    mut rng: Rng,
) {
    let mut sent = 0;
    'outer: while sent < load.records {
        let burst = (1 + rng.below(40) as u32).min(load.records - sent);
        let mut pending = Vec::new();
        for _ in 0..burst {
            let mut value = format!("{topic}-r{}-{sent}-", load.id).into_bytes();
            let fill = rng.below(300) as usize;
            value.extend((0..fill).map(|_| b'a' + rng.below(26) as u8));
            sent += 1;
            match producer.send(topic, None, Some(&value)).await {
                Ok(d) => pending.push((value, d)),
                Err(_) => break 'outer,
            }
        }
        let mut failed = false;
        for (value, d) in pending {
            match d.await {
                Ok(offset) => {
                    run.watch.produced(topic, offset, &value);
                    run.ack(Ack::Record {
                        topic: topic.to_string(),
                        offset,
                        value,
                    });
                }
                Err(_) => failed = true,
            }
        }
        if failed {
            break;
        }
    }
    run.producers_done.set(run.producers_done.get() + 1);
}

async fn consume(run: Rc<Run>, client: Client, topic: &'static str, mut rng: Rng) {
    let name = format!("{topic}-reader");
    let config = ConsumerConfig {
        max_wait: Duration::from_millis(5),
        max_bytes: 16 << 10,
        ..ConsumerConfig::default()
    };
    let Ok(mut consumer) = client.consumer(topic, &name, config).await else {
        return;
    };
    let commit = |offset| {
        run.watch.committed(topic, &name, offset);
        Ack::Commit {
            topic: topic.to_string(),
            consumer: name.clone(),
            offset,
        }
    };
    let mut last_commit = consumer.position();
    let mut errors = 0;
    while run.producers_done.get() < TOPICS.len() && errors < 3 {
        let staged = consumer.staged_commit();
        match consumer.poll().await {
            Ok(_) => {
                if let Some(c) = staged {
                    run.ack(commit(c));
                }
            }
            Err(Error::OffsetOutOfRange { log_start }) => {
                consumer.seek(log_start);
                continue;
            }
            Err(_) => {
                errors += 1;
                continue;
            }
        }
        let position = consumer.position();
        if position > last_commit && rng.chance(1, 2) {
            last_commit = position;
            consumer.commit(position);
            if rng.chance(1, 4) {
                match consumer.commit_now().await {
                    Ok(()) => run.ack(commit(position)),
                    Err(_) => errors += 1,
                }
            }
        }
    }
}

pub fn verify(
    addr: impl Into<Address>,
    ledger: &Ledger,
    dropped: &dyn Fn(&str, u64) -> Result<(), String>,
    context: &str,
) {
    let addr = addr.into();
    super::e2e::run(async {
        let client = connect(addr).await;
        for (topic, retention) in TOPICS {
            let o = client
                .list_offsets("verifier", &[topic])
                .await
                .pop()
                .unwrap()
                .unwrap_or_else(|e| panic!("{context}: list_offsets {topic}: {e}"));
            if !retention {
                assert_eq!(o.log_start, 0, "{context}: {topic} lost its log start");
            }
            let mut found = BTreeMap::new();
            let mut start = o.log_start;
            let mut next = start;
            while next < o.end {
                let f = match client
                    .fetch(&FetchOptions::new(topic, "verifier", next))
                    .await
                {
                    Ok(f) => f,
                    Err(Error::OffsetOutOfRange { log_start }) if retention && log_start > next => {
                        start = log_start;
                        next = log_start;
                        continue;
                    }
                    Err(e) => panic!("{context}: fetch {topic}@{next}: {e}"),
                };
                assert!(!f.is_empty(), "{context}: {topic} has nothing at {next}");
                for r in f.records().expect("records decode") {
                    assert_eq!(r.offset, next, "{context}: {topic} offsets not contiguous");
                    found.insert(r.offset, r.value.unwrap_or_default());
                    next += 1;
                }
            }
            assert_eq!(next, o.end, "{context}: {topic} reads past its end");
            let acked = ledger.records.get(topic).cloned().unwrap_or_default();
            for (&offset, _) in acked.range(..start) {
                if let Err(why) = dropped(topic, offset) {
                    panic!(
                        "{context}: acked {topic}@{offset} is lost below the log start {start}: {why}"
                    );
                }
            }
            for (offset, value) in acked.range(start..) {
                match found.get(offset) {
                    Some(v) if v == value => {}
                    Some(v) => panic!(
                        "{context}: {topic}@{offset} holds {:?}, acked {:?}",
                        String::from_utf8_lossy(v),
                        String::from_utf8_lossy(value)
                    ),
                    None => panic!(
                        "{context}: acked {topic}@{offset} is lost (log {start}..{})",
                        o.end
                    ),
                }
            }
        }
        for ((topic, consumer), &acked) in &ledger.commits {
            let o = client
                .list_offsets(consumer, &[topic])
                .await
                .pop()
                .unwrap()
                .unwrap_or_else(|e| panic!("{context}: list_offsets {topic}: {e}"));
            let committed = o.committed.unwrap_or(0);
            assert!(
                committed >= acked,
                "{context}: {consumer} of {topic} committed {committed}, acked {acked}"
            );
            assert!(
                committed <= o.end,
                "{context}: {consumer} of {topic} committed {committed} past the end {}",
                o.end
            );
        }
    });
}

pub fn verify_empty(addr: impl Into<Address>, consumers: &[String], context: &str) {
    let addr = addr.into();
    super::e2e::run(async {
        let client = connect(addr).await;
        for (topic, _) in TOPICS {
            for name in consumers.iter().map(String::as_str).chain(["verifier"]) {
                let o = client
                    .list_offsets(name, &[topic])
                    .await
                    .pop()
                    .unwrap()
                    .unwrap_or_else(|e| panic!("{context}: list_offsets {topic}: {e}"));
                assert_eq!(
                    (o.log_start, o.end, o.committed),
                    (0, 0, None),
                    "{context}: {topic} isn't empty after a restart"
                );
            }
        }
    });
}

pub fn consumers(ledger: &Ledger) -> Vec<String> {
    ledger.commits.keys().map(|(_, c)| c.clone()).collect()
}
