mod support;

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::Write as _;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use support::Rng;
use support::crash::segment_base;
use support::e2e::run;
use support::varved::{Varved, log_tail};
use varve_client::{
    Client, ClientConfig, ConsumerConfig, Error, FetchOptions, Producer, ProducerConfig,
};
use varve_proto::batch::{Batch, BatchHeader, HEADER_LEN};
use varve_server::retention::{Policy, SegmentInfo, evaluate};

const MIB: u64 = 1 << 20;
const BLOCK: u64 = 4096;
const CORES: u16 = 2;
const SEGMENT_BYTES: u64 = MIB;
const OFFSETS_SEGMENT_BYTES: u64 = 64 << 10;
const MAX_BATCH_BYTES: usize = 16 << 10;
const RETENTION_CHECK: Duration = Duration::from_secs(1);
const LINGER: Duration = Duration::from_millis(5);
const MAX_FILL: u64 = 300;
const MAX_RECORD_BYTES: u64 = 400;

struct Spec {
    name: &'static str,
    core: u16,
    share: u32,
    retention_bytes: Option<u64>,
    retention_age: Option<Duration>,
    laggard: bool,
}

const TOPICS: [Spec; 4] = [
    Spec {
        name: "hot",
        core: 0,
        share: 45,
        retention_bytes: Some(4 * MIB),
        retention_age: None,
        laggard: true,
    },
    Spec {
        name: "warm",
        core: 1,
        share: 45,
        retention_bytes: Some(4 * MIB),
        retention_age: Some(Duration::from_secs(120)),
        laggard: false,
    },
    Spec {
        name: "slow",
        core: 0,
        share: 8,
        retention_bytes: None,
        retention_age: Some(Duration::from_secs(30)),
        laggard: false,
    },
    Spec {
        name: "trickle",
        core: 1,
        share: 2,
        retention_bytes: Some(2 * MIB),
        retention_age: Some(Duration::from_secs(20)),
        laggard: false,
    },
];

fn spec(topic: &str) -> &'static Spec {
    TOPICS
        .iter()
        .find(|s| s.name == topic)
        .expect("a soak topic")
}

fn policy(s: &Spec) -> Policy {
    Policy {
        max_bytes: s.retention_bytes,
        max_age: s.retention_age,
    }
}

fn config_toml(data: &Path, mode: &str, sock: &Path) -> String {
    let mut t = format!(
        r#"data_dir = "{data}"
durability = "{mode}"
cores = {CORES}
log_level = "info"
max_batch_bytes = "{MAX_BATCH_BYTES}"
memory_pool_bytes = "16MiB"
offsets_segment_bytes = "{OFFSETS_SEGMENT_BYTES}"
retention_check_interval = "{check}ms"
memory_mode_max_bytes = "64MiB"
[listen]
tcp_base_port = 0
uds_dir = "{sock}"
"#,
        data = data.display(),
        sock = sock.display(),
        check = RETENTION_CHECK.as_millis(),
    );
    for s in &TOPICS {
        writeln!(
            t,
            "[[topic]]\nname = \"{}\"\ncore = {}\nsegment_bytes = {SEGMENT_BYTES}",
            s.name, s.core
        )
        .unwrap();
        if let Some(b) = s.retention_bytes {
            writeln!(t, "retention_bytes = {b}").unwrap();
        }
        if let Some(a) = s.retention_age {
            writeln!(t, "retention_age = \"{}s\"", a.as_secs()).unwrap();
        }
    }
    t
}

fn disk_bound(rate: f64) -> u64 {
    let mut total = 2 * MIB + u64::from(CORES) * 4 * OFFSETS_SEGMENT_BYTES;
    for s in &TOPICS {
        let records = rate * f64::from(s.share) / 100.0;
        let flushes = records.min(1.0 / LINGER.as_secs_f64());
        let ingest = records * MAX_RECORD_BYTES as f64 + flushes * BLOCK as f64;
        let check = RETENTION_CHECK.as_secs_f64();
        let by_size = s
            .retention_bytes
            .map(|b| b + SEGMENT_BYTES + (ingest * check) as u64);
        let by_age = s
            .retention_age
            .map(|a| (ingest * (a.as_secs_f64() + 2.0 * check)) as u64 + SEGMENT_BYTES);
        let retained = match (by_size, by_age) {
            (Some(a), Some(b)) => a.min(b),
            (a, b) => a.or(b).expect("every soak topic has retention"),
        };
        total += retained + SEGMENT_BYTES;
    }
    total
}

const RSS_SLOPE_LIMIT: f64 = 8.0 * MIB as f64;
const FD_SLOPE_LIMIT: f64 = 30.0;
const STAGING_HELD_CHUNKS: u64 = 2 * TOPICS.len() as u64 + 1;
const STAGING_HELD_SAMPLES: usize = 5;

#[derive(Debug, Clone)]
struct Settings {
    duration: Duration,
    mode: String,
    rate: f64,
    kill_every: Duration,
    sample_every: Duration,
    warmup: Duration,
    seed: u64,
    work: PathBuf,
}

impl Settings {
    fn from_env() -> Settings {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let dur = |k: &str| {
            var(k).map(|v| parse_duration(&v).unwrap_or_else(|| panic!("{k}={v}: not a duration")))
        };
        let duration = dur("SOAK_FOR").unwrap_or(Duration::from_secs(180));
        let mode = var("SOAK_MODE").unwrap_or_else(|| "group_commit".into());
        assert!(
            ["memory", "group_commit", "fsync"].contains(&mode.as_str()),
            "SOAK_MODE={mode}: not a durability mode"
        );
        let rate = var("SOAK_RATE").map_or(2000.0, |v| v.parse().expect("SOAK_RATE"));
        let kill_every = dur("SOAK_KILL_EVERY").unwrap_or_else(|| {
            (duration / 6).clamp(Duration::from_secs(15), Duration::from_secs(600))
        });
        let sample_every = dur("SOAK_SAMPLE_EVERY").unwrap_or_else(|| {
            (duration / 120).clamp(Duration::from_secs(2), Duration::from_secs(60))
        });
        let warmup = dur("SOAK_WARMUP").unwrap_or(Duration::from_secs(120));
        let seed = var("SOAK_SEED").map_or_else(
            || {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs()
            },
            |v| v.parse().expect("SOAK_SEED"),
        );
        let work = var("SOAK_DIR").map_or_else(
            || {
                PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
                    .join("soak")
                    .join(&mode)
            },
            PathBuf::from,
        );
        Settings {
            duration,
            mode,
            rate,
            kill_every,
            sample_every,
            warmup,
            seed,
            work,
        }
    }

    fn durable(&self) -> bool {
        self.mode != "memory"
    }
}

fn parse_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    let (num, unit) = s.split_at(s.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(s.len()));
    let n: f64 = num.trim().parse().ok()?;
    let secs = match unit {
        "ms" => n / 1000.0,
        "" | "s" => n,
        "m" => n * 60.0,
        "h" => n * 3600.0,
        _ => return None,
    };
    Some(Duration::from_secs_f64(secs))
}

#[derive(Debug, Default)]
struct Ledger {
    records: BTreeMap<String, BTreeMap<u64, u64>>,
    commits: BTreeMap<(String, String), u64>,
}

#[derive(Debug, Default)]
struct Shared {
    ledger: Mutex<Ledger>,
    latencies: Mutex<Vec<u32>>,
    failures: Mutex<Vec<String>>,
    acked_total: AtomicU64,
}

impl Shared {
    fn fail(&self, what: String) {
        eprintln!("soak: FAILURE: {what}");
        self.failures.lock().unwrap().push(what);
    }

    fn failed(&self) -> bool {
        !self.failures.lock().unwrap().is_empty()
    }
}

fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, &b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

#[derive(Debug, Default, Clone)]
struct ConsumerReport {
    resumed_at: Option<u64>,
    commits: u64,
    out_of_range: u64,
    error: Option<String>,
}

#[derive(Debug, Default)]
struct LoadReport {
    acked: BTreeMap<&'static str, u64>,
    consumers: BTreeMap<String, ConsumerReport>,
    producer_errors: BTreeMap<&'static str, String>,
    ran_for: Duration,
}

struct Load {
    addr: PathBuf,
    shared: Arc<Shared>,
    stop: Arc<AtomicBool>,
    epoch: u32,
    rate: f64,
    seed: u64,
}

fn client_config(addr: &Path) -> ClientConfig {
    ClientConfig {
        retries: 0,
        ..ClientConfig::new(addr.to_path_buf())
    }
}

fn spawn_load(load: Load) -> JoinHandle<LoadReport> {
    std::thread::spawn(move || {
        let started = Instant::now();
        let report = Rc::new(RefCell::new(LoadReport::default()));
        let load = Rc::new(load);
        run({
            let report = report.clone();
            async move {
                let Ok(client) = Client::connect(client_config(&load.addr)).await else {
                    return;
                };
                let producer = client.producer(ProducerConfig {
                    linger: LINGER,
                    max_batch_bytes: MAX_BATCH_BYTES - 1024,
                    max_request_bytes: 256 << 10,
                    ..ProducerConfig::default()
                });
                let mut tasks = Vec::new();
                for (i, s) in TOPICS.iter().enumerate() {
                    let rng = Rng::new(load.seed ^ ((i as u64 + 1) << 20));
                    tasks.push(monoio::spawn(produce(
                        load.clone(),
                        report.clone(),
                        producer.clone(),
                        s,
                        rng,
                    )));
                    let mut names = vec![(format!("{}-reader", s.name), false)];
                    if s.laggard {
                        names.push((format!("{}-laggard", s.name), true));
                    }
                    for (n, (name, lag)) in names.into_iter().enumerate() {
                        let rng = Rng::new(load.seed ^ ((i as u64 + 1) << 40) ^ n as u64);
                        tasks.push(monoio::spawn(consume(
                            load.clone(),
                            report.clone(),
                            s.name,
                            name,
                            lag,
                            rng,
                        )));
                    }
                }
                for t in tasks {
                    t.await;
                }
                drop(producer);
                client.close().await;
            }
        });
        let mut r = std::mem::take(&mut *report.borrow_mut());
        r.ran_for = started.elapsed();
        r
    })
}

fn value(topic: &str, epoch: u32, seq: u64, rng: &mut Rng) -> Vec<u8> {
    let mut v = format!("{topic}-{epoch}-{seq}-").into_bytes();
    let fill = rng.below(MAX_FILL) as usize;
    v.extend((0..fill).map(|_| b'a' + rng.below(26) as u8));
    v
}

async fn produce(
    load: Rc<Load>,
    report: Rc<RefCell<LoadReport>>,
    producer: Producer,
    s: &'static Spec,
    mut rng: Rng,
) {
    let per_sec = load.rate * f64::from(s.share) / 100.0;
    let start = Instant::now();
    let failed: Rc<RefCell<Option<String>>> = Rc::default();
    let in_flight = Rc::new(Cell::new(0usize));
    let mut sent = 0u64;
    let mut seq = 0u64;
    'run: while !load.stop.load(Ordering::Relaxed) && failed.borrow().is_none() {
        let due = (start.elapsed().as_secs_f64() * per_sec) as u64;
        sent = sent.max(due.saturating_sub(per_sec.ceil() as u64));
        while sent < due {
            let v = value(s.name, load.epoch, seq, &mut rng);
            seq += 1;
            sent += 1;
            let hash = fnv(&v);
            let t0 = Instant::now();
            match producer.send(s.name, None, Some(&v)).await {
                Ok(d) => {
                    in_flight.set(in_flight.get() + 1);
                    let (load, report, failed, in_flight) = (
                        load.clone(),
                        report.clone(),
                        failed.clone(),
                        in_flight.clone(),
                    );
                    monoio::spawn(async move {
                        match d.await {
                            Ok(offset) => {
                                let us = t0.elapsed().as_micros().min(u32::MAX as u128) as u32;
                                acked_record(&load, s.name, offset, hash, us);
                                *report.borrow_mut().acked.entry(s.name).or_default() += 1;
                            }
                            Err(e) => {
                                failed
                                    .borrow_mut()
                                    .get_or_insert_with(|| format!("ack: {e}"));
                            }
                        }
                        in_flight.set(in_flight.get() - 1);
                    });
                }
                Err(e) => {
                    failed
                        .borrow_mut()
                        .get_or_insert_with(|| format!("send: {e}"));
                    break 'run;
                }
            }
        }
        monoio::time::sleep(Duration::from_millis(10)).await;
    }
    producer.flush().await;
    let deadline = Instant::now() + Duration::from_secs(40);
    while in_flight.get() > 0 && Instant::now() < deadline {
        monoio::time::sleep(Duration::from_millis(10)).await;
    }
    if let Some(e) = failed.borrow().clone() {
        report.borrow_mut().producer_errors.insert(s.name, e);
    }
}

fn acked_record(load: &Load, topic: &str, offset: u64, hash: u64, us: u32) {
    let prev = load
        .shared
        .ledger
        .lock()
        .unwrap()
        .records
        .entry(topic.to_string())
        .or_default()
        .insert(offset, hash);
    if prev.is_some() {
        load.shared.fail(format!("{topic}@{offset} acked twice"));
    }
    load.shared.latencies.lock().unwrap().push(us);
    load.shared.acked_total.fetch_add(1, Ordering::Relaxed);
}

fn acked_commit(load: &Load, topic: &str, consumer: &str, offset: u64) {
    let mut l = load.shared.ledger.lock().unwrap();
    let c = l
        .commits
        .entry((topic.to_string(), consumer.to_string()))
        .or_default();
    *c = (*c).max(offset);
}

async fn consume(
    load: Rc<Load>,
    report: Rc<RefCell<LoadReport>>,
    topic: &'static str,
    name: String,
    laggard: bool,
    mut rng: Rng,
) {
    let mut r = ConsumerReport::default();
    let result = async {
        let client = Client::connect(client_config(&load.addr)).await?;
        let config = ConsumerConfig {
            max_wait: Duration::from_millis(100),
            max_bytes: if laggard { 16 << 10 } else { 256 << 10 },
            ..ConsumerConfig::default()
        };
        let mut consumer = client.consumer(topic, &name, config).await?;
        let resumed = consumer.position();
        r.resumed_at = Some(resumed);
        let acked = load
            .shared
            .ledger
            .lock()
            .unwrap()
            .commits
            .get(&(topic.to_string(), name.clone()))
            .copied();
        if let Some(acked) = acked.filter(|&a| resumed < a) {
            load.shared.fail(format!(
                "{name} of {topic} resumed at {resumed}, below its acked commit {acked}"
            ));
        }
        let mut last_commit = Instant::now();
        while !load.stop.load(Ordering::Relaxed) {
            let staged = consumer.staged_commit();
            let from = consumer.position();
            let f = match consumer.poll().await {
                Ok(f) => f,
                Err(Error::OffsetOutOfRange { log_start }) => {
                    r.out_of_range += 1;
                    consumer.seek(log_start);
                    continue;
                }
                Err(e) => return Err(e),
            };
            if let Some(c) = staged {
                acked_commit(&load, topic, &name, c);
                r.commits += 1;
            }
            check_read(&load, topic, &name, from, &f.records()?);
            if laggard {
                monoio::time::sleep(Duration::from_millis(100)).await;
            }
            let position = consumer.position();
            if position > from && (laggard || last_commit.elapsed() >= Duration::from_millis(500)) {
                last_commit = Instant::now();
                consumer.commit(position);
                if rng.chance(1, 4) {
                    consumer.commit_now().await?;
                    acked_commit(&load, topic, &name, position);
                    r.commits += 1;
                }
            }
        }
        Ok::<(), Error>(())
    }
    .await;
    if let Err(e) = result {
        r.error = Some(e.to_string());
    }
    report.borrow_mut().consumers.insert(name, r);
}

fn check_read(
    load: &Load,
    topic: &str,
    name: &str,
    from: u64,
    records: &[varve_client::OwnedRecord],
) {
    let ledger = load.shared.ledger.lock().unwrap();
    let acked = ledger.records.get(topic);
    for (i, rec) in records.iter().enumerate() {
        if rec.offset != from + i as u64 {
            drop(ledger);
            load.shared.fail(format!(
                "{name} of {topic} read offset {} after {}, expected {}",
                rec.offset,
                from,
                from + i as u64
            ));
            return;
        }
        let got = fnv(rec.value.as_deref().unwrap_or_default());
        if let Some(&want) = acked.and_then(|a| a.get(&rec.offset))
            && got != want
        {
            drop(ledger);
            load.shared.fail(format!(
                "{name} of {topic} read {topic}@{} with a value other than the one acked",
                rec.offset
            ));
            return;
        }
    }
}

struct Scanned {
    base: u64,
    file_bytes: u64,
    written: u64,
    oldest_ts: Option<i64>,
    newest_ts: Option<i64>,
}

fn scan(base: u64, data: &[u8]) -> Scanned {
    let (mut pos, mut end, mut next) = (0usize, 0usize, base);
    let (mut oldest, mut newest) = (None, None);
    let block = BLOCK as usize;
    while pos + HEADER_LEN <= data.len() {
        let to_boundary = block - pos % block;
        if to_boundary < HEADER_LEN && to_boundary != block {
            pos += to_boundary;
            continue;
        }
        let Ok(h) = BatchHeader::read(&data[pos..]) else {
            break;
        };
        if h.batch_len == 0 {
            break;
        }
        let Ok(b) = Batch::parse(&data[pos..]) else {
            break;
        };
        if !b.is_padding() {
            if h.base_offset != next {
                break;
            }
            next = b.next_offset();
            oldest.get_or_insert(h.append_ts);
            newest = Some(h.append_ts);
        }
        pos += b.len();
        end = pos;
    }
    Scanned {
        base,
        file_bytes: data.len() as u64,
        written: (end as u64).next_multiple_of(BLOCK),
        oldest_ts: oldest,
        newest_ts: newest,
    }
}

struct LeftOnDisk(BTreeMap<&'static str, Vec<Scanned>>);

struct Floor {
    first: u64,
    floor: u64,
}

impl LeftOnDisk {
    fn of(data: &Path) -> LeftOnDisk {
        let mut topics = BTreeMap::new();
        for s in &TOPICS {
            let Ok(entries) = std::fs::read_dir(data.join("topics").join(s.name)) else {
                continue;
            };
            let mut segs: Vec<Scanned> = entries
                .filter_map(|e| {
                    let e = e.ok()?;
                    let base = segment_base(e.file_name().to_str()?)?;
                    Some(scan(base, &std::fs::read(e.path()).ok()?))
                })
                .collect();
            segs.sort_by_key(|s| s.base);
            topics.insert(s.name, segs);
        }
        LeftOnDisk(topics)
    }

    fn floor(&self, topic: &str, now: i64) -> Floor {
        let segs = self.0.get(topic).map(Vec::as_slice).unwrap_or_default();
        let Some(first) = segs.first() else {
            return Floor { first: 0, floor: 0 };
        };
        let last = segs.len() - 1;
        let info = |i: usize, s: &Scanned, closed: bool| SegmentInfo {
            base_offset: s.base,
            bytes: if i < last { s.file_bytes } else { s.written },
            oldest_ts: s.oldest_ts,
            newest_ts: s.newest_ts,
            closed,
        };
        let real: Vec<SegmentInfo> = segs
            .iter()
            .enumerate()
            .map(|(i, s)| info(i, s, i < last))
            .collect();
        let p = policy(spec(topic));
        let by_size = evaluate(
            &real,
            &Policy {
                max_bytes: p.max_bytes,
                max_age: None,
            },
            now,
        )
        .drop_before
        .unwrap_or(first.base);
        let mut aged: Vec<SegmentInfo> = segs
            .iter()
            .enumerate()
            .map(|(i, s)| info(i, s, true))
            .collect();
        let end = u64::MAX;
        aged.push(SegmentInfo {
            base_offset: end,
            bytes: 0,
            oldest_ts: None,
            newest_ts: None,
            closed: false,
        });
        let by_age = evaluate(
            &aged,
            &Policy {
                max_bytes: None,
                max_age: p.max_age,
            },
            now,
        )
        .drop_before
        .unwrap_or(first.base);
        Floor {
            first: first.base,
            floor: by_size.max(by_age),
        }
    }
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}

fn verify(addr: &Path, ledger: &Mutex<Ledger>, left: &LeftOnDisk) -> Vec<String> {
    let mut failures = Vec::new();
    let ledger = &mut *ledger.lock().unwrap();
    run(async {
        let client = match Client::connect(client_config(addr)).await {
            Ok(c) => c,
            Err(e) => {
                failures.push(format!("verify: connecting: {e}"));
                return;
            }
        };
        for s in &TOPICS {
            let topic = s.name;
            let o = match client
                .list_offsets("soak-verifier", &[topic])
                .await
                .pop()
                .unwrap()
            {
                Ok(o) => o,
                Err(e) => {
                    failures.push(format!("list_offsets {topic}: {e}"));
                    continue;
                }
            };
            let mut found = BTreeMap::new();
            let (mut start, mut next) = (o.log_start, o.log_start);
            'read: while next < o.end {
                let f = match client
                    .fetch(&FetchOptions::new(topic, "soak-verifier", next))
                    .await
                {
                    Ok(f) => f,
                    Err(Error::OffsetOutOfRange { log_start }) if log_start > next => {
                        (start, next) = (log_start, log_start);
                        continue;
                    }
                    Err(e) => {
                        failures.push(format!("fetch {topic}@{next}: {e}"));
                        break;
                    }
                };
                let records = match f.records() {
                    Ok(r) if !r.is_empty() => r,
                    Ok(_) => {
                        failures.push(format!("{topic} has nothing at {next} (end {})", o.end));
                        break;
                    }
                    Err(e) => {
                        failures.push(format!("{topic}@{next}: {e}"));
                        break;
                    }
                };
                for r in records {
                    if r.offset != next {
                        failures.push(format!("{topic}: offset {} where {next} was due", r.offset));
                        break 'read;
                    }
                    found.insert(r.offset, fnv(r.value.as_deref().unwrap_or_default()));
                    next += 1;
                }
            }
            let acked = ledger.records.entry(topic.to_string()).or_default();
            let Floor { first, floor } = left.floor(topic, now_micros() + 1_000_000);
            let lost_below: Vec<u64> = acked
                .range(..start)
                .map(|(&o, _)| o)
                .filter(|&o| o >= first && o >= floor)
                .collect();
            if let (Some(lo), Some(hi)) = (lost_below.first(), lost_below.last()) {
                failures.push(format!(
                    "{topic}: {} acked records ({lo}..={hi}) are lost below the log start {start}: \
                     the dead server left segments from {first} on, and retention may drop only below {floor}",
                    lost_below.len()
                ));
            }
            let mut lost = Vec::new();
            for (offset, hash) in acked.range(start..) {
                match found.get(offset) {
                    Some(h) if h == hash => {}
                    Some(_) => {
                        failures.push(format!("{topic}@{offset} holds another value than acked"))
                    }
                    None => lost.push(*offset),
                }
            }
            if let (Some(lo), Some(hi)) = (lost.first(), lost.last()) {
                failures.push(format!(
                    "{topic}: {} acked records ({lo}..={hi}) are lost (log {start}..{})",
                    lost.len(),
                    o.end
                ));
            }
            *acked = acked.split_off(&start);
        }
        for ((topic, consumer), &acked) in &ledger.commits {
            match client.list_offsets(consumer, &[topic]).await.pop().unwrap() {
                Ok(o) => {
                    let committed = o.committed.unwrap_or(0);
                    if committed < acked {
                        failures.push(format!(
                            "{consumer} of {topic} committed {committed}, acked {acked}"
                        ));
                    }
                    if committed > o.end {
                        failures.push(format!(
                            "{consumer} of {topic} committed {committed} past the end {}",
                            o.end
                        ));
                    }
                }
                Err(e) => failures.push(format!("list_offsets {consumer} of {topic}: {e}")),
            }
        }
        client.close().await;
    });
    failures
}

fn verify_empty(addr: &Path, consumers: &[String]) -> Vec<String> {
    let mut failures = Vec::new();
    run(async {
        let client = match Client::connect(client_config(addr)).await {
            Ok(c) => c,
            Err(e) => {
                failures.push(format!("verify: connecting: {e}"));
                return;
            }
        };
        for s in &TOPICS {
            for name in consumers
                .iter()
                .map(String::as_str)
                .chain(["soak-verifier"])
            {
                match client.list_offsets(name, &[s.name]).await.pop().unwrap() {
                    Ok(o) if (o.log_start, o.end, o.committed) == (0, 0, None) => {}
                    Ok(o) => failures.push(format!(
                        "{} isn't empty after a restart: {}..{}, {name} committed {:?}",
                        s.name, o.log_start, o.end, o.committed
                    )),
                    Err(e) => failures.push(format!("list_offsets {}: {e}", s.name)),
                }
            }
        }
        client.close().await;
    });
    failures
}

fn check_report(r: &LoadReport) -> Vec<String> {
    let mut failures = Vec::new();
    if r.ran_for < Duration::from_secs(20) {
        return failures;
    }
    for s in &TOPICS {
        if r.acked.get(s.name).copied().unwrap_or(0) == 0 {
            failures.push(format!(
                "nothing acked on {} in {:?}: {}",
                s.name,
                r.ran_for,
                r.producer_errors
                    .get(s.name)
                    .map_or("no error", String::as_str)
            ));
        }
    }
    for (name, c) in &r.consumers {
        if c.commits == 0 {
            failures.push(format!(
                "{name} committed nothing in {:?} (resumed at {:?}, error {:?})",
                r.ran_for, c.resumed_at, c.error
            ));
        }
    }
    failures
}

#[derive(Debug, Clone, Default)]
struct Sample {
    elapsed: f64,
    incarnation: u32,
    pid: u32,
    uptime: f64,
    rss_kib: u64,
    fds: u64,
    deleted_fds: u64,
    disk: u64,
    acked: u64,
    rate: f64,
    p50_us: u32,
    p99_us: u32,
    max_us: u32,
    stats: Option<StatsSample>,
}

#[derive(Debug, Clone, Default)]
struct StatsSample {
    produce_records: u64,
    fsyncs: u64,
    backpressure_waits: u64,
    staging_full: u64,
    staging_used: u64,
    cache_tail: u64,
    cache_catch_up: u64,
    segments_deleted: u64,
    age_rolls: u64,
    max_lag: u64,
}

const CSV_HEADER: &str = "elapsed_s,incarnation,pid,uptime_s,rss_kib,fds,deleted_fds,disk_bytes,\
acked,acked_per_s,ack_p50_us,ack_p99_us,ack_max_us,produce_records,fsyncs,\
backpressure_waits,pool_staging_full,pool_staging_used,pool_cache_tail,\
pool_cache_catch_up,retention_segments_deleted,retention_age_rolls,max_consumer_lag";

impl Sample {
    fn csv(&self) -> String {
        let mut s = format!(
            "{:.1},{},{},{:.1},{},{},{},{},{},{:.1},{},{},{}",
            self.elapsed,
            self.incarnation,
            self.pid,
            self.uptime,
            self.rss_kib,
            self.fds,
            self.deleted_fds,
            self.disk,
            self.acked,
            self.rate,
            self.p50_us,
            self.p99_us,
            self.max_us
        );
        match &self.stats {
            Some(t) => write!(
                s,
                ",{},{},{},{},{},{},{},{},{},{}",
                t.produce_records,
                t.fsyncs,
                t.backpressure_waits,
                t.staging_full,
                t.staging_used,
                t.cache_tail,
                t.cache_catch_up,
                t.segments_deleted,
                t.age_rolls,
                t.max_lag
            )
            .unwrap(),
            None => s += ",,,,,,,,,,",
        }
        s
    }
}

fn proc_rss_kib(pid: u32) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap_or_default()
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
        .unwrap_or(0)
}

fn proc_fds(pid: u32) -> (u64, u64) {
    let Ok(dir) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
        return (0, 0);
    };
    let (mut open, mut deleted) = (0, 0);
    for e in dir.filter_map(Result::ok) {
        open += 1;
        if std::fs::read_link(e.path()).is_ok_and(|l| l.to_string_lossy().ends_with(" (deleted)")) {
            deleted += 1;
        }
    }
    (open, deleted)
}

fn alive(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .and_then(|st| st.rsplit_once(") ").map(|(_, rest)| !rest.starts_with('Z')))
        .unwrap_or(false)
}

fn disk_use(dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    entries
        .filter_map(Result::ok)
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => disk_use(&e.path()),
            Ok(m) => m.blocks() * 512,
            Err(_) => 0,
        })
        .sum()
}

fn poll_server(addr: &Path) -> Option<(StatsSample, Vec<(String, u64)>)> {
    run(async {
        let client = Client::connect(client_config(addr)).await.ok()?;
        let polled = poll(&client).await;
        client.close().await;
        polled
    })
}

async fn poll(client: &Client) -> Option<(StatsSample, Vec<(String, u64)>)> {
    let mut t = StatsSample::default();
    for core in 0..CORES {
        let st = client.stats(core).await.ok()?;
        let sum = |name: &str| {
            st.counters
                .iter()
                .filter(|c| c.0 == name)
                .map(|c| c.2)
                .sum::<u64>()
        };
        t.produce_records += sum("produce_records");
        t.fsyncs += sum("fsyncs");
        t.backpressure_waits += sum("backpressure_waits");
        t.staging_full += sum("pool_staging_full");
        t.staging_used += sum("pool_staging_used");
        t.cache_tail += sum("pool_cache_tail");
        t.cache_catch_up += sum("pool_cache_catch_up");
        t.segments_deleted += sum("retention_segments_deleted");
        t.age_rolls += sum("retention_age_rolls");
        t.max_lag = st
            .counters
            .iter()
            .filter(|c| c.0 == "consumer_lag")
            .map(|c| c.2)
            .fold(t.max_lag, u64::max);
    }
    let names: Vec<&str> = TOPICS.iter().map(|s| s.name).collect();
    let mut starts = Vec::new();
    for (name, o) in names
        .iter()
        .zip(client.list_offsets("soak-monitor", &names).await)
    {
        starts.push((name.to_string(), o.ok()?.log_start));
    }
    Some((t, starts))
}

fn percentile(sorted: &[u32], p: f64) -> u32 {
    if sorted.is_empty() {
        return 0;
    }
    sorted[((sorted.len() - 1) as f64 * p).round() as usize]
}

#[derive(Debug, Clone, Copy)]
struct Slope {
    per_hour: f64,
    se: f64,
}

impl Slope {
    fn lower(self) -> f64 {
        self.per_hour - 2.0 * self.se
    }
}

fn pooled_slope<'a>(groups: impl Iterator<Item = &'a [(f64, f64)]> + Clone) -> Option<Slope> {
    let centered = |g: &'a [(f64, f64)]| {
        let mx = g.iter().map(|p| p.0).sum::<f64>() / g.len() as f64;
        let my = g.iter().map(|p| p.1).sum::<f64>() / g.len() as f64;
        g.iter().map(move |&(x, y)| (x - mx, y - my))
    };
    let groups = groups.filter(|g| g.len() >= 2);
    let (mut sxy, mut sxx, mut n) = (0.0, 0.0, 0usize);
    for (x, y) in groups.clone().flat_map(centered) {
        sxy += x * y;
        sxx += x * x;
        n += 1;
    }
    let df = n.checked_sub(groups.clone().count() + 1)?;
    if n < 6 || df == 0 || sxx <= 0.0 {
        return None;
    }
    let b = sxy / sxx;
    let residuals: f64 = groups
        .flat_map(centered)
        .map(|(x, y)| (y - b * x).powi(2))
        .sum();
    Some(Slope {
        per_hour: b * 3600.0,
        se: (residuals / df as f64 / sxx).sqrt() * 3600.0,
    })
}

fn steady_growth(
    name: &str,
    groups: &[Vec<(f64, f64)>],
    limit: f64,
    unit: (f64, &str),
) -> (String, Option<String>) {
    let half = |second: bool| {
        pooled_slope(groups.iter().map(move |g| {
            let (a, b) = g.split_at(g.len() / 2);
            if second { b } else { a }
        }))
    };
    let (scale, unit) = unit;
    match (half(false), half(true)) {
        (Some(a), Some(b)) => {
            let show = |s: Slope| format!("{:+.2} ± {:.2}", s.per_hour / scale, s.se / scale);
            let line = format!(
                "{name} slope within incarnations, first/second half: {} / {} {unit}/h (limit {:.0})",
                show(a),
                show(b),
                limit / scale
            );
            let fail = (a.lower().min(b.lower()) > limit).then(|| {
                format!(
                    "{name} grows steadily within incarnations: {} and {} {unit}/h",
                    show(a),
                    show(b)
                )
            });
            (line, fail)
        }
        _ => (
            format!("{name} slope: skipped, too few samples after warmup"),
            None,
        ),
    }
}

fn median(mut v: Vec<f64>) -> Option<f64> {
    if v.len() < 3 {
        return None;
    }
    v.sort_by(f64::total_cmp);
    Some(v[v.len() / 2])
}

fn trends(samples: &[Sample], s: &Settings) -> (Vec<String>, Vec<String>) {
    let (mut lines, mut failures) = (Vec::new(), Vec::new());
    let warm: Vec<&Sample> = samples
        .iter()
        .filter(|x| x.uptime >= s.warmup.as_secs_f64() && x.pid != 0)
        .collect();
    let mut groups: BTreeMap<u32, [Vec<(f64, f64)>; 2]> = BTreeMap::new();
    for x in &warm {
        let g = groups.entry(x.incarnation).or_default();
        g[0].push((x.uptime, x.rss_kib as f64 * 1024.0));
        g[1].push((x.uptime, x.fds as f64));
    }
    let series = |i: usize| groups.values().map(|g| g[i].clone()).collect::<Vec<_>>();
    for (line, fail) in [
        steady_growth("RSS", &series(0), RSS_SLOPE_LIMIT, (MIB as f64, "MiB")),
        steady_growth("open FDs", &series(1), FD_SLOPE_LIMIT, (1.0, "FDs")),
    ] {
        lines.push(line);
        failures.extend(fail);
    }
    let held = samples.windows(STAGING_HELD_SAMPLES).find(|w| {
        w.iter().all(|x| {
            x.incarnation == w[0].incarnation
                && x.stats
                    .as_ref()
                    .is_some_and(|t| t.staging_used >= STAGING_HELD_CHUNKS)
        })
    });
    let staging_max = samples
        .iter()
        .filter_map(|x| x.stats.as_ref())
        .map(|t| t.staging_used)
        .max();
    lines.push(format!(
        "pool staging chunks in use: max {}",
        staging_max.unwrap_or(0)
    ));
    if let Some(w) = held {
        failures.push(format!(
            "pool staging chunks stay in use: at least {STAGING_HELD_CHUNKS} from {:.0} s to {:.0} s",
            w[0].elapsed,
            w[w.len() - 1].elapsed
        ));
    }
    let total = s.duration.as_secs_f64();
    let quarter = |first: bool, f: fn(&Sample) -> f64| {
        median(
            warm.iter()
                .filter(|x| {
                    if first {
                        x.elapsed < total / 4.0
                    } else {
                        x.elapsed >= total * 3.0 / 4.0
                    }
                })
                .map(|x| f(x))
                .collect(),
        )
    };
    let rss_q = (
        quarter(true, |x| x.rss_kib as f64),
        quarter(false, |x| x.rss_kib as f64),
    );
    let fd_q = (
        quarter(true, |x| x.fds as f64),
        quarter(false, |x| x.fds as f64),
    );
    match rss_q {
        (Some(a), Some(b)) => {
            lines.push(format!(
                "median RSS, first → last quarter: {:.1} → {:.1} MiB",
                a / 1024.0,
                b / 1024.0
            ));
            if b > a * 1.2 + 4.0 * 1024.0 {
                failures.push(format!(
                    "RSS grew over the run: median {:.1} → {:.1} MiB",
                    a / 1024.0,
                    b / 1024.0
                ));
            }
        }
        _ => lines.push("RSS across the run: skipped, too few samples per quarter".into()),
    }
    match fd_q {
        (Some(a), Some(b)) => {
            lines.push(format!("median open FDs, first → last quarter: {a} → {b}"));
            if b > a + 8.0 {
                failures.push(format!("open FDs grew over the run: median {a} → {b}"));
            }
        }
        _ => lines.push("FDs across the run: skipped, too few samples per quarter".into()),
    }
    (lines, failures)
}

fn drift(samples: &[Sample], total: f64) -> Vec<String> {
    let part = |lo: f64, hi: f64| {
        let v: Vec<&Sample> = samples
            .iter()
            .filter(|x| x.elapsed >= lo * total && x.elapsed < hi * total && x.acked > 0)
            .collect();
        let p99 = median(v.iter().map(|x| f64::from(x.p99_us)).collect());
        let rate = median(v.iter().map(|x| x.rate).collect());
        (p99, rate)
    };
    let (a, b) = (part(0.0, 0.25), part(0.75, 1.01));
    match (a, b) {
        ((Some(pa), Some(ra)), (Some(pb), Some(rb))) => vec![format!(
            "median of per-sample ack p99, first → last quarter: {:.1} → {:.1} ms; acked rate {ra:.0} → {rb:.0} rec/s",
            pa / 1000.0,
            pb / 1000.0
        )],
        _ => vec!["drift: too few samples per quarter".into()],
    }
}

#[derive(Debug, Default)]
struct Counts {
    kills: u32,
    terms: u32,
    recovery_kills: u32,
    restarts: u32,
}

fn mib(bytes: u64) -> f64 {
    bytes as f64 / MIB as f64
}

fn panic_text(e: &(dyn std::any::Any + Send)) -> String {
    e.downcast_ref::<String>()
        .cloned()
        .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_else(|| "panic".into())
}

fn join_load(load: JoinHandle<LoadReport>, failures: &mut Vec<String>) -> Option<LoadReport> {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !load.is_finished() {
        if Instant::now() > deadline {
            failures.push("the load didn't stop within 60 s of the server stopping".into());
            return None;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    match load.join() {
        Ok(r) => Some(r),
        Err(e) => {
            failures.push(format!("the load panicked: {}", panic_text(&*e)));
            None
        }
    }
}

fn try_lock(file: &File) -> bool {
    // SAFETY: plain syscall on an open descriptor.
    unsafe {
        libc::flock(
            std::os::fd::AsRawFd::as_raw_fd(file),
            libc::LOCK_EX | libc::LOCK_NB,
        ) == 0
    }
}

fn lock_work_dir(work: &Path) -> File {
    std::fs::create_dir_all(work.parent().expect("a work dir with a parent")).unwrap();
    let lock = File::create(work.with_extension("lock")).unwrap();
    assert!(try_lock(&lock), "another soak runs in {}", work.display());
    lock
}

fn wait_for_data_dir(data: &Path) -> Result<(), String> {
    let Ok(lock) = File::open(data.join("varved.lock")) else {
        return Ok(());
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while !try_lock(&lock) {
        if Instant::now() > deadline {
            return Err("the stopped server's data-dir lock is still held after 15 s".into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

struct Soak {
    s: Settings,
    data: PathBuf,
    config: String,
    bound: u64,
    csv: File,
    shared: Arc<Shared>,
    rng: Rng,
    failures: Vec<String>,
    samples: Vec<Sample>,
    counts: Counts,
    start: Instant,
    next_sample: Instant,
    last_sample: (Instant, u64),
    log_seen: usize,
    max_disk: u64,
    max_deleted_fds: u64,
}

impl Soak {
    fn new(s: Settings) -> Soak {
        let _ = std::fs::remove_dir_all(&s.work);
        std::fs::create_dir_all(&s.work).unwrap();
        let data = s.work.join("data");
        let config = config_toml(&data, &s.mode, &Varved::sock_dir(&s.work));
        let mut csv = File::create(s.work.join("samples.csv")).unwrap();
        writeln!(csv, "{CSV_HEADER}").unwrap();
        let start = Instant::now();
        Soak {
            data,
            config,
            bound: disk_bound(s.rate),
            csv,
            shared: Arc::new(Shared::default()),
            rng: Rng::new(s.seed),
            failures: Vec::new(),
            samples: Vec::new(),
            counts: Counts::default(),
            start,
            next_sample: start + s.sample_every,
            last_sample: (start, 0),
            log_seen: 0,
            max_disk: 0,
            max_deleted_fds: 0,
            s,
        }
    }

    fn failed(&self) -> bool {
        !self.failures.is_empty() || self.shared.failed()
    }

    fn run(mut self) -> Vec<String> {
        let s = self.s.clone();
        println!(
            "soak: {} for {:?} at {} rec/s, seed {}, kills every ~{:?}, samples every {:?}, warmup {:?}",
            s.mode, s.duration, s.rate, s.seed, s.kill_every, s.sample_every, s.warmup
        );
        println!(
            "soak: work dir {} (samples.csv, varved.log, summary.txt); disk bound {:.1} MiB",
            s.work.display(),
            mib(self.bound)
        );
        let end = self.start + s.duration;
        let mut server = Some(Varved::start_with(&s.work, &self.config));
        let mut incarnation = 0u32;
        while let Some(v) = server.take() {
            let up_since = Instant::now();
            let stop = Arc::new(AtomicBool::new(false));
            let load = spawn_load(Load {
                addr: v.addr(),
                shared: self.shared.clone(),
                stop: stop.clone(),
                epoch: incarnation,
                rate: s.rate,
                seed: self.rng.next_u64(),
            });
            let mean = s.kill_every.as_secs_f64();
            let wait = mean * (0.5 + self.rng.below(1000) as f64 / 1000.0);
            let kill_at = (Instant::now() + Duration::from_secs_f64(wait)).min(end);
            self.run_until(&v, incarnation, up_since, kill_at);

            let finished = Instant::now() >= end || self.failed();
            let mut load = Some(load);
            let mut report = None;
            if finished {
                stop.store(true, Ordering::Relaxed);
                report = join_load(load.take().unwrap(), &mut self.failures);
            }
            let graceful = finished || self.rng.chance(1, 5);
            self.stop_server(v, graceful);
            stop.store(true, Ordering::Relaxed);
            if let Some(l) = load.take() {
                report = join_load(l, &mut self.failures);
            }
            if let Some(r) = report {
                self.failures.extend(check_report(&r));
            }
            self.check_log();
            server = self.restart();
            incarnation += 1;
            self.check_log();
            if finished || self.failed() {
                break;
            }
        }
        if let Some(v) = server {
            self.stop_server(v, true);
            self.check_log();
        }
        let shared_failures: Vec<String> = self.shared.failures.lock().unwrap().drain(..).collect();
        self.failures.extend(shared_failures);
        let (trend_lines, trend_failures) = trends(&self.samples, &s);
        self.failures.extend(trend_failures);
        let summary = self.summary(&trend_lines);
        std::fs::write(s.work.join("summary.txt"), &summary).unwrap();
        println!("\n{summary}");
        self.failures
    }

    fn run_until(&mut self, v: &Varved, incarnation: u32, up_since: Instant, kill_at: Instant) {
        while Instant::now() < kill_at && !self.failed() {
            let until = self.next_sample.min(kill_at);
            std::thread::sleep(until.saturating_duration_since(Instant::now()));
            if !alive(v.pid()) {
                self.failures.push(format!(
                    "varved (pid {}) died between kills\n{}",
                    v.pid(),
                    log_tail(&self.s.work)
                ));
                return;
            }
            if Instant::now() >= self.next_sample {
                self.next_sample += self.s.sample_every;
                self.sample(v, incarnation, up_since);
            }
        }
    }

    fn sample(&mut self, v: &Varved, incarnation: u32, up_since: Instant) {
        let pid = v.pid();
        let polled = poll_server(&v.addr());
        let mut lat = std::mem::take(&mut *self.shared.latencies.lock().unwrap());
        lat.sort_unstable();
        let acked_total = self.shared.acked_total.load(Ordering::Relaxed);
        let now = Instant::now();
        let (last_at, last_acked) = self.last_sample;
        let (fds, deleted_fds) = proc_fds(pid);
        let sample = Sample {
            elapsed: now.duration_since(self.start).as_secs_f64(),
            incarnation,
            pid,
            uptime: now.duration_since(up_since).as_secs_f64(),
            rss_kib: proc_rss_kib(pid),
            fds,
            deleted_fds,
            disk: disk_use(&self.data),
            acked: acked_total - last_acked,
            rate: (acked_total - last_acked) as f64 / now.duration_since(last_at).as_secs_f64(),
            p50_us: percentile(&lat, 0.5),
            p99_us: percentile(&lat, 0.99),
            max_us: lat.last().copied().unwrap_or(0),
            stats: polled.as_ref().map(|p| p.0.clone()),
        };
        self.last_sample = (now, acked_total);
        if let Some((_, starts)) = &polled {
            let mut l = self.shared.ledger.lock().unwrap();
            for (topic, start) in starts {
                if let Some(r) = l.records.get_mut(topic) {
                    *r = r.split_off(start);
                }
            }
        }
        self.max_disk = self.max_disk.max(sample.disk);
        self.max_deleted_fds = self.max_deleted_fds.max(sample.deleted_fds);
        if self.s.durable() && sample.disk > self.bound {
            self.failures.push(format!(
                "disk use {:.1} MiB at {:.0} s is above the bound {:.1} MiB",
                mib(sample.disk),
                sample.elapsed,
                mib(self.bound)
            ));
        }
        writeln!(self.csv, "{}", sample.csv()).unwrap();
        println!(
            "soak: {:>6.0}s inc {:>3} rss {:>6} KiB fds {:>3} disk {:>6.1} MiB acked {:>7.0}/s p99 {:>6.1} ms",
            sample.elapsed,
            incarnation,
            sample.rss_kib,
            sample.fds,
            mib(sample.disk),
            sample.rate,
            f64::from(sample.p99_us) / 1000.0
        );
        self.samples.push(sample);
    }

    fn stop_server(&mut self, mut v: Varved, graceful: bool) {
        if graceful {
            self.counts.terms += 1;
            if let Err(e) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| v.stop())) {
                self.failures
                    .push(format!("graceful stop: {}", panic_text(&*e)));
            }
        } else {
            self.counts.kills += 1;
            v.kill();
        }
    }

    fn check_log(&mut self) {
        let text = std::fs::read(self.s.work.join("varved.log")).unwrap_or_default();
        let new = String::from_utf8_lossy(&text[self.log_seen.min(text.len())..]).into_owned();
        self.log_seen = text.len();
        for line in new
            .lines()
            .filter(|l| l.contains(" ERROR ") || l.contains("panicked"))
            .take(5)
        {
            self.failures.push(format!("varved logged: {line}"));
        }
    }

    fn restart(&mut self) -> Option<Varved> {
        if let Err(e) = wait_for_data_dir(&self.data) {
            self.failures.push(e);
            return None;
        }
        let left = LeftOnDisk::of(&self.data);
        if self.rng.chance(1, 4) {
            self.counts.recovery_kills += 1;
            let mut r = Varved::spawn_with(&self.s.work, &self.config);
            std::thread::sleep(Duration::from_millis(self.rng.below(30)));
            r.kill();
        }
        let v = match Varved::try_start_with(&self.s.work, &self.config) {
            Ok(v) => v,
            Err(e) => {
                self.failures.push(format!("restart failed: {e}"));
                return None;
            }
        };
        self.counts.restarts += 1;
        let found = if self.s.durable() {
            verify(&v.addr(), &self.shared.ledger, &left)
        } else {
            let names: Vec<String> = {
                let mut l = self.shared.ledger.lock().unwrap();
                let names = l.commits.keys().map(|(_, c)| c.clone()).collect();
                *l = Ledger::default();
                names
            };
            verify_empty(&v.addr(), &names)
        };
        for f in found {
            self.failures
                .push(format!("after restart {}: {f}", self.counts.restarts));
        }
        Some(v)
    }

    fn summary(&self, trend_lines: &[String]) -> String {
        let (s, c) = (&self.s, &self.counts);
        let mut out = format!(
            "soak {} for {:?} (ran {:.0} s) at {} rec/s, seed {}\n\
             {} restarts checked: {} SIGKILLs, {} SIGTERMs, {} more SIGKILLs during recovery\n\
             {} records acked, {} samples\n\
             disk: max {:.1} MiB, bound {:.1} MiB{}; at most {} open deleted files\n",
            s.mode,
            s.duration,
            self.start.elapsed().as_secs_f64(),
            s.rate,
            s.seed,
            c.restarts,
            c.kills,
            c.terms,
            c.recovery_kills,
            self.shared.acked_total.load(Ordering::Relaxed),
            self.samples.len(),
            mib(self.max_disk),
            mib(self.bound),
            if s.durable() {
                ""
            } else {
                " (not checked in memory mode)"
            },
            self.max_deleted_fds,
        );
        let warm = self
            .samples
            .iter()
            .filter(|x| x.uptime >= s.warmup.as_secs_f64());
        if let Some(m) = warm.map(|x| x.rss_kib).max() {
            writeln!(out, "max RSS after warmup: {:.1} MiB", m as f64 / 1024.0).unwrap();
        }
        for l in trend_lines
            .iter()
            .chain(&drift(&self.samples, s.duration.as_secs_f64()))
        {
            writeln!(out, "{l}").unwrap();
        }
        if self.failures.is_empty() {
            writeln!(out, "PASS").unwrap();
        } else {
            writeln!(out, "FAIL:").unwrap();
            for f in &self.failures {
                writeln!(out, "- {f}").unwrap();
            }
        }
        writeln!(out, "work dir: {}", s.work.display()).unwrap();
        out
    }
}

#[test]
#[ignore = "soak run; use scripts/soak.sh or SOAK_FOR=… with --ignored"]
fn soak() {
    let s = Settings::from_env();
    let _lock = lock_work_dir(&s.work);
    let summary = s.work.join("summary.txt");
    let failures = Soak::new(s).run();
    assert!(
        failures.is_empty(),
        "soak failed; see {}",
        summary.display()
    );
}
