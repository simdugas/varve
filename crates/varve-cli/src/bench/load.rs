use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::panic::AssertUnwindSafe;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::task::Poll;
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use varve_client::{
    Client, ClientConfig, ConsumerConfig, Delivery, Error, Producer, ProducerConfig,
};

use crate::util::{Failure, Notify, Runtime, runtime};

const POOL_BYTES: usize = 4 << 20;

const YIELD_BYTES: usize = 64 << 10;

const MAX_WAIT: Duration = Duration::from_millis(100);

const FETCH_BYTES: u32 = 4 << 20;

pub(crate) struct Shared {
    pub(crate) client: ClientConfig,
    pub(crate) topic: String,
    pub(crate) producer: ProducerConfig,
    pub(crate) message_size: usize,
    pub(crate) compressible: bool,
    pub(crate) base: Instant,
    pub(crate) progress: Progress,
    pub(crate) stop: AtomicBool,
}

#[derive(Default)]
pub(crate) struct Progress {
    pub(crate) acked: AtomicU64,
    pub(crate) consumed: AtomicU64,
    pub(crate) failed: AtomicU64,
}

pub(crate) fn histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 3_600_000_000, 3).expect("valid bounds")
}

fn record(h: &mut Histogram<u64>, d: Duration) {
    h.saturating_record((d.as_micros() as u64).max(1));
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Phase {
    pub(crate) start: Instant,
    pub(crate) measure_from: Instant,
    pub(crate) end: Instant,
    pub(crate) acks_until: Instant,
    pub(crate) rate: Option<u64>,
}

pub(crate) struct PhaseResult {
    pub(crate) acked: u64,
    pub(crate) errors: u64,
    pub(crate) timeouts: u64,
    pub(crate) first_error: Option<Error>,
    pub(crate) latency: Histogram<u64>,
    pub(crate) cpu_share: f64,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Read {
    Live { from: u64 },
    CatchUp { from: u64, until: u64 },
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Window {
    pub(crate) start: Instant,
    pub(crate) end: Instant,
}

pub(crate) struct ConsumeResult {
    pub(crate) records: u64,
    pub(crate) elapsed: Duration,
    pub(crate) errors: u64,
    pub(crate) timeouts: u64,
    pub(crate) e2e: Histogram<u64>,
}

#[derive(Debug, Clone)]
pub(crate) struct ThreadCpu {
    pub(crate) name: String,
    pub(crate) cpu: Duration,
    pub(crate) wall: Duration,
}

impl ThreadCpu {
    pub(crate) fn share(&self) -> f64 {
        if self.wall.is_zero() {
            0.0
        } else {
            self.cpu.as_secs_f64() / self.wall.as_secs_f64()
        }
    }
}

pub(crate) enum Msg {
    Ready(Result<(), Failure>),
    Phase(PhaseResult),
    Consumed(Result<ConsumeResult, Failure>, ThreadCpu),
    Done(ThreadCpu),
    Panicked(String),
}

pub(crate) struct ProducerThread {
    pub(crate) phases: Sender<Option<Phase>>,
}

pub(crate) fn spawn_producer(
    index: usize,
    shared: Arc<Shared>,
    cpu: Option<usize>,
    out: Sender<Msg>,
) -> ProducerThread {
    let (tx, rx) = channel();
    let name = format!("producer-{index}");
    thread(name.clone(), out.clone(), move || {
        produce(index, &name, &shared, cpu, &rx, &out);
    });
    ProducerThread { phases: tx }
}

pub(crate) fn spawn_consumer(
    name: String,
    shared: Arc<Shared>,
    cpu: Option<usize>,
    read: Read,
    out: Sender<Msg>,
) -> Sender<Window> {
    let (tx, rx) = channel();
    thread(name.clone(), out.clone(), move || {
        consume(&name, &shared, cpu, read, &rx, &out);
    });
    tx
}

fn thread(name: String, out: Sender<Msg>, body: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .name(name.clone())
        .spawn(move || {
            if let Err(p) = std::panic::catch_unwind(AssertUnwindSafe(body)) {
                let why = p
                    .downcast_ref::<&str>()
                    .map(|s| s.to_string())
                    .or_else(|| p.downcast_ref::<String>().cloned())
                    .unwrap_or_default();
                let _ = out.send(Msg::Panicked(format!("{name} panicked: {why}")));
            }
        })
        .expect("spawning a bench thread");
}

fn setup(shared: &Shared, cpu: Option<usize>) -> Result<(Runtime, Client), Failure> {
    if let Some(cpu) = cpu {
        pin(cpu).map_err(|e| Failure::op(format!("pinning a bench thread to CPU {cpu}: {e}")))?;
    }
    let mut rt = runtime()?;
    let client = rt
        .block_on(Client::connect(shared.client.clone()))
        .map_err(|e| Failure::client("connecting a bench thread", &e))?;
    Ok((rt, client))
}

fn produce(
    index: usize,
    name: &str,
    shared: &Arc<Shared>,
    cpu: Option<usize>,
    phases: &Receiver<Option<Phase>>,
    out: &Sender<Msg>,
) {
    let (mut rt, client) = match setup(shared, cpu) {
        Ok(v) => v,
        Err(f) => {
            let _ = out.send(Msg::Ready(Err(f)));
            return;
        }
    };
    let producer = client.producer(shared.producer);
    let mut values = Values::new(shared.message_size, shared.compressible, index as u64);
    let clock = Clock::start(name);
    let _ = out.send(Msg::Ready(Ok(())));
    while let Ok(Some(phase)) = phases.recv() {
        // A spawned task, not the `block_on` future itself, which monoio
        // polls again before its other tasks whenever it's woken.
        let task = run_phase(producer.clone(), shared.clone(), values, phase);
        let r;
        (r, values) = rt.block_on(async move { monoio::spawn(task).await });
        let _ = out.send(Msg::Phase(r));
    }
    let cpu = clock.stop();
    close(&mut rt, client, producer);
    let _ = out.send(Msg::Done(cpu));
}

/// Drops `with` and closes the client on its runtime, before the runtime
/// ends (see [`Client::close`]): closing wakes tasks, and monoio panics on
/// a wake outside the runtime.
fn close<T>(rt: &mut Runtime, client: Client, with: T) {
    rt.block_on(async move {
        drop(with);
        client.close().await;
    });
}

struct Pending {
    delivery: Result<Delivery, Error>,
    sent: Instant,
    measured: bool,
}

#[derive(Default)]
struct Queue {
    items: RefCell<VecDeque<Pending>>,
    closed: Cell<bool>,
    notify: Notify,
}

async fn run_phase(
    producer: Producer,
    shared: Arc<Shared>,
    mut values: Values,
    phase: Phase,
) -> (PhaseResult, Values) {
    let queue = Rc::new(Queue::default());
    let collector = monoio::spawn(collect(queue.clone(), phase, shared.clone()));
    sleep_until(phase.start).await;
    let clock = Clock::start("");
    let mut sent = 0u64;
    let mut unyielded = 0usize;
    loop {
        let now = Instant::now();
        if now >= phase.end {
            break;
        }
        let due = match phase.rate {
            None => now,
            Some(rate) => {
                let due = phase.start
                    + Duration::from_nanos((sent as u128 * 1_000_000_000 / rate as u128) as u64);
                if due >= phase.end {
                    break;
                }
                if due > now {
                    sleep_until(due).await;
                    continue;
                }
                due
            }
        };
        let value = values.next(due.saturating_duration_since(shared.base));
        let delivery = producer.send(&shared.topic, None, Some(value)).await;
        queue.items.borrow_mut().push_back(Pending {
            delivery,
            sent: due,
            measured: due >= phase.measure_from,
        });
        queue.notify.notify();
        sent += 1;
        unyielded += shared.message_size;
        if unyielded >= YIELD_BYTES {
            unyielded = 0;
            yield_now().await;
        }
    }
    producer.flush().await;
    queue.closed.set(true);
    queue.notify.notify();
    let mut r = collector.await;
    r.cpu_share = clock.stop().share();
    (r, values)
}

async fn collect(queue: Rc<Queue>, phase: Phase, shared: Arc<Shared>) -> PhaseResult {
    let progress = &shared.progress;
    let mut r = PhaseResult {
        acked: 0,
        errors: 0,
        timeouts: 0,
        first_error: None,
        latency: histogram(),
        cpu_share: 0.0,
    };
    loop {
        let item = queue.items.borrow_mut().pop_front();
        let Some(p) = item else {
            if queue.closed.get() {
                break;
            }
            queue.notify.wait().await;
            continue;
        };
        let outcome = match p.delivery {
            Ok(d) => d.await,
            Err(e) => Err(e),
        };
        let now = Instant::now();
        match outcome {
            Ok(_) => {
                progress.acked.fetch_add(1, Ordering::Relaxed);
                if now >= phase.measure_from && now < phase.acks_until {
                    r.acked += 1;
                }
                if p.measured {
                    record(&mut r.latency, now.saturating_duration_since(p.sent));
                }
            }
            Err(e) => {
                progress.failed.fetch_add(1, Ordering::Relaxed);
                r.errors += 1;
                if matches!(e, Error::Timeout) {
                    r.timeouts += 1;
                }
                r.first_error.get_or_insert(e);
            }
        }
    }
    r
}

fn consume(
    name: &str,
    shared: &Shared,
    cpu: Option<usize>,
    read: Read,
    window: &Receiver<Window>,
    out: &Sender<Msg>,
) {
    let (mut rt, client) = match setup(shared, cpu) {
        Ok(v) => v,
        Err(f) => {
            let _ = out.send(Msg::Ready(Err(f)));
            return;
        }
    };
    let clock = Clock::start(name);
    let _ = out.send(Msg::Ready(Ok(())));
    let Ok(w) = window.recv() else {
        close(&mut rt, client, ());
        return;
    };
    let r = rt.block_on(read_loop(&client, shared, read, w));
    let cpu = clock.stop();
    close(&mut rt, client, ());
    let _ = out.send(Msg::Consumed(r, cpu));
}

async fn read_loop(
    client: &Client,
    shared: &Shared,
    read: Read,
    window: Window,
) -> Result<ConsumeResult, Failure> {
    let (from, until) = match read {
        Read::Live { from } => (from, None),
        Read::CatchUp { from, until } => (from, Some(until)),
    };
    let mut reader = client.reader(
        &shared.topic,
        from,
        ConsumerConfig {
            max_wait: MAX_WAIT,
            max_bytes: FETCH_BYTES,
            ..ConsumerConfig::default()
        },
    );
    let mut r = ConsumeResult {
        records: 0,
        elapsed: Duration::ZERO,
        errors: 0,
        timeouts: 0,
        e2e: histogram(),
    };
    let started = Instant::now().max(window.start);
    loop {
        if until.is_some_and(|u| reader.position() >= u)
            || until.is_none() && shared.stop.load(Ordering::Relaxed)
        {
            break;
        }
        let fetched = match reader.poll().await {
            Ok(f) => f,
            Err(Error::OffsetOutOfRange { log_start }) => {
                reader.seek(log_start);
                continue;
            }
            Err(e @ Error::Server(_)) => {
                return Err(Failure::client(&format!("consuming {}", shared.topic), &e));
            }
            Err(e) => {
                r.errors += 1;
                if matches!(e, Error::Timeout) {
                    r.timeouts += 1;
                }
                monoio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
        };
        let now = Instant::now();
        let in_window = until.is_some() || (now >= window.start && now < window.end);
        let mut n = 0u64;
        let since_base = now.saturating_duration_since(shared.base);
        fetched
            .for_each(|rec| {
                if until.is_some_and(|u| rec.offset >= u) {
                    return;
                }
                n += 1;
                let value = rec.value.unwrap_or_default();
                if in_window {
                    r.records += 1;
                    if until.is_none()
                        && let Some(ts) = value.get(..8)
                    {
                        let sent = Duration::from_nanos(u64::from_le_bytes(
                            ts.try_into().expect("8 bytes"),
                        ));
                        record(&mut r.e2e, since_base.saturating_sub(sent));
                    }
                }
            })
            .map_err(|e| Failure::client(&format!("consuming {}", shared.topic), &e))?;
        shared.progress.consumed.fetch_add(n, Ordering::Relaxed);
    }
    let stopped = Instant::now();
    r.elapsed = match until {
        Some(_) => stopped.saturating_duration_since(started),
        None => stopped
            .min(window.end)
            .saturating_duration_since(window.start),
    };
    Ok(r)
}

pub(crate) struct Values {
    pool: Vec<u8>,
    at: usize,
    value: Vec<u8>,
}

impl Values {
    pub(crate) fn new(size: usize, compressible: bool, seed: u64) -> Values {
        let body = size - 8;
        let mut pool = vec![0u8; POOL_BYTES + body];
        if compressible {
            const TEXT: &[u8] = b"the quick brown fox jumps over the lazy dog. ";
            for (b, t) in pool.iter_mut().zip(TEXT.iter().cycle()) {
                *b = *t;
            }
        } else {
            let mut rng = SplitMix64(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x5eed);
            for chunk in pool.chunks_mut(8) {
                let n = rng.next().to_le_bytes();
                chunk.copy_from_slice(&n[..chunk.len()]);
            }
        }
        Values {
            pool,
            at: 0,
            value: vec![0u8; size],
        }
    }

    pub(crate) fn next(&mut self, sent: Duration) -> &[u8] {
        let body = self.value.len() - 8;
        self.value[..8].copy_from_slice(&(sent.as_nanos() as u64).to_le_bytes());
        self.value[8..].copy_from_slice(&self.pool[self.at..self.at + body]);
        self.at = (self.at + body) % POOL_BYTES;
        &self.value
    }
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

struct Clock {
    name: String,
    cpu: Duration,
    wall: Instant,
}

impl Clock {
    fn start(name: &str) -> Clock {
        Clock {
            name: name.to_string(),
            cpu: thread_cpu(),
            wall: Instant::now(),
        }
    }

    fn stop(self) -> ThreadCpu {
        ThreadCpu {
            name: self.name,
            cpu: thread_cpu().saturating_sub(self.cpu),
            wall: self.wall.elapsed(),
        }
    }
}

fn thread_cpu() -> Duration {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid, writable timespec.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut ts) };
    if rc != 0 {
        return Duration::ZERO;
    }
    Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32)
}

fn pin(cpu: usize) -> std::io::Result<()> {
    if cpu >= libc::CPU_SETSIZE as usize {
        return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
    }
    // SAFETY: an all-zero `cpu_set_t` is an empty set, `CPU_SET` stays in
    // bounds (checked above), and `sched_setaffinity(0, …)` applies to the
    // calling thread with the set's real size.
    let rc = unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set)
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

async fn sleep_until(t: Instant) {
    let now = Instant::now();
    if t > now {
        monoio::time::sleep(t - now).await;
    }
}

/// Lets the runtime's other tasks run, and its completions be reaped,
/// before this one goes on. A task that wakes itself goes back to the
/// *front* of monoio's queue and would starve the others, so a helper task
/// wakes it instead: that puts it at the back.
async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            let waker = cx.waker().clone();
            monoio::spawn(async move { waker.wake() });
            Poll::Pending
        }
    })
    .await
}
