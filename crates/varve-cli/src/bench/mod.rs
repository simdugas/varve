mod load;
mod report;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use varve_client::{Client, Compression, Error, ProducerConfig};

use self::load::{
    ConsumeResult, Msg, Phase, PhaseResult, ProducerThread, Progress, Read, Shared, ThreadCpu,
    Window, histogram, spawn_consumer, spawn_producer,
};
use self::report::{
    CLIENT_BOUND_SHARE, CatchUp, Consumed, Cpu, Latency, MaxTopic, PlainTopic, Produced, Report,
    Server, Step, TopicReport, mb, rate, round,
};
use crate::args::{Args, Bench, Codec};
use crate::info::emit;
use crate::util::{Failure, Runtime, client_config, connect, exit_code, offsets_of, runtime};

const RAMP_START: u64 = 1_000;

const PASS_SHARE: f64 = 0.95;

const BISECT_STEPS: u32 = 3;

const LEAD: Duration = Duration::from_millis(20);

pub(crate) fn run(args: &Args, b: &Bench) -> Result<u8, Failure> {
    let mut rt = runtime()?;
    let client = rt.block_on(connect(args))?;
    let r = run_all(args, b, &mut rt, &client);
    rt.block_on(client.close());
    r
}

fn run_all(args: &Args, b: &Bench, rt: &mut Runtime, client: &Client) -> Result<u8, Failure> {
    let mut topics = Vec::new();
    let mut code = 0;
    for topic in &b.topics {
        let offsets = rt.block_on(offsets_of(client, topic, None))?;
        let core = client.owner(topic).expect("routed by LIST_OFFSETS");
        eprintln!("varve bench: loading topic {topic}");
        let before = rt.block_on(counters(client, core, topic))?;
        let mut run = Run::new(args, b, topic)?;
        let mut t = if b.max {
            max(&mut run, rt, client, offsets.end)?
        } else {
            plain(&mut run, offsets.end)?
        };
        let after = rt.block_on(counters(client, core, topic))?;
        let server = Server {
            core,
            fsyncs: after.fsyncs.saturating_sub(before.fsyncs),
            bytes_written: after.bytes_written.saturating_sub(before.bytes_written),
            backpressure_waits: after
                .backpressure_waits
                .saturating_sub(before.backpressure_waits),
        };
        let cpu: Vec<Cpu> = run.cpu.iter().map(Cpu::of).collect();
        let client_bound = run.cpu.iter().any(|c| c.share() > CLIENT_BOUND_SHARE);
        match &mut t {
            TopicReport::Plain(p) => {
                p.cpu = cpu;
                p.server = server;
                p.client_bound = client_bound;
            }
            TopicReport::Max(m) => {
                m.cpu = cpu;
                m.server = server;
                m.client_bound =
                    client_bound || m.steps.iter().any(|s| s.producer_cpu > CLIENT_BOUND_SHARE);
            }
        }
        if let Some(e) = &run.first_error {
            eprintln!("varve: {topic}: {} records failed: {e}", run.failed);
            code = code.max(exit_code(e));
        }
        topics.push(t);
    }
    let report = Report {
        mode: if b.max { "max" } else { "plain" },
        topics,
    };
    emit(args, &report, || report.text())?;
    Ok(code)
}

async fn counters(client: &Client, core: u16, topic: &str) -> Result<Server, Failure> {
    let st = client
        .stats(core)
        .await
        .map_err(|e| Failure::client(&format!("reading the stats of core {core}"), &e))?;
    Ok(Server {
        core: 0,
        fsyncs: st.counter("fsyncs", topic).unwrap_or(0),
        bytes_written: st.counter("produce_bytes", topic).unwrap_or(0),
        backpressure_waits: st.counter("backpressure_waits", "").unwrap_or(0),
    })
}

fn plain(run: &mut Run<'_>, end: u64) -> Result<TopicReport, Failure> {
    let b = run.b;
    run.start_producers()?;
    let consumers = b.consumers.unwrap_or(1);
    let windows = run.start_consumers(
        "consumer",
        consumers,
        b.producers as usize,
        Read::Live { from: end },
    )?;
    let start = Instant::now() + LEAD;
    let phase = Phase {
        start,
        measure_from: start + b.warmup,
        end: start + b.warmup + b.duration,
        acks_until: start + b.warmup + b.duration,
        rate: b.rate,
    };
    for w in windows {
        let _ = w.send(Window {
            start: phase.measure_from,
            end: phase.end,
        });
    }
    run.label = String::new();
    let results = run.phase(phase)?;
    run.shared.stop.store(true, Ordering::Relaxed);
    let consumed = run.finish_consumers(consumers)?;
    run.finish_producers()?;

    let acked: u64 = results.iter().map(|r| r.acked).sum();
    let r = rate(acked, b.duration, b.message_size);
    let produce = Produced {
        records: acked,
        records_per_s: r.records_per_s,
        mb_per_s: r.mb_per_s,
        errors: results.iter().map(|r| r.errors).sum(),
        timeouts: results.iter().map(|r| r.timeouts).sum(),
        ack_latency_us: Latency::of(&merge(results.iter().map(|r| &r.latency))),
    };
    Ok(TopicReport::Plain(PlainTopic {
        topic: run.shared.topic.clone(),
        producers: b.producers,
        consumers,
        message_size: b.message_size,
        warmup_s: b.warmup.as_secs_f64(),
        duration_s: b.duration.as_secs_f64(),
        rate: b.rate,
        produce,
        consume: (consumers > 0).then(|| live(&consumed, b.message_size)),
        cpu: Vec::new(),
        server: Server::default(),
        client_bound: false,
    }))
}

fn live(results: &[ConsumeResult], message_size: u32) -> Consumed {
    let records = results.iter().map(|r| r.records).sum();
    let elapsed = results.iter().map(|r| r.elapsed).max().unwrap_or_default();
    let r = rate(records, elapsed, message_size);
    Consumed {
        consumers: results.len() as u32,
        records,
        records_per_s: r.records_per_s,
        mb_per_s: r.mb_per_s,
        errors: results.iter().map(|r| r.errors).sum(),
        timeouts: results.iter().map(|r| r.timeouts).sum(),
        e2e_latency_us: Latency::of(&merge(results.iter().map(|r| &r.e2e))),
    }
}

fn max(
    run: &mut Run<'_>,
    rt: &mut Runtime,
    client: &Client,
    end: u64,
) -> Result<TopicReport, Failure> {
    let b = run.b;
    let producers = b.producers as usize;
    run.start_producers()?;
    let live_consumers = b.consumers.unwrap_or(0);
    let windows = run.start_consumers(
        "consumer",
        live_consumers,
        producers,
        Read::Live { from: end },
    )?;
    let cap = b.max_rate.unwrap_or(u64::MAX);
    if !b.warmup.is_zero() {
        run.label = "warmup".to_string();
        let start = Instant::now() + LEAD;
        let end = start + b.warmup;
        run.phase(Phase {
            start,
            measure_from: end,
            end,
            acks_until: end,
            rate: Some(RAMP_START.min(cap)),
        })?;
    }
    let first = rt
        .block_on(offsets_of(client, &run.shared.topic, None))?
        .end;
    let now = Instant::now();
    for w in windows {
        let _ = w.send(Window {
            start: now,
            end: now + Duration::from_secs(1 << 30),
        });
    }

    let mut steps = Vec::new();
    let mut good = 0;
    let mut failed = None;
    let mut rate_now = RAMP_START.min(cap);
    loop {
        let pass = run.step(rate_now, &mut steps)?;
        if !pass {
            failed = Some(rate_now);
            break;
        }
        good = rate_now;
        if rate_now >= cap {
            break;
        }
        rate_now = rate_now.saturating_mul(2).min(cap);
    }
    if let Some(mut bad) = failed {
        for _ in 0..BISECT_STEPS {
            let mid = good + (bad - good) / 2;
            if mid == good || mid == 0 {
                break;
            }
            if run.step(mid, &mut steps)? {
                good = mid;
            } else {
                bad = mid;
            }
        }
    }
    run.shared.stop.store(true, Ordering::Relaxed);
    let live_results = run.finish_consumers(live_consumers)?;
    run.finish_producers()?;

    let end = rt
        .block_on(offsets_of(client, &run.shared.topic, None))?
        .end;
    let readers = b.consumers.unwrap_or(1);
    let catch_up = if readers > 0 && end > first {
        run.label = "catch-up read".to_string();
        let windows = run.start_consumers(
            "catch-up",
            readers,
            0,
            Read::CatchUp {
                from: first,
                until: end,
            },
        )?;
        let now = Instant::now();
        for w in windows {
            let _ = w.send(Window {
                start: now,
                end: now,
            });
        }
        let results = run.finish_consumers(readers)?;
        let records = results.iter().map(|r| r.records).sum();
        let elapsed = results.iter().map(|r| r.elapsed).max().unwrap_or_default();
        let r = rate(records, elapsed, b.message_size);
        Some(CatchUp {
            consumers: readers,
            records,
            records_per_s: r.records_per_s,
            mb_per_s: r.mb_per_s,
        })
    } else {
        None
    };

    let peak = steps
        .iter()
        .map(|s: &Step| s.acked_rate)
        .fold(0.0, f64::max);
    let slo_us = b.slo.map(|d| d.as_micros() as u64);
    let sustainable = slo_us.and_then(|slo| {
        steps
            .iter()
            .filter(|s| s.pass && s.ack_latency_us.p99.is_some_and(|p| p < slo))
            .map(|s| s.target_rate)
            .max()
            .map(|r| report::Rate {
                records_per_s: r as f64,
                mb_per_s: mb(r as f64, b.message_size),
            })
    });
    Ok(TopicReport::Max(MaxTopic {
        topic: run.shared.topic.clone(),
        producers: b.producers,
        message_size: b.message_size,
        warmup_s: b.warmup.as_secs_f64(),
        step_s: b.step.as_secs_f64(),
        max_rate: b.max_rate,
        slo_us,
        steps,
        peak: report::Rate {
            records_per_s: peak,
            mb_per_s: mb(peak, b.message_size),
        },
        sustainable,
        live_consume: (live_consumers > 0).then(|| live(&live_results, b.message_size)),
        catch_up,
        cpu: Vec::new(),
        server: Server::default(),
        client_bound: false,
    }))
}

fn merge<'a>(hs: impl Iterator<Item = &'a Histogram<u64>>) -> Histogram<u64> {
    let mut all = histogram();
    for h in hs {
        all.add(h).expect("same bounds");
    }
    all
}

struct Run<'a> {
    b: &'a Bench,
    shared: Arc<Shared>,
    tx: Sender<Msg>,
    rx: Receiver<Msg>,
    producers: Vec<ProducerThread>,
    label: String,
    progress: Ticker,
    cpu: Vec<ThreadCpu>,
    failed: u64,
    first_error: Option<Error>,
    early: Vec<(Result<ConsumeResult, Failure>, ThreadCpu)>,
}

struct Ticker {
    started: Instant,
    last: Instant,
    next: Instant,
    acked: u64,
    consumed: u64,
}

impl<'a> Run<'a> {
    fn new(args: &Args, b: &'a Bench, topic: &str) -> Result<Run<'a>, Failure> {
        let (tx, rx) = channel();
        let now = Instant::now();
        Ok(Run {
            b,
            shared: Arc::new(Shared {
                client: client_config(args)?,
                topic: topic.to_string(),
                producer: ProducerConfig {
                    linger: b.linger,
                    max_batch_bytes: b.batch_bytes as usize,
                    compression: match b.compression {
                        Codec::Lz4 => Compression::Lz4,
                        Codec::None => Compression::None,
                    },
                    ..ProducerConfig::default()
                },
                message_size: b.message_size as usize,
                compressible: b.compressible,
                base: now,
                progress: Progress::default(),
                stop: AtomicBool::new(false),
            }),
            tx,
            rx,
            producers: Vec::new(),
            label: String::new(),
            progress: Ticker {
                started: now,
                last: now,
                next: now + Duration::from_secs(1),
                acked: 0,
                consumed: 0,
            },
            cpu: Vec::new(),
            failed: 0,
            first_error: None,
            early: Vec::new(),
        })
    }

    fn cpu_for(&self, i: usize) -> Option<usize> {
        self.b.cpus.as_ref().map(|c| c.0[i % c.0.len()])
    }

    fn recv(&mut self) -> Result<Msg, Failure> {
        loop {
            let wait = self.progress.next.saturating_duration_since(Instant::now());
            match self.rx.recv_timeout(wait) {
                Ok(Msg::Panicked(why)) => return Err(Failure::op(why)),
                Ok(m) => return Ok(m),
                Err(RecvTimeoutError::Timeout) => self.tick(),
                Err(RecvTimeoutError::Disconnected) => unreachable!("`self.tx` is alive"),
            }
        }
    }

    fn tick(&mut self) {
        let p = &self.shared.progress;
        let acked = p.acked.load(Ordering::Relaxed);
        let consumed = p.consumed.load(Ordering::Relaxed);
        let failed = p.failed.load(Ordering::Relaxed);
        let now = Instant::now();
        let secs = now
            .saturating_duration_since(self.progress.last)
            .as_secs_f64()
            .max(1e-3);
        let per_s = |n: u64| n as f64 / secs;
        let produced = per_s(acked - self.progress.acked);
        let mut line = format!(
            "varve bench: {} {:>4}s  produced {:.0} rec/s {:.1} MB/s",
            self.shared.topic,
            self.progress.started.elapsed().as_secs(),
            produced,
            mb(produced, self.b.message_size),
        );
        if consumed > self.progress.consumed {
            let c = per_s(consumed - self.progress.consumed);
            line.push_str(&format!(
                "  consumed {c:.0} rec/s {:.1} MB/s",
                mb(c, self.b.message_size)
            ));
        }
        if failed > 0 {
            line.push_str(&format!("  failed {failed}"));
        }
        if !self.label.is_empty() {
            line.push_str(&format!("  ({})", self.label));
        }
        eprintln!("{line}");
        self.progress.acked = acked;
        self.progress.consumed = consumed;
        self.progress.last = now;
        self.progress.next = now + Duration::from_secs(1);
    }

    fn ready(&mut self, n: usize) -> Result<(), Failure> {
        for _ in 0..n {
            match self.recv()? {
                Msg::Ready(r) => r?,
                _ => unreachable!("only Ready before the first phase"),
            }
        }
        Ok(())
    }

    fn start_producers(&mut self) -> Result<(), Failure> {
        for i in 0..self.b.producers as usize {
            let p = spawn_producer(i, self.shared.clone(), self.cpu_for(i), self.tx.clone());
            self.producers.push(p);
        }
        self.ready(self.b.producers as usize)
    }

    fn start_consumers(
        &mut self,
        name: &str,
        n: u32,
        cpu_from: usize,
        read: Read,
    ) -> Result<Vec<Sender<Window>>, Failure> {
        let windows = (0..n as usize)
            .map(|j| {
                spawn_consumer(
                    format!("{name}-{j}"),
                    self.shared.clone(),
                    self.cpu_for(cpu_from + j),
                    read,
                    self.tx.clone(),
                )
            })
            .collect();
        self.ready(n as usize)?;
        Ok(windows)
    }

    fn phase(&mut self, phase: Phase) -> Result<Vec<PhaseResult>, Failure> {
        for p in &self.producers {
            p.phases.send(Some(phase)).expect("producer thread alive");
        }
        let mut results = Vec::new();
        while results.len() < self.producers.len() {
            match self.recv()? {
                Msg::Phase(r) => {
                    self.failed += r.errors;
                    if self.first_error.is_none() {
                        self.first_error.clone_from(&r.first_error);
                    }
                    results.push(r);
                }
                Msg::Consumed(r, cpu) => self.early.push((r, cpu)),
                _ => unreachable!("only phase results during a phase"),
            }
        }
        Ok(results)
    }

    fn step(&mut self, rate: u64, steps: &mut Vec<Step>) -> Result<bool, Failure> {
        let b = self.b;
        let target = rate.saturating_mul(u64::from(b.producers));
        self.label = format!("step at {target} rec/s");
        let start = Instant::now() + LEAD;
        let end = start + b.step;
        let results = self.phase(Phase {
            start,
            measure_from: start,
            end,
            acks_until: end + b.linger + b.step / 10,
            rate: Some(rate),
        })?;
        let acked: u64 = results.iter().map(|r| r.acked).sum();
        let acked_rate = acked as f64 / b.step.as_secs_f64();
        let errors: u64 = results.iter().map(|r| r.errors).sum();
        let pass = errors == 0 && acked_rate >= PASS_SHARE * target as f64;
        steps.push(Step {
            target_rate: target,
            acked_rate: round(acked_rate, 1),
            mb_per_s: mb(acked_rate, b.message_size),
            ack_latency_us: Latency::of(&merge(results.iter().map(|r| &r.latency))),
            errors,
            timeouts: results.iter().map(|r| r.timeouts).sum(),
            pass,
            producer_cpu: round(results.iter().map(|r| r.cpu_share).fold(0.0, f64::max), 3),
        });
        Ok(pass)
    }

    fn finish_producers(&mut self) -> Result<(), Failure> {
        for p in self.producers.drain(..) {
            let _ = p.phases.send(None);
        }
        for _ in 0..self.b.producers {
            match self.recv()? {
                Msg::Done(cpu) => self.cpu.push(cpu),
                _ => unreachable!("only Done after the last phase"),
            }
        }
        Ok(())
    }

    fn finish_consumers(&mut self, n: u32) -> Result<Vec<ConsumeResult>, Failure> {
        let mut results = Vec::new();
        for _ in 0..n {
            let (r, cpu) = match self.early.pop() {
                Some(early) => early,
                None => match self.recv()? {
                    Msg::Consumed(r, cpu) => (r, cpu),
                    _ => unreachable!("only consumer results here"),
                },
            };
            self.cpu.push(cpu);
            results.push(r?);
        }
        Ok(results)
    }
}

impl Drop for Run<'_> {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::Relaxed);
    }
}
