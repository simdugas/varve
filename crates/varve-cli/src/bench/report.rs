use std::fmt::Write as _;
use std::time::Duration;

use hdrhistogram::Histogram;
use serde::Serialize;

use super::load::ThreadCpu;
use crate::output::table;

pub(crate) const CLIENT_BOUND_SHARE: f64 = 0.9;

#[derive(Serialize)]
pub(crate) struct Report {
    pub(crate) mode: &'static str,
    pub(crate) topics: Vec<TopicReport>,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum TopicReport {
    Plain(PlainTopic),
    Max(MaxTopic),
}

#[derive(Serialize)]
pub(crate) struct PlainTopic {
    pub(crate) topic: String,
    pub(crate) producers: u32,
    pub(crate) consumers: u32,
    pub(crate) message_size: u32,
    pub(crate) warmup_s: f64,
    pub(crate) duration_s: f64,
    pub(crate) rate: Option<u64>,
    pub(crate) produce: Produced,
    pub(crate) consume: Option<Consumed>,
    pub(crate) cpu: Vec<Cpu>,
    pub(crate) server: Server,
    pub(crate) client_bound: bool,
}

#[derive(Serialize)]
pub(crate) struct MaxTopic {
    pub(crate) topic: String,
    pub(crate) producers: u32,
    pub(crate) message_size: u32,
    pub(crate) warmup_s: f64,
    pub(crate) step_s: f64,
    pub(crate) max_rate: Option<u64>,
    pub(crate) slo_us: Option<u64>,
    pub(crate) steps: Vec<Step>,
    pub(crate) peak: Rate,
    pub(crate) sustainable: Option<Rate>,
    pub(crate) live_consume: Option<Consumed>,
    pub(crate) catch_up: Option<CatchUp>,
    pub(crate) cpu: Vec<Cpu>,
    pub(crate) server: Server,
    pub(crate) client_bound: bool,
}

#[derive(Serialize)]
pub(crate) struct Produced {
    pub(crate) records: u64,
    pub(crate) records_per_s: f64,
    pub(crate) mb_per_s: f64,
    pub(crate) errors: u64,
    pub(crate) timeouts: u64,
    pub(crate) ack_latency_us: Latency,
}

#[derive(Serialize)]
pub(crate) struct Consumed {
    pub(crate) consumers: u32,
    pub(crate) records: u64,
    pub(crate) records_per_s: f64,
    pub(crate) mb_per_s: f64,
    pub(crate) errors: u64,
    pub(crate) timeouts: u64,
    pub(crate) e2e_latency_us: Latency,
}

#[derive(Serialize)]
pub(crate) struct Step {
    pub(crate) target_rate: u64,
    pub(crate) acked_rate: f64,
    pub(crate) mb_per_s: f64,
    pub(crate) ack_latency_us: Latency,
    pub(crate) errors: u64,
    pub(crate) timeouts: u64,
    pub(crate) pass: bool,
    pub(crate) producer_cpu: f64,
}

#[derive(Serialize)]
pub(crate) struct Rate {
    pub(crate) records_per_s: f64,
    pub(crate) mb_per_s: f64,
}

#[derive(Serialize)]
pub(crate) struct CatchUp {
    pub(crate) consumers: u32,
    pub(crate) records: u64,
    pub(crate) records_per_s: f64,
    pub(crate) mb_per_s: f64,
}

#[derive(Serialize)]
pub(crate) struct Cpu {
    pub(crate) thread: String,
    pub(crate) cpu_s: f64,
    pub(crate) share: f64,
}

impl Cpu {
    pub(crate) fn of(t: &ThreadCpu) -> Cpu {
        Cpu {
            thread: t.name.clone(),
            cpu_s: round(t.cpu.as_secs_f64(), 3),
            share: round(t.share(), 3),
        }
    }
}

#[derive(Serialize, Default)]
pub(crate) struct Server {
    pub(crate) core: u16,
    pub(crate) fsyncs: u64,
    pub(crate) bytes_written: u64,
    pub(crate) backpressure_waits: u64,
}

#[derive(Serialize)]
pub(crate) struct Latency {
    pub(crate) count: u64,
    pub(crate) p50: Option<u64>,
    pub(crate) p99: Option<u64>,
    pub(crate) p999: Option<u64>,
    pub(crate) max: Option<u64>,
}

impl Latency {
    pub(crate) fn of(h: &Histogram<u64>) -> Latency {
        let q = |q: f64| (!h.is_empty()).then(|| h.value_at_quantile(q));
        Latency {
            count: h.len(),
            p50: q(0.5),
            p99: q(0.99),
            p999: q(0.999),
            max: (!h.is_empty()).then(|| h.max()),
        }
    }
}

pub(crate) fn rate(records: u64, elapsed: Duration, message_size: u32) -> Rate {
    let per_s = if elapsed.is_zero() {
        0.0
    } else {
        records as f64 / elapsed.as_secs_f64()
    };
    Rate {
        records_per_s: round(per_s, 1),
        mb_per_s: mb(per_s, message_size),
    }
}

pub(crate) fn mb(records_per_s: f64, message_size: u32) -> f64 {
    round(records_per_s * f64::from(message_size) / 1e6, 3)
}

pub(crate) fn round(v: f64, digits: i32) -> f64 {
    let s = 10f64.powi(digits);
    (v * s).round() / s
}

impl Report {
    pub(crate) fn text(&self) -> String {
        let mut out = String::new();
        for (i, t) in self.topics.iter().enumerate() {
            if i > 0 {
                out.push('\n');
            }
            match t {
                TopicReport::Plain(p) => p.text(&mut out),
                TopicReport::Max(m) => m.text(&mut out),
            }
        }
        if self.topics.len() > 1 {
            out.push('\n');
            out.push_str(&self.comparison());
        }
        out
    }

    fn comparison(&self) -> String {
        let mut rows = Vec::new();
        let header: &[&str] = match self.topics.first() {
            Some(TopicReport::Max(_)) => &[
                "TOPIC",
                "PEAK REC/S",
                "PEAK MB/S",
                "SUSTAINABLE REC/S",
                "CATCH-UP REC/S",
                "CLIENT-BOUND",
            ],
            _ => &[
                "TOPIC",
                "PRODUCE REC/S",
                "MB/S",
                "ACK P99",
                "CONSUME REC/S",
                "E2E P99",
                "CLIENT-BOUND",
            ],
        };
        for t in &self.topics {
            rows.push(match t {
                TopicReport::Plain(p) => vec![
                    p.topic.clone(),
                    count(p.produce.records_per_s),
                    format!("{:.1}", p.produce.mb_per_s),
                    us(p.produce.ack_latency_us.p99),
                    p.consume
                        .as_ref()
                        .map_or("-".to_string(), |c| count(c.records_per_s)),
                    p.consume
                        .as_ref()
                        .map_or("-".to_string(), |c| us(c.e2e_latency_us.p99)),
                    yes_no(p.client_bound),
                ],
                TopicReport::Max(m) => vec![
                    m.topic.clone(),
                    count(m.peak.records_per_s),
                    format!("{:.1}", m.peak.mb_per_s),
                    m.sustainable
                        .as_ref()
                        .map_or("-".to_string(), |s| count(s.records_per_s)),
                    m.catch_up
                        .as_ref()
                        .map_or("-".to_string(), |c| count(c.records_per_s)),
                    yes_no(m.client_bound),
                ],
            });
        }
        table(header, &rows)
    }
}

impl PlainTopic {
    fn text(&self, out: &mut String) {
        let load = match self.rate {
            Some(r) => format!("{} records/s per producer", count(r as f64)),
            None => "as fast as possible".to_string(),
        };
        let _ = writeln!(
            out,
            "{}: {} s after {} s warmup, {}, {}, {} B values, {load}",
            self.topic,
            self.duration_s,
            self.warmup_s,
            plural(self.producers, "producer"),
            plural(self.consumers, "consumer"),
            self.message_size,
        );
        let p = &self.produce;
        let mut rows = vec![vec![
            "produced".to_string(),
            format!(
                "{} rec/s  {:.1} MB/s  errors {}  timeouts {}",
                count(p.records_per_s),
                p.mb_per_s,
                p.errors,
                p.timeouts
            ),
        ]];
        rows.push(vec!["ack latency".to_string(), latency(&p.ack_latency_us)]);
        if let Some(c) = &self.consume {
            rows.push(vec![
                "consumed".to_string(),
                format!(
                    "{} rec/s  {:.1} MB/s  errors {}  timeouts {}",
                    count(c.records_per_s),
                    c.mb_per_s,
                    c.errors,
                    c.timeouts
                ),
            ]);
            rows.push(vec!["end-to-end".to_string(), latency(&c.e2e_latency_us)]);
        }
        footer(&mut rows, &self.cpu, &self.server);
        out.push_str(&untitled(&rows));
        bound_warning(out, self.client_bound, &self.cpu);
    }
}

impl MaxTopic {
    fn text(&self, out: &mut String) {
        let cap = self
            .max_rate
            .map(|r| format!(", capped at {} records/s per producer", count(r as f64)))
            .unwrap_or_default();
        let _ = writeln!(
            out,
            "{}: --max, {}, {} B values, {} s steps{cap}",
            self.topic,
            plural(self.producers, "producer"),
            self.message_size,
            self.step_s,
        );
        let rows: Vec<Vec<String>> = self
            .steps
            .iter()
            .map(|s| {
                vec![
                    count(s.target_rate as f64),
                    count(s.acked_rate),
                    format!("{:.1}", s.mb_per_s),
                    us(s.ack_latency_us.p50),
                    us(s.ack_latency_us.p99),
                    us(s.ack_latency_us.p999),
                    format!("{:.0}%", s.producer_cpu * 100.0),
                    if s.pass { "pass" } else { "fail" }.to_string(),
                ]
            })
            .collect();
        out.push_str(&table(
            &[
                "TARGET REC/S",
                "ACKED REC/S",
                "MB/S",
                "ACK P50",
                "ACK P99",
                "ACK P999",
                "PRODUCER CPU",
                "RESULT",
            ],
            &rows,
        ));
        let mut rows = vec![vec![
            "peak".to_string(),
            format!(
                "{} rec/s  {:.1} MB/s",
                count(self.peak.records_per_s),
                self.peak.mb_per_s
            ),
        ]];
        if let Some(slo) = self.slo_us {
            let v = match &self.sustainable {
                Some(s) => format!(
                    "{} rec/s  {:.1} MB/s (ack p99 under {})",
                    count(s.records_per_s),
                    s.mb_per_s,
                    us(Some(slo))
                ),
                None => format!("none (no passing step had ack p99 under {})", us(Some(slo))),
            };
            rows.push(vec!["sustainable".to_string(), v]);
        }
        if let Some(c) = &self.live_consume {
            rows.push(vec![
                "live consumers".to_string(),
                format!(
                    "{} rec/s  {:.1} MB/s, end-to-end {}",
                    count(c.records_per_s),
                    c.mb_per_s,
                    latency(&c.e2e_latency_us)
                ),
            ]);
        }
        if let Some(c) = &self.catch_up {
            rows.push(vec![
                "catch-up read".to_string(),
                format!(
                    "{} rec/s  {:.1} MB/s ({})",
                    count(c.records_per_s),
                    c.mb_per_s,
                    plural(c.consumers, "consumer")
                ),
            ]);
        }
        footer(&mut rows, &self.cpu, &self.server);
        out.push_str(&untitled(&rows));
        if self.client_bound && !self.cpu.iter().any(|c| c.share > CLIENT_BOUND_SHARE) {
            let _ = writeln!(
                out,
                "client-bound: this is a lower bound on the server's max (a producer used over \
                 {:.0}% of a CPU during a step)",
                CLIENT_BOUND_SHARE * 100.0
            );
        } else {
            bound_warning(out, self.client_bound, &self.cpu);
        }
    }
}

fn footer(rows: &mut Vec<Vec<String>>, cpu: &[Cpu], server: &Server) {
    let cpu = cpu
        .iter()
        .map(|c| format!("{} {:.0}%", c.thread, c.share * 100.0))
        .collect::<Vec<_>>()
        .join(", ");
    rows.push(vec!["client cpu".to_string(), cpu]);
    rows.push(vec![
        "server".to_string(),
        format!(
            "core {}: {} fsyncs, {} bytes written, {} backpressure waits",
            server.core, server.fsyncs, server.bytes_written, server.backpressure_waits
        ),
    ]);
}

fn bound_warning(out: &mut String, bound: bool, cpu: &[Cpu]) {
    if bound {
        let busy: Vec<&str> = cpu
            .iter()
            .filter(|c| c.share > CLIENT_BOUND_SHARE)
            .map(|c| c.thread.as_str())
            .collect();
        let _ = writeln!(
            out,
            "client-bound: this is a lower bound on the server's max ({} over {:.0}% of a CPU)",
            busy.join(", "),
            CLIENT_BOUND_SHARE * 100.0
        );
    }
}

fn untitled(rows: &[Vec<String>]) -> String {
    let t = table(&["", ""], rows);
    t.split_once('\n')
        .map_or(t.clone(), |(_, rest)| rest.to_string())
}

fn latency(l: &Latency) -> String {
    format!(
        "p50 {}  p99 {}  p999 {}  max {}",
        us(l.p50),
        us(l.p99),
        us(l.p999),
        us(l.max)
    )
}

fn us(v: Option<u64>) -> String {
    match v {
        None => "-".to_string(),
        Some(v) if v < 1_000 => format!("{v}µs"),
        Some(v) if v < 1_000_000 => format!("{:.2}ms", v as f64 / 1e3),
        Some(v) => format!("{:.2}s", v as f64 / 1e6),
    }
}

fn count(v: f64) -> String {
    let digits = format!("{:.0}", v.max(0.0));
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out
}

fn plural(n: u32, what: &str) -> String {
    if n == 1 {
        format!("1 {what}")
    } else {
        format!("{n} {what}s")
    }
}

fn yes_no(b: bool) -> String {
    if b { "yes" } else { "no" }.to_string()
}
