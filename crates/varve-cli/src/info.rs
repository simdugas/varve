use serde::Serialize;
use varve_client::{Address, HistogramStats};

use crate::args::{Args, Offsets, Output, Stats};
use crate::output::{table, write_stdout};
use crate::util::{Failure, address, connect, offsets_of};

pub(crate) fn emit<T: Serialize>(
    args: &Args,
    json: &T,
    text: impl FnOnce() -> String,
) -> Result<u8, Failure> {
    let out = match args.output {
        Output::Json => serde_json::to_string(json).expect("plain structs serialize") + "\n",
        Output::Text => text(),
    };
    write_stdout(out.as_bytes())?;
    Ok(0)
}

#[derive(Serialize)]
struct TopicsJson {
    topics: Vec<TopicJson>,
}

#[derive(Serialize)]
struct TopicJson {
    topic: String,
    core: u16,
    endpoint: String,
}

pub(crate) async fn topics(args: &Args) -> Result<u8, Failure> {
    let uds = matches!(address(&args.addr)?, Address::Uds(_));
    let client = connect(args).await?;
    let m = client
        .metadata()
        .await
        .map_err(|e| Failure::client("reading metadata", &e))?;
    let topics: Vec<TopicJson> = m
        .topics
        .iter()
        .map(|(topic, core)| {
            let info = m.cores.iter().find(|c| c.core == *core);
            TopicJson {
                topic: topic.clone(),
                core: *core,
                endpoint: info
                    .map(|i| if uds { i.uds.clone() } else { i.tcp.clone() })
                    .unwrap_or_default(),
            }
        })
        .collect();
    let rows: Vec<Vec<String>> = topics
        .iter()
        .map(|t| vec![t.topic.clone(), t.core.to_string(), t.endpoint.clone()])
        .collect();
    emit(args, &TopicsJson { topics }, || {
        table(&["TOPIC", "CORE", "ENDPOINT"], &rows)
    })
}

#[derive(Serialize)]
struct OffsetsJson<'a> {
    topic: &'a str,
    start: u64,
    end: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    consumer: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    committed: Option<Option<u64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lag: Option<Option<u64>>,
}

pub(crate) async fn offsets(args: &Args, o: &Offsets) -> Result<u8, Failure> {
    let client = connect(args).await?;
    let r = offsets_of(&client, &o.topic, o.name.as_deref()).await?;
    let lag = r.committed.map(|c| r.end.saturating_sub(c));
    let json = OffsetsJson {
        topic: &o.topic,
        start: r.log_start,
        end: r.end,
        consumer: o.name.as_deref(),
        committed: o.name.as_ref().map(|_| r.committed),
        lag: o.name.as_ref().map(|_| lag),
    };
    let dash = |v: Option<u64>| v.map_or("-".to_string(), |v| v.to_string());
    emit(args, &json, || {
        let mut row = vec![o.topic.clone(), r.log_start.to_string(), r.end.to_string()];
        if o.name.is_some() {
            row.push(dash(r.committed));
            row.push(dash(lag));
            table(&["TOPIC", "START", "END", "COMMITTED", "LAG"], &[row])
        } else {
            table(&["TOPIC", "START", "END"], &[row])
        }
    })
}

#[derive(Serialize)]
struct StatsJson {
    cores: Vec<CoreJson>,
}

#[derive(Serialize)]
struct CoreJson {
    core: u16,
    counters: Vec<CounterJson>,
    histograms: Vec<HistogramJson>,
}

#[derive(Serialize)]
struct CounterJson {
    name: String,
    label: String,
    value: u64,
}

#[derive(Serialize)]
struct HistogramJson {
    name: String,
    label: String,
    count: u64,
    sum: u64,
    p50: Option<u64>,
    p99: Option<u64>,
    p999: Option<u64>,
    max: Option<u64>,
}

impl HistogramJson {
    fn new(h: &HistogramStats) -> HistogramJson {
        let bound = |b: Option<u64>| b.filter(|&b| b != u64::MAX);
        HistogramJson {
            name: h.name.clone(),
            label: h.label.clone(),
            count: h.buckets.iter().map(|b| b.1).sum(),
            sum: h.sum,
            p50: bound(quantile(h, 0.5)),
            p99: bound(quantile(h, 0.99)),
            p999: bound(quantile(h, 0.999)),
            max: bound(h.buckets.iter().rev().find(|b| b.1 > 0).map(|b| b.0)),
        }
    }
}

fn quantile(h: &HistogramStats, q: f64) -> Option<u64> {
    let total: u64 = h.buckets.iter().map(|b| b.1).sum();
    if total == 0 {
        return None;
    }
    let rank = ((q * total as f64).ceil() as u64).max(1);
    let mut seen = 0;
    for &(bound, count) in &h.buckets {
        seen += count;
        if seen >= rank {
            return Some(bound);
        }
    }
    h.buckets.last().map(|b| b.0)
}

fn metric(name: &str, label: &str) -> String {
    if label.is_empty() {
        name.to_string()
    } else {
        format!("{name}{{{label}}}")
    }
}

pub(crate) async fn stats(args: &Args, s: &Stats) -> Result<u8, Failure> {
    let client = connect(args).await?;
    let cores: Vec<u16> = match s.core {
        Some(c) => vec![c],
        None => client
            .metadata()
            .await
            .map_err(|e| Failure::client("reading metadata", &e))?
            .cores
            .iter()
            .map(|c| c.core)
            .collect(),
    };
    let mut out = Vec::new();
    for core in cores {
        let st = client
            .stats(core)
            .await
            .map_err(|e| Failure::client(&format!("reading the stats of core {core}"), &e))?;
        out.push(CoreJson {
            core: st.core,
            counters: st
                .counters
                .iter()
                .map(|(name, label, value)| CounterJson {
                    name: name.clone(),
                    label: label.clone(),
                    value: *value,
                })
                .collect(),
            histograms: st.histograms.iter().map(HistogramJson::new).collect(),
        });
    }
    let json = StatsJson { cores: out };
    emit(args, &json, || {
        let show = |v: Option<u64>, count: u64| match v {
            Some(v) => v.to_string(),
            None if count == 0 => "-".to_string(),
            None => "inf".to_string(),
        };
        let mut text = String::new();
        for (i, c) in json.cores.iter().enumerate() {
            if i > 0 {
                text.push('\n');
            }
            text.push_str(&format!("core {}\n", c.core));
            let mut rows: Vec<Vec<String>> = c
                .counters
                .iter()
                .map(|k| vec![metric(&k.name, &k.label), k.value.to_string()])
                .collect();
            rows.extend(c.histograms.iter().map(|h| {
                vec![
                    metric(&h.name, &h.label),
                    format!(
                        "count={} p50={} p99={} p999={} max={}",
                        h.count,
                        show(h.p50, h.count),
                        show(h.p99, h.count),
                        show(h.p999, h.count),
                        show(h.max, h.count),
                    ),
                ]
            }));
            text.push_str(&table(&["METRIC", "VALUE"], &rows));
        }
        text
    })
}
