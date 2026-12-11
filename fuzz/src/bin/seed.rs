use std::fs;
use std::path::Path;

use varve_proto::batch::{BatchBuilder, BatchHeader, HEADER_LEN, LEN_PREFIX, stamp, write_padding};
use varve_proto::compression::Compression;
use varve_proto::error::{DecodeError, ErrorCode};
use varve_proto::protocol::*;

const EP: Endpoint<'static> = Endpoint {
    core: 1,
    tcp: "127.0.0.1:7401",
    uds: "/run/varve/core-1.sock",
};

fn batch(values: &[&[u8]], codec: Compression) -> Vec<u8> {
    let mut b = BatchBuilder::new();
    for (i, v) in values.iter().enumerate() {
        let key = (i % 2 == 0).then_some(&b"key"[..]);
        b.push(1_000 + i as i64, key, Some(v));
    }
    b.finish(codec)
}

fn edited(mut b: Vec<u8>, edit: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    edit(&mut b);
    let h = BatchHeader::read(&b).expect("a header");
    stamp(&mut b, h.base_offset, h.append_ts).expect("edit kept batch_len");
    b
}

fn golden() -> Vec<u8> {
    let record = [0x05, 0x0A, 0x00, 0x02, b'k', 0x01];
    let header = BatchHeader {
        base_offset: 7,
        batch_len: (HEADER_LEN - LEN_PREFIX + record.len()) as u32,
        magic: 1,
        crc32c: 0,
        attributes: 0,
        record_count: 1,
        first_ts: 1000,
        max_ts: 1005,
        append_ts: 42,
        producer_id: 0,
        producer_seq: 0,
    };
    let mut h = [0u8; HEADER_LEN];
    header.write(&mut h);
    edited([&h[..], &record].concat(), |_| {})
}

fn rejected() -> Vec<Vec<u8>> {
    let sample = || batch(&[b"a", b"bb"], Compression::None);
    let attrs = |v: u16| move |b: &mut Vec<u8>| b[17..19].copy_from_slice(&v.to_le_bytes());
    let mut padding = vec![0u8; 128];
    write_padding(&mut padding);
    vec![
        edited(sample(), |b| b[12] = 2),
        edited(sample(), attrs(1 << 5)),
        edited(sample(), attrs(2)),
        edited(sample(), |b| b[19..23].copy_from_slice(&3u32.to_le_bytes())),
        edited(padding, |b| b[19..23].copy_from_slice(&1u32.to_le_bytes())),
        edited(BatchBuilder::new().finish(Compression::None), |b| {
            b.extend_from_slice(&u32::MAX.to_le_bytes());
            b.extend_from_slice(&[0x10, b'a']);
            let len = (b.len() - LEN_PREFIX) as u32;
            b[8..12].copy_from_slice(&len.to_le_bytes());
            b[17..19].copy_from_slice(&1u16.to_le_bytes());
            b[19..23].copy_from_slice(&1u32.to_le_bytes());
        }),
    ]
}

fn batches() -> Vec<Vec<u8>> {
    let long = vec![b'x'; 600];
    let mut control = BatchBuilder::new_control();
    control.push(5, Some(b"consumer"), Some(&42u64.to_le_bytes()));
    let mut padding = vec![0u8; 200];
    write_padding(&mut padding);
    let mut nulls = BatchBuilder::new();
    nulls.push(-3, None, None);
    nulls.push(4, Some(b""), Some(b""));
    let two = [
        batch(&[b"a"], Compression::None),
        batch(&[b"b", b"cc"], Compression::Lz4),
    ]
    .concat();
    let mut all = vec![
        golden(),
        BatchBuilder::new().finish(Compression::None),
        batch(&[b"a", b"bb"], Compression::None),
        batch(&[&long, &long, b"tail"], Compression::Lz4),
        control.finish(Compression::None),
        nulls.finish(Compression::None),
        padding,
        two,
    ];
    all.extend(rejected());
    all
}

fn bodies(requests: bool) -> Vec<(ApiKey, Vec<u8>)> {
    let fetched = batch(&[b"v"], Compression::None);
    let mut out = Vec::new();
    let mut put = |api: ApiKey, f: &dyn Fn(&mut Vec<u8>)| {
        let mut b = Vec::new();
        f(&mut b);
        out.push((api, b));
    };
    if requests {
        put(ApiKey::Handshake, &|b| {
            HandshakeRequest {
                versions: SUPPORTED_VERSIONS.to_vec(),
            }
            .encode(b)
        });
        put(ApiKey::Metadata, &|b| {
            MetadataRequest {
                topics: vec!["t", "u"],
            }
            .encode(b)
        });
        put(ApiKey::Produce, &|b| {
            ProduceRequest {
                entries: vec![ProduceEntry {
                    topic: "t",
                    batch: &fetched,
                }],
            }
            .encode(b)
        });
        put(ApiKey::Fetch, &|b| {
            FetchRequest {
                topic: "t",
                consumer: "c",
                offset: 3,
                min_bytes: 1,
                max_bytes: 1 << 20,
                max_wait_ms: 500,
                commit: Some(2),
            }
            .encode(b)
        });
        put(ApiKey::Commit, &|b| {
            CommitRequest {
                topic: "t",
                consumer: "c",
                offset: 9,
            }
            .encode(b)
        });
        put(ApiKey::ListOffsets, &|b| {
            ListOffsetsRequest {
                consumer: "c",
                topics: vec!["t"],
            }
            .encode(b)
        });
        put(ApiKey::Stats, &|b| StatsRequest {}.encode(b));
    } else {
        put(ApiKey::Handshake, &|b| {
            HandshakeResponse {
                versions: vec![
                    ApiVersion {
                        api_key: 0,
                        version: Ok(0),
                    },
                    ApiVersion {
                        api_key: 99,
                        version: Err(TopicError::UnsupportedVersion),
                    },
                ],
            }
            .encode(b)
        });
        put(ApiKey::Metadata, &|b| {
            MetadataResponse {
                cores: vec![EP],
                topics: vec![
                    TopicMetadata {
                        name: "t",
                        core: Ok(1),
                    },
                    TopicMetadata {
                        name: "x",
                        core: Err(TopicError::UnknownTopic),
                    },
                ],
            }
            .encode(b)
        });
        put(ApiKey::Produce, &|b| {
            ProduceResponse {
                results: vec![
                    Ok(10),
                    Err(TopicError::NotOwner(EP)),
                    Err(TopicError::CorruptBatch),
                ],
            }
            .encode(b)
        });
        put(ApiKey::Fetch, &|b| {
            FetchResponse {
                result: Ok(FetchData {
                    log_start: 0,
                    end_offset: 1,
                    batches: &fetched,
                }),
            }
            .encode(b)
        });
        put(ApiKey::Fetch, &|b| {
            FetchResponse {
                result: Err(TopicError::OffsetOutOfRange { log_start: 77 }),
            }
            .encode(b)
        });
        put(ApiKey::Commit, &|b| {
            CommitResponse { result: Ok(()) }.encode(b)
        });
        put(ApiKey::Commit, &|b| {
            CommitResponse {
                result: Err(TopicError::ConsumerBusy),
            }
            .encode(b)
        });
        put(ApiKey::ListOffsets, &|b| {
            ListOffsetsResponse {
                topics: vec![
                    TopicOffsets {
                        topic: "t",
                        range: Ok(OffsetRange {
                            log_start: 1,
                            end: 5,
                            committed: Some(3),
                        }),
                    },
                    TopicOffsets {
                        topic: "u",
                        range: Ok(OffsetRange {
                            log_start: 0,
                            end: 0,
                            committed: None,
                        }),
                    },
                ],
            }
            .encode(b)
        });
        put(ApiKey::Stats, &|b| {
            StatsResponse {
                core: 0,
                counters: vec![Counter {
                    name: "produce_records",
                    label: "t",
                    value: 12,
                }],
                histograms: vec![Histogram {
                    name: "produce_latency_us",
                    label: "",
                    sum: 300,
                    buckets: vec![
                        Bucket {
                            upper_bound: 100,
                            count: 2,
                        },
                        Bucket {
                            upper_bound: u64::MAX,
                            count: 3,
                        },
                    ],
                }],
            }
            .encode(b)
        });
    }
    out
}

#[derive(Debug)]
struct Raw<'a>(&'a [u8]);

impl<'a> Message<'a> for Raw<'a> {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.0);
    }
    fn decode(body: &'a [u8]) -> Result<Self, DecodeError> {
        Ok(Raw(body))
    }
}

fn frames() -> Vec<Vec<u8>> {
    let mut requests = Vec::new();
    for (i, (api, body)) in bodies(true).iter().enumerate() {
        let header = RequestHeader {
            api_key: *api as u16,
            api_version: 0,
            correlation_id: i as u32,
        };
        write_request(&mut requests, &header, &Raw(body));
    }
    let mut responses = Vec::new();
    for (api, body) in &bodies(false) {
        let header = ResponseHeader {
            correlation_id: *api as u32,
            error_code: ErrorCode::None,
        };
        write_response(&mut responses, &header, &Raw(body));
    }
    write_response_error(&mut responses, 3, ErrorCode::ShuttingDown);
    let max_len = (1u32 << 20).to_le_bytes();
    vec![
        [&max_len[..], &requests].concat(),
        [&max_len[..], &responses].concat(),
    ]
}

fn write(target: &str, inputs: impl IntoIterator<Item = Vec<u8>>) {
    let dir = Path::new("corpus").join(target);
    fs::create_dir_all(&dir).expect("create the corpus directory");
    let mut n = 0;
    for (i, input) in inputs.into_iter().enumerate() {
        fs::write(dir.join(format!("seed-{i:02}")), input).expect("write a seed");
        n += 1;
    }
    println!("{target}: {n} seeds");
}

fn main() {
    write(
        "batch",
        batches()
            .into_iter()
            .flat_map(|b| [[&[0u8][..], &b].concat(), [&[7u8][..], &b].concat()]),
    );
    write(
        "request",
        bodies(true)
            .into_iter()
            .map(|(api, b)| [&[api as u8][..], &b].concat()),
    );
    write(
        "response",
        bodies(false)
            .into_iter()
            .map(|(api, b)| [&[api as u8][..], &b].concat()),
    );
    write("frame", frames());
}
