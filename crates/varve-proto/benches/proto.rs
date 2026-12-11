use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use varve_proto::batch::{Batch, BatchBuilder, stamp};
use varve_proto::compression::Compression;
use varve_proto::crc32c::{crc32c_hardware, crc32c_software};

fn bytes(len: usize, compressible: bool, seed: u64) -> Vec<u8> {
    if compressible {
        return b"sensor=42 temp=21.5C status=ok "
            .iter()
            .copied()
            .cycle()
            .take(len)
            .collect();
    }
    let mut x = seed.max(1);
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn batch(records: usize, value_len: usize, compressible: bool, codec: Compression) -> Vec<u8> {
    let mut b = BatchBuilder::new();
    for i in 0..records {
        let key = (i as u64).to_le_bytes();
        let value = bytes(value_len, compressible, i as u64 + 1);
        b.push(1_700_000_000_000_000 + i as i64, Some(&key), Some(&value));
    }
    b.finish(codec)
}

const SHAPES: [(usize, usize); 3] = [(1, 100), (100, 100), (64, 1024)];

fn crc(c: &mut Criterion) {
    let mut g = c.benchmark_group("crc32c");
    for len in [64usize, 4096, 1 << 20] {
        let data = bytes(len, false, 7);
        g.throughput(Throughput::Bytes(len as u64));
        if crc32c_hardware(0, &[]).is_some() {
            g.bench_with_input(BenchmarkId::new("hardware", len), &data, |b, d| {
                b.iter(|| crc32c_hardware(0, black_box(d)))
            });
        }
        g.bench_with_input(BenchmarkId::new("software", len), &data, |b, d| {
            b.iter(|| crc32c_software(0, black_box(d)))
        });
    }
    g.finish();
}

fn encode(c: &mut Criterion) {
    let mut g = c.benchmark_group("batch_encode");
    for (records, value_len) in SHAPES {
        let key = |i: usize| (i as u64).to_le_bytes();
        let values: Vec<Vec<u8>> = (0..records)
            .map(|i| bytes(value_len, false, i as u64 + 1))
            .collect();
        g.throughput(Throughput::Bytes((records * value_len) as u64));
        let id = format!("{records}x{value_len}B");
        g.bench_function(BenchmarkId::new("none", &id), |b| {
            b.iter(|| {
                let mut bb = BatchBuilder::new();
                for (i, v) in values.iter().enumerate() {
                    bb.push(i as i64, Some(&key(i)), Some(v));
                }
                bb.finish(Compression::None)
            })
        });
    }
    g.finish();
}

fn parse(c: &mut Criterion) {
    let mut g = c.benchmark_group("batch_parse");
    for (records, value_len) in SHAPES {
        let buf = batch(records, value_len, false, Compression::None);
        let id = format!("{records}x{value_len}B");
        g.throughput(Throughput::Bytes(buf.len() as u64));
        g.bench_with_input(BenchmarkId::new("parse", &id), &buf, |b, buf| {
            b.iter(|| Batch::parse(black_box(buf)).unwrap().next_offset())
        });
        g.bench_with_input(BenchmarkId::new("parse_and_decode", &id), &buf, |b, buf| {
            b.iter(|| {
                let batch = Batch::parse(black_box(buf)).unwrap();
                let records = batch.records().unwrap();
                records
                    .iter()
                    .map(|r| r.value.map_or(0, <[u8]>::len))
                    .sum::<usize>()
            })
        });
        g.bench_with_input(
            BenchmarkId::new("parse_and_decode_once", &id),
            &buf,
            |b, buf| {
                b.iter(|| {
                    let batch = Batch::parse(black_box(buf)).unwrap();
                    let mut sum = 0;
                    batch
                        .for_each_record(|r| sum += r.value.map_or(0, <[u8]>::len))
                        .unwrap();
                    sum
                })
            },
        );
    }
    g.finish();
}

fn stamping(c: &mut Criterion) {
    let mut g = c.benchmark_group("batch_stamp");
    for (records, value_len) in SHAPES {
        let buf = batch(records, value_len, false, Compression::None);
        g.throughput(Throughput::Bytes(buf.len() as u64));
        g.bench_function(format!("{records}x{value_len}B"), |b| {
            let mut buf = buf.clone();
            let mut offset = 0u64;
            b.iter(|| {
                offset += records as u64;
                stamp(black_box(&mut buf), offset, 1_700_000_000_000_000).unwrap()
            })
        });
    }
    g.finish();
}

fn lz4(c: &mut Criterion) {
    let mut g = c.benchmark_group("lz4");
    let (records, value_len) = (64, 1024);
    let raw = (records * value_len) as u64;
    for (name, compressible) in [("text", true), ("random", false)] {
        g.throughput(Throughput::Bytes(raw));
        let values: Vec<Vec<u8>> = (0..records)
            .map(|i| bytes(value_len, compressible, i as u64 + 1))
            .collect();
        g.bench_function(BenchmarkId::new("encode", name), |b| {
            b.iter(|| {
                let mut bb = BatchBuilder::new();
                for (i, v) in values.iter().enumerate() {
                    bb.push(i as i64, None, Some(v));
                }
                bb.finish(Compression::Lz4)
            })
        });
        let buf = batch(records, value_len, compressible, Compression::Lz4);
        g.bench_with_input(BenchmarkId::new("decode", name), &buf, |b, buf| {
            b.iter(|| {
                let batch = Batch::parse(black_box(buf)).unwrap();
                let records = batch.records().unwrap();
                records
                    .iter()
                    .map(|r| r.value.map_or(0, <[u8]>::len))
                    .sum::<usize>()
            })
        });
    }
    g.finish();
}

criterion_group!(benches, crc, encode, parse, stamping, lz4);
criterion_main!(benches);
