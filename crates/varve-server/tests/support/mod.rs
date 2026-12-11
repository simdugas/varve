#![allow(dead_code)]
#![allow(unreachable_pub)]

pub mod crash;
pub mod e2e;
pub mod raw_client;
pub mod sim_crash;
pub mod sim_disk;
pub mod varved;

use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use varve_proto::batch::{Batch, BatchBuilder};
use varve_proto::compression::Compression;
use varve_server::storage::{Pool, PoolConfig};

pub fn capture_logs() {
    varve_server::logging::set_sink(|line| eprint!("{line}"));
}

pub fn block_on<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let mut cx = Context::from_waker(Waker::noop());
    match fut.as_mut().poll(&mut cx) {
        Poll::Ready(v) => v,
        Poll::Pending => panic!("future over the simulated disk returned Pending"),
    }
}

pub async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

pub fn pool() -> Pool {
    Pool::new(PoolConfig {
        bytes: 8 << 20,
        chunk_bytes: 4096,
        align: 4096,
        staging_percent: 25,
    })
    .expect("valid pool config")
}

pub fn batch(tag: &str, records: u32, fill: usize) -> Vec<u8> {
    let mut b = BatchBuilder::new();
    for i in 0..records {
        let mut v = format!("{tag}-{i}").into_bytes();
        v.resize(v.len() + fill, b'.');
        b.push(1_000 + i64::from(i), Some(tag.as_bytes()), Some(&v));
    }
    b.finish(Compression::None)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadBatch {
    pub base_offset: u64,
    pub append_ts: i64,
    pub values: Vec<Vec<u8>>,
}

pub fn decode(buf: &[u8]) -> Vec<ReadBatch> {
    varve_proto::batch::batches(buf)
        .map(|b| {
            let b: Batch<'_> = b.expect("read returned a valid batch");
            assert!(!b.is_padding(), "read returned a padding frame");
            let records = b.records().expect("records decode");
            ReadBatch {
                base_offset: b.header().base_offset,
                append_ts: b.header().append_ts,
                values: records
                    .iter()
                    .map(|r| r.value.expect("value").to_vec())
                    .collect(),
            }
        })
        .collect()
}

#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }

    pub fn chance(&mut self, num: u64, den: u64) -> bool {
        self.below(den) < num
    }
}
