#![allow(async_fn_in_trait)]

mod support;

use std::future::Future;
use std::io;
use std::path::PathBuf;

use monoio::buf::{IoBuf, IoBufMut};
use support::sim_disk::SimDisk;
use support::{batch, decode, yield_once};
use varve_server::storage::{
    AlignedBuf, Backend, BackendFile, FileBackend, Log, LogConfig, MemoryBackend, Pool, PoolConfig,
};

trait Fixture {
    type B: Backend;
    async fn open(&self) -> Self::B;
}

struct Sim(SimDisk);

impl Fixture for Sim {
    type B = SimDisk;
    async fn open(&self) -> SimDisk {
        self.0.clone()
    }
}

struct Memory(MemoryBackend);

impl Fixture for Memory {
    type B = MemoryBackend;
    async fn open(&self) -> MemoryBackend {
        self.0.clone()
    }
}

struct File(PathBuf);

impl Fixture for File {
    type B = FileBackend;
    async fn open(&self) -> FileBackend {
        FileBackend::open(&self.0)
            .await
            .expect("O_DIRECT file backend opens under target/ (needs a filesystem with O_DIRECT)")
    }
}

fn sim() -> Sim {
    Sim(SimDisk::new(4096))
}

fn memory() -> Memory {
    Memory(MemoryBackend::new(4096))
}

fn file(test: &str) -> File {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("backend-contract")
        .join(test);
    match std::fs::remove_dir_all(&dir) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => panic!("clean {dir:?}: {e}"),
        _ => {}
    }
    std::fs::create_dir_all(&dir).expect("create test directory");
    File(dir)
}

fn run<F: Future>(fut: F) -> F::Output {
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .build()
        .expect("io_uring runtime")
        .block_on(fut)
}

fn pattern(block: usize, tags: &[u8]) -> AlignedBuf {
    let mut buf = AlignedBuf::zeroed(block * tags.len(), block);
    for (chunk, &t) in buf.as_mut_slice().chunks_mut(block).zip(tags) {
        chunk.fill(t);
    }
    buf
}

async fn read<F: BackendFile>(file: &F, pos: u64, len: usize, align: usize) -> Vec<u8> {
    let (res, buf) = file
        .read_exact_at(AlignedBuf::zeroed(len, align), pos)
        .await;
    res.expect("read");
    buf.as_slice().to_vec()
}

async fn write<F: BackendFile>(file: &F, buf: AlignedBuf, pos: u64) {
    let (res, _) = file.write_all_at(buf, pos).await;
    res.expect("write");
}

macro_rules! contract {
    ($($test:ident),* $(,)?) => {
        mod sim {
            $(#[test] fn $test() { super::run(super::$test(super::sim())) })*
        }
        mod memory {
            $(#[test] fn $test() { super::run(super::$test(super::memory())) })*
        }
        mod file {
            $(#[test] fn $test() {
                super::run(super::$test(super::file(stringify!($test))))
            })*
        }
    };
}

contract!(
    block_size_is_a_power_of_two_of_at_least_4k,
    create_preallocates_zeroes,
    names_are_exclusive_and_must_exist,
    writes_read_back_and_extend_the_file,
    reads_past_the_end_fail,
    unaligned_io_is_rejected,
    set_len_truncates_and_extends_with_zeroes,
    list_shows_created_and_not_removed_files,
    synced_data_survives_reopening,
    a_log_round_trips_across_rolls_and_reopening,
    appends_go_on_while_a_sync_runs,
);

async fn block_size_is_a_power_of_two_of_at_least_4k<X: Fixture>(x: X) {
    let b = x.open().await.block_size();
    assert!(b.is_power_of_two(), "block size {b}");
    assert!(b >= 4096, "block size {b}");
}

async fn create_preallocates_zeroes<X: Fixture>(x: X) {
    let be = x.open().await;
    let b = be.block_size();
    let f = be.create("a.log", 3 * b as u64).await.unwrap();
    assert_eq!(f.len().await.unwrap(), 3 * b as u64);
    assert!(read(&f, 0, 3 * b, b).await.iter().all(|&x| x == 0));
    let empty = be.create("b.log", 0).await.unwrap();
    assert_eq!(empty.len().await.unwrap(), 0);
}

async fn names_are_exclusive_and_must_exist<X: Fixture>(x: X) {
    let be = x.open().await;
    be.create("a.log", 4096).await.unwrap();
    let err = be.create("a.log", 4096).await.err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    let err = be.open("missing.log").await.err().unwrap();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
    let err = be.remove("missing.log").await.unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
}

async fn writes_read_back_and_extend_the_file<X: Fixture>(x: X) {
    let be = x.open().await;
    let b = be.block_size();
    let f = be.create("a.log", 2 * b as u64).await.unwrap();
    write(&f, pattern(b, &[7]), b as u64).await;
    let got = read(&f, 0, 2 * b, b).await;
    assert!(got[..b].iter().all(|&x| x == 0));
    assert!(got[b..].iter().all(|&x| x == 7));

    write(&f, pattern(b, &[1, 2]), 3 * b as u64).await;
    assert_eq!(f.len().await.unwrap(), 5 * b as u64);
    let got = read(&f, 2 * b as u64, 3 * b, b).await;
    assert!(got[..b].iter().all(|&x| x == 0));
    assert!(got[b..2 * b].iter().all(|&x| x == 1));
    assert!(got[2 * b..].iter().all(|&x| x == 2));

    let (res, _) = f.write_all_at(pattern(b, &[9, 9, 9]).slice(0..b), 0).await;
    res.unwrap();
    let (res, buf) = f
        .read_exact_at(AlignedBuf::zeroed(3 * b, b).slice_mut(0..b), 0)
        .await;
    res.unwrap();
    assert!(buf.into_inner().as_slice()[..b].iter().all(|&x| x == 9));
}

async fn reads_past_the_end_fail<X: Fixture>(x: X) {
    let be = x.open().await;
    let b = be.block_size();
    let f = be.create("a.log", 2 * b as u64).await.unwrap();
    for (pos, len) in [(2 * b, b), (b, 2 * b), (4 * b, b)] {
        let (res, _) = f
            .read_exact_at(AlignedBuf::zeroed(len, b), pos as u64)
            .await;
        assert_eq!(
            res.unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof,
            "read of {len} at {pos}"
        );
    }
}

async fn unaligned_io_is_rejected<X: Fixture>(x: X) {
    let be = x.open().await;
    let b = be.block_size();
    let f = be.create("a.log", 4 * b as u64).await.unwrap();
    let bad_pos = (b / 2) as u64;

    let (res, _) = f.write_all_at(pattern(b, &[1]), bad_pos).await;
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    let (res, _) = f.write_all_at(pattern(b, &[1]).slice(0..b / 2), 0).await;
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    let (res, _) = f.write_all_at(pattern(b, &[1, 1]).slice(1..b + 1), 0).await;
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::InvalidInput);

    let (res, _) = f.read_exact_at(AlignedBuf::zeroed(b, b), bad_pos).await;
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    let (res, _) = f
        .read_exact_at(AlignedBuf::zeroed(b, b).slice_mut(0..b / 2), 0)
        .await;
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::InvalidInput);
    let (res, _) = f
        .read_exact_at(AlignedBuf::zeroed(2 * b, b).slice_mut(1..b + 1), 0)
        .await;
    assert_eq!(res.unwrap_err().kind(), io::ErrorKind::InvalidInput);

    assert!(read(&f, 0, 4 * b, b).await.iter().all(|&x| x == 0));
}

async fn set_len_truncates_and_extends_with_zeroes<X: Fixture>(x: X) {
    let be = x.open().await;
    let b = be.block_size();
    let f = be.create("a.log", 2 * b as u64).await.unwrap();
    write(&f, pattern(b, &[5, 6]), 0).await;
    f.set_len(b as u64).await.unwrap();
    assert_eq!(f.len().await.unwrap(), b as u64);
    f.set_len(3 * b as u64).await.unwrap();
    f.sync_data().await.unwrap();
    assert_eq!(f.len().await.unwrap(), 3 * b as u64);
    let got = read(&f, 0, 3 * b, b).await;
    assert!(got[..b].iter().all(|&x| x == 5));
    assert!(got[b..].iter().all(|&x| x == 0), "truncated bytes are gone");
}

async fn list_shows_created_and_not_removed_files<X: Fixture>(x: X) {
    let be = x.open().await;
    assert!(be.list().await.unwrap().is_empty());
    be.create("00000000000000000000.log", 4096).await.unwrap();
    be.create("00000000000000000000.idx", 0).await.unwrap();
    be.create("00000000000000000042.log", 4096).await.unwrap();
    be.remove("00000000000000000000.log").await.unwrap();
    be.sync_dir().await.unwrap();
    let mut names = be.list().await.unwrap();
    names.sort();
    assert_eq!(
        names,
        ["00000000000000000000.idx", "00000000000000000042.log"]
    );
}

async fn synced_data_survives_reopening<X: Fixture>(x: X) {
    let b = {
        let be = x.open().await;
        let b = be.block_size();
        let f = be.create("a.log", 2 * b as u64).await.unwrap();
        write(&f, pattern(b, &[3, 4]), 0).await;
        f.sync_data().await.unwrap();
        be.sync_dir().await.unwrap();
        b
    };
    let be = x.open().await;
    assert_eq!(be.list().await.unwrap(), ["a.log"]);
    let f = be.open("a.log").await.unwrap();
    assert_eq!(f.len().await.unwrap(), 2 * b as u64);
    let got = read(&f, 0, 2 * b, b).await;
    assert!(got[..b].iter().all(|&x| x == 3));
    assert!(got[b..].iter().all(|&x| x == 4));
}

async fn a_log_round_trips_across_rolls_and_reopening<X: Fixture>(x: X) {
    let block = x.open().await.block_size();
    let config = LogConfig {
        segment_bytes: 8 * block as u64,
        index_interval: block as u32,
        force_truncate: false,
    };
    let pool = Pool::new(PoolConfig {
        bytes: 32 * block,
        chunk_bytes: 2 * block,
        align: block,
        staging_percent: 25,
    })
    .unwrap();
    let mut sizes = 0;
    {
        let mut log = Log::open(x.open().await, config.clone(), &pool)
            .await
            .unwrap();
        for i in 0..40u32 {
            let b = batch(&format!("b{i}"), 1 + i % 3, 300);
            sizes += 1 + i % 3;
            log.append(&b, i64::from(i)).await.unwrap();
            if i % 4 == 3 {
                log.sync().await.unwrap();
            }
        }
        assert_eq!(log.sync().await.unwrap(), u64::from(sizes));
    }
    let names = x.open().await.list().await.unwrap();
    assert!(
        names.iter().filter(|n| n.ends_with(".log")).count() > 1,
        "the log rolled: {names:?}"
    );

    let log = Log::open(x.open().await, config, &pool).await.unwrap();
    assert_eq!(log.next_offset(), u64::from(sizes));
    let got = decode(&log.read(0, usize::MAX).await.unwrap());
    assert_eq!(got.len(), 40);
    let mut next = 0;
    for (i, b) in got.iter().enumerate() {
        assert_eq!(b.base_offset, next);
        assert_eq!(b.append_ts, i as i64);
        assert_eq!(b.values.len() as u32, 1 + i as u32 % 3);
        assert!(b.values[0].starts_with(format!("b{i}-0").as_bytes()));
        next += b.values.len() as u64;
    }
}

async fn appends_go_on_while_a_sync_runs<X: Fixture>(x: X)
where
    <X::B as Backend>::File: 'static,
{
    let block = x.open().await.block_size();
    let config = LogConfig {
        segment_bytes: 64 * block as u64,
        index_interval: block as u32,
        force_truncate: false,
    };
    let pool = Pool::new(PoolConfig {
        bytes: 64 * block,
        chunk_bytes: 2 * block,
        align: block,
        staging_percent: 50,
    })
    .unwrap();
    let mut appended = 0u32;
    let mut durable = 0;
    {
        let mut log = Log::open(x.open().await, config.clone(), &pool)
            .await
            .unwrap();
        for round in 0..5u32 {
            for i in 0..4u32 {
                log.append(&batch(&format!("r{round}-{i}"), 2, 900), 1)
                    .await
                    .unwrap();
                appended += 1;
            }
            let job = log.begin_sync().await.unwrap().unwrap();
            let covered = log.next_offset();
            let running = monoio::spawn(job.run());
            for i in 0..3u32 {
                yield_once().await;
                log.append(&batch(&format!("d{round}-{i}"), 2, 900), 1)
                    .await
                    .unwrap();
                appended += 1;
            }
            assert_eq!(
                decode(&log.read(0, usize::MAX).await.unwrap()).len() as u32,
                appended
            );
            running.await.unwrap();
            durable = log.finish_sync().await.unwrap();
            assert_eq!(durable, covered);
        }
        assert!(log.next_offset() > durable);
        assert_eq!(log.sync().await.unwrap(), u64::from(appended) * 2);
    }
    let log = Log::open(x.open().await, config, &pool).await.unwrap();
    let got = decode(&log.read(0, usize::MAX).await.unwrap());
    assert_eq!(got.len() as u32, appended);
    for (i, b) in got.iter().enumerate() {
        assert_eq!(b.base_offset, 2 * i as u64);
    }
}
