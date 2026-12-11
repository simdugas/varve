mod support;

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use varve_proto::batch::{BatchBuilder, HEADER_LEN, write_padding};
use varve_proto::compression::Compression;

use support::sim_disk::SimDisk;
use support::{batch, block_on, decode, pool};
use varve_server::storage::{
    Backend, Log, LogConfig, MemoryBackend, Pool, PoolConfig, SegmentBudget, SegmentInfo,
    StorageError,
};

const BLOCK: usize = 512;

fn config() -> LogConfig {
    LogConfig {
        segment_bytes: 64 * BLOCK as u64,
        index_interval: BLOCK as u32,
        force_truncate: false,
    }
}

fn values(tag: &str, n: u32) -> Vec<Vec<u8>> {
    (0..n).map(|i| format!("{tag}-{i}").into_bytes()).collect()
}

#[test]
fn appends_get_consecutive_offsets_and_are_readable() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!(log.next_offset(), 0);
        assert_eq!(log.log_start_offset(), 0);

        assert_eq!(log.append(&batch("a", 3, 0), 10).await.unwrap(), 0);
        assert_eq!(log.append(&batch("b", 2, 0), 11).await.unwrap(), 3);
        assert_eq!(log.next_offset(), 5);

        let got = decode(&log.read(0, usize::MAX).await.unwrap());
        assert_eq!(got.len(), 2);
        assert_eq!((got[0].base_offset, got[0].append_ts), (0, 10));
        assert_eq!(got[0].values, values("a", 3));
        assert_eq!((got[1].base_offset, got[1].append_ts), (3, 11));
        assert_eq!(got[1].values, values("b", 2));
        disk.assert_no_violations();
    });
}

#[test]
fn synced_batches_survive_a_crash_and_unsynced_ones_do_not() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        log.append(&batch("a", 3, 0), 10).await.unwrap();
        assert_eq!(log.sync().await.unwrap(), 3);
        assert_eq!(log.durable_offset(), 3);
        log.append(&batch("b", 2, 0), 11).await.unwrap();
        drop(log);
        disk.crash();

        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!(log.next_offset(), 3);
        let got = decode(&log.read(0, usize::MAX).await.unwrap());
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].values, values("a", 3));

        assert_eq!(log.append(&batch("c", 1, 0), 12).await.unwrap(), 3);
        log.sync().await.unwrap();
        drop(log);
        disk.crash();
        let log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        let got = decode(&log.read(0, usize::MAX).await.unwrap());
        assert_eq!(
            got.iter().map(|b| b.base_offset).collect::<Vec<_>>(),
            [0, 3]
        );
        assert_eq!(got[1].values, values("c", 1));
        disk.assert_no_violations();
    });
}

#[test]
fn reads_start_at_the_batch_holding_the_offset_and_respect_max_bytes() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        let mut sizes = Vec::new();
        for i in 0..6 {
            let b = batch(&format!("t{i}"), 2, 40);
            sizes.push(b.len());
            log.append(&b, 10).await.unwrap();
            if i % 2 == 1 {
                log.sync().await.unwrap();
            }
        }
        let got = decode(&log.read(5, usize::MAX).await.unwrap());
        assert_eq!(
            got.iter().map(|b| b.base_offset).collect::<Vec<_>>(),
            [4, 6, 8, 10]
        );

        let got = decode(&log.read(0, sizes[0] + sizes[1]).await.unwrap());
        assert_eq!(got.len(), 2);
        let got = decode(&log.read(0, 1).await.unwrap());
        assert_eq!(got.len(), 1);

        assert!(log.read(12, 1024).await.unwrap().is_empty());
        let err = log.read(13, 1024).await.unwrap_err();
        assert!(
            matches!(
                err,
                StorageError::OffsetOutOfRange {
                    log_start: 0,
                    next: 12
                }
            ),
            "{err:?}"
        );
        disk.assert_no_violations();
    });
}

#[test]
fn append_ts_never_goes_backwards() {
    block_on(async {
        let mut log = Log::open(SimDisk::new(BLOCK), config(), &pool())
            .await
            .unwrap();
        log.append(&batch("a", 1, 0), 100).await.unwrap();
        log.append(&batch("b", 1, 0), 50).await.unwrap();
        log.sync().await.unwrap();
        let got = decode(&log.read(0, usize::MAX).await.unwrap());
        assert_eq!(got[1].append_ts, 100);
    });
}

#[test]
fn invalid_batches_are_rejected() {
    block_on(async {
        let mut log = Log::open(SimDisk::new(BLOCK), config(), &pool())
            .await
            .unwrap();
        let mut corrupt = batch("a", 2, 0);
        let last = corrupt.len() - 1;
        corrupt[last] ^= 1;
        assert!(matches!(
            log.append(&corrupt, 1).await,
            Err(StorageError::InvalidBatch(_))
        ));
        let empty = BatchBuilder::new().finish(Compression::None);
        assert!(matches!(
            log.append(&empty, 1).await,
            Err(StorageError::EmptyBatch)
        ));
        let mut padding = vec![0u8; 100];
        write_padding(&mut padding);
        assert!(matches!(
            log.append(&padding, 1).await,
            Err(StorageError::InvalidBatch(_))
        ));
        let huge = batch("h", 1, 64 * BLOCK);
        assert!(matches!(
            log.append(&huge, 1).await,
            Err(StorageError::BatchTooLarge { .. })
        ));
        assert_eq!(log.next_offset(), 0);
    });
}

fn small_segments() -> LogConfig {
    LogConfig {
        segment_bytes: 4 * BLOCK as u64,
        ..config()
    }
}

fn segment_files(disk: &SimDisk) -> Vec<String> {
    disk.names()
        .into_iter()
        .filter(|n| n.ends_with(".log"))
        .collect()
}

async fn fill(log: &mut Log<SimDisk>, n: usize) -> Vec<Vec<u8>> {
    let mut appended = Vec::new();
    for i in 0..n {
        let b = batch(&format!("f{i}"), 3, 100);
        log.append(&b, i as i64).await.unwrap();
        appended.push(b);
        if i % 2 == 1 {
            log.sync().await.unwrap();
        }
    }
    log.sync().await.unwrap();
    appended
}

fn offsets(buf: &[u8]) -> Vec<u64> {
    decode(buf).iter().map(|b| b.base_offset).collect()
}

#[test]
fn full_segments_roll_and_reads_span_them_after_reopen() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        fill(&mut log, 30).await;
        assert_eq!(log.next_offset(), 90);
        let files = segment_files(&disk);
        assert!(files.len() > 3, "expected several segments, got {files:?}");
        assert_eq!(files[0], "00000000000000000000.log");
        let all: Vec<u64> = (0..30).map(|i| i * 3).collect();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), all);
        drop(log);
        disk.crash();

        let log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        assert_eq!(log.next_offset(), 90);
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), all);
        assert_eq!(offsets(&log.read(47, usize::MAX).await.unwrap()), all[15..]);
        disk.assert_no_violations();
    });
}

#[test]
fn explicit_roll_closes_the_active_segment_and_an_empty_one_is_kept() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        log.roll().await.unwrap();
        assert_eq!(segment_files(&disk), ["00000000000000000000.log"]);

        log.append(&batch("a", 4, 0), 1).await.unwrap();
        log.roll().await.unwrap();
        assert_eq!(
            segment_files(&disk),
            ["00000000000000000000.log", "00000000000000000004.log"]
        );
        log.roll().await.unwrap();
        assert_eq!(segment_files(&disk).len(), 2);

        log.append(&batch("b", 1, 0), 2).await.unwrap();
        log.sync().await.unwrap();
        drop(log);
        disk.crash();
        let log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), [0, 4]);
        disk.assert_no_violations();
    });
}

#[test]
fn drop_before_removes_whole_closed_segments_and_advances_log_start() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        fill(&mut log, 30).await;
        let bases: Vec<u64> = segment_files(&disk)
            .iter()
            .map(|n| n[..20].parse().unwrap())
            .collect();

        let dropped = log.drop_before(bases[1] + 1);
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].base_offset, 0);
        assert_eq!(log.log_start_offset(), bases[1]);
        let err = log.read(0, 1).await.unwrap_err();
        assert!(
            matches!(err, StorageError::OffsetOutOfRange { .. }),
            "{err:?}"
        );
        assert_eq!(offsets(&log.read(bases[1], 1).await.unwrap())[0], bases[1]);

        let dropped_rest = log.drop_before(u64::MAX);
        assert_eq!(dropped_rest.len(), bases.len() - 2);
        assert_eq!(log.log_start_offset(), *bases.last().unwrap());

        for d in dropped.iter().chain(&dropped_rest) {
            disk.remove(&d.log_name).await.unwrap();
            let _ = disk.remove(&d.index_name).await;
        }
        disk.sync_dir().await.unwrap();
        drop(log);
        disk.crash();
        let mut log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        assert_eq!(log.log_start_offset(), *bases.last().unwrap());
        assert_eq!(log.next_offset(), 90);
        assert_eq!(log.append(&batch("z", 1, 0), 99).await.unwrap(), 90);
        disk.assert_no_violations();
    });
}

#[test]
fn segment_snapshots_report_sizes_and_timestamps_and_survive_a_reopen() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        assert_eq!(
            log.segments(),
            [SegmentInfo {
                base_offset: 0,
                bytes: 0,
                oldest_ts: None,
                newest_ts: None,
                closed: false,
            }]
        );
        for (i, ts) in [100, 200, 300].into_iter().enumerate() {
            log.append(&batch(&format!("s{i}"), 3, 100), ts)
                .await
                .unwrap();
        }
        log.roll().await.unwrap();
        log.append(&batch("t", 2, 100), 250).await.unwrap();
        log.sync().await.unwrap();

        let segs = log.segments();
        let bases: Vec<u64> = segs.iter().map(|s| s.base_offset).collect();
        assert_eq!(*bases.last().unwrap(), 9);
        assert!(segs[..segs.len() - 1].iter().all(|s| s.closed));
        assert!(!segs.last().unwrap().closed);
        assert_eq!(segs[0].oldest_ts, Some(100));
        assert_eq!(segs[segs.len() - 2].newest_ts, Some(300));
        let last = segs.last().unwrap();
        assert_eq!((last.oldest_ts, last.newest_ts), (Some(300), Some(300)));
        for s in &segs {
            assert!(s.bytes > 0 && s.bytes % BLOCK as u64 == 0, "{s:?}");
        }

        drop(log);
        disk.crash();
        let log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        assert_eq!(log.segments(), segs);
        drop(log);
        for n in disk.names() {
            if n.ends_with(".idx") {
                disk.remove(&n).await.unwrap();
            }
        }
        let log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        assert_eq!(log.segments(), segs);
        disk.assert_no_violations();
    });
}

#[test]
fn a_segment_budget_refuses_rolls_until_dropped_segments_are_released() {
    block_on(async {
        let seg = small_segments().segment_bytes;
        let budget = Arc::new(SegmentBudget::new(2 * seg));
        let mut log = Log::open(MemoryBackend::new(BLOCK), small_segments(), &pool())
            .await
            .unwrap();
        log.set_budget(budget.clone());
        assert_eq!(budget.used(), seg);

        let mut appended = 0;
        let err = loop {
            match log.append(&batch("m", 3, 100), 1).await {
                Ok(_) => appended += 1,
                Err(e) => break e,
            }
        };
        assert!(matches!(err, StorageError::MemoryFull), "{err:?}");
        assert!(appended > 1);
        assert_eq!(budget.used(), 2 * seg);
        let next = log.next_offset();
        assert_eq!(log.segments().len(), 2);
        log.sync().await.unwrap();
        assert!(matches!(log.roll().await, Err(StorageError::MemoryFull)));

        let dropped = log.drop_before(u64::MAX);
        assert_eq!(dropped.len(), 1);
        assert_eq!(budget.used(), 2 * seg);
        drop(dropped);
        assert_eq!(budget.used(), seg);
        assert_eq!(log.append(&batch("m", 3, 100), 1).await.unwrap(), next);
        drop(log);
        assert_eq!(budget.used(), 0);
    });
}

#[test]
fn deleting_dropped_segments_oldest_first_survives_a_crash_at_any_point() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        fill(&mut log, 30).await;
        let bases: Vec<u64> = log.segments().iter().map(|s| s.base_offset).collect();
        assert!(bases.len() > 3);
        for i in 0..bases.len() - 1 {
            let dropped = log.drop_before(bases[i + 1]);
            assert_eq!(dropped.len(), 1);
            disk.remove(&dropped[0].index_name).await.unwrap();
            disk.remove(&dropped[0].log_name).await.unwrap();
            let synced = i % 2 == 0;
            if synced {
                disk.sync_dir().await.unwrap();
            }
            drop((dropped, log));
            disk.crash();

            log = Log::open(disk.clone(), small_segments(), &pool())
                .await
                .unwrap();
            let start = log.log_start_offset();
            if synced {
                assert_eq!(start, bases[i + 1]);
            } else {
                assert!(start == bases[i] || start == bases[i + 1], "{start}");
            }
            assert_eq!(log.next_offset(), 90);
            let read = offsets(&log.read(start, usize::MAX).await.unwrap());
            assert_eq!(read, (start..90).step_by(3).collect::<Vec<_>>());
            if start == bases[i] {
                let again = log.drop_before(bases[i + 1]);
                disk.remove(&again[0].index_name).await.unwrap();
                disk.remove(&again[0].log_name).await.unwrap();
                disk.sync_dir().await.unwrap();
            }
        }
        disk.assert_no_violations();
    });
}

async fn synced_batches(log: &mut Log<SimDisk>, n: usize) -> Vec<u64> {
    let mut bases = Vec::new();
    for i in 0..n {
        bases.push(
            log.append(&batch(&format!("m{i}"), 2, 50), 1)
                .await
                .unwrap(),
        );
        log.sync().await.unwrap();
    }
    bases
}

fn position_of(image: &[u8], base_offset: u64) -> usize {
    (0..image.len() / BLOCK)
        .map(|b| b * BLOCK)
        .find(|&p| image[p..p + 8] == base_offset.to_le_bytes() && image[p + 8..p + 12] != [0; 4])
        .expect("batch starts a block (one flush per batch)")
}

#[test]
fn a_bit_flip_before_valid_data_makes_recovery_refuse() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        let bases = synced_batches(&mut log, 4).await;
        drop(log);
        let seg = "00000000000000000000.log";
        let at = position_of(&disk.contents(seg), bases[1]);
        disk.flip_bit(seg, at + 70, 3);

        match Log::open(disk.clone(), config(), &pool()).await {
            Err(StorageError::MidLogCorruption {
                segment,
                position,
                offset,
                resumes_at,
            }) => {
                assert_eq!(segment, seg);
                assert_eq!(position, at as u64);
                assert_eq!(offset, bases[1]);
                assert_eq!(resumes_at, bases[2]);
            }
            other => panic!("expected mid-log corruption, got {:?}", other.err()),
        }
        assert!(Log::open(disk.clone(), config(), &pool()).await.is_err());

        let forced = LogConfig {
            force_truncate: true,
            ..config()
        };
        let mut log = Log::open(disk.clone(), forced, &pool()).await.unwrap();
        assert_eq!(log.next_offset(), bases[1]);
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), [0]);
        log.append(&batch("n", 1, 0), 2).await.unwrap();
        log.sync().await.unwrap();
        drop(log);
        disk.crash();
        let log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!(
            offsets(&log.read(0, usize::MAX).await.unwrap()),
            [0, bases[1]]
        );
    });
}

#[test]
fn a_bit_flip_stretching_a_batch_into_the_zero_tail_still_refuses() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        let bases = synced_batches(&mut log, 4).await;
        drop(log);
        let seg = "00000000000000000000.log";
        let at = position_of(&disk.contents(seg), bases[1]);
        disk.flip_bit(seg, at + 9, 4);
        let err = Log::open(disk.clone(), config(), &pool()).await.err();
        assert!(
            matches!(err, Some(StorageError::MidLogCorruption { offset, .. }) if offset == bases[1]),
            "{err:?}"
        );
    });
}

#[test]
fn corruption_of_the_last_batch_is_truncated_as_a_torn_tail() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        let bases = synced_batches(&mut log, 3).await;
        drop(log);
        let seg = "00000000000000000000.log";
        let at = position_of(&disk.contents(seg), bases[2]);
        disk.flip_bit(seg, at + 70, 0);
        let log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!(log.next_offset(), bases[2]);
    });
}

#[test]
fn syncs_count_their_padding_and_recovery_counts_what_it_truncates() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!((log.padding_bytes(), log.truncated_bytes()), (0, 0));
        let (mut padding, mut end) = (0, 0);
        for (tag, fill) in [("a", 0), ("b", 300), ("c", 0)] {
            let b = batch(tag, 2, fill);
            log.append(&b, 1).await.unwrap();
            log.sync().await.unwrap();
            end += b.len().next_multiple_of(BLOCK);
            padding += b.len().next_multiple_of(BLOCK) - b.len();
            assert_eq!(log.padding_bytes(), padding as u64);
        }
        log.sync().await.unwrap();
        assert_eq!(log.padding_bytes(), padding as u64);
        drop(log);

        let log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!((log.padding_bytes(), log.truncated_bytes()), (0, 0));
        drop(log);

        let seg = "00000000000000000000.log";
        disk.poke(seg, end, &[0xAB; 2 * BLOCK]);
        disk.poke(seg, end + 5 * BLOCK, &[0xCD; 10]);
        let log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!(log.next_offset(), 6);
        assert_eq!(log.truncated_bytes(), 6 * BLOCK as u64);
        drop(log);
        let log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!(log.truncated_bytes(), 0, "the truncation was made durable");
    });
}

#[test]
fn corruption_in_a_closed_segment_surfaces_on_read() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        fill(&mut log, 12).await;
        drop(log);
        let first = &segment_files(&disk)[0];
        disk.flip_bit(first, 100, 1);

        let log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        let err = log.read(0, usize::MAX).await.unwrap_err();
        assert!(
            matches!(
                err,
                StorageError::CorruptData {
                    segment: 0,
                    position: 0
                }
            ),
            "{err:?}"
        );
        let second: u64 = segment_files(&disk)[1][..20].parse().unwrap();
        assert_eq!(offsets(&log.read(second, 1).await.unwrap()), [second]);
    });
}

#[test]
fn missing_or_garbage_index_files_are_rebuilt() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let cfg = LogConfig {
            segment_bytes: 16 * BLOCK as u64,
            ..config()
        };
        let mut log = Log::open(disk.clone(), cfg.clone(), &pool()).await.unwrap();
        fill(&mut log, 40).await;
        let all: Vec<u64> = (0..40).map(|i| i * 3).collect();
        drop(log);
        let indexes: Vec<String> = disk
            .names()
            .into_iter()
            .filter(|n| n.ends_with(".idx"))
            .collect();
        assert!(indexes.len() >= 2, "{indexes:?}");

        disk.delete(&indexes[0]);
        let mut bad = disk.contents(&indexes[1]);
        bad[8..16].copy_from_slice(&[3, 0, 0, 0, 7, 2, 0, 0]);
        bad[4..8].copy_from_slice(&1u32.to_le_bytes());
        disk.poke(&indexes[1], 0, &bad);

        let log = Log::open(disk.clone(), cfg, &pool()).await.unwrap();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), all);
        for o in [4, 31, 50, 77, 100, 119] {
            assert_eq!(
                offsets(&log.read(o, 1).await.unwrap()),
                [o / 3 * 3],
                "offset {o}"
            );
        }
        assert!(
            disk.names().contains(&indexes[0]),
            "rebuilt index rewritten"
        );
        disk.assert_no_violations();
    });
}

#[test]
fn the_log_runs_unchanged_over_the_memory_backend() {
    block_on(async {
        let mut log = Log::open(MemoryBackend::new(BLOCK), small_segments(), &pool())
            .await
            .unwrap();
        for i in 0..30 {
            assert_eq!(
                log.append(&batch(&format!("m{i}"), 3, 100), i)
                    .await
                    .unwrap(),
                i as u64 * 3
            );
            if i % 4 == 0 {
                log.sync().await.unwrap();
            }
        }
        let all: Vec<u64> = (0..30).map(|i| i * 3).collect();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), all);
        assert_eq!(offsets(&log.read(46, 1).await.unwrap()), [45]);
        let dropped = log.drop_before(45);
        assert!(!dropped.is_empty());
        assert!(log.log_start_offset() <= 45);
        assert_eq!(offsets(&log.read(45, 1).await.unwrap()), [45]);
    });
}

fn tiny_pool() -> Pool {
    Pool::new(PoolConfig {
        bytes: 8 * BLOCK,
        chunk_bytes: BLOCK,
        align: BLOCK,
        staging_percent: 25,
    })
    .unwrap()
}

#[test]
fn a_full_staging_area_applies_backpressure_until_a_sync() {
    block_on(async {
        let pool = tiny_pool();
        let disk = SimDisk::new(BLOCK);
        let other = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool).await.unwrap();
        let mut neighbor = Log::open(other.clone(), config(), &pool).await.unwrap();

        assert_eq!(log.append(&batch("a", 1, 350), 1).await.unwrap(), 0);
        assert_eq!(log.append(&batch("b", 1, 350), 2).await.unwrap(), 1);
        assert!(matches!(
            log.append(&batch("c", 1, 350), 3).await,
            Err(StorageError::StagingFull)
        ));
        assert!(matches!(
            neighbor.append(&batch("x", 1, 10), 3).await,
            Err(StorageError::StagingFull)
        ));
        assert_eq!(log.next_offset(), 2);
        assert_eq!(neighbor.next_offset(), 0);

        assert_eq!(log.sync().await.unwrap(), 2);
        assert_eq!(log.append(&batch("c", 1, 350), 3).await.unwrap(), 2);
        assert_eq!(neighbor.append(&batch("x", 1, 10), 3).await.unwrap(), 0);
        log.sync().await.unwrap();
        neighbor.sync().await.unwrap();

        let got = decode(&log.read(0, usize::MAX).await.unwrap());
        assert_eq!(
            got.iter().map(|b| b.base_offset).collect::<Vec<_>>(),
            [0, 1, 2]
        );
        drop(log);
        disk.crash();
        let log = Log::open(disk.clone(), config(), &pool).await.unwrap();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), [0, 1, 2]);
        disk.assert_no_violations();
        other.assert_no_violations();
    });
}

#[test]
fn a_batch_larger_than_the_staging_area_is_too_large_not_full() {
    block_on(async {
        let mut log = Log::open(SimDisk::new(BLOCK), config(), &tiny_pool())
            .await
            .unwrap();
        assert!(matches!(
            log.append(&batch("h", 1, 3 * BLOCK), 1).await,
            Err(StorageError::BatchTooLarge { .. })
        ));
        log.append(&batch("big", 1, BLOCK + 100), 1).await.unwrap();
        log.sync().await.unwrap();
        let got = decode(&log.read(0, usize::MAX).await.unwrap());
        assert_eq!(got[0].values[0].len(), "big-0".len() + BLOCK + 100);
    });
}

#[test]
fn tailing_reads_are_served_from_memory() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &tiny_pool())
            .await
            .unwrap();
        let before = disk.reads();
        for i in 0..6u32 {
            log.append(&batch(&format!("t{i}"), 2, 100), i.into())
                .await
                .unwrap();
            log.sync().await.unwrap();
            let got = decode(&log.read(u64::from(i) * 2, usize::MAX).await.unwrap());
            assert_eq!(got.len(), 1);
            assert_eq!(got[0].base_offset, u64::from(i) * 2);
        }
        assert_eq!(disk.reads(), before, "tail reads hit the disk");
        disk.assert_no_violations();
    });
}

#[test]
fn catch_up_reads_are_cached() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        fill(&mut log, 8).await;
        drop(log);

        let log = Log::open(disk.clone(), config(), &tiny_pool())
            .await
            .unwrap();
        let before = disk.reads();
        let all: Vec<u64> = (0..8).map(|i| i * 3).collect();
        assert_eq!(offsets(&log.read(0, 400).await.unwrap()), all[..1]);
        let after_first = disk.reads();
        assert!(after_first > before);
        assert_eq!(offsets(&log.read(0, 400).await.unwrap()), all[..1]);
        assert_eq!(disk.reads(), after_first, "second read hit the disk");
        disk.assert_no_violations();
    });
}

#[test]
fn a_catch_up_scan_keeps_every_topics_tail_in_memory() {
    block_on(async {
        let pool = tiny_pool();
        let a_disk = SimDisk::new(BLOCK);
        let b_disk = SimDisk::new(BLOCK);
        let mut a = Log::open(a_disk.clone(), config(), &pool).await.unwrap();
        let mut b = Log::open(b_disk.clone(), config(), &pool).await.unwrap();
        b.append(&batch("b", 1, 100), 1).await.unwrap();
        b.sync().await.unwrap();
        fill(&mut a, 20).await;

        let a_reads = a_disk.reads();
        let all: Vec<u64> = (0..20).map(|i| i * 3).collect();
        assert_eq!(offsets(&a.read(0, usize::MAX).await.unwrap()), all);
        assert!(a_disk.reads() > a_reads, "history came from disk");

        let (a_reads, b_reads) = (a_disk.reads(), b_disk.reads());
        assert_eq!(offsets(&b.read(0, usize::MAX).await.unwrap()), [0]);
        assert_eq!(offsets(&a.read(57, usize::MAX).await.unwrap()), [57]);
        assert_eq!(
            (a_disk.reads(), b_disk.reads()),
            (a_reads, b_reads),
            "a tail was evicted by the catch-up scan"
        );
    });
}

/// After a failed write or sync the log's state on disk is unknown, and a
/// retried fdatasync can report success for lost data: the log refuses
/// further appends and syncs instead of claiming durability.
#[test]
fn a_failed_sync_fails_the_log() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        log.append(&batch("a", 1, 10), 1).await.unwrap();
        log.sync().await.unwrap();
        log.append(&batch("b", 1, 10), 2).await.unwrap();
        disk.cut_power_after(1);
        assert!(log.sync().await.is_err());
        assert_eq!(log.durable_offset(), 1);
        assert!(matches!(log.sync().await, Err(StorageError::Failed)));
        assert!(matches!(
            log.append(&batch("c", 1, 10), 3).await,
            Err(StorageError::Failed)
        ));
        assert!(matches!(log.roll().await, Err(StorageError::Failed)));
        assert_eq!(log.durable_offset(), 1);
    });
}

#[test]
fn a_write_failing_mid_sync_skips_the_rest_and_fails_the_log() {
    block_on(async {
        const CHUNK_BLOCKS: usize = 4096 / BLOCK;
        for cut in 0..=3 {
            let disk = SimDisk::new(BLOCK);
            let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
            log.append(&batch("a", 1, 10), 1).await.unwrap();
            assert_eq!(log.sync().await.unwrap(), 1);
            for i in 0..3 {
                log.append(&batch(&format!("b{i}"), 1, 3000), 2)
                    .await
                    .unwrap();
            }
            disk.fail_once_after(cut);
            assert!(log.sync().await.is_err(), "cut {cut}");
            let blocks = disk.pending_blocks().len();
            let landed = blocks.div_ceil(CHUNK_BLOCKS);
            assert_eq!(
                landed, cut as usize,
                "cut {cut}: writes after the failure ran"
            );
            let events = disk.events();
            assert_eq!(log.durable_offset(), 1, "cut {cut}");
            assert!(matches!(log.sync().await, Err(StorageError::Failed)));
            assert!(matches!(
                log.append(&batch("c", 1, 10), 3).await,
                Err(StorageError::Failed)
            ));
            assert_eq!(disk.events(), events, "cut {cut}: the failed log did I/O");

            drop(log);
            disk.crash_with(|_, _| true);
            let log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
            let got = offsets(&log.read(0, usize::MAX).await.unwrap());
            assert_eq!(got[0], 0, "cut {cut}: the acked batch was lost");
            assert_eq!(got, (0..got.len() as u64).collect::<Vec<_>>(), "cut {cut}");
            disk.assert_no_violations();
        }
    });
}

fn step<F: Future>(disk: &SimDisk, fut: Pin<&mut F>) -> Poll<F::Output> {
    disk.set_yielding(true);
    let res = fut.poll(&mut Context::from_waker(Waker::noop()));
    disk.set_yielding(false);
    res
}

fn both<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let (mut a, mut b) = (pin!(a), pin!(b));
    let (mut ra, mut rb) = (None, None);
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..10_000 {
        if ra.is_none()
            && let Poll::Ready(v) = a.as_mut().poll(&mut cx)
        {
            ra = Some(v);
        }
        if rb.is_none()
            && let Poll::Ready(v) = b.as_mut().poll(&mut cx)
        {
            rb = Some(v);
        }
        if let (Some(_), Some(_)) = (&ra, &rb) {
            return (ra.unwrap(), rb.unwrap());
        }
    }
    panic!("futures over the simulated disk never completed");
}

#[test]
fn appends_go_on_during_a_sync_and_join_the_next_one() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        log.append(&batch("a", 3, 300), 1).await.unwrap();
        log.append(&batch("b", 2, 300), 2).await.unwrap();
        let job = log.begin_sync().await.unwrap().expect("something staged");
        let mut run = pin!(job.run());
        let mut next = 5;
        let done = loop {
            if let Poll::Ready(res) = step(&disk, run.as_mut()) {
                break res;
            }
            let b = batch(&format!("c{next}"), 1, 100);
            assert_eq!(log.append(&b, 3).await.unwrap(), next);
            next += 1;
            assert_eq!(
                offsets(&log.read(0, usize::MAX).await.unwrap()).len() as u64,
                next - 3
            );
            assert_eq!(log.durable_offset(), 0);
        };
        done.unwrap();
        assert!(next > 6, "appended during the sync: {next}");
        assert_eq!(log.finish_sync().await.unwrap(), 5);
        assert_eq!(log.durable_offset(), 5);
        assert_eq!(log.next_offset(), next);
        assert_eq!(log.finish_sync().await.unwrap(), 5);

        drop(log);
        disk.crash();
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), [0, 3]);
        log.append(&batch("d", 1, 0), 4).await.unwrap();
        log.sync().await.unwrap();
        drop(log);
        disk.crash();
        let log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), [0, 3, 5]);
        disk.assert_no_violations();
    });
}

#[test]
fn a_crash_at_every_point_of_a_sync_in_flight_keeps_what_was_acked() {
    block_on(async {
        let mut rng = support::Rng::new(21);
        for cut in 0.. {
            for tear in 0..3 {
                let disk = SimDisk::new(BLOCK);
                let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
                let mut acked: Vec<(u64, Vec<u8>)> = Vec::new();
                let mut appended = Vec::new();
                for i in 0..2 {
                    let b = batch(&format!("p{i}"), 2, 200);
                    appended.push((log.append(&b, i).await.unwrap(), b));
                }
                log.sync().await.unwrap();
                acked.append(&mut appended);
                for i in 0..3 {
                    let b = batch(&format!("q{i}"), 1, 300);
                    appended.push((log.append(&b, 10 + i).await.unwrap(), b));
                }
                let job = log.begin_sync().await.unwrap().unwrap();
                let covered = std::mem::take(&mut appended);
                disk.cut_power_after(cut);
                let mut run = pin!(job.run());
                let mut i = 0;
                let res = loop {
                    if let Poll::Ready(res) = step(&disk, run.as_mut()) {
                        break res;
                    }
                    let b = batch(&format!("r{i}"), 1, 150);
                    appended.push((log.append(&b, 20 + i).await.unwrap(), b));
                    i += 1;
                };
                let finished = log.finish_sync().await;
                assert_eq!(res.is_ok(), finished.is_ok(), "cut {cut}");
                let completed = res.is_ok();
                if completed {
                    acked.extend(covered);
                    assert_eq!(log.durable_offset(), acked.last().unwrap().0 + 1);
                } else {
                    assert!(matches!(
                        log.append(&batch("x", 1, 0), 99).await,
                        Err(StorageError::Failed)
                    ));
                }
                drop(log);
                match tear {
                    0 => disk.crash(),
                    1 => disk.crash_with(|_, _| true),
                    _ => disk.crash_random(&mut rng),
                }

                let log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
                let got = decode(&log.read(0, usize::MAX).await.unwrap());
                let mut expected = 0;
                for b in &got {
                    assert_eq!(b.base_offset, expected, "cut {cut}: offsets contiguous");
                    expected += b.values.len() as u64;
                }
                assert!(
                    got.len() >= acked.len(),
                    "cut {cut}, tear {tear}: acked batch lost"
                );
                let data = log.read(0, usize::MAX).await.unwrap();
                let read: Vec<_> = varve_proto::batch::batches(&data)
                    .map(|b| b.unwrap())
                    .collect();
                for (base, b) in &acked {
                    let r = read
                        .iter()
                        .find(|r| r.header().base_offset == *base)
                        .unwrap_or_else(|| panic!("cut {cut}: acked batch {base} lost"));
                    assert_eq!(
                        &r.as_bytes()[HEADER_LEN..],
                        &b[HEADER_LEN..],
                        "cut {cut}: batch {base}"
                    );
                }
                disk.assert_no_violations();
                if tear == 2 && completed && cut > 0 {
                    return;
                }
            }
        }
    });
}

#[test]
fn a_roll_waits_for_the_sync_in_flight() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        log.append(&batch("a", 2, 200), 1).await.unwrap();
        let job = log.begin_sync().await.unwrap().unwrap();
        log.append(&batch("b", 2, 200), 2).await.unwrap();
        let big = batch("c", 1, 1100);
        assert!(!log.fits(big.len(), 1));
        let (ran, appended) = both(job.run(), log.append(&big, 3));
        ran.unwrap();
        assert_eq!(appended.unwrap(), 4);
        assert_eq!(segment_files(&disk).len(), 2);
        assert_eq!(log.durable_offset(), 4);
        assert_eq!(log.finish_sync().await.unwrap(), 4);
        log.sync().await.unwrap();
        drop(log);
        disk.crash();
        let log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), [0, 2, 4]);
        disk.assert_no_violations();
    });
}

#[test]
fn a_retention_drop_with_a_sync_in_flight() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        fill(&mut log, 30).await;
        let active = log.active_base_offset();
        log.append(&batch("z", 1, 100), 99).await.unwrap();
        let job = log.begin_sync().await.unwrap().unwrap();
        let dropped = log.drop_before(u64::MAX);
        assert!(!dropped.is_empty());
        assert!(dropped.iter().all(|d| d.base_offset < active));
        assert_eq!(log.log_start_offset(), active);
        for d in &dropped {
            disk.remove(&d.log_name).await.unwrap();
            let _ = disk.remove(&d.index_name).await;
        }
        disk.sync_dir().await.unwrap();
        drop(dropped);
        job.run().await.unwrap();
        assert_eq!(log.finish_sync().await.unwrap(), 91);
        assert_eq!(
            offsets(&log.read(active, usize::MAX).await.unwrap()).last(),
            Some(&90)
        );
        drop(log);
        disk.crash();
        let log = Log::open(disk.clone(), small_segments(), &pool())
            .await
            .unwrap();
        assert_eq!((log.log_start_offset(), log.next_offset()), (active, 91));
        disk.assert_no_violations();
    });
}

#[test]
fn a_dropped_sync_fails_the_log() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        log.append(&batch("a", 1, 10), 1).await.unwrap();
        log.sync().await.unwrap();
        log.append(&batch("b", 1, 10), 2).await.unwrap();
        let job = log.begin_sync().await.unwrap().unwrap();
        {
            let mut run = pin!(job.run());
            assert!(step(&disk, run.as_mut()).is_pending());
        }
        assert!(matches!(log.finish_sync().await, Err(StorageError::Failed)));
        assert_eq!(log.durable_offset(), 1);
        assert!(matches!(
            log.append(&batch("c", 1, 10), 3).await,
            Err(StorageError::Failed)
        ));
        assert!(matches!(log.sync().await, Err(StorageError::Failed)));

        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        log.append(&batch("a", 1, 10), 1).await.unwrap();
        let job = log.begin_sync().await.unwrap().unwrap();
        drop(log);
        assert!(matches!(job.run().await, Err(StorageError::Failed)));

        let mut log = Log::open(SimDisk::new(BLOCK), config(), &pool())
            .await
            .unwrap();
        log.append(&batch("a", 1, 10), 1).await.unwrap();
        drop(log.begin_sync().await.unwrap().unwrap());
        assert!(matches!(log.sync().await, Err(StorageError::Failed)));
    });
}

#[test]
fn staging_backpressure_holds_while_a_sync_is_in_flight() {
    block_on(async {
        let pool = tiny_pool();
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool).await.unwrap();
        log.append(&batch("a", 1, 350), 1).await.unwrap();
        let job = log.begin_sync().await.unwrap().unwrap();
        log.append(&batch("b", 1, 350), 2).await.unwrap();
        assert!(matches!(
            log.append(&batch("c", 1, 350), 3).await,
            Err(StorageError::StagingFull)
        ));
        job.run().await.unwrap();
        assert!(matches!(log.append(&batch("c", 1, 350), 3).await, Ok(2)));
        assert_eq!(log.durable_offset(), 1);
        log.sync().await.unwrap();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), [0, 1, 2]);
        disk.assert_no_violations();
    });
}

#[test]
fn a_sync_in_flight_over_the_memory_backend() {
    block_on(async {
        let mut log = Log::open(MemoryBackend::new(BLOCK), config(), &pool())
            .await
            .unwrap();
        log.append(&batch("a", 2, 100), 1).await.unwrap();
        let job = log.begin_sync().await.unwrap().unwrap();
        log.append(&batch("b", 1, 100), 2).await.unwrap();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), [0, 2]);
        job.run().await.unwrap();
        assert_eq!(offsets(&log.read(0, usize::MAX).await.unwrap()), [0, 2]);
        assert_eq!(log.finish_sync().await.unwrap(), 2);
        assert_eq!(log.sync().await.unwrap(), 3);
        assert_eq!(offsets(&log.read(1, usize::MAX).await.unwrap()), [0, 2]);
    });
}
