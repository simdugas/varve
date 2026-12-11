mod support;

use support::sim_disk::SimDisk;
use support::{Rng, batch, block_on, pool};
use varve_server::storage::{Log, LogConfig};

const BLOCK: usize = 512;

fn config() -> LogConfig {
    LogConfig {
        segment_bytes: 8 * BLOCK as u64,
        index_interval: BLOCK as u32,
        force_truncate: false,
    }
}

#[derive(Default, Clone)]
struct Acked {
    batches: Vec<(u64, Vec<u8>)>,
}

impl Acked {
    fn end(&self) -> u64 {
        self.batches.last().map_or(0, |(base, b)| {
            base + u64::from(
                varve_proto::batch::BatchHeader::read(b)
                    .unwrap()
                    .record_count,
            )
        })
    }
}

async fn reopen_and_verify(disk: &SimDisk, acked: &Acked, ctx: &str) -> Log<SimDisk> {
    let log = match Log::open(disk.clone(), config(), &pool()).await {
        Ok(log) => log,
        Err(e) => panic!("{ctx}: recovery refused a torn-tail image: {e}"),
    };
    let next = log.next_offset();
    assert!(
        next >= acked.end(),
        "{ctx}: next offset {next} below acked {}",
        acked.end()
    );
    let all = log.read(log.log_start_offset(), usize::MAX).await.unwrap();
    let mut stored = Vec::new();
    let mut expected = log.log_start_offset();
    for b in varve_proto::batch::batches(&all) {
        let b = b.unwrap_or_else(|e| panic!("{ctx}: unreadable batch: {e}"));
        assert_eq!(
            b.header().base_offset,
            expected,
            "{ctx}: offsets not contiguous"
        );
        expected = b.next_offset();
        stored.push((b.header().base_offset, b.as_bytes().to_vec()));
    }
    assert_eq!(expected, next, "{ctx}: read doesn't reach the next offset");
    for (base, bytes) in &acked.batches {
        let found = stored.iter().find(|(b, _)| b == base);
        assert!(
            found.is_some_and(|(_, b)| b == bytes),
            "{ctx}: acked batch at {base} lost or changed"
        );
    }
    disk.assert_no_violations();
    log
}

async fn run_op(
    log: &mut Log<SimDisk>,
    op: u64,
    staged: &mut Vec<(u64, Vec<u8>)>,
    acked: &mut Acked,
    tag: &str,
) -> Result<(), ()> {
    match op {
        0..=5 => {
            let fill = (op as usize * 97) % 700;
            let b = batch(tag, 1 + op as u32, fill);
            let ts = 1_000 + staged.len() as i64;
            let base = log.append(&b, ts).await.map_err(drop)?;
            staged.push((base, Vec::new()));
        }
        6..=8 => {
            log.sync().await.map_err(drop)?;
            for (base, bytes) in staged.iter_mut() {
                let read = log.read(*base, 1).await.unwrap();
                let first = varve_proto::batch::batches(&read).next().unwrap().unwrap();
                assert_eq!(first.header().base_offset, *base);
                *bytes = first.as_bytes().to_vec();
            }
            acked.batches.append(staged);
        }
        _ => log.roll().await.map_err(drop)?,
    }
    Ok(())
}

fn workload(seed: u64, ops: usize) -> Vec<u64> {
    let mut rng = Rng::new(seed);
    (0..ops).map(|_| rng.below(10)).collect()
}

fn run_until_cut(ops: &[u64], cut: Option<u64>) -> (SimDisk, Acked) {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        if let Some(cut) = cut {
            disk.cut_power_after(cut);
        }
        let mut acked = Acked::default();
        let mut staged = Vec::new();
        for (i, &op) in ops.iter().enumerate() {
            if run_op(&mut log, op, &mut staged, &mut acked, &format!("w{i}"))
                .await
                .is_err()
            {
                break;
            }
        }
        (disk, acked)
    })
}

#[test]
fn every_crash_point_of_a_small_workload_recovers_acked_data() {
    for seed in 0..4 {
        let ops = workload(seed, 24);
        let (full, _) = run_until_cut(&ops, None);
        let total = full.events();
        for cut in 0..=total {
            let (disk, acked) = run_until_cut(&ops, Some(cut));
            let pending = disk.pending_blocks();
            let subsets: Vec<u64> = if pending.len() <= 6 {
                (0..1u64 << pending.len()).collect()
            } else {
                let mut rng = Rng::new(seed * 1_000 + cut);
                (0..64).map(|_| rng.next_u64()).collect()
            };
            for mask in subsets {
                let image = disk_copy(&ops, cut);
                let mut i = 0;
                image.crash_with(|_, _| {
                    let keep = mask >> (i % 64) & 1 == 1;
                    i += 1;
                    keep
                });
                let ctx = format!("seed {seed}, cut {cut}/{total}, mask {mask:#x}");
                block_on(async {
                    let mut log = reopen_and_verify(&image, &acked, &ctx).await;
                    let mut acked = acked.clone();
                    let mut staged = Vec::new();
                    for op in [0, 3, 6, 5, 6] {
                        run_op(&mut log, op, &mut staged, &mut acked, "after")
                            .await
                            .unwrap();
                    }
                    drop(log);
                    image.crash();
                    reopen_and_verify(&image, &acked, &format!("{ctx}, second life")).await;
                });
            }
        }
    }
}

fn disk_copy(ops: &[u64], cut: u64) -> SimDisk {
    run_until_cut(ops, Some(cut)).0
}

#[test]
fn random_crashes_over_many_lives_never_lose_acked_data() {
    for seed in 0..40 {
        let mut rng = Rng::new(seed);
        let disk = SimDisk::new(BLOCK);
        let mut acked = Acked::default();
        block_on(async {
            for life in 0..8 {
                let ctx = format!("seed {seed}, life {life}");
                let mut log = reopen_and_verify(&disk, &acked, &ctx).await;
                disk.cut_power_after(rng.below(80));
                let mut staged = Vec::new();
                for i in 0..60 {
                    let op = rng.below(10);
                    let tag = format!("s{seed}l{life}o{i}");
                    if run_op(&mut log, op, &mut staged, &mut acked, &tag)
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                drop(log);
                disk.crash_random(&mut rng);
            }
            reopen_and_verify(&disk, &acked, &format!("seed {seed}, final")).await;
        });
    }
}

fn block_filler(tag: &str, records: u32) -> Vec<u8> {
    (0..600)
        .map(|fill| batch(tag, records, fill))
        .find(|b| (460..=505).contains(&b.len()))
        .expect("a fill size fits")
}

#[test]
fn stale_blocks_from_a_torn_write_never_resurface() {
    block_on(async {
        let disk = SimDisk::new(BLOCK);
        let mut acked = Acked::default();
        let mut log = Log::open(disk.clone(), config(), &pool()).await.unwrap();
        let mut staged = Vec::new();
        run_op(&mut log, 0, &mut staged, &mut acked, "a")
            .await
            .unwrap();
        run_op(&mut log, 6, &mut staged, &mut acked, "a")
            .await
            .unwrap();
        for tag in ["b1", "b2", "b3"] {
            log.append(&block_filler(tag, 1), 1).await.unwrap();
        }
        disk.cut_power_after(1);
        assert!(log.sync().await.is_err());
        drop(log);
        disk.crash_with(|_, b| b >= 2);

        let mut log = reopen_and_verify(&disk, &acked, "life 2").await;
        assert_eq!(log.next_offset(), 1);
        log.append(&block_filler("c", 2), 2).await.unwrap();
        log.sync().await.unwrap();
        drop(log);
        disk.crash();

        let log = reopen_and_verify(&disk, &acked, "life 3").await;
        assert_eq!(log.next_offset(), 3);
    });
}
