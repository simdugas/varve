mod support;

use std::cell::RefCell;
use std::rc::Rc;

use support::Rng;
use support::sim_crash::{
    Cut, Ledger, Round, config, drive, start, try_start, verify, verify_empty,
};
use support::sim_disk::SimDisk;

const BLOCK: usize = 4096;

fn crash_round(
    mode: &str,
    disk: &SimDisk,
    ledger: &Rc<RefCell<Ledger>>,
    round: Round,
    rng: &mut Rng,
) -> varve_server::server::Server {
    let context = format!(
        "{mode} seed {} round {} {:?}",
        round.seed, round.id, round.cut
    );
    let server = start(disk, config(mode));
    drive(&server, disk, ledger, round);
    disk.cut_power();
    server.kill();
    disk.crash_random(rng);
    disk.assert_no_violations();
    let server = start(disk, config(mode));
    verify(&server, disk, &ledger.borrow(), &context);
    disk.assert_no_violations();
    server
}

fn crash_loop(
    mode: &str,
    seed: u64,
    rounds: u32,
    records: u32,
    workload: impl Fn(u32, &mut Rng) -> u64,
    cut: impl Fn(u32, &mut Rng) -> Cut,
) {
    let disk = SimDisk::new(BLOCK);
    let ledger = Rc::new(RefCell::new(Ledger::default()));
    let mut rng = Rng::new(seed);
    for id in 0..rounds {
        let round = Round {
            id,
            records,
            seed: workload(id, &mut rng),
            cut: cut(id, &mut rng),
        };
        crash_round(mode, &disk, &ledger, round, &mut rng).shutdown();
    }
    assert!(
        ledger.borrow().acked_records() > 0,
        "{mode} seed {seed}: nothing was ever acked"
    );
}

fn any_workload(_round: u32, rng: &mut Rng) -> u64 {
    rng.next_u64()
}

const SWEEP_WORKLOAD: u64 = 0x5eed;

fn events_per_round(mode: &str, records: u32) -> u64 {
    let disk = SimDisk::new(BLOCK);
    let ledger = Rc::new(RefCell::new(Ledger::default()));
    let server = start(&disk, config(mode));
    let before = disk.events();
    let round = Round {
        id: 0,
        records,
        seed: SWEEP_WORKLOAD,
        cut: Cut::Never,
    };
    drive(&server, &disk, &ledger, round);
    let n = disk.events() - before;
    server.shutdown();
    n
}

fn sweep_events(mode: &str) {
    let records = 60;
    let total = events_per_round(mode, records);
    assert!(total > 50, "{mode}: the round did too little I/O ({total})");
    for n in 0..=total {
        crash_loop(
            mode,
            n,
            2,
            records,
            |id, rng| match id {
                0 => SWEEP_WORKLOAD,
                _ => rng.next_u64(),
            },
            |id, _| match id {
                0 => Cut::AfterEvents(n),
                _ => Cut::Never,
            },
        );
    }
}

#[test]
fn group_commit_keeps_acked_data_across_crashes_at_each_disk_operation() {
    sweep_events("group_commit");
}

#[test]
fn fsync_keeps_acked_data_across_crashes_at_each_disk_operation() {
    sweep_events("fsync");
}

#[test]
fn acks_are_durable_when_the_power_goes_right_after_them() {
    for mode in ["group_commit", "fsync"] {
        for k in [1, 2, 3, 5, 8, 13, 21, 34, 55] {
            crash_loop(mode, 0xac4 ^ k, 1, 40, any_workload, |_, _| {
                Cut::AfterAcks(k)
            });
        }
    }
}

#[test]
fn random_crash_loop() {
    for mode in ["group_commit", "fsync"] {
        for seed in 0..3 {
            crash_loop(mode, seed, 3, 80, any_workload, random_cut);
        }
    }
}

#[test]
#[ignore = "long sweep; run with --ignored"]
fn random_crash_loop_long() {
    let env = |k: &str, d: u64| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let (first, seeds) = (env("S7_FIRST_SEED", 1000), env("S7_SEEDS", 200));
    for mode in ["group_commit", "fsync"] {
        for seed in first..first + seeds {
            crash_loop(mode, seed, 4, 120, any_workload, random_cut);
        }
    }
}

fn random_cut(_round: u32, rng: &mut Rng) -> Cut {
    match rng.below(3) {
        0 => Cut::Never,
        1 => Cut::AfterEvents(rng.below(400)),
        _ => Cut::AfterAcks(1 + rng.below(150)),
    }
}

#[test]
fn crashes_during_recovery_lose_nothing_acked() {
    for mode in ["group_commit", "fsync"] {
        for n in 0..12 {
            let disk = SimDisk::new(BLOCK);
            let ledger = Rc::new(RefCell::new(Ledger::default()));
            let mut rng = Rng::new(0xdead ^ n);
            let round = Round {
                id: 0,
                records: 60,
                seed: rng.next_u64(),
                cut: Cut::AfterEvents(40 + 7 * n),
            };
            let server = start(&disk, config(mode));
            drive(&server, &disk, &ledger, round);
            disk.cut_power();
            server.kill();
            disk.crash_random(&mut rng);
            disk.cut_power_after(n);
            if let Ok(s) = try_start(&disk, config(mode)) {
                disk.cut_power();
                s.kill();
            }
            disk.crash_random(&mut rng);
            disk.assert_no_violations();
            let server = start(&disk, config(mode));
            verify(
                &server,
                &disk,
                &ledger.borrow(),
                &format!("{mode} recovery cut {n}"),
            );
            server.shutdown();
            disk.assert_no_violations();
        }
    }
}

#[test]
fn the_workload_rolls_segments_and_retention_drops_them() {
    for mode in ["group_commit", "fsync"] {
        let disk = SimDisk::new(BLOCK);
        let ledger = Rc::new(RefCell::new(Ledger::default()));
        let server = start(&disk, config(mode));
        let round = Round {
            id: 0,
            records: 150,
            seed: 7,
            cut: Cut::Never,
        };
        drive(&server, &disk, &ledger, round);
        server.shutdown();
        let first = |dir: &str| {
            disk.subdir(dir)
                .names()
                .first()
                .cloned()
                .unwrap_or_default()
        };
        let origin = "00000000000000000000.log";
        let dropped = [
            "/sim/topics/a",
            "/sim/topics/d",
            "/sim/offsets/core-0",
            "/sim/offsets/core-1",
        ];
        for dir in dropped {
            assert_ne!(first(dir), origin, "{mode}: nothing dropped in {dir}");
        }
        let segments = disk
            .subdir("/sim/topics/b")
            .names()
            .iter()
            .filter(|n| n.ends_with(".log"))
            .count();
        assert!(segments > 1, "{mode}: topic b never rolled");
        let ledger = ledger.borrow();
        assert!(!ledger.commits.is_empty(), "{mode}: no commit was acked");
        let server = start(&disk, config(mode));
        verify(
            &server,
            &disk,
            &ledger,
            &format!("{mode} after a clean shutdown"),
        );
        server.shutdown();
        disk.assert_no_violations();
    }
}

#[test]
fn memory_mode_restarts_empty_after_a_crash() {
    let disk = SimDisk::new(BLOCK);
    let ledger = Rc::new(RefCell::new(Ledger::default()));
    let server = start(&disk, config("memory"));
    let round = Round {
        id: 0,
        records: 100,
        seed: 3,
        cut: Cut::Never,
    };
    drive(&server, &disk, &ledger, round);
    assert!(ledger.borrow().acked_records() > 0);
    server.kill();
    disk.crash();
    assert_eq!(disk.events(), 0, "memory mode touched the disk");
    let server = start(&disk, config("memory"));
    let consumers: Vec<String> = ledger
        .borrow()
        .commits
        .keys()
        .map(|(_, c)| c.clone())
        .collect();
    verify_empty(&server, &consumers, "memory after a crash");
    server.shutdown();
}
