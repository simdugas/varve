mod support;

use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};

use support::Rng;
use support::crash::{self, Ledger, Load, NoWatch, Watch};
use support::varved::{Retained, Varved, shell, work_dir};

const RECORDS: u32 = 200;

fn kill_window(round: Duration) -> u64 {
    round.as_millis() as u64 * 11 / 10 + 1
}

fn dmlw_mode() -> String {
    std::env::var("VARVE_DMLW_MODE").unwrap_or_else(|_| "group_commit".into())
}

fn load(id: u32, rng: &mut Rng) -> Load {
    Load {
        id,
        records: RECORDS,
        seed: rng.next_u64(),
    }
}

fn kill_loop(mode: &str, seed: u64, rounds: u32) {
    let work = work_dir(&format!("{mode}-{seed}"));
    let data = work.join("data");
    let mut rng = Rng::new(seed);
    let mut ledger = Rc::new(RefCell::new(Ledger::default()));
    let mut server = Varved::start(&work, &data, mode);
    let started = Instant::now();
    crash::drive(server.addr(), &ledger, load(0, &mut rng), Rc::new(NoWatch));
    let window = kill_window(started.elapsed());
    assert_eq!(
        ledger.borrow().acked_records(),
        RECORDS as usize * crash::TOPICS.len(),
        "{mode} seed {seed}: an uninterrupted round wasn't fully acked"
    );
    for id in 1..=rounds {
        let delay = Duration::from_millis(rng.below(window));
        let context = format!("{mode} seed {seed} round {id} kill after {delay:?}");
        if mode == "memory" {
            ledger = Rc::new(RefCell::new(Ledger::default()));
        }
        let killer = server.kill_after(delay);
        crash::drive(server.addr(), &ledger, load(id, &mut rng), Rc::new(NoWatch));
        killer.join().unwrap();
        server.kill();
        let retained = Retained::of(&data);

        if rng.chance(1, 3) {
            let mut s = Varved::spawn(&work, &data, mode);
            std::thread::sleep(Duration::from_millis(rng.below(30)));
            s.kill();
        }
        server = Varved::try_start(&work, &data, mode)
            .unwrap_or_else(|e| panic!("{context}: restart failed: {e}"));
        let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if mode == "memory" {
                crash::verify_empty(server.addr(), &crash::consumers(&ledger.borrow()), &context);
            } else {
                let dropped = |topic: &str, offset| retained.dropped(topic, offset);
                crash::verify(server.addr(), &ledger.borrow(), &dropped, &context);
            }
        }));
        if let Err(e) = checked {
            eprintln!("{}", server.log_tail());
            std::panic::resume_unwind(e);
        }
    }
    server.stop();
    let _ = std::fs::remove_dir_all(&work);
}

#[test]
fn group_commit_keeps_acked_data_across_kills() {
    for seed in 0..3 {
        kill_loop("group_commit", seed, 3);
    }
}

#[test]
fn fsync_keeps_acked_data_across_kills() {
    for seed in 0..3 {
        kill_loop("fsync", seed, 3);
    }
}

#[test]
fn memory_mode_restarts_empty_after_kills() {
    for seed in 0..2 {
        kill_loop("memory", seed, 3);
    }
}

#[test]
#[ignore = "long sweep; run with --ignored"]
fn kill_loop_long() {
    let (first, seeds) = (env_u64("S8_FIRST_SEED", 1000), env_u64("S8_SEEDS", 50));
    for mode in ["group_commit", "fsync", "memory"] {
        for seed in first..first + seeds {
            kill_loop(mode, seed, 5);
        }
    }
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_path(key: &str) -> PathBuf {
    PathBuf::from(std::env::var(key).unwrap_or_else(|_| panic!("{key} is required")))
}

struct Marks {
    cmd: String,
    last: Cell<Instant>,
    emitted: RefCell<Vec<usize>>,
}

impl Watch for Marks {
    fn acked(&self, _acks: u64, ledger: &Ledger) {
        if self.last.get().elapsed() < Duration::from_millis(20) {
            return;
        }
        let n = ledger.acks.len();
        shell(&self.cmd, &format!("ack-{n}")).expect("inserting a dm-log-writes mark");
        self.emitted.borrow_mut().push(n);
        self.last.set(Instant::now());
    }
}

#[test]
#[ignore = "run by scripts/dm-log-writes.sh"]
fn dm_log_writes_record() {
    let (work, data) = (env_path("VARVE_DMLW_WORK"), env_path("VARVE_DMLW_DATA"));
    let ledger_path = env_path("VARVE_DMLW_LEDGER");
    let mode = dmlw_mode();
    let mut rng = Rng::new(env_u64("VARVE_DMLW_SEED", 1));
    let marks = Rc::new(Marks {
        cmd: std::env::var("VARVE_DMLW_MARK").expect("VARVE_DMLW_MARK is required"),
        last: Cell::new(Instant::now()),
        emitted: RefCell::new(Vec::new()),
    });
    let ledger = Rc::new(RefCell::new(Ledger::default()));
    let mut server = Varved::start(&work, &data, &mode);
    let started = Instant::now();
    crash::drive(server.addr(), &ledger, load(0, &mut rng), marks.clone());
    let window = kill_window(started.elapsed());
    for id in 1..3 {
        crash::drive(server.addr(), &ledger, load(id, &mut rng), marks.clone());
    }
    let killer = server.kill_after(Duration::from_millis(rng.below(window)));
    crash::drive(server.addr(), &ledger, load(3, &mut rng), marks.clone());
    killer.join().unwrap();
    server.kill();
    marks.last.set(Instant::now() - Duration::from_secs(1));
    marks.acked(0, &ledger.borrow());
    std::fs::write(&ledger_path, ledger.borrow().to_text()).unwrap();
    let emitted: Vec<String> = marks
        .emitted
        .borrow()
        .iter()
        .map(usize::to_string)
        .collect();
    std::fs::write(
        ledger_path.with_extension("marks"),
        emitted.join("\n") + "\n",
    )
    .unwrap();
}

#[test]
#[ignore = "run by scripts/dm-log-writes.sh"]
fn dm_log_writes_check() {
    let (work, data) = (env_path("VARVE_DMLW_WORK"), env_path("VARVE_DMLW_DATA"));
    let text = std::fs::read_to_string(env_path("VARVE_DMLW_LEDGER")).unwrap();
    let n = env_u64("VARVE_DMLW_ACKS", 0) as usize;
    let mode = dmlw_mode();
    let ledger = Ledger::from_text(&text, n);
    std::fs::create_dir_all(&work).unwrap();
    let retained = Retained::of(&data);
    let server = Varved::try_start(&work, &data, &mode)
        .unwrap_or_else(|e| panic!("recovery failed with {n} acks: {e}"));
    let dropped = |topic: &str, offset| retained.dropped(topic, offset);
    crash::verify(
        server.addr(),
        &ledger,
        &dropped,
        &format!("replay with {n} acks"),
    );
    server.stop();
}
