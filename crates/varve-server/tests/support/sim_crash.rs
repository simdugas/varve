use std::cell::RefCell;
use std::ops::Range;
use std::path::Path;
use std::rc::Rc;
use std::time::{Duration, Instant};

use varve_server::config::Config;
use varve_server::server::{Server, StartOptions};

use super::crash::{self, Load, TOPICS, Watch};
use super::sim_disk::{Removal, SimDisk};

pub use super::crash::Ledger;

pub fn config(durability: &str) -> Config {
    Config::parse(&crash::config_toml(
        Path::new("/sim"),
        durability,
        "error",
        None,
    ))
    .expect("test config parses")
}

pub fn start(disk: &SimDisk, config: Config) -> Server {
    try_start(disk, config).unwrap_or_else(|e| panic!("server failed to restart: {e}"))
}

pub fn try_start(disk: &SimDisk, config: Config) -> Result<Server, String> {
    super::capture_logs();
    judge_retention(disk);
    let options = StartOptions {
        storage: Some(disk.hook()),
        ..StartOptions::default()
    };
    Server::start(config, options).map_err(|e| e.to_string())
}

fn topic_dir(disk: &SimDisk, topic: &str) -> SimDisk {
    disk.subdir(&format!("/sim/topics/{topic}"))
}

const STAGED: u64 = 4 << 10;

pub fn judge_retention(disk: &SimDisk) {
    let block = varve_server::storage::HookDir::block_size(disk) as u64;
    for (topic, _) in TOPICS {
        topic_dir(disk, topic).judge_removals(move |name, files| {
            let base = crash::segment_base(name)?;
            let floor = crash::retention_floor(topic, &crash::segments(files, block, STAGED))?;
            (base >= floor).then(|| {
                format!("retention deleted segment {base} of {topic}, but its policy keeps the log from {floor}")
            })
        });
    }
}

fn deleted_offsets(r: &Removal) -> Option<Range<u64>> {
    let base = crash::segment_base(&r.name)?;
    let end = r
        .listing
        .iter()
        .filter_map(|n| crash::segment_base(n))
        .filter(|&b| b > base)
        .min()
        .unwrap_or(u64::MAX);
    Some(base..end)
}

pub fn dropped(disk: &SimDisk, topic: &str, offset: u64) -> Result<(), String> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let covered = topic_dir(disk, topic)
            .removals()
            .iter()
            .filter_map(deleted_offsets)
            .any(|r| r.contains(&offset));
        if covered {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err("no segment holding it was deleted".into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cut {
    Never,
    AfterEvents(u64),
    AfterAcks(u64),
}

#[derive(Debug, Clone, Copy)]
pub struct Round {
    pub id: u32,
    pub records: u32,
    pub seed: u64,
    pub cut: Cut,
}

struct DiskWatch {
    disk: SimDisk,
    cut: Cut,
    durable: bool,
}

impl Watch for DiskWatch {
    fn produced(&self, topic: &str, offset: u64, value: &[u8]) {
        assert!(
            !self.durable || topic_dir(&self.disk, topic).durable_contains(value),
            "{topic}@{offset} was acked before it was durable"
        );
    }

    fn committed(&self, topic: &str, consumer: &str, offset: u64) {
        let core = crash::core_of(topic);
        assert!(
            !self.durable
                || self
                    .disk
                    .subdir(&format!("/sim/offsets/core-{core}"))
                    .durable_contains(&crash::commit_bytes(topic, consumer, offset)),
            "commit {offset} of {consumer} on {topic} was acked before it was durable"
        );
    }

    fn acked(&self, acks: u64, _ledger: &Ledger) {
        if self.cut == Cut::AfterAcks(acks) {
            self.disk.cut_power();
        }
    }
}

pub fn drive(server: &Server, disk: &SimDisk, ledger: &Rc<RefCell<Ledger>>, round: Round) {
    if let Cut::AfterEvents(n) = round.cut {
        disk.cut_power_after(n);
    }
    let watch = DiskWatch {
        disk: disk.clone(),
        cut: round.cut,
        durable: disk.events() > 0,
    };
    let load = Load {
        id: round.id,
        records: round.records,
        seed: round.seed,
    };
    let connected = crash::drive(server.endpoints()[0].tcp, ledger, load, Rc::new(watch));
    assert!(connected, "round {}: couldn't connect", round.id);
}

pub fn verify(server: &Server, disk: &SimDisk, ledger: &Ledger, context: &str) {
    let dropped = |topic: &str, offset| dropped(disk, topic, offset);
    crash::verify(server.endpoints()[0].tcp, ledger, &dropped, context);
}

pub fn verify_empty(server: &Server, consumers: &[String], context: &str) {
    crash::verify_empty(server.endpoints()[0].tcp, consumers, context);
}
