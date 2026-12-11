use std::collections::HashMap;
use std::io;
use std::os::fd::OwnedFd;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::chan::{FanIn, Outbox};
use crate::config::Config;
use crate::logging::{debug, warning};
use crate::server::AllCoresServing;
use crate::storage::{HookDir, HookFile, Reservation};
use crate::util::now_micros;

pub use crate::storage::SegmentInfo;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Policy {
    pub max_bytes: Option<u64>,
    pub max_age: Option<Duration>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Actions {
    pub drop_before: Option<u64>,
    pub roll: bool,
}

/// Evaluates `policy` over a log's segments, oldest first with the active
/// one last, at server time `now` (µs since the epoch, like `append_ts`).
///
/// - Size: drops the oldest closed segments while the total exceeds
///   `max_bytes`.
/// - Age: drops the oldest closed segments whose newest batch is older than
///   `max_age`. A segment without timestamps is never dropped by age, and
///   neither is anything after it.
/// - Rolls the active segment once its oldest batch is older than
///   `max_age`.
pub fn evaluate(segments: &[SegmentInfo], policy: &Policy, now: i64) -> Actions {
    let closed = segments.iter().take_while(|s| s.closed).count();
    let mut drop = 0;
    if let Some(max) = policy.max_bytes {
        let mut total: u64 = segments.iter().map(|s| s.bytes).sum();
        while drop < closed && total > max {
            total -= segments[drop].bytes;
            drop += 1;
        }
    }
    let mut roll = false;
    if let Some(age) = policy.max_age {
        let age = i64::try_from(age.as_micros()).unwrap_or(i64::MAX);
        let expired = |ts: Option<i64>| ts.is_some_and(|t| now.saturating_sub(t) > age);
        let by_age = segments[..closed]
            .iter()
            .take_while(|s| expired(s.newest_ts))
            .count();
        drop = drop.max(by_age);
        roll = segments
            .last()
            .is_some_and(|s| !s.closed && expired(s.oldest_ts));
    }
    Actions {
        drop_before: (drop > 0).then(|| segments[drop].base_offset),
        roll,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum LogKey {
    Topic(usize),
    Offsets(u16),
}

#[derive(Debug)]
pub(crate) enum ToRetention {
    Snapshot {
        log: LogKey,
        segments: Vec<SegmentInfo>,
    },
    Released(Vec<Released>),
    Pressure,
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ToCore {
    DropBefore { log: LogKey, offset: u64 },
    Roll { log: LogKey },
}

#[derive(Debug)]
pub(crate) enum Released {
    File {
        dir: PathBuf,
        log_name: String,
        index_name: String,
        fd: Option<OwnedFd>,
    },
    Hook {
        dir: Arc<dyn HookDir>,
        log_name: String,
        index_name: String,
        file: Box<dyn HookFile>,
    },
    Memory {
        data: Vec<u8>,
        reservation: Option<Reservation>,
    },
}

const PRESSURE_SPACING: Duration = Duration::from_millis(5);

pub(crate) fn run(
    _serving: AllCoresServing,
    config: Arc<Config>,
    inbox: FanIn<ToRetention>,
    cores: Vec<Outbox<ToCore>>,
) {
    lower_priority();
    let mut planner = Planner {
        topics: config
            .topics
            .iter()
            .map(|t| {
                let policy = Policy {
                    max_bytes: t.retention_bytes,
                    max_age: t.retention_age,
                };
                (policy, t.core)
            })
            .collect(),
        snapshots: HashMap::new(),
        cores,
    };
    let interval = config.retention_check_interval;
    let mut next_check = Instant::now() + interval;
    let mut last_check = Instant::now();
    let mut running = planner.cores.len();
    while running > 0 {
        inbox.wait(next_check.saturating_duration_since(Instant::now()));
        let mut pressure = false;
        let alive = inbox.drain(|msg| match msg {
            ToRetention::Snapshot { log, segments } => {
                planner.snapshots.insert(log, segments);
            }
            ToRetention::Released(segments) => segments.into_iter().for_each(free),
            ToRetention::Pressure => pressure = true,
            ToRetention::Stopped => running -= 1,
        });
        let now = Instant::now();
        let due = now >= next_check;
        if due || (pressure && now - last_check >= PRESSURE_SPACING) {
            planner.check();
            last_check = now;
            if due {
                next_check = now + interval;
            }
        }
        if !alive {
            break;
        }
    }
    debug!("retention thread stopped");
}

struct Planner {
    topics: Vec<(Policy, u16)>,
    snapshots: HashMap<LogKey, Vec<SegmentInfo>>,
    cores: Vec<Outbox<ToCore>>,
}

impl Planner {
    fn check(&self) {
        let now = now_micros();
        for (&log, segments) in &self.snapshots {
            let (core, actions) = match log {
                LogKey::Topic(i) => {
                    let (policy, core) = &self.topics[i];
                    (*core, evaluate(segments, policy, now))
                }
                LogKey::Offsets(core) => (
                    core,
                    Actions {
                        drop_before: (segments.len() > 1)
                            .then(|| segments[segments.len() - 1].base_offset),
                        roll: false,
                    },
                ),
            };
            let outbox = &self.cores[core as usize];
            if let Some(offset) = actions.drop_before {
                let _ = outbox.send(ToCore::DropBefore { log, offset });
            }
            if actions.roll {
                let _ = outbox.send(ToCore::Roll { log });
            }
        }
    }
}

fn free(r: Released) {
    match r {
        Released::File {
            dir,
            log_name,
            index_name,
            fd,
        } => {
            remove_index_then_segment(
                &index_name,
                &log_name,
                |name| std::fs::remove_file(dir.join(name)),
                |name| dir.join(name).display().to_string(),
            );
            // Durable before the next (newer) segment's deletion, so a crash
            // never leaves a gap in the log.
            if let Err(e) = std::fs::File::open(&dir).and_then(|d| d.sync_all()) {
                warning!("syncing {}: {e}", dir.display());
            }
            // Closing last, after the unlink, is what frees the extents:
            // that slow part happens here, not on the core.
            drop(fd);
        }
        Released::Hook {
            dir,
            log_name,
            index_name,
            file,
        } => {
            remove_index_then_segment(
                &index_name,
                &log_name,
                |name| dir.remove(name),
                |name| format!("{name} in {dir:?}"),
            );
            if let Err(e) = dir.sync_dir() {
                warning!("syncing {dir:?}: {e}");
            }
            drop(file);
        }
        Released::Memory { data, reservation } => {
            drop(data);
            drop(reservation);
        }
    }
}

fn remove_index_then_segment(
    index: &str,
    segment: &str,
    remove: impl Fn(&str) -> io::Result<()>,
    describe: impl Fn(&str) -> String,
) {
    match remove(index) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => {
            warning!("deleting {}: {e}", describe(index));
        }
        _ => {}
    }
    if let Err(e) = remove(segment) {
        warning!("deleting {}: {e}", describe(segment));
    }
}

fn lower_priority() {
    // SAFETY: plain syscall; on Linux, `who = 0` with PRIO_PROCESS is the
    // calling thread.
    let rc = unsafe { libc::setpriority(libc::PRIO_PROCESS, 0, 10) };
    if rc != 0 {
        debug!(
            "lowering the retention thread's priority failed: {}",
            io::Error::last_os_error()
        );
    }
}
