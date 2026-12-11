use std::collections::HashMap;
use std::fmt;
use std::fs::File;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc;
use std::thread::JoinHandle;

use crate::chan;
use crate::config::{Config, Durability};
use crate::interlock;
use crate::logging::{info, warning};
use crate::offsets;
use crate::preflight;
use crate::retention;
use crate::shard::{self, Control, Go, Links, Report, Topology};
use crate::storage::SegmentBudget;

pub use crate::shard::StartOptions;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreEndpoint {
    pub tcp: SocketAddr,
    pub uds: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartError {
    message: String,
    permanent: bool,
}

impl StartError {
    fn new(message: String) -> Self {
        StartError {
            message,
            permanent: false,
        }
    }

    fn permanent(message: String) -> Self {
        StartError {
            message,
            permanent: true,
        }
    }

    /// Whether retrying without a change is pointless. `varved` exits with
    /// [`crate::cli::EXIT_CONFIG`] then, so a supervisor doesn't loop.
    pub fn is_permanent(&self) -> bool {
        self.permanent
    }
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for StartError {}

#[derive(Debug)]
pub struct Server {
    threads: Vec<JoinHandle<()>>,
    retention: Option<JoinHandle<()>>,
    controls: Vec<Arc<Control>>,
    endpoints: Vec<CoreEndpoint>,
    _lock: Option<Arc<File>>,
}

#[derive(Debug, Clone)]
pub struct ShutdownHandle(Vec<Arc<Control>>);

impl ShutdownHandle {
    pub fn begin(&self) {
        for c in &self.0 {
            c.drain();
        }
    }
}

fn check_force_truncate(config: &Config, names: &[String]) -> Result<(), StartError> {
    let known = |n: &str| n == "__offsets" || config.topics.iter().any(|t| t.name == n);
    let unknown: Vec<&str> = names
        .iter()
        .map(String::as_str)
        .filter(|n| !known(n))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let valid: Vec<String> = config
        .topics
        .iter()
        .map(|t| format!("{:?}", t.name))
        .chain(["\"__offsets\"".to_string()])
        .collect();
    Err(StartError::permanent(format!(
        "--force-truncate: no topic named {}; valid names: {}",
        unknown
            .iter()
            .map(|n| format!("{n:?}"))
            .collect::<Vec<_>>()
            .join(", "),
        valid.join(", ")
    )))
}

fn warn_unbounded_memory_topics(config: &Config) {
    if config.durability != Durability::Memory {
        return;
    }
    for t in &config.topics {
        if t.retention_bytes.is_none() && t.retention_age.is_none() {
            warning!(
                "topic {:?} has no retention policy in memory mode: once \
                 memory_mode_max_bytes is reached, producers wait forever",
                t.name
            );
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct AllCoresServing(());

impl AllCoresServing {
    fn wait(reports: &mpsc::Receiver<(u16, Report)>, cores: usize) -> Result<Self, String> {
        let mut failure = None;
        for _ in 0..cores {
            match reports.recv() {
                Ok((_, Report::Serving)) => {}
                Ok((_, Report::Failed(e))) => {
                    failure.get_or_insert(e);
                }
                Ok((_, Report::Opened { .. })) | Err(_) => {
                    failure.get_or_insert_with(|| "a core exited during startup".to_string());
                }
            }
        }
        match failure {
            None => Ok(AllCoresServing(())),
            Some(e) => Err(e),
        }
    }
}

impl Server {
    /// Starts every core: recovers all logs (ADR 0009), replays consumer
    /// offsets (ADR 0011) and starts listening. Returns once every core
    /// serves.
    pub fn start(config: Config, options: StartOptions) -> Result<Server, StartError> {
        crate::logging::set_level(config.log_level);
        for w in preflight::run(&config).map_err(|e| StartError::permanent(e.to_string()))? {
            warning!("{w}");
        }
        check_force_truncate(&config, &options.force_truncate)?;
        let lock = match shard::data_dir(&config) {
            Some(dir) if options.storage.is_none() => Some(
                interlock::lock_data_dir(dir, options.lock_wait.unwrap_or(interlock::LOCK_WAIT))
                    .map(Arc::new)
                    .map_err(StartError::new)?,
            ),
            _ => None,
        };
        warn_unbounded_memory_topics(&config);
        let config = Arc::new(config);
        let options = Arc::new(options);
        let cpus = shard::allowed_cpus();
        let (report_tx, report_rx) = mpsc::channel();
        let (to_retention, retention_inbox) = chan::fan_in(usize::from(config.cores))
            .map_err(|e| StartError::new(format!("eventfd: {e}")))?;
        let mut to_retention = to_retention.into_iter();
        let budget = (config.durability == Durability::Memory)
            .then(|| Arc::new(SegmentBudget::new(config.memory_mode_max_bytes)));
        let mut threads = Vec::new();
        let mut controls = Vec::new();
        let mut gos = Vec::new();
        let mut outboxes = Vec::new();
        for i in 0..config.cores {
            let control =
                Arc::new(Control::new().map_err(|e| StartError::new(format!("eventfd: {e}")))?);
            let (outbox, inbox) =
                chan::channel().map_err(|e| StartError::new(format!("eventfd: {e}")))?;
            outboxes.push(outbox);
            let (go_tx, go_rx) = mpsc::channel();
            let links = Links {
                control: control.clone(),
                report: report_tx.clone(),
                go: go_rx,
                retention: to_retention.next().expect("one queue per core"),
                inbox,
                budget: budget.clone(),
                lock: lock.clone(),
            };
            let cpu = (!cpus.is_empty()).then(|| cpus[i as usize % cpus.len()]);
            let (config, options) = (config.clone(), options.clone());
            let t = std::thread::Builder::new()
                .name(format!("bus-core-{i}"))
                .spawn(move || shard::run(i, cpu, config, options, links))
                .map_err(|e| StartError::new(format!("spawning core {i}: {e}")))?;
            threads.push(t);
            controls.push(control);
            gos.push(go_tx);
        }
        drop(report_tx);
        let mut server = Server {
            threads,
            retention: None,
            controls,
            endpoints: Vec::new(),
            _lock: lock,
        };

        let n = config.cores as usize;
        let mut endpoints = vec![None; n];
        let mut entries = Vec::new();
        let mut failure = None;
        for _ in 0..n {
            match report_rx.recv() {
                Ok((
                    _,
                    Report::Opened {
                        core,
                        offsets,
                        tcp,
                        uds,
                    },
                )) => {
                    endpoints[core as usize] = Some(CoreEndpoint { tcp, uds });
                    entries.extend(offsets);
                }
                Ok((_, Report::Failed(e))) => {
                    failure.get_or_insert(e);
                }
                Ok((_, Report::Serving)) | Err(_) => {
                    failure.get_or_insert_with(|| "a core exited during startup".to_string());
                }
            }
        }
        if let Some(e) = failure {
            for g in &gos {
                let _ = g.send(Go::Abort);
            }
            server.join();
            return Err(StartError::new(e));
        }
        server.endpoints = endpoints
            .into_iter()
            .map(|e| e.expect("reported"))
            .collect();

        let topology = Arc::new(Topology {
            cores: server
                .endpoints
                .iter()
                .map(|e| {
                    let uds = e.uds.as_ref().map(|p| p.display().to_string());
                    (e.tcp.to_string(), uds.unwrap_or_default())
                })
                .collect(),
            owner: config
                .topics
                .iter()
                .map(|t| (t.name.clone(), t.core))
                .collect(),
            names: config.topics.iter().map(|t| t.name.clone()).collect(),
        });
        let mut per_core: HashMap<u16, Vec<offsets::Entry>> = HashMap::new();
        for e in offsets::merge(entries) {
            let core = topology.owner.get(&e.topic).copied().unwrap_or(0);
            per_core.entry(core).or_default().push(e);
        }
        for (i, g) in gos.iter().enumerate() {
            let _ = g.send(Go::Serve {
                topology: topology.clone(),
                offsets: per_core.remove(&(i as u16)).unwrap_or_default(),
            });
        }
        let serving = match AllCoresServing::wait(&report_rx, n) {
            Ok(s) => s,
            Err(e) => {
                server.kill_all();
                server.join();
                return Err(StartError::new(e));
            }
        };
        if options.storage.is_none() {
            shard::remove_orphan_offsets(serving, &config);
        }
        let cfg = config.clone();
        let spawned = std::thread::Builder::new()
            .name("bus-retention".into())
            .spawn(move || retention::run(serving, cfg, retention_inbox, outboxes));
        match spawned {
            Ok(t) => server.retention = Some(t),
            Err(e) => {
                server.kill_all();
                server.join();
                return Err(StartError::new(format!(
                    "spawning the retention thread: {e}"
                )));
            }
        }
        info!(
            "started {} cores in {:?} mode, {} topics",
            n,
            config.durability,
            config.topics.len()
        );
        Ok(server)
    }

    pub fn endpoints(&self) -> &[CoreEndpoint] {
        &self.endpoints
    }

    pub fn begin_shutdown(&self) {
        self.shutdown_handle().begin();
    }

    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle(self.controls.clone())
    }

    /// Graceful shutdown: stops accepting, drains in-flight requests, syncs
    /// every log, and waits for the cores to exit.
    pub fn shutdown(mut self) {
        self.begin_shutdown();
        self.join();
    }

    /// Stops every core at once, without draining or syncing: what a crash
    /// does to the server's memory (unsynced staging is lost).
    pub fn kill(mut self) {
        self.kill_all();
        self.join();
    }

    fn kill_all(&self) {
        for c in &self.controls {
            c.kill();
        }
    }

    pub fn wait(mut self) {
        self.join();
    }

    fn join(&mut self) {
        for t in self.threads.drain(..) {
            if t.join().is_err() {
                warning!("a core thread panicked");
            }
        }
        if let Some(t) = self.retention.take()
            && t.join().is_err()
        {
            warning!("the retention thread panicked");
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if !self.threads.is_empty() {
            self.kill_all();
            self.join();
        }
    }
}
