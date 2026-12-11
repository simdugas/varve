use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::os::fd::RawFd;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::mpsc::{Receiver, Sender};
use std::time::Duration;

use monoio::net::{TcpListener, UnixListener};
use monoio::{IoUringDriver, RuntimeBuilder};

use crate::chan::{EventFd, Inbox, Outbox};
use crate::config::{Config, Durability};
use crate::interlock;
use crate::logging::{self, error, info, warning};
use crate::net;
use crate::offsets::{self, Entry, Offsets};
use crate::retention::{LogKey, ToCore, ToRetention};
use crate::server::AllCoresServing;
use crate::stats::CoreStats;
use crate::storage::{
    FileBackend, Log, LogConfig, MemoryBackend, Pool, PoolConfig, SegmentBudget, StorageError,
    StorageHook, has_segments, remove_log_dir,
};
use crate::topic::{DirBackend, FlushPolicy, Topic, TopicEnv};
use crate::util::{Buffers, CancelSafe, Counter, Either, Notify, race};

const STAGING_WAIT_LIMIT: Duration = Duration::from_millis(10);

#[derive(Debug)]
pub(crate) struct Topology {
    pub(crate) cores: Vec<(String, String)>,
    pub(crate) owner: HashMap<String, u16>,
    pub(crate) names: Vec<String>,
}

pub(crate) enum Route {
    Owned(Rc<Topic>),
    Remote(u16),
}

#[derive(Debug, Clone, Default)]
pub struct StartOptions {
    /// Topics (or `__offsets` for every core's offsets log) to recover with
    /// `--force-truncate` (ADR 0009).
    pub force_truncate: Vec<String>,
    /// Runs every durable log over storage supplied by a test harness
    /// instead of O_DIRECT files (ADR 0014). `None` (the default) uses the
    /// data directory on disk.
    pub storage: Option<StorageHook>,
    /// How long startup waits for the data-dir lock before it refuses
    /// (ADR 0009's startup interlock). `None` (the default) is the fixed
    /// 10 s; tests shorten it. Not a config key.
    pub lock_wait: Option<Duration>,
}

pub(crate) enum Report {
    Opened {
        core: u16,
        offsets: Vec<Entry>,
        tcp: SocketAddr,
        uds: Option<PathBuf>,
    },
    Serving,
    Failed(String),
}

pub(crate) enum Go {
    Serve {
        topology: Arc<Topology>,
        offsets: Vec<Entry>,
    },
    Abort,
}

const RUN: u8 = 0;
const DRAIN: u8 = 1;
const KILL: u8 = 2;

#[derive(Debug)]
pub(crate) struct Control {
    command: AtomicU8,
    wake: EventFd,
}

impl Control {
    pub(crate) fn new() -> io::Result<Self> {
        Ok(Control {
            command: AtomicU8::new(RUN),
            wake: EventFd::new()?,
        })
    }

    pub(crate) fn drain(&self) {
        self.send(DRAIN);
    }

    pub(crate) fn kill(&self) {
        self.send(KILL);
    }

    fn send(&self, cmd: u8) {
        self.command.fetch_max(cmd, Ordering::SeqCst);
        self.wake.notify();
    }

    async fn wait(&self) -> u8 {
        let waiter = match self.wake.waiter() {
            Ok(w) => w,
            Err(e) => {
                error!("cannot watch the control eventfd: {e}");
                return KILL;
            }
        };
        loop {
            let cmd = self.command.load(Ordering::SeqCst);
            if cmd != RUN {
                return cmd;
            }
            if let Err(e) = waiter.wait().await {
                error!("reading the control eventfd failed: {e}");
                return KILL;
            }
        }
    }
}

pub(crate) struct Links {
    pub(crate) control: Arc<Control>,
    pub(crate) report: Sender<(u16, Report)>,
    pub(crate) go: Receiver<Go>,
    pub(crate) retention: Outbox<ToRetention>,
    pub(crate) inbox: Inbox<ToCore>,
    pub(crate) budget: Option<Arc<SegmentBudget>>,
    pub(crate) lock: Option<Arc<std::fs::File>>,
}

pub(crate) struct Core {
    pub(crate) index: u16,
    pub(crate) config: Arc<Config>,
    pub(crate) topology: Arc<Topology>,
    pub(crate) routes: HashMap<String, Route>,
    pub(crate) owned: Vec<Rc<Topic>>,
    pub(crate) offsets: Offsets,
    pub(crate) pool: Pool,
    pub(crate) buffers: Rc<Buffers>,
    pub(crate) stats: CoreStats,
    pub(crate) shutting_down: Cell<bool>,
    pub(crate) stop: Notify,
    pub(crate) in_flight: Rc<Counter>,
    next_conn: Cell<u64>,
    pub(crate) conns: RefCell<HashMap<u64, RawFd>>,
    pub(crate) conns_closed: Notify,
    pub(crate) retention: Outbox<ToRetention>,
    inbox_wake: Arc<EventFd>,
    inbox_done: Cell<bool>,
    inbox_closed: Notify,
}

impl Core {
    pub(crate) fn route(&self, topic: &str) -> Option<&Route> {
        self.routes.get(topic)
    }

    pub(crate) fn conn_id(&self) -> u64 {
        let id = self.next_conn.get();
        self.next_conn.set(id + 1);
        id
    }

    pub(crate) async fn relieve_staging(&self) {
        crate::stats::add(&self.stats.backpressure_waits, 1);
        let freed = self.pool.staging_freed();
        let mut synced = false;
        for t in self.owned.iter().chain([&self.offsets.log]) {
            if t.has_unsynced() {
                synced = true;
                let _ = t.sync().await;
            }
        }
        if !synced {
            race(
                CancelSafe(freed),
                CancelSafe(monoio::time::sleep(STAGING_WAIT_LIMIT)),
            )
            .await;
        }
    }

    pub(crate) async fn wait_for_memory(&self, topic: &Topic) -> bool {
        crate::stats::add(&self.stats.backpressure_waits, 1);
        let _ = self.retention.send(ToRetention::Pressure);
        monoio::time::sleep(Duration::from_millis(2)).await;
        !self.shutting_down.get() && topic.check().is_ok()
    }

    fn topic_for(&self, key: LogKey) -> Option<&Rc<Topic>> {
        match key {
            LogKey::Offsets(_) => Some(&self.offsets.log),
            LogKey::Topic(_) => self.owned.iter().find(|t| t.key == key),
        }
    }

    async fn on_retention(&self, cmd: ToCore) {
        match cmd {
            ToCore::DropBefore { log, offset } => {
                let Some(topic) = self.topic_for(log) else {
                    return;
                };
                let offset = match log {
                    LogKey::Offsets(_) => offset.min(self.offsets.durable_snapshot()),
                    LogKey::Topic(_) => offset,
                };
                let released = topic.drop_before(offset).await;
                if !released.is_empty() {
                    let _ = self.retention.send(ToRetention::Released(released));
                }
            }
            ToCore::Roll { log } => {
                if let Some(topic) = self.topic_for(log) {
                    topic.roll().await;
                }
            }
        }
    }
}

async fn retention_inbox(core: Rc<Core>, inbox: Inbox<ToCore>) {
    match inbox.wake.waiter() {
        Err(e) => error!("cannot watch the retention eventfd: {e}"),
        Ok(waiter) => loop {
            while let Some(cmd) = inbox.try_recv() {
                if core.shutting_down.get() {
                    break;
                }
                core.on_retention(cmd).await;
            }
            if core.shutting_down.get() {
                break;
            }
            if let Err(e) = waiter.wait().await {
                error!("reading the retention eventfd failed: {e}");
                break;
            }
        },
    }
    core.inbox_done.set(true);
    core.inbox_closed.notify();
}

async fn stop_inbox(core: &Core) {
    core.inbox_wake.notify();
    while !core.inbox_done.get() {
        let closed = core.inbox_closed.wait();
        if core.inbox_done.get() {
            break;
        }
        closed.await;
    }
}

pub(crate) fn run(
    index: u16,
    cpu: Option<usize>,
    config: Arc<Config>,
    options: Arc<StartOptions>,
    links: Links,
) {
    logging::set_core(index);
    if let Some(cpu) = cpu {
        pin_to_cpu(cpu);
    }
    let report = links.report.clone();
    let send = |r| {
        let _ = report.send((index, r));
    };
    let build = || {
        RuntimeBuilder::<IoUringDriver>::new()
            .with_entries(crate::preflight::RING_ENTRIES)
            .enable_timer()
            .build()
    };
    let runtime = match links.lock.as_deref() {
        None => {
            let _setup = interlock::ring_setup();
            build()
        }
        Some(lock) => interlock::build_locked_runtime(lock, build),
    };
    let mut runtime = match runtime {
        Ok(r) => r,
        Err(e) => {
            send(Report::Failed(format!(
                "core {index}: io_uring runtime: {e}"
            )));
            return;
        }
    };
    runtime.block_on(async move {
        let env = TopicEnv {
            durability: config.durability,
            retention: links.retention.clone(),
            budget: links.budget.clone(),
        };
        let opened = match open(index, &config, &options, &env).await {
            Ok(o) => o,
            Err(e) => {
                send(Report::Failed(format!("core {index}: {e}")));
                return;
            }
        };
        send(Report::Opened {
            core: index,
            offsets: opened.offsets_entries,
            tcp: opened.tcp_addr,
            uds: opened.uds_path.clone(),
        });
        let Ok(Go::Serve { topology, offsets }) = links.go.recv() else {
            return;
        };
        let control = links.control.clone();
        let core = match serve(index, config, topology, offsets, opened.logs, links).await {
            Ok(c) => c,
            Err(e) => {
                send(Report::Failed(format!("core {index}: {e}")));
                return;
            }
        };
        start_listeners(&core, opened.tcp, opened.uds);
        send(Report::Serving);
        info!("serving on {}", opened.tcp_addr);

        let cmd = control.wait().await;
        if cmd == DRAIN {
            drain(&core).await;
            close_connections(&core, libc::SHUT_RD).await;
        } else {
            warning!("killed: stopping without draining");
            kill(&core);
            close_connections(&core, libc::SHUT_RDWR).await;
        }
        stop_inbox(&core).await;
        if let Some(p) = opened.uds_path {
            let _ = std::fs::remove_file(p);
        }
        let _ = core.retention.send(ToRetention::Stopped);
    });
}

struct Logs {
    topics: Vec<Topic>,
    offsets_log: Topic,
    pool: Pool,
}

struct Opened {
    logs: Logs,
    offsets_entries: Vec<Entry>,
    tcp: TcpListener,
    tcp_addr: SocketAddr,
    uds: Option<UnixListener>,
    uds_path: Option<PathBuf>,
}

pub(crate) fn data_dir(config: &Config) -> Option<&Path> {
    config
        .data_dir
        .as_deref()
        .filter(|_| config.durability.is_durable())
}

fn topic_dir(config: &Config, name: &str) -> Option<PathBuf> {
    data_dir(config).map(|d| d.join("topics").join(name))
}

fn offsets_dir(config: &Config, core: u16) -> Option<PathBuf> {
    data_dir(config).map(|d| d.join("offsets").join(format!("core-{core}")))
}

async fn backend(dir: Option<PathBuf>, hook: Option<&StorageHook>) -> Result<DirBackend, String> {
    match (dir, hook) {
        (None, _) => Ok(DirBackend::Memory(MemoryBackend::new(4096))),
        (Some(dir), Some(hook)) => hook
            .open(&dir)
            .map(DirBackend::Hook)
            .map_err(|e| format!("{}: {e}", dir.display())),
        (Some(dir), None) => FileBackend::open(&dir)
            .await
            .map(DirBackend::File)
            .map_err(|e| format!("{}: {e}", dir.display())),
    }
}

fn orphan_offsets_dirs(config: &Config) -> Vec<PathBuf> {
    let Some(root) = data_dir(config).map(|d| d.join("offsets")) else {
        return Vec::new();
    };
    let Ok(entries) = std::fs::read_dir(&root) else {
        return Vec::new();
    };
    let mut dirs: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .filter(|e| {
            e.file_name()
                .to_str()
                .and_then(|n| n.strip_prefix("core-"))
                .and_then(|n| n.parse::<u32>().ok())
                .is_some_and(|i| i >= u32::from(config.cores))
        })
        .map(|e| e.path())
        .collect();
    dirs.sort();
    dirs
}

pub(crate) fn remove_orphan_offsets(_serving: AllCoresServing, config: &Config) {
    let dirs = orphan_offsets_dirs(config);
    for dir in &dirs {
        match remove_log_dir(dir) {
            Ok(()) => info!(
                "deleted {}: the offsets of the removed core are in the live cores' logs",
                dir.display()
            ),
            Err(e) => warning!("deleting {}: {e}", dir.display()),
        }
    }
    if let Some(root) = dirs.first().and_then(|d| d.parent())
        && let Err(e) = std::fs::File::open(root).and_then(|d| d.sync_all())
    {
        warning!("syncing {}: {e}", root.display());
    }
}

async fn open(
    index: u16,
    config: &Config,
    options: &StartOptions,
    env: &TopicEnv,
) -> Result<Opened, String> {
    let durability = config.durability;
    let hook = options.storage.as_ref();
    let mine: Vec<_> = config
        .topics
        .iter()
        .enumerate()
        .filter(|(_, t)| t.core == index)
        .collect();
    let mut backends = Vec::with_capacity(mine.len());
    for (_, t) in &mine {
        backends.push(backend(topic_dir(config, &t.name), hook).await?);
    }
    let offsets_backend = backend(offsets_dir(config, index), hook).await?;
    let mut orphans = Vec::new();
    if index == 0 && durability.is_durable() && hook.is_none() {
        for dir in orphan_offsets_dirs(config) {
            if has_segments(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
                orphans.push(backend(Some(dir), hook).await?);
            }
        }
    }

    let align = backends
        .iter()
        .chain([&offsets_backend])
        .chain(&orphans)
        .map(crate::storage::Backend::block_size)
        .max()
        .unwrap_or(4096);
    let chunk_bytes = align.max(64 << 10);
    let pool = Pool::new(PoolConfig {
        bytes: (config.memory_pool_bytes / u64::from(config.cores)) as usize,
        chunk_bytes,
        align,
        staging_percent: 25,
    })
    .map_err(|e| format!("memory pool: {e}"))?;

    let force = |name: &str| options.force_truncate.iter().any(|n| n == name);
    let mut topics = Vec::with_capacity(mine.len());
    for ((i, t), b) in mine.iter().zip(backends) {
        let cfg = LogConfig {
            segment_bytes: t.segment_bytes,
            index_interval: 4096,
            force_truncate: force(&t.name),
        };
        let topic = Topic::open(&t.name, LogKey::Topic(*i), b, cfg, &pool, env)
            .await
            .map_err(|e| format!("topic {:?}: {e}", t.name))?;
        topics.push(topic);
    }

    let offsets_cfg = LogConfig {
        segment_bytes: config.offsets_segment_bytes,
        index_interval: 4096,
        force_truncate: force("__offsets"),
    };
    let offsets_log = Topic::open(
        "__offsets",
        LogKey::Offsets(index),
        offsets_backend,
        offsets_cfg.clone(),
        &pool,
        env,
    )
    .await
    .map_err(|e| format!("__offsets of core {index}: {e}"))?;
    let mut entries = {
        let log = offsets_log.read_log().await;
        offsets::replay(&log)
            .await
            .map_err(|e| format!("replaying __offsets of core {index}: {e}"))?
    };
    for b in orphans {
        let log = Log::open(b, offsets_cfg.clone(), &pool)
            .await
            .map_err(|e| format!("__offsets of a removed core: {e}"))?;
        if log.truncated_bytes() > 0 {
            warning!(
                "__offsets of a removed core: recovery truncated {} bytes after the end of \
                 the valid data",
                log.truncated_bytes()
            );
        }
        entries.extend(
            offsets::replay(&log)
                .await
                .map_err(|e| format!("replaying __offsets of a removed core: {e}"))?,
        );
    }

    let listen = &config.listen;
    let port = match listen.tcp_base_port {
        0 => 0,
        p => p + index,
    };
    // Bound with std: monoio's `bind` sets SO_REUSEPORT, which would let a
    // second server share the port silently.
    let tcp = std::net::TcpListener::bind(SocketAddr::new(listen.tcp_bind, port))
        .and_then(TcpListener::from_std)
        .map_err(|e| format!("binding {}:{port}: {e}", listen.tcp_bind))?;
    let tcp_addr = tcp.local_addr().map_err(|e| e.to_string())?;
    let (uds, uds_path) = match &listen.uds_dir {
        None => (None, None),
        Some(dir) => {
            let path = dir.join(format!("core-{index}.sock"));
            let l = bind_uds(dir, &path).map_err(|e| format!("binding {}: {e}", path.display()))?;
            (Some(l), Some(path))
        }
    };
    Ok(Opened {
        logs: Logs {
            topics,
            offsets_log,
            pool,
        },
        offsets_entries: entries,
        tcp,
        tcp_addr,
        uds,
        uds_path,
    })
}

fn bind_uds(dir: &Path, path: &Path) -> io::Result<UnixListener> {
    std::fs::create_dir_all(dir)?;
    // A socket file left by an earlier run would make bind fail.
    match std::fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    // monoio's `bind` sets SO_REUSEPORT, which Unix sockets reject.
    UnixListener::from_std(std::os::unix::net::UnixListener::bind(path)?)
}

async fn serve(
    index: u16,
    config: Arc<Config>,
    topology: Arc<Topology>,
    offsets: Vec<Entry>,
    logs: Logs,
    links: Links,
) -> Result<Rc<Core>, StorageError> {
    let Logs {
        topics,
        offsets_log,
        pool,
    } = logs;
    let owned: Vec<Rc<Topic>> = topics.into_iter().map(Rc::new).collect();
    let mut routes = HashMap::with_capacity(topology.owner.len());
    for (name, &core) in &topology.owner {
        routes.insert(name.clone(), Route::Remote(core));
    }
    for t in &owned {
        routes.insert(t.name.to_string(), Route::Owned(t.clone()));
    }
    let has_offsets = !offsets.is_empty();
    let offsets = Offsets::new(Rc::new(offsets_log), offsets, config.consumer_lease);
    for t in &owned {
        let end = t.read_log().await.next_offset();
        for (consumer, was) in offsets.lower_to(&t.name, end) {
            warning!(
                "topic {:?}: consumer {consumer:?} committed offset {was} is above the log \
                 end {end}; lowered to {end} (its records from {end} on will be read)",
                t.name
            );
        }
    }
    let core = Rc::new(Core {
        index,
        config: config.clone(),
        topology,
        routes,
        owned,
        offsets,
        pool,
        buffers: Rc::default(),
        stats: CoreStats::default(),
        shutting_down: Cell::new(false),
        stop: Notify::default(),
        in_flight: Rc::new(Counter::default()),
        next_conn: Cell::new(0),
        conns: RefCell::new(HashMap::new()),
        conns_closed: Notify::default(),
        retention: links.retention,
        inbox_wake: links.inbox.wake.clone(),
        inbox_done: Cell::new(false),
        inbox_closed: Notify::default(),
    });

    if has_offsets {
        loop {
            match core.offsets.write_snapshot(crate::util::now_micros()).await {
                Err(StorageError::StagingFull) => core.relieve_staging().await,
                r => {
                    r?;
                    break;
                }
            }
        }
        if core.offsets.log.sync().await.is_err() {
            return Err(StorageError::Failed);
        }
    }

    if config.durability != Durability::Fsync {
        let policy = FlushPolicy {
            interval: config.group_commit.interval,
            max_pending_bytes: config.group_commit.max_pending_bytes,
        };
        for t in core.owned.iter().chain([&core.offsets.log]) {
            monoio::spawn(t.clone().run_flusher(policy));
        }
    }
    for t in core.owned.iter().chain([&core.offsets.log]) {
        t.publish_initial().await;
    }
    monoio::spawn(retention_inbox(core.clone(), links.inbox));
    Ok(core)
}

fn start_listeners(core: &Rc<Core>, tcp: TcpListener, uds: Option<UnixListener>) {
    let c = core.clone();
    monoio::spawn(async move {
        loop {
            if c.shutting_down.get() {
                return;
            }
            match race(CancelSafe(c.stop.wait()), CancelSafe(tcp.accept())).await {
                Either::Left(()) => return,
                Either::Right(Ok((stream, _))) => {
                    let _ = stream.set_nodelay(true);
                    monoio::spawn(net::serve(c.clone(), stream));
                }
                Either::Right(Err(e)) => warning!("accept failed: {e}"),
            }
        }
    });
    if let Some(uds) = uds {
        let c = core.clone();
        monoio::spawn(async move {
            loop {
                if c.shutting_down.get() {
                    return;
                }
                match race(CancelSafe(c.stop.wait()), CancelSafe(uds.accept())).await {
                    Either::Left(()) => return,
                    Either::Right(Ok((stream, _))) => {
                        monoio::spawn(net::serve(c.clone(), stream));
                    }
                    Either::Right(Err(e)) => warning!("accept failed: {e}"),
                }
            }
        });
    }
}

async fn drain(core: &Rc<Core>) {
    info!(
        "shutting down: draining {} in-flight requests",
        core.in_flight.get()
    );
    core.shutting_down.set(true);
    core.stop.notify();
    for t in &core.owned {
        t.changed.notify();
    }
    core.in_flight.wait_zero().await;
    for t in core.owned.iter().chain([&core.offsets.log]) {
        let _ = t.sync().await;
        t.stop_flusher();
    }
    info!("drained");
}

fn kill(core: &Rc<Core>) {
    core.shutting_down.set(true);
    core.stop.notify();
    for t in core.owned.iter().chain([&core.offsets.log]) {
        t.halt();
    }
}

/// Closes every connection and lets their tasks finish, so nothing is left
/// pending when the runtime goes away (monoio doesn't drop pending tasks).
async fn close_connections(core: &Rc<Core>, how: i32) {
    for &fd in core.conns.borrow().values() {
        // SAFETY: `fd` belongs to a live connection task, which closes it
        // only after deregistering it; shutdown(2) doesn't close it.
        unsafe { libc::shutdown(fd, how) };
    }
    let all_closed = async {
        while !core.conns.borrow().is_empty() {
            core.conns_closed.wait().await;
        }
    };
    let timeout = monoio::time::sleep(std::time::Duration::from_secs(2));
    if let Either::Right(()) = race(CancelSafe(all_closed), CancelSafe(timeout)).await {
        warning!(
            "{} connections didn't close in time",
            core.conns.borrow().len()
        );
    }
}

fn pin_to_cpu(cpu: usize) {
    // SAFETY: `cpu_set_t` is plain data; zeroed is the empty set.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: CPU_SET only writes inside `set`; `cpu` is bounds-checked
    // against the set size by the caller choosing it from the allowed set.
    unsafe { libc::CPU_SET(cpu, &mut set) };
    // SAFETY: passes a valid, initialized set of the stated size.
    let rc = unsafe { libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) };
    if rc != 0 {
        warning!(
            "pinning to CPU {cpu} failed: {}",
            io::Error::last_os_error()
        );
    }
}

pub(crate) fn allowed_cpus() -> Vec<usize> {
    // SAFETY: `cpu_set_t` is plain data; zeroed is the empty set.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: fills a valid set of the stated size.
    let rc = unsafe { libc::sched_getaffinity(0, size_of::<libc::cpu_set_t>(), &mut set) };
    if rc != 0 {
        return Vec::new();
    }
    (0..libc::CPU_SETSIZE as usize)
        // SAFETY: `i` is below CPU_SETSIZE; reads `set` only.
        .filter(|&i| unsafe { libc::CPU_ISSET(i, &set) })
        .collect()
}
