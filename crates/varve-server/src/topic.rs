use std::cell::{Cell, RefCell};
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use monoio::BufResult;
use monoio::buf::{IoBuf, IoBufMut};
use varve_proto::batch::BatchHeader;

use crate::chan::Outbox;
use crate::config::Durability;
use crate::logging::{error, warning};
use crate::retention::{LogKey, Released, ToRetention};
use crate::stats::{TopicStats, add};
use crate::storage::backend::{io_buf_bytes, io_buf_zeroed};
use crate::storage::{
    Backend, BackendFile, DroppedSegment, FileBackend, FsFile, HookDir, HookFile, Log, LogConfig,
    MemoryBackend, MemoryFile, Pool, SegmentBudget, StorageError,
};
use crate::util::{CancelSafe, Notify, ReadGuard, RwLock, WriteGuard, micros, race, sleep_until};

#[derive(Debug)]
pub(crate) enum DirBackend {
    File(FileBackend),
    Memory(MemoryBackend),
    Hook(Arc<dyn HookDir>),
}

#[derive(Debug)]
pub(crate) enum DirFile {
    File(FsFile),
    Memory(MemoryFile),
    Hook(Box<dyn HookFile>),
}

impl Backend for DirBackend {
    type File = DirFile;

    fn block_size(&self) -> usize {
        match self {
            DirBackend::File(b) => b.block_size(),
            DirBackend::Memory(b) => b.block_size(),
            DirBackend::Hook(b) => b.block_size(),
        }
    }

    async fn list(&self) -> io::Result<Vec<String>> {
        match self {
            DirBackend::File(b) => b.list().await,
            DirBackend::Memory(b) => b.list().await,
            DirBackend::Hook(b) => b.list(),
        }
    }

    async fn create(&self, name: &str, len: u64) -> io::Result<DirFile> {
        Ok(match self {
            DirBackend::File(b) => DirFile::File(b.create(name, len).await?),
            DirBackend::Memory(b) => DirFile::Memory(b.create(name, len).await?),
            DirBackend::Hook(b) => DirFile::Hook(b.create(name, len)?),
        })
    }

    async fn open(&self, name: &str) -> io::Result<DirFile> {
        Ok(match self {
            DirBackend::File(b) => DirFile::File(b.open(name).await?),
            DirBackend::Memory(b) => DirFile::Memory(b.open(name).await?),
            DirBackend::Hook(b) => DirFile::Hook(b.open(name)?),
        })
    }

    async fn remove(&self, name: &str) -> io::Result<()> {
        match self {
            DirBackend::File(b) => b.remove(name).await,
            DirBackend::Memory(b) => b.remove(name).await,
            DirBackend::Hook(b) => b.remove(name),
        }
    }

    async fn sync_dir(&self) -> io::Result<()> {
        match self {
            DirBackend::File(b) => b.sync_dir().await,
            DirBackend::Memory(b) => b.sync_dir().await,
            DirBackend::Hook(b) => b.sync_dir(),
        }
    }
}

impl BackendFile for DirFile {
    async fn len(&self) -> io::Result<u64> {
        match self {
            DirFile::File(f) => f.len().await,
            DirFile::Memory(f) => f.len().await,
            DirFile::Hook(f) => f.len(),
        }
    }

    async fn read_exact_at<T: IoBufMut>(&self, buf: T, pos: u64) -> BufResult<(), T> {
        match self {
            DirFile::File(f) => f.read_exact_at(buf, pos).await,
            DirFile::Memory(f) => f.read_exact_at(buf, pos).await,
            DirFile::Hook(f) => {
                let mut buf = buf;
                let res = f.read_exact_at(io_buf_zeroed(&mut buf), pos);
                (res, buf)
            }
        }
    }

    async fn write_all_at<T: IoBuf>(&self, buf: T, pos: u64) -> BufResult<(), T> {
        match self {
            DirFile::File(f) => f.write_all_at(buf, pos).await,
            DirFile::Memory(f) => f.write_all_at(buf, pos).await,
            DirFile::Hook(f) => {
                let res = f.write_all_at(io_buf_bytes(&buf), pos);
                (res, buf)
            }
        }
    }

    async fn sync_data(&self) -> io::Result<()> {
        match self {
            DirFile::File(f) => f.sync_data().await,
            DirFile::Memory(f) => f.sync_data().await,
            DirFile::Hook(f) => f.sync_data(),
        }
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        match self {
            DirFile::File(f) => f.set_len(len).await,
            DirFile::Memory(f) => f.set_len(len).await,
            DirFile::Hook(f) => f.set_len(len),
        }
    }
}

#[derive(Debug, Default)]
struct State {
    next: u64,
    durable: u64,
    log_start: u64,
    unsynced_bytes: u64,
    oldest_unsynced: Option<Instant>,
    failed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Failed;

#[derive(Debug, Clone, Copy)]
pub(crate) struct FlushPolicy {
    pub(crate) interval: Duration,
    pub(crate) max_pending_bytes: u64,
}

#[derive(Clone)]
pub(crate) struct TopicEnv {
    pub(crate) durability: Durability,
    pub(crate) retention: Outbox<ToRetention>,
    pub(crate) budget: Option<Arc<SegmentBudget>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Published {
    log_start: u64,
    active_base: u64,
    active_has_data: bool,
}

pub(crate) struct Topic {
    pub(crate) name: Rc<str>,
    pub(crate) key: LogKey,
    log: RwLock<Log<DirBackend>>,
    syncing: RwLock<()>,
    state: RefCell<State>,
    durable_mode: bool,
    pub(crate) changed: Notify,
    flush: Notify,
    stopped: Cell<bool>,
    pub(crate) stats: TopicStats,
    retention: Outbox<ToRetention>,
    published: Cell<Option<Published>>,
}

impl Topic {
    pub(crate) async fn open(
        name: &str,
        key: LogKey,
        backend: DirBackend,
        config: LogConfig,
        pool: &Pool,
        env: &TopicEnv,
    ) -> Result<Topic, StorageError> {
        let mut log = Log::open(backend, config, pool).await?;
        if let Some(b) = &env.budget {
            log.set_budget(b.clone());
        }
        let truncated = log.truncated_bytes();
        if truncated > 0 {
            warning!(
                "{name}: recovery truncated {truncated} bytes after the end of the valid data"
            );
        }
        let state = State {
            next: log.next_offset(),
            durable: log.durable_offset(),
            log_start: log.log_start_offset(),
            ..State::default()
        };
        let stats = TopicStats::default();
        stats.recovery_truncated_bytes.set(truncated);
        Ok(Topic {
            name: name.into(),
            key,
            log: RwLock::new(log),
            syncing: RwLock::new(()),
            state: RefCell::new(state),
            durable_mode: env.durability.is_durable(),
            changed: Notify::default(),
            flush: Notify::default(),
            stopped: Cell::new(false),
            stats,
            retention: env.retention.clone(),
            published: Cell::new(None),
        })
    }

    fn publish(&self, log: &Log<DirBackend>) {
        let active = log.active_base_offset();
        let now = Published {
            log_start: log.log_start_offset(),
            active_base: active,
            active_has_data: log.next_offset() > active,
        };
        if self.published.replace(Some(now)) != Some(now) {
            let _ = self.retention.send(ToRetention::Snapshot {
                log: self.key,
                segments: log.segments(),
            });
        }
    }

    pub(crate) async fn publish_initial(&self) {
        let log = self.log.read().await;
        self.publish(&log);
    }

    pub(crate) async fn drop_before(&self, offset: u64) -> Vec<Released> {
        let mut log = self.log.write().await;
        if self.check().is_err() {
            return Vec::new();
        }
        let dropped = log.drop_before(offset);
        if dropped.is_empty() {
            return Vec::new();
        }
        self.refresh(&log);
        let mut released = Vec::with_capacity(dropped.len());
        for d in dropped {
            add(&self.stats.retention_segments_deleted, 1);
            add(&self.stats.retention_bytes_reclaimed, d.bytes);
            released.push(detach(log.backend(), d).await);
        }
        released
    }

    pub(crate) async fn roll(&self) {
        let mut log = self.log.write().await;
        if self.check().is_err() {
            return;
        }
        match log.roll().await {
            Ok(()) => add(&self.stats.retention_age_rolls, 1),
            Err(StorageError::MemoryFull) => {}
            Err(e) => self.fail(&e),
        }
        self.refresh(&log);
    }

    pub(crate) fn visible_end(&self) -> u64 {
        let s = self.state.borrow();
        if self.durable_mode { s.durable } else { s.next }
    }

    pub(crate) fn log_start(&self) -> u64 {
        self.state.borrow().log_start
    }

    pub(crate) fn has_unsynced(&self) -> bool {
        self.state.borrow().unsynced_bytes > 0
    }

    pub(crate) fn check(&self) -> Result<(), Failed> {
        if self.state.borrow().failed {
            Err(Failed)
        } else {
            Ok(())
        }
    }

    pub(crate) async fn read_log(&self) -> ReadGuard<'_, Log<DirBackend>> {
        self.log.read().await
    }

    pub(crate) async fn write_log(&self) -> WriteGuard<'_, Log<DirBackend>> {
        self.log.write().await
    }

    fn appended(&self, log: &Log<DirBackend>, bytes: u64, result: &Result<u64, StorageError>) {
        if let Err(e) = result {
            if is_fatal(e) {
                self.fail(e);
            }
            self.refresh(log);
            return;
        }
        {
            let mut s = self.state.borrow_mut();
            s.unsynced_bytes += bytes;
            s.oldest_unsynced.get_or_insert_with(Instant::now);
        }
        self.refresh(log);
        if !self.durable_mode {
            self.changed.notify();
        }
        self.flush.notify();
    }

    pub(crate) async fn append(&self, batch: &[u8], now: i64) -> Result<(u64, u64), StorageError> {
        let mut log = self.write_log().await;
        let base = self.append_to(&mut log, batch, now).await?;
        Ok((base, log.next_offset()))
    }

    pub(crate) async fn append_to(
        &self,
        log: &mut Log<DirBackend>,
        batch: &[u8],
        now: i64,
    ) -> Result<u64, StorageError> {
        let res = log.append(batch, now).await;
        self.appended(log, batch.len() as u64, &res);
        res
    }

    pub(crate) async fn roll_log(&self, log: &mut Log<DirBackend>) -> Result<(), StorageError> {
        let res = log.roll().await.map(|()| 0);
        self.appended(log, 0, &res);
        res.map(|_| ())
    }

    fn refresh(&self, log: &Log<DirBackend>) {
        self.stats.flush_padding_bytes.set(log.padding_bytes());
        let advanced = {
            let mut s = self.state.borrow_mut();
            let before = s.durable;
            s.next = log.next_offset();
            s.durable = log.durable_offset();
            s.log_start = log.log_start_offset();
            if s.durable == s.next {
                s.unsynced_bytes = 0;
                s.oldest_unsynced = None;
            }
            s.durable != before
        };
        if advanced && self.durable_mode {
            self.changed.notify();
        }
        self.publish(log);
    }

    fn fail(&self, e: &StorageError) {
        let first = !std::mem::replace(&mut self.state.borrow_mut().failed, true);
        if first {
            error!(
                "topic {}: {e}; the topic is failed until a restart runs recovery",
                self.name
            );
        }
        self.changed.notify();
    }

    pub(crate) async fn sync(&self) -> Result<(), Failed> {
        self.sync_until(u64::MAX).await
    }

    pub(crate) async fn sync_until(&self, end: u64) -> Result<(), Failed> {
        let _only_sync = self.syncing.write().await;
        if self.state.borrow().durable >= end {
            return self.check();
        }
        let job = {
            let mut log = self.log.write().await;
            self.check()?;
            match log.begin_sync().await {
                Ok(Some(job)) => job,
                Ok(None) => {
                    self.refresh(&log);
                    return Ok(());
                }
                Err(e) => {
                    self.fail(&e);
                    return Err(Failed);
                }
            }
        };
        {
            let mut s = self.state.borrow_mut();
            s.unsynced_bytes = 0;
            s.oldest_unsynced = None;
        }
        let start = Instant::now();
        let ran = job.run().await;
        let elapsed = start.elapsed();
        let mut log = self.log.write().await;
        let finished = log.finish_sync().await;
        match ran.and(finished) {
            Ok(_) => {
                add(&self.stats.fsyncs, 1);
                self.stats.fsync_latency_us.record(micros(elapsed));
                self.refresh(&log);
                Ok(())
            }
            Err(e) => {
                self.fail(&e);
                Err(Failed)
            }
        }
    }

    pub(crate) async fn wait_durable(&self, end: u64) -> Result<(), Failed> {
        loop {
            let changed = self.changed.wait();
            self.check()?;
            if self.visible_end() >= end {
                return Ok(());
            }
            changed.await;
        }
    }

    pub(crate) async fn read_into(
        &self,
        offset: u64,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), StorageError> {
        let end = self.visible_end();
        let start = out.len();
        {
            let log = self.log.read().await;
            log.read_into(offset, max_bytes, out).await?;
        }
        let mut pos = start;
        while pos < out.len() {
            let Ok(h) = BatchHeader::read(&out[pos..]) else {
                break;
            };
            if h.base_offset >= end {
                break;
            }
            pos += h.total_len();
        }
        out.truncate(pos);
        Ok(())
    }

    pub(crate) async fn run_flusher(self: Rc<Self>, policy: FlushPolicy) {
        loop {
            let wake = self.flush.wait();
            if self.stopped.get() || self.check().is_err() {
                return;
            }
            let (pending, oldest) = {
                let s = self.state.borrow();
                (s.unsynced_bytes, s.oldest_unsynced)
            };
            let Some(oldest) = oldest else {
                wake.await;
                continue;
            };
            let deadline = oldest + policy.interval;
            if pending < policy.max_pending_bytes && Instant::now() < deadline {
                race(CancelSafe(wake), CancelSafe(sleep_until(deadline))).await;
                continue;
            }
            let _ = self.sync().await;
        }
    }

    pub(crate) fn halt(&self) {
        self.state.borrow_mut().failed = true;
        self.changed.notify();
        self.stop_flusher();
    }

    pub(crate) fn stop_flusher(&self) {
        self.stopped.set(true);
        self.flush.notify();
    }
}

async fn detach(backend: &DirBackend, d: DroppedSegment<DirFile>) -> Released {
    match (backend, d.file) {
        (DirBackend::File(b), DirFile::File(f)) => {
            let fd = f
                .dup_fd()
                .inspect_err(|e| warning!("keeping a dropped segment's descriptor: {e}"))
                .ok();
            Released::File {
                dir: b.dir().to_path_buf(),
                log_name: d.log_name,
                index_name: d.index_name,
                fd,
            }
        }
        (DirBackend::Memory(b), DirFile::Memory(f)) => {
            let data = f.take_data();
            let _ = b.remove(&d.log_name).await;
            let _ = b.remove(&d.index_name).await;
            Released::Memory {
                data,
                reservation: d.reservation,
            }
        }
        (DirBackend::Hook(b), DirFile::Hook(f)) => Released::Hook {
            dir: b.clone(),
            log_name: d.log_name,
            index_name: d.index_name,
            file: f,
        },
        _ => unreachable!("a directory's files come from its own backend"),
    }
}

pub(crate) fn is_fatal(e: &StorageError) -> bool {
    matches!(e, StorageError::Io(_) | StorageError::Failed)
}
