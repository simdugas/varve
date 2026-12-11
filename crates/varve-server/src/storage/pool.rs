use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::rc::Rc;

use super::StorageError;
use super::buf::AlignedBuf;
use crate::util::Notify;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolConfig {
    pub bytes: usize,
    /// Size of a chunk, the unit of staging, caching and catch-up reads. A
    /// multiple of `align`.
    pub chunk_bytes: usize,
    /// Memory alignment of every chunk: at least the block size of every
    /// backend the pool serves (a power of two).
    pub align: usize,
    pub staging_percent: u8,
}

impl Default for PoolConfig {
    fn default() -> Self {
        PoolConfig {
            bytes: 64 << 20,
            chunk_bytes: 64 << 10,
            align: 4096,
            staging_percent: 25,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PoolStats {
    pub chunk_bytes: usize,
    pub staging_chunks: usize,
    pub staging_used: usize,
    pub cache_chunks: usize,
    pub cache_tail: usize,
    pub cache_catch_up: usize,
    pub hits: u64,
    pub misses: u64,
    pub staging_full: u64,
}

#[derive(Debug, Clone)]
pub struct Pool {
    inner: Rc<RefCell<Inner>>,
    freed: Rc<Notify>,
}

pub(crate) type LogId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    log: LogId,
    seg: u64,
    pos: u64,
}

const fn key(log: LogId, seg: u64, pos: u64) -> Key {
    Key { log, seg, pos }
}

#[derive(Debug, Default)]
struct Tail {
    queue: VecDeque<(Key, u64)>,
    bytes: usize,
}

#[derive(Debug)]
struct Inner {
    chunk: usize,
    align: usize,
    staging_chunks: usize,
    staging_free: Vec<AlignedBuf>,
    cache_free: Vec<AlignedBuf>,
    shells: Vec<Rc<AlignedBuf>>,
    entries: BTreeMap<Key, Entry>,
    catch_up: VecDeque<(Key, u64)>,
    tails: HashMap<LogId, Tail>,
    seq: u64,
    next_log: LogId,
    stats: PoolStats,
}

#[derive(Debug)]
struct Entry {
    buf: AlignedBuf,
    len: usize,
    tail: bool,
    seq: u64,
}

impl Pool {
    pub fn new(config: PoolConfig) -> Result<Pool, StorageError> {
        let PoolConfig {
            bytes,
            chunk_bytes: chunk,
            align,
            staging_percent,
        } = config;
        if !align.is_power_of_two() {
            return Err(StorageError::InvalidConfig(
                "pool alignment must be a power of two",
            ));
        }
        if chunk == 0 || chunk % align != 0 {
            return Err(StorageError::InvalidConfig(
                "pool chunk size must be a non-zero multiple of its alignment",
            ));
        }
        if !(1..=99).contains(&staging_percent) {
            return Err(StorageError::InvalidConfig(
                "pool staging share must be between 1 and 99 percent",
            ));
        }
        let total = bytes / chunk;
        let staging_bytes = bytes as u128 * u128::from(staging_percent) / 100;
        let staging_chunks = (staging_bytes / chunk as u128) as usize;
        let cache_chunks = total.saturating_sub(staging_chunks);
        if staging_chunks == 0 || cache_chunks == 0 {
            return Err(StorageError::InvalidConfig(
                "pool too small: staging and cache each need at least one chunk",
            ));
        }
        let alloc = |n| (0..n).map(|_| AlignedBuf::zeroed(chunk, align)).collect();
        Ok(Pool {
            inner: Rc::new(RefCell::new(Inner {
                chunk,
                align,
                staging_chunks,
                staging_free: alloc(staging_chunks),
                cache_free: alloc(cache_chunks),
                shells: (0..staging_chunks)
                    .map(|_| Rc::new(AlignedBuf::zeroed(0, align)))
                    .collect(),
                entries: BTreeMap::new(),
                catch_up: VecDeque::new(),
                tails: HashMap::new(),
                seq: 0,
                next_log: 0,
                stats: PoolStats {
                    chunk_bytes: chunk,
                    staging_chunks,
                    cache_chunks,
                    ..PoolStats::default()
                },
            })),
            freed: Rc::default(),
        })
    }

    pub fn stats(&self) -> PoolStats {
        let inner = self.inner.borrow();
        let mut stats = inner.stats;
        stats.staging_used = inner.staging_chunks - inner.staging_free.len();
        let tail = inner.entries.values().filter(|e| e.tail).count();
        stats.cache_tail = tail;
        stats.cache_catch_up = inner.entries.len() - tail;
        stats
    }

    pub(crate) fn chunk_bytes(&self) -> usize {
        self.inner.borrow().chunk
    }

    pub(crate) fn align(&self) -> usize {
        self.inner.borrow().align
    }

    pub(crate) fn staging_chunks(&self) -> usize {
        self.inner.borrow().staging_chunks
    }

    pub(crate) fn register(&self) -> LogId {
        let mut inner = self.inner.borrow_mut();
        let id = inner.next_log;
        inner.next_log = id + 1;
        id
    }

    pub(crate) fn take_staging(&self, n: usize, into: &mut Vec<AlignedBuf>) -> bool {
        let mut inner = self.inner.borrow_mut();
        let free = inner.staging_free.len();
        if n > free {
            inner.stats.staging_full += 1;
            return false;
        }
        into.extend(inner.staging_free.drain(free - n..));
        true
    }

    pub(crate) fn return_staging(&self, bufs: impl IntoIterator<Item = AlignedBuf>) {
        self.inner.borrow_mut().staging_free.extend(bufs);
        self.freed.notify();
    }

    pub(crate) fn staging_freed(&self) -> impl Future<Output = ()> + use<> {
        let freed = self.freed.clone();
        let start = freed.generation();
        async move { freed.wait_since(start).await }
    }

    pub(crate) fn share(&self, buf: AlignedBuf) -> Rc<AlignedBuf> {
        let shell = self.inner.borrow_mut().shells.pop();
        match shell {
            Some(mut shell) => {
                *Rc::get_mut(&mut shell).expect("a shell is never shared") = buf;
                shell
            }
            None => Rc::new(buf),
        }
    }

    pub(crate) fn unshare(&self, mut rc: Rc<AlignedBuf>) -> Option<AlignedBuf> {
        let mut inner = self.inner.borrow_mut();
        let empty = AlignedBuf::zeroed(0, inner.align);
        let buf = std::mem::replace(Rc::get_mut(&mut rc)?, empty);
        inner.shells.push(rc);
        Some(buf)
    }

    pub(crate) fn retire_written(
        &self,
        log: LogId,
        seg: u64,
        pos: u64,
        buf: AlignedBuf,
        len: usize,
    ) {
        {
            let mut inner = self.inner.borrow_mut();
            match inner.obtain_cache() {
                Some(spare) => {
                    inner.staging_free.push(spare);
                    inner.insert(key(log, seg, pos), buf, len, true);
                }
                None => inner.staging_free.push(buf),
            }
        }
        self.freed.notify();
    }

    pub(crate) fn copy_cached(
        &self,
        log: LogId,
        seg: u64,
        pos: u64,
        end: u64,
        out: &mut Vec<u8>,
        last: &mut Option<u64>,
    ) -> Option<u64> {
        let mut inner = self.inner.borrow_mut();
        let found = inner.containing(key(log, seg, pos)).map(|(start, e)| {
            let stop = (start + e.len as u64).min(end);
            let bytes = &e.buf.as_slice()[(pos - start) as usize..(stop - start) as usize];
            out.extend_from_slice(bytes);
            (start, stop - pos)
        });
        match found {
            Some((start, n)) => {
                if last.replace(start) != Some(start) {
                    inner.stats.hits += 1;
                }
                Some(n)
            }
            None => {
                inner.stats.misses += 1;
                None
            }
        }
    }

    pub(crate) fn miss_window(&self, log: LogId, seg: u64, pos: u64, end: u64) -> (u64, u64) {
        let inner = self.inner.borrow();
        let chunk = inner.chunk as u64;
        let grid = pos - pos % chunk;
        let prev_end = inner
            .entries
            .range(key(log, seg, 0)..=key(log, seg, pos))
            .next_back()
            .map_or(0, |(k, e)| k.pos + e.len as u64);
        let next_start = inner
            .entries
            .range(key(log, seg, pos + 1)..key(log, seg + 1, 0))
            .next()
            .map_or(u64::MAX, |(k, _)| k.pos);
        let start = grid.max(prev_end).min(pos);
        let stop = (grid + chunk).min(next_start).min(end);
        (start, stop)
    }

    pub(crate) fn take_cache(&self) -> Option<AlignedBuf> {
        self.inner.borrow_mut().obtain_cache()
    }

    pub(crate) fn insert_catch_up(
        &self,
        log: LogId,
        seg: u64,
        pos: u64,
        buf: AlignedBuf,
        len: usize,
    ) {
        let mut inner = self.inner.borrow_mut();
        let end = pos + len as u64;
        let overlaps = inner
            .entries
            .range(key(log, seg, 0)..key(log, seg, end))
            .next_back()
            .is_some_and(|(k, e)| k.pos + e.len as u64 > pos);
        if overlaps {
            inner.cache_free.push(buf);
        } else {
            inner.insert(key(log, seg, pos), buf, len, false);
        }
    }

    pub(crate) fn return_cache(&self, buf: AlignedBuf) {
        self.inner.borrow_mut().cache_free.push(buf);
    }

    pub(crate) fn evict_segment(&self, log: LogId, seg: u64) {
        self.inner
            .borrow_mut()
            .remove_range(key(log, seg, 0)..key(log, seg + 1, 0));
    }

    pub(crate) fn evict_log(&self, log: LogId) {
        let mut inner = self.inner.borrow_mut();
        inner.remove_range(key(log, 0, 0)..key(log + 1, 0, 0));
        inner.tails.remove(&log);
    }
}

impl Inner {
    fn containing(&self, at: Key) -> Option<(u64, &Entry)> {
        let (k, e) = self
            .entries
            .range(key(at.log, at.seg, 0)..=at)
            .next_back()?;
        (at.pos < k.pos + e.len as u64).then_some((k.pos, e))
    }

    fn obtain_cache(&mut self) -> Option<AlignedBuf> {
        self.cache_free.pop().or_else(|| self.evict_one())
    }

    fn insert(&mut self, key: Key, buf: AlignedBuf, len: usize, tail: bool) {
        self.seq += 1;
        let seq = self.seq;
        if tail {
            let t = self.tails.entry(key.log).or_default();
            t.queue.push_back((key, seq));
            t.bytes += len;
        } else {
            self.catch_up.push_back((key, seq));
        }
        let entry = Entry {
            buf,
            len,
            tail,
            seq,
        };
        if let Some(old) = self.entries.insert(key, entry) {
            self.forget(key, &old);
            self.cache_free.push(old.buf);
        }
    }

    fn forget(&mut self, key: Key, e: &Entry) {
        if e.tail
            && let Some(t) = self.tails.get_mut(&key.log)
        {
            t.bytes -= e.len;
        }
    }

    fn remove(&mut self, key: Key) -> AlignedBuf {
        let e = self.entries.remove(&key).expect("entry exists");
        self.forget(key, &e);
        e.buf
    }

    fn remove_range(&mut self, range: impl std::ops::RangeBounds<Key>) {
        let keys: Vec<Key> = self.entries.range(range).map(|(k, _)| *k).collect();
        for k in keys {
            let buf = self.remove(k);
            self.cache_free.push(buf);
        }
        let entries = &self.entries;
        let live = |&(k, seq): &(Key, u64)| is_live(entries, k, seq);
        self.catch_up.retain(live);
        for t in self.tails.values_mut() {
            t.queue.retain(live);
        }
    }

    fn evict_one(&mut self) -> Option<AlignedBuf> {
        while let Some((key, seq)) = self.catch_up.pop_front() {
            if is_live(&self.entries, key, seq) {
                return Some(self.remove(key));
            }
        }
        loop {
            let log = self
                .tails
                .iter()
                .filter(|(_, t)| t.bytes > 0)
                .max_by_key(|(id, t)| (t.bytes, std::cmp::Reverse(**id)))
                .map(|(id, _)| *id)?;
            let (key, seq) = self.tails.get_mut(&log)?.queue.pop_front()?;
            if is_live(&self.entries, key, seq) {
                return Some(self.remove(key));
            }
        }
    }
}

fn is_live(entries: &BTreeMap<Key, Entry>, key: Key, seq: u64) -> bool {
    entries.get(&key).is_some_and(|e| e.seq == seq)
}
