use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

use varve_proto::batch::{Batch, BatchBuilder, batches};
use varve_proto::compression::Compression;

use crate::storage::{Log, StorageError};
use crate::topic::{DirBackend, Topic};

const SNAPSHOT_MARKER: &[u8] = b"snapshot";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) topic: String,
    pub(crate) consumer: String,
    pub(crate) offset: u64,
    pub(crate) append_ts: i64,
}

pub(crate) async fn replay(log: &Log<DirBackend>) -> Result<Vec<Entry>, StorageError> {
    let mut state: HashMap<(String, String), (u64, i64)> = HashMap::new();
    let mut offset = log.log_start_offset();
    while offset < log.next_offset() {
        let data = log.read(offset, 1 << 20).await?;
        if data.is_empty() {
            break;
        }
        for batch in batches(&data) {
            let batch = batch.map_err(StorageError::InvalidBatch)?;
            offset = batch.next_offset();
            apply(&batch, &mut state)?;
        }
    }
    Ok(state
        .into_iter()
        .map(|((topic, consumer), (offset, append_ts))| Entry {
            topic,
            consumer,
            offset,
            append_ts,
        })
        .collect())
}

fn apply(
    batch: &Batch<'_>,
    state: &mut HashMap<(String, String), (u64, i64)>,
) -> Result<(), StorageError> {
    if !batch.is_control() {
        return Ok(());
    }
    let ts = batch.header().append_ts;
    let records = batch.records().map_err(StorageError::InvalidBatch)?;
    for r in records.iter() {
        match (r.key, r.value) {
            (None, Some(SNAPSHOT_MARKER)) => state.clear(),
            (Some(key), Some(value)) => {
                if let (Some((topic, consumer)), Ok(v)) =
                    (decode_key(key), <[u8; 8]>::try_from(value))
                {
                    state.insert((topic, consumer), (u64::from_le_bytes(v), ts));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn encode_key(topic: &str, consumer: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(2 + topic.len() + consumer.len());
    k.extend_from_slice(&(topic.len() as u16).to_le_bytes());
    k.extend_from_slice(topic.as_bytes());
    k.extend_from_slice(consumer.as_bytes());
    k
}

fn decode_key(key: &[u8]) -> Option<(String, String)> {
    let (len, rest) = key.split_first_chunk::<2>()?;
    let len = u16::from_le_bytes(*len) as usize;
    let topic = std::str::from_utf8(rest.get(..len)?).ok()?;
    let consumer = std::str::from_utf8(&rest[len..]).ok()?;
    Some((topic.to_string(), consumer.to_string()))
}

pub(crate) fn merge(all: impl IntoIterator<Item = Entry>) -> Vec<Entry> {
    let mut best: HashMap<(String, String), Entry> = HashMap::new();
    for e in all {
        let key = (e.topic.clone(), e.consumer.clone());
        match best.get(&key) {
            Some(b) if b.append_ts >= e.append_ts => {}
            _ => {
                best.insert(key, e);
            }
        }
    }
    best.into_values().collect()
}

#[derive(Debug, Clone, Copy)]
struct Lease {
    conn: u64,
    expires: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Busy;

pub(crate) struct Offsets {
    pub(crate) log: Rc<Topic>,
    committed: RefCell<HashMap<String, HashMap<String, u64>>>,
    leases: RefCell<HashMap<String, HashMap<String, Lease>>>,
    lease_len: Duration,
    needs_snapshot: Cell<bool>,
    snapshots: Cell<(u64, u64)>,
}

impl Offsets {
    pub(crate) fn new(log: Rc<Topic>, entries: Vec<Entry>, lease_len: Duration) -> Self {
        let mut committed: HashMap<String, HashMap<String, u64>> = HashMap::new();
        for e in entries {
            committed
                .entry(e.topic)
                .or_default()
                .insert(e.consumer, e.offset);
        }
        Offsets {
            log,
            committed: RefCell::new(committed),
            leases: RefCell::new(HashMap::new()),
            lease_len,
            needs_snapshot: Cell::new(false),
            snapshots: Cell::new((0, 0)),
        }
    }

    pub(crate) fn durable_snapshot(&self) -> u64 {
        let (prev, latest) = self.snapshots.get();
        if self.log.visible_end() > latest {
            latest
        } else {
            prev
        }
    }

    fn snapshot_written(&self, base: u64) {
        let (_, latest) = self.snapshots.get();
        self.snapshots.set((latest, base));
    }

    pub(crate) fn lease(&self, conn: u64, topic: &str, consumer: &str) -> Result<(), Busy> {
        let now = Instant::now();
        let mut leases = self.leases.borrow_mut();
        let lease = Lease {
            conn,
            expires: now + self.lease_len,
        };
        let per_topic = match leases.get_mut(topic) {
            Some(m) => m,
            None => leases.entry(topic.to_string()).or_default(),
        };
        match per_topic.get_mut(consumer) {
            Some(l) if l.conn != conn && l.expires > now => Err(Busy),
            Some(l) => {
                *l = lease;
                Ok(())
            }
            None => {
                per_topic.insert(consumer.to_string(), lease);
                Ok(())
            }
        }
    }

    pub(crate) fn release(&self, conn: u64) {
        for per_topic in self.leases.borrow_mut().values_mut() {
            per_topic.retain(|_, l| l.conn != conn);
        }
    }

    pub(crate) fn committed(&self, topic: &str, consumer: &str) -> Option<u64> {
        self.committed.borrow().get(topic)?.get(consumer).copied()
    }

    pub(crate) fn all(&self) -> Vec<(String, String, u64)> {
        let committed = self.committed.borrow();
        let mut v: Vec<_> = committed
            .iter()
            .flat_map(|(t, m)| m.iter().map(move |(c, o)| (t.clone(), c.clone(), *o)))
            .collect();
        v.sort();
        v
    }

    pub(crate) async fn commit(
        &self,
        topic: &str,
        consumer: &str,
        offset: u64,
        now: i64,
    ) -> Result<u64, StorageError> {
        let mut b = BatchBuilder::new_control();
        b.push(
            now,
            Some(&encode_key(topic, consumer)),
            Some(&offset.to_le_bytes()),
        );
        let batch = b.finish(Compression::None);
        let mut log = self.log.write_log().await;
        if !self.needs_snapshot.get() && !log.fits(batch.len(), 1) {
            self.log.roll_log(&mut log).await?;
            self.needs_snapshot.set(true);
        }
        if self.needs_snapshot.get() {
            self.set(topic, consumer, offset);
            let snapshot = self.snapshot_batch(now);
            let base = self.log.append_to(&mut log, &snapshot, now).await?;
            self.snapshot_written(base);
            self.needs_snapshot.set(false);
        } else {
            self.log.append_to(&mut log, &batch, now).await?;
            self.set(topic, consumer, offset);
        }
        Ok(log.next_offset())
    }

    pub(crate) async fn write_snapshot(&self, now: i64) -> Result<u64, StorageError> {
        let snapshot = self.snapshot_batch(now);
        let mut log = self.log.write_log().await;
        let base = self.log.append_to(&mut log, &snapshot, now).await?;
        self.snapshot_written(base);
        Ok(log.next_offset())
    }

    pub(crate) fn lower_to(&self, topic: &str, end: u64) -> Vec<(String, u64)> {
        let mut committed = self.committed.borrow_mut();
        let Some(per_topic) = committed.get_mut(topic) else {
            return Vec::new();
        };
        let mut lowered: Vec<_> = per_topic
            .iter_mut()
            .filter(|(_, o)| **o > end)
            .map(|(c, o)| (c.clone(), std::mem::replace(o, end)))
            .collect();
        lowered.sort();
        lowered
    }

    fn set(&self, topic: &str, consumer: &str, offset: u64) {
        let mut committed = self.committed.borrow_mut();
        let per_topic = match committed.get_mut(topic) {
            Some(m) => m,
            None => committed.entry(topic.to_string()).or_default(),
        };
        match per_topic.get_mut(consumer) {
            Some(o) => *o = offset,
            None => {
                per_topic.insert(consumer.to_string(), offset);
            }
        }
    }

    fn snapshot_batch(&self, now: i64) -> Vec<u8> {
        let mut b = BatchBuilder::new_control();
        b.push(now, None, Some(SNAPSHOT_MARKER));
        for (topic, consumer, offset) in self.all() {
            b.push(
                now,
                Some(&encode_key(&topic, &consumer)),
                Some(&offset.to_le_bytes()),
            );
        }
        b.finish(Compression::None)
    }
}
