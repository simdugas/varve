use std::io;
use std::rc::Rc;
use std::sync::Arc;

use monoio::buf::IoBuf;
use varve_proto::batch::{
    ATTR_PADDING, Batch, BatchHeader, HEADER_LEN, MIN_BATCH_LEN, stamped_header,
};
use varve_proto::error::DecodeError;

use super::backend::{Backend, BackendFile};
use super::budget::{Reservation, SegmentBudget};
use super::buf::AlignedBuf;
use super::index::Index;
use super::pool::{LogId, Pool};
use super::recovery::{self, Params};
use super::segment::{
    CacheCtx, Flight, FlightState, Reader, Segment, align_down, align_up, first_ts, header_start,
    index_name, last_ts, log_name, parse_log_name, read_aligned, scan,
};
use super::{LogConfig, SegmentInfo, StorageError};

pub struct Log<B: Backend> {
    backend: B,
    config: LogConfig,
    block: u64,
    pool: Pool,
    id: LogId,
    segments: Vec<Segment<B::File>>,
    next_offset: u64,
    durable_offset: u64,
    last_append_ts: i64,
    failed: bool,
    budget: Option<Arc<SegmentBudget>>,
    padding_bytes: u64,
    truncated_bytes: u64,
    flight_list: Vec<Rc<AlignedBuf>>,
}

/// A closed segment removed from the log by [`Log::drop_before`]. The
/// caller closes and deletes its files (ADR 0012: off the data plane).
#[derive(Debug)]
pub struct DroppedSegment<F> {
    pub base_offset: u64,
    pub bytes: u64,
    pub file: F,
    pub log_name: String,
    pub index_name: String,
    pub reservation: Option<Reservation>,
}

impl<B: Backend> Log<B> {
    /// Opens the log in `backend`, creating it if the directory has no
    /// segments. Runs crash recovery on the last segment (ADR 0009).
    /// Staging and caching use `pool`, the owning core's memory pool, whose
    /// alignment and chunk size must suit the backend's block size.
    pub async fn open(backend: B, config: LogConfig, pool: &Pool) -> Result<Self, StorageError> {
        let block = backend.block_size() as u64;
        if (pool.align() as u64) < block || !(pool.chunk_bytes() as u64).is_multiple_of(block) {
            return Err(StorageError::InvalidConfig(
                "the memory pool's alignment and chunk size must be multiples of the block size",
            ));
        }
        if config.segment_bytes == 0 || !config.segment_bytes.is_multiple_of(block) {
            return Err(StorageError::InvalidConfig(
                "segment_bytes must be a non-zero multiple of the block size",
            ));
        }
        if config.segment_bytes > u64::from(u32::MAX) {
            return Err(StorageError::InvalidConfig(
                "segment_bytes must be at most 4 GiB",
            ));
        }

        let mut bases: Vec<u64> = backend
            .list()
            .await?
            .iter()
            .filter_map(|n| parse_log_name(n))
            .collect();
        bases.sort_unstable();

        let mut log = Log {
            backend,
            config,
            block,
            pool: pool.clone(),
            id: pool.register(),
            segments: Vec::with_capacity(bases.len().max(1)),
            next_offset: 0,
            durable_offset: 0,
            last_append_ts: i64::MIN,
            failed: false,
            budget: None,
            padding_bytes: 0,
            truncated_bytes: 0,
            flight_list: Vec::new(),
        };
        let Some((&last, closed)) = bases.split_last() else {
            log.create_segment(0).await?;
            return Ok(log);
        };

        for (i, &base) in closed.iter().enumerate() {
            let file = log.backend.open(&log_name(base)).await?;
            let len = align_down(file.len().await?, block);
            let next_base = bases[i + 1];
            let index = log.load_index(&file, base, len, next_base - base).await?;
            let (_, last_pos) = index.lookup(u64::MAX);
            let oldest_ts = first_ts(&file, block, len).await?;
            let newest_ts = last_ts(&file, block, len, last_pos).await?.or(oldest_ts);
            let mut seg = Segment::new(base, file, len, len, index, pool.chunk_bytes());
            seg.oldest_ts = oldest_ts;
            seg.newest_ts = newest_ts;
            log.segments.push(seg);
        }

        let name = log_name(last);
        let file = log.backend.open(&name).await?;
        let mut capacity = align_down(file.len().await?, block);
        let rec = recovery::recover(
            &file,
            Params {
                name: &name,
                base: last,
                block,
                capacity,
                index_interval: log.config.index_interval,
                force_truncate: log.config.force_truncate,
            },
        )
        .await?;
        if rec.next_offset == last && capacity < log.config.segment_bytes {
            file.set_len(log.config.segment_bytes).await?;
            file.sync_data().await?;
            capacity = log.config.segment_bytes;
        }
        log.next_offset = rec.next_offset;
        log.durable_offset = rec.next_offset;
        log.truncated_bytes = rec.truncated;
        log.last_append_ts = rec.last_append_ts;
        let has_data = rec.next_offset > last;
        let oldest_ts = match has_data {
            true => first_ts(&file, block, rec.flushed).await?,
            false => None,
        };
        let mut seg = Segment::new(
            last,
            file,
            capacity,
            rec.flushed,
            rec.index,
            pool.chunk_bytes(),
        );
        seg.oldest_ts = oldest_ts;
        seg.newest_ts = has_data.then_some(rec.last_append_ts);
        log.segments.push(seg);
        Ok(log)
    }

    /// Caps the memory of this log's segments with `budget` (`memory` mode,
    /// ADR 0008). The existing segments reserve their size at once, even
    /// past the cap; a roll that doesn't fit fails with
    /// [`StorageError::MemoryFull`].
    pub fn set_budget(&mut self, budget: Arc<SegmentBudget>) {
        let size = self.config.segment_bytes;
        for seg in &mut self.segments {
            seg.reservation = Some(budget.force_reserve(size));
        }
        self.budget = Some(budget);
    }

    pub fn segments(&self) -> Vec<SegmentInfo> {
        let last = self.segments.len() - 1;
        self.segments
            .iter()
            .enumerate()
            .map(|(i, s)| SegmentInfo {
                base_offset: s.base,
                bytes: s.bytes(),
                oldest_ts: s.oldest_ts,
                newest_ts: s.newest_ts,
                closed: i < last,
            })
            .collect()
    }

    pub fn active_base_offset(&self) -> u64 {
        self.active().base
    }

    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    pub fn log_start_offset(&self) -> u64 {
        self.segments[0].base
    }

    pub fn padding_bytes(&self) -> u64 {
        self.padding_bytes
    }

    pub fn truncated_bytes(&self) -> u64 {
        self.truncated_bytes
    }

    pub fn durable_offset(&self) -> u64 {
        self.durable_offset
    }

    /// Validates a producer batch, assigns its offsets and stamps it with
    /// `max(now, last append_ts)` (ADR 0006, ADR 0012). Returns its base
    /// offset. The batch is staged in the memory pool until the next
    /// [`Log::sync`]. Rolls to a new segment first if it doesn't fit in the
    /// active one.
    ///
    /// Fails with [`StorageError::StagingFull`] when the pool has no room
    /// for it: nothing is appended (though the log may have rolled), and
    /// the append succeeds once a sync of this or another log on the core
    /// frees staging (ADR 0007 backpressure). Fails with
    /// [`StorageError::MemoryFull`], appending nothing, when it needs a
    /// roll the segment budget has no room for.
    ///
    /// If it has to roll while a sync is in flight, it waits for that sync.
    pub async fn append(&mut self, batch: &[u8], now: i64) -> Result<u64, StorageError> {
        self.reap()?;
        self.check_failed()?;
        let parsed = Batch::parse(batch).map_err(StorageError::InvalidBatch)?;
        if parsed.len() != batch.len() {
            return Err(StorageError::InvalidBatch(DecodeError::BadBatchLength(
                parsed.header().batch_len,
            )));
        }
        if parsed.is_padding() {
            return Err(StorageError::InvalidBatch(DecodeError::InvalidPadding));
        }
        let count = parsed.header().record_count;
        if count == 0 {
            return Err(StorageError::EmptyBatch);
        }
        let max = self
            .config
            .segment_bytes
            .min((self.pool.staging_chunks() * self.pool.chunk_bytes()) as u64);
        if align_up(batch.len() as u64, self.block) > max {
            return Err(StorageError::BatchTooLarge {
                len: batch.len(),
                max,
            });
        }
        if !self.fits(batch.len(), count) {
            self.roll().await?;
            if !self.fits(batch.len(), count) {
                return Err(StorageError::BatchTooLarge {
                    len: batch.len(),
                    max,
                });
            }
        }

        let block = self.block;
        let base_offset = self.next_offset;
        let append_ts = now.max(self.last_append_ts);
        let header =
            stamped_header(batch, base_offset, append_ts).expect("batch length was validated");
        let pool = &self.pool;
        let seg = self
            .segments
            .last_mut()
            .expect("a log has an active segment");
        let pos = seg.next_batch_pos(block);
        let at = (pos - seg.staging_start()) as usize;
        let need = seg.staging.chunks_needed(at + batch.len());
        if need > 0 && !seg.staging.add_chunks(pool, need) {
            return Err(StorageError::StagingFull);
        }
        seg.staging.write_at(at, &header);
        seg.staging.write_at(at + HEADER_LEN, &batch[HEADER_LEN..]);
        seg.index
            .get_mut()
            .note((base_offset - seg.base) as u32, pos as u32);
        seg.oldest_ts.get_or_insert(append_ts);
        seg.newest_ts = Some(append_ts);
        self.next_offset += u64::from(count);
        self.last_append_ts = append_ts;
        Ok(base_offset)
    }

    /// Writes the staged batches, padded to the next block boundary, and
    /// `fdatasync`s the active segment: [`Log::begin_sync`], the job, then
    /// [`Log::finish_sync`]. Returns the durable offset: every batch
    /// appended before the call is now durable (ADR 0008). Waits for a
    /// sync in flight first.
    ///
    /// On error, or if the future is dropped before it completes, the log's
    /// state on disk is unknown and the log fails: appends, syncs and rolls
    /// return [`StorageError::Failed`] from then on.
    pub async fn sync(&mut self) -> Result<u64, StorageError> {
        let Some(job) = self.begin_sync().await? else {
            return Ok(self.durable_offset);
        };
        let ran = job.run().await;
        let finished = self.finish_sync().await;
        ran?;
        finished
    }

    /// Starts a sync: pads the staged batches to the next block boundary
    /// and takes them out of staging for the returned job to write. They
    /// stay readable until [`Log::finish_sync`]; later appends stage behind
    /// them. Returns `None` if nothing is staged. Waits for a sync in
    /// flight first (and finishes it), so at most one is in flight.
    ///
    /// The job doesn't borrow the log: run it to completion, then call
    /// [`Log::finish_sync`]. If it fails or is dropped before it completes,
    /// the log fails.
    pub async fn begin_sync(&mut self) -> Result<Option<SyncJob<B::File>>, StorageError> {
        self.finish_sync().await?;
        let block = self.block;
        let next = self.next_offset;
        let seg = self
            .segments
            .last_mut()
            .expect("a log has an active segment");
        if seg.staging.is_empty() {
            return Ok(None);
        }
        let padded = seg.staging.pad(block as usize) as u64;
        let (mut taken, len) = seg.staging.take();
        let mut chunks = std::mem::take(&mut self.flight_list);
        chunks.extend(taken.drain(..).map(|c| self.pool.share(c)));
        seg.staging.recycle(taken);
        let flight = Rc::new(Flight::new(
            seg.flushed,
            padded,
            len as u64,
            next,
            seg.staging.chunk_bytes(),
            chunks,
        ));
        seg.flight = Some(flight.clone());
        Ok(Some(SyncJob {
            file: seg.file.clone(),
            flight,
            finished: false,
        }))
    }

    /// Finishes the sync in flight, waiting for its job to complete if it
    /// is still running: the written chunks move to the read cache as the
    /// topic's tail, and the durable offset advances to what the job
    /// covered. Returns the durable offset. Without a sync in flight, just
    /// returns it. Fails with [`StorageError::Failed`] if the job failed
    /// or was dropped, or the log had failed before.
    pub async fn finish_sync(&mut self) -> Result<u64, StorageError> {
        if let Some(flight) = self.active().flight.clone() {
            flight.ended().await;
        }
        self.reap()?;
        self.check_failed()?;
        Ok(self.durable_offset)
    }

    fn reap(&mut self) -> Result<(), StorageError> {
        let (pool, id) = (&self.pool, self.id);
        let seg = self
            .segments
            .last_mut()
            .expect("a log has an active segment");
        let state = match &seg.flight {
            Some(f) => f.state(),
            None => return Ok(()),
        };
        if state == FlightState::Running {
            return Ok(());
        }
        let flight = seg.flight.take().expect("checked above");
        if state == FlightState::Failed {
            return_chunks(pool, &flight);
            self.failed = true;
            return Err(StorageError::Failed);
        }
        let mut chunks = flight.take_chunks();
        for (i, chunk) in chunks.drain(..).enumerate() {
            let (pos, n) = flight.span(i);
            if let Some(buf) = pool.unshare(chunk) {
                pool.retire_written(id, seg.base, pos, buf, n);
            }
        }
        self.flight_list = chunks;
        seg.flushed += flight.padded;
        self.padding_bytes += flight.padding();
        self.durable_offset = flight.end_offset;
        Ok(())
    }

    /// Closes the active segment and starts a new one at the next offset,
    /// following the roll protocol of ADR 0005. A no-op if the active
    /// segment is empty. Waits for a sync in flight first. Fails the log
    /// on error, like [`Log::sync`], except for
    /// [`StorageError::MemoryFull`], which changes nothing.
    pub async fn roll(&mut self) -> Result<(), StorageError> {
        self.check_failed()?;
        if self.next_offset == self.active().base {
            return Ok(());
        }
        let reservation = match &self.budget {
            None => None,
            Some(b) => Some(
                b.try_reserve(self.config.segment_bytes)
                    .ok_or(StorageError::MemoryFull)?,
            ),
        };
        self.sync().await?;
        self.failed = true;
        let block = self.block;
        let seg = self.active_mut();
        seg.file.set_len(seg.flushed).await?;
        seg.file.sync_data().await?;
        seg.capacity = seg.flushed;
        let (base, encoded) = (seg.base, seg.index.get_mut().encode(block as usize));
        self.write_index(base, encoded).await?;
        self.create_segment(self.next_offset).await?;
        self.active_mut().reservation = reservation;
        self.failed = false;
        Ok(())
    }

    fn check_failed(&self) -> Result<(), StorageError> {
        let flight_failed = self
            .active()
            .flight
            .as_ref()
            .is_some_and(|f| f.state() == FlightState::Failed);
        if self.failed || flight_failed {
            return Err(StorageError::Failed);
        }
        Ok(())
    }

    /// Removes the closed segments holding only offsets below `offset` and
    /// advances `log_start_offset` to the first remaining segment. The
    /// active segment is never dropped, and neither is a segment whose file
    /// is still in use (ADR 0012: its refcount isn't down to the log's own
    /// reference), nor any after it: retention asks again later.
    pub fn drop_before(&mut self, offset: u64) -> Vec<DroppedSegment<B::File>> {
        let closed = self.segments.len() - 1;
        let n = (0..closed)
            .take_while(|&i| {
                self.segments[i + 1].base <= offset && Rc::strong_count(&self.segments[i].file) == 1
            })
            .count();
        for s in &self.segments[..n] {
            self.pool.evict_segment(self.id, s.base);
        }
        self.segments
            .drain(..n)
            .map(|s| DroppedSegment {
                base_offset: s.base,
                bytes: s.bytes(),
                file: Rc::into_inner(s.file).expect("checked: the only reference"),
                log_name: log_name(s.base),
                index_name: index_name(s.base),
                reservation: s.reservation,
            })
            .collect()
    }

    pub(crate) fn backend(&self) -> &B {
        &self.backend
    }

    /// Reads whole batches starting with the one containing `offset`, up
    /// to `max_bytes` in total but always at least one batch if any exist.
    /// Padding is left out: the result is a plain sequence of batches.
    /// Returns an empty buffer at the end of the log.
    pub async fn read(&self, offset: u64, max_bytes: usize) -> Result<Vec<u8>, StorageError> {
        let mut out = Vec::new();
        self.read_into(offset, max_bytes, &mut out).await?;
        Ok(out)
    }

    /// [`Log::read`] appending to `out`, so the caller can reuse its
    /// buffer: the batches are copied once, from the read cache, a sync in
    /// flight or staging (ADR 0007). `max_bytes` counts only what this call
    /// appends. On error, `out` may hold part of the read.
    pub async fn read_into(
        &self,
        offset: u64,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), StorageError> {
        let log_start = self.log_start_offset();
        if offset < log_start || offset > self.next_offset {
            return Err(StorageError::OffsetOutOfRange {
                log_start,
                next: self.next_offset,
            });
        }
        let first = self.segments.partition_point(|s| s.base <= offset) - 1;
        let start = out.len();
        let mut want = offset;
        for (i, seg) in self.segments.iter().enumerate().skip(first) {
            let end = self
                .segments
                .get(i + 1)
                .map_or(self.next_offset, |s| s.base);
            if want >= end {
                continue;
            }
            if self
                .read_segment(seg, want, end, start + max_bytes, out)
                .await?
            {
                break;
            }
            want = end;
        }
        Ok(())
    }

    async fn read_segment(
        &self,
        seg: &Segment<B::File>,
        want: u64,
        end: u64,
        limit: usize,
        out: &mut Vec<u8>,
    ) -> Result<bool, StorageError> {
        let cache = CacheCtx {
            pool: &self.pool,
            log: self.id,
            seg: seg.base,
        };
        let block = self.block;
        let mut r = seg.reader(block, Some(cache));
        let rollback = out.len();
        for attempt in 0..2 {
            out.truncate(rollback);
            let (rel, start) = seg.index.borrow().lookup(want - seg.base);
            let indexed = start != 0;
            let mut expected = seg.base + rel;
            let mut pos = start;
            let mut first = true;
            let stop = r.end();
            let bad = loop {
                pos = header_start(pos, block);
                if pos >= stop || stop - pos < HEADER_LEN as u64 {
                    break pos.min(stop);
                }
                let at = out.len();
                r.copy_to(pos, HEADER_LEN, out).await?;
                let Ok(header) = BatchHeader::read(&out[at..]) else {
                    out.truncate(at);
                    break pos;
                };
                let len = header.total_len() as u64;
                if header.batch_len < MIN_BATCH_LEN || len > r.region_end(pos) - pos {
                    out.truncate(at);
                    break pos;
                }
                let padding = header.attributes & ATTR_PADDING != 0;
                if !padding
                    && (header.base_offset != expected
                        || header.record_count == 0
                        || expected >= end)
                {
                    out.truncate(at);
                    break pos;
                }
                let next = expected + u64::from(header.record_count);
                let keep = !padding && next > want;
                if keep && at > rollback && at + len as usize > limit {
                    out.truncate(at);
                    return Ok(true);
                }
                r.copy_to(pos + HEADER_LEN as u64, len as usize - HEADER_LEN, out)
                    .await?;
                if Batch::parse(&out[at..]).is_err() {
                    out.truncate(at);
                    break pos;
                }
                pos += len;
                if padding {
                    out.truncate(at);
                    if !pos.is_multiple_of(block) {
                        break pos - len;
                    }
                    continue;
                }
                first = false;
                expected = next;
                if !keep {
                    out.truncate(at);
                } else if out.len() >= limit {
                    return Ok(true);
                }
                if expected == end {
                    return Ok(false);
                }
            };
            if attempt == 0 && first && indexed {
                let mut whole = seg.reader(block, None);
                let rebuilt = scan(&mut whole, seg.base, self.config.index_interval).await?;
                *seg.index.borrow_mut() = rebuilt.index;
                continue;
            }
            return Err(StorageError::CorruptData {
                segment: seg.base,
                position: bad,
            });
        }
        unreachable!("the second attempt always returns")
    }

    fn active(&self) -> &Segment<B::File> {
        self.segments.last().expect("a log has an active segment")
    }

    fn active_mut(&mut self) -> &mut Segment<B::File> {
        self.segments
            .last_mut()
            .expect("a log has an active segment")
    }

    pub fn fits(&self, len: usize, count: u32) -> bool {
        let seg = self.active();
        let end = seg.next_batch_pos(self.block) + len as u64;
        let last_rel = self.next_offset - seg.base + u64::from(count);
        align_up(end, self.block) <= seg.capacity && last_rel <= u64::from(u32::MAX)
    }

    async fn create_segment(&mut self, base: u64) -> Result<(), StorageError> {
        let file = self
            .backend
            .create(&log_name(base), self.config.segment_bytes)
            .await?;
        // The pre-allocated size must be durable before the name is, or a
        // crash could leave an empty, zero-length active segment (ADR 0005).
        file.sync_data().await?;
        self.backend.sync_dir().await?;
        let index = Index::new(self.config.index_interval);
        self.segments.push(Segment::new(
            base,
            file,
            self.config.segment_bytes,
            0,
            index,
            self.pool.chunk_bytes(),
        ));
        Ok(())
    }

    async fn write_index(&self, base: u64, encoded: Vec<u8>) -> io::Result<()> {
        let name = index_name(base);
        match self.backend.remove(&name).await {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        let buf = AlignedBuf::from_slice(&encoded, self.block as usize);
        let file = self.backend.create(&name, encoded.len() as u64).await?;
        let (res, _) = file.write_all_at(buf, 0).await;
        res
    }

    async fn load_index(
        &self,
        file: &B::File,
        base: u64,
        len: u64,
        rel_limit: u64,
    ) -> Result<Index, StorageError> {
        let interval = self.config.index_interval;
        if let Ok(idx_file) = self.backend.open(&index_name(base)).await {
            let idx_len = align_down(idx_file.len().await?, self.block);
            if idx_len > 0 {
                let bytes =
                    read_aligned(&idx_file, 0, idx_len as usize, self.block as usize).await?;
                if let Some(index) = Index::decode(bytes.as_slice(), interval, len, rel_limit) {
                    return Ok(index);
                }
            }
        }
        let mut r = Reader::direct(file, self.block, len);
        let index = scan(&mut r, base, interval).await?.index;
        self.write_index(base, index.encode(self.block as usize))
            .await?;
        Ok(index)
    }
}

fn return_chunks(pool: &Pool, flight: &Flight) {
    let chunks = flight.take_chunks();
    let bufs: Vec<_> = chunks.into_iter().filter_map(|c| pool.unshare(c)).collect();
    pool.return_staging(bufs);
}

impl<B: Backend> Drop for Log<B> {
    fn drop(&mut self) {
        for seg in &mut self.segments {
            if let Some(f) = seg.flight.take() {
                return_chunks(&self.pool, &f);
            }
            let (chunks, _) = seg.staging.take();
            self.pool.return_staging(chunks);
        }
        self.pool.evict_log(self.id);
    }
}

/// The I/O of a sync begun by [`Log::begin_sync`]: writes the bytes it
/// took and `fdatasync`s the segment. It holds the segment's file (a
/// reference that keeps retention from releasing it) and the bytes, not the
/// log, so it runs without exclusive access to the log.
#[must_use = "a sync job that is dropped before it runs fails the log"]
pub struct SyncJob<F> {
    file: Rc<F>,
    flight: Rc<Flight>,
    finished: bool,
}

impl<F: BackendFile> SyncJob<F> {
    /// Writes and fdatasyncs. Then call [`Log::finish_sync`], which reports
    /// a failure too. If this future is dropped before it completes, the
    /// log fails.
    pub async fn run(mut self) -> Result<(), StorageError> {
        let res = self.write().await;
        self.finished = true;
        self.flight.end(match res {
            Ok(()) => FlightState::Done,
            Err(_) => FlightState::Failed,
        });
        res
    }

    async fn write(&self) -> Result<(), StorageError> {
        let chunks = self
            .flight
            .padded
            .div_ceil(self.flight.chunk_bytes() as u64) as usize;
        for i in 0..chunks {
            let (pos, len) = self.flight.span(i);
            let buf = self.flight.chunk(i).ok_or(StorageError::Failed)?;
            let (res, _) = self.file.write_all_at(buf.slice(0..len), pos).await;
            res?;
        }
        self.file.sync_data().await?;
        Ok(())
    }
}

impl<F> Drop for SyncJob<F> {
    fn drop(&mut self) {
        if !self.finished {
            self.flight.end(FlightState::Failed);
        }
    }
}
