use std::cell::{Cell, RefCell};
use std::io;
use std::rc::Rc;

use monoio::buf::IoBufMut;
use varve_proto::batch::{Batch, BatchHeader, HEADER_LEN, MIN_BATCH_LEN, write_padding};

use super::backend::BackendFile;
use super::budget::Reservation;
use super::buf::AlignedBuf;
use super::index::Index;
use super::pool::{LogId, Pool};
use crate::util::Notify;

const WINDOW: u64 = 64 * 1024;

pub(crate) fn log_name(base: u64) -> String {
    format!("{base:020}.log")
}

pub(crate) fn index_name(base: u64) -> String {
    format!("{base:020}.idx")
}

pub(crate) fn parse_log_name(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(".log")?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

pub(crate) fn align_up(x: u64, block: u64) -> u64 {
    x.next_multiple_of(block)
}

pub(crate) fn align_down(x: u64, block: u64) -> u64 {
    x - x % block
}

pub(crate) fn header_start(pos: u64, block: u64) -> u64 {
    let room = block - pos % block;
    if room != block && room < HEADER_LEN as u64 {
        pos + room
    } else {
        pos
    }
}

pub(crate) async fn read_aligned<F: BackendFile>(
    file: &F,
    pos: u64,
    len: usize,
    align: usize,
) -> io::Result<AlignedBuf> {
    let (res, buf) = file
        .read_exact_at(AlignedBuf::zeroed(len, align), pos)
        .await;
    res?;
    Ok(buf)
}

fn pieces(
    chunk: usize,
    pos: usize,
    end: usize,
) -> impl Iterator<Item = (usize, std::ops::Range<usize>, usize)> {
    let mut at = pos;
    std::iter::from_fn(move || {
        (at < end).then(|| {
            let (c, off) = (at / chunk, at % chunk);
            let n = (chunk - off).min(end - at);
            let piece = (c, off..off + n, at - pos);
            at += n;
            piece
        })
    })
}

pub(crate) struct Staging {
    chunk: usize,
    chunks: Vec<AlignedBuf>,
    len: usize,
    spare: Vec<AlignedBuf>,
}

impl Staging {
    pub(crate) fn new(chunk: usize) -> Self {
        Staging {
            chunk,
            chunks: Vec::new(),
            len: 0,
            spare: Vec::new(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(crate) fn chunks_needed(&self, end: usize) -> usize {
        end.div_ceil(self.chunk).saturating_sub(self.chunks.len())
    }

    pub(crate) fn add_chunks(&mut self, pool: &Pool, n: usize) -> bool {
        pool.take_staging(n, &mut self.chunks)
    }

    pub(crate) fn write_at(&mut self, at: usize, bytes: &[u8]) {
        debug_assert!(at >= self.len, "staging is append-only");
        for (c, range, _) in pieces(self.chunk, self.len, at) {
            self.chunks[c].as_mut_slice()[range].fill(0);
        }
        for (c, range, from) in pieces(self.chunk, at, at + bytes.len()) {
            let n = range.len();
            self.chunks[c].as_mut_slice()[range].copy_from_slice(&bytes[from..from + n]);
        }
        self.len = at + bytes.len();
    }

    pub(crate) fn copy_to(&self, pos: usize, len: usize, out: &mut Vec<u8>) {
        debug_assert!(pos + len <= self.len);
        for (c, range, _) in pieces(self.chunk, pos, pos + len) {
            out.extend_from_slice(&self.chunks[c].as_slice()[range]);
        }
    }

    pub(crate) fn pad(&mut self, block: usize) -> usize {
        let end = self.len.next_multiple_of(block);
        if end > self.len {
            let (c, off) = (self.len / self.chunk, self.len % self.chunk);
            write_padding(&mut self.chunks[c].as_mut_slice()[off..off + (end - self.len)]);
        }
        end
    }

    pub(crate) fn take(&mut self) -> (Vec<AlignedBuf>, usize) {
        let len = std::mem::take(&mut self.len);
        let spare = std::mem::take(&mut self.spare);
        (std::mem::replace(&mut self.chunks, spare), len)
    }

    pub(crate) fn recycle(&mut self, list: Vec<AlignedBuf>) {
        debug_assert!(list.is_empty());
        if list.capacity() > self.spare.capacity() {
            self.spare = list;
        }
    }

    pub(crate) fn chunk_bytes(&self) -> usize {
        self.chunk
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FlightState {
    Running,
    Done,
    Failed,
}

pub(crate) struct Flight {
    pub(crate) pos: u64,
    pub(crate) padded: u64,
    pub(crate) batch_bytes: u64,
    pub(crate) end_offset: u64,
    chunk: usize,
    chunks: RefCell<Vec<Rc<AlignedBuf>>>,
    state: Cell<FlightState>,
    done: Notify,
}

impl Flight {
    pub(crate) fn new(
        pos: u64,
        padded: u64,
        batch_bytes: u64,
        end_offset: u64,
        chunk: usize,
        chunks: Vec<Rc<AlignedBuf>>,
    ) -> Self {
        Flight {
            pos,
            padded,
            batch_bytes,
            end_offset,
            chunk,
            chunks: RefCell::new(chunks),
            state: Cell::new(FlightState::Running),
            done: Notify::default(),
        }
    }

    pub(crate) fn span(&self, i: usize) -> (u64, usize) {
        let at = (i * self.chunk) as u64;
        (
            self.pos + at,
            (self.padded - at).min(self.chunk as u64) as usize,
        )
    }

    pub(crate) fn state(&self) -> FlightState {
        self.state.get()
    }

    pub(crate) fn padding(&self) -> u64 {
        self.padded - self.batch_bytes
    }

    pub(crate) fn chunk(&self, i: usize) -> Option<Rc<AlignedBuf>> {
        self.chunks.borrow().get(i).cloned()
    }

    pub(crate) fn chunk_bytes(&self) -> usize {
        self.chunk
    }

    pub(crate) fn take_chunks(&self) -> Vec<Rc<AlignedBuf>> {
        std::mem::take(&mut *self.chunks.borrow_mut())
    }

    pub(crate) async fn ended(&self) {
        loop {
            let done = self.done.wait();
            if self.state.get() != FlightState::Running {
                return;
            }
            done.await;
        }
    }

    pub(crate) fn end(&self, state: FlightState) {
        self.state.set(state);
        self.done.notify();
    }

    fn copy_to(&self, pos: usize, len: usize, out: &mut Vec<u8>) {
        let chunks = self.chunks.borrow();
        for (c, range, _) in pieces(self.chunk, pos, pos + len) {
            out.extend_from_slice(&chunks[c].as_slice()[range]);
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct CacheCtx<'a> {
    pub(crate) pool: &'a Pool,
    pub(crate) log: LogId,
    pub(crate) seg: u64,
}

pub(crate) struct Reader<'a, F> {
    file: &'a F,
    block: u64,
    disk_end: u64,
    flight: Option<&'a Flight>,
    staging: Option<&'a Staging>,
    cache: Option<CacheCtx<'a>>,
    win_start: u64,
    win: Vec<u8>,
    staged: Vec<u8>,
    last_entry: Option<u64>,
}

impl<'a, F: BackendFile> Reader<'a, F> {
    pub(crate) fn new(
        file: &'a F,
        block: u64,
        disk_end: u64,
        flight: Option<&'a Flight>,
        staging: Option<&'a Staging>,
        cache: Option<CacheCtx<'a>>,
    ) -> Self {
        Reader {
            file,
            block,
            disk_end,
            flight,
            staging,
            cache,
            win_start: 0,
            win: Vec::new(),
            staged: Vec::new(),
            last_entry: None,
        }
    }

    pub(crate) fn direct(file: &'a F, block: u64, disk_end: u64) -> Self {
        Reader::new(file, block, disk_end, None, None, None)
    }

    fn flight_len(&self) -> u64 {
        self.flight.map_or(0, |f| f.padded)
    }

    pub(crate) fn end(&self) -> u64 {
        self.disk_end + self.flight_len() + self.staging.map_or(0, |s| s.len() as u64)
    }

    pub(crate) fn region_end(&self, pos: u64) -> u64 {
        if pos < self.disk_end {
            self.disk_end
        } else if pos < self.disk_end + self.flight_len() {
            self.disk_end + self.flight_len()
        } else {
            self.end()
        }
    }

    pub(crate) async fn get(&mut self, pos: u64, len: usize) -> io::Result<&[u8]> {
        if pos >= self.disk_end {
            let rel = pos - self.disk_end;
            self.staged.clear();
            match self.flight {
                Some(f) if rel < f.padded => {
                    debug_assert!(rel + len as u64 <= f.padded, "read straddles a flight");
                    f.copy_to(rel as usize, len, &mut self.staged);
                }
                _ => {
                    let staging = self.staging.expect("read past the flushed end");
                    let at = (rel - self.flight_len()) as usize;
                    staging.copy_to(at, len, &mut self.staged);
                }
            }
            return Ok(&self.staged);
        }
        let end = pos + len as u64;
        debug_assert!(end <= self.disk_end, "read straddles the flushed end");
        if pos < self.win_start || end > self.win_start + self.win.len() as u64 {
            let start = align_down(pos, self.block);
            let stop = align_up(end, self.block);
            self.load_direct(start, stop).await?;
        }
        let at = (pos - self.win_start) as usize;
        Ok(&self.win[at..at + len])
    }

    pub(crate) async fn copy_to(
        &mut self,
        pos: u64,
        len: usize,
        out: &mut Vec<u8>,
    ) -> io::Result<()> {
        if pos >= self.disk_end {
            let rel = pos - self.disk_end;
            match self.flight {
                Some(f) if rel < f.padded => {
                    debug_assert!(rel + len as u64 <= f.padded, "read straddles a flight");
                    f.copy_to(rel as usize, len, out);
                }
                _ => {
                    let staging = self.staging.expect("read past the flushed end");
                    let at = (rel - self.flight_len()) as usize;
                    staging.copy_to(at, len, out);
                }
            }
            return Ok(());
        }
        let stop = pos + len as u64;
        debug_assert!(stop <= self.disk_end, "read straddles the flushed end");
        let Some(ctx) = self.cache else {
            let bytes = self.get(pos, len).await?;
            out.extend_from_slice(bytes);
            return Ok(());
        };
        let mut at = pos;
        while at < stop {
            let last = &mut self.last_entry;
            if let Some(n) = ctx.pool.copy_cached(ctx.log, ctx.seg, at, stop, out, last) {
                at += n;
                continue;
            }
            let aligned = align_down(at, self.block);
            let (from, to) = ctx
                .pool
                .miss_window(ctx.log, ctx.seg, aligned, self.disk_end);
            let n = (to - from) as usize;
            let (buf, pooled) = match ctx.pool.take_cache() {
                Some(buf) => (buf, true),
                None => (AlignedBuf::zeroed(n, ctx.pool.align()), false),
            };
            let (res, slice) = self.file.read_exact_at(buf.slice_mut(0..n), from).await;
            let buf = slice.into_inner();
            if let Err(e) = res {
                if pooled {
                    ctx.pool.return_cache(buf);
                }
                return Err(e);
            }
            let upto = to.min(stop);
            out.extend_from_slice(&buf.as_slice()[(at - from) as usize..(upto - from) as usize]);
            at = upto;
            if pooled {
                ctx.pool.insert_catch_up(ctx.log, ctx.seg, from, buf, n);
                self.last_entry = Some(from);
            }
        }
        Ok(())
    }

    async fn load_direct(&mut self, start: u64, stop: u64) -> io::Result<()> {
        let stop = stop.max(start + WINDOW).min(self.disk_end);
        let buf = read_aligned(
            self.file,
            start,
            (stop - start) as usize,
            self.block as usize,
        )
        .await?;
        self.win.clear();
        self.win.extend_from_slice(buf.as_slice());
        self.win_start = start;
        Ok(())
    }
}

pub(crate) enum Step {
    Batch {
        pos: u64,
        len: u64,
        header: BatchHeader,
    },
    End {
        pos: u64,
    },
    Invalid {
        pos: u64,
    },
}

pub(crate) async fn step<F: BackendFile>(r: &mut Reader<'_, F>, mut pos: u64) -> io::Result<Step> {
    let end = r.end();
    let block = r.block;
    loop {
        pos = header_start(pos, block);
        if pos >= end {
            return Ok(Step::End { pos: pos.min(end) });
        }
        if end - pos < HEADER_LEN as u64 {
            return Ok(Step::Invalid { pos });
        }
        let Ok(header) = BatchHeader::read(r.get(pos, HEADER_LEN).await?) else {
            return Ok(Step::Invalid { pos });
        };
        if header.batch_len == 0 {
            return Ok(if pos.is_multiple_of(block) {
                Step::End { pos }
            } else {
                Step::Invalid { pos }
            });
        }
        let len = header.total_len() as u64;
        if header.batch_len < MIN_BATCH_LEN || len > r.region_end(pos) - pos {
            return Ok(Step::Invalid { pos });
        }
        let Ok(batch) = Batch::parse(r.get(pos, len as usize).await?) else {
            return Ok(Step::Invalid { pos });
        };
        if !batch.is_padding() {
            return Ok(Step::Batch { pos, len, header });
        }
        if !(pos + len).is_multiple_of(block) {
            return Ok(Step::Invalid { pos });
        }
        pos += len;
    }
}

pub(crate) async fn first_ts<F: BackendFile>(
    file: &F,
    block: u64,
    len: u64,
) -> io::Result<Option<i64>> {
    let mut r = Reader::direct(file, block, len);
    Ok(match step(&mut r, 0).await? {
        Step::Batch { header, .. } => Some(header.append_ts),
        Step::End { .. } | Step::Invalid { .. } => None,
    })
}

pub(crate) async fn last_ts<F: BackendFile>(
    file: &F,
    block: u64,
    len: u64,
    from: u64,
) -> io::Result<Option<i64>> {
    let mut r = Reader::direct(file, block, len);
    let mut last = None;
    let mut pos = from;
    while let Step::Batch {
        pos: at,
        len,
        header,
    } = step(&mut r, pos).await?
    {
        last = Some(header.append_ts);
        pos = at + len;
    }
    Ok(last)
}

pub(crate) struct Scan {
    pub(crate) index: Index,
    pub(crate) next_offset: u64,
    pub(crate) last_append_ts: i64,
    pub(crate) stop: u64,
    pub(crate) clean_end: bool,
}

pub(crate) async fn scan<F: BackendFile>(
    r: &mut Reader<'_, F>,
    base: u64,
    interval: u32,
) -> io::Result<Scan> {
    let mut index = Index::new(interval);
    let mut expected = base;
    let mut last_append_ts = i64::MIN;
    let mut pos = 0;
    let (stop, clean_end) = loop {
        match step(r, pos).await? {
            Step::Batch {
                pos: at,
                len,
                header,
            } => {
                if header.base_offset != expected || header.record_count == 0 {
                    break (at, false);
                }
                index.note((expected - base) as u32, at as u32);
                expected += u64::from(header.record_count);
                last_append_ts = last_append_ts.max(header.append_ts);
                pos = at + len;
            }
            Step::End { pos: at } => break (at, true),
            Step::Invalid { pos: at } => break (at, false),
        }
    };
    Ok(Scan {
        index,
        next_offset: expected,
        last_append_ts,
        stop,
        clean_end,
    })
}

pub(crate) struct Segment<F> {
    pub(crate) base: u64,
    pub(crate) file: Rc<F>,
    pub(crate) capacity: u64,
    pub(crate) flushed: u64,
    pub(crate) flight: Option<Rc<Flight>>,
    pub(crate) staging: Staging,
    pub(crate) index: RefCell<Index>,
    pub(crate) oldest_ts: Option<i64>,
    pub(crate) newest_ts: Option<i64>,
    pub(crate) reservation: Option<Reservation>,
}

impl<F: BackendFile> Segment<F> {
    pub(crate) fn new(
        base: u64,
        file: F,
        capacity: u64,
        flushed: u64,
        index: Index,
        chunk: usize,
    ) -> Self {
        Segment {
            base,
            file: Rc::new(file),
            capacity,
            flushed,
            flight: None,
            staging: Staging::new(chunk),
            index: RefCell::new(index),
            oldest_ts: None,
            newest_ts: None,
            reservation: None,
        }
    }

    pub(crate) fn next_batch_pos(&self, block: u64) -> u64 {
        header_start(self.bytes(), block)
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.staging_start() + self.staging.len() as u64
    }

    pub(crate) fn staging_start(&self) -> u64 {
        self.flushed + self.flight.as_ref().map_or(0, |f| f.padded)
    }

    pub(crate) fn reader<'a>(&'a self, block: u64, cache: Option<CacheCtx<'a>>) -> Reader<'a, F> {
        Reader::new(
            &self.file,
            block,
            self.flushed,
            self.flight.as_deref(),
            Some(&self.staging),
            cache,
        )
    }
}
