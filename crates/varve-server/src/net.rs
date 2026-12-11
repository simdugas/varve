use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::os::fd::AsRawFd;
use std::rc::Rc;
use std::time::{Duration, Instant};

use monoio::buf::IoBufMut;
use monoio::io::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentExt, Split, Splitable};
use varve_proto::batch::BatchHeader;
use varve_proto::error::ErrorCode;
use varve_proto::protocol::{
    ApiKey, ApiVersion, CommitRequest, CommitResponse, Counter, Endpoint, FETCH_RESPONSE_HEAD_LEN,
    FetchRequest, FetchResponse, HandshakeRequest, HandshakeResponse, Histogram,
    ListOffsetsRequest, ListOffsetsResponse, Message, MetadataRequest, MetadataResponse,
    OffsetRange, ProduceRequest, ProduceResponse, RequestHeader, ResponseHeader,
    SUPPORTED_VERSIONS, TopicError, TopicMetadata, TopicOffsets, fetch_response_head, read_frame,
    read_request_header, write_response, write_response_error,
};

use crate::config::Durability;
use crate::logging::{debug, warning};
use crate::offsets::Busy;
use crate::shard::{Core, Route};
use crate::stats::add;
use crate::storage::StorageError;
use crate::topic::{Failed, Topic, is_fatal};
use crate::util::{Buffers, CancelSafe, CounterGuard, Notify, now_micros, race, sleep_until};

struct Close;

#[derive(Debug, Clone, Copy)]
enum Fail {
    NotOwner(u16),
    OutOfRange(u64),
    Unknown,
    CorruptBatch,
    TooLarge,
    Busy,
    CorruptData,
}

impl Fail {
    fn wire(self, core: &Core) -> TopicError<'_> {
        match self {
            Fail::NotOwner(c) => TopicError::NotOwner(endpoint(core, c)),
            Fail::OutOfRange(log_start) => TopicError::OffsetOutOfRange { log_start },
            Fail::Unknown => TopicError::UnknownTopic,
            Fail::CorruptBatch => TopicError::CorruptBatch,
            Fail::TooLarge => TopicError::BatchTooLarge,
            Fail::Busy => TopicError::ConsumerBusy,
            Fail::CorruptData => TopicError::CorruptData,
        }
    }
}

fn endpoint(core: &Core, c: u16) -> Endpoint<'_> {
    let (tcp, uds) = &core.topology.cores[c as usize];
    Endpoint { core: c, tcp, uds }
}

fn owned<'a>(core: &'a Core, topic: &str) -> Result<&'a Rc<Topic>, Fail> {
    match core.route(topic) {
        None => Err(Fail::Unknown),
        Some(Route::Remote(c)) => Err(Fail::NotOwner(*c)),
        Some(Route::Owned(t)) => Ok(t),
    }
}

#[derive(Default)]
struct Out {
    parts: VecDeque<Part>,
}

struct Part {
    frames: Vec<u8>,
    open: bool,
}

struct Conn {
    id: u64,
    out: RefCell<Out>,
    buffers: Rc<Buffers>,
    wake: Notify,
    pending: Cell<usize>,
    closing: Cell<bool>,
    fatal: Cell<bool>,
    handshaken: Cell<bool>,
    last_ack: RefCell<HashMap<*const Topic, Rc<Gate>>>,
}

#[derive(Debug, Default)]
struct Gate {
    open: Cell<bool>,
    opened: Notify,
}

impl Gate {
    async fn wait(&self) {
        loop {
            let opened = self.opened.wait();
            if self.open.get() {
                return;
            }
            opened.await;
        }
    }
}

struct GateGuard(Rc<Gate>);

impl Drop for GateGuard {
    fn drop(&mut self) {
        self.0.open.set(true);
        self.0.opened.notify();
    }
}

struct InFlight {
    conn: Rc<Conn>,
    _core: CounterGuard,
}

impl InFlight {
    fn new(core: &Core, conn: &Rc<Conn>) -> Self {
        conn.pending.set(conn.pending.get() + 1);
        InFlight {
            conn: conn.clone(),
            _core: core.in_flight.enter(),
        }
    }

    fn respond(self, f: impl FnOnce(&mut Vec<u8>)) {
        let conn = &self.conn;
        if conn.fatal.get() {
            return;
        }
        let mut out = conn.out.borrow_mut();
        if !out.parts.back().is_some_and(|p| p.open) {
            let frames = conn.buffers.take();
            out.parts.push_back(Part { frames, open: true });
        }
        f(&mut out.parts.back_mut().expect("pushed above").frames);
        conn.wake.notify();
    }

    fn respond_frame(self, frame: Vec<u8>) {
        let conn = &self.conn;
        if conn.fatal.get() {
            conn.buffers.put(frame);
            return;
        }
        let part = Part {
            frames: frame,
            open: false,
        };
        conn.out.borrow_mut().parts.push_back(part);
        conn.wake.notify();
    }

    fn close(self) {
        self.conn.fatal.set(true);
        self.conn.wake.notify();
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.conn.pending.set(self.conn.pending.get() - 1);
        self.conn.wake.notify();
    }
}

pub(crate) async fn serve<S>(core: Rc<Core>, stream: S)
where
    S: Split + AsyncReadRent + AsyncWriteRent + AsRawFd + 'static,
{
    add(&core.stats.connections, 1);
    if core.shutting_down.get() {
        return;
    }
    let conn = Rc::new(Conn {
        id: core.conn_id(),
        out: RefCell::default(),
        buffers: core.buffers.clone(),
        wake: Notify::default(),
        pending: Cell::new(0),
        closing: Cell::new(false),
        fatal: Cell::new(false),
        handshaken: Cell::new(false),
        last_ack: RefCell::new(HashMap::new()),
    });
    core.conns.borrow_mut().insert(conn.id, stream.as_raw_fd());
    let (mut rd, wr) = stream.into_split();
    let writer = monoio::spawn(write_loop(conn.clone(), wr));
    debug!("connection {} opened", conn.id);

    let max = core.config.max_request_bytes;
    let mut buf: Vec<u8> = Vec::with_capacity(64 << 10);
    let mut start = 0;
    'conn: loop {
        loop {
            match read_frame(&buf[start..], max) {
                Ok(Some((frame, n))) => {
                    start += n;
                    if handle(&core, &conn, frame).await.is_err() {
                        conn.fatal.set(true);
                        break 'conn;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    warning!("connection {}: {e}; closing", conn.id);
                    conn.fatal.set(true);
                    break 'conn;
                }
            }
        }
        buf.drain(..start);
        start = 0;
        if buf.capacity() - buf.len() < 16 << 10 {
            buf.reserve(64 << 10);
        }
        let (len, cap) = (buf.len(), buf.capacity());
        let (res, slice) = rd.read(buf.slice_mut(len..cap)).await;
        buf = slice.into_inner();
        match res {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
    }
    core.offsets.release(conn.id);
    conn.closing.set(true);
    conn.wake.notify();
    writer.await;
    core.conns.borrow_mut().remove(&conn.id);
    core.conns_closed.notify();
    debug!("connection {} closed", conn.id);
}

async fn write_loop<W: AsyncWriteRent>(conn: Rc<Conn>, mut wr: W) {
    loop {
        let wake = conn.wake.wait();
        if conn.fatal.get() {
            break;
        }
        let next = conn.out.borrow_mut().parts.pop_front();
        if let Some(part) = next {
            let (res, b) = wr.write_all(part.frames).await;
            conn.buffers.put(b);
            if res.is_err() {
                conn.fatal.set(true);
                break;
            }
            continue;
        }
        if conn.closing.get() && conn.pending.get() == 0 {
            break;
        }
        wake.await;
    }
    for part in conn.out.take().parts {
        conn.buffers.put(part.frames);
    }
    let _ = wr.shutdown().await;
}

fn supported(api_key: u16, version: u16) -> bool {
    SUPPORTED_VERSIONS
        .iter()
        .any(|r| r.api_key == api_key && (r.min..=r.max).contains(&version))
}

async fn handle(core: &Rc<Core>, conn: &Rc<Conn>, frame: &[u8]) -> Result<(), Close> {
    let (header, body) = read_request_header(frame).map_err(|_| Close)?;
    let req = InFlight::new(core, conn);
    let id = header.correlation_id;
    let api = header.api();
    let error = if core.shutting_down.get() {
        Some(ErrorCode::ShuttingDown)
    } else if api.is_none() || !supported(header.api_key, header.api_version) {
        Some(ErrorCode::UnsupportedVersion)
    } else if !conn.handshaken.get() && api != Some(ApiKey::Handshake) {
        // HANDSHAKE must come first (ADR 0010).
        Some(ErrorCode::UnsupportedVersion)
    } else {
        None
    };
    if let Some(code) = error {
        req.respond(|out| write_response_error(out, id, code));
        return Ok(());
    }
    let Some(api) = api else {
        unreachable!("checked above")
    };
    match api {
        ApiKey::Handshake => handshake(conn, req, id, body),
        ApiKey::Metadata => metadata(core, req, id, body),
        ApiKey::Produce => produce(core, conn, req, header, body).await,
        ApiKey::Fetch => fetch(core, conn, req, id, body).await,
        ApiKey::Commit => commit(core, conn, req, id, body).await,
        ApiKey::ListOffsets => list_offsets(core, req, id, body),
        ApiKey::Stats => stats(core, req, id),
    }
}

fn ok(id: u32) -> ResponseHeader {
    ResponseHeader {
        correlation_id: id,
        error_code: ErrorCode::None,
    }
}

fn handshake(conn: &Conn, req: InFlight, id: u32, body: &[u8]) -> Result<(), Close> {
    let r = HandshakeRequest::decode(body).map_err(|_| Close)?;
    let versions = r
        .versions
        .iter()
        .map(|want| {
            let version = SUPPORTED_VERSIONS
                .iter()
                .find(|s| s.api_key == want.api_key)
                .and_then(|s| {
                    let v = want.max.min(s.max);
                    (v >= want.min.max(s.min)).then_some(v)
                })
                .ok_or(TopicError::UnsupportedVersion);
            ApiVersion {
                api_key: want.api_key,
                version,
            }
        })
        .collect();
    conn.handshaken.set(true);
    req.respond(|out| write_response(out, &ok(id), &HandshakeResponse { versions }));
    Ok(())
}

fn metadata(core: &Core, req: InFlight, id: u32, body: &[u8]) -> Result<(), Close> {
    let r = MetadataRequest::decode(body).map_err(|_| Close)?;
    let topo = &core.topology;
    let names: Vec<&str> = if r.topics.is_empty() {
        topo.names.iter().map(String::as_str).collect()
    } else {
        r.topics
    };
    let topics = names
        .into_iter()
        .map(|name| TopicMetadata {
            name,
            core: topo
                .owner
                .get(name)
                .copied()
                .ok_or(TopicError::UnknownTopic),
        })
        .collect();
    let cores = (0..topo.cores.len() as u16)
        .map(|c| endpoint(core, c))
        .collect();
    req.respond(|out| write_response(out, &ok(id), &MetadataResponse { cores, topics }));
    Ok(())
}

async fn append(core: &Core, topic: &Topic, batch: &[u8]) -> Result<(u64, u64), StorageError> {
    loop {
        match topic.append(batch, now_micros()).await {
            Err(StorageError::StagingFull) => core.relieve_staging().await,
            Err(StorageError::MemoryFull) => {
                if !core.wait_for_memory(topic).await {
                    return Err(StorageError::Failed);
                }
            }
            r => return r,
        }
    }
}

async fn produce(
    core: &Rc<Core>,
    conn: &Conn,
    req: InFlight,
    header: RequestHeader,
    body: &[u8],
) -> Result<(), Close> {
    let id = header.correlation_id;
    let r = ProduceRequest::decode(body).map_err(|_| Close)?;
    let max = core.config.max_batch_bytes as usize;
    let mut results: Vec<Result<u64, Fail>> = Vec::with_capacity(r.entries.len());
    let mut waits: Vec<(Rc<Topic>, u64)> = Vec::new();
    for e in &r.entries {
        let topic = match owned(core, e.topic) {
            Ok(t) => t,
            Err(f) => {
                results.push(Err(f));
                continue;
            }
        };
        if e.batch.len() > max {
            results.push(Err(Fail::TooLarge));
            continue;
        }
        let res = match append(core, topic, e.batch).await {
            Ok((base, end)) => {
                let s = &topic.stats;
                add(&s.produce_batches, 1);
                add(&s.produce_records, end - base);
                add(&s.produce_bytes, e.batch.len() as u64);
                match waits.iter_mut().find(|(t, _)| Rc::ptr_eq(t, topic)) {
                    Some(w) => w.1 = end,
                    None => waits.push((topic.clone(), end)),
                }
                Ok(base)
            }
            Err(e) if is_fatal(&e) => {
                req.close();
                return Ok(());
            }
            Err(StorageError::BatchTooLarge { .. }) => Err(Fail::TooLarge),
            Err(_) => Err(Fail::CorruptBatch),
        };
        results.push(res);
    }
    for (t, _) in &waits {
        add(&t.stats.produce_requests, 1);
    }

    let mode = core.config.durability;
    let core = core.clone();
    let respond = move |req: InFlight, results: Vec<Result<u64, Fail>>| {
        let results = results
            .into_iter()
            .map(|r| r.map_err(|f| f.wire(&core)))
            .collect();
        req.respond(|out| write_response(out, &ok(id), &ProduceResponse { results }));
    };
    if mode == Durability::Memory || waits.is_empty() {
        respond(req, results);
        return Ok(());
    }
    let gate = GateGuard(Rc::new(Gate::default()));
    let earlier: Vec<Rc<Gate>> = {
        let mut last = conn.last_ack.borrow_mut();
        last.retain(|_, g| !g.open.get());
        waits
            .iter()
            .filter_map(|(t, _)| last.insert(Rc::as_ptr(t), gate.0.clone()))
            .collect()
    };
    monoio::spawn(async move {
        let _gate = gate;
        for g in &earlier {
            g.wait().await;
        }
        for (t, end) in &waits {
            let done = if mode == Durability::Fsync {
                match t.sync_until(*end).await {
                    Ok(()) => t.wait_durable(*end).await,
                    Err(e) => Err(e),
                }
            } else {
                t.wait_durable(*end).await
            };
            if done.is_err() {
                req.close();
                return;
            }
        }
        respond(req, results);
    });
    Ok(())
}

async fn do_commit(
    core: &Core,
    conn: &Conn,
    topic: &Topic,
    consumer: &str,
    offset: u64,
) -> Result<Result<u64, Fail>, Failed> {
    if core.offsets.lease(conn.id, &topic.name, consumer) == Err(Busy) {
        return Ok(Err(Fail::Busy));
    }
    topic.check()?;
    if offset > topic.visible_end() {
        return Ok(Err(Fail::OutOfRange(topic.log_start())));
    }
    loop {
        match core
            .offsets
            .commit(&topic.name, consumer, offset, now_micros())
            .await
        {
            Ok(end) => return Ok(Ok(end)),
            Err(StorageError::StagingFull) => core.relieve_staging().await,
            Err(StorageError::MemoryFull) => {
                if !core.wait_for_memory(&core.offsets.log).await {
                    return Err(Failed);
                }
            }
            Err(_) => return Err(Failed),
        }
    }
}

async fn commit_durable(core: &Core, end: u64) -> Result<(), Failed> {
    let log = &core.offsets.log;
    if core.config.durability == Durability::Fsync {
        log.sync_until(end).await?;
    }
    log.wait_durable(end).await
}

async fn commit(
    core: &Rc<Core>,
    conn: &Conn,
    req: InFlight,
    id: u32,
    body: &[u8],
) -> Result<(), Close> {
    let r = CommitRequest::decode(body).map_err(|_| Close)?;
    let topic = match owned(core, r.topic) {
        Ok(t) => t,
        Err(f) => {
            let result = Err(f.wire(core));
            req.respond(|out| write_response(out, &ok(id), &CommitResponse { result }));
            return Ok(());
        }
    };
    let end = match do_commit(core, conn, topic, r.consumer, r.offset).await {
        Err(Failed) => {
            req.close();
            return Ok(());
        }
        Ok(Err(f)) => {
            let result = Err(f.wire(core));
            req.respond(|out| write_response(out, &ok(id), &CommitResponse { result }));
            return Ok(());
        }
        Ok(Ok(end)) => end,
    };
    let core = core.clone();
    monoio::spawn(async move {
        if commit_durable(&core, end).await.is_err() {
            req.close();
            return;
        }
        req.respond(|out| write_response(out, &ok(id), &CommitResponse { result: Ok(()) }));
    });
    Ok(())
}

async fn fetch(
    core: &Rc<Core>,
    conn: &Conn,
    req: InFlight,
    id: u32,
    body: &[u8],
) -> Result<(), Close> {
    let r = FetchRequest::decode(body).map_err(|_| Close)?;
    let fail = |req: InFlight, f: Fail| {
        let result = Err(f.wire(core));
        req.respond(|out| write_response(out, &ok(id), &FetchResponse { result }));
    };
    let topic = match owned(core, r.topic) {
        Ok(t) => t.clone(),
        Err(f) => {
            fail(req, f);
            return Ok(());
        }
    };
    add(&topic.stats.fetch_requests, 1);
    if !r.consumer.is_empty() && core.offsets.lease(conn.id, &topic.name, r.consumer) == Err(Busy) {
        fail(req, Fail::Busy);
        return Ok(());
    }
    let commit_end = match r.commit {
        None => None,
        Some(offset) => match do_commit(core, conn, &topic, r.consumer, offset).await {
            Err(Failed) => {
                req.close();
                return Ok(());
            }
            Ok(Err(f)) => {
                fail(req, f);
                return Ok(());
            }
            Ok(Ok(end)) => Some(end),
        },
    };
    let params = PollParams {
        offset: r.offset,
        min_bytes: r.min_bytes as usize,
        max_bytes: r.max_bytes as usize,
        deadline: Instant::now() + Duration::from_millis(u64::from(r.max_wait_ms)),
    };
    let core = core.clone();
    monoio::spawn(async move {
        if let Some(end) = commit_end
            && commit_durable(&core, end).await.is_err()
        {
            req.close();
            return;
        }
        let mut frame = Vec::new();
        match long_poll(&core, &topic, params, &mut frame).await {
            Err(Failed) => {
                core.buffers.put(frame);
                req.close();
            }
            Ok(Err(f)) => {
                core.buffers.put(frame);
                let result = Err(f.wire(&core));
                req.respond(|out| write_response(out, &ok(id), &FetchResponse { result }));
            }
            Ok(Ok(())) => {
                if frame.is_empty() {
                    frame = core.buffers.take();
                    frame.resize(FETCH_RESPONSE_HEAD_LEN, 0);
                }
                let data = &frame[FETCH_RESPONSE_HEAD_LEN..];
                let s = &topic.stats;
                add(&s.fetch_bytes, data.len() as u64);
                let mut pos = 0;
                while let Ok(h) = BatchHeader::read(&data[pos..]) {
                    add(&s.fetch_batches, 1);
                    add(&s.fetch_records, u64::from(h.record_count));
                    pos += h.total_len();
                    if pos >= data.len() {
                        break;
                    }
                }
                let head =
                    fetch_response_head(id, topic.log_start(), topic.visible_end(), data.len());
                frame[..FETCH_RESPONSE_HEAD_LEN].copy_from_slice(&head);
                req.respond_frame(frame);
            }
        }
    });
    Ok(())
}

struct PollParams {
    offset: u64,
    min_bytes: usize,
    max_bytes: usize,
    deadline: Instant,
}

async fn long_poll(
    core: &Core,
    topic: &Topic,
    p: PollParams,
    out: &mut Vec<u8>,
) -> Result<Result<(), Fail>, Failed> {
    let at = FETCH_RESPONSE_HEAD_LEN;
    loop {
        let changed = topic.changed.wait();
        topic.check()?;
        let (start, end) = (topic.log_start(), topic.visible_end());
        if p.offset < start || p.offset > end {
            return Ok(Err(Fail::OutOfRange(start)));
        }
        if p.offset < end {
            if out.capacity() == 0 {
                *out = core.buffers.take();
            }
            out.clear();
            out.resize(at, 0);
            match topic.read_into(p.offset, p.max_bytes, out).await {
                Ok(()) => {}
                Err(StorageError::OffsetOutOfRange { log_start, .. }) => {
                    return Ok(Err(Fail::OutOfRange(log_start)));
                }
                Err(StorageError::CorruptData { segment, position }) => {
                    warning!(
                        "topic {}: corrupt data in segment {segment} at byte {position}",
                        topic.name
                    );
                    return Ok(Err(Fail::CorruptData));
                }
                Err(e) => {
                    warning!("topic {}: read failed: {e}", topic.name);
                    return Err(Failed);
                }
            }
        }
        let read = out.len().saturating_sub(at);
        let enough = read > 0 && read >= p.min_bytes;
        if enough || p.min_bytes == 0 || core.shutting_down.get() || Instant::now() >= p.deadline {
            return Ok(Ok(()));
        }
        race(CancelSafe(changed), CancelSafe(sleep_until(p.deadline))).await;
    }
}

fn list_offsets(core: &Core, req: InFlight, id: u32, body: &[u8]) -> Result<(), Close> {
    let r = ListOffsetsRequest::decode(body).map_err(|_| Close)?;
    let topics = r
        .topics
        .iter()
        .map(|&name| TopicOffsets {
            topic: name,
            range: owned(core, name)
                .map(|t| OffsetRange {
                    log_start: t.log_start(),
                    end: t.visible_end(),
                    committed: if r.consumer.is_empty() {
                        None
                    } else {
                        core.offsets.committed(name, r.consumer)
                    },
                })
                .map_err(|f| f.wire(core)),
        })
        .collect();
    req.respond(|out| write_response(out, &ok(id), &ListOffsetsResponse { topics }));
    Ok(())
}

fn stats(core: &Core, req: InFlight, id: u32) -> Result<(), Close> {
    let mut counters: Vec<(&'static str, String, u64)> = Vec::new();
    let mut histograms = Vec::new();
    for t in core.owned.iter().chain([&core.offsets.log]) {
        for (name, value) in t.stats.counters() {
            counters.push((name, t.name.to_string(), value));
        }
        histograms.push((t.name.to_string(), &t.stats.fsync_latency_us));
    }
    let consumers = core.offsets.all();
    for (topic, consumer, offset) in consumers {
        let label = format!("{topic}/{consumer}");
        if let Some(Route::Owned(t)) = core.route(&topic) {
            counters.push((
                "consumer_lag",
                label.clone(),
                t.visible_end().saturating_sub(offset),
            ));
        }
        counters.push(("consumer_committed_offset", label, offset));
    }
    let p = core.pool.stats();
    let pool = [
        ("pool_chunk_bytes", p.chunk_bytes as u64),
        ("pool_staging_chunks", p.staging_chunks as u64),
        ("pool_staging_used", p.staging_used as u64),
        ("pool_cache_chunks", p.cache_chunks as u64),
        ("pool_cache_tail", p.cache_tail as u64),
        ("pool_cache_catch_up", p.cache_catch_up as u64),
        ("pool_cache_hits", p.hits),
        ("pool_cache_misses", p.misses),
        ("pool_staging_full", p.staging_full),
        ("backpressure_waits", core.stats.backpressure_waits.get()),
        ("connections", core.stats.connections.get()),
    ];
    for (name, value) in pool {
        counters.push((name, String::new(), value));
    }
    let msg = varve_proto::protocol::StatsResponse {
        core: core.index,
        counters: counters
            .iter()
            .map(|(name, label, value)| Counter {
                name,
                label,
                value: *value,
            })
            .collect(),
        histograms: histograms
            .iter()
            .map(|(label, h)| Histogram {
                name: "fsync_latency_us",
                label,
                sum: h.sum(),
                buckets: h
                    .buckets()
                    .map(|(upper_bound, count)| varve_proto::protocol::Bucket {
                        upper_bound,
                        count,
                    })
                    .collect(),
            })
            .collect(),
    };
    req.respond(|out| write_response(out, &ok(id), &msg));
    Ok(())
}
