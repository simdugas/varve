use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::rc::Rc;
use std::time::Duration;

use varve_proto::error::ErrorCode;
use varve_proto::protocol::{
    CommitRequest, CommitResponse, FetchRequest, FetchResponse, ListOffsetsRequest,
    ListOffsetsResponse, MetadataRequest, MetadataResponse, ProduceEntry, ProduceRequest,
    ProduceResponse, Request, StatsRequest, StatsResponse, TopicError,
};

use crate::conn::{Address, Conn, Response, Tasks};
use crate::consumer::Fetched;
use crate::error::Error;
use crate::routing::{CoreInfo, Routing, Transport};
use crate::util::{Notify, join_all, within};

/// How to reach a server.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Addresses to ask for `METADATA`, tried in order. Any core will do.
    /// The client then connects to every core it needs over the same
    /// transport (TCP or Unix sockets).
    pub bootstrap: Vec<Address>,
    /// Largest response frame accepted. Default 64 MiB.
    pub max_response_bytes: u32,
    /// How many times a request is retried after `NOT_OWNER`, a
    /// disconnect or a timeout. Requests cut off by a disconnect or a
    /// timeout are resent on a new connection, `PRODUCE` included, so a
    /// batch may be stored twice (at-least-once, ADR 0010); `0` gives
    /// at-most-once. Default 3.
    pub retries: u32,
    /// Longest time to open a connection: connect plus `HANDSHAKE`.
    /// Running out counts as a failed attempt (see `retries`), and the
    /// last one gives [`Error::Timeout`]. Unlike a refused connection, it
    /// doesn't make the client reload `METADATA` (a silent address is
    /// more likely a stalled server than one restarted on other ports).
    /// Default 5 s.
    pub connect_timeout: Duration,
    /// Longest wait for an answer, on top of a long-poll `FETCH`'s
    /// `max_wait`. Running out means the server stopped answering: the
    /// connection is closed, everything waiting on it is resent on a new
    /// one in its original order (see `retries`), and the last attempt
    /// gives [`Error::Timeout`]. It must exceed the time the server may
    /// take to make a batch durable (ADR 0008). Default 30 s. A limit
    /// over a year (e.g. `Duration::MAX`) means none, here and for
    /// `connect_timeout`.
    pub request_timeout: Duration,
}

impl ClientConfig {
    /// Defaults, bootstrapping from `address`.
    pub fn new(address: impl Into<Address>) -> Self {
        ClientConfig {
            bootstrap: vec![address.into()],
            max_response_bytes: 64 << 20,
            retries: 3,
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(30),
        }
    }
}

/// Cores and topic owners, as `METADATA` reports them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Metadata {
    /// Every core, by index.
    pub cores: Vec<CoreInfo>,
    /// Every configured topic and its owning core, in config order.
    pub topics: Vec<(String, u16)>,
}

/// A topic's offsets for one consumer (`LIST_OFFSETS`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Offsets {
    /// First readable offset.
    pub log_start: u64,
    /// Next offset to be written (only fsynced data in durable modes).
    pub end: u64,
    /// The consumer's committed offset, if it ever committed.
    pub committed: Option<u64>,
}

/// One `FETCH` (ADR 0010): a long poll from `offset`.
#[derive(Debug, Clone, Copy)]
pub struct FetchOptions<'a> {
    pub topic: &'a str,
    /// Consumer name; it takes the lease (ADR 0011).
    pub consumer: &'a str,
    /// First offset wanted.
    pub offset: u64,
    /// Answer once this many bytes are available. Default 1.
    pub min_bytes: u32,
    /// Soft limit on the answer: at least one whole batch always comes
    /// back. Default 1 MiB.
    pub max_bytes: u32,
    /// Longest wait for `min_bytes`. Default 0.
    pub max_wait: Duration,
    /// A commit applied before fetching (piggybacked, ADR 0011).
    pub commit: Option<u64>,
}

impl<'a> FetchOptions<'a> {
    /// Defaults for a fetch of `topic` by `consumer` from `offset`.
    pub fn new(topic: &'a str, consumer: &'a str, offset: u64) -> Self {
        FetchOptions {
            topic,
            consumer,
            offset,
            min_bytes: 1,
            max_bytes: 1 << 20,
            max_wait: Duration::ZERO,
            commit: None,
        }
    }
}

/// One core's metrics (`STATS`, ADR 0013).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stats {
    pub core: u16,
    /// `(name, label, value)`.
    pub counters: Vec<(String, String, u64)>,
    pub histograms: Vec<HistogramStats>,
}

/// A histogram from [`Stats`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistogramStats {
    pub name: String,
    /// Label, e.g. the topic.
    pub label: String,
    /// Sum of the observed values.
    pub sum: u64,
    /// `(upper_bound, count)` per bucket.
    pub buckets: Vec<(u64, u64)>,
}

impl Stats {
    /// The value of counter `name{label}`.
    pub fn counter(&self, name: &str, label: &str) -> Option<u64> {
        self.counters
            .iter()
            .find(|(n, l, _)| n == name && l == label)
            .map(|c| c.2)
    }
}

/// A shard-aware client. It keeps one pipelined connection per core it
/// talks to, learns topic owners with `METADATA`, follows `NOT_OWNER`, and
/// reconnects after a disconnect.
///
/// It runs on a monoio runtime with the timer enabled and isn't `Send`
/// (ADR 0003). Clones share connections and routing.
#[derive(Debug, Clone)]
pub struct Client {
    inner: Rc<Inner>,
}

#[derive(Debug)]
struct Inner {
    config: ClientConfig,
    transport: Transport,
    routing: RefCell<Routing>,
    conns: RefCell<Vec<ConnState>>,
    tasks: Rc<Tasks>,
    consumers: RefCell<HashSet<ConsumerId>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ConsumerId {
    topic: String,
    name: String,
}

#[derive(Debug)]
pub(crate) struct ConsumerClaim {
    client: Client,
    id: ConsumerId,
}

impl Drop for ConsumerClaim {
    fn drop(&mut self) {
        self.client.inner.consumers.borrow_mut().remove(&self.id);
    }
}

#[derive(Debug, Clone, Default)]
enum ConnState {
    #[default]
    Empty,
    Connecting(Rc<Notify>),
    Ready(Rc<Conn>),
}

impl Drop for Inner {
    fn drop(&mut self) {
        for s in self.conns.borrow().iter() {
            if let ConnState::Ready(c) = s {
                c.close();
            }
        }
    }
}

struct Connecting<'a> {
    conns: &'a RefCell<Vec<ConnState>>,
    i: usize,
    conn: Option<Rc<Conn>>,
}

impl Drop for Connecting<'_> {
    fn drop(&mut self) {
        let new = self.conn.take().map_or(ConnState::Empty, ConnState::Ready);
        let old = std::mem::replace(&mut self.conns.borrow_mut()[self.i], new);
        if let ConnState::Connecting(n) = old {
            n.notify();
        }
    }
}

impl Client {
    /// Connects to a bootstrap address and loads the metadata.
    pub async fn connect(config: ClientConfig) -> Result<Client, Error> {
        let transport = Transport::of(config.bootstrap.first().ok_or_else(|| {
            Error::from(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "no bootstrap address",
            ))
        })?);
        let client = Client {
            inner: Rc::new(Inner {
                config,
                transport,
                routing: RefCell::new(Routing::default()),
                conns: RefCell::new(Vec::new()),
                tasks: Rc::default(),
                consumers: RefCell::new(HashSet::new()),
            }),
        };
        client.refresh().await?;
        Ok(client)
    }

    /// Closes the client's connections once the requests queued on them
    /// are written, and waits until they are closed. Answers still due
    /// are dropped. Clones share the connections, so they lose them too;
    /// one that sends a request afterwards opens new ones.
    ///
    /// Dropping the last clone closes the connections too, but only if the
    /// runtime keeps running for a moment after. Close a client before its
    /// runtime ends: monoio frees no task still waiting on I/O when its
    /// runtime is dropped, so the client's sockets, both ends of them in
    /// the server, and the runtime's io_uring would stay open until the
    /// process exits.
    pub async fn close(&self) {
        loop {
            for s in self.inner.conns.borrow_mut().iter_mut() {
                if let ConnState::Ready(c) = s {
                    c.close();
                    *s = ConnState::Empty;
                }
            }
            if within(Duration::from_millis(10), self.inner.tasks.ended())
                .await
                .is_some()
            {
                return;
            }
        }
    }

    /// Asks the server for fresh metadata and updates the topic map.
    pub async fn metadata(&self) -> Result<Metadata, Error> {
        self.refresh().await
    }

    /// The core owning `topic`, as currently known.
    pub fn owner(&self, topic: &str) -> Option<u16> {
        self.inner.routing.borrow().owner(topic)
    }

    async fn refresh(&self) -> Result<Metadata, Error> {
        let mut last = Error::Disconnected;
        let live: Vec<Rc<Conn>> = self
            .inner
            .conns
            .borrow()
            .iter()
            .filter_map(|s| match s {
                ConnState::Ready(c) if !c.is_dead() => Some(c.clone()),
                _ => None,
            })
            .collect();
        for c in live {
            match self.metadata_on(&c).await {
                Ok(m) => return Ok(m),
                Err(e @ Error::Server(_)) => return Err(e),
                Err(e) => last = e,
            }
        }
        for a in self.inner.config.bootstrap.clone() {
            let c = match Conn::open(&a, &self.inner.config, &self.inner.tasks).await {
                Ok(c) => c,
                Err(e) => {
                    last = e;
                    continue;
                }
            };
            let r = self.metadata_on(&c).await;
            self.adopt(c);
            match r {
                Ok(m) => return Ok(m),
                Err(e @ Error::Server(_)) => return Err(e),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    async fn metadata_on(&self, c: &Conn) -> Result<Metadata, Error> {
        let r = c.request(&MetadataRequest { topics: vec![] }).await?;
        let m: MetadataResponse<'_> = r.decode()?;
        self.inner.routing.borrow_mut().update(&m);
        let mut conns = self.inner.conns.borrow_mut();
        if conns.len() < m.cores.len() {
            conns.resize(m.cores.len(), ConnState::Empty);
        }
        let r = self.inner.routing.borrow();
        Ok(Metadata {
            cores: r.cores.clone(),
            topics: m
                .topics
                .iter()
                .filter_map(|t| t.core.ok().map(|c| (t.name.to_string(), c)))
                .collect(),
        })
    }

    fn adopt(&self, c: Rc<Conn>) {
        let core = self.inner.routing.borrow().core_at(c.address());
        let mut conns = self.inner.conns.borrow_mut();
        if let Some(slot) = core.and_then(|core| conns.get_mut(core as usize)) {
            let free = match slot {
                ConnState::Empty => true,
                ConnState::Ready(old) => old.is_dead(),
                ConnState::Connecting(_) => false,
            };
            if free && !c.is_dead() {
                *slot = ConnState::Ready(c);
                return;
            }
        }
        c.close();
    }

    async fn conn(&self, core: u16) -> Result<Rc<Conn>, Error> {
        let i = core as usize;
        loop {
            let busy = {
                let mut conns = self.inner.conns.borrow_mut();
                if conns.len() <= i {
                    conns.resize(i + 1, ConnState::Empty);
                }
                match &conns[i] {
                    ConnState::Ready(c) if !c.is_dead() => return Ok(c.clone()),
                    ConnState::Connecting(n) => Some(n.clone()),
                    _ => {
                        conns[i] = ConnState::Connecting(Rc::new(Notify::default()));
                        None
                    }
                }
            };
            if let Some(n) = busy {
                n.wait().await;
                continue;
            }
            let mut attempt = Connecting {
                conns: &self.inner.conns,
                i,
                conn: None,
            };
            let r = self.open(core).await;
            attempt.conn = r.as_ref().ok().cloned();
            drop(attempt);
            return r;
        }
    }

    async fn open(&self, core: u16) -> Result<Rc<Conn>, Error> {
        let config = &self.inner.config;
        let addr = self
            .inner
            .routing
            .borrow()
            .address(core, self.inner.transport)?;
        let tasks = &self.inner.tasks;
        match Conn::open(&addr, config, tasks).await {
            Err(Error::Io(_) | Error::Disconnected) => {
                self.refresh().await?;
                let again = self
                    .inner
                    .routing
                    .borrow()
                    .address(core, self.inner.transport)?;
                Conn::open(&again, config, tasks).await
            }
            r => r,
        }
    }

    pub(crate) async fn route(&self, topic: &str) -> Result<u16, Error> {
        if let Some(c) = self.owner(topic) {
            return Ok(c);
        }
        self.refresh().await?;
        self.owner(topic)
            .ok_or(Error::Server(ErrorCode::UnknownTopic))
    }

    fn topic_error(&self, topic: &str, e: TopicError<'_>) -> Error {
        match e {
            TopicError::NotOwner(owner) => {
                self.inner.routing.borrow_mut().redirect(topic, &owner);
                Error::Server(ErrorCode::NotOwner)
            }
            TopicError::OffsetOutOfRange { log_start } => Error::OffsetOutOfRange { log_start },
            other => Error::Server(other.code()),
        }
    }

    fn should_retry(&self, e: &Error, attempt: u32) -> bool {
        attempt < self.inner.config.retries
            && matches!(
                e,
                Error::Server(ErrorCode::NotOwner) | Error::Disconnected | Error::Timeout
            )
    }

    async fn retrying<T, F: Future<Output = Result<T, Error>>>(
        &self,
        mut attempt: impl FnMut() -> F,
    ) -> Result<T, Error> {
        let mut tries = 0;
        loop {
            match attempt().await {
                Err(e) if self.should_retry(&e, tries) => tries += 1,
                r => return r,
            }
        }
    }

    async fn on_topic<'r, R: Request<'r>, T>(
        &self,
        topic: &str,
        req: &R,
        wait: Duration,
        read: impl Fn(&Client, Response) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let read = &read;
        self.retrying(|| async move {
            let conn = self.conn(self.route(topic).await?).await?;
            read(self, conn.request_waiting(req, wait).await?)
        })
        .await
    }

    pub(crate) fn claim_consumer(&self, topic: &str, name: &str) -> Result<ConsumerClaim, Error> {
        let id = ConsumerId {
            topic: topic.to_string(),
            name: name.to_string(),
        };
        if !self.inner.consumers.borrow_mut().insert(id.clone()) {
            return Err(Error::Server(ErrorCode::ConsumerBusy));
        }
        Ok(ConsumerClaim {
            client: self.clone(),
            id,
        })
    }

    /// Appends pre-built batches (`varve_proto::batch::BatchBuilder`), each
    /// to its topic, and returns each batch's base offset once its
    /// durability condition holds (ADR 0008). Batches are grouped into one
    /// `PRODUCE` per owning core, and the requests are pipelined.
    ///
    /// Entries that get `NOT_OWNER` are retried on the right core, and
    /// entries cut off by a disconnect are resent on a new connection
    /// (ADR 0010). That is at-least-once: a batch stored just before the
    /// connection broke is stored twice. Resent batches leave in their
    /// original order.
    pub async fn produce(&self, entries: &[(&str, &[u8])]) -> Vec<Result<u64, Error>> {
        let mut results: Vec<Option<Result<u64, Error>>> = vec![None; entries.len()];
        let mut todo: Vec<usize> = (0..entries.len()).collect();
        let mut attempt = 0;
        while !todo.is_empty() {
            let mut groups: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
            for &i in &todo {
                match self.route(entries[i].0).await {
                    Ok(core) => groups.entry(core).or_default().push(i),
                    Err(e) => results[i] = Some(Err(e)),
                }
            }
            let sends = groups
                .into_iter()
                .map(|(core, idx)| async move {
                    let r = self.produce_on(core, entries, &idx).await;
                    (idx, r)
                })
                .collect();
            todo.clear();
            for (idx, r) in join_all(sends).await {
                match r {
                    Ok(rs) => {
                        for (i, r) in idx.into_iter().zip(rs) {
                            match r {
                                Err(e) if self.should_retry(&e, attempt) => todo.push(i),
                                r => results[i] = Some(r),
                            }
                        }
                    }
                    Err(e) if self.should_retry(&e, attempt) => todo.extend(idx),
                    Err(e) => {
                        for i in idx {
                            results[i] = Some(Err(e.clone()));
                        }
                    }
                }
            }
            attempt += 1;
        }
        results
            .into_iter()
            .map(|r| r.expect("every entry has a result"))
            .collect()
    }

    async fn produce_on(
        &self,
        core: u16,
        entries: &[(&str, &[u8])],
        idx: &[usize],
    ) -> Result<Vec<Result<u64, Error>>, Error> {
        let conn = self.conn(core).await?;
        let req = ProduceRequest {
            entries: idx
                .iter()
                .map(|&i| ProduceEntry {
                    topic: entries[i].0,
                    batch: entries[i].1,
                })
                .collect(),
        };
        let r = conn.request(&req).await?;
        let p: ProduceResponse<'_> = r.decode()?;
        if p.results.len() != idx.len() {
            return Err(Error::Protocol(varve_proto::error::DecodeError::Truncated));
        }
        Ok(p.results
            .into_iter()
            .zip(idx)
            .map(|(r, &i)| r.map_err(|e| self.topic_error(entries[i].0, e)))
            .collect())
    }

    /// One `FETCH` (ADR 0010). The answer holds whole batches; the first
    /// may start before `offset`, and [`Fetched`] skips those records.
    pub async fn fetch(&self, opts: &FetchOptions<'_>) -> Result<Fetched, Error> {
        let req = FetchRequest {
            topic: opts.topic,
            consumer: opts.consumer,
            offset: opts.offset,
            min_bytes: opts.min_bytes,
            max_bytes: opts.max_bytes,
            max_wait_ms: opts.max_wait.as_millis().min(u128::from(u32::MAX)) as u32,
            commit: opts.commit,
        };
        self.on_topic(opts.topic, &req, opts.max_wait, |c, r| {
            let f: FetchResponse<'_> = r.decode()?;
            let d = f.result.map_err(|e| c.topic_error(opts.topic, e))?;
            let range = r.range_of(d.batches);
            let (log_start, end) = (d.log_start, d.end_offset);
            Fetched::new(r.into_bytes(), range, log_start, end, opts.offset)
        })
        .await
    }

    /// A standalone commit of `offset` for `consumer` (ADR 0011).
    pub async fn commit(&self, topic: &str, consumer: &str, offset: u64) -> Result<(), Error> {
        let req = CommitRequest {
            topic,
            consumer,
            offset,
        };
        self.on_topic(topic, &req, Duration::ZERO, |c, r| {
            let cr: CommitResponse<'_> = r.decode()?;
            cr.result.map_err(|e| c.topic_error(topic, e))
        })
        .await
    }

    /// Log start, end and `consumer`'s committed offset for each topic.
    pub async fn list_offsets(
        &self,
        consumer: &str,
        topics: &[&str],
    ) -> Vec<Result<Offsets, Error>> {
        let calls = topics
            .iter()
            .map(|&topic| async move {
                let req = ListOffsetsRequest {
                    consumer,
                    topics: vec![topic],
                };
                self.on_topic(topic, &req, Duration::ZERO, |c, r| {
                    let l: ListOffsetsResponse<'_> = r.decode()?;
                    let t = l
                        .topics
                        .first()
                        .ok_or(Error::Protocol(varve_proto::error::DecodeError::Truncated))?;
                    t.range
                        .map(|o| Offsets {
                            log_start: o.log_start,
                            end: o.end,
                            committed: o.committed,
                        })
                        .map_err(|e| c.topic_error(topic, e))
                })
                .await
            })
            .collect();
        join_all(calls).await
    }

    /// The metrics of `core` (ADR 0013).
    pub async fn stats(&self, core: u16) -> Result<Stats, Error> {
        self.retrying(|| async move {
            let r = self.conn(core).await?.request(&StatsRequest {}).await?;
            let s: StatsResponse<'_> = r.decode()?;
            Ok(Stats {
                core: s.core,
                counters: s
                    .counters
                    .iter()
                    .map(|c| (c.name.to_string(), c.label.to_string(), c.value))
                    .collect(),
                histograms: s
                    .histograms
                    .iter()
                    .map(|h| HistogramStats {
                        name: h.name.to_string(),
                        label: h.label.to_string(),
                        sum: h.sum,
                        buckets: h.buckets.iter().map(|b| (b.upper_bound, b.count)).collect(),
                    })
                    .collect(),
            })
        })
        .await
    }
}
