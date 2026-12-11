use std::future::{Future, poll_fn};
use std::ops::Range;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use varve_proto::batch::{Batch, batches};
use varve_proto::record::Record;

use crate::client::{Client, ConsumerClaim, FetchOptions};
use crate::error::Error;

/// The answer to one `FETCH`: whole batches, as stored, with no copy of
/// the records.
#[derive(Debug, Clone)]
pub struct Fetched {
    body: Vec<u8>,
    batches: Range<usize>,
    log_start: u64,
    end_offset: u64,
    from: u64,
    next: u64,
}

/// A record with owned key and value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedRecord {
    pub offset: u64,
    /// Event time, µs since the Unix epoch.
    pub timestamp: i64,
    /// Key; `None` is a null key.
    pub key: Option<Vec<u8>>,
    /// Value; `None` is a null value.
    pub value: Option<Vec<u8>>,
}

impl Fetched {
    pub(crate) fn new(
        body: Vec<u8>,
        batches_at: Range<usize>,
        log_start: u64,
        end_offset: u64,
        from: u64,
    ) -> Result<Fetched, Error> {
        let mut next = from;
        for b in batches(&body[batches_at.clone()]) {
            next = next.max(b?.next_offset());
        }
        Ok(Fetched {
            body,
            batches: batches_at,
            log_start,
            end_offset,
            from,
            next,
        })
    }

    /// The topic's first readable offset when the server answered.
    pub fn log_start(&self) -> u64 {
        self.log_start
    }

    /// The topic's readable end when the server answered.
    pub fn end_offset(&self) -> u64 {
        self.end_offset
    }

    /// Where the next fetch should start: just past the last batch, or the
    /// requested offset if nothing came back.
    pub fn next_offset(&self) -> u64 {
        self.next
    }

    /// Whether no batch came back (`max_wait` expired).
    pub fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }

    /// The batches, as stored. The first may start before the requested
    /// offset.
    pub fn batches(&self) -> impl Iterator<Item = Batch<'_>> {
        let mut rest = &self.body[self.batches.clone()];
        std::iter::from_fn(move || {
            let b = Batch::parse_trusted(rest).ok()?;
            rest = &rest[b.len()..];
            Some(b)
        })
    }

    /// Calls `f` for each record from the requested offset on, in offset
    /// order. Control batches are skipped.
    ///
    /// Keys and values borrow from the response, so this allocates nothing
    /// per record (an LZ4 batch is decompressed into one buffer first), and
    /// each record is decoded once. Prefer it to [`Fetched::records`] on a
    /// hot path.
    ///
    /// Records are checked as they are read
    /// ([`Batch::for_each_record`]): if a batch's records section is
    /// malformed (its CRC was fine, so the producer wrote it so), `f` has
    /// seen the records before the bad one when the error comes back.
    pub fn for_each(&self, mut f: impl FnMut(Record<'_>)) -> Result<(), Error> {
        for b in self.batches().filter(|b| !b.is_control()) {
            b.for_each_record(|r| {
                if r.offset >= self.from {
                    f(r);
                }
            })?;
        }
        Ok(())
    }

    /// The records from the requested offset on, copied out: two
    /// allocations per record. [`Fetched::for_each`] borrows instead. All
    /// or nothing: a malformed batch fails the whole call.
    pub fn records(&self) -> Result<Vec<OwnedRecord>, Error> {
        let mut out = Vec::new();
        self.for_each(|r| {
            out.push(OwnedRecord {
                offset: r.offset,
                timestamp: r.timestamp,
                key: r.key.map(<[u8]>::to_vec),
                value: r.value.map(<[u8]>::to_vec),
            });
        })?;
        Ok(out)
    }
}

/// Where a consumer with no committed offset starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Reset {
    /// At the log start.
    #[default]
    Earliest,
    /// At the log end: only new records.
    Latest,
}

#[derive(Debug, Clone, Copy)]
pub struct ConsumerConfig {
    /// A poll answers once this many bytes are available. Default 1.
    pub min_bytes: u32,
    /// Soft size limit of one poll. Default 1 MiB.
    pub max_bytes: u32,
    /// Longest wait of one poll. Default 500 ms.
    pub max_wait: Duration,
    /// Where to start without a committed offset. Default
    /// [`Reset::Earliest`].
    pub reset: Reset,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        ConsumerConfig {
            min_bytes: 1,
            max_bytes: 1 << 20,
            max_wait: Duration::from_millis(500),
            reset: Reset::Earliest,
        }
    }
}

/// A named consumer of one topic (ADR 0011). It holds the name's lease
/// while it polls, and commits only when told to.
///
/// Leases belong to connections, and clones of a [`Client`] share them, so
/// the client enforces one session per name itself: while a consumer is
/// alive, another for the same topic and name on the same client (or a
/// clone) fails with `CONSUMER_BUSY`. Dropping it frees the name.
///
/// While it catches up (a poll came back short of the topic's end), the
/// next `FETCH` is sent as the poll returns, so the server reads it while
/// the caller handles this one. See [`Consumer::poll`].
#[derive(Debug)]
pub struct Consumer {
    fetcher: Fetcher,
    _claim: ConsumerClaim,
}

impl Client {
    /// A consumer of `topic` named `name`, resuming at its committed offset
    /// (`LIST_OFFSETS`), or per `config.reset` if it never committed.
    ///
    /// Fails with `Error::Server(CONSUMER_BUSY)` while this client or a
    /// clone has a live consumer of the same topic and name, as a second
    /// session would get from the server (ADR 0011).
    pub async fn consumer(
        &self,
        topic: &str,
        name: &str,
        config: ConsumerConfig,
    ) -> Result<Consumer, Error> {
        let claim = self.claim_consumer(topic, name)?;
        let o = self
            .list_offsets(name, &[topic])
            .await
            .pop()
            .expect("one topic asked")?;
        let position = match (o.committed, config.reset) {
            (Some(c), _) => c,
            (None, Reset::Earliest) => o.log_start,
            (None, Reset::Latest) => o.end,
        };
        Ok(Consumer {
            fetcher: Fetcher::new(self, topic, name, config, position),
            _claim: claim,
        })
    }

    /// An anonymous reader of `topic` from `offset`: the empty consumer
    /// name, so no lease and no commits, and any number may read a topic
    /// at once (ADR 0011). It long-polls and keeps a fetch in flight while
    /// catching up, as a [`Consumer`] does. `config.reset` doesn't apply.
    pub fn reader(&self, topic: &str, offset: u64, config: ConsumerConfig) -> Reader {
        Reader {
            fetcher: Fetcher::new(self, topic, "", config, offset),
        }
    }
}

impl Consumer {
    /// The offset the next poll starts from.
    pub fn position(&self) -> u64 {
        self.fetcher.position
    }

    /// Moves the next poll to `offset`, e.g. to the log start after
    /// [`Error::OffsetOutOfRange`]. A fetch already in flight from
    /// elsewhere is dropped.
    pub fn seek(&mut self, offset: u64) {
        self.fetcher.seek(offset);
    }

    /// Stages a commit: every offset below `offset` is processed. It rides
    /// on the next poll, so steady-state consumption takes one round trip.
    pub fn commit(&mut self, offset: u64) {
        self.fetcher.stage(offset);
    }

    /// The commit waiting for the next poll, if any.
    pub fn staged_commit(&self) -> Option<u64> {
        self.fetcher.staged
    }

    /// Sends the staged commit now, as a standalone `COMMIT` (e.g. before
    /// shutting down). Does nothing if none is staged.
    pub async fn commit_now(&mut self) -> Result<(), Error> {
        self.fetcher.commit_staged().await?;
        self.fetcher.staged = None;
        Ok(())
    }

    /// Long-polls from the current position, carrying the staged commit,
    /// and moves past what came back. When this returns `Ok`, the staged
    /// commit is applied, as durable as the mode makes it (ADR 0008).
    ///
    /// A failed poll moves nothing, and the staged commit stays for the
    /// next poll, except after [`Error::OffsetOutOfRange`]. The server
    /// applies a commit before fetching, and a rejected commit stops the
    /// request. So on that error the commit was either applied already, or
    /// invalid (above the readable end) and would fail forever. Either way
    /// it is dropped (ADR 0011).
    ///
    /// When the answer stops short of the topic's end, the next fetch
    /// leaves before this returns, without a commit, and the next poll
    /// takes its answer. A commit staged by then goes as a standalone
    /// `COMMIT` that this next poll sends and waits for along with the
    /// answer. Once caught up, commits ride on fetches again. Cancelling a
    /// poll (dropping its future) loses nothing.
    pub async fn poll(&mut self) -> Result<Fetched, Error> {
        self.fetcher.poll().await
    }
}

/// An anonymous reader of one topic, from [`Client::reader`].
#[derive(Debug)]
pub struct Reader {
    fetcher: Fetcher,
}

impl Reader {
    /// The offset the next poll starts from.
    pub fn position(&self) -> u64 {
        self.fetcher.position
    }

    /// Moves the next poll to `offset`, e.g. to the log start after
    /// [`Error::OffsetOutOfRange`]. A fetch already in flight from
    /// elsewhere is dropped.
    pub fn seek(&mut self, offset: u64) {
        self.fetcher.seek(offset);
    }

    /// Long-polls from the current position and moves past what came
    /// back. A failed poll keeps the position. As with
    /// [`Consumer::poll`], the next fetch leaves before this returns when
    /// the answer stops short of the topic's end, and cancelling a poll
    /// loses nothing.
    pub async fn poll(&mut self) -> Result<Fetched, Error> {
        self.fetcher.poll().await
    }
}

type FetchFuture = Pin<Box<dyn Future<Output = Result<Fetched, Error>>>>;

struct Fetcher {
    client: Client,
    topic: Rc<str>,
    name: Rc<str>,
    config: ConsumerConfig,
    position: u64,
    staged: Option<u64>,
    in_flight: Option<InFlight>,
}

impl std::fmt::Debug for Fetcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fetcher")
            .field("topic", &self.topic)
            .field("name", &self.name)
            .field("position", &self.position)
            .field("staged", &self.staged)
            .field("in_flight", &self.in_flight.is_some())
            .finish_non_exhaustive()
    }
}

struct InFlight {
    fetch: Option<FetchFuture>,
    answer: Option<Result<Fetched, Error>>,
}

impl InFlight {
    fn poll_fetch(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.answer.is_some() {
            return Poll::Ready(());
        }
        let fetch = self.fetch.as_mut().expect("no answer yet");
        let Poll::Ready(r) = fetch.as_mut().poll(cx) else {
            return Poll::Pending;
        };
        self.fetch = None;
        self.answer = Some(r);
        Poll::Ready(())
    }
}

impl Fetcher {
    fn new(client: &Client, topic: &str, name: &str, config: ConsumerConfig, at: u64) -> Self {
        Fetcher {
            client: client.clone(),
            topic: topic.into(),
            name: name.into(),
            config,
            position: at,
            staged: None,
            in_flight: None,
        }
    }

    fn stage(&mut self, offset: u64) {
        self.staged = Some(offset);
    }

    async fn commit_staged(&self) -> Result<(), Error> {
        commit_standalone(&self.client, &self.topic, &self.name, self.staged).await
    }

    fn seek(&mut self, offset: u64) {
        if offset != self.position {
            self.in_flight = None;
        }
        self.position = offset;
    }

    fn fetch(&self, commit: Option<u64>) -> FetchFuture {
        let (client, topic, name) = (self.client.clone(), self.topic.clone(), self.name.clone());
        let (config, offset) = (self.config, self.position);
        Box::pin(async move {
            client
                .fetch(&FetchOptions {
                    topic: &topic,
                    consumer: &name,
                    offset,
                    min_bytes: config.min_bytes,
                    max_bytes: config.max_bytes,
                    max_wait: config.max_wait,
                    commit,
                })
                .await
        })
    }

    async fn send_ahead(&mut self) {
        let mut i = InFlight {
            fetch: Some(self.fetch(None)),
            answer: None,
        };
        poll_fn(|cx| {
            let _ = i.poll_fetch(cx);
            Poll::Ready(())
        })
        .await;
        self.in_flight = Some(i);
    }

    async fn poll(&mut self) -> Result<Fetched, Error> {
        let r = match &mut self.in_flight {
            None => self.fetch(self.staged).await,
            Some(i) => {
                let (client, topic, name) = (&self.client, &self.topic, &self.name);
                let mut commit = pin!(commit_standalone(client, topic, name, self.staged));
                let mut committed = None;
                poll_fn(|cx| {
                    if committed.is_none()
                        && let Poll::Ready(r) = commit.as_mut().poll(cx)
                    {
                        committed = Some(r);
                    }
                    match (i.poll_fetch(cx), &committed) {
                        (Poll::Ready(()), Some(_)) => Poll::Ready(()),
                        _ => Poll::Pending,
                    }
                })
                .await;
                match committed.expect("polled to the end") {
                    Err(e) => {
                        if let Some(Err(_)) = &i.answer {
                            self.in_flight = None;
                        }
                        Err(e)
                    }
                    Ok(()) => {
                        let i = self.in_flight.take().expect("matched above");
                        i.answer.expect("polled to the end")
                    }
                }
            }
        };
        match &r {
            Err(Error::OffsetOutOfRange { .. }) => self.staged = None,
            Err(_) => {}
            Ok(f) => {
                self.staged = None;
                self.position = f.next_offset();
                if !f.is_empty() && f.next_offset() < f.end_offset() {
                    self.send_ahead().await;
                }
            }
        }
        r
    }
}

async fn commit_standalone(
    client: &Client,
    topic: &str,
    name: &str,
    offset: Option<u64>,
) -> Result<(), Error> {
    match offset {
        Some(offset) => client.commit(topic, name, offset).await,
        None => Ok(()),
    }
}
