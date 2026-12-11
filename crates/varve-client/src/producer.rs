use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use varve_proto::batch::{Batch, BatchBuilder};
use varve_proto::compression::Compression;

use crate::client::Client;
use crate::error::Error;
use crate::util::{Notify, TopicMap, join_all, now_micros};

#[derive(Debug, Clone, Copy)]
pub struct ProducerConfig {
    /// Longest time a record waits for its batch to fill. Default 5 ms.
    pub linger: Duration,
    /// A batch is sent once it reaches this size (before compression).
    /// Keep it at or below the server's `max_batch_bytes`. Default 1 MiB.
    pub max_batch_bytes: usize,
    /// Codec for sealed batches. LZ4 is kept only when it saves at least
    /// an eighth of the batch, and a topic whose batches don't skips the
    /// attempt for a while (ADR 0006). Default LZ4.
    pub compression: Compression,
    /// [`Producer::send`] waits while this many bytes of sealed batches
    /// are unacked. Default 32 MiB.
    pub max_buffered_bytes: usize,
    /// Largest `PRODUCE` frame sent: batches sealed together are split
    /// into requests of at most this size. Keep it at or below the
    /// server's `max_request_bytes`, which closes the connection on a
    /// bigger frame. Default 4 MiB, the server's default.
    pub max_request_bytes: usize,
}

impl Default for ProducerConfig {
    fn default() -> Self {
        ProducerConfig {
            linger: Duration::from_millis(5),
            max_batch_bytes: 1 << 20,
            compression: Compression::Lz4,
            max_buffered_bytes: 32 << 20,
            max_request_bytes: 4 << 20,
        }
    }
}

/// A batching producer. Clones share the open batches.
#[derive(Debug, Clone)]
pub struct Producer {
    inner: Rc<Inner>,
}

#[derive(Debug)]
struct Inner {
    client: Client,
    config: ProducerConfig,
    open: RefCell<TopicMap<Open>>,
    buffered: Cell<usize>,
    in_flight: Cell<usize>,
    answered: Notify,
    sealed: RefCell<Vec<Sealed>>,
    scheduled: Cell<bool>,
}

#[derive(Debug)]
struct Sealed {
    topic: String,
    bytes: Vec<u8>,
    outcome: Rc<Outcome>,
}

#[derive(Debug)]
struct Open {
    builder: BatchBuilder,
    outcome: Rc<Outcome>,
    generation: u64,
    lz4: Lz4Backoff,
}

impl Open {
    fn new(generation: u64, lz4: Lz4Backoff) -> Open {
        Open {
            builder: BatchBuilder::new(),
            outcome: Rc::default(),
            generation,
            lz4,
        }
    }
}

const MAX_LZ4_SKIP: u32 = 64;

#[derive(Debug, Clone, Copy, Default)]
struct Lz4Backoff {
    skip: u32,
    next_skip: u32,
}

impl Lz4Backoff {
    fn codec(&mut self, configured: Compression) -> Compression {
        if configured == Compression::None {
            return Compression::None;
        }
        if self.skip > 0 {
            self.skip -= 1;
            return Compression::None;
        }
        configured
    }

    fn attempted(&mut self, kept: bool) {
        if kept {
            self.next_skip = 0;
        } else {
            self.skip = self.next_skip.max(1);
            self.next_skip = (self.skip * 2).min(MAX_LZ4_SKIP);
        }
    }
}

#[derive(Debug, Default)]
struct Outcome {
    result: RefCell<Option<Result<u64, Error>>>,
    wakers: RefCell<Vec<Waker>>,
}

impl Outcome {
    fn set(&self, r: Result<u64, Error>) {
        *self.result.borrow_mut() = Some(r);
        for w in self.wakers.take() {
            w.wake();
        }
    }
}

/// Resolves to a record's offset once its batch is acked (ADR 0008), or to
/// the batch's error.
#[derive(Debug)]
pub struct Delivery {
    outcome: Rc<Outcome>,
    index: u32,
}

impl Future for Delivery {
    type Output = Result<u64, Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(r) = &*self.outcome.result.borrow() {
            return Poll::Ready(r.clone().map(|base| base + u64::from(self.index)));
        }
        let mut w = self.outcome.wakers.borrow_mut();
        if !w.iter().any(|w| w.will_wake(cx.waker())) {
            w.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

const REQUEST_OVERHEAD: usize = 64;

const ENTRY_OVERHEAD: usize = 6;

impl Client {
    pub fn producer(&self, config: ProducerConfig) -> Producer {
        Producer {
            inner: Rc::new(Inner {
                client: self.clone(),
                config,
                open: RefCell::new(TopicMap::default()),
                buffered: Cell::new(0),
                in_flight: Cell::new(0),
                answered: Notify::default(),
                sealed: RefCell::new(Vec::new()),
                scheduled: Cell::new(false),
            }),
        }
    }
}

impl Producer {
    /// Adds a record to `topic`'s open batch, stamped with the current
    /// time. Fails at once for an unknown topic; waits while
    /// `max_buffered_bytes` are unacked. Await the [`Delivery`] for the
    /// record's offset.
    pub async fn send(
        &self,
        topic: &str,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
    ) -> Result<Delivery, Error> {
        let inner = &self.inner;
        loop {
            let answered = inner.answered.wait();
            if inner.buffered.get() < inner.config.max_buffered_bytes {
                break;
            }
            answered.await;
        }
        inner.client.route(topic).await?;

        let size = BatchBuilder::max_record_len(key, value);
        let max = inner.config.max_batch_bytes;
        let mut open = inner.open.borrow_mut();
        if !open.contains_key(topic) {
            open.insert(topic.to_string(), Open::new(0, Lz4Backoff::default()));
        }
        let batch = open.get_mut(topic).expect("inserted above");
        if !batch.builder.is_empty() && batch.builder.uncompressed_len() + size > max {
            inner.seal(topic, batch);
        }
        batch.builder.push(now_micros(), key, value);
        let delivery = Delivery {
            outcome: batch.outcome.clone(),
            index: batch.builder.record_count() - 1,
        };
        if batch.builder.record_count() == 1 {
            self.linger(topic, batch.generation);
        }
        if batch.builder.uncompressed_len() >= max {
            inner.seal(topic, batch);
        }
        Ok(delivery)
    }

    /// Seals every open batch, sends them, and waits until every batch
    /// sent so far is answered. Errors are reported by the deliveries.
    pub async fn flush(&self) {
        let inner = &self.inner;
        {
            let mut open = inner.open.borrow_mut();
            for (topic, batch) in open.iter_mut() {
                if !batch.builder.is_empty() {
                    inner.seal(topic, batch);
                }
            }
        }
        loop {
            let answered = inner.answered.wait();
            if inner.in_flight.get() == 0 {
                return;
            }
            answered.await;
        }
    }

    fn linger(&self, topic: &str, generation: u64) {
        let inner = self.inner.clone();
        let topic = topic.to_string();
        monoio::spawn(async move {
            monoio::time::sleep(inner.config.linger).await;
            let mut open = inner.open.borrow_mut();
            if let Some(batch) = open.get_mut(&topic)
                && batch.generation == generation
                && !batch.builder.is_empty()
            {
                inner.seal(&topic, batch);
            }
        });
    }
}

impl Inner {
    fn seal(self: &Rc<Self>, topic: &str, batch: &mut Open) {
        let codec = batch.lz4.codec(self.config.compression);
        let sealed = std::mem::replace(batch, Open::new(batch.generation + 1, batch.lz4));
        let bytes = sealed.builder.finish(codec);
        if codec == Compression::Lz4 {
            let kept = Batch::parse_trusted(&bytes).map(|b| b.compression());
            batch.lz4.attempted(kept == Ok(Compression::Lz4));
        }
        self.buffered.set(self.buffered.get() + bytes.len());
        self.in_flight.set(self.in_flight.get() + 1);
        self.sealed.borrow_mut().push(Sealed {
            topic: topic.to_string(),
            bytes,
            outcome: sealed.outcome,
        });
        if !self.scheduled.replace(true) {
            // Spawned tasks first run in spawn order, and each sends what
            // was queued before it, so a topic's batches leave in order.
            monoio::spawn(self.clone().send_sealed());
        }
    }

    async fn send_sealed(self: Rc<Self>) {
        self.scheduled.set(false);
        let sealed = self.sealed.take();
        let mut requests: Vec<Vec<(&str, &[u8])>> = Vec::new();
        let mut size = usize::MAX;
        for s in &sealed {
            let entry = s.topic.len() + s.bytes.len() + ENTRY_OVERHEAD;
            if size.saturating_add(entry) > self.config.max_request_bytes {
                requests.push(Vec::new());
                size = REQUEST_OVERHEAD;
            }
            size += entry;
            requests
                .last_mut()
                .expect("pushed above")
                .push((s.topic.as_str(), s.bytes.as_slice()));
        }
        let sends = requests.iter().map(|r| self.client.produce(r)).collect();
        let results = join_all(sends).await.into_iter().flatten();
        for (s, r) in sealed.iter().zip(results) {
            s.outcome.set(r);
            self.buffered.set(self.buffered.get() - s.bytes.len());
            self.in_flight.set(self.in_flight.get() - 1);
        }
        self.answered.notify();
    }
}
