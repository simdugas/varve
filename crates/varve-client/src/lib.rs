//! Shard-aware Rust client for Varve (ADR 0010, ADR 0015).
//!
//! A [`Client`] keeps one pipelined connection per core it talks to,
//! routes each topic to its owning core with `METADATA`, and follows
//! `NOT_OWNER`. On top of it:
//!
//! - [`Producer`] batches records per topic until `linger` or
//!   `max_batch_bytes`, compresses with LZ4 where that pays, and pipelines
//!   `PRODUCE`;
//! - [`Consumer`] long-polls `FETCH` from its committed offset and
//!   piggybacks commits on the next fetch;
//! - [`Reader`] long-polls `FETCH` anonymously, with no lease or commits.
//!
//! A consumer or reader catching up keeps its next fetch in flight while
//! the application handles the current answer.
//!
//! Everything runs on a monoio runtime with the timer enabled, on one
//! thread: nothing here is `Send` (ADR 0003).

mod client;
mod conn;
mod consumer;
mod error;
mod producer;
mod routing;
mod util;

pub use client::{Client, ClientConfig, FetchOptions, HistogramStats, Metadata, Offsets, Stats};
pub use conn::Address;
pub use consumer::{Consumer, ConsumerConfig, Fetched, OwnedRecord, Reader, Reset};
pub use error::Error;
pub use producer::{Delivery, Producer, ProducerConfig};
pub use routing::CoreInfo;
pub use varve_proto::compression::Compression;
