//! Request/response framing, API keys and versions, and message bodies:
//! `HANDSHAKE`, `METADATA`, `PRODUCE`, `FETCH`, `COMMIT`, `LIST_OFFSETS`,
//! `STATS` (ADR 0010).
//!
//! ```text
//! frame:            len u32 | header | body      (len = bytes after itself)
//! request header:   api_key u16 | api_version u16 | correlation_id u32
//! response header:  correlation_id u32 | error_code u16
//! ```
//!
//! All integers are little-endian, like the batch format. Body primitives:
//! strings are `u16` length + UTF-8, byte blobs are `u32` length + bytes,
//! lists are `u32` count + elements, optional `u64` is a `u8` flag (0/1) +
//! value. A per-topic result is `error_code u16` followed by the success
//! value when it is `NONE`, the owner [`Endpoint`] for `NOT_OWNER`, the log
//! start `u64` for `OFFSET_OUT_OF_RANGE`, and nothing otherwise.
//!
//! A response whose header `error_code` is not `NONE` (a request-level
//! error such as `UNSUPPORTED_VERSION` or `SHUTTING_DOWN`) has an empty body.
//!
//! Decoded messages borrow strings and bytes from the frame, so decoding a
//! batch-carrying message copies no payload.

use crate::error::{DecodeError, ErrorCode};

pub const FRAME_LEN_PREFIX: usize = 4;
pub const REQUEST_HEADER_LEN: usize = 8;
pub const RESPONSE_HEADER_LEN: usize = 6;

/// API keys (ADR 0010). The numeric values are part of the wire format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum ApiKey {
    /// Version negotiation; must be the first request on a connection.
    Handshake = 0,
    /// Topic → owning core and endpoints. Any core answers.
    Metadata = 1,
    /// Append one or more batches.
    Produce = 2,
    /// Long-poll read, with optional piggybacked commit.
    Fetch = 3,
    /// Standalone consumer offset commit.
    Commit = 4,
    /// Log start and end per topic.
    ListOffsets = 5,
    /// Metrics of the receiving core (ADR 0013).
    Stats = 6,
}

impl ApiKey {
    /// Maps a wire value to a key; `None` for unknown keys.
    pub fn from_u16(v: u16) -> Option<Self> {
        Some(match v {
            0 => ApiKey::Handshake,
            1 => ApiKey::Metadata,
            2 => ApiKey::Produce,
            3 => ApiKey::Fetch,
            4 => ApiKey::Commit,
            5 => ApiKey::ListOffsets,
            6 => ApiKey::Stats,
            _ => return None,
        })
    }
}

/// Versions of each API implemented by this crate. Every message type below
/// is version 0.
pub const SUPPORTED_VERSIONS: &[ApiVersionRange] = &[
    ApiVersionRange {
        api_key: ApiKey::Handshake as u16,
        min: 0,
        max: 0,
    },
    ApiVersionRange {
        api_key: ApiKey::Metadata as u16,
        min: 0,
        max: 0,
    },
    ApiVersionRange {
        api_key: ApiKey::Produce as u16,
        min: 0,
        max: 0,
    },
    ApiVersionRange {
        api_key: ApiKey::Fetch as u16,
        min: 0,
        max: 0,
    },
    ApiVersionRange {
        api_key: ApiKey::Commit as u16,
        min: 0,
        max: 0,
    },
    ApiVersionRange {
        api_key: ApiKey::ListOffsets as u16,
        min: 0,
        max: 0,
    },
    ApiVersionRange {
        api_key: ApiKey::Stats as u16,
        min: 0,
        max: 0,
    },
];

/// Request header. `api_key` stays raw so that a server can still answer an
/// unknown key with `UNSUPPORTED_VERSION` and the right correlation id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestHeader {
    /// Raw API key; see [`RequestHeader::api`].
    pub api_key: u16,
    /// Version negotiated at handshake.
    pub api_version: u16,
    /// Echoed in the response; matches pipelined responses to requests.
    pub correlation_id: u32,
}

impl RequestHeader {
    /// The API, if the key is known.
    pub fn api(&self) -> Option<ApiKey> {
        ApiKey::from_u16(self.api_key)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResponseHeader {
    /// The request's correlation id.
    pub correlation_id: u32,
    /// Request-level error; per-topic errors live in the body.
    pub error_code: ErrorCode,
}

/// Splits the first frame off a stream buffer. Returns the frame contents
/// (header + body) and the number of bytes consumed, or `None` if more bytes
/// are needed. A declared length above `max_len` is an error, so a receiver
/// can reject a frame before buffering it.
pub fn read_frame(buf: &[u8], max_len: u32) -> Result<Option<(&[u8], usize)>, DecodeError> {
    let Some(prefix) = buf.first_chunk::<FRAME_LEN_PREFIX>() else {
        return Ok(None);
    };
    let len = u32::from_le_bytes(*prefix);
    if len > max_len {
        return Err(DecodeError::FrameTooLarge(len));
    }
    let end = FRAME_LEN_PREFIX + len as usize;
    Ok(buf.get(FRAME_LEN_PREFIX..end).map(|frame| (frame, end)))
}

/// Splits a request frame into its header and body.
pub fn read_request_header(frame: &[u8]) -> Result<(RequestHeader, &[u8]), DecodeError> {
    let mut r = Reader::new(frame);
    let header = RequestHeader {
        api_key: r.get()?,
        api_version: r.get()?,
        correlation_id: r.get()?,
    };
    Ok((header, r.rest()))
}

/// Splits a response frame into its header and body.
pub fn read_response_header(frame: &[u8]) -> Result<(ResponseHeader, &[u8]), DecodeError> {
    let mut r = Reader::new(frame);
    let correlation_id = r.get()?;
    let error_code = ErrorCode::from_u16(r.get()?)?;
    Ok((
        ResponseHeader {
            correlation_id,
            error_code,
        },
        r.rest(),
    ))
}

/// Appends a complete request frame to `out`.
pub fn write_request<'a>(out: &mut Vec<u8>, header: &RequestHeader, body: &impl Message<'a>) {
    write_frame(out, |out| {
        header.api_key.put(out);
        header.api_version.put(out);
        header.correlation_id.put(out);
        body.encode(out);
    });
}

/// Appends a complete response frame to `out`.
pub fn write_response<'a>(out: &mut Vec<u8>, header: &ResponseHeader, body: &impl Message<'a>) {
    write_frame(out, |out| {
        header.correlation_id.put(out);
        (header.error_code as u16).put(out);
        body.encode(out);
    });
}

pub const FETCH_RESPONSE_HEAD_LEN: usize = FRAME_LEN_PREFIX + 4 + 2 + 2 + 8 + 8 + 4;

/// The first bytes of a successful `FETCH` response frame carrying
/// `batches_len` bytes of batches: exactly what [`write_response`] writes
/// for a [`FetchResponse`] with `Ok(FetchData)`, up to the batches
/// themselves, which follow it. So a server can read the batches into a
/// buffer after room for this head and send the frame without copying them.
///
/// # Panics
/// If the frame would exceed 4 GiB.
pub fn fetch_response_head(
    correlation_id: u32,
    log_start: u64,
    end_offset: u64,
    batches_len: usize,
) -> [u8; FETCH_RESPONSE_HEAD_LEN] {
    let frame = u32::try_from(FETCH_RESPONSE_HEAD_LEN - FRAME_LEN_PREFIX + batches_len)
        .expect("frame exceeds 4 GiB");
    let blob = u32::try_from(batches_len).expect("blob exceeds 4 GiB");
    let none = (ErrorCode::None as u16).to_le_bytes();
    let mut head = [0; FETCH_RESPONSE_HEAD_LEN];
    let fields: [&[u8]; 7] = [
        &frame.to_le_bytes(),
        &correlation_id.to_le_bytes(),
        &none,
        &none,
        &log_start.to_le_bytes(),
        &end_offset.to_le_bytes(),
        &blob.to_le_bytes(),
    ];
    let mut at = 0;
    for f in fields {
        head[at..at + f.len()].copy_from_slice(f);
        at += f.len();
    }
    head
}

/// Appends a response frame carrying a request-level error and no body.
pub fn write_response_error(out: &mut Vec<u8>, correlation_id: u32, error_code: ErrorCode) {
    write_frame(out, |out| {
        correlation_id.put(out);
        (error_code as u16).put(out);
    });
}

fn write_frame(out: &mut Vec<u8>, f: impl FnOnce(&mut Vec<u8>)) {
    let start = out.len();
    out.extend_from_slice(&[0; FRAME_LEN_PREFIX]);
    f(out);
    let len = u32::try_from(out.len() - start - FRAME_LEN_PREFIX).expect("frame exceeds 4 GiB");
    out[start..start + FRAME_LEN_PREFIX].copy_from_slice(&len.to_le_bytes());
}

/// A message body.
pub trait Message<'a>: Sized {
    /// Appends the encoded body to `out`.
    ///
    /// # Panics
    /// If a string is longer than 65535 bytes, or a byte blob or list
    /// exceeds `u32::MAX` elements.
    fn encode(&self, out: &mut Vec<u8>);
    /// Decodes a body, which must be consumed exactly.
    fn decode(body: &'a [u8]) -> Result<Self, DecodeError>;
}

/// A request body, with its API key.
pub trait Request<'a>: Message<'a> {
    /// The API this request belongs to.
    const API_KEY: ApiKey;
}

/// A per-topic failure, with the details some codes carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopicError<'a> {
    /// The receiving core doesn't own the topic; this is the owner.
    NotOwner(Endpoint<'a>),
    /// The offset is out of range; the log currently starts here.
    OffsetOutOfRange {
        /// Current `log_start_offset` of the topic.
        log_start: u64,
    },
    UnknownTopic,
    UnsupportedVersion,
    CorruptBatch,
    BatchTooLarge,
    ConsumerBusy,
    CorruptData,
    ShuttingDown,
}

impl TopicError<'_> {
    /// The wire error code.
    pub fn code(&self) -> ErrorCode {
        match self {
            TopicError::NotOwner(_) => ErrorCode::NotOwner,
            TopicError::OffsetOutOfRange { .. } => ErrorCode::OffsetOutOfRange,
            TopicError::UnknownTopic => ErrorCode::UnknownTopic,
            TopicError::UnsupportedVersion => ErrorCode::UnsupportedVersion,
            TopicError::CorruptBatch => ErrorCode::CorruptBatch,
            TopicError::BatchTooLarge => ErrorCode::BatchTooLarge,
            TopicError::ConsumerBusy => ErrorCode::ConsumerBusy,
            TopicError::CorruptData => ErrorCode::CorruptData,
            TopicError::ShuttingDown => ErrorCode::ShuttingDown,
        }
    }
}

/// Where a core can be reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Endpoint<'a> {
    pub core: u16,
    /// TCP address, e.g. `127.0.0.1:9100`.
    pub tcp: &'a str,
    /// Unix domain socket path, e.g. `/run/bus/core-0.sock`.
    pub uds: &'a str,
}

/// A client's supported version range for one API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApiVersionRange {
    pub api_key: u16,
    pub min: u16,
    pub max: u16,
}

/// The version the server chose for one API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApiVersion<'a> {
    pub api_key: u16,
    /// Chosen version, or [`TopicError::UnsupportedVersion`] if the API is
    /// unknown or no version in the client's range is supported. Other APIs
    /// in the same handshake are unaffected, so newer clients can still talk
    /// to older servers (ADR 0010).
    pub version: Result<u16, TopicError<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeRequest {
    /// Supported range per API.
    pub versions: Vec<ApiVersionRange>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeResponse<'a> {
    /// One entry per API in the request, in the same order.
    pub versions: Vec<ApiVersion<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataRequest<'a> {
    /// Topics to describe; empty means all.
    pub topics: Vec<&'a str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicMetadata<'a> {
    pub name: &'a str,
    /// Owning core (an index into [`MetadataResponse::cores`]), or e.g.
    /// `UnknownTopic`.
    pub core: Result<u16, TopicError<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataResponse<'a> {
    pub cores: Vec<Endpoint<'a>>,
    pub topics: Vec<TopicMetadata<'a>>,
}

/// One batch in a `PRODUCE` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProduceEntry<'a> {
    pub topic: &'a str,
    /// One complete batch (ADR 0006).
    pub batch: &'a [u8],
}

/// `PRODUCE` request: one or more batches, possibly for several topics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceRequest<'a> {
    /// Batches in send order.
    pub entries: Vec<ProduceEntry<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceResponse<'a> {
    /// One result per request entry, in the same order: the batch's
    /// assigned `base_offset`, or why it was rejected.
    pub results: Vec<Result<u64, TopicError<'a>>>,
}

/// `FETCH` request: a long poll (ADR 0010).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchRequest<'a> {
    pub topic: &'a str,
    /// Consumer name (ADR 0011).
    pub consumer: &'a str,
    /// First offset wanted.
    pub offset: u64,
    /// Respond as soon as this many bytes are available…
    pub min_bytes: u32,
    /// …up to this many (at least one whole batch is always returned).
    pub max_bytes: u32,
    /// …or when this many milliseconds have passed.
    pub max_wait_ms: u32,
    /// Piggybacked commit, applied before fetching.
    pub commit: Option<u64>,
}

/// Successful `FETCH` data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchData<'a> {
    /// Current log start offset.
    pub log_start: u64,
    /// Current end offset (next offset to be assigned).
    pub end_offset: u64,
    /// Zero or more whole batches, as stored; see [`crate::batch::batches`].
    pub batches: &'a [u8],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchResponse<'a> {
    /// Data, or why the fetch failed. The piggybacked commit is applied
    /// first; if it fails, nothing is fetched and its error is returned here.
    pub result: Result<FetchData<'a>, TopicError<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitRequest<'a> {
    pub topic: &'a str,
    pub consumer: &'a str,
    /// Every offset below this one has been processed.
    pub offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitResponse<'a> {
    /// Acked under the durability mode's rule (ADR 0011), or the failure.
    pub result: Result<(), TopicError<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsRequest<'a> {
    /// Consumer whose committed offsets to return (ADR 0011), so it can
    /// resume where it left off; empty for none.
    pub consumer: &'a str,
    pub topics: Vec<&'a str>,
}

/// A topic's offset range, and the consumer's committed offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetRange {
    /// First offset still stored.
    pub log_start: u64,
    /// End of the readable log: the next offset a consumer can wait for.
    /// In durable modes only fsynced batches are readable (ADR 0008).
    pub end: u64,
    /// The requested consumer's committed offset, if it has committed.
    pub committed: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicOffsets<'a> {
    pub topic: &'a str,
    /// The range, or why it isn't available.
    pub range: Result<OffsetRange, TopicError<'a>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListOffsetsResponse<'a> {
    /// One entry per requested topic.
    pub topics: Vec<TopicOffsets<'a>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatsRequest {}

/// A counter (ADR 0013).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counter<'a> {
    /// Metric name, e.g. `produce_bytes`.
    pub name: &'a str,
    /// Label such as a topic or consumer; empty if none.
    pub label: &'a str,
    pub value: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bucket {
    /// Inclusive upper bound.
    pub upper_bound: u64,
    /// Observations in this bucket.
    pub count: u64,
}

/// A fixed-bucket histogram (ADR 0013).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Histogram<'a> {
    /// Metric name, e.g. `fsync_latency_us`.
    pub name: &'a str,
    /// Label such as a topic; empty if none.
    pub label: &'a str,
    /// Sum of all observations.
    pub sum: u64,
    /// Buckets in increasing bound order.
    pub buckets: Vec<Bucket>,
}

/// `STATS` response: the receiving core's metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatsResponse<'a> {
    pub core: u16,
    pub counters: Vec<Counter<'a>>,
    pub histograms: Vec<Histogram<'a>>,
}

struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Reader { buf }
    }

    fn get<T: Wire<'a>>(&mut self) -> Result<T, DecodeError> {
        T::get(self)
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], DecodeError> {
        if n > self.buf.len() {
            return Err(DecodeError::Truncated);
        }
        let (head, rest) = self.buf.split_at(n);
        self.buf = rest;
        Ok(head)
    }

    fn take_array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let Some((head, rest)) = self.buf.split_first_chunk::<N>() else {
            return Err(DecodeError::Truncated);
        };
        self.buf = rest;
        Ok(*head)
    }

    fn rest(self) -> &'a [u8] {
        self.buf
    }

    fn finish(self) -> Result<(), DecodeError> {
        if self.buf.is_empty() {
            Ok(())
        } else {
            Err(DecodeError::TrailingBytes)
        }
    }
}

trait Wire<'a>: Sized {
    fn put(&self, out: &mut Vec<u8>);
    fn get(r: &mut Reader<'a>) -> Result<Self, DecodeError>;
}

macro_rules! wire_int {
    ($($t:ty),*) => {$(
        impl<'a> Wire<'a> for $t {
            fn put(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
            fn get(r: &mut Reader<'a>) -> Result<Self, DecodeError> {
                Ok(<$t>::from_le_bytes(r.take_array()?))
            }
        }
    )*};
}
wire_int!(u8, u16, u32, u64);

impl<'a> Wire<'a> for () {
    fn put(&self, _: &mut Vec<u8>) {}
    fn get(_: &mut Reader<'a>) -> Result<Self, DecodeError> {
        Ok(())
    }
}

impl<'a> Wire<'a> for &'a str {
    fn put(&self, out: &mut Vec<u8>) {
        u16::try_from(self.len())
            .expect("string longer than 65535 bytes")
            .put(out);
        out.extend_from_slice(self.as_bytes());
    }
    fn get(r: &mut Reader<'a>) -> Result<Self, DecodeError> {
        let len: u16 = r.get()?;
        std::str::from_utf8(r.take(len.into())?).map_err(|_| DecodeError::InvalidUtf8)
    }
}

impl<'a> Wire<'a> for &'a [u8] {
    fn put(&self, out: &mut Vec<u8>) {
        u32::try_from(self.len())
            .expect("blob exceeds 4 GiB")
            .put(out);
        out.extend_from_slice(self);
    }
    fn get(r: &mut Reader<'a>) -> Result<Self, DecodeError> {
        let len: u32 = r.get()?;
        r.take(len as usize)
    }
}

impl<'a, T: Wire<'a>> Wire<'a> for Vec<T> {
    fn put(&self, out: &mut Vec<u8>) {
        u32::try_from(self.len())
            .expect("list exceeds u32::MAX elements")
            .put(out);
        for item in self {
            item.put(out);
        }
    }
    fn get(r: &mut Reader<'a>) -> Result<Self, DecodeError> {
        let count: u32 = r.get()?;
        let mut v = Vec::new();
        for _ in 0..count {
            v.push(r.get()?);
        }
        Ok(v)
    }
}

impl<'a> Wire<'a> for Option<u64> {
    fn put(&self, out: &mut Vec<u8>) {
        match self {
            None => 0u8.put(out),
            Some(v) => {
                1u8.put(out);
                v.put(out);
            }
        }
    }
    fn get(r: &mut Reader<'a>) -> Result<Self, DecodeError> {
        match r.get::<u8>()? {
            0 => Ok(None),
            1 => Ok(Some(r.get()?)),
            _ => Err(DecodeError::InvalidValue),
        }
    }
}

impl<'a, T: Wire<'a>> Wire<'a> for Result<T, TopicError<'a>> {
    fn put(&self, out: &mut Vec<u8>) {
        match self {
            Ok(v) => {
                (ErrorCode::None as u16).put(out);
                v.put(out);
            }
            Err(e) => {
                (e.code() as u16).put(out);
                match e {
                    TopicError::NotOwner(ep) => ep.put(out),
                    TopicError::OffsetOutOfRange { log_start } => log_start.put(out),
                    _ => {}
                }
            }
        }
    }
    fn get(r: &mut Reader<'a>) -> Result<Self, DecodeError> {
        Ok(Err(match ErrorCode::from_u16(r.get()?)? {
            ErrorCode::None => return Ok(Ok(r.get()?)),
            ErrorCode::NotOwner => TopicError::NotOwner(r.get()?),
            ErrorCode::OffsetOutOfRange => TopicError::OffsetOutOfRange {
                log_start: r.get()?,
            },
            ErrorCode::UnknownTopic => TopicError::UnknownTopic,
            ErrorCode::UnsupportedVersion => TopicError::UnsupportedVersion,
            ErrorCode::CorruptBatch => TopicError::CorruptBatch,
            ErrorCode::BatchTooLarge => TopicError::BatchTooLarge,
            ErrorCode::ConsumerBusy => TopicError::ConsumerBusy,
            ErrorCode::CorruptData => TopicError::CorruptData,
            ErrorCode::ShuttingDown => TopicError::ShuttingDown,
        }))
    }
}

macro_rules! wire_struct {
    ($name:ident $(<$lt:lifetime>)? { $($field:ident),* $(,)? }) => {
        impl<'a> Wire<'a> for $name $(<$lt>)? {
            fn put(&self, _out: &mut Vec<u8>) {
                $( self.$field.put(_out); )*
            }
            fn get(_r: &mut Reader<'a>) -> Result<Self, DecodeError> {
                Ok($name { $( $field: _r.get()? ),* })
            }
        }
    };
}

macro_rules! message {
    ($name:ident $(<$lt:lifetime>)? { $($field:ident),* $(,)? }) => {
        wire_struct!($name $(<$lt>)? { $($field),* });

        impl<'a> Message<'a> for $name $(<$lt>)? {
            fn encode(&self, out: &mut Vec<u8>) {
                self.put(out);
            }
            fn decode(body: &'a [u8]) -> Result<Self, DecodeError> {
                let mut r = Reader::new(body);
                let m = Self::get(&mut r)?;
                r.finish()?;
                Ok(m)
            }
        }
    };
}

macro_rules! request {
    ($name:ident $(<$lt:lifetime>)? { $($field:ident),* $(,)? }, $key:expr) => {
        message!($name $(<$lt>)? { $($field),* });

        impl<'a> Request<'a> for $name $(<$lt>)? {
            const API_KEY: ApiKey = $key;
        }
    };
}

wire_struct!(Endpoint<'a> { core, tcp, uds });
wire_struct!(ApiVersionRange { api_key, min, max });
wire_struct!(ApiVersion<'a> { api_key, version });
wire_struct!(TopicMetadata<'a> { name, core });
wire_struct!(ProduceEntry<'a> { topic, batch });
wire_struct!(FetchData<'a> { log_start, end_offset, batches });
wire_struct!(OffsetRange {
    log_start,
    end,
    committed
});
wire_struct!(TopicOffsets<'a> { topic, range });
wire_struct!(Counter<'a> { name, label, value });
wire_struct!(Bucket { upper_bound, count });
wire_struct!(Histogram<'a> { name, label, sum, buckets });

request!(HandshakeRequest { versions }, ApiKey::Handshake);
message!(HandshakeResponse<'a> { versions });
request!(MetadataRequest<'a> { topics }, ApiKey::Metadata);
message!(MetadataResponse<'a> { cores, topics });
request!(ProduceRequest<'a> { entries }, ApiKey::Produce);
message!(ProduceResponse<'a> { results });
request!(FetchRequest<'a> { topic, consumer, offset, min_bytes, max_bytes, max_wait_ms, commit }, ApiKey::Fetch);
message!(FetchResponse<'a> { result });
request!(CommitRequest<'a> { topic, consumer, offset }, ApiKey::Commit);
message!(CommitResponse<'a> { result });
request!(ListOffsetsRequest<'a> { consumer, topics }, ApiKey::ListOffsets);
message!(ListOffsetsResponse<'a> { topics });
request!(StatsRequest {}, ApiKey::Stats);
message!(StatsResponse<'a> { core, counters, histograms });
