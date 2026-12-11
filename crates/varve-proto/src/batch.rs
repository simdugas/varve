//! Record batch header and framing (ADR 0006).
//!
//! A batch is the unit of transfer, storage, checksumming, compression and
//! recovery. Also defines padding frames used to keep durable blocks
//! immutable under O_DIRECT (ADR 0007).
//!
//! Header layout (little-endian, 59 bytes):
//!
//! | bytes  | field          |
//! |--------|----------------|
//! | 0..8   | `base_offset`  |
//! | 8..12  | `batch_len`    |
//! | 12     | `magic`        |
//! | 13..17 | `crc32c`       |
//! | 17..19 | `attributes`   |
//! | 19..23 | `record_count` |
//! | 23..31 | `first_ts`     |
//! | 31..39 | `max_ts`       |
//! | 39..47 | `append_ts`    |
//! | 47..55 | `producer_id`  |
//! | 55..59 | `producer_seq` |

use std::borrow::Cow;

use crate::compression::{self, Compression};
use crate::crc32c::{crc32c, crc32c_append};
use crate::error::DecodeError;
use crate::record::{self, Record};

pub const HEADER_LEN: usize = 59;
/// Bytes before `batch_len` counts: `base_offset` and `batch_len` themselves.
pub const LEN_PREFIX: usize = 12;
/// Smallest valid `batch_len`: a header with no records.
pub const MIN_BATCH_LEN: u32 = (HEADER_LEN - LEN_PREFIX) as u32;
/// Current format version.
pub const MAGIC: u8 = 1;

const CRC_RANGE_START: usize = 17;
const BASE_OFFSET_AT: usize = 0;
const APPEND_TS_AT: usize = 39;
const CRC_AT: usize = 13;

const ATTR_CODEC_MASK: u16 = 0b0111;
/// Attribute bit 3: padding frame (ADR 0007).
pub const ATTR_PADDING: u16 = 1 << 3;
/// Attribute bit 4: control batch (ADR 0011).
pub const ATTR_CONTROL: u16 = 1 << 4;
const ATTR_KNOWN: u16 = ATTR_CODEC_MASK | ATTR_PADDING | ATTR_CONTROL;

/// The fixed-size batch header, decoded field by field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchHeader {
    /// First offset in the batch. Set by the server.
    pub base_offset: u64,
    /// Bytes after this field. `0` marks the end of the log (ADR 0009).
    pub batch_len: u32,
    /// Format version, currently [`MAGIC`].
    pub magic: u8,
    /// CRC32C of every byte after this field.
    pub crc32c: u32,
    /// Codec, padding and control bits.
    pub attributes: u16,
    /// Number of records, so the server can assign offsets without decoding.
    pub record_count: u32,
    /// Event time (µs since epoch) of the first record.
    pub first_ts: i64,
    /// Maximum event time in the batch.
    pub max_ts: i64,
    /// Server wall time at append. Set by the server.
    pub append_ts: i64,
    /// Reserved for idempotent producers; 0 for now.
    pub producer_id: u64,
    /// Reserved for idempotent producers; 0 for now.
    pub producer_seq: u32,
}

impl BatchHeader {
    /// Reads the header fields from the start of `buf` without validating
    /// them. Storage uses this to look at `batch_len` (end of log, ADR 0009)
    /// before deciding how to proceed.
    pub fn read(buf: &[u8]) -> Result<Self, DecodeError> {
        let Some(h) = buf.first_chunk::<HEADER_LEN>() else {
            return Err(DecodeError::Truncated);
        };
        Ok(BatchHeader {
            base_offset: u64::from_le_bytes(arr(h, 0)),
            batch_len: u32::from_le_bytes(arr(h, 8)),
            magic: h[12],
            crc32c: u32::from_le_bytes(arr(h, 13)),
            attributes: u16::from_le_bytes(arr(h, 17)),
            record_count: u32::from_le_bytes(arr(h, 19)),
            first_ts: i64::from_le_bytes(arr(h, 23)),
            max_ts: i64::from_le_bytes(arr(h, 31)),
            append_ts: i64::from_le_bytes(arr(h, 39)),
            producer_id: u64::from_le_bytes(arr(h, 47)),
            producer_seq: u32::from_le_bytes(arr(h, 55)),
        })
    }

    /// Writes the header fields, as they are, into `out`.
    pub fn write(&self, out: &mut [u8; HEADER_LEN]) {
        out[0..8].copy_from_slice(&self.base_offset.to_le_bytes());
        out[8..12].copy_from_slice(&self.batch_len.to_le_bytes());
        out[12] = self.magic;
        out[13..17].copy_from_slice(&self.crc32c.to_le_bytes());
        out[17..19].copy_from_slice(&self.attributes.to_le_bytes());
        out[19..23].copy_from_slice(&self.record_count.to_le_bytes());
        out[23..31].copy_from_slice(&self.first_ts.to_le_bytes());
        out[31..39].copy_from_slice(&self.max_ts.to_le_bytes());
        out[39..47].copy_from_slice(&self.append_ts.to_le_bytes());
        out[47..55].copy_from_slice(&self.producer_id.to_le_bytes());
        out[55..59].copy_from_slice(&self.producer_seq.to_le_bytes());
    }

    /// Total size of the batch on the wire or disk: `12 + batch_len`.
    pub fn total_len(&self) -> usize {
        LEN_PREFIX + self.batch_len as usize
    }
}

fn arr<const N: usize>(h: &[u8; HEADER_LEN], at: usize) -> [u8; N] {
    let mut a = [0u8; N];
    a.copy_from_slice(&h[at..at + N]);
    a
}

/// A structurally valid batch with a verified CRC, borrowed from a buffer.
#[derive(Debug, Clone, Copy)]
pub struct Batch<'a> {
    header: BatchHeader,
    bytes: &'a [u8],
}

impl<'a> Batch<'a> {
    /// Parses and validates the batch at the start of `buf`; trailing bytes
    /// after it are ignored. Checks `batch_len` bounds, `magic`, the CRC,
    /// reserved attribute bits, the codec and padding-frame rules. Records
    /// are not decoded (see [`Batch::records`]).
    ///
    /// Returns [`DecodeError::EndOfLog`] when `batch_len` is 0.
    ///
    /// A zero-filled sub-header gap (see [`write_padding`]) is
    /// indistinguishable from end of log here: it reads as `EndOfLog`, or as
    /// `Truncated` if it is shorter than 12 bytes. Only the caller knows the
    /// block size, so storage must treat either result less than one header
    /// before a block boundary as padding and continue at the boundary
    /// (ADR 0007, ADR 0009).
    pub fn parse(buf: &'a [u8]) -> Result<Self, DecodeError> {
        Self::parse_inner(buf, true)
    }

    /// [`Batch::parse`] without the CRC check, for bytes that already
    /// passed it and haven't left memory since (a client iterating a fetch
    /// it verified on arrival). Every other check still runs, so it is as
    /// safe on arbitrary bytes, but corruption it would have caught gets
    /// through.
    pub fn parse_trusted(buf: &'a [u8]) -> Result<Self, DecodeError> {
        Self::parse_inner(buf, false)
    }

    #[inline]
    fn parse_inner(buf: &'a [u8], check_crc: bool) -> Result<Self, DecodeError> {
        let Some(prefix) = buf.get(..LEN_PREFIX) else {
            return Err(DecodeError::Truncated);
        };
        let batch_len = u32::from_le_bytes([prefix[8], prefix[9], prefix[10], prefix[11]]);
        if batch_len == 0 {
            return Err(DecodeError::EndOfLog);
        }
        if batch_len < MIN_BATCH_LEN {
            return Err(DecodeError::BadBatchLength(batch_len));
        }
        let total = LEN_PREFIX + batch_len as usize;
        let Some(bytes) = buf.get(..total) else {
            return Err(DecodeError::Truncated);
        };
        let header = BatchHeader::read(bytes)?;
        if header.magic != MAGIC {
            return Err(DecodeError::UnknownMagic(header.magic));
        }
        if check_crc {
            let computed = crc32c(&bytes[CRC_RANGE_START..]);
            if computed != header.crc32c {
                return Err(DecodeError::CrcMismatch {
                    stored: header.crc32c,
                    computed,
                });
            }
        }
        if header.attributes & !ATTR_KNOWN != 0 {
            return Err(DecodeError::ReservedAttributes(header.attributes));
        }
        let codec = Compression::from_id((header.attributes & ATTR_CODEC_MASK) as u8)?;
        if header.attributes & ATTR_PADDING != 0
            && (header.record_count != 0
                || codec != Compression::None
                || header.attributes & ATTR_CONTROL != 0)
        {
            return Err(DecodeError::InvalidPadding);
        }
        Ok(Batch { header, bytes })
    }

    pub fn header(&self) -> &BatchHeader {
        &self.header
    }

    /// Exactly this batch's bytes, header included.
    pub fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// Total size in bytes, header included.
    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Offset following this batch: `base_offset + record_count`.
    pub fn next_offset(&self) -> u64 {
        self.header
            .base_offset
            .wrapping_add(u64::from(self.header.record_count))
    }

    /// Whether this is a padding frame (ADR 0007) that readers skip.
    pub fn is_padding(&self) -> bool {
        self.header.attributes & ATTR_PADDING != 0
    }

    /// Whether this is a control batch (ADR 0011).
    pub fn is_control(&self) -> bool {
        self.header.attributes & ATTR_CONTROL != 0
    }

    /// Codec of the records section.
    pub fn compression(&self) -> Compression {
        Compression::from_id((self.header.attributes & ATTR_CODEC_MASK) as u8)
            .unwrap_or(Compression::None)
    }

    /// The records section as stored (possibly compressed).
    pub fn records_section(&self) -> &'a [u8] {
        &self.bytes[HEADER_LEN..]
    }

    /// Decompresses and validates every record: `record_count` must match,
    /// offset deltas must be `0, 1, 2, …`, and the records must fill the
    /// section exactly. All or nothing: a malformed batch yields no record.
    ///
    /// Iterating the result decodes every record a second time. When the
    /// records are only read once, [`Batch::for_each_record`] decodes them
    /// once.
    ///
    /// A padding frame has no records; its body is opaque filler.
    pub fn records(&self) -> Result<Records<'a>, DecodeError> {
        let data = self.decompressed()?;
        self.walk(&data, |_| {})?;
        Ok(Records {
            data,
            base_offset: self.header.base_offset,
            first_ts: self.header.first_ts,
        })
    }

    /// Decompresses the records and calls `f` on each in offset order,
    /// validating as it goes, with the same checks and errors as
    /// [`Batch::records`], in one decoding pass.
    ///
    /// Unlike [`Batch::records`], a malformed batch isn't rejected before
    /// `f` runs: `f` sees the records before the first bad one, then this
    /// returns the error (a wrong `record_count` is only known after the
    /// last record). A caller that must not act on part of a bad batch
    /// uses [`Batch::records`].
    pub fn for_each_record(&self, f: impl FnMut(Record<'_>)) -> Result<(), DecodeError> {
        let data = self.decompressed()?;
        self.walk(&data, f)
    }

    fn decompressed(&self) -> Result<Cow<'a, [u8]>, DecodeError> {
        let section = if self.is_padding() {
            &[][..]
        } else {
            self.records_section()
        };
        compression::decompress(self.compression(), section)
    }

    #[inline]
    fn walk<'d>(&self, data: &'d [u8], mut f: impl FnMut(Record<'d>)) -> Result<(), DecodeError> {
        let mut rest = data;
        let mut count: u64 = 0;
        while !rest.is_empty() {
            let (raw, n) = record::decode(rest)?;
            if raw.offset_delta != count {
                return Err(DecodeError::MalformedRecord);
            }
            f(Record {
                offset: self.header.base_offset.wrapping_add(raw.offset_delta),
                timestamp: self.header.first_ts.wrapping_add(raw.ts_delta),
                key: raw.key,
                value: raw.value,
            });
            count += 1;
            rest = &rest[n..];
        }
        if count != u64::from(self.header.record_count) {
            return Err(DecodeError::RecordCountMismatch);
        }
        Ok(())
    }
}

/// The validated, decompressed records of a batch.
#[derive(Debug, Clone)]
pub struct Records<'a> {
    data: Cow<'a, [u8]>,
    base_offset: u64,
    first_ts: i64,
}

impl Records<'_> {
    pub fn iter(&self) -> RecordIter<'_> {
        RecordIter {
            rest: &self.data,
            base_offset: self.base_offset,
            first_ts: self.first_ts,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RecordIter<'a> {
    rest: &'a [u8],
    base_offset: u64,
    first_ts: i64,
}

impl<'a> Iterator for RecordIter<'a> {
    type Item = Record<'a>;

    fn next(&mut self) -> Option<Record<'a>> {
        let (raw, n) = record::decode(self.rest).ok()?;
        self.rest = &self.rest[n..];
        Some(Record {
            offset: self.base_offset.wrapping_add(raw.offset_delta),
            timestamp: self.first_ts.wrapping_add(raw.ts_delta),
            key: raw.key,
            value: raw.value,
        })
    }
}

/// Iterates the consecutive batches in `buf` (e.g. a fetch response),
/// stopping after the first error.
pub fn batches(buf: &[u8]) -> Batches<'_> {
    Batches {
        rest: buf,
        failed: false,
    }
}

#[derive(Debug, Clone)]
pub struct Batches<'a> {
    rest: &'a [u8],
    failed: bool,
}

impl<'a> Iterator for Batches<'a> {
    type Item = Result<Batch<'a>, DecodeError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed || self.rest.is_empty() {
            return None;
        }
        match Batch::parse(self.rest) {
            Ok(b) => {
                self.rest = &self.rest[b.len()..];
                Some(Ok(b))
            }
            Err(e) => {
                self.failed = true;
                Some(Err(e))
            }
        }
    }
}

/// Accumulates records and encodes them as one batch (producer side).
#[derive(Debug, Clone)]
pub struct BatchBuilder {
    records: Vec<u8>,
    count: u32,
    first_ts: i64,
    max_ts: i64,
    attributes: u16,
}

impl Default for BatchBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl BatchBuilder {
    pub fn new() -> Self {
        BatchBuilder {
            records: Vec::new(),
            count: 0,
            first_ts: 0,
            max_ts: 0,
            attributes: 0,
        }
    }

    /// A builder for a control batch (ADR 0011).
    pub fn new_control() -> Self {
        BatchBuilder {
            attributes: ATTR_CONTROL,
            ..Self::new()
        }
    }

    /// Appends a record with event time `timestamp` (µs since epoch).
    pub fn push(&mut self, timestamp: i64, key: Option<&[u8]>, value: Option<&[u8]>) {
        if self.count == 0 {
            self.first_ts = timestamp;
            self.max_ts = timestamp;
        }
        self.max_ts = self.max_ts.max(timestamp);
        let ts_delta = timestamp.wrapping_sub(self.first_ts);
        record::encode(
            &mut self.records,
            ts_delta,
            u64::from(self.count),
            key,
            value,
        );
        self.count += 1;
    }

    /// An upper bound of what [`BatchBuilder::push`] adds to
    /// [`BatchBuilder::uncompressed_len`] for a record with this key and
    /// value, whatever its timestamp.
    pub fn max_record_len(key: Option<&[u8]>, value: Option<&[u8]>) -> usize {
        5 * crate::varint::MAX_LEN + key.map_or(0, <[u8]>::len) + value.map_or(0, <[u8]>::len)
    }

    pub fn record_count(&self) -> u32 {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Size of the batch if finished uncompressed. Use it to enforce
    /// `max_batch_bytes` (ADR 0010).
    pub fn uncompressed_len(&self) -> usize {
        HEADER_LEN + self.records.len()
    }

    /// Encodes the batch with `base_offset` and `append_ts` zero and a valid
    /// CRC.
    ///
    /// With [`Compression::Lz4`], the records are kept compressed only if
    /// that saves at least an eighth of their size; otherwise the batch is
    /// left uncompressed (ADR 0006). A smaller saving doesn't pay for
    /// decompressing the batch in every consumer.
    pub fn finish(self, codec: Compression) -> Vec<u8> {
        let compressed = match codec {
            Compression::None => None,
            Compression::Lz4 => {
                let c = compression::compress(codec, &self.records);
                worth_compressing(c.len(), self.records.len()).then_some(c)
            }
        };
        let (codec, section) = match &compressed {
            Some(c) => (codec, c.as_slice()),
            None => (Compression::None, self.records.as_slice()),
        };
        let mut out = vec![0u8; HEADER_LEN];
        out.extend_from_slice(section);
        let attributes = self.attributes | u16::from(codec.id());
        seal_new(&mut out, attributes, self.count, self.first_ts, self.max_ts);
        out
    }
}

fn worth_compressing(compressed: usize, raw: usize) -> bool {
    compressed as u64 * 8 <= raw as u64 * 7
}

fn seal_new(buf: &mut [u8], attributes: u16, record_count: u32, first_ts: i64, max_ts: i64) {
    let header = BatchHeader {
        base_offset: 0,
        batch_len: u32::try_from(buf.len() - LEN_PREFIX).expect("batch exceeds 4 GiB"),
        magic: MAGIC,
        crc32c: 0,
        attributes,
        record_count,
        first_ts,
        max_ts,
        append_ts: 0,
        producer_id: 0,
        producer_seq: 0,
    };
    header.write(buf.first_chunk_mut().expect("room for a header"));
    reseal(buf);
}

fn reseal(buf: &mut [u8]) {
    let crc = crc32c(&buf[CRC_RANGE_START..]);
    buf[CRC_AT..CRC_AT + 4].copy_from_slice(&crc.to_le_bytes());
}

/// Server-side stamp (ADR 0006): sets `base_offset` and `append_ts` in the
/// batch occupying exactly `batch`, then recomputes the CRC. The caller must
/// have verified the producer's CRC first ([`Batch::parse`]).
pub fn stamp(batch: &mut [u8], base_offset: u64, append_ts: i64) -> Result<(), DecodeError> {
    let header = BatchHeader::read(batch)?;
    if header.total_len() != batch.len() {
        return Err(DecodeError::BadBatchLength(header.batch_len));
    }
    batch[BASE_OFFSET_AT..BASE_OFFSET_AT + 8].copy_from_slice(&base_offset.to_le_bytes());
    batch[APPEND_TS_AT..APPEND_TS_AT + 8].copy_from_slice(&append_ts.to_le_bytes());
    reseal(batch);
    Ok(())
}

/// [`stamp`] without modifying `batch`: returns the stamped header. The
/// stamped batch is that header followed by `batch[HEADER_LEN..]`, so the
/// server can stamp a batch while copying it into storage.
pub fn stamped_header(
    batch: &[u8],
    base_offset: u64,
    append_ts: i64,
) -> Result<[u8; HEADER_LEN], DecodeError> {
    let header = BatchHeader::read(batch)?;
    if header.total_len() != batch.len() {
        return Err(DecodeError::BadBatchLength(header.batch_len));
    }
    let mut out: [u8; HEADER_LEN] = *batch.first_chunk().expect("header was read");
    out[BASE_OFFSET_AT..BASE_OFFSET_AT + 8].copy_from_slice(&base_offset.to_le_bytes());
    out[APPEND_TS_AT..APPEND_TS_AT + 8].copy_from_slice(&append_ts.to_le_bytes());
    let crc = crc32c_append(crc32c(&out[CRC_RANGE_START..]), &batch[HEADER_LEN..]);
    out[CRC_AT..CRC_AT + 4].copy_from_slice(&crc.to_le_bytes());
    Ok(out)
}

/// Fills `buf` entirely with padding (ADR 0007): a padding frame spanning
/// all of it if it can hold a header, zeros otherwise (a sub-header gap).
///
/// # Panics
/// If `buf` is 4 GiB or larger.
pub fn write_padding(buf: &mut [u8]) {
    buf.fill(0);
    if buf.len() < HEADER_LEN {
        return;
    }
    seal_new(buf, ATTR_PADDING, 0, 0, 0);
}
