//! Record encoding inside a batch's records section (ADR 0006).
//!
//! ```text
//! len           varint   # bytes of this record after this field
//! ts_delta      varint   # zigzag, relative to first_ts
//! offset_delta  varint   # relative to base_offset
//! key_len       varint   # zigzag; -1 = null key
//! key           bytes
//! value_len     varint   # zigzag; -1 = null value
//! value         bytes
//! ```

use crate::error::DecodeError;
use crate::varint;

/// A decoded record, with its absolute offset and event timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Record<'a> {
    /// Absolute offset: the batch's `base_offset` plus the record's delta.
    pub offset: u64,
    /// Event time in µs since the epoch: `first_ts` plus the record's delta.
    pub timestamp: i64,
    /// `None` is a null key, distinct from an empty one.
    pub key: Option<&'a [u8]>,
    /// `None` is a null value, distinct from an empty one.
    pub value: Option<&'a [u8]>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RawRecord<'a> {
    pub(crate) ts_delta: i64,
    pub(crate) offset_delta: u64,
    pub(crate) key: Option<&'a [u8]>,
    pub(crate) value: Option<&'a [u8]>,
}

fn opt_len(b: Option<&[u8]>) -> i64 {
    b.map_or(-1, |b| b.len() as i64)
}

pub(crate) fn encode(
    out: &mut Vec<u8>,
    ts_delta: i64,
    offset_delta: u64,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
) {
    let (kl, vl) = (opt_len(key), opt_len(value));
    let body = varint::encoded_len_i64(ts_delta)
        + varint::encoded_len_u64(offset_delta)
        + varint::encoded_len_i64(kl)
        + key.map_or(0, <[u8]>::len)
        + varint::encoded_len_i64(vl)
        + value.map_or(0, <[u8]>::len);
    varint::write_u64(out, body as u64);
    varint::write_i64(out, ts_delta);
    varint::write_u64(out, offset_delta);
    varint::write_i64(out, kl);
    out.extend_from_slice(key.unwrap_or_default());
    varint::write_i64(out, vl);
    out.extend_from_slice(value.unwrap_or_default());
}

pub(crate) fn decode(buf: &[u8]) -> Result<(RawRecord<'_>, usize), DecodeError> {
    let (len, n) = varint::read_u64(buf)?;
    let rest = &buf[n..];
    let len = usize::try_from(len).map_err(|_| DecodeError::Truncated)?;
    if len > rest.len() {
        return Err(DecodeError::Truncated);
    }
    let mut body = &rest[..len];
    let (ts_delta, k) = varint::read_i64(body).map_err(in_record)?;
    body = &body[k..];
    let (offset_delta, k) = varint::read_u64(body).map_err(in_record)?;
    body = &body[k..];
    let key = take_opt(&mut body)?;
    let value = take_opt(&mut body)?;
    if !body.is_empty() {
        return Err(DecodeError::MalformedRecord);
    }
    Ok((
        RawRecord {
            ts_delta,
            offset_delta,
            key,
            value,
        },
        n + len,
    ))
}

fn in_record(e: DecodeError) -> DecodeError {
    match e {
        DecodeError::Truncated => DecodeError::MalformedRecord,
        e => e,
    }
}

fn take_opt<'a>(body: &mut &'a [u8]) -> Result<Option<&'a [u8]>, DecodeError> {
    let (len, k) = varint::read_i64(body).map_err(in_record)?;
    *body = &body[k..];
    match len {
        -1 => Ok(None),
        l if l >= 0 && (l as u64) <= body.len() as u64 => {
            let (v, rest) = body.split_at(l as usize);
            *body = rest;
            Ok(Some(v))
        }
        _ => Err(DecodeError::MalformedRecord),
    }
}
