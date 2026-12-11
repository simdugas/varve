//! Unsigned and zigzag-signed LEB128 varints (ADR 0006).

use crate::error::DecodeError;

/// Maximum encoded length of a 64-bit varint.
pub const MAX_LEN: usize = 10;

/// Appends `v` as an unsigned LEB128 varint.
#[inline]
pub fn write_u64(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// Appends `v` as a zigzag-encoded varint.
#[inline]
pub fn write_i64(out: &mut Vec<u8>, v: i64) {
    write_u64(out, zigzag(v));
}

/// Number of bytes [`write_u64`] produces for `v`.
#[inline]
pub fn encoded_len_u64(v: u64) -> usize {
    let bits = 64 - (v | 1).leading_zeros() as usize;
    bits.div_ceil(7)
}

/// Number of bytes [`write_i64`] produces for `v`.
#[inline]
pub fn encoded_len_i64(v: i64) -> usize {
    encoded_len_u64(zigzag(v))
}

/// Decodes an unsigned varint from the start of `buf`, returning the value
/// and the number of bytes consumed.
#[inline]
pub fn read_u64(buf: &[u8]) -> Result<(u64, usize), DecodeError> {
    let mut v = 0u64;
    for (i, &b) in buf.iter().enumerate() {
        if i == MAX_LEN - 1 && b > 1 {
            return Err(DecodeError::VarintOverflow);
        }
        v |= u64::from(b & 0x7F) << (7 * i);
        if b & 0x80 == 0 {
            return Ok((v, i + 1));
        }
        if i == MAX_LEN - 1 {
            return Err(DecodeError::VarintOverflow);
        }
    }
    Err(DecodeError::Truncated)
}

/// Decodes a zigzag-encoded varint from the start of `buf`.
#[inline]
pub fn read_i64(buf: &[u8]) -> Result<(i64, usize), DecodeError> {
    let (u, n) = read_u64(buf)?;
    Ok((unzigzag(u), n))
}

#[inline]
fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
fn unzigzag(u: u64) -> i64 {
    ((u >> 1) as i64) ^ -((u & 1) as i64)
}
