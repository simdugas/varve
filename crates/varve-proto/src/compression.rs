//! Compression codecs for the records section of a batch (ADR 0006).
//!
//! v1: none and LZ4 (block format via `lz4_flex`, prefixed with the
//! uncompressed length). zstd (codec 2) is reserved.

use std::borrow::Cow;

use crate::error::DecodeError;

/// Codec of a batch's records section: attribute bits 0–2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    None,
    /// Codec 1: LZ4 block format with a little-endian u32 uncompressed-size prefix.
    Lz4,
}

impl Compression {
    /// The codec's value in attribute bits 0–2.
    pub fn id(self) -> u8 {
        match self {
            Compression::None => 0,
            Compression::Lz4 => 1,
        }
    }

    /// Maps attribute bits 0–2 to a codec; reserved codecs are an error.
    pub fn from_id(id: u8) -> Result<Self, DecodeError> {
        match id {
            0 => Ok(Compression::None),
            1 => Ok(Compression::Lz4),
            other => Err(DecodeError::UnknownCodec(other)),
        }
    }
}

pub(crate) fn compress(codec: Compression, data: &[u8]) -> Vec<u8> {
    match codec {
        Compression::None => data.to_vec(),
        Compression::Lz4 => lz4_flex::block::compress_prepend_size(data),
    }
}

pub(crate) fn decompress(codec: Compression, data: &[u8]) -> Result<Cow<'_, [u8]>, DecodeError> {
    match codec {
        Compression::None => Ok(Cow::Borrowed(data)),
        Compression::Lz4 => {
            let Some((prefix, block)) = data.split_first_chunk::<4>() else {
                return Err(DecodeError::Decompression);
            };
            let size = u32::from_le_bytes(*prefix) as usize;
            // An LZ4 sequence expands by at most ~255x (one length byte per
            // 255 output bytes); anything beyond that is corrupt.
            if size > block.len().saturating_mul(256).saturating_add(64) {
                return Err(DecodeError::Decompression);
            }
            let mut out = vec![0u8; size];
            match lz4_flex::block::decompress_into(block, &mut out) {
                Ok(n) if n == size => Ok(Cow::Owned(out)),
                _ => Err(DecodeError::Decompression),
            }
        }
    }
}
