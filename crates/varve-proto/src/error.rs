use std::fmt;

/// Error codes carried in response headers and per-topic results
/// (ADR 0010). The numeric values are part of the wire format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum ErrorCode {
    None = 0,
    /// The receiving core doesn't own the topic; the owner's endpoint is
    /// included in the result.
    NotOwner = 1,
    /// The topic is not configured.
    UnknownTopic = 2,
    /// Unknown API, or no mutually supported version.
    UnsupportedVersion = 3,
    /// The producer's batch failed validation (e.g. CRC); nothing was stored.
    CorruptBatch = 4,
    /// The batch exceeds the server's `max_batch_bytes`.
    BatchTooLarge = 5,
    /// The offset is below the log start (deleted by retention) or past the end.
    OffsetOutOfRange = 6,
    /// Another session holds the consumer's lease.
    ConsumerBusy = 7,
    /// Stored data failed verification on read.
    CorruptData = 8,
    /// The server is shutting down.
    ShuttingDown = 9,
}

impl ErrorCode {
    /// Maps a wire value to a code.
    pub fn from_u16(v: u16) -> Result<Self, DecodeError> {
        Ok(match v {
            0 => ErrorCode::None,
            1 => ErrorCode::NotOwner,
            2 => ErrorCode::UnknownTopic,
            3 => ErrorCode::UnsupportedVersion,
            4 => ErrorCode::CorruptBatch,
            5 => ErrorCode::BatchTooLarge,
            6 => ErrorCode::OffsetOutOfRange,
            7 => ErrorCode::ConsumerBusy,
            8 => ErrorCode::CorruptData,
            9 => ErrorCode::ShuttingDown,
            other => return Err(DecodeError::UnknownErrorCode(other)),
        })
    }

    /// Upper-case protocol name, e.g. `NOT_OWNER`.
    pub fn name(self) -> &'static str {
        match self {
            ErrorCode::None => "NONE",
            ErrorCode::NotOwner => "NOT_OWNER",
            ErrorCode::UnknownTopic => "UNKNOWN_TOPIC",
            ErrorCode::UnsupportedVersion => "UNSUPPORTED_VERSION",
            ErrorCode::CorruptBatch => "CORRUPT_BATCH",
            ErrorCode::BatchTooLarge => "BATCH_TOO_LARGE",
            ErrorCode::OffsetOutOfRange => "OFFSET_OUT_OF_RANGE",
            ErrorCode::ConsumerBusy => "CONSUMER_BUSY",
            ErrorCode::CorruptData => "CORRUPT_DATA",
            ErrorCode::ShuttingDown => "SHUTTING_DOWN",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// Why a byte sequence could not be decoded. Decoders return this instead of
/// panicking, whatever the input (ADR 0014).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeError {
    /// The input ended before the value was complete.
    Truncated,
    /// A varint is longer than 10 bytes or does not fit in 64 bits.
    VarintOverflow,
    /// `batch_len` is 0: pre-allocated zero space, the logical end of the log
    /// (ADR 0009).
    EndOfLog,
    /// `batch_len` is below the header size, or disagrees with the buffer.
    BadBatchLength(u32),
    UnknownMagic(u8),
    /// The stored CRC32C does not match the batch contents.
    CrcMismatch {
        /// CRC found in the header.
        stored: u32,
        /// CRC computed over the bytes.
        computed: u32,
    },
    /// Reserved attribute bits are set.
    ReservedAttributes(u16),
    /// Reserved or unknown compression codec.
    UnknownCodec(u8),
    /// A padding frame with records, compression or the control bit.
    InvalidPadding,
    /// The compressed records section is corrupt.
    Decompression,
    /// A record's length prefix, field lengths or offset delta are invalid.
    MalformedRecord,
    /// The number of decoded records differs from `record_count`.
    RecordCountMismatch,
    /// A protocol frame declares a length above the receiver's limit.
    FrameTooLarge(u32),
    /// A string field is not valid UTF-8.
    InvalidUtf8,
    /// A message body has bytes left over after decoding.
    TrailingBytes,
    /// An error code not defined by this protocol version.
    UnknownErrorCode(u16),
    /// An enum or flag field holds an undefined value.
    InvalidValue,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::Truncated => f.write_str("input truncated"),
            DecodeError::VarintOverflow => f.write_str("varint overflows 64 bits"),
            DecodeError::EndOfLog => f.write_str("end of log (batch_len 0)"),
            DecodeError::BadBatchLength(n) => write!(f, "invalid batch_len {n}"),
            DecodeError::UnknownMagic(m) => write!(f, "unknown batch magic {m}"),
            DecodeError::CrcMismatch { stored, computed } => {
                write!(
                    f,
                    "crc mismatch: stored {stored:#010x}, computed {computed:#010x}"
                )
            }
            DecodeError::ReservedAttributes(a) => {
                write!(f, "reserved attribute bits set: {a:#06x}")
            }
            DecodeError::UnknownCodec(c) => write!(f, "unknown compression codec {c}"),
            DecodeError::InvalidPadding => f.write_str("invalid padding frame"),
            DecodeError::Decompression => f.write_str("corrupt compressed records"),
            DecodeError::MalformedRecord => f.write_str("malformed record"),
            DecodeError::RecordCountMismatch => f.write_str("record count mismatch"),
            DecodeError::FrameTooLarge(n) => write!(f, "frame of {n} bytes exceeds the limit"),
            DecodeError::InvalidUtf8 => f.write_str("string is not valid UTF-8"),
            DecodeError::TrailingBytes => f.write_str("trailing bytes after message"),
            DecodeError::UnknownErrorCode(c) => write!(f, "unknown error code {c}"),
            DecodeError::InvalidValue => f.write_str("invalid field value"),
        }
    }
}

impl std::error::Error for DecodeError {}
