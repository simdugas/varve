pub mod backend;
mod budget;
mod buf;
mod file;
mod hook;
mod index;
mod log;
mod pool;
mod recovery;
mod segment;

use std::fmt;
use std::io;

use varve_proto::error::DecodeError;

pub use backend::{Backend, BackendFile, MemoryBackend, MemoryFile};
pub use budget::{Reservation, SegmentBudget};
pub use buf::AlignedBuf;
pub use file::{FileBackend, FsFile};
pub(crate) use file::{has_segments, remove_log_dir};
pub use hook::{HookDir, HookFile, StorageHook};
pub use log::{DroppedSegment, Log, SyncJob};
pub use pool::{Pool, PoolConfig, PoolStats};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentInfo {
    pub base_offset: u64,
    pub bytes: u64,
    pub oldest_ts: Option<i64>,
    pub newest_ts: Option<i64>,
    pub closed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogConfig {
    /// Size of a segment, pre-allocated when it is created. A multiple of
    /// the backend's block size, at most 4 GiB.
    pub segment_bytes: u64,
    pub index_interval: u32,
    pub force_truncate: bool,
}

impl Default for LogConfig {
    fn default() -> Self {
        LogConfig {
            segment_bytes: 64 << 20,
            index_interval: 4096,
            force_truncate: false,
        }
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub enum StorageError {
    /// The backend failed. After a failed write or sync the log's state on
    /// disk is unknown and the topic should be considered failed.
    Io(io::Error),
    InvalidConfig(&'static str),
    InvalidBatch(DecodeError),
    /// A produced batch has no records. Empty batches would make offsets
    /// non-increasing, which crash recovery relies on (ADR 0009).
    EmptyBatch,
    BatchTooLarge {
        len: usize,
        max: u64,
    },
    /// The core's write staging is full (ADR 0007). Nothing was appended:
    /// retry once a sync has freed staging. The caller turns this into
    /// backpressure by not reading more produce requests meanwhile.
    StagingFull,
    /// A roll needs a new segment and the log's [`SegmentBudget`] has no
    /// room for it (`memory_mode_max_bytes`, ADR 0008). Nothing changed:
    /// retry once retention has released dropped segments.
    MemoryFull,
    /// An earlier write, sync or roll failed or was cancelled, so the log's
    /// state on disk is unknown. The topic is failed until the server
    /// restarts and recovery runs (ADR 0009).
    Failed,
    OffsetOutOfRange {
        log_start: u64,
        next: u64,
    },
    CorruptData {
        segment: u64,
        position: u64,
    },
    /// Recovery found an invalid batch followed by valid data, so it can't
    /// be a torn write. The server must refuse to start (ADR 0009).
    MidLogCorruption {
        segment: String,
        position: u64,
        offset: u64,
        resumes_at: u64,
    },
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StorageError::Io(e) => write!(f, "storage I/O error: {e}"),
            StorageError::InvalidConfig(why) => write!(f, "invalid log config: {why}"),
            StorageError::InvalidBatch(e) => write!(f, "invalid batch: {e}"),
            StorageError::EmptyBatch => f.write_str("batch has no records"),
            StorageError::BatchTooLarge { len, max } => {
                write!(f, "batch of {len} bytes exceeds the limit of {max}")
            }
            StorageError::StagingFull => f.write_str("write staging is full"),
            StorageError::MemoryFull => f.write_str("the memory-mode segment budget is full"),
            StorageError::Failed => {
                f.write_str("the log failed after an I/O error; restart to recover")
            }
            StorageError::OffsetOutOfRange { log_start, next } => {
                write!(f, "offset out of range [{log_start}, {next}]")
            }
            StorageError::CorruptData { segment, position } => {
                write!(f, "corrupt data in segment {segment} at byte {position}")
            }
            StorageError::MidLogCorruption {
                segment,
                position,
                offset,
                resumes_at,
            } => write!(
                f,
                "mid-log corruption in {segment} at byte {position}: the batch at offset \
                 {offset} is invalid but valid data resumes at offset {resumes_at}; \
                 truncating would lose offsets {offset} and up (restart with \
                 --force-truncate to accept the loss)"
            ),
        }
    }
}

impl std::error::Error for StorageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StorageError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for StorageError {
    fn from(e: io::Error) -> Self {
        StorageError::Io(e)
    }
}
