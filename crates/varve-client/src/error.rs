use std::fmt;
use std::sync::Arc;

use varve_proto::error::{DecodeError, ErrorCode};

/// Why a client operation failed.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Error {
    /// Connecting failed.
    Io(Arc<std::io::Error>),
    /// The connection closed before the answer arrived. Whatever wasn't
    /// acknowledged was never promised (ADR 0010): the next request
    /// reconnects, and the caller may retry (at-least-once).
    Disconnected,
    /// The server didn't answer in time: connecting took longer than
    /// `ClientConfig::connect_timeout`, or a request longer than
    /// `ClientConfig::request_timeout`, on every attempt. Each time the
    /// connection was dropped and the request resent on a new one, as
    /// after a disconnect (ADR 0010), so the request may have been applied.
    Timeout,
    /// The server answered with an error code, for the whole request
    /// (`SHUTTING_DOWN`, `UNSUPPORTED_VERSION`) or for one topic
    /// (`UNKNOWN_TOPIC`, `CORRUPT_BATCH`, `BATCH_TOO_LARGE`,
    /// `CONSUMER_BUSY`, `CORRUPT_DATA`, or `NOT_OWNER` after the retries
    /// ran out). The client also gives `CONSUMER_BUSY` itself for a second
    /// live consumer of the same name on one client (ADR 0011).
    Server(ErrorCode),
    /// The offset is outside the topic's readable range, which starts at
    /// `log_start` (ADR 0011). The caller decides where to resume.
    OffsetOutOfRange {
        /// The topic's current `log_start_offset`.
        log_start: u64,
    },
    /// The server sent something that doesn't decode.
    Protocol(DecodeError),
    /// The server doesn't support version 0 of this API (`HANDSHAKE`).
    Unsupported { api_key: u16 },
    /// The server has no endpoint of the client's transport for this core
    /// (a Unix socket was asked for, but the server has no `uds_dir`).
    NoEndpoint { core: u16 },
}

impl Error {
    /// The protocol error code behind this error, if there is one.
    pub fn code(&self) -> Option<ErrorCode> {
        match self {
            Error::Server(c) => Some(*c),
            Error::OffsetOutOfRange { .. } => Some(ErrorCode::OffsetOutOfRange),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(Arc::new(e))
    }
}

impl From<DecodeError> for Error {
    fn from(e: DecodeError) -> Self {
        Error::Protocol(e)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::Disconnected => f.write_str("connection closed"),
            Error::Timeout => f.write_str("the server didn't answer in time"),
            Error::Server(c) => write!(f, "server error {c}"),
            Error::OffsetOutOfRange { log_start } => {
                write!(f, "offset out of range (log starts at {log_start})")
            }
            Error::Protocol(e) => write!(f, "malformed response: {e}"),
            Error::Unsupported { api_key } => {
                write!(f, "the server doesn't support API {api_key} at version 0")
            }
            Error::NoEndpoint { core } => {
                write!(f, "core {core} has no endpoint for this transport")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(&**e),
            _ => None,
        }
    }
}
