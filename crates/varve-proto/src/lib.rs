//! Wire and on-disk formats for Varve.
//!
//! This crate is the single source of truth for every byte format shared by
//! the server and clients (ADR 0015). It performs no I/O and depends on no
//! runtime.

pub mod batch;
pub mod compression;
pub mod crc32c;
pub mod error;
pub mod protocol;
pub mod record;
pub mod varint;
