# 0005. Segmented log storage

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

Each topic is an append-only sequence of record batches. Retention must remove
old data cheaply, recovery must be bounded in time, and consumers must be able
to seek to any offset quickly.

## Decision

### Offsets

- **Logical, monotonic `u64` offsets per topic**, one per record. A batch
  occupies `[base_offset, base_offset + record_count)`.
- Byte positions never leak to clients, so the storage layout can change
  without breaking the protocol.

### Segments

- A topic's log is a sequence of segment files:
  `<topic_dir>/<base_offset:020>.log`, where `base_offset` is the first offset
  in the segment.
- Exactly one **active** segment per topic accepts appends; all others are
  **closed** and immutable.
- **Rolling is by size only** (`segment_bytes`, default 64 MiB, per topic). The
  only exception is a roll requested by retention for age-based expiry
  (ADR 0012).
- **Pre-allocation:** a new segment is created with `fallocate` at its full
  `segment_bytes`. `fdatasync` then never has to persist a file-size change,
  which makes it noticeably cheaper on ext4/xfs. A zeroed batch header
  (`batch_len == 0`) marks the logical end of data (ADR 0009). When a segment
  is closed, the file is truncated to its real length.

### Roll protocol (ordering is a correctness requirement)

1. Flush and **`fdatasync` the current active segment.**
2. Truncate it to its logical length and `fdatasync` again.
3. Create and `fallocate` the new segment, `fdatasync` it so its
   pre-allocated size is durable, then `fsync` the topic directory.
4. Only then append to the new segment.

So every segment except the last is fully durable, and **only the last segment
can contain a torn write**. Crash recovery relies on this (ADR 0009).

### Index

- Each segment has a **sparse index** `<base_offset:020>.idx`: an entry
  `(relative_offset u32, file_position u32)` every 4 KiB of segment data
  (aligned with the block size). The interval is fixed, not a config key.
- The index is **derived data**. It is never fsynced, and it is rebuilt by
  scanning the segment when missing or inconsistent (any entry beyond the
  validated end, or not landing on a batch boundary).
- Lookup: binary-search the segment list by base offset, binary-search the
  index, then scan forward at most one index interval.

## Alternatives considered

- *Byte-position offsets:* rejected. They leak the layout and break when
  padding or format changes.
- *Time-based rolling as a config option:* rejected in favor of size-only,
  with age-triggered rolls owned by retention.
- *Durable (fsynced) indexes:* rejected. They double the fsync cost for data
  that can be rebuilt.

## Consequences

- Retention deletes whole files, which is cheap and needs no compaction.
- Recovery work is bounded by one segment (ADR 0009).
- Retention is approximate to within one segment (ADR 0012).
- Pre-allocated space counts toward disk usage before data is written.
