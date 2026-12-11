# 0009. Crash recovery

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

After a crash or power loss, the tail of the log may contain a partially
written batch. Recovery must remove partial writes without ever discarding
acknowledged data, and must finish quickly on edge hardware.

## Decision

### One recovery path

- **Every startup runs recovery.** There is no clean-shutdown marker that
  skips it. The cost is bounded at one sequential O_DIRECT read of the last
  segment per topic, and having a single path means one less way to get
  recovery wrong.
- `memory` mode has nothing to recover.

### Startup interlock

A killed server's io_uring writes can complete after the process is
reaped. Recovery must not read the last segment before they complete,
or it may treat as the log end a block that one of them later fills.
The data-dir lock (ADR 0001) is therefore tied to the lifetime of the
server's rings, not of its process: every core registers the locked
`<data_dir>/varved.lock` descriptor in its io_uring
(`IORING_REGISTER_FILES`). The kernel releases a ring's registered
files only after every request on that ring has completed, so the lock
is free only once no write of the previous server can still land.
Startup waits up to 10 seconds for the lock, logging that it waits,
before recovery runs. If the lock is still held then, the server
refuses to start, as for a live server.

- The wait is fixed, not a config key, and covers every restart: after a
  `SIGKILL`, a crash or a clean exit (a drained ring frees quickly).
- Registration happens on each core before it recovers or serves
  anything; if it fails, the server refuses to start rather than run
  without the interlock.
- This relies on long-standing kernel behavior (registered files are
  dropped in `io_ring_ctx_free`), not a documented guarantee.

### Scope: the last segment only

The roll protocol (ADR 0005) fsyncs a segment fully before creating its
successor, so **only the last segment of each topic can contain a torn
write**. Closed segments are trusted for structure; their CRCs are still
verified on read.

### Scan algorithm (per topic, per core, in parallel across topics)

Starting at position 0 of the last segment, with the expected offset `X`
initially the segment's base offset:

1. If the position is within one header (59 bytes) of the next block
   boundary, it is a sub-header gap (ADR 0007): skip to the boundary.
2. Read the header. If `batch_len == 0` **at a block boundary** (pre-allocated
   zero space, ADR 0005), this is the **logical end of the log**. Stop. A zero
   header in the middle of a block is invalid.
3. If it is a padding frame, skip to the next block boundary (the frame must
   end exactly there).
4. Validate: `magic` is known, `batch_len` is within bounds and the segment,
   the CRC matches, and `base_offset` equals `X`.
5. Valid: set `X = base_offset + record_count`, advance and continue.
   Invalid: go to **classification**.

### Classification of an invalid batch

A torn write only affects data written since the last completed
`fdatasync`, and ADR 0007 puts that data in blocks that held nothing before
(blocks are never rewritten, and recovery zeroes stale blocks, see below).
Under block-granular tearing, a block that didn't reach the media is still
**all zeros**, so a torn write always leaves a zero block behind. Recovery
uses this to tell a torn tail from corruption:

- **Torn-write evidence:** the stop was the logical end (a zero header at a
  block boundary), or the invalid batch has a readable header with
  `base_offset == X` and a sane length, and one of the blocks it covers after
  the block holding its header is all zeros **and comes before any later
  valid batch**. (In a real torn write no batch starts inside the torn batch's
  own extent. A corrupted `batch_len` that stretches a batch into the zero
  space after the log would otherwise pass for one.)
- **Mid-log corruption:** there is **no** torn-write evidence and a valid
  (CRC-correct, non-padding) batch with `base_offset >= X` starts at some later
  block boundary of the segment. That isn't a torn write; it is media or
  software corruption of data that may have been acknowledged. **The server
  refuses to start**, reporting the topic, segment, position and the offset
  range affected (`X` up to the later valid batch).
  - The operator may restart with **`--force-truncate <topic>`** to truncate at
    the first invalid batch, explicitly accepting the loss. The flag applies to
    that one run only. The server refuses to start if a name given is neither
    a configured topic nor `__offsets`. Committed offsets above the
    truncated end are lowered to it (ADR 0011).
- **Corrupt tail:** anything else. This is a torn write (or damage to the very
  last batch) and was **never acknowledged**, because acks follow fsync.
  **Truncate** at the invalid position and continue startup.

Searching for `base_offset == X` alone would never match after a corrupt batch
(every later batch starts above `X`), and searching for `>= X` without the
torn-write evidence would refuse to start after an ordinary power loss whenever
a surviving block of the torn flush happens to begin with a batch. Producers
can't append empty batches, so offsets strictly increase between batches.

**Known blind spots:** corruption is classified as a torn tail, and the data
after it truncated, when it looks exactly like a lost block. That happens
when a block of acknowledged data reads back as all zeros (a zeroed media
block, or a batch whose own data contains a whole block of zero bytes and is
also corrupted). Detecting these would need flush markers in the format.

### Truncation

Truncating at position `P`:

- If `P` is inside a block, that block is rewritten with its valid prefix
  followed by padding (ADR 0007) from `P` to the boundary. For a torn tail the
  block was never covered by a completed `fdatasync`, so it holds no
  acknowledged data. Under `--force-truncate` it may, and rewriting it is part
  of the loss the operator accepted.
- Every non-zero block after that is zeroed. This also applies when the scan
  stopped cleanly at the logical end: stale blocks left by an earlier torn
  write must not survive, or a later crash could make them look like part of
  the log.
- Then `fdatasync`, before any new append. The next append starts at the
  block boundary after `P`.

### After the scan

- The topic's next offset is the last valid batch's `base_offset +
  record_count` (or the segment's base offset if it holds no batch).
- The sparse index of the last segment is rebuilt if it is missing or points
  past the valid end (ADR 0005).
- The `__offsets` logs are recovered the same way, then replayed from their
  last snapshot (ADR 0011).

## Alternatives considered

- *Truncate at the first bad CRC unconditionally:* rejected. It could silently
  delete acknowledged batches after a corrupted one.
- *Clean-shutdown marker to skip the scan:* rejected. It creates a second path
  that is rarely exercised, and the scan is cheap.
- *Full scan of all segments at startup:* rejected because of startup time.
  Closed segments are guaranteed complete by the roll protocol.

## Consequences

- Acknowledged data is never discarded silently. Losing it always takes an
  explicit operator decision.
- Startup time is O(last segment size) per topic, parallel across cores.
- Corruption in closed segments surfaces at read time (`CORRUPT_DATA` to the
  consumer, plus a log line), not at startup.
