# 0007. O_DIRECT I/O and memory pool

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

The page cache adds an extra copy, makes memory use hard to predict (it
competes with applications on a memory-constrained edge box), and makes write
latency depend on kernel writeback. The bus wants deterministic memory use and
full control of its I/O.

## Decision

### O_DIRECT everywhere

- Segment files are opened with `O_DIRECT`. All reads and writes go through
  io_uring with block-aligned buffers, offsets and lengths. The block size is
  taken from `statx` (`stx_blksize`, or `STATX_DIOALIGN` where available) and
  is at least 4 KiB.

### Memory pool

- **Size:** the user sets `memory_pool_bytes` in the config.
- **Allocated once at startup** as aligned buffers. **There is no allocation on
  the produce or fetch hot path.**
- **Split evenly across cores** (ADR 0003). Each core's slice is shared-nothing,
  with no borrowing between cores.
- Each core's slice is divided into:
  - **write staging** (default 25%), where batches accumulate until the next
    flush;
  - **read cache** (default 75%), which is **tail-biased**: it keeps the most
    recent blocks of each owned topic, so tailing consumers are served from
    memory without touching disk. Catch-up readers do O_DIRECT reads into
    pool buffers, which are evicted first.
- **Backpressure:** when staging is full, produce requests **wait** (they
  aren't read from the socket) instead of failing.
- **Response buffers**, outside the pool: a fetch copies its batches
  **once**, from the read cache, a sync in flight or staging, into a
  buffer that becomes the response frame and is sent as it is. Each core
  recycles these buffers and keeps idle ones up to **32 MiB**, so serving
  allocates nothing once warm and the extra memory is bounded. (Serving
  straight from pool chunks would save that copy, but a chunk would then
  stay pinned until the socket write completes, which eviction and staging
  reuse would have to wait for.)

### Never rewrite durable bytes

O_DIRECT writes must cover whole blocks, but batches don't end on block
boundaries. Rewriting a partially filled tail block to append to it would mean
that a torn write after power loss could **destroy batches that were already
acknowledged**, which violates the core invariant on any device without
guaranteed atomic block writes (most eMMC, SD cards and consumer SSDs).

So:

- Each flush writes from the current write position to the **next block
  boundary**. If the last block is partially filled, the rest of it is filled
  with a **padding frame**: a batch header with the padding attribute bit set,
  `record_count = 0` and a valid CRC. Readers and recovery skip it.
- The next flush starts at a fresh block. **A block that has been written and
  synced is never written again.** The only exceptions are blocks that hold
  no data: blocks crash recovery zeroed past the logical end (ADR 0009),
  which later appends fill, and blocks an operator explicitly gives up with
  `--force-truncate`.
- If the gap is smaller than a batch header, it is zero-filled, and readers
  treat a sub-header gap before a block boundary as padding.
- So that rule is never ambiguous, **a batch header never starts within one
  header (59 bytes) of a block boundary**, inside a flush too: when the next
  batch would start there, the gap is zero-filled and the batch starts at the
  boundary. A header therefore always lies within a single block.

**Cost:** at most one partial block of padding **per flush**, not per batch.
Under load, each flush covers many blocks and the overhead is negligible.
Under group commit at its default 2 ms interval, the worst case is about
2 MB/s of padding per topic. In fsync-per-write mode each small write costs at
least one block of disk space, which is minor next to the flush latency that
mode already pays (ADR 0008).

## Alternatives considered

- *Buffered I/O + page cache:* rejected. Memory use is unpredictable and the
  kernel controls writeback.
- *Rewrite the tail block in place:* rejected. It loses acknowledged data on
  torn writes unless the hardware guarantees atomic writes.
- *Double-write the tail block to a scratch area:* rejected. More complex than
  padding and costs an extra write on every flush.
- *Global shared pool:* rejected because it would need cross-core
  synchronization (ADR 0003).

## Consequences

- Memory use is fixed and known at startup, which edge operators need.
- Tailing consumers never hit disk, and data is never copied through the page
  cache.
- Disk-space efficiency drops for low-rate, fsync-heavy topics because of
  padding.
- The bus implements its own caching, which is more code and is covered by
  ADR 0014.
