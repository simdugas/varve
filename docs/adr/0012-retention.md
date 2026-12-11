# 0012. Retention

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

Edge storage is finite, so old data must be removed by size or age. Retention
work (directory scans, `close`, `unlink` on large files) can stall for
milliseconds and must never sit on the produce or fetch path.

## Decision

### Policy (per topic, both optional)

- `retention_bytes`: total size of the topic's segments.
- `retention_age`: maximum age of data.
- Both limits are **approximate ("-ish")**: retention deletes **whole closed
  segments only**, so usage can exceed a limit by about one segment.

### Age is measured by server time

- A segment's age is measured from the **`append_ts` of its newest batch**
  (ADR 0006), which is server time at append. Producer event timestamps are
  ignored, because edge devices often have unsynced or bogus clocks.
- The server makes `append_ts` non-decreasing within a topic
  (`max(now, last_append_ts)`), so a backwards clock step can't reorder
  retention.

### Threading and ownership

1. Each data-plane core owns its topics' segment lists and **publishes a
   read-only metadata snapshot** after each roll or retention change. For each
   segment: base offset, size, newest `append_ts`, and whether it is closed.
2. The **retention thread** (ADR 0003: unpinned, low priority) wakes every
   `retention_check_interval` (default 30 s), evaluates the policies against
   the snapshots, and sends **"drop segments with base < X"** to the owning
   core over its SPSC channel.
3. The owning core advances `log_start_offset`, removes the segments from its
   list, evicts their read-cache blocks, and, **once in-flight reads on them
   have drained (refcount reaches zero)**, hands their file descriptors back to
   the retention thread.
   - The refcount may be the topic's FIFO lock: the drop takes it for
     writing, so it waits out every in-flight read on the topic. This holds
     only while every read runs under that lock. Any change that lets reads
     run outside it (such as splitting the lock so `fdatasync` doesn't block
     appends) must bring a real per-segment refcount in the same change.
4. The retention thread does the slow `close` and `unlink`, then `fsync`s the
   topic directory.

### Age-triggered rolls

- Rolling is by size only (ADR 0005), so a low-traffic topic's active segment
  could otherwise stay open forever and never expire.
- When the **oldest** data in a topic's active segment exceeds
  `retention_age`, the retention thread **asks the owning core to roll** it.
  On the next check the segment is closed and can be deleted.

### Bounds on overshoot

- **Size:** at most `retention_bytes + segment_bytes`, plus one check interval
  of ingest.
- **Age:** at most `retention_age + 2 × retention_check_interval`.

### Interaction with consumers

- A consumer whose offset falls below `log_start_offset` gets
  `OFFSET_OUT_OF_RANGE` (ADR 0011).
- `__offsets` logs are retained by snapshot: segments older than the latest
  snapshot are deletable (ADR 0011).
- In `memory` mode the same policy applies to in-memory segments. The hard
  `memory_mode_max_bytes` cap is enforced by backpressure (ADR 0008).

## Alternatives considered

- *Retention on the data-plane threads:* rejected. `unlink` of large files can
  block for milliseconds.
- *Retention by producer timestamps:* rejected because edge clocks are
  unreliable.
- *Time-based rolling as a config option:* rejected. Age-triggered rolls cover
  the only case where it matters.
- *Exact limits by truncating within segments:* rejected. It breaks
  immutability and needs a format change.

## Consequences

- No retention I/O or syscalls run on the data-plane threads. Their only work
  is a list update and a channel message.
- Deleting a segment never races with a reader, thanks to the refcount.
- Limits are not exact, by design, and operators must size disks with one
  segment of headroom per topic.
