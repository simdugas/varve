# 0008. Durability modes

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

Edge workloads range from disposable telemetry, where speed matters most, to
alarms and billing events, which must never be lost. The cost of durability is
the device's flush latency, which varies widely: about 20 µs on NVMe with
power-loss protection, and 1–50 ms on SD/eMMC.

## Decision

The operator picks **one server-wide durability mode** in the config. It applies
to every topic and to the `__offsets` logs (ADR 0011). The ack semantics are
part of the protocol contract.

### `memory`: in-memory only

- Segments use the same batch and segment format (ADR 0005, 0006), held in
  in-memory segment buffers instead of files. The read, write and retention
  code paths are shared with the disk modes.
- **An ack means the batch is visible to consumers.**
- **Guarantee:** none across a process restart or crash. Everything is lost,
  including consumer offsets.
- **Memory cap:** a separate, hard `memory_mode_max_bytes`, outside the I/O
  pool (ADR 0007). Retention keeps usage below it in normal operation. If
  retention can't keep up, producers get backpressure (they wait).
- **Cost:** no I/O at all. Ack latency is network plus memcpy. This is the
  fastest mode.

### `group_commit`: one fsync covers many writes

- Batches are written to the active segment as they arrive (subject to
  ADR 0007 flushing). Each topic issues `fdatasync` when **either** the
  `interval` (default 2 ms) has elapsed since the oldest unsynced batch **or**
  the unsynced bytes exceed `max_pending_bytes` (default 1 MiB), whichever
  comes first.
- **At most one fsync is in flight per topic.** Batches that arrive during an
  fsync join the next one.
- **An ack is held until the fsync covering that batch has completed.**
- **Guarantee:** acknowledged data survives crashes and power loss.
- **Cost:** ack latency grows by up to `interval` plus one device flush.
  Throughput is close to `memory` mode because the flush cost is shared across
  every batch in the window. Padding overhead is at most one block per commit
  (ADR 0007).

### `fsync`: fsync on every write

- Each produce request's batches are written, then `fdatasync` is issued,
  and the request is acked when that completes. The write and the
  `fdatasync` are separate io_uring submissions, so concurrent requests on
  one topic may share an `fdatasync`; every ack still follows an
  `fdatasync` that covers its batches. A write that fails skips the
  writes after it and the `fdatasync`, and fails the log.
- Linking the writes and the `fdatasync` in io_uring (`IOSQE_IO_LINK`)
  was tried and left out (2026-12-08): it saves one round trip of a few
  microseconds against an `fdatasync` of milliseconds (an ext4 journal
  commit), measured no gain in this mode, and monoio exposes no linked
  submissions, so it needed a second ring per core beside monoio's. On
  a device whose flush takes tens of microseconds (NVMe with power-loss
  protection) the round trip is a larger share: revisit it there.
- **Guarantee:** acknowledged data survives crashes and power loss.
- **Cost:** every produce request pays one full device flush (about 20 µs to
  50 ms depending on the device), so throughput is limited to roughly
  `1 / flush_latency` requests per second per topic. At least one disk block is
  used per request because of padding (ADR 0007). Large client-side batches
  are the only way to get throughput in this mode.

### Visibility to consumers

In `group_commit` and `fsync` modes, `FETCH` returns only batches whose
covering fsync has completed, and the log end reported by `FETCH` and
`LIST_OFFSETS` is the durable end. A consumer therefore never processes, or
commits past, data that a crash could still lose. In `memory` mode every
appended batch is visible.

### Summary

| Mode           | Ack means                  | Survives crash | Ack latency            | Throughput limiter        |
|----------------|----------------------------|----------------|------------------------|---------------------------|
| `memory`       | visible                    | no             | network + memcpy       | CPU / memory bandwidth    |
| `group_commit` | durable                    | yes            | ≤ interval + 1 flush   | disk bandwidth            |
| `fsync`        | durable                    | yes            | 1 flush                | flushes/s × batch size    |

## Alternatives considered

- *Per-topic mode:* rejected for v1 in favor of one operational knob.
- *Per-request mode:* rejected. A durable batch could be queued behind an
  unsynced batch in the same file, which makes ordering and ack semantics
  confusing.
- *Ack before the group fsync (Kafka-default style):* rejected. That is
  periodic flushing, not durability, and violates the core invariant.

## Consequences

- One mode per server keeps ordering simple: a topic never interleaves synced
  and unsynced data.
- A deployment that needs both disposable and critical data runs two server
  instances with separate data directories and ports.
- `group_commit` is the recommended default.
