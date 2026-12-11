# 0011. Consumer offsets

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

Consumers must resume where they left off after reconnecting or after a server
restart. The requirement is that offsets are **stored in the log itself**,
reusing the log's durability and recovery machinery instead of a separate
store.

## Decision

### Consumer identity

- A consumer is a **name, scoped to a topic**, with exactly one committed
  offset. There are no consumer groups and no load balancing of one topic
  across readers.
  - Leases belong to connections, and a `varve-client` `Client` and its
    clones share connections. The client therefore enforces the rule
    itself: a second live `Consumer` for the same (topic, name) on one
    `Client` gets `CONSUMER_BUSY` until the first is dropped.
- **The empty name is an anonymous reader.** A `FETCH` with an empty
  consumer name takes no lease, so any number of anonymous readers can read
  a topic at once (`varve consume` without `--name`). It has no committed
  offset to resume from: a commit under the empty name is meaningless, and
  clients must not send one.
- **One active session per name.** The owning core grants an in-memory
  **lease** (default 30 s, configurable), renewed implicitly by any `FETCH` or
  `COMMIT`. A second session for the same name gets `CONSUMER_BUSY` until the
  lease expires, or until the holding connection closes, which releases its
  leases at once. Leases aren't persisted, so all are free after a restart.

### Storage: a per-core `__offsets` log

- **Each core has its own internal `__offsets` log** (`<data_dir>/offsets/core-<i>/`),
  holding commits only for the topics that core owns. This keeps piggybacked
  commits core-local.
- It uses the same segment, batch, recovery and O_DIRECT machinery as topic
  logs. Commit records use the control-batch attribute (ADR 0006), with key
  `(topic, consumer)` and value `offset u64`.
- It **follows the server-wide durability mode** (ADR 0008). A commit is acked
  under the same rule as a produce: visible in `memory` mode, and after the
  covering fsync in `group_commit` and `fsync` modes.
- **Snapshot on roll:** when an `__offsets` segment rolls, the first batch
  written to the new segment is a **snapshot of all current offsets** for that
  core. So:
  - retention may delete any `__offsets` segment older than the latest
    snapshot without losing state;
  - startup replays only from the last snapshot.
- The `__offsets` log rolls at a small size (default 4 MiB) to bound replay
  time.

### Commit semantics

- **Commits are explicit**, made by the client. Committing `N` means "every
  offset `< N` has been processed".
- A commit can be **piggybacked on `FETCH`** (`commit=N`, then fetch from `N`)
  for one round trip per poll, or sent as a standalone `COMMIT`.
- A commit above the topic's readable end is rejected with
  `OFFSET_OUT_OF_RANGE`.
- To resume, a consumer reads its committed offset with `LIST_OFFSETS`
  (ADR 0010), which takes a consumer name and returns its committed offset
  per topic, or none if it has never committed.
- The server never auto-commits on fetch, because that would break
  at-least-once.

### Startup and reassignment

- On startup, every core recovers and replays **every** core's `__offsets` log
  (including those of cores that no longer exist) and keeps the entries for
  the topics it now owns. A topic that moved to a different core after a
  config change keeps its consumer offsets. When logs disagree about a
  consumer, the entry with the latest server `append_ts` wins. Offsets of a
  topic removed from the config are kept by core 0, so its consumers resume
  if the topic comes back (ADR 0004: removing a topic deletes nothing).
- Before serving, each core writes a snapshot of the offsets it owns into its
  own `__offsets` log and makes it durable. So a moved topic's offsets are in
  its new owner's log before its old owner's next snapshot drops them.
- Once every core has done so, the `__offsets` logs of cores that no longer
  exist are deleted, oldest segment first, then their directories, and the
  `offsets/` directory is fsynced. A crash midway leaves part of a log,
  which the next startup replays as before; its entries are older than
  the live cores' snapshots, which win.
- After replay, a committed offset above its topic's log end is lowered to
  the log end, with a `warn` naming the topic, the consumer and both
  offsets. That happens after `--force-truncate` (ADR 0009), or when a
  topic's data directory was deleted and the topic declared again. The
  lowered offset is in the startup snapshot, so it is durable before the
  core serves. Moving a consumer back only makes it reprocess records
  (at-least-once); leaving it above the end would make it skip the records
  later written at the reused offsets.

### Out-of-range offsets

- If a committed or requested offset is below the topic's `log_start_offset`
  (deleted by retention, ADR 0012), `FETCH` returns **`OFFSET_OUT_OF_RANGE`**
  with the current log start. The client decides where to resume; the server
  never skips ahead silently.
- A requested offset above the readable end gets the same error, and so
  does a commit above it (see Commit semantics).
- A commit piggybacked on `FETCH` is applied before the fetch, and a
  rejected commit stops the request. So when a `FETCH` carrying a commit
  fails with `OFFSET_OUT_OF_RANGE`, the commit was either applied or
  invalid. Either way the client drops it and doesn't resend it.

## Alternatives considered

- *Commit records interleaved in each data topic:* rejected. Retention would
  delete commits along with data, and every consumer would have to skip them.
- *A single global `__offsets` topic:* rejected. Every piggybacked commit would
  cross cores (ADR 0003).
- *Always fsync offsets regardless of mode:* rejected. It is pointless in
  `memory` mode, where the data itself doesn't survive.
- *Consumer groups with partition assignment:* rejected because there are no
  partitions (ADR 0004).

## Consequences

- Offsets get exactly the durability of the data they refer to.
- There is no separate key-value store to build, verify or recover.
- Snapshot size is proportional to the number of consumers per core, which is
  small on the edge.
