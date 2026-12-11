# Retention and sizing

## Retention

Each topic can have a size limit, an age limit, both, or neither
([ADR 0012](https://github.com/simdugas/varve/blob/main/docs/adr/0012-retention.md)):

```toml
[[topic]]
name = "telemetry"
retention_bytes = "4GiB"   # keep about this much
retention_age = "7d"       # keep about this long
```

- **Neither set means keep everything**: the topic grows until the disk is
  full. Then writes fail and the topic stops until a restart
  ([Recovery](recovery.md#when-a-topic-fails-at-runtime)).
- Retention deletes **whole closed segments only**, oldest first, so limits
  are approximate.
- A separate low-priority thread checks every
  `retention_check_interval` (default 30 s). Deleting files never runs on
  the threads serving clients.
- **Age is server time** at append, not the producer's timestamp: a
  segment expires when its newest record is older than `retention_age`. A
  quiet topic's active segment is closed once its oldest record is older
  than `retention_age`, so it can expire too.
- **Retention ignores consumers.** A consumer that falls behind past the
  deleted segments gets `OFFSET_OUT_OF_RANGE` with the new log start, and
  the client decides where to resume ([ADR 0011](https://github.com/simdugas/varve/blob/main/docs/adr/0011-consumer-offsets.md)).
  `varve consume --name <n>` fails with that error; rerun it with
  `--from earliest` to skip to the oldest record left. Watch
  `consumer_lag` ([Observability](observability.md#stats)) to catch slow
  consumers before that happens.

How far a topic can go over its limits:

| Limit | Worst case |
|-------|------------|
| `retention_bytes` | `retention_bytes` + one `segment_bytes`, plus what is written during one check interval |
| `retention_age` | `retention_age` + 2 × `retention_check_interval` |

`retention_bytes` counts data written (block padding included), not the
pre-allocated file size. The size check counts the active segment's data
too, but never deletes it.

## Disk

Per topic, plan for:

```text
disk ≈ retention_bytes + segment_bytes (the active segment is pre-allocated in full)
       + ingest during one retention_check_interval
       + index files (8 bytes per 4 KiB of data, about 0.2 %)
```

- **Every segment is pre-allocated** with `fallocate` at its full
  `segment_bytes` when it is created ([ADR 0005](https://github.com/simdugas/varve/blob/main/docs/adr/0005-segmented-log-storage.md)),
  so a topic uses one full segment of disk even when empty. Closed
  segments are truncated to their real length. Ten topics at the default
  64 MiB take 640 MiB before the first record.
- On small storage, lower `segment_bytes` (for example 8 or 16 MiB): it
  shrinks both the pre-allocation and the retention overshoot. The costs
  are more files and more frequent segment rolls, each of which costs a
  couple of extra flushes. It must stay at least `max_batch_bytes` + 4 KiB.
- **Consumer offsets** (`<data_dir>/offsets/core-<i>/`): each core's log
  rolls at `offsets_segment_bytes` (default 4 MiB) and keeps everything
  from its latest snapshot, so count two or three segments per core,
  8–12 MiB each at the default.
- Leave free space for the filesystem itself. A full disk fails the
  topics that hit it.

### Padding on SD and eMMC

Varve never rewrites a block it has synced, so each flush pads its last
partial block, usually 4 KiB
([ADR 0007](https://github.com/simdugas/varve/blob/main/docs/adr/0007-odirect-io-and-memory-pool.md)). Under steady load
this is negligible, because a flush covers many blocks. It matters for a
**trickle of small records**, where nearly every flush carries less than a
block:

| Mode | Padding, worst case |
|------|---------------------|
| `group_commit` | one block per flush per topic: with a 4 KiB block and the default 2 ms `interval`, up to about **2 MB/s per topic**, even if the records are tiny |
| `fsync` | at least one block per produce request |
| `memory` | the same as `group_commit`, in memory instead of on disk |

For example, a sensor sending one 100-byte record every 2 ms in
`group_commit` mode writes 50 KB/s of data but up to 2 MB/s to the disk:
about 175 GB a day. On SD cards and eMMC that is wear as well as space,
and it is counted in `retention_bytes`.

To cut it:

- **Raise `group_commit.interval`.** Padding is at most one block per
  interval per topic: 50 ms caps it at about 80 KB/s per topic, 200 ms at
  about 20 KB/s. Ack latency grows by the same amount.
- **Batch in the producer.** A longer linger (`varve produce --linger`,
  `ProducerConfig::linger`) sends fewer, larger batches.
- **Use fewer topics** for low-rate streams: padding is per topic.
- Avoid `fsync` mode for low-rate, small-record traffic.

The `flush_padding_bytes` counter shows how much padding each topic has
written since startup ([Observability](observability.md#per-topic));
compare it with `produce_bytes`.

## Memory

`varved`'s memory use is mostly fixed at startup:

- **The I/O pool**, `memory_pool_bytes` (default 8 MiB per core, at least
  64 MiB), allocated once at startup and split evenly between cores. Each
  core's share is 25 % write staging (batches waiting for their flush) and
  75 % read cache (the most recent data of its topics, so tailing consumers
  never read the disk). Catch-up readers read into the cache too and are
  evicted first.
  - Each core's staging must hold one batch of `max_batch_bytes` plus
    64 KiB; startup checks it.
  - When a core's staging is full, its producers wait (backpressure), and
    `backpressure_waits` and `pool_staging_full` count it. A larger pool
    absorbs bigger bursts.
  - A cache too small for your consumers shows as a low hit ratio
    (`pool_cache_hits` against `pool_cache_misses`).
- **Per connection**, small read and write buffers. **Per segment**, its
  sparse index in memory (8 bytes per 4 KiB of data).
- **`memory` mode:** topic data, up to `memory_mode_max_bytes` more (see
  below).

### Memory mode

In `memory` mode, topic data and consumer offsets are held in memory
segments with the same format as on disk, on top of the I/O pool
([ADR 0008](https://github.com/simdugas/varve/blob/main/docs/adr/0008-durability-modes.md)).

- **`memory_mode_max_bytes`** (default 1 GiB) is a hard cap, counted in
  whole segments: a segment reserves its full `segment_bytes` when it is
  created (its memory is used as data arrives), and frees it when
  retention deletes it.

- When a topic needs a new segment and the cap is reached, **producers
  wait** (backpressure) while the server asks retention to run at once.
  Without a retention policy that can free space, **they wait forever**:
  every topic in `memory` mode needs `retention_bytes` or `retention_age`.
  Startup logs a warning for each one that has neither (it still starts):

  ```text
  <timestamp> WARN  main topic "telemetry" has no retention policy in memory mode: once memory_mode_max_bytes is reached, producers wait forever
  ```

- Startup checks that the cap holds every topic's active segment, every
  core's offsets segment, and one more of the largest, so at least one
  roll can happen:
  `sum(segment_bytes) + cores × offsets_segment_bytes + max(segment_bytes, offsets_segment_bytes)`.

- To size it so producers never wait in normal operation, budget each
  topic's retention limit plus one segment of overshoot, plus the offsets
  logs:

  ```text
  memory_mode_max_bytes ≥ Σ over topics (retention_bytes + 2 × segment_bytes)
                          + cores × 3 × offsets_segment_bytes
  ```

  With `retention_age` only, estimate the bytes the topic receives in that
  age instead of `retention_bytes`. Retention runs every
  `retention_check_interval`, so a fast topic also needs room for one
  interval of ingest; lowering the interval in `memory` mode is cheap.

- Small `segment_bytes` make the cap finer-grained: memory is reserved and
  freed one segment at a time.

The process's total memory in `memory` mode is roughly
`memory_pool_bytes + memory_mode_max_bytes` plus a small fixed overhead.
