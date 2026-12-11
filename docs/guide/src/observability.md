# Observability

Varve has two things to watch: log lines on stderr, and counters served by
the `STATS` request, which `varve stats` prints
([ADR 0013](https://github.com/simdugas/varve/blob/main/docs/adr/0013-shutdown-and-observability.md)). There's no HTTP
or Prometheus endpoint in the server; an exporter would be a separate
program polling `STATS`.

## Logs

One plain-text line per event, on stderr. Collection is left to the host:
under systemd they go to the journal (`journalctl -u varved`).

```text
2026-12-07T20:32:44.234Z INFO  core-0 serving on 127.0.0.1:7400
2026-12-07T20:32:44.234Z INFO  main started 2 cores in GroupCommit mode, 2 topics
```

Fields, separated by single spaces:

1. **Timestamp:** UTC, RFC 3339 with milliseconds.
2. **Level:** `ERROR`, `WARN`, `INFO` or `DEBUG` (padded to five
   characters).
3. **Thread:** `core-<i>` for a data-plane core; `main` for every other
   thread (startup, signals, retention).
4. **Message.**

`log_level` in the config (default `info`) sets the lowest level written:

| Level | What it shows |
|-------|---------------|
| `error` | Failures: startup errors, a topic failing after an I/O error, a forced shutdown. |
| `warn` | Problems the server works around: a malformed request closing its connection, corrupt data found on read, retention failing to delete a file, a failed CPU pin. |
| `info` | Lifecycle: each core serving, `started`, shutdown steps, `stopped`. Nothing per request. |
| `debug` | Also each connection opened and closed. Verbose on busy servers. |

Nothing above `debug` is logged per produce or fetch.

### Lines worth alerting on

| Line | Meaning | What to do |
|------|---------|------------|
| `ERROR … topic <t>: <error>; the topic is failed until a restart runs recovery` | A write or `fdatasync` failed (I/O error, disk full). The topic takes no more requests. | Fix the cause, restart. See [Recovery](recovery.md#when-a-topic-fails-at-runtime). |
| `ERROR main core <i>: topic "<t>": mid-log corruption in …` (at startup) | Startup refused: stored data is damaged. | See [Recovery](recovery.md#mid-log-corruption-the-server-refuses-to-start). |
| `WARN  core-<i> topic <t>: corrupt data in segment <base> at byte <pos>` | A consumer hit a damaged batch in a closed segment and got `CORRUPT_DATA`. | Check the device. The consumer can skip past it with an explicit offset. |
| `WARN  core-<i> topic <t>: read failed: <error>` | A read failed with an I/O error; the connection was closed. | Check the device. |
| `WARN  main deleting <path>: <error>` / `syncing <dir>: <error>` | Retention couldn't delete a segment, or startup couldn't delete a removed core's offsets directory. Disk space isn't freed. | Check permissions and the filesystem. |
| `ERROR main data_dir <dir> is in use: another varved process holds <dir>/varved.lock` (at startup) | Startup refused: another `varved` runs on this data directory. | Stop the other one, or fix the config or supervisor that started two. See [Install and run](running.md#the-data-directory). |
| `ERROR main io_uring …` / `ERROR main Linux <release> is too old …` / `ERROR main can't list the io_uring opcodes …` (at startup) | Startup refused by the preflight: io_uring unavailable or disabled, kernel too old, … | The line says how to fix it. See [the preflight](running.md#startup-preflight). |
| `WARN  main RLIMIT_MEMLOCK …` / `RLIMIT_NOFILE …` / `data_dir <dir> is on <fs>…` (at startup) | A resource limit or the data directory's filesystem may cause trouble later. | See [the preflight](running.md#startup-preflight). |
| `ERROR main --force-truncate: no topic named …` (at startup) | Startup refused: a misspelled `--force-truncate` name. | Use one of the names listed. |
| `WARN  core-<i> topic "<t>": consumer "<c>" committed offset <n> is above the log end <e>; lowered to <e> …` (at startup) | After `--force-truncate`, or a topic whose data was deleted and declared again: the consumer was moved back and will read the records at the reused offsets. | Expected after those operations; otherwise investigate lost data. See [Recovery](recovery.md#after-truncation-offsets-are-reused). |
| `WARN  main topic "<t>" has no retention policy in memory mode: …` (at startup) | Producers to this topic will block forever once `memory_mode_max_bytes` is reached. | Add `retention_bytes` or `retention_age`. See [sizing](sizing.md#memory-mode). |
| `WARN  core-<i> <log>: recovery truncated <n> bytes after the end of the valid data` | Startup cut a torn tail: normal after a crash or power loss, never after a clean stop. | Nothing, unless it happens without a crash. See [Recovery](recovery.md#a-torn-tail-truncated-automatically). |
| `ERROR main shutdown took longer than <shutdown_timeout>: exiting now` | A graceful shutdown hit `shutdown_timeout`. | Safe (recovery handles it), but look for slow flushes. |
| `WARN  core-<i> connection <n>: <error>; closing` | A client sent a malformed or oversized request (`max_request_bytes`). | Usually a client bug or a wrong port. |
| `WARN  core-<i> pinning to CPU <c> failed: <error>` | The core runs unpinned. | Check the CPU affinity given to the service. |

A normal startup ends with one `serving on <addr>` line per core and
`main started <n> cores in <Mode> mode, <k> topics`; that last line means
the server is ready. A graceful shutdown logs `received signal 15`,
`shutting down: draining <n> in-flight requests` and `drained` per core,
then `main stopped`.

## Stats

Each core keeps its own counters, in memory, with no cost on the hot path.
A `STATS` request returns the counters of the core it is sent to; the
client asks every core. Counters start at zero when `varved` starts, and
most only grow: compute rates from two readings.

```sh
varve stats                # every core
varve stats --core 0       # one core
varve stats -o json        # one JSON object, for scripts and exporters
```

Text output is one block per core. Counters print as `name{label} value`;
the label is the topic, or `topic/consumer`:

```text
core 0
METRIC                                     VALUE
produce_requests{telemetry}                2
produce_records{telemetry}                 4
…
consumer_lag{telemetry/dash}               0
consumer_committed_offset{telemetry/dash}  4
pool_cache_hits                            6
…
fsync_latency_us{telemetry}                count=2 p50=1000 p99=10000 p999=10000 max=10000
```

JSON output:
`{"cores":[{"core":0,"counters":[{"name":…,"label":…,"value":…}],"histograms":[{"name":…,"label":…,"count":…,"sum":…,"p50":…,"p99":…,"p999":…,"max":…}]}]}`.

### Per topic

Reported by the core that owns the topic, once per topic, and once more
with the label `__offsets` for that core's consumer-offsets log (where
`produce_*` and `fetch_*` stay 0).

| Counter | Meaning |
|---------|---------|
| `produce_requests` | Produce requests that appended at least one batch to the topic. |
| `produce_batches` | Batches appended. |
| `produce_records` | Records appended. |
| `produce_bytes` | Bytes of batches appended, as sent (after client compression). |
| `fetch_requests` | Fetch requests for the topic, long polls included. |
| `fetch_batches` | Batches sent to consumers. |
| `fetch_records` | Records in the batches sent. A fetch returns whole batches, so this includes records before the requested offset that the client skips. |
| `fetch_bytes` | Bytes sent to consumers. |
| `fsyncs` | Flushes: staged data written and then `fdatasync`ed. In `memory` mode, staged data moved to memory segments, with no disk I/O. |
| `retention_segments_deleted` | Segments deleted by retention. |
| `retention_bytes_reclaimed` | Data bytes in those segments (not their pre-allocated size). |
| `retention_age_rolls` | Active segments closed early because their oldest record passed `retention_age`. |
| `flush_padding_bytes` | Bytes of padding frames written to fill flushes up to a block boundary ([sizing](sizing.md#padding-on-sd-and-emmc)). Not counted: the small zero gaps (under 59 bytes) skipped between batches. |
| `recovery_truncated_bytes` | Bytes recovery cut from the last segment at this startup: from the end of the valid data to the end of the last non-zero block it rewrote or zeroed. 0 after a clean stop. Set once at startup. A removed core's offsets log is only logged, not counted. |

| Histogram | Meaning |
|-----------|---------|
| `fsync_latency_us` | Duration of each flush in µs: writing the staged data plus the `fdatasync`. Buckets: 50, 100, 250, 500, 1 000, 2 500, 5 000, 10 000, 25 000, 50 000, 100 000 µs and unbounded. |

Percentiles and `max` are **bucket upper bounds**, not exact values: `p99=10000`
means the 99th percentile is at most 10 ms (and above 5 ms). In text, `inf`
means the unbounded last bucket (over 100 ms), and `-` an empty histogram;
JSON gives `null` for both. JSON also gives `sum` (total µs), so
`sum / count` is the mean.

### Per consumer

One pair per named consumer with a committed offset, reported by the core
that owns the topic. Label `topic/consumer`.

| Counter | Meaning |
|---------|---------|
| `consumer_committed_offset` | The consumer's committed offset: every offset below it has been processed. |
| `consumer_lag` | The topic's readable end (the durable end in durable modes) minus the committed offset. |

Anonymous readers (`varve consume` without `--name`) never commit and
don't appear. A topic removed from the config keeps its consumers'
offsets on core 0, which reports only `consumer_committed_offset` for
them.

### Per core

| Counter | Kind | Meaning |
|---------|------|---------|
| `pool_chunk_bytes` | fixed | Size of one pool chunk (64 KiB, or the block size if larger). |
| `pool_staging_chunks` | fixed | Chunks of write staging on this core. |
| `pool_staging_used` | gauge | Staging chunks holding data not yet flushed. |
| `pool_cache_chunks` | fixed | Chunks of read cache on this core. |
| `pool_cache_tail` | gauge | Cache chunks holding recent (tail) data. |
| `pool_cache_catch_up` | gauge | Cache chunks holding older data read for catch-up consumers. |
| `pool_cache_hits` | counter | Reads served from memory. |
| `pool_cache_misses` | counter | Reads that went to disk. |
| `pool_staging_full` | counter | Appends refused because staging was full (each is retried after a flush). |
| `backpressure_waits` | counter | Times a produce waited: for staging to free up, or in `memory` mode for `memory_mode_max_bytes`. |
| `connections` | counter | Connections accepted since start (not currently open). |

### Reading them

- **Throughput:** the rate of `produce_records` and `produce_bytes` per
  topic. Average batch size is `produce_bytes / produce_batches`; small
  batches mean producers should linger longer.
- **Flush cost:** `fsync_latency_us` p99 is the device's real flush
  latency under load, and roughly what acks add in `fsync` mode. The rate
  of `fsyncs` against `produce_requests` shows how many requests share a
  flush in `group_commit` mode.
- **Slow consumers:** a `consumer_lag` that keeps growing. Compare it with
  retention: a consumer whose lag passes what retention keeps will get
  `OFFSET_OUT_OF_RANGE`.
- **Cache:** hit ratio `pool_cache_hits / (pool_cache_hits + pool_cache_misses)`.
  Tailing consumers should hit almost always; misses come from catch-up
  reads.
- **Backpressure:** a growing `backpressure_waits` means producers are
  waiting: the disk can't keep up, staging is too small for the bursts
  (raise `memory_pool_bytes`), or in `memory` mode retention can't free
  memory fast enough.
- `varve offsets <topic> --name <name>` gives one consumer's lag without
  reading all the stats ([CLI](using-varve.md#offsets-and-lag)).
