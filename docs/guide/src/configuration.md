# Configuration reference

`varved` reads one TOML file at startup (`-c FILE`). Changes need a
restart ([ADR 0004](https://github.com/simdugas/varve/blob/main/docs/adr/0004-topics-and-configuration.md)).

- **Unknown keys are errors**, so a typo can't fall back to a default
  silently. So are values of the wrong type.
- **Sizes** are a non-negative integer (bytes) or a string with a unit:
  `"4096"`, `"64KiB"`, `"512MiB"`, `"4GiB"`. Units are `B`, `KiB`, `MiB`,
  `GiB` and `TiB` (powers of 1024). Whole numbers only; `"1.5GiB"`, `"64MB"`
  and `"64k"` are rejected.
- **Durations** are strings only: a whole number and one unit, `us`, `ms`,
  `s`, `m` (minutes), `h` or `d`, for example `"500us"`, `"2ms"`, `"30s"`,
  `"7d"`. Compound forms such as `"1h30m"` are rejected; write `"90m"`.
- An invalid config stops startup with exit code 78 (`EX_CONFIG`) and one line naming the
  key, for example
  `/etc/varve/varved.toml: topic "t": segment_bytes: must hold a batch of
  max_batch_bytes (1048576) plus a block, got 1048576`.

## Example

```toml
data_dir = "/var/lib/varve"
durability = "group_commit"          # "memory" | "group_commit" | "fsync"
cores = 3                            # default: usable CPUs - 1
memory_pool_bytes = "512MiB"
max_batch_bytes = "1MiB"
log_level = "info"

[listen]
tcp_bind = "127.0.0.1"
tcp_base_port = 7400                 # core i listens on 7400 + i
uds_dir = "/run/varve"               # core i listens on /run/varve/core-<i>.sock

[group_commit]
interval = "2ms"
max_pending_bytes = "1MiB"

[[topic]]
name = "telemetry"
segment_bytes = "64MiB"
retention_bytes = "4GiB"
retention_age = "7d"

[[topic]]
name = "alarms"
core = 0
retention_age = "30d"
```

## Top-level keys

| Key | Type | Default | Meaning |
|-----|------|---------|---------|
| `data_dir` | path string | none | Root of the data directory ([layout](running.md#the-data-directory)). **Required** unless `durability = "memory"`, which ignores it. |
| `durability` | `"memory"`, `"group_commit"` or `"fsync"` | `"group_commit"` | Server-wide durability mode for every topic and for consumer offsets. See [Choosing a durability mode](durability.md). |
| `cores` | integer, 1–1024 | usable CPUs − 1, at least 1 | Number of data-plane threads, each pinned to a CPU and owning a share of the topics ([ADR 0003](https://github.com/simdugas/varve/blob/main/docs/adr/0003-thread-per-core-sharding.md)). "Usable CPUs" follows the process's CPU affinity and cgroup quota. |
| `memory_pool_bytes` | size | 8 MiB × `cores`, at least 64 MiB | The I/O memory pool for all cores together, allocated at startup and split evenly between cores. Each core's share is 25 % write staging and 75 % read cache ([ADR 0007](https://github.com/simdugas/varve/blob/main/docs/adr/0007-odirect-io-and-memory-pool.md)). Each core's staging quarter must hold one batch of `max_batch_bytes` plus 64 KiB, so it must be at least `cores × 4 × (max_batch_bytes + 64 KiB)`. |
| `max_batch_bytes` | size, 1 KiB–1 GiB | 1 MiB | Largest batch a producer may send. Larger batches are rejected with `BATCH_TOO_LARGE` ([ADR 0010](https://github.com/simdugas/varve/blob/main/docs/adr/0010-wire-protocol-and-batching.md)). Client producers must batch below it (`varve produce --batch-bytes`). |
| `max_request_bytes` | size | the larger of 4 MiB and `max_batch_bytes` + 64 KiB | Largest request frame. A bigger frame closes the connection. Must be at least `max_batch_bytes` + 1 KiB and below 4 GiB. |
| `consumer_lease` | duration | `"30s"` | How long a named consumer's session holds its name without a `FETCH` or `COMMIT`. A second session using the name gets `CONSUMER_BUSY` until then, or until the first session's connection closes ([ADR 0011](https://github.com/simdugas/varve/blob/main/docs/adr/0011-consumer-offsets.md)). |
| `shutdown_timeout` | duration | `"10s"` | How long a graceful shutdown may take before the process exits anyway ([ADR 0013](https://github.com/simdugas/varve/blob/main/docs/adr/0013-shutdown-and-observability.md)). |
| `offsets_segment_bytes` | size | 4 MiB | Segment size of each core's `__offsets` log, which stores consumer commits. Small, so startup replays little ([ADR 0011](https://github.com/simdugas/varve/blob/main/docs/adr/0011-consumer-offsets.md)). Same rules as a topic's `segment_bytes`. |
| `log_level` | `"error"`, `"warn"`, `"info"` or `"debug"` | `"info"` | Lowest level of log line written ([Observability](observability.md#logs)). |
| `retention_check_interval` | duration, > 0 | `"30s"` | How often the retention thread checks every topic's policy ([ADR 0012](https://github.com/simdugas/varve/blob/main/docs/adr/0012-retention.md)). |
| `memory_mode_max_bytes` | size | 1 GiB | `memory` mode only: hard cap on the memory holding topic and offsets data, counted in whole segments. When it is reached, producers wait for retention ([ADR 0008](https://github.com/simdugas/varve/blob/main/docs/adr/0008-durability-modes.md)). It must be at least the sum of every topic's `segment_bytes`, plus `cores × offsets_segment_bytes`, plus the largest of those segment sizes once more. Ignored in the durable modes. See [sizing](sizing.md#memory-mode). |

## `[listen]`

Every core listens on its own TCP port, and on its own Unix socket if
`uds_dir` is set. Clients connect to the core that owns their topic; any
core answers `METADATA` with the full map
([ADR 0010](https://github.com/simdugas/varve/blob/main/docs/adr/0010-wire-protocol-and-batching.md)). TCP is always on.

| Key | Type | Default | Meaning |
|-----|------|---------|---------|
| `tcp_bind` | IP address string | `"127.0.0.1"` | Address the TCP listeners bind to. An IP address, not a host name. `"0.0.0.0"` or `"::"` exposes the server to the network, which has no authentication or TLS: use a firewall or VPN ([ADR 0001](https://github.com/simdugas/varve/blob/main/docs/adr/0001-scope-and-deployment-model.md)). |
| `tcp_base_port` | integer | `7400` | Core `i` listens on `tcp_base_port + i`. Every one of those ports must be valid (at most 65535). `0` gives each core an ephemeral port, which clients can only discover through `METADATA` from an already known core, so it is meant for tests. |
| `uds_dir` | path string | none | Core `i` listens on `<uds_dir>/core-<i>.sock`. The directory is created if needed. Without it there are no Unix sockets. The socket files' permissions come from the process's umask; a client needs write permission on a socket to connect. |

## `[group_commit]`

Used in `group_commit` mode, where each topic flushes and `fdatasync`s when
either limit is reached, whichever comes first
([ADR 0008](https://github.com/simdugas/varve/blob/main/docs/adr/0008-durability-modes.md)). In `memory` mode the same
two settings decide when staged batches are moved into memory segments (no
disk I/O). `fsync` mode ignores them.

| Key | Type | Default | Meaning |
|-----|------|---------|---------|
| `interval` | duration, > 0 | `"2ms"` | Longest time the oldest unsynced batch of a topic waits for its flush. Acks wait for that flush. |
| `max_pending_bytes` | size, > 0 | 1 MiB | Unsynced bytes of a topic that trigger a flush at once. |

Tuning is covered in [Choosing a durability mode](durability.md#tuning-group-commit).

## `[[topic]]`

One table per topic, in an array: write `[[topic]]` before each. Topics
exist only here: there is no create or delete over the wire, and producing
to an undeclared topic fails with `UNKNOWN_TOPIC`.

| Key | Type | Default | Meaning |
|-----|------|---------|---------|
| `name` | string | required | Topic name, also its directory name: 1–255 ASCII letters, digits, `.`, `_` or `-`, not `.` or `..`, and not starting with `__` (reserved). Names must be unique. |
| `core` | integer, 0 to `cores` − 1 | round robin | Pins the topic to a core. Topics without a pin are spread round robin in declaration order, starting at core 0; pinned topics don't take a turn ([ADR 0003](https://github.com/simdugas/varve/blob/main/docs/adr/0003-thread-per-core-sharding.md)). A busy topic is limited to one core's throughput, so spread busy topics across cores. |
| `segment_bytes` | size | 64 MiB | Size of each segment file, pre-allocated when the segment is created ([ADR 0005](https://github.com/simdugas/varve/blob/main/docs/adr/0005-segmented-log-storage.md)). A multiple of 4 KiB, at least `max_batch_bytes` + 4 KiB, and at most 4 GiB − 4 KiB. A changed value applies to segments created after the restart. |
| `retention_bytes` | size | none (no limit) | Deletes the oldest closed segments while the topic's data exceeds this. Approximate: see [sizing](sizing.md#retention) ([ADR 0012](https://github.com/simdugas/varve/blob/main/docs/adr/0012-retention.md)). |
| `retention_age` | duration | none (no limit) | Deletes closed segments whose newest record is older than this, by server time. Also closes ("rolls") the active segment once its oldest record is older than this, so a quiet topic still expires. |

A topic with neither `retention_bytes` nor `retention_age` keeps
everything.

## Removing or renaming a topic

Removing a `[[topic]]` makes the topic unreachable (`UNKNOWN_TOPIC`) after
the restart but **deletes nothing**: its directory stays under
`<data_dir>/topics/`, and its consumers' committed offsets are kept, so the
topic comes back intact if you declare it again. To free the space, stop
`varved` and delete `<data_dir>/topics/<name>/` yourself.

If you later declare a topic of the same name again after deleting its
data, it starts empty at offset 0, but its old consumers' committed
offsets are still there and may lie past the new end. Startup moves each
of them back to the new end (0) and logs a `WARN` line per consumer, so
they read the new records from the start, as after a
[forced truncation](recovery.md#after-truncation-offsets-are-reused).

There is no rename. A new name is a new, empty topic.
