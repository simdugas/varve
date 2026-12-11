# Choosing a durability mode

`durability` is one server-wide setting. It applies to every topic and to
consumer offsets, and it decides what an ack means
([ADR 0008](https://github.com/simdugas/varve/blob/main/docs/adr/0008-durability-modes.md)).

| Mode | An ack means | After a process crash (`kill -9`, OOM kill, panic) | After a power loss or kernel crash | Ack latency | Throughput limited by |
|------|--------------|------------------|-----------------|-------------|-----------------------|
| `memory` | the batch is visible to consumers | **everything is lost**, consumer offsets included | **everything is lost** | network + memory copy | CPU and memory bandwidth |
| `group_commit` (default) | the batch is on stable storage | every acked batch and acked commit survives | every acked batch and acked commit survives | up to `interval` + one device flush | disk bandwidth |
| `fsync` | the batch is on stable storage | every acked batch and acked commit survives | every acked batch and acked commit survives | one device flush | device flushes per second × batch size |

## What "survives" means

In the durable modes, the server keeps one promise: **a batch acked to a
producer is never lost or corrupted by anything the server does later,
including after a crash or a power loss** (the core invariant in the
[ADR index](https://github.com/simdugas/varve/blob/main/docs/adr/README.md)).

- **Unacked data may or may not survive.** A batch written but not yet
  acked when the server died can still be there after the restart, if it
  reached the disk whole. The producer didn't get an ack, so it resends,
  and consumers may see the batch twice. That is the at-least-once
  contract ([ADR 0001](https://github.com/simdugas/varve/blob/main/docs/adr/0001-scope-and-deployment-model.md)).
- **Consumers never see data a crash could take back.** In `group_commit`
  and `fsync` modes, `FETCH` returns only batches whose `fdatasync` has
  completed, and the end offset reported by `varve offsets` is that
  durable end. So a consumer can't process or commit past data that might
  disappear.
- **Committed consumer offsets** are stored in the same kind of log
  ([ADR 0011](https://github.com/simdugas/varve/blob/main/docs/adr/0011-consumer-offsets.md)), with the same mode. An
  acked commit survives; after a crash, a consumer resumes from its last
  acked commit and may see records again that it processed after that.
- **The guarantee is only as good as the device's flush.** Varve relies on
  `fdatasync` reaching stable media. A device with a volatile write cache
  that ignores flushes, or a filesystem mounted with write barriers off
  (for example ext4 `barrier=0`/`nobarrier`), can lose acked data on power
  loss no matter what the server does. Many SD cards and some eMMC parts
  aren't reliable here; industrial-grade media with power-loss protection
  are.

`memory` mode keeps nothing across a restart, graceful or not: the server
always starts empty, and every consumer starts with no committed offset.

## Costs

- **`memory`:** no disk I/O at all. Data and consumer offsets live in
  memory, capped by `memory_mode_max_bytes`. Once that cap is reached,
  producers wait until retention frees space, so a `memory` mode topic
  needs a retention policy ([sizing](sizing.md#memory-mode)).
- **`group_commit`:** each topic flushes and `fdatasync`s when its oldest
  unsynced batch has waited `group_commit.interval` (default 2 ms) **or**
  its unsynced bytes reach `group_commit.max_pending_bytes` (default
  1 MiB), whichever comes first. At most one flush is in flight per topic;
  batches arriving meanwhile join the next one. One flush covers every
  batch in its window, so throughput stays close to `memory` mode. Acks
  wait for the flush.
- **`fsync`:** every produce request is written and then `fdatasync`ed
  before it is acked. A topic manages roughly `1 / flush latency` requests
  per second, about 20 µs on NVMe with power-loss protection and 1–50 ms
  on SD/eMMC. The only way to get throughput is large batches per request
  (raise the producer's linger and batch size).
- **Padding:** O_DIRECT writes whole blocks (usually 4 KiB), and Varve
  never rewrites a block it has synced, because a torn rewrite could
  destroy acked data. So each flush pads its last partial block
  ([ADR 0007](https://github.com/simdugas/varve/blob/main/docs/adr/0007-odirect-io-and-memory-pool.md)). That costs at
  most one block per flush in `group_commit` mode, and at least one block
  per produce request in `fsync` mode. On flash this is extra writes and
  wear as well as space. See [sizing](sizing.md#padding-on-sd-and-emmc).

To see what flushes cost on your device, watch the `fsync_latency_us`
histogram ([Observability](observability.md#stats)).

## Which one to pick

- **`group_commit`** is the recommended default: acked data survives power
  loss, and many producers share each flush.
- **`fsync`** if acks must not wait for a timer, producers send few, large
  requests, and the device flushes quickly. On slow flash it is usually
  worse than `group_commit` in both latency under load and throughput.
- **`memory`** for data you can afford to lose on any restart: live
  telemetry, previews, caches. Also when the storage can't take the write
  load or wear.

If you need both disposable and critical data, run two `varved` instances
with separate config files, data directories and ports.

## Tuning group commit

| Setting | Raise it to | Lower it to | Cost of raising |
|---------|-------------|-------------|-----------------|
| `group_commit.interval` | flush less often: fewer `fdatasync`s, less padding and flash wear at low and medium rates | cut ack latency at low rates | ack latency grows by up to the interval |
| `group_commit.max_pending_bytes` | flush less often under heavy load | cut ack latency under heavy load | more data waits per flush |

- Under heavy load `max_pending_bytes` triggers flushes; at low load
  `interval` does.
- Unsynced data sits in the core's write staging, a quarter of its pool
  share (`memory_pool_bytes / cores / 4`). If staging fills before either
  limit, the core flushes early and the producer waits meanwhile
  (backpressure, counted in `backpressure_waits`). There's no point in
  setting `max_pending_bytes` above the staging size.
- Producer-side settings matter as much: `varve produce --linger` (default
  5 ms) and `--batch-bytes` (default 1 MiB), or the same fields in
  `varve-client`'s `ProducerConfig`. Fewer, larger batches mean fewer
  requests to flush.

## Changing the mode

The mode is read at startup; change it and restart.

- `memory` mode never touches `data_dir`. Switching from a durable mode to
  `memory` leaves the files there, unused. Switching back serves them
  again, with their consumer offsets.
- Switching between `group_commit` and `fsync` needs nothing: the files
  are the same.
