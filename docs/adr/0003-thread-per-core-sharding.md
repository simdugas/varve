# 0003. Thread-per-core sharding

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

`monoio` is a thread-per-core runtime: each thread has its own io_uring and
tasks are `!Send`. The bus has to scale with cores without locks on the data
path, while leaving room for the OS and background work on small edge boxes.

## Decision

- **Shared-nothing data plane.** The server runs N data-plane threads, each with
  its own monoio runtime and io_uring instance, **pinned** to a CPU with
  `sched_setaffinity`.
- **Core count:** configurable, defaulting to `available_cpus - 1`, minimum 1.
  On a 1–2 CPU device that means one data-plane core.
- **Topic ownership:** each topic is owned by exactly one core, which does all
  of its reads, writes, fsyncs, consumer sessions and offset commits. Topic
  state is `!Send` and never shared.
- **Assignment:** topics are assigned **round-robin in config declaration
  order**, with an optional per-topic `core = N` pin (ADR 0004). Name hashing
  was rejected because it balances poorly with few topics.
- **No cross-core request forwarding.** Clients connect directly to the owning
  core (ADR 0010).
- **Per-core resources:** each core has its own listeners, memory-pool slice
  (ADR 0007) and `__offsets` log (ADR 0011).
- **Retention thread:** a single extra thread, **unpinned** and at lower
  priority (`nice`). It talks to cores only through message channels (ADR 0012).
- **Cross-thread communication** (retention ↔ cores, shutdown) uses
  `std::sync::mpsc` channels, each with one producer and one consumer
  thread, rather than hand-written SPSC queues. An `eventfd` wakes the
  receiver: each core has its own, which it waits on through its ring, and
  the retention thread has one shared by the channels from every core. It
  is never on the produce or fetch path.

## Alternatives considered

- *Single data-plane thread:* simpler, but leaves cores idle on multi-core edge
  hardware.
- *Thread-per-core with request forwarding:* rejected. It adds a cross-core hop
  and a queueing path; a `NOT_OWNER` redirect is simpler (ADR 0010).
- *Work-stealing runtime (tokio):* rejected. Shared state needs locks, and it
  can't use io_uring natively.

## Consequences

- There are no locks or atomics on the produce and fetch hot paths.
- A hot topic is limited to one core's throughput. Spreading load means
  spreading topics.
- Changing the core count or assignment requires a restart, but no data moves:
  topic directories are independent of cores (ADR 0004).
- Clients must be shard-aware (ADR 0010).
