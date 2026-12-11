# How it works

**Threads.** `varved` runs one thread per core, each pinned to a CPU with its own
io_uring, listeners and memory. Each topic is owned by exactly one core, which does all
of its work, so the data path has no locks between cores ([ADR
0003](https://github.com/simdugas/varve/blob/main/docs/adr/0003-thread-per-core-sharding.md)).
Clients learn which core owns a topic and connect to it directly.

**Producing.** The client groups records into batches and sends them. The server appends
each batch to the topic's log and gives its records consecutive offsets. It acknowledges
a batch once the [durability mode](durability.md) says it is safe: at once in `memory`,
or after the `fdatasync` that covers it in `group_commit` and `fsync`.

**Storing.** A log is a series of preallocated segment files, written with `O_DIRECT`
([ADR
0005](https://github.com/simdugas/varve/blob/main/docs/adr/0005-segmented-log-storage.md),
[ADR
0007](https://github.com/simdugas/varve/blob/main/docs/adr/0007-odirect-io-and-memory-pool.md)).
Blocks that are already durable are never rewritten while the server runs.

**Consuming.** Consumers pull records starting at an offset. A named consumer commits
how far it has read, and the server keeps that offset in a log of its own, so the
consumer resumes there after a restart ([ADR
0011](https://github.com/simdugas/varve/blob/main/docs/adr/0011-consumer-offsets.md)).

**Deleting.** A background thread drops whole segments once a topic passes its size or
age limit ([Retention and sizing](sizing.md)).

**Recovering.** Every startup checks the last segment of each log. It cuts off a batch
torn by a crash, and refuses to start if valid data follows a corrupt batch
([Recovery](recovery.md)).
