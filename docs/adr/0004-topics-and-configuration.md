# 0004. Topics and configuration

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

Edge deployments are provisioned declaratively, through images, config
management or fleet tooling. On a single node, partitions bring no scaling
benefit beyond what topics already give under thread-per-core (ADR 0003).

## Decision

- **Topics are named, independent logs, with no partitions.** Ordering is total
  within a topic.
- **Topics are declared only in the TOML config file.** There is no
  create/delete over the wire and no auto-create on produce, so a typo in a
  producer can't silently create a topic.
- **Removing a topic from the config** makes it inaccessible
  (`UNKNOWN_TOPIC`) but **does not delete its data**. Deleting data is an
  explicit operator action on the data directory.
- **Data layout:** `<data_dir>/topics/<topic>/`, which doesn't depend on the
  owning core. Reassigning a topic to another core only needs a restart.
- Configuration is read once at startup; changes need a restart.

Illustrative config:

```toml
data_dir = "/var/lib/varve"
durability = "group_commit"          # "memory" | "group_commit" | "fsync" (ADR 0008)
cores = 3                            # default: available_cpus - 1
memory_pool_bytes = "512MiB"         # ADR 0007
max_batch_bytes = "1MiB"             # ADR 0010

[listen]
tcp_bind = "127.0.0.1"
tcp_base_port = 7400                 # core i listens on base + i
uds_dir = "/run/varve"         # core i listens on core-<i>.sock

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

## Alternatives considered

- *Single global log with consumer-side filtering:* rejected. All consumers
  would read all data, and retention couldn't differ per stream.
- *Topics with partitions:* rejected. Complexity with no benefit on one node.
- *Dynamic topic creation via admin API:* deferred. It needs persisted topic
  metadata and a decision about assignment at runtime.

## Consequences

- Adding a topic means a config change and a restart. This is acceptable for
  edge workloads, which are usually fixed.
- Every core can answer `METADATA` from the config alone, with no coordination
  (ADR 0010).
