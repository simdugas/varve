# Architecture Decision Records

This directory records the architectural decisions for Varve, an
append-only log messaging bus for edge deployments: single node, Rust, io_uring
via `monoio`, with ultra-high performance and correctness as the primary goals.

Format: [MADR](https://adr.github.io/madr/), one decision per file. See
[0000](0000-record-architecture-decisions.md).

For running Varve, see the [user guide](../guide/src/SUMMARY.md). New ADRs start from
[template.md](template.md).

| #    | Title                                                                  | Status   |
|------|------------------------------------------------------------------------|----------|
| 0000 | [Record architecture decisions](0000-record-architecture-decisions.md) | Accepted |
| 0001 | [Scope and deployment model](0001-scope-and-deployment-model.md)       | Accepted |
| 0002 | [Dependency policy](0002-dependency-policy.md)                         | Accepted |
| 0003 | [Thread-per-core sharding](0003-thread-per-core-sharding.md)           | Accepted |
| 0004 | [Topics and configuration](0004-topics-and-configuration.md)           | Accepted |
| 0005 | [Segmented log storage](0005-segmented-log-storage.md)                 | Accepted |
| 0006 | [Batch and record format](0006-batch-and-record-format.md)             | Accepted |
| 0007 | [O_DIRECT I/O and memory pool](0007-odirect-io-and-memory-pool.md)     | Accepted |
| 0008 | [Durability modes](0008-durability-modes.md)                           | Accepted |
| 0009 | [Crash recovery](0009-crash-recovery.md)                               | Accepted |
| 0010 | [Wire protocol and batching](0010-wire-protocol-and-batching.md)       | Accepted |
| 0011 | [Consumer offsets](0011-consumer-offsets.md)                           | Accepted |
| 0012 | [Retention](0012-retention.md)                                         | Accepted |
| 0013 | [Shutdown and observability](0013-shutdown-and-observability.md)       | Accepted |
| 0014 | [Verification strategy](0014-verification-strategy.md)                 | Accepted |
| 0015 | [Workspace layout](0015-workspace-layout.md)                           | Accepted |
| 0016 | [TOML parser](0016-toml-parser.md)                                     | Accepted |

## Core invariant

> **A batch that has been acknowledged to a producer under a durable mode
> (group commit or fsync-per-write) is never lost and never corrupted by any
> later action of the server, including after a crash or power loss.**

Every ADR below must preserve this invariant. A change that weakens it must
supersede the relevant ADR explicitly.
