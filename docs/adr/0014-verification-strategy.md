# 0014. Verification strategy

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

Correctness is a headline goal, and the core invariant (README) concerns
crashes and power loss, which normal tests never exercise. Several decisions
(ADR 0005 roll ordering, ADR 0007 padding, ADR 0009 classification) are
invariants that a refactor could break without any visible symptom.

## Decision

### 1. Property tests (`varve-proto`)

- Encode/decode round trips for batches, records, varints and every protocol
  message, including edge cases (null keys, empty batches, maximum sizes,
  compressed batches).
- CRC32C hardware and software implementations must agree on random input,
  and match the published test vectors.
- Fuzz the decoders against arbitrary bytes. They must never panic or
  allocate unbounded memory.

### 2. Crash-injection harness (**required before any release**)

A storage layer, injectable in tests, that models a disk with a volatile write
cache:

- records every write and fsync;
- at a chosen crash point, **drops all unsynced writes** and **tears in-flight
  writes at block granularity** (any subset of their blocks persisted, in any
  order);
- restarts the server on the resulting image and runs recovery.

Assertions after every simulated crash:

- **Every acknowledged batch is present, byte-identical, at its acknowledged
  offset.**
- Offsets are contiguous, with no gaps or duplicates.
- Recovery truncates only unacknowledged data and never refuses to start on a
  pure torn-tail image.
- Consumer offsets are never behind their last acknowledged commit.

Crash points are explored exhaustively for small workloads and randomly
(seeded, reproducible) for large ones, across all three durability modes.

### 3. Invariant tests

- **Never rewrite durable bytes** (ADR 0007): the harness fails if any block
  holding data is written again after it was covered by an fsync. Blocks that
  recovery zeroed hold no data and may be filled later (ADR 0009).
- **Roll ordering** (ADR 0005): the harness fails if a new segment receives
  data before its predecessor was fsynced.
- **Ack after fsync** (ADR 0008): the harness fails if an ack is sent before
  its covering fsync completes.
- **Mid-log corruption** (ADR 0009): an injected bit flip before valid data
  must make startup refuse.

### 4. Real-disk tests

- `kill -9` loop tests against real filesystems (ext4, xfs) with continuous
  produce, ack-logging consumers and verification after restart.
- Where available, power-cut tests on representative edge hardware (eMMC, SD,
  NVMe), with `dm-flakey`/`dm-log-writes` used to replay write logs.

### 5. Benchmarks

- `criterion` microbenchmarks (CRC, encoding) and an end-to-end load
  generator, tracked per release so regressions block it.

## Alternatives considered

- *Rely on `kill -9` tests only:* rejected. A process kill doesn't lose the
  page cache or tear writes, so it can't catch power-loss bugs.
- *Full deterministic simulation of the runtime:* deferred. The storage-level
  harness covers the core invariant at a fraction of the cost.

## Consequences

- Storage access goes through a trait boundary that the harness can swap out,
  so the real O_DIRECT path and the simulated disk share all the logic above
  them.
- Server-level crash tests use a second boundary, `StartOptions::storage`
  (`StorageHook`). Its calls are synchronous and run on the core and
  retention threads, so it is for tests only, not a production extension
  point: a real backend behind it would stall a core's ring. `memory` mode
  ignores it.
- A release can't ship without a passing crash-harness run.
