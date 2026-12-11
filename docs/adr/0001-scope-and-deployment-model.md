# 0001. Scope and deployment model

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

The bus runs on edge hardware (industrial PCs, gateways, small ARM boards),
installed as one service alongside the applications that produce and consume
data. The goals are ultra-high throughput and low latency per watt, and strict
correctness of acknowledged data. It is not a distributed system.

## Decision

- **Single node, single process.** No replication, clustering, consensus or
  partitions.
- **Platform:** Linux only, kernel **≥ 5.10** (the first LTS with mature
  io_uring), on `x86_64` and `aarch64`.
- **I/O runtime:** `monoio` with the **io_uring driver only**. At startup the
  server probes io_uring. If it is unavailable (old kernel, or disabled by the
  `kernel.io_uring_disabled` sysctl or seccomp), the server **refuses to start**
  with a clear error. It does **not** fall back to monoio's legacy epoll driver.
- **Delivery semantics:** **at-least-once.** Producers retry when they get no
  ack, so duplicates are possible, and consumers deduplicate if they need to.
  Idempotent producers and exactly-once delivery are future work; the batch
  header reserves `producer_id`/`producer_seq` for them (ADR 0006).
- **Out of scope:** TLS, authentication and authorization. Access control is the
  host's job: filesystem permissions on Unix sockets, and network isolation
  (firewall, WireGuard/VPN) for TCP. TCP listeners bind to localhost by default.

## Alternatives considered

- *Legacy epoll fallback:* rejected. There would be two I/O code paths to
  verify, and silently degraded performance.
- *TLS via rustls:* rejected for v1. It adds a large dependency tree (ADR 0002)
  and CPU cost, while edge deployments already have network-layer security.
- *Idempotent producers in v1:* deferred, but the header fields are reserved so
  adding it later needs no format change.

## Consequences

- No distributed protocol code. Every decision may assume one process owns the
  data directory. The server enforces it: it takes an exclusive `flock` on
  `<data_dir>/varved.lock` before opening any log, and every core registers
  the locked descriptor in its io_uring, so the lock is released only after
  the rings' last requests, not at process exit (ADR 0009, "Startup
  interlock"). A second server waits up to 10 s for the lock, then refuses
  to start.
- Old or locked-down kernels are unsupported, and the server fails fast rather
  than running degraded.
- Running the bus on an untrusted network is unsafe without an external
  security layer, and the operator documentation must say so.
