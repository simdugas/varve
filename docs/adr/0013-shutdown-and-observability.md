# 0013. Shutdown and observability

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

Operators need to stop the service safely and see how it is doing, without
pulling in a metrics or tracing stack (ADR 0002).

## Decision

### Graceful shutdown (SIGTERM / SIGINT)

1. Every core stops accepting new connections. New requests on existing
   connections get `SHUTTING_DOWN`.
2. In-flight requests are drained: pending produces are written and fsynced
   according to the durability mode, and their acks are sent.
3. Each core `fdatasync`s its active segments and `__offsets` log.
4. Each core signals the retention thread and exits; the process then exits.

A second signal, or a configurable timeout (default 10 s), forces an immediate
exit. That is always safe, because recovery (ADR 0009) handles any state and
unacked data was never promised.

There is no clean-shutdown marker: startup always runs recovery (ADR 0009).

### Metrics

Each core keeps plain counters and fixed-bucket histograms in core-local
memory, with no atomics on the hot path. A **`STATS`** request
(ADR 0010) returns them for the receiving core. The client aggregates across
cores.

Initial set:

- produce and fetch: requests, batches, records and bytes per topic;
- fsync count and a latency histogram per topic;
- flush padding bytes (ADR 0007);
- memory pool: staging and read-cache occupancy, cache hit ratio, backpressure
  waits;
- consumers: committed offset and lag (end offset − committed) per consumer;
- retention: segments deleted, bytes reclaimed, age-triggered rolls;
- recovery: bytes truncated at startup.

### Logging

- A hand-rolled leveled logger (`error`/`warn`/`info`/`debug`) writing plain
  text lines to stderr: timestamp, level, core, message.
- No log lines on the hot path above `debug`.
- Log collection is left to the host (systemd journal, container runtime).

## Alternatives considered

- *`tracing`/`log` crates:* rejected under ADR 0002.
- *Built-in HTTP/Prometheus endpoint:* rejected. It needs an HTTP stack in the
  server.

## Consequences

- No new dependencies, and metrics cost nothing on the hot path.
- Prometheus or other exporters can be a separate optional binary that polls
  `STATS`, outside the server.
