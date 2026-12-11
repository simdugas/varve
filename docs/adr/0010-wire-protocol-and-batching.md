# 0010. Wire protocol and batching

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

Per-message round trips and per-message syscalls are what limit throughput.
Batching has to be built into the protocol, not left as an optional client
feature. Topics are sharded across cores without forwarding (ADR 0003).

## Decision

### Transport

- A custom **length-prefixed binary protocol**, served over:
  - **TCP**: core `i` listens on `tcp_base_port + i`, bound to localhost by
    default;
  - **Unix domain sockets**: core `i` listens on `<uds_dir>/core-<i>.sock`.
- No HTTP/gRPC and no in-process embedded mode.

### Framing and versioning

```text
frame:   len u32 | header | body
request header:  api_key u16 | api_version u16 | correlation_id u32
response header: correlation_id u32 | error_code u16
```

- **`HANDSHAKE`** must be the first request on a connection. The client sends
  its supported `[min, max]` version for each API, and the server replies with
  the version it chose for each. Unknown APIs or versions produce
  `UNSUPPORTED_VERSION`.

### Shard-aware routing

- **`METADATA`** can be answered by **any** core, because assignment comes from
  the config. It returns topic → (core, TCP endpoint, UDS path).
- A request about a topic the core doesn't own fails with **`NOT_OWNER`**,
  which includes the correct endpoint. The client refreshes its map and
  retries. **There is no server-side forwarding.**
- `varve-client` keeps one connection per core it needs.

### Pipelining

- A connection can have **many requests in flight**, matched by
  `correlation_id`.
- **Responses may complete out of order** across topics. Within one topic they
  stay in order (produce acks are in offset order).

### Produce (batching on the client)

- One `PRODUCE` request carries **one or more batches, possibly for several
  topics** owned by the same core.
- The client accumulates records per topic until **`linger`** (timeout) or
  **`max_batch_bytes`**, whichever comes first, then compresses (ADR 0006) and
  sends.
- **`max_batch_bytes`** is server-wide (default 1 MiB). Larger batches are
  rejected with `BATCH_TOO_LARGE`.
- The response returns `base_offset` per batch, sent when the batch's
  durability condition holds (ADR 0008).

### Fetch (batching on the consumer)

- `FETCH(topic, consumer, offset, min_bytes, max_bytes, max_wait, commit?)` is a
  **long poll**: the server responds as soon as `min_bytes` are available or
  `max_wait` expires.
- The server returns **whole batches only**. The first batch may start before
  the requested offset, and the client skips the records before it.
- **At least one whole batch is always returned** when data is available, even
  if it exceeds `max_bytes`, so a consumer can't get stuck behind an oversized
  batch.
- The optional `commit` field **piggybacks** an offset commit (ADR 0011), so
  steady-state consumption takes one round trip.
- While a `varve-client` consumer catches up (an answer stopped short of
  the topic's end), the next `FETCH` leaves before the current answer is
  handed over, so the server reads while the application works. At most
  one fetch per consumer is ahead, and it never carries a commit: retried
  on a new connection, it could land after a newer one. A commit staged
  meanwhile goes as a standalone `COMMIT`, sent by the next poll and
  awaited with the answer it takes, so a poll that succeeds has still
  applied the commit staged before it. A `seek` elsewhere drops the fetch
  ahead.
- Data is served straight from the read cache or an O_DIRECT read buffer
  (ADR 0007) with no re-encoding.

### Other APIs

`COMMIT` (standalone, e.g. on shutdown), `STATS` (ADR 0013), `LIST_OFFSETS`
(log start and end per topic, plus a named consumer's committed offset so it
can resume, ADR 0011).

### Malformed requests and internal failures

A request that can't be decoded (bad frame length, malformed body), and a
request that hits a storage failure (a topic failed after an I/O error,
ADR 0009), **close the connection** instead of getting an error code. The
client sees a disconnect: anything it hasn't had acked was never promised, so
it reconnects and retries (ADR 0001, at-least-once).

On a disconnect, `varve-client` resends every unanswered request on a new
connection, `PRODUCE` included, in correlation-id order so batches keep their
order. It retries up to `ClientConfig::retries` times (default 3). A batch
stored just before the break is stored twice. `retries = 0` gives
at-most-once.

### Error codes (initial set)

`NOT_OWNER`, `UNKNOWN_TOPIC`, `UNSUPPORTED_VERSION`, `CORRUPT_BATCH`,
`BATCH_TOO_LARGE`, `OFFSET_OUT_OF_RANGE`, `CONSUMER_BUSY`, `CORRUPT_DATA`,
`SHUTTING_DOWN`.

## Alternatives considered

- *Server-side forwarding to the owning core:* rejected (ADR 0003).
- *Responses strictly in request order:* rejected. A slow fsync on one topic
  would delay acks for others on the same connection.
- *Truncating batches to fit `max_bytes`:* rejected. Batches are atomic units
  covered by one CRC.

## Consequences

- Clients that don't support redirects still work if they follow `NOT_OWNER`.
  Clients that use `METADATA` never pay an extra hop.
- Batch size and linger are the main throughput and latency knobs, and both
  are on the client.
- The protocol can evolve through API versions without breaking deployed
  clients.
