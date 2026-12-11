# 0006. Batch and record format

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

Batching is the main performance lever (ADR 0010). The batch is the unit of
transfer, storage, checksumming, compression and recovery. One format shared by
wire and disk avoids re-encoding.

## Decision

### Batch = unit of wire, disk and integrity

The producer builds a batch, and the server stores it **as received**, except
for patching the server-owned fields and recomputing the CRC. Consumers receive
exactly the stored bytes.

### Batch header (little-endian, 59 bytes)

| Field           | Type | Set by   | Notes |
|-----------------|------|----------|-------|
| `base_offset`   | u64  | server   | first offset in batch |
| `batch_len`     | u32  | producer | bytes after this field; `0` = end of log (ADR 0009) |
| `magic`         | u8   | producer | format version, currently `1` |
| `crc32c`        | u32  | both     | CRC32C of every byte **after** this field |
| `attributes`    | u16  | producer | bits 0–2: compression codec; bit 3: padding frame (ADR 0007); bit 4: control batch; others reserved, must be 0 |
| `record_count`  | u32  | producer | lets the server assign offsets without decoding records |
| `first_ts`      | i64  | producer | event time (µs since epoch) of first record |
| `max_ts`        | i64  | producer | max event time in batch |
| `append_ts`     | i64  | server   | server wall time at append, used for retention (ADR 0012) |
| `producer_id`   | u64  | producer | **reserved** for idempotent producers; 0 for now |
| `producer_seq`  | u32  | producer | **reserved**; 0 for now |
| records…        |      | producer | possibly compressed |

Because the CRC sits after `base_offset` and `batch_len`, those two fields are
covered as follows:

- `batch_len` is validated structurally (it must lie within bounds and agree
  with the decoded records).
- `base_offset` is validated during recovery for continuity: each batch's
  `base_offset` must equal the previous batch's `base_offset + record_count`.

### Integrity flow

1. **On receive:** the server verifies the producer's CRC, so corruption on the
   wire or in the producer is rejected (`CORRUPT_BATCH`) and never persisted.
2. The server stamps `base_offset` and `append_ts`, then **recomputes the CRC**.
   Hardware CRC32C runs at tens of GB/s, so this is negligible.
3. **On recovery and on read:** the CRC is verified (ADR 0009). Consumers may
   verify it too, which gives end-to-end integrity.

### Record encoding (inside the records section, before compression)

```text
len           varint   # bytes of this record after this field
ts_delta      varint   # zigzag, relative to first_ts
offset_delta  varint   # relative to base_offset
key_len       varint   # zigzag; -1 = null key
key           bytes
value_len     varint   # zigzag; -1 = null value
value         bytes
```

There are no record headers in v1; an attribute bit is reserved for them.

### Compression

- Applied **by the producer to the records section**. The header stays
  uncompressed.
- **The server never decompresses.** It stores and serves the compressed bytes,
  the CRC covers them, and `record_count` gives it all it needs for offset
  assignment.
- Codecs: `0` none, `1` **LZ4** (`lz4_flex`, block format, prefixed with the
  uncompressed length). `2` is reserved for zstd, which would need C bindings
  and its own ADR under ADR 0002. `3–7` are reserved.
- A batch is LZ4 only if that saves at least an eighth of its records
  section; otherwise it is sent uncompressed. A smaller saving doesn't pay
  for decompressing the batch in every consumer.
- Trying costs the producer even when the result is dropped: about a
  quarter of a 100 B producer's CPU on random values. So
  `varve-client` backs off per topic: after an attempt that isn't kept, the
  topic's next batch skips the attempt, and each further miss in a row
  doubles the skip, up to 64 batches; a kept attempt resets it. Data that
  turns compressible is compressed again within 65 batches. The format
  doesn't change: each batch's attributes say whether it is LZ4.

## Alternatives considered

- *Base offset outside CRC coverage (Kafka-style), no recompute:* rejected.
  Recomputing is cheap and keeps server-stamped fields protected.
- *Record headers in v1:* deferred, because edge payloads rarely need them.
- *zstd in v1:* deferred because of its dependency weight.
- *Keeping LZ4 whenever it shrinks the batch at all:* dropped (2026-12-08).
  Random 100 B values behind 8-byte timestamps shrink by about 2 %, so the
  producer paid for every attempt and every consumer decompressed, for almost
  nothing.
- *A cheap entropy estimate before compressing:* rejected. A byte
  histogram doesn't see the repeats LZ4 finds (repeated text and random
  bytes can have the same byte distribution), and it costs a pass over
  every batch. Trying LZ4 now and then measures the real thing.

## Consequences

- The server's produce path costs a CRC check, a header patch and a CRC
  recompute, with no per-record work and no decompression.
- Idempotent producers can be added later without changing the format.
- Compression ratio improves with batch size, which reinforces client-side
  batching.
