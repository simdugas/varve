# 0015. Workspace layout

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

The batch and wire format is shared by the server and the client. If they
encode independently, the two will eventually drift apart. Producer-side
batching (ADR 0010) and shard-aware routing need a first-party client.

## Decision

Turn the repository into a cargo workspace:

| Crate          | Contents | Dependencies |
|----------------|----------|--------------|
| `varve-proto`  | Batch/record format, CRC32C, varints, protocol messages, error codes. **No I/O, no runtime.** | `lz4_flex` |
| `varve-server` | Binary: config, cores, storage, memory pool, recovery, retention, listeners. | `varve-proto`, `monoio`, `libc`, TOML parser, `clap` |
| `varve-client` | Rust client: shard-aware connections, `METADATA`/`NOT_OWNER` handling, producer batching (`linger`, `max_batch_bytes`, compression), consumer fetch/commit with piggybacking. | `varve-proto`, `monoio` |
| `varve-cli`    | Binary `varve`: command-line tool over `varve-client` (produce, consume, topics, offsets, stats). | `varve-client`, `varve-proto`, `monoio`, `libc` (SIGINT handling), `clap` and the CLI-only crates of ADR 0002 |

- The crash-injection harness (ADR 0014) lives in `varve-server` behind a storage
  trait, with the tests in `varve-server/tests`.
- `varve-proto` is the single source of truth for the formats. Both other crates
  must use it and never re-implement encoding.

## Alternatives considered

- *Single crate with modules:* rejected. A client would pull in the whole
  server's dependencies, and nothing would enforce that encoding lives in one
  place.

## Consequences

- Format changes happen in one place, and the version numbers (`magic`,
  `api_version`) are bumped there.
- `varve-proto` can be used by third-party clients or tools (inspectors,
  exporters) without pulling in a runtime.
- The current single-crate scaffold (`src/main.rs`) is replaced when
  implementation starts.
