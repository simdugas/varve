# 0002. Dependency policy

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

Every dependency adds audit surface, build time, binary size, supply-chain risk
and behavior we don't control on the hot path. Edge devices also favor small
static binaries.

## Decision

Runtime dependencies are limited to:

| Crate      | Purpose                                     | Why acceptable                                    |
|------------|---------------------------------------------|---------------------------------------------------|
| `monoio`   | io_uring runtime                            | Foundational (ADR 0001)                           |
| `libc`     | syscalls (`fallocate`, `sched_setaffinity`, `statx`, signals) | No transitive deps, the de facto standard |
| TOML parser| config file (ADR 0004)                      | Stable, well maintained, few transitive deps; `toml`, chosen in ADR 0016 |
| `lz4_flex` | LZ4 compression (ADR 0006)                  | Pure Rust, no transitive deps                     |
| `clap`     | argument parsing, `varved` and `varve` (derive; `std`, `derive`, `help`, `usage`, `error-context`, `suggestions`, `env`; no `color`) | The standard, well maintained; a hand-rolled parser costs more than the audit. Derive's proc-macro crates are build-time only |

`varve-cli` (the `varve` tool, ADR 0015) may also use these. They never
reach the server or the client library:

| Crate           | Purpose                                         |
|-----------------|-------------------------------------------------|
| `serde`, `serde_json` | `-o json` output                          |
| `base64`        | non-UTF-8 keys and values in JSON               |
| `humantime`     | RFC 3339 timestamps                             |
| `clap_complete` | `varve completions <shell>`                     |
| `hdrhistogram`  | `varve bench` latency histograms (default features off: no serialization, no `flate2`) |

Everything else is hand-rolled, including:

- CRC32C, using hardware instructions (SSE4.2 `crc32` on x86_64, ARMv8 CRC
  extension on aarch64) with a table-driven software fallback chosen at runtime;
- the leveled logger (ADR 0013);
- varint encoding and the wire protocol codec.

Rules:

1. A new **runtime** dependency needs its own ADR justifying it on stability,
   maintenance and transitive dependency count.
2. **Dev-dependencies** (proptest, criterion, test harnesses) are unrestricted.
3. Default features are disabled unless they are needed.

## Alternatives considered

- *Pure std + monoio only:* rejected. Hand-writing a TOML parser and an LZ4
  codec costs more than auditing two small crates.
- *`crc32c` crate:* rejected. It is small enough to own, and it is the
  correctness-critical piece of recovery.

## Consequences

- More code to own and test (CRC, parsing), which ADR 0014 covers.
- `cargo tree` for the server stays short enough to audit by hand.
