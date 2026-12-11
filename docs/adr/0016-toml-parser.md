# 0016. TOML parser

- Status: Accepted
- Date: 2026-11-29
- Deciders: project owner

## Context

ADR 0002 allows one TOML parser as a runtime dependency, for the config file
(ADR 0004), and leaves the exact crate to implementation. The config is read
once at startup and is small, so speed doesn't matter. What matters is
correctness against the TOML spec, maintenance, and the transitive dependency
count.

## Decision

Use **`toml` 1.x** with default features off and only `std`, `parse` and
`serde` enabled.

- `parse` brings the spec-compliant parser (`toml_parser`, built on
  `winnow`).
- `serde` is needed only because the `toml::Table`/`toml::Value` document
  types are gated behind it. It pulls in `serde_core` (traits only), not
  `serde_derive`, so no proc macros are built. The server walks the `Table`
  by hand and never derives `Deserialize`.
- `display`, `preserve_order` (and so `indexmap`) and the encoder are off.

The full tree is `toml`, `toml_parser`, `toml_datetime`, `winnow`,
`serde_core` and `serde_spanned`. None of them has further dependencies.

Config parsing walks the table explicitly, rejects unknown keys (so a typo
can't silently fall back to a default), and parses sizes (`"64MiB"`) and
durations (`"2ms"`, `"7d"`) itself.

## Alternatives considered

- *`toml` with `serde` derive:* rejected. It adds `serde_derive`, `syn`,
  `quote` and `proc-macro2` to save a few dozen lines.
- *`toml_parser` alone:* rejected. It is an event-level parser, so we would
  have to build and validate the document tree (dotted keys, table arrays,
  redefinition rules) ourselves, which is the error-prone part.
- *`basic-toml`:* rejected. It requires `serde` derive-based deserialization
  and is in maintenance mode.
- *Hand-written parser:* rejected by ADR 0002.

## Consequences

- Six small crates from one well-maintained project (`toml-rs`), all
  dependency-free beyond each other.
- No derive macros, so build time stays low, at the cost of a little
  hand-written field extraction in `config.rs`.
