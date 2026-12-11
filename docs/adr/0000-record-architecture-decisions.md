# 0000. Record architecture decisions

- Status: Accepted
- Date: 2026-11-26
- Deciders: project owner

## Context

The bus makes many tightly coupled, low-level decisions (on-disk format, fsync
discipline, threading) whose rationale is easy to lose and expensive to
rediscover. Several of them trade performance against correctness in ways that
must stay deliberate.

## Decision

Record each architecturally significant decision as an ADR in `docs/adr/` using
the MADR structure: Context, Decision,
  Alternatives considered, Consequences.

- One decision per file, numbered `NNNN-kebab-title.md`.
- ADRs are edited in place as decisions change, so each one states the current
  decision. Git holds the history.
- Rejected alternatives are recorded under "Alternatives considered" with the reason
  for rejection.
- `README.md` keeps the index and the core invariant.

## Consequences

- Reviewers can check code against a stated decision rather than folklore.
- Adding a runtime dependency, changing the on-disk format or weakening a
  durability guarantee requires writing an ADR first.
