# Agent instructions

Read [CONTRIBUTING.md](CONTRIBUTING.md) for the layout and workflow. Design decisions are
ADRs in [`docs/adr/`](docs/adr/README.md); read the ones your change touches. ADRs are edited
in place: if your change alters a decision, update its ADR in the same change.

## Checks

Run these before you finish; CI runs them too:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
python3 .github/scripts/check-escape-hatches.py
python3 .github/scripts/changelog.py check
rumdl check
```

If you change a command's help text, also run `docs/guide/cli-reference.sh` after
`cargo build`.

## Rules the code depends on

- An acknowledged batch in a durable mode is never lost. A change to storage, recovery or
  retention needs a test that would fail without it, including after a crash.
- Each topic belongs to one thread. Don't add locks or shared state to the data path
  ([ADR 0003](docs/adr/0003-thread-per-core-sharding.md)).
- A new runtime dependency needs a justification
  ([ADR 0002](docs/adr/0002-dependency-policy.md)).
- Every `unsafe` block has a `// SAFETY:` comment.

## Changelog

Never edit `CHANGELOG.md`. A user-visible change adds `changelog.d/<short-slug>.md`: one
heading (`### Added`, `### Changed`, `### Deprecated`, `### Removed`, `### Fixed` or
`### Security`), a blank line, then the entry's bullets. One fragment per section; see
[changelog.d/README.md](changelog.d/README.md).

## Docs

User-visible behaviour is documented in the guide (`docs/guide/src/`); update it with the
code. Don't add informal notes, plans or investigation logs to the repository.

## Comments

- Make names, types and tests carry the meaning. Don't write comments that restate what the
  code does.
- Comment only what the code can't say, such as a hidden constraint. The reason for a design
  belongs in an ADR.
- Never write a comment explaining why something is left broken, temporary or skipped. Fix
  it, or stop and say what is blocking you.

`.github/scripts/check-escape-hatches.py` fails on TODO, FIXME, HACK, XXX, "workaround" or
"for now" in a Rust or Python comment (not doc comments or docstrings), and on `#[ignore]`
without a reason. Clippy denies `todo!` and `dbg!`.
