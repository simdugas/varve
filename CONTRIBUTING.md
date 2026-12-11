# Contributing to Varve

Thanks for your interest. This file covers how the project is organised, how to build and
test it, and what a change needs before it can be merged.

## How decisions are made

Design decisions are recorded as Architecture Decision Records in
[`docs/adr/`](docs/adr/README.md). Read the ADRs that touch your change first. If a change
contradicts an ADR, or the ADRs do not cover it, open an issue to discuss it before writing
code; accepted changes update the ADR in the same pull request.

## Repository layout

| Path | Contents |
|---|---|
| `crates/varve-proto/` | The batch, record and wire formats |
| `crates/varve-server/` | The server, `varved` |
| `crates/varve-client/` | The Rust client |
| `crates/varve-cli/` | The command-line tool, `varve` |
| `fuzz/` | Fuzz targets for the decoders |
| `packaging/` | The systemd unit and a sample config |
| `scripts/` | Benchmarks, soak runs, fuzzing, cross builds and crash checks |
| `docs/guide/` | The user guide (mdBook) |
| `docs/adr/` | Architecture Decision Records |
| `docs/benchmarks/` | Raw benchmark reports |

## Building and testing

You need Linux with io_uring and Rust 1.88 or later (the MSRV, `rust-version` in
`Cargo.toml`). The tests write under `target/`, which must be on a filesystem with
`O_DIRECT`, such as ext4 or xfs.

```sh
cargo build --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
python3 .github/scripts/changelog.py check        # changelog fragments
python3 .github/scripts/check-escape-hatches.py   # leftover TODOs and the like
```

CI (`.github/workflows/ci.yml`) runs these on every pull request and push to `main`, on
x86-64 with Rust 1.88 and the latest stable, and on aarch64 with stable. It also checks the
static musl builds, the dependencies ([`deny.toml`](deny.toml)), the Markdown and the guide,
and scans the history for secrets.

Longer checks, run by hand:

| Command | What it does |
|---|---|
| `scripts/cross.sh` | Checks aarch64 and static musl builds (needs cross compilers and qemu) |
| `scripts/fuzz.sh` | Fuzzes the decoders (needs a nightly toolchain and `cargo-fuzz`) |
| `scripts/soak.sh` | Runs the server under load with random kills ([Soak testing](docs/guide/src/soak.md)) |
| `scripts/bench-baseline.sh` | Records a benchmark ([Benchmarks](docs/guide/src/benchmarks.md)) |

The guide is built with [mdBook](https://rust-lang.github.io/mdBook/), and its links are
checked with [lychee](https://lychee.cli.rs/):

```sh
docs/guide/cli-reference.sh       # after changing a command's help text
docs/guide/build.sh               # builds docs/guide/book/
lychee --offline --include-fragments 'docs/guide/src/*.md' README.md
```

Markdown files are linted with [rumdl](https://github.com/rvben/rumdl) 0.3.10, configured in
`.rumdl.toml` (90-column prose, `-` bullets, ATX headings, fenced code blocks):

```sh
rumdl check
rumdl fmt       # fixes most findings; rewrap overlong lines by hand
```

User-visible behaviour is documented in the guide (`docs/guide/src/`); keep it in step with
the code.

The guide is published at <https://simdugas.github.io/varve/> by
`.github/workflows/pages.yml`, on every push to `main` that changes it.

## Pull requests

- Keep commits small and focused; each commit should build and pass the tests on its own.
- Describe what changed and why, and link the ADR or issue it relates to.
- For a user-visible change, add a changelog fragment, `changelog.d/<short-slug>.md`,
  instead of editing [`CHANGELOG.md`](CHANGELOG.md): a section heading (`### Added`,
  `### Changed`, `### Deprecated`, `### Removed`, `### Fixed` or `### Security`), a blank
  line, and the entry's bullets ([`changelog.d/README.md`](changelog.d/README.md)).
- Security problems: see [`SECURITY.md`](SECURITY.md) instead of opening a pull request or
  issue.

## Licence

Varve is licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the
[MIT licence](LICENSE-MIT), at your option. Unless you explicitly state otherwise, any
contribution you intentionally submit for inclusion in the work, as defined in the Apache-2.0
licence, is dual licensed as above, without any additional terms or conditions.

## Releasing

Maintainers only:

1. Set the version in `Cargo.toml`.
2. Run `python3 .github/scripts/changelog.py assemble`, which moves the fragments in
   `changelog.d/` into `## [Unreleased]` in `CHANGELOG.md` and deletes them; read the
   result. Then rename `## [Unreleased]` to `## [X.Y.Z] - YYYY-MM-DD` and add an empty
   `## [Unreleased]` above it.
3. Commit, then push the tag `vX.Y.Z`.

Publishing the guide needs Settings → Pages → Source set to "GitHub Actions", once. Until
then the Pages workflow fails and nothing is published.
