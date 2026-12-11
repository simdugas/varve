# Installation

Varve is two binaries: `varved`, the server, and `varve`, the command-line tool. Both run
on Linux 5.10 or newer with io_uring, on `x86_64` or `aarch64`
([ADR 0001](https://github.com/simdugas/varve/blob/main/docs/adr/0001-scope-and-deployment-model.md)). See
[Requirements](running.md#requirements) for the details.

There is no packaged release yet; build from source.

## From source

You need Rust 1.88 or later (the minimum supported version, `rust-version` in
`Cargo.toml`).

```sh
git clone https://github.com/simdugas/varve.git
cd varve
cargo build --release -p varve-server -p varve-cli
sudo install -m 0755 target/release/varved target/release/varve /usr/local/bin/
```

This builds two binaries:

- `target/release/varved`: the server.
- `target/release/varve`: the command-line tool ([guide](using-varve.md)).

The release profile uses fat LTO and one codegen unit, so release builds are slow.

`varved -V` prints the version.

## Static and cross builds

For an ARM board, build on the board or cross-compile. A static musl build
needs no libc on the target and runs on any Linux of the right
architecture (io_uring still needed). The repository's
`.cargo/config.toml` sets the linkers. Setup on Debian or Ubuntu:

```sh
sudo apt install gcc-aarch64-linux-gnu musl-tools qemu-user
rustup target add aarch64-unknown-linux-gnu \
    x86_64-unknown-linux-musl aarch64-unknown-linux-musl
```

Then, for example:

```sh
cargo build --release --target aarch64-unknown-linux-musl -p varve-server -p varve-cli
# -> target/aarch64-unknown-linux-musl/release/{varved,varve}
```

Use `x86_64-unknown-linux-musl` for a static `x86_64` build, or
`aarch64-unknown-linux-gnu` for a glibc one. The binaries keep line
tables for backtraces; `strip` (or `aarch64-linux-gnu-strip`) takes them
from about 10 MB to under 2 MB.

To work on Varve itself, see [`CONTRIBUTING.md`](https://github.com/simdugas/varve/blob/main/CONTRIBUTING.md), which
covers building, the tests and the other checks.
