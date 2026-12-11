<p align="center">
  <a href="https://github.com/simdugas/varve/actions/workflows/ci.yml"><img src="https://github.com/simdugas/varve/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <img src="https://img.shields.io/badge/MSRV-1.88-blue" alt="MSRV 1.88">
  <a href="#licence"><img src="https://img.shields.io/badge/licence-MIT%20OR%20Apache--2.0-blue" alt="Licence: MIT OR Apache-2.0"></a>
</p>

# Varve

Varve is a fast, durable, single-node message bus for Linux, built on io_uring with a
thread-per-core design.

Applications append records to named topics and read them back in order, from any offset.
Varve runs as one service next to the applications that use it, on anything from a server
to a small ARM board. In its durable modes, an acknowledged record survives a crash or a
power loss.

## How it works

Each topic is owned by one thread, pinned to a CPU with its own io_uring, so the data path
has no locks between cores. Records are stored in append-only segment files written with
`O_DIRECT`. For more details, see [How it works](docs/guide/src/how-it-works.md).

## Quick start

Varve needs Linux 5.10 or newer with io_uring, and Rust 1.88 or later. Build it from
source. For other details, see [Installation](docs/guide/src/installation.md).

```sh
git clone https://github.com/simdugas/varve.git
cd varve
cargo build --release -p varve-server -p varve-cli
export PATH="$PWD/target/release:$PATH"
```

**Start** the server with one topic. Its data goes in `varve-data/`, which must be on a
real disk, not tmpfs.

```sh
cat > varved.toml <<'EOF'
data_dir = "varve-data"
durability = "group_commit"

[[topic]]
name = "telemetry"
retention_bytes = "1GiB"
EOF

varved -c varved.toml &
```

**Produce** a record and **consume** it.

```sh
echo hello | varve produce telemetry
varve consume telemetry
```

```text
hello
```

### Next steps

- [Use the `varve` command](docs/guide/src/using-varve.md).
- [Choose a durability mode](docs/guide/src/durability.md).
- [Run it under systemd](docs/guide/src/systemd.md).

## Development status

Varve is a new project in active development. The wire protocol, the on-disk format and the
Rust API may change before 1.0. It has no TLS or authentication, so keep it on localhost or
a trusted network. For more details, see
[Status](docs/guide/src/introduction.md#status).

## Documentation

- [Varve User Guide](https://simdugas.github.io/varve/)
- [Architecture Decision Records](docs/adr/README.md): why Varve works the way it does.
- [CHANGELOG](CHANGELOG.md), [CONTRIBUTING](CONTRIBUTING.md), [SECURITY](SECURITY.md).

## Licence

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the
[MIT licence](LICENSE-MIT), at your option.
