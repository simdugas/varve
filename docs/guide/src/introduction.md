# Introduction

Varve is a single-node message bus for Linux. Applications append records to named topics
and read them back in order, from any offset.

It is built for edge hardware, such as industrial PCs, gateways and small ARM boards, where
it runs as one service next to the applications that use it. There is no cluster, no
replication and no partitions. Its goals are high throughput and low latency per watt, and
strict correctness of acknowledged data:

> A batch that has been acknowledged to a producer under a durable mode is never lost and
> never corrupted by any later action of the server, including after a crash or power loss.

This promise needs storage that honours `fdatasync`. See
[Choosing a durability mode](durability.md).

## Status

Varve is at 0.1 and in active development. The wire protocol, the on-disk format and the
Rust API may change before 1.0.

Supported today:

- Three durability modes: `memory`, `group_commit` and `fsync`.
- Named consumers with committed offsets, and anonymous readers.
- Retention by size and by age.
- A Rust client, `varve-client`, and the `varve` command-line tool.
- TCP and Unix sockets.

Not supported:

- **TLS and authentication.** TCP binds to `127.0.0.1` by default. If you bind to another
  address, protect the port with a firewall or a VPN. Unix sockets are protected by their
  file permissions.
- **Exactly-once delivery.** Delivery is at least once: a producer that loses its
  connection resends, so a consumer can see a record twice.
- **Topics created at run time.** Topics are declared in the config file, and adding or
  removing one takes a restart.

## Design

The design decisions are recorded as Architecture Decision Records in
[`docs/adr/`](https://github.com/simdugas/varve/tree/main/docs/adr).
