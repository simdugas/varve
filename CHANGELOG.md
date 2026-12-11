# Changelog

All notable changes to this project are documented in this file. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project follows
[Semantic Versioning](https://semver.org/spec/v2.0.0.html) (before 1.0, minor releases may
contain breaking changes).

## [Unreleased]

### Added

- `varved`: a single-node message bus server for Linux, with one pinned thread and one
  io_uring per core, and TCP and Unix socket listeners.
- Durability modes: `memory`, `group_commit` and `fsync`.
- Crash recovery: torn writes are cut off, and corruption in the middle of a log refuses
  startup unless `--force-truncate` accepts the loss.
- A lock on the data directory that outlives a killed server's pending writes.
- Named consumers with committed offsets, and anonymous readers.
- Retention by size and by age.
- `varve`: produce, consume, list topics and offsets, show server metrics, and benchmark.
- `varve-client`: a Rust client with batching and LZ4 compression.
- A systemd unit, a startup check of the kernel and resource limits, and static and aarch64
  builds.
