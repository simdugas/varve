# Running the server

## Command line

```text
varved [OPTIONS] --config <FILE>
```

| Flag | Meaning |
|------|---------|
| `-c`, `--config <FILE>` | The TOML config file ([reference](configuration.md)). Required. Given twice, the last one wins. |
| `--force-truncate <NAME>` | Recover topic `NAME` by truncating at its first invalid batch, **even if valid data follows it**. This loses data and applies to this run only. Repeatable. `__offsets` means every core's offsets log. A name that is neither a configured topic nor `__offsets` is refused (exit 78). See [Recovery](recovery.md). |
| `-h`, `--help` | Help. `-h` gives the short form, `--help` the long one. |
| `-V`, `--version` | Version. |

Exit codes:

| Code | When |
|------|------|
| 0 | Help or version printed, or the server stopped after a graceful shutdown. |
| 1 | Startup failed in a way a retry may fix (a port taken, a data directory in use, mid-log corruption, …), or a shutdown was forced by a second signal or by `shutdown_timeout`. |
| 2 | A usage error: an unknown flag, or a missing `--config`. |
| 78 | Startup cannot succeed until something changes: the config cannot be read or is invalid, a `--force-truncate` name is unknown, or the [startup preflight](#startup-preflight) refused (io_uring missing or disabled, kernel too old, …). |

Errors are printed as log lines on stderr ([log format](observability.md#logs)),
for example:

```text
2026-12-07T20:34:21.134Z ERROR main /etc/varve/varved.toml: unknown key bogus
2026-12-07T20:34:21.774Z ERROR main core 0: binding 127.0.0.1:7400: Address already in use (os error 98)
```

## Requirements

### Kernel and io_uring

- **Linux 5.10 or newer** with io_uring
  ([ADR 0001](https://github.com/simdugas/varve/blob/main/docs/adr/0001-scope-and-deployment-model.md)). The io_uring
  operations `varved` submits need 5.6 (the list is at the top of
  `crates/varve-server/src/preflight.rs`); 5.10 is the supported floor.
  There is no fallback to epoll.
- **`kernel.io_uring_disabled`** (Linux 6.6+): `0` allows io_uring for
  everyone. `1` allows it only for members of the group in
  `kernel.io_uring_group` (and for processes with `CAP_SYS_ADMIN`), so run
  `varved` as a member of that group. `2` disables io_uring entirely, and Varve can't run.
- **Seccomp:** container runtimes often block the io_uring syscalls in
  their default seccomp profile (recent Docker releases do). Run the
  container with a profile that allows `io_uring_setup`,
  `io_uring_enter` and `io_uring_register`.
- **Locked memory:** on kernels before 5.12, io_uring's ring memory counts
  against `RLIMIT_MEMLOCK`. Each data-plane core has its own ring of 1024
  entries (about 104 KiB), so the old 64 KiB default is too small. Raise
  the limit (`LimitMEMLOCK=infinity` under systemd, see below). From 5.12
  on, ring memory is charged to the memory cgroup instead.
- **Open files:** every segment file of every topic stays open, plus one
  descriptor per client connection. With the default 64 MiB segments, a
  topic retaining 4 GiB holds about 64 files. Raise `RLIMIT_NOFILE` well
  above your total segment count (`LimitNOFILE=65536` is plenty).

### Startup preflight

Before any core starts, `varved` checks the kernel, the io_uring sysctls,
its resource limits and the data directory. It sets up a ring like a
core's (1024 entries) and asks the kernel which io_uring operations it
supports (`IORING_REGISTER_PROBE`).

**Refusals** stop startup with exit code 78 (`EX_CONFIG`), as an invalid config does, and
one `ERROR main` line saying what's wrong and how to fix it:

| Line starts with | Cause | Fix |
|------------------|-------|-----|
| `Linux <release> is too old` | Kernel below 5.10. | Upgrade the kernel. |
| `io_uring is disabled (kernel.io_uring_disabled = 2)` | io_uring switched off for everyone. | `sysctl -w kernel.io_uring_disabled=0` (persist it in `/etc/sysctl.d/`), or `1` with the group below. |
| `io_uring is restricted to kernel.io_uring_group (gid <g>)` | `kernel.io_uring_disabled = 1` and `varved`'s user isn't in group `<g>`. | Add the user to the group (`SupplementaryGroups=` under systemd), or set the sysctl to `0`. |
| `io_uring is restricted to CAP_SYS_ADMIN` | `kernel.io_uring_disabled = 1` and no `kernel.io_uring_group` set. | Set `kernel.io_uring_group` to a group the user is in, or the sysctl to `0`. |
| `io_uring_setup was denied` | A seccomp profile (Docker's default, for example) or a security module blocks io_uring. | Allow `io_uring_setup`, `io_uring_enter` and `io_uring_register`. |
| `io_uring_setup failed (…): the kernel is built without io_uring` | `CONFIG_IO_URING` is off. | Use a kernel with it enabled. |
| `io_uring_setup failed (…): on Linux <release> (before 5.12) the ring is charged to RLIMIT_MEMLOCK` | The locked-memory limit is too low for the ring. | `LimitMEMLOCK=infinity` under systemd, `ulimit -l unlimited` in a shell. |
| `io_uring_setup failed (…) for a ring of 1024 entries` | Any other setup error. | Check the reason in parentheses. |
| `can't list the io_uring opcodes` | The kernel has no `IORING_REGISTER_PROBE` (before 5.6). | Upgrade the kernel. |
| `io_uring on Linux <release> lacks opcodes varved needs: …` | A patched or unusual kernel without some operations. | Use Linux 5.10 or newer with a stock io_uring. |

For example:

```text
2026-12-07T21:23:41.029Z ERROR main io_uring_setup was denied (Operation not permitted (os error 1)): a seccomp profile (container runtimes block io_uring by default) or a security module forbids it; allow io_uring_setup, io_uring_enter and io_uring_register
```

**Warnings** start the server anyway, with a `WARN  main` line:

| Line starts with | Cause | Fix |
|------------------|-------|-----|
| `can't parse the kernel release` | `uname -r` isn't `<major>.<minor>…`; the version check is skipped. | Nothing, if the kernel is 5.10 or newer. |
| `RLIMIT_MEMLOCK is <n> bytes, but on Linux <release> (before 5.12) …` | The limit can't hold one ring per core: cores may fail to start with `io_uring runtime: Cannot allocate memory`. | `LimitMEMLOCK=infinity`. |
| `RLIMIT_NOFILE is <n>, but this config needs about <m> open files` | The open-file limit can't cover the topic directories and the segments `retention_bytes` keeps, plus rings, listeners and 256 connections. Topics without `retention_bytes` count as two segments, so the real need can be higher. | `LimitNOFILE=65536`, or `ulimit -n`. |
| `data_dir <dir> is on tmpfs` (or `ramfs`) | Durable mode on a RAM filesystem: everything is gone at reboot. | Use ext4 or xfs, or `durability = "memory"`. |
| `data_dir <dir> is on <fs>, a network or FUSE filesystem` | nfs, smb, cifs, 9p or FUSE: often no `O_DIRECT`, or `fdatasync` not honored. | Use ext4 or xfs on local storage. |

The `varve` CLI needs io_uring too: the same kernel, sysctl and seccomp
rules apply to it.

### The data directory

In the durable modes (`group_commit`, `fsync`), every segment file is
opened with `O_DIRECT` ([ADR 0007](https://github.com/simdugas/varve/blob/main/docs/adr/0007-odirect-io-and-memory-pool.md)).
So `data_dir` must be on a filesystem that supports `O_DIRECT` and keeps
data across a reboot: **ext4 or xfs on the device's own storage**.

- **Not tmpfs** (nor `/dev/shm`, nor `/run`). On older kernels tmpfs
  refuses `O_DIRECT` and `varved` fails to start with
  `<dir>: no O_DIRECT support (…)`. Newer kernels (6.6+) accept `O_DIRECT`
  on tmpfs, and `varved` then starts, but everything lives in RAM and is
  gone at reboot: the durable modes promise nothing there. If you want
  data in memory, use `durability = "memory"`, which doesn't touch the
  disk at all.

- Network filesystems often lack `O_DIRECT` or don't honor `fdatasync`.
  Don't use them.

- At startup each topic directory is probed with a short-lived file named
  `.odirect-probe`. The I/O block size is taken from `statx`
  (`STATX_DIOALIGN` on Linux 6.1+, otherwise the preferred I/O size), at
  least 4 KiB.

- `varved` creates `data_dir` and its subdirectories if they don't exist.
  The user running it needs write access.

- **One server per data directory, enforced.** Before opening any log,
  `varved` takes an exclusive lock (`flock`) on `<data_dir>/varved.lock`,
  and every core registers the lock in its io_uring. The lock is released
  only once the server's rings are gone, after their last write has landed,
  not when the process exits ([Restarting after a crash](#restarting-after-a-crash)).
  If the lock is held, `varved` waits for it, up to 10 s, saying so once:

  ```text
  <timestamp> WARN  main waiting up to 10s for the lock on data_dir /var/lib/varve: another varved runs, or the writes of one that just exited are still landing
  <timestamp> INFO  main got the lock on data_dir /var/lib/varve after 183.4ms
  ```

  If it is still held after 10 s, startup fails with exit code 1:

  ```text
  <timestamp> ERROR main data_dir /var/lib/varve is in use: another varved process holds /var/lib/varve/varved.lock (waited 10s; a varved that just died holds it until its last writes complete)
  ```

  That means another live `varved` uses this `data_dir` (even with other
  ports; find it with `fuser -v /var/lib/varve/varved.lock` or
  `ps -C varved`), or, rarely, one that died but whose storage device
  hasn't completed its writes 10 s later (a stuck or failing disk: check
  `dmesg`). Exit 1 lets a supervisor retry, which succeeds once the lock
  is free.

  A stale `varved.lock` file never blocks a restart; don't delete it (the
  lock is on the open file, not the file's existence). The lock is
  advisory and local: it doesn't work across machines on a network
  filesystem (which Varve doesn't support anyway).

In `memory` mode `data_dir` is optional and ignored: nothing is written to
disk.

Layout ([ADR 0004](https://github.com/simdugas/varve/blob/main/docs/adr/0004-topics-and-configuration.md),
[ADR 0011](https://github.com/simdugas/varve/blob/main/docs/adr/0011-consumer-offsets.md)):

```text
<data_dir>/
  varved.lock                            held by the running server
  topics/<topic>/<base_offset:020>.log   segment files (pre-allocated)
  topics/<topic>/<base_offset:020>.idx   sparse indexes (derived, rebuilt if missing)
  offsets/core-<i>/…                     each core's consumer-offsets log
```

A topic's directory doesn't depend on the core that owns it. Changing
`cores` or a topic's `core` pin only needs a restart; no data moves.

When `cores` goes down, the offsets logs of the removed cores
(`offsets/core-N` with `N >= cores`) are read at the next startup, so
their consumers keep their offsets on the cores that now own the topics.
Once every live core has stored those offsets durably, `varved` deletes
the removed cores' directories, before it logs `main started`
([ADR 0011](https://github.com/simdugas/varve/blob/main/docs/adr/0011-consumer-offsets.md)):

```text
<timestamp> INFO  main deleted /var/lib/varve/offsets/core-3: the offsets of the removed core are in the live cores' logs
```

A crash during the deletion is safe: the next startup reads what is left
and deletes it again. A failed deletion only logs a warning and is retried
at the next startup. Don't delete these directories by hand.

### CPUs

`varved` runs one data-plane thread per core (`cores`, default: the number
of CPUs it may use minus one, at least 1), each pinned to a CPU
([ADR 0003](https://github.com/simdugas/varve/blob/main/docs/adr/0003-thread-per-core-sharding.md)). Core `i` is pinned to
the `i`-th CPU of the process's CPU affinity mask (wrapping around if there
are more cores than CPUs). The default core count also follows the
affinity mask and the cgroup CPU quota.

So you can choose the CPUs with `taskset` or systemd's `CPUAffinity=`. For
example, with `CPUAffinity=2 3` the default is one core, pinned to CPU 2.
A failed pin is logged as a warning and the core runs unpinned.

A separate retention thread runs unpinned at `nice` 10
([ADR 0012](https://github.com/simdugas/varve/blob/main/docs/adr/0012-retention.md)).

### Memory

The memory pool (`memory_pool_bytes`, default 8 MiB per core and at least
64 MiB) is allocated at startup and doesn't grow. In `memory` mode, topic
data takes up to `memory_mode_max_bytes` on top of that. See
[Retention and sizing](sizing.md).

## Shutdown

On the first `SIGTERM` or `SIGINT`
([ADR 0013](https://github.com/simdugas/varve/blob/main/docs/adr/0013-shutdown-and-observability.md)):

1. Every core stops accepting connections. New requests on existing
   connections get `SHUTTING_DOWN`.
2. In-flight requests finish: pending produces are written and synced as
   the durability mode requires, and their acks are sent. Long polls
   answer at once with what they have.
3. Every log is synced.
4. The process exits with code 0, after logging `main stopped`.

A second signal, or `shutdown_timeout` (default 10 s) passing, exits at
once with code 1. That is always safe: startup runs recovery anyway, and
nothing unacknowledged was ever promised. There is no clean-shutdown
marker; every startup recovers the same way ([Recovery](recovery.md)).

## Restarting after a crash

Restarting after a crash, a `SIGKILL` or a power loss needs nothing
special: startup recovers every log ([Recovery](recovery.md)).

**A restart may wait for the dead server's writes.** After a `SIGKILL`
or a crash, writes the dead process had in flight through io_uring can
still land on disk after the process is gone: measured here up to about
200 ms later, longer on slow or busy storage
([ADR 0009](https://github.com/simdugas/varve/blob/main/docs/adr/0009-crash-recovery.md)). Recovery must not
run before they land. `varved` handles this itself: the data-dir lock
lives as long as the dead server's rings, which go away only after their
last write, and startup waits for it (up to 10 s, logging `waiting up to
10s for the lock on data_dir …`). A restart right after a crash typically
waits 50–350 ms; after a clean stop, a few milliseconds at most.

So an immediate restart is safe. A supervisor restart delay
(`RestartSec=1s` in the shipped unit; systemd's default is 100 ms) is
still worth keeping as an extra precaution and to avoid a tight restart
loop, but it isn't what protects the data.
