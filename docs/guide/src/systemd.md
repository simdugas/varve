# Running under systemd

The repository ships a unit, a sample config and a `sysusers.d` entry in
[`packaging/systemd/`](https://github.com/simdugas/varve/tree/main/packaging/systemd):

| File | Install as |
|------|------------|
| `varved.service` | `/etc/systemd/system/varved.service` |
| `varved.toml` | `/etc/varve/varved.toml` |
| `varve.sysusers` | `/etc/sysusers.d/varve.conf` (creates the `varve` user and group) |

```sh
cargo build --release -p varve-server -p varve-cli
sudo install -m 0755 target/release/varved /usr/bin/varved
sudo install -m 0755 target/release/varve /usr/bin/varve
sudo install -m 0644 packaging/systemd/varved.service /etc/systemd/system/
sudo install -m 0644 packaging/systemd/varve.sysusers /etc/sysusers.d/varve.conf
sudo install -D -m 0644 packaging/systemd/varved.toml /etc/varve/varved.toml
sudo systemd-sysusers
sudo systemctl daemon-reload
sudo systemctl enable --now varved
```

Edit `/etc/varve/varved.toml` to declare your topics before starting it
([reference](configuration.md)). The unit passes `systemd-analyze verify`,
but hasn't been run under systemd as root yet: treat it as a starting
point and check it on your system.

## What the unit sets

- **`Type=exec`**, `ExecStart=/usr/bin/varved --config /etc/varve/varved.toml`.
  `varved` runs in the foreground and doesn't send readiness notifications
  (`sd_notify`); it is ready when it logs `main started …`.
- **`User=varve`, `Group=varve`.** No capabilities
  (`CapabilityBoundingSet=` is empty): `varved` needs none. If
  `kernel.io_uring_disabled = 1`, uncomment `SupplementaryGroups=` and name
  the group in `kernel.io_uring_group` ([preflight](running.md#startup-preflight)).
- **`StateDirectory=varve`** creates `/var/lib/varve` (the sample's
  `data_dir`) and **`RuntimeDirectory=varve`** creates `/run/varve` (its
  `uds_dir`), both owned by `varve`, mode `0750`. `/run/varve` is removed
  on stop; `varved` creates its sockets again at the next start.
  **`UMask=0007`** makes the sockets `srwxrwx---`, so members of the
  `varve` group can connect (`usermod -aG varve <user>`). If you move
  `data_dir` or `uds_dir`, change `ReadWritePaths=` and
  `RequiresMountsFor=` too.
- **`KillSignal=SIGTERM`, `TimeoutStopSec=20s`:** longer than
  `shutdown_timeout` (default 10 s), so a graceful shutdown can finish
  before systemd sends `SIGKILL`. Raise both together.
- **`Restart=on-failure`, `RestartSec=1s`.** The startup interlock is
  what makes an immediate restart safe
  ([Restarting after a crash](running.md#restarting-after-a-crash)); the delay only
  avoids a tight restart loop, and is an extra precaution.
- **`LimitNOFILE=65536`** and **`LimitMEMLOCK=infinity`** (only matters
  before Linux 5.12); the [preflight](running.md#startup-preflight) warns when either
  is too low.
- **Hardening:** `NoNewPrivileges`, `ProtectSystem=strict` with
  `ReadWritePaths=/var/lib/varve /run/varve`, `ProtectHome`, `PrivateTmp`,
  `PrivateDevices`, `ProtectKernelTunables`, `ProtectKernelModules`,
  `ProtectKernelLogs`, `ProtectControlGroups`, `ProtectHostname`,
  `RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6`, `RestrictNamespaces`,
  `RestrictRealtime`, `RestrictSUIDSGID`, `LockPersonality`,
  `MemoryDenyWriteExecute`. There is deliberately **no
  `SystemCallFilter=`**: a filter that misses the `io_uring_*` calls
  stops `varved` at startup. Nothing restricts `sched_setaffinity` (each
  core pins itself to a CPU) or raising the retention thread's nice
  value. The seccomp-based ones (`NoNewPrivileges`,
  `RestrictAddressFamilies`, `RestrictNamespaces`, `RestrictRealtime`,
  `RestrictSUIDSGID`, `LockPersonality`, `MemoryDenyWriteExecute`) were
  checked with io_uring, `O_DIRECT` and a graceful stop in a user-level
  transient unit; the namespace-based ones need root and are untested.

## Notes

- Logs go to the journal: `journalctl -u varved`.
- To choose the CPUs the cores pin to, add `CPUAffinity=` ([CPUs](running.md#cpus)).
- **Never put `--force-truncate` in the unit file.** It is a one-time
  decision to lose data ([Recovery](recovery.md)); left in place, it would
  silently truncate after the next corruption too.
- Exit codes: `0` after a graceful stop; `78` (`EX_CONFIG`) when startup
  can't succeed until you change something (an unreadable or invalid
  config, an unknown `--force-truncate` name, a preflight refusal); `2`
  for a usage error; `1` for any other failure. The unit sets
  `RestartPreventExitStatus=78`, so systemd doesn't retry a start that
  can only fail again. `systemctl status varved` and the journal show why.
- A startup that fails with mid-log corruption exits 1, and
  `Restart=on-failure` restarts it, which fails the same way until you
  recover ([Recovery](recovery.md)). That is harmless, and systemd's
  start rate limit eventually stops retrying. A data dir still locked
  after the 10 s wait also exits 1: a retry succeeds once the other
  `varved` (or a dead one's rings) lets go of it.
- Clients can use the Unix sockets (`/run/varve/core-<i>.sock`) or TCP
  (`127.0.0.1:7400 + i`). A socket file left behind by a crash is
  replaced at the next start.

Other supervisors (runit, s6, a container's init) work the same way: run
it in the foreground, send `SIGTERM` to stop, allow more than
`shutdown_timeout` before killing it.
