# Getting started

With `varved` and `varve` [installed](installation.md), write a config file:

```toml
data_dir = "varve-data"
durability = "group_commit"

[[topic]]
name = "telemetry"
retention_bytes = "1GiB"
```

`data_dir` must be on a real disk with ext4 or xfs, not tmpfs
([The data directory](running.md#the-data-directory)). Without `retention_bytes` or
`retention_age`, a topic grows until the disk is full.

Save it as `varved.toml` and start the server:

```sh
varved -c varved.toml
```

It is ready when it logs `main started`. In another terminal, produce a record and read it
back:

```sh
echo hello | varve produce telemetry
varve consume telemetry
```

```text
hello
```

## Next

- [Using `varve`](using-varve.md): producing, consuming, offsets and scripting.
- [Choosing a durability mode](durability.md): what survives a crash or a power loss.
- [Configuration](configuration.md): every key.
- [Running under systemd](systemd.md): the unit file and what it sets.
