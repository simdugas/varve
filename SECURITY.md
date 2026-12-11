# Security policy

Varve accepts data from local applications, or from a network it is bound to, and promises
to keep what it acknowledges. Security reports are taken seriously.

## Reporting a vulnerability

Please **do not open a public issue** for a security problem.

Report it privately through GitHub's
[private vulnerability reporting](https://github.com/simdugas/varve/security/advisories/new)
for this repository. Include:

- the Varve version (`varved --version`), kernel version and platform;
- what an attacker can do, and the conditions it needs;
- steps to reproduce, ideally with a minimal config and client.

You should get an acknowledgement within a few days. Once a fix is ready, it is released
and the advisory is published with credit, unless you prefer to stay anonymous.

## What is in scope

A way to break any of these is a vulnerability:

- **Malformed input:** a client's bytes crash the server, corrupt its memory, or make it
  use resources beyond its configured limits.
- **File access:** a client makes the server read or write outside `data_dir` and
  `uds_dir`.
- **Stored data:** a client corrupts or destroys acknowledged data in a way the protocol
  does not allow.
- **Disclosure:** a client reads memory, or data that is not a topic's records or the
  server's metrics.
- **The client library and `varve`:** a malicious server crashes them or corrupts their
  memory.

Varve has no TLS or authentication by design
([ADR 0001](docs/adr/0001-scope-and-deployment-model.md)): anyone who can connect can read
and write every topic. That alone is not a vulnerability. Bind TCP to localhost or protect
the port, and restrict Unix sockets with file permissions.

Lost or corrupted data that no attacker caused is a serious bug: please open a normal
issue.

## Supported versions

Before 1.0, only the latest release receives security fixes.
