# varve-server integration tests

Home of the crash-injection harness and invariant tests required by
[ADR 0014](../../../docs/adr/0014-verification-strategy.md).

## Waiting in the end-to-end tests

The cores, the flushers and the retention thread run on their own threads,
and the tests run beside other load. A fixed `sleep` before an assertion on
their work is a flake. Wait for what the test means instead:
`support::e2e::eventually` over the observable result (offsets, files) or a
`STATS` counter (`produce_requests` counts a produce once it is appended,
`fetch_requests` a fetch once it arrives). To show that a request *waits*,
look for the wait itself (`backpressure_waits`), not for a missing ack after
a timeout. Unlinking a dropped segment happens on the retention thread after
the log start moves.
