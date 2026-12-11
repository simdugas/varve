# Using `varve`

`varve` produces and consumes records, and shows topics, offsets and
server stats. It talks to a running `varved` with the same protocol as
applications. `varve --help` and `varve <command> --help` list every flag.

## Connecting

| Flag | Default | Meaning |
|------|---------|---------|
| `-a`, `--addr <ADDR>` | `$VARVE_ADDR`, else `127.0.0.1:7400` | Any core of the server: `HOST:PORT`, or a Unix socket path (anything containing `/`). |
| `--connect-timeout <DURATION>` | `5s` | Longest time to connect to a core, handshake included. |
| `--request-timeout <DURATION>` | `30s` | Longest wait for an answer, on top of a long poll's own wait. |
| `-o`, `--output text\|json` | `text` | Output format ([scripting](#scripting-with--o-json)). |

These flags work before or after the command. Durations look like
`500ms`, `5s` or `1m`.

`varve` asks the core it reaches for the topic map, then talks to the core
owning each topic directly, over the same transport: with a socket path
such as `/run/varve/core-0.sock` it uses each core's socket, with
`HOST:PORT` each core's TCP port. Set it once per shell:

```sh
export VARVE_ADDR=/run/varve/core-0.sock
```

## Listing topics

```console
$ varve topics
TOPIC      CORE  ENDPOINT
telemetry  0     127.0.0.1:7400
alarms     1     127.0.0.1:7401
```

## Producing

```sh
varve produce alarms 'pump 3 overheating'      # one record
some-command | varve produce telemetry         # one record per line of stdin
```

Without a value, `varve` reads stdin until it ends: one record per line,
with the newline removed. An empty line is an empty record.

| Flag | Meaning |
|------|---------|
| `-k`, `--key <KEY>` | Same key on every record. |
| `--key-sep <SEP>` | Split each line at the first `SEP` into key and value. A line without `SEP` gets no key. |
| `-0`, `--null` | Records end with a NUL byte instead of a newline (pairs with `find -print0`, `xargs -0`). |
| `--raw` | All of stdin is one record, bytes unchanged (files, images). |
| `--linger <DURATION>` | Longest time a record waits for its batch to fill (default `5ms`). |
| `--batch-bytes <BYTES>` | Send a batch once it reaches this size before compression (default 1 MiB). Keep it at or below the server's `max_batch_bytes`. |
| `--compression lz4\|none` | Batch compression (default `lz4`, kept only when it saves an eighth of the batch; a topic where it doesn't is retried less and less often, ADR 0006). |

```sh
printf 'pump-3:hot\npump-4:ok\n' | varve produce alarms --key-sep :
varve produce firmware --raw < image.bin
```

`varve` waits until every record is acked before exiting: in a durable
mode, that means stored durably. Text output is a summary on stderr, with
the inclusive range of offsets acked; stdout stays empty:

```text
produced 2 records to alarms (offsets 3..4)
```

With `-o json`, stdout gets one line per record, in input order:
`{"offset":3}`, or `{"error":"…"}` for a record that failed. A failed
record doesn't stop the others; `varve` then prints
`varve: K of N records failed: <first error>` on stderr and exits 1, or
3 if the failure was the server becoming unreachable or a timeout.

Records are sent at least once: if the connection breaks, unacked batches
are resent, so a record can be stored twice.

## Consuming

Two ways to read a topic:

- **Anonymous** (no `--name`): starts at the oldest record, never commits,
  and takes no lease. Any number can read at once. For looking at data.
- **Named** (`--name <NAME>`): a consumer that resumes from its committed
  offset and commits what it prints. Only one session per name and topic
  at a time: a second one that tries to read gets `CONSUMER_BUSY`
  (exit 1) until the first one exits or its lease (`consumer_lease`,
  default 30 s) runs out.

```sh
varve consume alarms                         # everything, then stop
varve consume alarms -f                      # then keep waiting for more
varve consume alarms --name pager -f         # resume, print, commit; Ctrl-C to stop
varve consume alarms --from latest -f        # only new records
varve consume alarms -n 10 --from 1200       # 10 records from offset 1200
```

| Flag | Meaning |
|------|---------|
| `--name <NAME>` | Consume as a named consumer: take its lease, resume from its committed offset, commit what was printed. |
| `--from earliest\|latest\|<offset>` | Where to start, overriding the committed offset. |
| `-f`, `--follow` | Keep waiting for new records. Without it, `consume` stops at the end of the log as it was at startup. |
| `-n`, `--count <N>` | Stop after N records. |
| `--no-commit` | With `--name`: resume from the committed offset but don't move it. |
| `--print offset,ts,key` | Text output: print these fields before the value, tab-separated. |
| `--raw-values` | Write the exact bytes of one value and nothing else ([below](#binary-values)). |

### Where a named consumer starts

1. `--from` if given.
2. Otherwise its committed offset.
3. A consumer that never committed starts at the oldest record.

If its committed offset was deleted by retention, the consumer fails with
`OFFSET_OUT_OF_RANGE` (exit 1). Decide what to do: rerun with
`--from earliest` to continue from the oldest record left, or
`--from latest` to skip to new data.

### Commits

A named consumer commits **exactly what it has written**: after each poll
it flushes stdout, then commits up to the last record written, along with
the next request. When it stops (end of the log, `--count`, Ctrl-C, or a
closed pipe), it commits what was fully written and exits. A run that
prints nothing commits nothing, so `--from latest` alone never moves the
committed offset.

Delivery is at-least-once: after a crash of `varve` or the server, the
records since the last acked commit are printed again.

### Text output

One record per line, with the value only, unless `--print` adds fields:

```console
$ varve consume alarms --from 1 --print offset,key
1	k1	v1
2	k2	v2
3	<null>	a
4	<null>	b
5	<null>	<binary, 40 bytes>
6	<null>	tab\there
```

Text output never writes raw binary to a terminal:

- Valid UTF-8 without control characters prints as is.
- Anything else is escaped (`\n`, `\t`, `\x00`, `\x1b`, …), so a record
  stays on one line.
- A value that is mostly binary (over about 30 % non-printable) prints as
  `<binary, N bytes>`.
- A missing key or value prints as `<null>`.
- `ts` is the server's append time, in UTC.

### JSON output

`-o json` writes JSON Lines, one record per line:

```json
{"offset":0,"ts":"2026-12-07T20:32:44.718564Z","key":"dev1","value":"hot"}
{"offset":5,"ts":"2026-12-07T20:41:01.166973Z","key":null,"value_b64":"wfsR5ShtSRqZ…"}
```

A key or value that isn't valid UTF-8 goes into `key_b64` or `value_b64`
(base64) instead of `key` or `value`. A missing key or value is `null`.

### Binary values

`--raw-values` writes the exact bytes of one value: no newline, no
escaping. It needs `-n 1`, can't be combined with `-o json`, and refuses
to write to a terminal:

```sh
varve consume firmware --from 42 -n 1 --raw-values > image.bin
```

## Offsets and lag

```console
$ varve offsets alarms
TOPIC   START  END
alarms  0      7

$ varve offsets alarms --name pager
TOPIC   START  END  COMMITTED  LAG
alarms  0      7    3          4
```

- `START`: the oldest offset still stored (retention moves it up).
- `END`: the offset the next record will get. In durable modes, only
  durably stored records count.
- `COMMITTED`: the consumer's next offset to process; `-` if it never
  committed.
- `LAG`: `END − COMMITTED`.

The server's `consumer_lag` counter gives the same for every consumer at
once ([Observability](observability.md#per-consumer)).

## Stats

```sh
varve stats             # one block per core
varve stats --core 1
```

Every counter and histogram is described in
[Observability](observability.md#stats).

## Scripting with `-o json`

Every command takes `-o json`:

- One-shot commands (`topics`, `offsets`, `stats`) print one JSON object.
- `consume` prints JSON Lines; `produce` prints one line per record.
- Errors still go to stderr as one line, `varve: <message>`, and the exit
  code tells what happened.

```sh
# Lag of one consumer
varve offsets alarms --name pager -o json | jq .lag

# Every consumer's lag across the server
varve stats -o json | jq -r '.cores[].counters[] | select(.name=="consumer_lag") | "\(.label) \(.value)"'

# Process records one by one, committing as they are printed
varve consume jobs --name worker -f -o json | while read -r rec; do
  handle "$(jq -r .value <<<"$rec")"
done
```

In the last example `varve` commits records once they're written to the
pipe, which can be before `handle` has processed them. If processing must
finish before a commit, use `varve-client` from your application instead.

`offsets -o json` returns `{"topic":…,"start":…,"end":…}`, plus
`"consumer"`, `"committed"` and `"lag"` with `--name` (`null` if it never
committed).

## Exit codes

| Code | Meaning |
|------|---------|
| 0 | Success. Also when stdout is closed early (for example `varve consume t \| head`): `varve` commits what was written and exits quietly. |
| 1 | The operation failed: a record wasn't acked, or the server answered with an error such as `UNKNOWN_TOPIC`, `CONSUMER_BUSY` or `OFFSET_OUT_OF_RANGE`. |
| 2 | Usage error: a bad flag or argument. |
| 3 | The server is unreachable or didn't answer in time. |
| 130 | Interrupted by Ctrl-C. |

## Ctrl-C

- `consume`: commits what was printed, exits 130.
- `produce`: stops reading stdin, sends what it has read, waits for those
  acks, exits 130. A line that was only partly read is dropped.
- A second Ctrl-C exits at once.

## Shell completions

```sh
varve completions bash > /etc/bash_completion.d/varve
varve completions zsh  > "${fpath[1]}/_varve"
varve completions fish > ~/.config/fish/completions/varve.fish
```

## `varve bench`

`varve bench` loads existing topics on a running `varved` and measures
throughput and latency. Its main question is the server's maximum
throughput (`--max`). It writes real records to the topics you name and
never deletes them: the topics' retention does. Point it at topics made
for benchmarking, never at production ones.

[`crates/varve-cli/bench.toml`](https://github.com/simdugas/varve/blob/main/crates/varve-cli/bench.toml) is an
example server config with topics `bench-memory`, `bench-group` and
`bench-fsync`, each with 1 GiB retention. Durability is server-wide, so to
compare the modes, start `varved` once per mode, changing `durability`,
and bench the matching topic each time.

```sh
varve bench bench-group --cpus 2-5                       # 12 s plain run
varve bench bench-group --max --slo 10ms --cpus 2-5      # max throughput
varve bench t1 t2 --duration 30s                         # one run each, then compared
```

Each producer and consumer runs on its own thread with its own connection.
Before loading a topic, `varve bench` prints `varve bench: loading topic
<name>` on stderr, then a progress line every second.

### Plain run

| Flag | Default | Meaning |
|------|---------|---------|
| `--producers <N>` | `1` | Producer threads. |
| `--consumers <M>` | `1` | Consumer threads: readers that start at the log end and take no lease. `0` produces only. |
| `-s`, `--message-size <SIZE>` | `100` | Value size: `100`, `4KiB`, `1MiB`. At least 8 B (the value starts with its send time). Alias `--record-size`. |
| `--duration <DURATION>` | `10s` | Measured time. |
| `--warmup <DURATION>` | `2s` | Unmeasured time first. |
| `--rate <RECORDS>` | as fast as possible | Records/s per producer, on a fixed schedule. |
| `--linger`, `--batch-bytes`, `--compression` | as `produce` | Producer batching. |
| `--compressible` | off | Repeated text instead of random bytes. Random bytes keep LZ4 from saving enough to be kept, so MB/s are real bytes. |
| `--cpus <LIST>` | unpinned | Pin the bench threads, e.g. `4-7,10`. |

The report gives, per topic: produced and consumed records/s and MB/s,
ack and end-to-end latency (p50, p99, p999, max), error and timeout
counts, each thread's CPU use, and the owning core's `STATS` change
(fsyncs, bytes appended, `backpressure_waits`).

- **Ack latency** runs from a record's send time to its ack. With
  `--rate`, the send time is when the record was due, so time spent
  waiting on a full producer buffer counts too.
- **End-to-end latency** runs from the send time to the moment a
  consumer reads the record.
- As fast as possible, the producer keeps up to 32 MiB of unacked
  batches, so latencies there show queueing in the client. Use `--rate`
  to measure latency at a given load.

### `--max`

The producers (`--producers`, default 1) each ramp an open-loop rate:

1. One `--warmup`.
2. Steps of `--step` (default `5s`), starting at 1,000 records/s per
   producer and doubling, up to `--max-rate` (per producer) if given.
3. A step fails when its acked rate is under 95 % of the target, or when
   any record fails. After the first failed step, 3 more steps bisect
   between the last good rate and the failed one.
4. A catch-up read: `--consumers` readers (default 1) read everything
   the ramp wrote, as fast as possible.

No consumers read during the ramp unless you pass `--consumers`.

The report has one row per step: target and acked rate (totals over the
producers), MB/s, ack p50/p99/p999, the busiest producer's CPU, and pass
or fail. Below the steps it gives:

- **Peak:** the highest acked rate of any step.
- **Sustainable** (with `--slo <DURATION>`): the highest passing step
  whose ack p99 stayed under the SLO. The ack latency includes
  `--linger` (5 ms by default), so pick the SLO with it in mind.
- **Catch-up read:** records/s and MB/s.

### Client-bound

`varve bench` measures its own threads' CPU time. If any bench thread
used over 90 % of a CPU, overall or during a `--max` step, it prints:

```text
client-bound: this is a lower bound on the server's max (...)
```

The numbers then measure `varve bench`, not the server. Add producers,
pin the threads with `--cpus` to CPUs the server doesn't use, or run the
bench from another machine.

The server pins core *i* to the *i*-th CPU it may use, so keep `--cpus`
clear of those. With `cores = 2` on an unrestricted machine, that's
CPUs 0 and 1.

### Output and exit codes

`-o json` prints one object: `{"mode":"plain"|"max","topics":[…]}`, one
entry per topic with the same content as the text report. The exit code
is 1 if any record failed (3 if it failed by timeout or disconnect), and
otherwise follows the [table above](#exit-codes). Ctrl-C stops the bench
at once, without a report.
