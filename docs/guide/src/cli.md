# CLI reference

Generated from `varved --help` and `varve --help` by
`docs/guide/cli-reference.sh`; do not edit by hand.

## `varved`

```text
Varve server: append-only log over io_uring

Usage: varved [OPTIONS] --config <FILE>

Options:
  -c, --config <FILE>
          TOML config file

          Given more than once, the last one wins.

      --force-truncate <NAME>
          Truncate topic NAME at its first invalid batch (loses data; this run only)

          Recovers topic NAME (or, for __offsets, every core's offsets log) by truncating at the first invalid batch, even if valid data follows it. Loses that data. Applies to this run only. Repeatable.

  -h, --help
          Print help (see a summary with '-h')

  -V, --version
          Print version
```

## `varve`

```text
Command-line tool for Varve: produce, consume and inspect topics

Usage: varve [OPTIONS] <COMMAND>

Commands:
  produce      Append records to a topic, from VALUE or from stdin
  consume      Print a topic's records
  topics       List topics and the core that owns each
  offsets      Show a topic's start and end, and a consumer's committed offset and lag
  stats        Show server metrics, per core
  completions  Print a shell completion script
  bench        Load existing topics and measure throughput and latency
  help         Print this message or the help of the given subcommand(s)

Options:
  -a, --addr <ADDR>
          Server address: HOST:PORT, or a Unix socket path (anything with a `/`)

          [env: VARVE_ADDR=]
          [default: 127.0.0.1:7400]

  -o, --output <OUTPUT>
          Output format

          Possible values:
          - text: Plain text; tables are aligned
          - json: JSON: one object, or JSON Lines for streams of records

          [default: text]

      --connect-timeout <DURATION>
          Longest time to connect to a core, handshake included (e.g. 5s, 500ms)

          [default: 5s]

      --request-timeout <DURATION>
          Longest wait for an answer, on top of a long poll's wait (e.g. 30s)

          [default: 30s]

  -h, --help
          Print help (see a summary with '-h')

  -V, --version
          Print version
```

## `varve produce`

```text
Append records to a topic, from VALUE or from stdin

Usage: varve produce [OPTIONS] <TOPIC> [VALUE]

Arguments:
  <TOPIC>
          Topic

  [VALUE]
          One record with this value; without it, records are read from stdin

Options:
  -a, --addr <ADDR>
          Server address: HOST:PORT, or a Unix socket path (anything with a `/`)

          [env: VARVE_ADDR=]
          [default: 127.0.0.1:7400]

  -k, --key <KEY>
          Key of every record

      --key-sep <SEP>
          Split each record at the first SEP into key and value

  -o, --output <OUTPUT>
          Output format

          Possible values:
          - text: Plain text; tables are aligned
          - json: JSON: one object, or JSON Lines for streams of records

          [default: text]

  -0, --null
          Records on stdin end with NUL instead of a newline

      --connect-timeout <DURATION>
          Longest time to connect to a core, handshake included (e.g. 5s, 500ms)

          [default: 5s]

      --raw
          All of stdin is one record

      --request-timeout <DURATION>
          Longest wait for an answer, on top of a long poll's wait (e.g. 30s)

          [default: 30s]

      --linger <DURATION>
          Longest time a record waits for its batch to fill

          [default: 5ms]

      --batch-bytes <BYTES>
          Send a batch once it reaches this many bytes (before compression)

          [default: 1048576]

      --compression <COMPRESSION>
          Batch compression (LZ4 is kept only when it saves an eighth of the batch)

          Possible values:
          - lz4:  LZ4 block compression
          - none: No compression

          [default: lz4]

  -h, --help
          Print help (see a summary with '-h')
```

## `varve consume`

```text
Print a topic's records

Usage: varve consume [OPTIONS] <TOPIC>

Arguments:
  <TOPIC>
          Topic

Options:
  -a, --addr <ADDR>
          Server address: HOST:PORT, or a Unix socket path (anything with a `/`)

          [env: VARVE_ADDR=]
          [default: 127.0.0.1:7400]

      --name <NAME>
          Consumer name: takes its lease, resumes from its committed offset and commits what was printed. Without one, reads from the log start and never commits

      --from <FROM>
          Where to start: earliest, latest or an offset (overrides the committed offset)

  -o, --output <OUTPUT>
          Output format

          Possible values:
          - text: Plain text; tables are aligned
          - json: JSON: one object, or JSON Lines for streams of records

          [default: text]

      --connect-timeout <DURATION>
          Longest time to connect to a core, handshake included (e.g. 5s, 500ms)

          [default: 5s]

  -f, --follow
          Keep waiting for new records instead of stopping at the log end

  -n, --count <N>
          Stop after N records

      --request-timeout <DURATION>
          Longest wait for an answer, on top of a long poll's wait (e.g. 30s)

          [default: 30s]

      --no-commit
          Don't commit (with --name)

      --print <FIELDS>
          Fields printed before the value, tab-separated (text output)

          Possible values:
          - offset: The record's offset
          - ts:     The record's timestamp (RFC 3339)
          - key:    The record's key

      --raw-values
          Write the exact bytes of one value, nothing else (needs -n 1; not to a terminal)

  -h, --help
          Print help (see a summary with '-h')
```

## `varve topics`

```text
List topics and the core that owns each

Usage: varve topics [OPTIONS]

Options:
  -a, --addr <ADDR>
          Server address: HOST:PORT, or a Unix socket path (anything with a `/`)

          [env: VARVE_ADDR=]
          [default: 127.0.0.1:7400]

  -o, --output <OUTPUT>
          Output format

          Possible values:
          - text: Plain text; tables are aligned
          - json: JSON: one object, or JSON Lines for streams of records

          [default: text]

      --connect-timeout <DURATION>
          Longest time to connect to a core, handshake included (e.g. 5s, 500ms)

          [default: 5s]

      --request-timeout <DURATION>
          Longest wait for an answer, on top of a long poll's wait (e.g. 30s)

          [default: 30s]

  -h, --help
          Print help (see a summary with '-h')
```

## `varve offsets`

```text
Show a topic's start and end, and a consumer's committed offset and lag

Usage: varve offsets [OPTIONS] <TOPIC>

Arguments:
  <TOPIC>
          Topic

Options:
  -a, --addr <ADDR>
          Server address: HOST:PORT, or a Unix socket path (anything with a `/`)

          [env: VARVE_ADDR=]
          [default: 127.0.0.1:7400]

      --name <NAME>
          Consumer name: adds its committed offset and lag

  -o, --output <OUTPUT>
          Output format

          Possible values:
          - text: Plain text; tables are aligned
          - json: JSON: one object, or JSON Lines for streams of records

          [default: text]

      --connect-timeout <DURATION>
          Longest time to connect to a core, handshake included (e.g. 5s, 500ms)

          [default: 5s]

      --request-timeout <DURATION>
          Longest wait for an answer, on top of a long poll's wait (e.g. 30s)

          [default: 30s]

  -h, --help
          Print help (see a summary with '-h')
```

## `varve stats`

```text
Show server metrics, per core

Usage: varve stats [OPTIONS]

Options:
  -a, --addr <ADDR>
          Server address: HOST:PORT, or a Unix socket path (anything with a `/`)

          [env: VARVE_ADDR=]
          [default: 127.0.0.1:7400]

      --core <N>
          Only this core (default: every core)

  -o, --output <OUTPUT>
          Output format

          Possible values:
          - text: Plain text; tables are aligned
          - json: JSON: one object, or JSON Lines for streams of records

          [default: text]

      --connect-timeout <DURATION>
          Longest time to connect to a core, handshake included (e.g. 5s, 500ms)

          [default: 5s]

      --request-timeout <DURATION>
          Longest wait for an answer, on top of a long poll's wait (e.g. 30s)

          [default: 30s]

  -h, --help
          Print help (see a summary with '-h')
```

## `varve completions`

```text
Print a shell completion script

Usage: varve completions [OPTIONS] <SHELL>

Arguments:
  <SHELL>
          Shell

          Possible values:
          - bash: Bash
          - zsh:  Zsh
          - fish: Fish

Options:
  -a, --addr <ADDR>
          Server address: HOST:PORT, or a Unix socket path (anything with a `/`)

          [env: VARVE_ADDR=]
          [default: 127.0.0.1:7400]

  -o, --output <OUTPUT>
          Output format

          Possible values:
          - text: Plain text; tables are aligned
          - json: JSON: one object, or JSON Lines for streams of records

          [default: text]

      --connect-timeout <DURATION>
          Longest time to connect to a core, handshake included (e.g. 5s, 500ms)

          [default: 5s]

      --request-timeout <DURATION>
          Longest wait for an answer, on top of a long poll's wait (e.g. 30s)

          [default: 30s]

  -h, --help
          Print help (see a summary with '-h')
```

## `varve bench`

```text
Load existing topics and measure throughput and latency

Usage: varve bench [OPTIONS] <TOPIC>...

Arguments:
  <TOPIC>...
          Topics to load, one run each (they must exist; the bench never deletes data)

Options:
  -a, --addr <ADDR>
          Server address: HOST:PORT, or a Unix socket path (anything with a `/`)

          [env: VARVE_ADDR=]
          [default: 127.0.0.1:7400]

      --producers <N>
          Producer threads

          [default: 1]

      --consumers <M>
          Consumer threads, anonymous readers (default 1; 0 for produce-only; with --max, none during the ramp unless given)

  -o, --output <OUTPUT>
          Output format

          Possible values:
          - text: Plain text; tables are aligned
          - json: JSON: one object, or JSON Lines for streams of records

          [default: text]

      --connect-timeout <DURATION>
          Longest time to connect to a core, handshake included (e.g. 5s, 500ms)

          [default: 5s]

  -s, --message-size <SIZE>
          Value size: bytes, or with a unit (B, KiB, MiB, GiB); at least 8

          [default: 100]
          [alias: --record-size]

      --duration <DURATION>
          Measured time, after the warmup

          [default: 10s]

      --request-timeout <DURATION>
          Longest wait for an answer, on top of a long poll's wait (e.g. 30s)

          [default: 30s]

      --warmup <DURATION>
          Unmeasured time first

          [default: 2s]

      --rate <RECORDS>
          Records/s per producer, on a fixed schedule (default: as fast as possible)

      --max
          Find the max throughput: ramp the rate up by steps, then bisect

      --step <DURATION>
          Length of each --max step

          [default: 5s]

      --max-rate <RECORDS>
          Highest rate the --max ramp tries, records/s per producer

      --slo <DURATION>
          Ack p99 target for the sustainable rate of --max

      --compressible
          Fill values with repeated text instead of random bytes

      --cpus <LIST>
          Pin the bench threads to these CPUs (e.g. 4-7,10); keep them apart from the server's cores

      --linger <DURATION>
          Longest time a record waits for its batch to fill

          [default: 5ms]

      --batch-bytes <BYTES>
          Send a batch once it reaches this many bytes (before compression)

          [default: 1048576]

      --compression <COMPRESSION>
          Batch compression (LZ4 is kept only when it saves an eighth of the batch)

          Possible values:
          - lz4:  LZ4 block compression
          - none: No compression

          [default: lz4]

  -h, --help
          Print help (see a summary with '-h')
```
