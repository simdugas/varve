# Benchmarks

Throughput baselines, so performance changes can be measured against
them. Numbers are only comparable on the same machine with the same
method. Each recorded run keeps its raw reports in a dated directory under
[`benchmarks/`](https://github.com/simdugas/varve/tree/main/docs/benchmarks).

## Method

[`scripts/bench-baseline.sh`](https://github.com/simdugas/varve/blob/main/scripts/bench-baseline.sh) records a run:

- **Server:** `varved` from a release build, with
  [`crates/varve-cli/bench.toml`](https://github.com/simdugas/varve/blob/main/crates/varve-cli/bench.toml):
  `cores = 2`, 256 MiB pool, group commit every 2 ms or 1 MiB, 64 MiB
  segments, 1 GiB retention. It runs under `taskset -c 0,1`. Durability is
  server-wide (ADR 0008), so `varved` is restarted on an empty data dir for
  each mode.
- **Bench:** `varve bench --max` over the Unix socket, its threads pinned
  to CPUs 2–5. On a 6-core SMT CPU, that keeps it off the server's CPUs
  and their siblings. It uses the defaults: random (incompressible)
  values, LZ4 tried and mostly skipped, 5 ms linger, 1 MiB batches, 5 s steps, a
  catch-up read by 1 consumer. Three runs per mode:
  - 100 B values, 1 producer;
  - 1 KiB values, 1 producer;
  - 1 KiB values, 4 producers.
- **Micro-benches:** `cargo bench -p varve-proto` (criterion).
- **Options**, as environment variables: `MODES` and `RUNS` pick a subset,
  `BENCH_FLAGS` adds bench flags, `IDLE` sets the idle in seconds, `PROTO=0`
  skips the micro-benches, `DATA_ROOT` picks another filesystem, and
  `BASELINE_FORCE=1` runs on a busy machine.
- **Disk state:** the script idles 60 s before each durable run and logs
  the disk's write and flush times every second (see "Variability" below).
- **Quiet machine:** the script refuses to start above a load average
  of 1. During a run the load stays at about 3, which is the server and
  the bench themselves.

**Reading the numbers:**

- **Peak** is the highest acked rate of any `--max` step.
- **Sustainable** is the highest passing step whose ack p99 stayed under
  50 ms.
- The ack latency includes the 5 ms linger. Durable modes also include
  the group-commit interval and the `fdatasync`, so even an idle durable
  topic has an ack p99 of 12–20 ms.
- "Client-bound" means a bench producer used over 90 % of a CPU. The
  server's real maximum is then higher than the number shown.

## Results: 2026-12-10

AMD Ryzen 5 5600X (6 cores, 12 threads), Linux 7.0.0-44, ext4 on a Sabrent
Rocket 4.0 2 TB NVMe (69 % full). All topics of a run are on one server
core. One run each. Raw reports: memory in
[`benchmarks/2026-12-10/`](https://github.com/simdugas/varve/tree/main/docs/benchmarks/2026-12-10), durable modes in
[`benchmarks/2026-12-10-durable/`](https://github.com/simdugas/varve/tree/main/docs/benchmarks/2026-12-10-durable).

| Mode | Run | Peak rec/s | Peak MB/s | Sustainable rec/s (p99 < 50 ms) | Ack p99 at 64 k rec/s | Catch-up read MB/s |
|---|---|---:|---:|---:|---:|---:|
| memory | 100 B × 1 | 4.92 M ¹ | 492 | 4.10 M | 7.2 ms | 1,877 |
| memory | 1 KiB × 1 | 1.14 M | 1,167 | 1.02 M | 7.6 ms | 2,707 |
| memory | 1 KiB × 4 | 1.12 M | 1,145 | 1.02 M | 7.2 ms | 2,510 |
| group_commit | 100 B × 1 | 4.41 M ¹ | 441 | 4.10 M | 11.3 ms | 880 |
| group_commit | 1 KiB × 1 | 532 k | 545 | 512 k | 11.9 ms | 983 |
| group_commit | 1 KiB × 4 | 512 k | 524 | 512 k | 11.2 ms | 918 |
| fsync | 100 B × 1 | 4.85 M ¹ | 485 | 4.10 M | 16.5 ms | 889 |
| fsync | 1 KiB × 1 | 512 k | 524 | 256 k | 8.9 ms | 847 |
| fsync | 1 KiB × 4 | 352 k | 360 | 256 k | 9.2 ms | 1,032 |

¹ Client-bound: a lower bound.

In the last run, the 512 k step stalled (ack p99 2.31 s), so the search
never went back above 352 k.

## Variability

Durable results depend on the drive, whose speed changes during a run:

- **Flush time.** The drive's flushes take 0.4 ms or 2.4 ms, and it switches
  between the two partway through a load, with or without Varve. Idling
  doesn't always restore the faster state. An earlier run the same day,
  without idling between runs, measured an ack p99 of 19–27 ms at 64 k
  rec/s of 1 KiB values, against 9–12 ms above, and a sustainable rate of
  128–256 k rec/s. Its reports are in `benchmarks/2026-12-10/`.
- **Stalls under overload.** Past the sustainable rate, throughput can
  collapse, with ack latencies of seconds. In two of three repeats of
  group_commit, 1 KiB × 1, a 64 KiB write slowed from about 0.10 ms to
  0.59 ms and the disk from about 490 to 103 MiB/s. The server writes one
  block at a time per topic, so slower writes lower its throughput
  directly.

Compare durable runs only when their logged flush times match
(`disk-summary.txt`).

## Method limits

- Each `--max` step starts with nothing outstanding: a producer stops
  sending at the step's end and waits for every ack before the next step.
- Data written earlier in the ramp stays on disk, so the 1 GiB retention
  drops segments during later steps. A plain `varve bench` at a fixed rate
  is the cleaner way to measure latency at one load.
- Other load on the machine or its disk affects the durable modes most.

## Reproducing

```sh
scripts/bench-baseline.sh                       # about 16 min
BASELINE_FORCE=1 PROTO=0 BENCH_FLAGS="--step 1s --max-rate 8000" \
  scripts/bench-baseline.sh /tmp/try             # a quick try of the script
```

The results land in `target/bench-baseline/<UTC time>/`. To record a new
baseline, copy the reports into `docs/benchmarks/<date>/`, without the
`varve bench:` progress lines, and update the table above.
