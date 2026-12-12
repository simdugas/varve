# Soak testing

A soak runs the real `varved` binary for hours under steady load, with
retention churning and the server killed again and again, and checks
everything it acked. It finds what the short tests can't: leaks (memory,
file descriptors, pool chunks), slow drift in latency or throughput,
retention failing to keep disk use bounded, and data loss after many
kills. The harness is
[`crates/varve-server/tests/soak.rs`](https://github.com/simdugas/varve/blob/main/crates/varve-server/tests/soak.rs)
(`#[ignore]`d), driven by [`scripts/soak.sh`](https://github.com/simdugas/varve/blob/main/scripts/soak.sh).

## Running one

```sh
scripts/soak.sh 24h group_commit   # one mode for a day
scripts/soak.sh 30m all            # group_commit, fsync, then memory: 1.5 h
scripts/soak.sh                    # 3 minutes of group_commit: a smoke test
```

The script builds the release profile, runs the harness once per mode and
exits non-zero if any mode failed. The other settings come from the
environment:

| Variable | Default | Meaning |
|---|---|---|
| `SOAK_RATE` | 2000 | Records per second over all topics. Far below the baseline maximum ([benchmarks](benchmarks.md)), so the server is never saturated and latency means something. |
| `SOAK_KILL_EVERY` | run / 6, within 15 s–10 min | Mean time between stops; each is uniform in 0.5–1.5 × this. |
| `SOAK_SAMPLE_EVERY` | run / 120, within 2 s–60 s | Sampling interval (15 s for 30 min, 1 min for 24 h). |
| `SOAK_WARMUP` | 2 min | Uptime after each restart that the leak rules ignore. |
| `SOAK_SEED` | the clock | Seeds the stop schedule and the load; printed, so a failing run can be repeated. |

For a **24 h run**, use a quiet machine with a real filesystem under
`target/` (O_DIRECT; not tmpfs), and give each mode its own day. The work
directory needs about 50 MiB in the durable modes. Two soaks of the same
mode can't share a work directory: the second fails at once. Leave the
kill interval at its default (10 minutes) or raise it: longer server
lifetimes make slow leaks easier to see (see the leak rules below).

## What it does

- **Server:** 2 cores, 1 MiB segments, 64 KiB `__offsets` segments, a
  16 MiB pool, retention checked every second, logging at `info`. Four
  topics cover every kind of retention:

  | Topic | Core | Share | `retention_bytes` | `retention_age` | Consumers |
  |---|---|---|---|---|---|
  | `hot` | 0 | 45 % | 4 MiB | — | a reader, and a laggard that reads 16 KiB every 100 ms, so it keeps falling below the log start (`OFFSET_OUT_OF_RANGE`, catch-up reads from disk) |
  | `warm` | 1 | 45 % | 4 MiB | 2 min | a reader |
  | `slow` | 0 | 8 % | — | 30 s | a reader |
  | `trickle` | 1 | 2 % | 2 MiB | 20 s | a reader |

  `slow` and `trickle` fill a segment more slowly than their age limit
  allows, so they get age-triggered rolls. The others roll every few
  seconds and drop a segment as often.

- **Load:** a producer per topic at its share of the rate (values of up
  to about 320 bytes, LZ4 when it helps, 5 ms linger), and named consumers that
  check every record they read against the ledger and commit every
  500 ms, mostly piggybacked on a fetch, sometimes as a standalone
  `COMMIT`. No resends (`retries = 0`): each server lifetime starts on fresh
  connections.

- **Stops:** at random intervals, a `SIGKILL` (4 in 5) or a graceful
  `SIGTERM` (1 in 5, which must exit 0). The harness waits for the
  stopped server's data-dir lock (ADR 0009's interlock: its io_uring
  writes have all landed), reads what it left on disk, and restarts. One
  restart in 4 is first killed during recovery. The run ends with a
  `SIGTERM`, a restart and a last check.

- **Ledger:** a hash of every acked value by topic and offset, and the
  highest acked commit per consumer. Entries below each topic's log start
  are dropped at every sample, so a day's run stays small.

## The failure rules

- **Ledger, after every restart** (durable modes):
  - every acked record at or above the log start is present, intact and
    at its offset, and the offsets are contiguous;
  - an acked record below the log start must be accounted for by
    retention. That means it was below the first segment the stopped
    server left, or below what the topic's policy (size and age, with ADR
    0012's rules, from the segments on disk) lets the restarted server
    drop;
  - every consumer's committed offset is at least its last acked commit
    and at most the log end.

  In `memory` mode, a restarted server must be empty instead.

- **Ledger, during the load:** an offset acked twice; a consumer reading
  a value other than the one acked at that offset, or a gap; a consumer
  resuming below its last acked commit; a server lifetime of 20 s or more
  in which a topic acked nothing or a consumer committed nothing.

- **Server health:** `varved` dies between stops; a `SIGTERM` exits
  non-zero; a restart doesn't come up; the log has an `ERROR` line or a
  panic.

- **Disk:** in the durable modes, the data directory's allocated blocks
  exceed a bound computed from the config and the rate. It is, per topic,
  what ADR 0012 lets retention keep (`retention_bytes` plus a segment plus
  a check interval of ingest, or `retention_age` plus 2 check intervals
  of ingest plus a segment), plus a pre-allocated active segment. On top
  come 4 `__offsets` segments per core and 2 MiB. Ingest counts each
  record at 400 bytes plus a padded 4 KiB block per flush. That is
  generous, so the bound (about 45 MiB at 2000 rec/s) catches retention
  that stops working, not small overshoots. Deleted segments still held
  open are counted separately (`deleted_fds`).

- **Leaks:** samples from a server's first `SOAK_WARMUP` are ignored. Over
  the rest:
  - *Within server lifetimes:* the least-squares slope of RSS and of the
    open FD count against uptime, pooled over lifetimes (each centered on
    its own means). It is computed twice, over the first and the second
    half of each lifetime's samples. The run fails if both halves exceed
    8 MiB/h (RSS) or 30 FDs/h by more than 2 standard errors. Steady growth
    shows in both halves; a step up to a plateau, such as the allocator
    growing after a stall, shows in one. The error margin matters in
    `memory` mode, where RSS jitters by 2–3 MiB as 1 MiB segments come and
    go: over a few minutes' window that reads as tens of MiB per hour.
    Over a long run the error shrinks and a real leak stands out. The FD limit is loose
    because the count moves by a few with every
    roll and drop, while a real FD leak here (per connection, per segment)
    is hundreds per hour.
  - *Pool chunks:* `pool_staging_used` counts the chunks of data not yet
    written plus those a sync in flight holds until its `fdatasync`
    returns: about one or two per topic in `fsync` mode, where
    a sync is nearly always in flight, and near 0 in the others. The run
    fails if it stays above two per topic (9 chunks) for 5 samples in a
    row of one lifetime. The read cache fills by design and has no rule.
  - *Across the run:* the median RSS of the last quarter's samples must
    stay under 1.2 × the first quarter's plus 4 MiB, and the median FD
    count under the first's plus 8.

  Each rule needs enough samples (6 per half, 3 per quarter, at least one
  lifetime longer than the warmup) and says "skipped" otherwise. A
  3-minute smoke run skips them.

- **Not judged:** latency and throughput. They are in the CSV and in the
  summary's first-against-last-quarter line, but the machine's other load
  moves them too much to fail on.

**Blind spots.**

- A leak slower than the slope limits within one lifetime, and reset by
  every restart, shows up only in a long run with long lifetimes. For that,
  raise `SOAK_KILL_EVERY`.
- Records that retention drops while the server runs are trusted, as in
  the real-process crash tests: only drops across a restart are judged.
- A kill keeps the page cache, so this is no power-loss test (the simulated-disk
  tests and `scripts/dm-log-writes.sh` cover that).

## Reading the results

Each mode's work directory is `target/tmp/soak/<mode>/`:

- `summary.txt`: the verdict, the counts and each rule's numbers.
- `samples.csv`: one row per sample.
  - Process: `elapsed_s`, `incarnation` (the server lifetime), `pid`,
    `uptime_s`, `rss_kib`, `fds`, `deleted_fds`, `disk_bytes`.
  - Load, since the previous sample: `acked`, `acked_per_s`, and ack
    latency `ack_p50_us`, `ack_p99_us`, `ack_max_us`. Ack latency runs
    from `send` to ack and includes the linger and, in durable modes, the
    group commit or the `fdatasync`.
  - `STATS`, summed over cores and reset by each restart:
    `produce_records`, `fsyncs`, `backpressure_waits`,
    `pool_staging_full`, `pool_staging_used`, `pool_cache_tail`,
    `pool_cache_catch_up`, `retention_segments_deleted`,
    `retention_age_rolls` and `max_consumer_lag`.
- `varved.log`: every server lifetime's log, appended.
- `varved.toml`: the config.
- `data/`: the data directory as the last server left it.

The test's own output (a line per sample) is in
`target/tmp/soak/<mode>.out`. On a failure, the work directory is the
reproduction: rerun with the printed `SOAK_SEED`. Its timing won't repeat
exactly, so keep the directory.

## Results

### 24 hours

2000 rec/s, samples every 60 s, 2 minutes of warmup. AMD Ryzen 5 5600X,
ext4 on NVMe (Sabrent Rocket 4.0), otherwise idle.

| Mode | Date | Stop about every | Restarts checked (SIGKILL / SIGTERM / killed in recovery) | Records acked | Disk max (bound) | RSS after warmup | RSS slope, 1st / 2nd half | FDs | Ack p99, median of samples | Verdict |
|---|---|---|---|---:|---|---|---|---|---|---|
| group_commit | 2026-12-11 | 1 h | 26 (23 / 4 / 6) | 172.8 M | 25.3 MiB (44.9) | ≤ 25.0 MiB | +0.17 ± 0.01 / +0.09 ± 0.01 MiB/h | 55–63, flat | 30.5 ms (30.6 → 30.5) | pass |

The run used `SOAK_KILL_EVERY=1h`, so that each server lived long enough to
show a slow leak. Median RSS was 23.6 MiB in both the first and the last
quarter. The 2 MiB/h rise of the 30-minute run below didn't recur.

8 of the 1440 samples had an ack p99 above 200 ms (up to 1.97 s, the
slowest ack 2.41 s), each for one sample. Each fell in a minute in which
the disk completed fewer writes and took longer per write and flush. The
two seen in per-second `iostat` were stalls of a few seconds, with writes
and flushes taking 14–62 ms instead of about 2. The server reported no
backpressure. Latency isn't judged, so they don't affect the verdict.

### 30 minutes

30 minutes per mode at 2000 rec/s, a stop about every 5 minutes, samples
every 15 s, 2 minutes of warmup, on the same machine.

| Mode | Date | Restarts checked (SIGKILL / SIGTERM / killed in recovery) | Records acked | Disk max (bound) | RSS after warmup | RSS slope, 1st / 2nd half | FDs | Ack p99, median of samples | Verdict |
|---|---|---|---:|---|---|---|---|---|---|
| group_commit | 2026-12-07 | 6 (4 / 3 / 0) | 3.60 M | 24.3 MiB (44.9) | ≤ 26.1 MiB | +2.0 ± 0.4 / +2.1 ± 0.5 MiB/h | 57–58, flat | ~80 ms | pass |
| fsync | 2026-12-08 | 7 (3 / 5 / 2) | 3.60 M | 24.3 MiB (44.9) | ≤ 24.3 MiB | +0.8 ± 0.2 / +1.8 ± 0.3 MiB/h | 56–60, flat | ~40 ms (38 → 43) | pass ¹ |
| memory | 2026-12-07 | 6 (3 / 4 / 3) | 3.60 M | — | ≤ 48.1 MiB | −11.8 ± 9.6 / −23.6 ± 8.9 MiB/h | 27, flat | 6.6 ms | pass ² |

In both tables, the SIGTERM count includes the final stop, and the restart
count includes the last check. Other builds and benchmarks shared the
machine on 2026-12-07.

¹ Judged by the current staging-chunk rule, which was widened after this
run failed a stricter one: a sync in flight holds its chunks, so 2–7 in use
is normal in `fsync` mode.

² On an earlier run without the leak rule's 2-standard-error margin, RSS
slopes of +23 and +21 MiB/h failed it. A 20-minute run without stops showed
no trend (45 to 48.6 MiB), so the margin was added.

Every restart's ledger check passed. In group_commit mode, RSS rose by about
2 MiB/h within a server's life, below the limit; the 24-hour run, with
longer lifetimes, showed under 0.2 MiB/h.
