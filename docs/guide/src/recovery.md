# Recovery

Every startup runs recovery, after a crash or after a clean shutdown alike.
There is no clean-shutdown marker that skips it
([ADR 0009](https://github.com/simdugas/varve/blob/main/docs/adr/0009-crash-recovery.md)). `memory` mode has nothing to
recover: it always starts empty.

## Before recovery: waiting for the data-dir lock

Recovery runs only once `varved` holds the lock on
`<data_dir>/varved.lock`. A server that was killed or crashed keeps that
lock until its last in-flight write has reached the disk, which can be a
little after the process is gone, so a restart right after a crash may log

```text
<timestamp> WARN  main waiting up to 10s for the lock on data_dir /var/lib/varve: another varved runs, or the writes of one that just exited are still landing
<timestamp> INFO  main got the lock on data_dir /var/lib/varve after 183.4ms
```

That is normal, and it is what keeps a late write of the dead server from
landing after recovery has decided where the log ends
([ADR 0009](https://github.com/simdugas/varve/blob/main/docs/adr/0009-crash-recovery.md#startup-interlock)). If the lock
is still held after 10 s, startup fails (exit 1) with `data_dir … is in
use`: another `varved` is running on this data directory, or a dead one's
storage device is stuck ([The data
directory](running.md#the-data-directory)). A supervisor restart
delay (`RestartSec=`) is an extra precaution, not a requirement.

## What startup checks

A topic's log is a series of segment files. Segments are closed in an
order that makes every segment but the last fully durable before the next
one is created ([ADR 0005](https://github.com/simdugas/varve/blob/main/docs/adr/0005-segmented-log-storage.md)), so
**only the last segment of each log can hold a torn write**. Startup reads
that one segment from the start, batch by batch, checking each batch's
checksum and that offsets follow on. The cost is one sequential read of the
last segment of every topic and of every core's `__offsets` log, in
parallel across cores.

Closed segments aren't checked at startup. Damage in them shows up when a consumer
reads it: that consumer gets `CORRUPT_DATA`, and the server logs
`topic <name>: corrupt data in segment <base offset> at byte <position>`.

When the scan meets an invalid batch, recovery looks at the rest of the
segment and decides between two cases.

### A torn tail: truncated automatically

The usual result of a crash or power loss: the last flush was cut short.
The batches of an interrupted flush were never acked, since acks wait for
the flush to complete. Recovery treats an invalid batch as a torn tail
when **no valid batch follows it** in the segment, or when one does but a
block of the bad batch that never reached the media (still all zeros)
comes before it: that zero block is the evidence of a torn write. Then
recovery:

1. truncates the log at the first invalid batch;
2. zeroes any stale blocks after that point, so they can never be mistaken
   for data later;
3. syncs, then starts serving. New appends start at the next block.

Nothing acked is lost. When it cut anything, recovery logs a warning,

```text
<timestamp> WARN  core-0 telemetry: recovery truncated <n> bytes after the end of the valid data
```

and the log's `recovery_truncated_bytes` counter shows the amount until
the next restart ([Observability](observability.md#per-topic)). After a
clean shutdown it is 0. The producer that sent the unacked batches
resends them.

### Mid-log corruption: the server refuses to start

If the invalid batch is followed by a **valid** batch further on in the
segment, and there is no torn-write evidence, this is not a torn write. It
is damage to data that may have been acknowledged: a failing device,
corruption in the filesystem, or a bug. Recovery won't guess. `varved`
logs one line and exits with code 1:

```text
2026-12-07T20:32:54.167Z ERROR main core 0: topic "telemetry": mid-log corruption in 00000000000000000000.log at byte 4096: the batch at offset 3 is invalid but valid data resumes at offset 4; truncating would lose offsets 3 and up (restart with --force-truncate to accept the loss)
```

It names the core, the topic (or `__offsets of core N` for an offsets
log, `__offsets of a removed core` for one left by a core that no longer
exists), the segment file (named after its first offset), the byte position
of the bad batch, the offset it should have started at, and the offset
where valid data resumes.

The server stays down until an operator decides. Under systemd,
`Restart=on-failure` keeps failing the same way, which is harmless.

## The `--force-truncate` procedure

> **`--force-truncate <topic>` deletes data.** It truncates the topic's
> last segment at the first invalid batch and throws away **everything
> after it in that segment, including the valid batches recovery found
> beyond it**, whether or not they were acknowledged. In the example
> above, offset 3 is corrupt, offset 4 onward is intact, and all of it from
> offset 3 is lost. This is the only way Varve ever discards acked data,
> and it always takes this explicit decision.

Step by step:

1. **Read the error line.** Note the topic, the segment file, the byte
   position and the two offsets. Everything from the first offset up to
   the end of that segment will be lost.

2. **Check the device.** Mid-log corruption means stored data changed.
   Look at the kernel log (`dmesg`, `journalctl -k`) for I/O errors and at
   the device's health (`smartctl`, eMMC wear indicators). If the media is
   failing, plan to replace it; truncating won't stop further damage.

3. **Stop the service and back up the topic's directory**, so you can
   still try to salvage records by hand later:

   ```sh
   systemctl stop varved
   cp -a /var/lib/varve/topics/telemetry /var/backups/varve-telemetry-$(date +%F)
   ```

   (For `__offsets`, back up `/var/lib/varve/offsets/`.)

4. **Start once by hand with the flag**, as the service's user, with the
   same config:

   ```sh
   sudo -u varve varved -c /etc/varve/varved.toml --force-truncate telemetry
   ```

   Repeat the flag to truncate several topics. `--force-truncate __offsets`
   applies to every core's offsets log; truncating it loses consumer
   commits, and consumers resume from their last commit that survived.
   A name that is neither a configured topic nor `__offsets` is refused
   before anything is opened (exit 78), with the valid names:

   ```text
   <timestamp> ERROR main --force-truncate: no topic named "telemtry"; valid names: "telemetry", "__offsets"
   ```

5. **Check the result** once it logs `main started`. A `WARN` line gives
   the bytes truncated (`recovery truncated N bytes …`), and so does
   `recovery_truncated_bytes` in `varve stats`. Then compare offsets:

   ```sh
   varve offsets telemetry                  # END is now the first lost offset
   varve offsets telemetry --name <each consumer>
   ```

6. **Stop it** (`Ctrl-C` or `SIGTERM`) and start the service normally,
   **without the flag**: `systemctl start varved`. The flag is meant for
   one run. Never add it to the unit file; it would silently truncate the
   next corruption too.

### After truncation: offsets are reused

New records get offsets from the truncation point on, so **the lost
offsets are reused for new data**. Producers and consumers must not treat
an offset as a permanent ID across a forced truncation.

A named consumer that had already committed past the truncation point is
moved back to the new end at startup, with one line per consumer:

```text
<timestamp> WARN  core-0 topic "telemetry": consumer "dashboard" committed offset 9 is above the log end 3; lowered to 3 (its records from 3 on will be read)
```

The lowered offset is made durable before the server serves
([ADR 0011](https://github.com/simdugas/varve/blob/main/docs/adr/0011-consumer-offsets.md)). The consumer then reads the
new records written at the reused offsets instead of skipping them.
Moving back can only make it process records again (at-least-once), never
skip one. If your application must not see a reused offset twice, look
for these lines after a forced truncation.

## When a topic fails at runtime

If a write or `fdatasync` fails while serving (an I/O error, a full disk),
the state of that log on disk is unknown, so the topic stops taking writes
until a restart. The server logs once:

```text
<timestamp> ERROR core-0 topic telemetry: <error>; the topic is failed until a restart runs recovery
```

From then on, every produce or fetch on that topic closes its connection,
so clients see disconnects and retry. Fix the cause (free space, check the
device), then restart `varved`. Recovery runs as usual. Other topics keep
working meanwhile.

## Limits of detection

Corruption that looks exactly like a lost block, a block of acknowledged
data that reads back as all zeros, is taken for a torn tail and truncated
without refusing to start. The format has no flush markers to tell the two
apart ([ADR 0009](https://github.com/simdugas/varve/blob/main/docs/adr/0009-crash-recovery.md), "Known blind spots").
Healthy media don't do this; a failing device can.
