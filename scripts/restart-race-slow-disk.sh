#!/usr/bin/env bash
# REQUIREMENTS
#   - root (losetup, dmsetup, mkfs, mount) and the dm-delay target
#     (CONFIG_DM_DELAY; `modprobe dm-delay`).
#   - The test binary, built as your user (cargo under sudo usually has no
#     toolchain), in release mode so the parent's checks are fast:
#         cargo test --release -p varve-server --test restart_race --no-run
#     It prints the binary's path ("Executable tests/restart_race.rs (...)").
#     The binary runs the `varved` built next to it.
#
# USAGE
#   sudo TEST_BIN=target/release/deps/restart_race-<hash> \
#       scripts/restart-race-slow-disk.sh
#
#   Environment (all optional except TEST_BIN):
#     DELAY_MS=<ms>     write and flush delay of the device (default 200)
#     SIZE=<size>       image size (default 2G, sparse)
#     WORK=<dir>        scratch dir for the image and mount
#                       (default /var/tmp/varve-slow; wiped first, so it
#                       must be under /var/tmp or /tmp unless FORCE_WORK=1)
#     RUN_AS=<user>     who runs the experiments (default $SUDO_USER)
#     ONLY=late|varved  run one experiment only
#     ROUNDS=<n>        varved restart rounds (default 20)
#
# WHAT THE OUTPUT MEANS
#   late_writes prints a row per (lock, write size, queue depth):
#     - "landed after" > 0 with lock "none": blocks that were still not
#       visible after the reap and became visible later. The race window
#       exists on this device; "missing at" is how long after the reap a
#       block was still missing (a lower bound on the window).
#     - "landed after" > 0 with lock "plain": that lock does not close it
#       (expected: the lock is free microseconds after the reap).
#     - "landed after" > 0 with lock "ring": THE INTERLOCK FAILED. A write
#       landed after a restarted process could have taken the lock. It
#       should be 0; "lock p50/max" is how long a restart would wait.
#   varved_restart_loop prints a row per kill and a summary:
#     - "batches past the recovered end" > 0, or "changed blocks" > 0: RACE
#       SEEN on the real server. The dead varved wrote into a block the new
#       one's recovery had treated as past the log end (ADR 0009). The
#       "past the end" lines name the segment, block and offsets.
#     - varved failing to start in a later round (the test panics with its
#       log tail): look for a mid-log corruption refusal caused by such a
#       stale batch.
#     - All zeros: not seen in these rounds. The window still exists if
#       late_writes showed it; varved's own startup (fdatasyncs, each also
#       delayed by DELAY_MS) may outlast it.
#

set -euo pipefail

: "${TEST_BIN:?set TEST_BIN to the restart_race test binary (see the header)}"
DELAY_MS=${DELAY_MS:-200}
SIZE=${SIZE:-2G}
WORK=${WORK:-/var/tmp/varve-slow}
RUN_AS=${RUN_AS:-${SUDO_USER:-}}
ONLY=${ONLY:-}
ROUNDS=${ROUNDS:-20}
DM_NAME=varve-slow

die() { echo "restart-race-slow-disk.sh: $*" >&2; exit 1; }

[ "$(id -u)" -eq 0 ] || die "must run as root"
[ -n "$RUN_AS" ] || die "set RUN_AS (or run through sudo): the experiments don't run as root"
TEST_BIN=$(realpath "$TEST_BIN")
[ -x "$TEST_BIN" ] || die "TEST_BIN $TEST_BIN is not executable"
for tool in dmsetup losetup mkfs.ext4 blockdev mount umount mountpoint; do
    command -v "$tool" >/dev/null || die "missing $tool"
done
modprobe dm-delay 2>/dev/null || true

LOOP_DEV=
cleanup() {
    set +e
    mountpoint -q "$WORK/mnt" && umount "$WORK/mnt"
    dmsetup info "$DM_NAME" >/dev/null 2>&1 && dmsetup remove "$DM_NAME"
    [ -n "$LOOP_DEV" ] && losetup -d "$LOOP_DEV"
}
trap cleanup EXIT

case "$WORK" in /var/tmp/* | /tmp/*) ;; *) [ "${FORCE_WORK:-0}" = 1 ] || die "WORK $WORK is wiped first: use a dir under /var/tmp or /tmp, or set FORCE_WORK=1" ;; esac
rm -rf "$WORK"
mkdir -p "$WORK/mnt"
truncate -s "$SIZE" "$WORK/disk.img"
LOOP_DEV=$(losetup -f --show "$WORK/disk.img")
SECTORS=$(blockdev --getsz "$LOOP_DEV")
# delay <dev> <offset> <read delay> <write dev> <offset> <write delay>
#       <flush dev> <offset> <flush delay>
dmsetup create "$DM_NAME" --table \
    "0 $SECTORS delay $LOOP_DEV 0 0 $LOOP_DEV 0 $DELAY_MS $LOOP_DEV 0 $DELAY_MS"
mkfs.ext4 -q -F -b 4096 "/dev/mapper/$DM_NAME"
mount "/dev/mapper/$DM_NAME" "$WORK/mnt"
chown "$RUN_AS" "$WORK/mnt"

run() {
    local test=$1
    shift
    sudo -u "$RUN_AS" env RR_DIR="$WORK/mnt" "$@" \
        "$TEST_BIN" --ignored --exact "$test" --nocapture --test-threads=1
}

echo "== dm-delay: writes and flushes held ${DELAY_MS} ms, on $LOOP_DEV"
if [ -z "$ONLY" ] || [ "$ONLY" = late ]; then
    echo "== late_writes (none, plain flock, flock registered in the ring)"
    run late_writes \
        RR_LOCK=none,plain,ring RR_SIZES=4096,65536 RR_QDS=1,16 RR_PREALLOC=1 \
        RR_TRIALS=5 RR_MAX_DONE=4 RR_WATCH_MS=$((DELAY_MS * 5))
fi
if [ -z "$ONLY" ] || [ "$ONLY" = varved ]; then
    echo "== varved_restart_loop (group_commit, 2 MiB segments)"
    run varved_restart_loop RR_ROUNDS="$ROUNDS" RR_SEGMENT=2MiB
fi
echo "== done; see the header for how to read the output"
