#!/usr/bin/env bash
# REQUIREMENTS
#   - root (dmsetup, losetup, mount), and the dm-log-writes target
#     (CONFIG_DM_LOG_WRITES; `modprobe dm-log-writes`).
#   - `replay-log` from xfstests (src/log-writes in
#     https://git.kernel.org/pub/scm/fs/xfs/xfstests-dev.git): build it and
#     put it on PATH or set REPLAY_LOG.
#   - The `real_crash` test binary, built as your user (cargo under sudo usually has
#     no toolchain):
#         cargo test -p varve-server --test real_crash --no-run
#     It prints the binary's path ("Executable tests/real_crash.rs (...)").
#     The binary runs the `varved` built next to it.
#
# USAGE
#   sudo TEST_BIN=target/debug/deps/real_crash-<hash> scripts/dm-log-writes.sh
#
#   Environment (all optional except TEST_BIN):
#     MODE=group_commit|fsync   durability mode (default group_commit)
#     SEED=<n>                  load seed (default 1)
#     WORK=<dir>                scratch dir for images and logs
#                               (default /var/tmp/varve-dmlw; wiped first)
#     SIZE=<size>               filesystem size (default 256M)
#     LOG_SIZE=<size>           write log size (default 4G, sparse)
#     STRIDE=<k>                check only every k-th point (default 1)
#     KEEP_GOING=1              check every point even after a failure
#

set -euo pipefail

: "${TEST_BIN:?set TEST_BIN to the real_crash test binary (see the header)}"
MODE=${MODE:-group_commit}
SEED=${SEED:-1}
WORK=${WORK:-/var/tmp/varve-dmlw}
SIZE=${SIZE:-256M}
LOG_SIZE=${LOG_SIZE:-4G}
STRIDE=${STRIDE:-1}
KEEP_GOING=${KEEP_GOING:-0}
REPLAY_LOG=${REPLAY_LOG:-replay-log}
DM_NAME=varve-dmlw

die() { echo "dm-log-writes.sh: $*" >&2; exit 1; }

[ "$(id -u)" -eq 0 ] || die "must run as root"
case "$MODE" in group_commit | fsync) ;; *) die "MODE must be group_commit or fsync" ;; esac
TEST_BIN=$(realpath "$TEST_BIN")
[ -x "$TEST_BIN" ] || die "TEST_BIN $TEST_BIN is not executable"
for tool in dmsetup losetup mkfs.ext4 blockdev mount umount dd "$REPLAY_LOG"; do
    command -v "$tool" >/dev/null || die "missing $tool"
done
modprobe dm-log-writes 2>/dev/null || true

rm -rf "$WORK"
mkdir -p "$WORK"/{mnt,check-mnt,server,check-server}
LEDGER=$WORK/ledger
LOOPS=()

cleanup() {
    set +e
    mountpoint -q "$WORK/mnt" && umount "$WORK/mnt"
    mountpoint -q "$WORK/check-mnt" && umount "$WORK/check-mnt"
    dmsetup info "$DM_NAME" >/dev/null 2>&1 && dmsetup remove "$DM_NAME"
    for l in "${LOOPS[@]}"; do losetup -d "$l"; done
}
trap cleanup EXIT

# Attaches a new sparse image $1 of size $2 to a loop device, recorded in
# LOOPS for cleanup and returned in LOOP_DEV (not via $(...): a subshell
# couldn't record it).
loop() {
    truncate -s "$2" "$WORK/$1.img"
    LOOP_DEV=$(losetup -f --show "$WORK/$1.img")
    LOOPS+=("$LOOP_DEV")
}

loop data "$SIZE" && DATA_DEV=$LOOP_DEV
loop log "$LOG_SIZE" && LOG_DEV=$LOOP_DEV
loop replay "$SIZE" && REPLAY_DEV=$LOOP_DEV
loop check "$SIZE" && CHECK_DEV=$LOOP_DEV

dmsetup create "$DM_NAME" --table "0 $(blockdev --getsz "$DATA_DEV") log-writes $DATA_DEV $LOG_DEV"
LW_DEV=/dev/mapper/$DM_NAME
# 4 KiB blocks: mkfs picks 1 KiB on small filesystems.
mkfs.ext4 -q -F -b 4096 "$LW_DEV"
dmsetup message "$DM_NAME" 0 mark mkfs
mount "$LW_DEV" "$WORK/mnt"
mkdir "$WORK/mnt/data"

echo "== recording a $MODE run (seed $SEED)"
VARVE_DMLW_WORK=$WORK/server \
VARVE_DMLW_DATA=$WORK/mnt/data \
VARVE_DMLW_LEDGER=$LEDGER \
VARVE_DMLW_MARK="dmsetup message $DM_NAME 0 mark" \
VARVE_DMLW_MODE=$MODE \
VARVE_DMLW_SEED=$SEED \
    "$TEST_BIN" --ignored --exact dm_log_writes_record --nocapture

umount "$WORK/mnt"
dmsetup remove "$DM_NAME"
echo "== recorded $(wc -l <"$LEDGER") acks, $(wc -l <"$LEDGER.marks") marks"

# Prints the entry number replay-log --find reports for "$@" ("ENTRY@SECTOR"),
# or nothing if there is none (replay-log then exits non-zero).
find_entry() {
    { "$REPLAY_LOG" --log "$LOG_DEV" --find "$@" 2>/dev/null || true; } | cut -d@ -f1
}

START=$(find_entry --end-mark mkfs)
[ -n "$START" ] || die "mark mkfs not found in the log"

: >"$WORK/marks.map"
while read -r n; do
    [ -n "$n" ] || continue
    e=$(find_entry --end-mark "ack-$n")
    [ -n "$e" ] || die "mark ack-$n not found in the log"
    echo "$e $n" >>"$WORK/marks.map"
done <"$LEDGER.marks"
sort -n -o "$WORK/marks.map" "$WORK/marks.map"

: >"$WORK/points"
for kind in --next-flush --next-fua; do
    e=$START
    while next=$(find_entry "$kind" --start-entry "$((e + 1))") && [ -n "$next" ]; do
        echo "$next" >>"$WORK/points"
        e=$next
    done
done
sort -n -u -o "$WORK/points" "$WORK/points"
TOTAL=$(wc -l <"$WORK/points")
echo "== $TOTAL flush/FUA points after mkfs (checking every $STRIDE)"

acks_before() {
    awk -v cur="$1" 'BEGIN { n = 0 } $1 < cur { n = $2 } END { print n }' "$WORK/marks.map"
}

replayed=0
i=0
failed=0
while read -r point; do
    i=$((i + 1))
    [ $(((i - 1) % STRIDE)) -eq 0 ] || [ "$i" -eq "$TOTAL" ] || continue
    "$REPLAY_LOG" --log "$LOG_DEV" --replay "$REPLAY_DEV" \
        --start-entry "$replayed" --limit "$((point - replayed + 1))" >/dev/null
    replayed=$((point + 1))
    dd if="$REPLAY_DEV" of="$CHECK_DEV" bs=4M iflag=direct oflag=direct status=none
    n=$(acks_before "$point")
    printf '%s/%s entry %s, %s acks: ' "$i" "$TOTAL" "$point" "$n"
    if ! mount "$CHECK_DEV" "$WORK/check-mnt" 2>"$WORK/mount.err"; then
        echo "FAIL (ext4 mount)"
        cat "$WORK/mount.err"
        echo "replay this point by hand: $REPLAY_LOG --log $LOG_DEV --replay <dev> --limit $((point + 1))"
        failed=$((failed + 1))
        [ "$KEEP_GOING" = 1 ] || break
        continue
    fi
    rm -rf "$WORK/check-server"
    mkdir -p "$WORK/check-server"
    if VARVE_DMLW_WORK=$WORK/check-server \
        VARVE_DMLW_DATA=$WORK/check-mnt/data \
        VARVE_DMLW_LEDGER=$LEDGER \
        VARVE_DMLW_ACKS=$n \
        VARVE_DMLW_MODE=$MODE \
        "$TEST_BIN" --ignored --exact dm_log_writes_check >"$WORK/check.out" 2>&1; then
        echo ok
    else
        echo FAIL
        cat "$WORK/check.out"
        failed=$((failed + 1))
        echo "replay this point by hand: $REPLAY_LOG --log $LOG_DEV --replay <dev> --limit $((point + 1))"
    fi
    umount "$WORK/check-mnt"
    [ "$failed" -eq 0 ] || [ "$KEEP_GOING" = 1 ] || break
done <"$WORK/points"

if [ "$failed" -ne 0 ]; then
    echo "== $failed point(s) failed; images kept in $WORK"
    exit 1
fi
echo "== all checked points passed"
