#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../fuzz"
SECONDS_EACH=${1:-60}
[[ $SECONDS_EACH =~ ^[0-9]+$ ]] || { echo "usage: scripts/fuzz.sh [SECONDS] [TARGET...]" >&2; exit 2; }
shift || true
TARGETS=("$@")
[ ${#TARGETS[@]} -eq 0 ] && TARGETS=(frame request response batch)

rustup run nightly cargo --version >/dev/null 2>&1 ||
    { echo "fuzz.sh: needs nightly: rustup toolchain install nightly --profile minimal" >&2; exit 1; }
cargo +nightly fuzz --version >/dev/null 2>&1 ||
    { echo "fuzz.sh: needs cargo-fuzz: cargo install cargo-fuzz --locked" >&2; exit 1; }

cargo +nightly run --quiet --bin seed
cargo +nightly fuzz build
pids=()
trap '[ ${#pids[@]} -eq 0 ] || kill "${pids[@]}" 2>/dev/null || true' EXIT
for t in "${TARGETS[@]}"; do
    cargo +nightly fuzz run "$t" -- -max_total_time="$SECONDS_EACH" -max_len=8192 \
        -print_final_stats=1 >"target/fuzz-$t.log" 2>&1 &
    pids+=($!)
done
status=0
for i in "${!pids[@]}"; do
    t=${TARGETS[$i]}
    if wait "${pids[$i]}"; then
        runs=$(awk '/^stat::number_of_executed_units/ {print $2; exit}' "target/fuzz-$t.log")
        echo "$t: ok, $runs runs in ${SECONDS_EACH}s"
    else
        echo "$t: FAILED, see fuzz/target/fuzz-$t.log and fuzz/artifacts/$t/"
        status=1
    fi
done
exit $status
