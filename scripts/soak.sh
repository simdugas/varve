#!/usr/bin/env bash
set -euo pipefail

duration=${1:-3m}
mode=${2:-group_commit}
case "$mode" in
    all) modes=(group_commit fsync memory) ;;
    memory | group_commit | fsync) modes=("$mode") ;;
    *)
        echo "usage: $0 [DURATION] [memory|group_commit|fsync|all]" >&2
        exit 2
        ;;
esac

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
target=${CARGO_TARGET_DIR:-$root/target}
out_dir=$target/tmp/soak
mkdir -p "$out_dir"

echo "== building (release)"
cargo test --release -p varve-server --test soak --no-run

failed=()
for m in "${modes[@]}"; do
    echo "== soak $m for $duration (load: $(cut -d' ' -f1-3 /proc/loadavg))"
    if SOAK_FOR=$duration SOAK_MODE=$m SOAK_DIR=$out_dir/$m \
        cargo test --release -p varve-server --test soak -- \
        --ignored --nocapture --test-threads=1 soak 2>&1 | tee "$out_dir/$m.out"; then
        status=pass
    else
        status=FAIL
        failed+=("$m")
    fi
    echo "== $m: $status (load: $(cut -d' ' -f1-3 /proc/loadavg))"
    echo "   summary: $out_dir/$m/summary.txt"
    echo "   samples: $out_dir/$m/samples.csv"
    echo "   logs:    $out_dir/$m/varved.log, $out_dir/$m.out"
done

if ((${#failed[@]})); then
    echo "== failed: ${failed[*]}"
    exit 1
fi
echo "== all passed"
