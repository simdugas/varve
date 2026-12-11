#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
stamp=$(date -u +%Y%m%dT%H%M%SZ)
out=${1:-target/bench-baseline/$stamp}
data_root=${DATA_ROOT:-target/bench-baseline/data}
server_cpus=0,1
bench_cpus=2-5
idle=${IDLE:-60}
modes=${MODES:-memory group_commit fsync}
runs=(
  "100B   --message-size 100 --max --slo 50ms"
  "1KiB   --message-size 1KiB --max --slo 50ms"
  "1KiB-4p --message-size 1KiB --max --slo 50ms --producers 4"
)

load=$(cut -d' ' -f1 /proc/loadavg)
if [[ ${BASELINE_FORCE:-0} != 1 ]] && awk -v l="$load" 'BEGIN { exit !(l > 1) }'; then
  echo "load average is $load; wait for a quiet machine (or BASELINE_FORCE=1)" >&2
  exit 1
fi

cargo build --release -q -p varve-server -p varve-cli
mkdir -p "$out" "$data_root"
dev=$(df --output=source "$data_root" | tail -1)
disk=$(lsblk -no pkname "$dev" 2>/dev/null | head -1 || true)

{
  echo "date:       $(date +%F)"
  echo "commit:     $(git rev-parse --short HEAD)$(git diff --quiet HEAD || echo ' (dirty)')"
  echo "cpu:        $(lscpu | sed -n 's/^Model name: *//p')"
  echo "kernel:     $(uname -r)"
  echo "filesystem: $(df --output=fstype "$data_root" | tail -1) on $dev"
  [[ -n $disk ]] && echo "device:     $(lsblk -dno model "/dev/$disk")"
  echo "load:       $load"
  echo "server:     cores = 2 on CPUs $server_cpus; bench on CPUs $bench_cpus"
} | tee "$out/machine.txt"

sample_disk() {
  local start=$SECONDS t w sec wms f fms pw='' psec pwms pf pfms
  echo "elapsed_s,writes_per_s,mib_per_s,write_ms,flushes,flush_ms_total" > "$1"
  while true; do
    read -r w sec wms f fms < <(awk -v d="$disk" '$3 == d { print $8, $10, $11, $19, $20 }' /proc/diskstats)
    t=$((SECONDS - start))
    if [[ -n $pw ]]; then
      awk -v t="$t" -v w=$((w - pw)) -v s=$((sec - psec)) -v m=$((wms - pwms)) \
        -v f=$((f - pf)) -v fm=$((fms - pfms)) \
        'BEGIN { printf "%d,%d,%.1f,%.2f,%d,%d\n", t, w, s / 2048, w ? m / w : 0, f, fm }' >> "$1"
    fi
    pw=$w psec=$sec pwms=$wms pf=$f pfms=$fms
    sleep 1
  done
}

summarize_disk() {
  awk -F, -v name="$2" 'NR > 1 && $5 > 0 { n++; f += $5; ms += $6; if ($6 / $5 > 1.2) slow++ }
    END { if (n) printf "%-22s %7d flushes, mean %.2f ms, %d of %d s slow (> 1.2 ms)\n", name, f, ms / f, slow, n
          else printf "%-22s no flushes\n", name }' "$1"
}

sampler=
stop_sampler() {
  if [[ -n $sampler ]]; then
    kill "$sampler" 2>/dev/null || true
    wait "$sampler" 2>/dev/null || true
    sampler=
  fi
}

pid=
stop() {
  stop_sampler
  if [[ -n $pid ]]; then
    kill -TERM "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    pid=
  fi
}
trap stop EXIT

for mode in $modes; do
  case $mode in
    memory) topic=bench-memory ;;
    group_commit) topic=bench-group ;;
    fsync) topic=bench-fsync ;;
  esac
  data=$data_root/$mode
  rm -rf "$data"
  mkdir -p "$data"
  sed -e "s|^data_dir = .*|data_dir = \"$PWD/$data\"|" \
      -e "s|^durability = .*|durability = \"$mode\"|" \
      -e "s|^uds_dir = .*|uds_dir = \"$PWD/$data/sock\"|" \
      crates/varve-cli/bench.toml > "$out/varved-$mode.toml"
  taskset -c "$server_cpus" target/release/varved -c "$out/varved-$mode.toml" \
    2> "$out/varved-$mode.log" &
  pid=$!
  for _ in $(seq 100); do
    [[ -S $data/sock/core-0.sock && -S $data/sock/core-1.sock ]] && break
    sleep 0.1
  done
  addr=$PWD/$data/sock/core-0.sock
  for run in "${runs[@]}"; do
    read -r name flags <<< "$run"
    read -ra bench_flags <<< "$flags ${BENCH_FLAGS:-}"
    [[ -n ${RUNS:-} && " $RUNS " != *" $name "* ]] && continue
    if [[ $mode != memory ]]; then
      echo "== idling $idle s" >&2
      sleep "$idle"
    fi
    echo "== $mode $name" >&2
    if [[ -n $disk ]]; then
      sample_disk "$out/disk-$mode-$name.csv" &
      sampler=$!
    fi
    target/release/varve bench "$topic" -a "$addr" --cpus "$bench_cpus" "${bench_flags[@]}" \
      | tee "$out/$mode-$name.txt"
    if [[ -n $disk ]]; then
      stop_sampler
      summarize_disk "$out/disk-$mode-$name.csv" "$mode-$name" | tee -a "$out/disk-summary.txt"
    fi
  done
  stop
  rm -rf "$data"
done

if [[ ${PROTO:-1} != 0 ]]; then
  cargo bench -q -p varve-proto 2>&1 | tee "$out/proto.txt"
fi
echo "results in $out" >&2
