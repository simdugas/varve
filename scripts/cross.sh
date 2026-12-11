#!/usr/bin/env bash
# Setup, once (Debian/Ubuntu; no root needed after the packages):
#
#   sudo apt install qemu-user gcc-aarch64-linux-gnu musl-tools
#   rustup target add aarch64-unknown-linux-gnu \
#       x86_64-unknown-linux-musl aarch64-unknown-linux-musl
#
# The linkers are set in .cargo/config.toml. No nightly is needed here;
# fuzzing has its own script and setup, scripts/fuzz.sh
# (`rustup toolchain install nightly`, `cargo install cargo-fuzz`).
#

set -euo pipefail

cd "$(dirname "$0")/.."
ROOT=$PWD
ARM=aarch64-unknown-linux-gnu
export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUNNER="qemu-aarch64 -L /usr/aarch64-linux-gnu"
STEPS=("$@")
[ ${#STEPS[@]} -eq 0 ] && STEPS=(aarch64 qemu musl)

VARVED_PID=
trap '[ -z "$VARVED_PID" ] || kill -9 "$VARVED_PID" 2>/dev/null || true' EXIT

say() { printf '\n== %s\n' "$*"; }
die() { printf 'cross.sh: %s\n' "$*" >&2; exit 1; }

need() {
    for c in "$@"; do
        command -v "$c" >/dev/null || die "missing $c (see the setup at the top of this script)"
    done
}

need_targets() {
    local installed
    installed=$(rustup target list --installed)
    for t in "$@"; do
        grep -qx "$t" <<<"$installed" || die "missing Rust target $t: rustup target add $t"
    done
}

test_exe() {
    local json
    json=$(cargo test -p "$1" --test "$2" --target $ARM --no-run --message-format=json) ||
        die "building the $2 test of $1 failed"
    grep -o '"executable":"[^"]*"' <<<"$json" | tail -1 | cut -d'"' -f4 || true
}

step_aarch64() {
    need aarch64-linux-gnu-gcc
    need_targets $ARM
    say "aarch64: cargo check"
    cargo check --workspace --all-targets --target $ARM
    say "aarch64: cargo clippy"
    cargo clippy --workspace --all-targets --target $ARM -- -D warnings
}

step_qemu() {
    need aarch64-linux-gnu-gcc qemu-aarch64 aarch64-linux-gnu-objdump
    need_targets $ARM
    say "qemu: varve-proto tests on aarch64"
    cargo test -p varve-proto --target $ARM
    local exe n
    exe=$(test_exe varve-proto crc32c)
    [ -n "$exe" ] || die "could not find the crc32c test binary"
    n=$(aarch64-linux-gnu-objdump -d "$exe" | grep -cE '\scrc32c(b|x)\s' || true)
    [ "$n" -gt 0 ] || die "no crc32cb/crc32cx instructions in $exe"
    echo "crc32c test binary has $n crc32cb/crc32cx instructions"
}

step_qemu_all() {
    need aarch64-linux-gnu-gcc qemu-aarch64
    need_targets $ARM
    say "qemu-all: server, client and CLI tests on aarch64 (io_uring: expect failures)"
    cargo test --workspace --exclude varve-proto --target $ARM --no-fail-fast 2>&1 |
        grep -E '^\s+Running|^test result' || true
}

start_varved() {
    local bin=$1 dir=$2
    rm -rf "$dir" && mkdir -p "$dir/data" "$dir/run"
    cat >"$dir/varved.toml" <<EOF
data_dir = "$dir/data"
durability = "fsync"
cores = 1
memory_pool_bytes = "16MiB"
log_level = "info"

[listen]
tcp_bind = "127.0.0.1"
tcp_base_port = 0
uds_dir = "$dir/run"

[[topic]]
name = "smoke"
EOF
    "$bin" --config "$dir/varved.toml" 2>"$dir/varved.log" &
    VARVED_PID=$!
    for _ in $(seq 100); do
        [ -S "$dir/run/core-0.sock" ] && return 0
        kill -0 "$VARVED_PID" 2>/dev/null || break
        sleep 0.05
    done
    cat "$dir/varved.log" >&2
    die "varved didn't start (log above)"
}

step_musl() {
    need aarch64-linux-gnu-gcc aarch64-linux-gnu-strip qemu-aarch64 file ldd strip
    need_targets x86_64-unknown-linux-musl aarch64-unknown-linux-musl
    local tmp=$ROOT/target/tmp/cross
    mkdir -p "$tmp"
    for t in x86_64-unknown-linux-musl aarch64-unknown-linux-musl; do
        say "musl: release build for $t"
        cargo build --release --target $t -p varve-server -p varve-cli
        for b in varved varve; do
            local f=target/$t/release/$b
            file "$f"
            file "$f" | grep -qE 'static(-pie)? linked|statically linked' || die "$f is not static"
        done
    done

    say "musl: x86_64 binaries are static and run"
    local x=target/x86_64-unknown-linux-musl/release
    for b in varved varve; do
        ldd "$x/$b" 2>&1 | grep -qE 'not a dynamic executable|statically linked' ||
            die "ldd says $x/$b is dynamic"
        echo "$b: $(ldd "$x/$b" 2>&1 | xargs)"
    done
    "$x/varved" -V
    start_varved "$x/varved" "$tmp/x86_64"
    local sock=$tmp/x86_64/run/core-0.sock
    "$x/varve" -a "$sock" produce smoke hello-from-musl
    local got
    got=$("$x/varve" -a "$sock" consume smoke --no-commit -n 1 2>&1 || true)
    kill -TERM "$VARVED_PID"
    wait "$VARVED_PID" || die "varved exited with $? after SIGTERM"
    VARVED_PID=
    grep -q hello-from-musl <<<"$got" || die "consume printed: $got"
    echo "produced and consumed one record over $sock; varved stopped cleanly"

    say "musl: aarch64 binaries under qemu"
    local a=target/aarch64-unknown-linux-musl/release
    qemu-aarch64 "$a/varved" -V
    qemu-aarch64 "$a/varve" --version
    # varved itself needs io_uring, which qemu-user doesn't emulate.
    mkdir -p "$tmp/aarch64"
    printf 'data_dir = "%s"\ncores = 1\n[listen]\ntcp_base_port = 0\nuds_dir = "%s"\n' \
        "$tmp/aarch64/data" "$tmp/aarch64" >"$tmp/aarch64/varved.toml"
    local out
    out=$(timeout 10 qemu-aarch64 "$a/varved" --config "$tmp/aarch64/varved.toml" 2>&1 || true)
    echo "varved under qemu: $(tail -1 <<<"$out")"

    say "musl: binary sizes (bytes; stripped copies in $tmp)"
    printf '%-28s %-8s %10s %10s\n' target binary size stripped
    for t in x86_64 aarch64; do
        local s=strip
        [ $t = aarch64 ] && s=aarch64-linux-gnu-strip
        for b in varved varve; do
            local f=target/$t-unknown-linux-musl/release/$b
            $s -o "$tmp/$b-$t" "$f"
            printf '%-28s %-8s %10s %10s\n' "$t-unknown-linux-musl" $b \
                "$(stat -c %s "$f")" "$(stat -c %s "$tmp/$b-$t")"
        done
    done
}

for s in "${STEPS[@]}"; do
    case $s in
    aarch64) step_aarch64 ;;
    qemu) step_qemu ;;
    qemu-all) step_qemu_all ;;
    musl) step_musl ;;
    *) die "unknown step $s (aarch64, qemu, qemu-all, musl)" ;;
    esac
done
say "cross.sh: ${STEPS[*]}: ok"
