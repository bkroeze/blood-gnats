#!/usr/bin/env bash
# Interleaved Blood gnats vs Go nats.go benchmark runner.
# Usage: bench/run_compare.sh [OUTPUT.md]
# Environment: GNATS_BENCH_SCALE=1 (default) scales E2E counts; BLOOD_CPU=native by default.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

OUT="${1:-}"
TMP="$(mktemp -d)"
NATS_PID=""
cleanup() {
    if [[ -n "$NATS_PID" ]]; then
        kill "$NATS_PID" 2>/dev/null || true
        wait "$NATS_PID" 2>/dev/null || true
    fi
    rm -rf "$TMP"
}
trap cleanup EXIT

for tool in blood go nats-server python3 timeout; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "run_compare.sh: missing required tool: $tool" >&2
        exit 1
    fi
done

echo "==> building Blood E2E runner (--opt 3 --lto thin, BLOOD_CPU=${BLOOD_CPU:-native})" >&2
BLOOD_CPU="${BLOOD_CPU:-native}" blood build bench/src/e2e_main.blood -o "$TMP/blood-e2e" --opt 3 --lto thin >&2
echo "==> building Go nats.go E2E runner" >&2
(cd "$ROOT/bench/go" && go build -o "$TMP/go-e2e" ./cmd/e2e)

PORT="$(python3 - <<'PY'
import socket
s = socket.socket()
s.bind(("127.0.0.1", 0))
print(s.getsockname()[1])
s.close()
PY
)"
echo "==> starting nats-server (JetStream) on 127.0.0.1:$PORT" >&2
mkdir -p "$TMP/js"
nats-server -a 127.0.0.1 -p "$PORT" -js -sd "$TMP/js" >"$TMP/nats.log" 2>&1 &
NATS_PID=$!
python3 - "$PORT" <<'PY'
import socket, sys, time
port = int(sys.argv[1])
for _ in range(200):
    try:
        s = socket.create_connection(("127.0.0.1", port), timeout=0.05)
        s.close()
        sys.exit(0)
    except OSError:
        time.sleep(0.025)
sys.exit("nats-server did not become ready")
PY
SERVER="nats://127.0.0.1:$PORT"
RAW="$TMP/e2e.tsv"
: >"$RAW"

SCALE="${GNATS_BENCH_SCALE:-1}"
scale_count() {
    local base="$1"
    local n=$((base * SCALE))
    if [[ "$n" -lt 1 ]]; then n=1; fi
    echo "$n"
}

# scenario-name|shared CLI flags
SCENARIOS=(
    "pub_0b|--mode pub --size 0 --count $(scale_count 15000) --warmup $(scale_count 200)"
    "pub_64b|--mode pub --size 64 --count $(scale_count 10000) --warmup $(scale_count 200)"
    "pub_1kb|--mode pub --size 1024 --count $(scale_count 5000) --warmup $(scale_count 100)"
    "pub_64kb|--mode pub --size 65536 --count $(scale_count 1000) --warmup $(scale_count 20)"
    "pubsub_1|--mode pubsub --size 64 --subs 1 --count $(scale_count 2000)"
    "pubsub_4|--mode pubsub --size 64 --subs 4 --count $(scale_count 800)"
    "req_64b|--mode req --size 64 --count $(scale_count 250) --warmup $(scale_count 25)"
    "headers_64b|--mode pub_headers --size 64 --count $(scale_count 7500) --warmup $(scale_count 100)"
    "js_pub_256b|--mode js_pub --size 256 --count $(scale_count 100) --warmup $(scale_count 10)"
    "js_pub_async_256b|--mode js_pub_async --size 256 --count $(scale_count 500) --warmup $(scale_count 20)"
    "js_fetch_256b|--mode js_fetch --size 256 --count $(scale_count 300)"
)

ROUNDS="${BENCH_ROUNDS:-6}"
if [[ "$ROUNDS" -lt 6 ]]; then ROUNDS=6; fi
TIMEOUT_S="${BENCH_TIMEOUT_S:-120}"

run_one() {
    local scenario="$1" lang="$2" round="$3"; shift 3
    local -a args=("$@")
    local out=""
    if [[ "$lang" == "blood" ]]; then
        out="$(timeout "${TIMEOUT_S}s" "$TMP/blood-e2e" "${args[@]}" --server "$SERVER")"
    else
        out="$(timeout "${TIMEOUT_S}s" "$TMP/go-e2e" "${args[@]}" --server "$SERVER")"
    fi
    printf '%s\t%s\t%s\t%s\n' "$scenario" "$lang" "$round" "$out" >>"$RAW"
}

# Interleaved alternating order (>=6 rounds per language) cancels drift between languages.
for entry in "${SCENARIOS[@]}"; do
    name="${entry%%|*}"
    rest="${entry#*|}"
    read -r -a flags <<<"$rest"
    echo "==> E2E $name (${ROUNDS} alternating rounds per language)" >&2
    for ((round = 1; round <= ROUNDS; round++)); do
        if (( round % 2 == 1 )); then
            run_one "$name" blood "$round" "${flags[@]}"
            run_one "$name" go "$round" "${flags[@]}"
        else
            run_one "$name" go "$round" "${flags[@]}"
            run_one "$name" blood "$round" "${flags[@]}"
        fi
    done
done

echo "==> microbenchmarks: blood bench" >&2
blood bench bench --samples 5 --min-ms 40 --format json >"$TMP/blood-micro.json" 2>"$TMP/blood-bench.err"
echo "==> microbenchmarks: go test -bench" >&2
(cd "$ROOT/bench/go" && go test -bench . -benchmem -benchtime=250ms) >"$TMP/go-micro.txt" 2>"$TMP/go-bench.err"

export BENCH_BLOOD_VERSION="$(blood --version 2>&1 | head -n 1)"
export BENCH_GO_VERSION="$(go version)"
export BENCH_NATS_VERSION="$(nats-server --version 2>&1 | head -n 1)"
export BENCH_KERNEL="$(uname -srm)"
export BENCH_BLOOD_CPU="${BLOOD_CPU:-native}"
export BENCH_SCALE="$SCALE"
export BENCH_ROUNDS="$ROUNDS"

if [[ -n "$OUT" ]]; then
    python3 "$ROOT/bench/report.py" "$RAW" "$TMP/blood-micro.json" "$TMP/go-micro.txt" >"$OUT"
    echo "==> wrote Markdown report to $OUT" >&2
else
    python3 "$ROOT/bench/report.py" "$RAW" "$TMP/blood-micro.json" "$TMP/go-micro.txt"
fi
