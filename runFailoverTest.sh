#!/usr/bin/env bash
# Hybrid coordinator failover smoke test (local file-backed shared state).
#
# Scenario:
#   1. Primary coordinator becomes leader and bootstraps shared state.
#   2. Workers connect and begin aggregate work.
#   3. Primary is kill -9'd shortly after workers attach (before the run can finish).
#   4. After the leader lease expires, a replacement coordinator on the *same*
#      port acquires the lease, resumes from shared state (no reset), and workers
#      reconnect within their 120 s retry window.
#   5. Top-25 output from the replacement must match the Python reference.
#
# A standby coordinator on PORT+1 is started in parallel to show lease waiting;
# workers still use PORT only (same as a VIP/DNS fronting one service address).
#
# Usage: ./runFailoverTest.sh [path/to/file.csv]   (default: data/test.csv)
set -euo pipefail

CSV="${1:-data/test.csv}"
BUILD="${BUILD_DIR:-build}"
PORT=4300
STANDBY_PORT=$((PORT + 1))
N=8
export CBDP_SHARED_DIR="${CBDP_SHARED_DIR:-/tmp/cbdp_failover_test}"
export CBDP_SCHEDULER_MODE=hybrid
export CBDP_COORD_LEADER_TTL_S="${CBDP_COORD_LEADER_TTL_S:-5}"

test -x "$BUILD/coordinator" || { echo "build first: cmake -S . -B $BUILD && cmake --build $BUILD"; exit 1; }
test -f "$CSV" || { echo "no such file: $CSV"; exit 1; }

rm -rf "$CBDP_SHARED_DIR"
mkdir -p "$CBDP_SHARED_DIR"

data/splitCSV.sh "$CSV"
DIR="$(dirname "$(realpath "$CSV")")"
FILELIST="file://$DIR/filelist.csv"

ref() {
  python3 - "$DIR" <<'PY'
import sys, glob
from collections import Counter
d = sys.argv[1]
def url_column(row):
    t = row.find('\t')
    if t < 0: return None
    col = row[t+1:]; t2 = col.find('\t')
    return col[:t2] if t2 >= 0 else col
def get_domain(col):
    p = col.find('://')
    if p < 0: return col
    after = col[p+3:]; e = after.find('/')
    return after if e < 0 else after[:e]
c = Counter()
for f in sorted(glob.glob(d + '/*.*.csv')):
    if f.endswith('filelist.csv'): continue
    for line in open(f, errors='surrogateescape'):
        col = url_column(line.rstrip('\n'))
        if col: c[get_domain(col)] += 1
for dom, n in sorted(c.items(), key=lambda kv: (-kv[1], kv[0]))[:25]:
    print(f"{dom} {n}")
PY
}
ref > /tmp/failover_ref.txt

OUT=/tmp/failover_out.txt
LOG=/tmp/failover_coord.log
: > "$LOG"

cleanup() {
  jobs -p 2>/dev/null | xargs -r kill 2>/dev/null || true
}
trap cleanup EXIT

echo "[failover] standby coordinator waiting for leader lease on port $STANDBY_PORT"
CBDP_COORD_ID=coord-standby "$BUILD/coordinator" "$FILELIST" "$STANDBY_PORT" "$N" \
  >> "$LOG" 2>&1 &
STANDBY=$!

echo "[failover] primary coordinator on port $PORT (leader)"
CBDP_COORD_ID=coord-primary "$BUILD/coordinator" "$FILELIST" "$PORT" "$N" \
  >> "$LOG" 2>&1 &
PRIMARY=$!
sleep 0.4

for _ in 1 2 3 4; do
  "$BUILD/worker" localhost "$PORT" >/dev/null 2>&1 &
done

echo "[failover] killing primary mid-run (pid=$PRIMARY)"
sleep 0.15
kill -9 "$PRIMARY" 2>/dev/null || true
wait "$PRIMARY" 2>/dev/null || true

if [[ -f "$CBDP_SHARED_DIR/meta.phase" ]]; then
  PHASE="$(cat "$CBDP_SHARED_DIR/meta.phase")"
  echo "[failover] shared-state phase after kill: $PHASE"
  if [[ "$PHASE" == "done" ]]; then
    echo "  ✗ primary finished before kill — increase load or shorten timing"
    exit 1
  fi
fi

LEASE_WAIT=$((CBDP_COORD_LEADER_TTL_S + 3))
echo "[failover] waiting ${LEASE_WAIT}s for leader lease to expire"
sleep "$LEASE_WAIT"

kill "$STANDBY" 2>/dev/null || true
wait "$STANDBY" 2>/dev/null || true

echo "[failover] starting replacement coordinator on port $PORT"
: > "$OUT"
CBDP_COORD_ID=coord-replacement "$BUILD/coordinator" "$FILELIST" "$PORT" "$N" \
  > "$OUT" 2>>"$LOG" &
REPL=$!
wait "$REPL"

if diff -q "$OUT" /tmp/failover_ref.txt >/dev/null; then
  echo "  ✓ coordinator failover: top-25 matches reference"
else
  echo "  ✗ coordinator failover: MISMATCH"
  diff "$OUT" /tmp/failover_ref.txt || true
  echo "--- coordinator log (tail) ---"
  tail -40 "$LOG" || true
  exit 1
fi

if grep -q "all partitions aggregated" "$LOG"; then
  echo "  ✓ run reached merge phase after failover"
else
  echo "  ✗ merge phase not observed in coordinator log"
  exit 1
fi

echo "Failover test passed."
