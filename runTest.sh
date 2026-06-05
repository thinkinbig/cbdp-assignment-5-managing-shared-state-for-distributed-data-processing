#!/usr/bin/env bash
# End-to-end correctness + elasticity + resilience test for the local
# (file-backed shared state) build. Splits a CSV into partitions, runs the
# coordinator and several workers, and checks the top-25 output against an
# independent Python reference.
#
# Usage: ./runTest.sh [path/to/file.csv]   (default: data/test.csv)
set -euo pipefail

CSV="${1:-data/test.csv}"
BUILD="${BUILD_DIR:-build}"
PORT=4290
export CBDP_SHARED_DIR="${CBDP_SHARED_DIR:-/tmp/cbdp_runtest}"

test -x "$BUILD/coordinator" || { echo "build first: cmake -S . -B $BUILD && cmake --build $BUILD"; exit 1; }
test -f "$CSV" || { echo "no such file: $CSV"; exit 1; }

# Prepare partitions + filelist (file:// URLs).
data/splitCSV.sh "$CSV"
DIR="$(dirname "$(realpath "$CSV")")"
FILELIST="file://$DIR/filelist.csv"

# Independent reference top-25 (mirrors getDomain / column extraction).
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
ref > /tmp/runtest_ref.txt

check() { # $1=label  reads stdout file /tmp/runtest_out.txt
  if diff -q /tmp/runtest_out.txt /tmp/runtest_ref.txt >/dev/null; then
    echo "  ✓ $1: top-25 matches reference"
  else
    echo "  ✗ $1: MISMATCH"; diff /tmp/runtest_out.txt /tmp/runtest_ref.txt; exit 1
  fi
}

echo "[1] correctness: 4 workers, N=8"
"$BUILD/coordinator" "$FILELIST" $PORT 8 > /tmp/runtest_out.txt 2>/dev/null &
C=$!; sleep 0.3
for _ in 1 2 3 4; do "$BUILD/worker" localhost $PORT >/dev/null 2>&1 & done
wait $C; check "correctness"

echo "[2] subpartition-count invariance: N=1 and N=100, 3 workers"
for N in 1 100; do
  PORT=$((PORT+1))
  "$BUILD/coordinator" "$FILELIST" $PORT $N > /tmp/runtest_out.txt 2>/dev/null &
  C=$!; sleep 0.3
  for _ in 1 2 3; do "$BUILD/worker" localhost $PORT >/dev/null 2>&1 & done
  wait $C; check "N=$N"
done

echo "[3] resilience + elasticity: kill a worker, add a late joiner"
PORT=$((PORT+1))
"$BUILD/coordinator" "$FILELIST" $PORT 8 > /tmp/runtest_out.txt 2>/dev/null &
C=$!; sleep 0.3
"$BUILD/worker" localhost $PORT >/dev/null 2>&1 & K=$!
"$BUILD/worker" localhost $PORT >/dev/null 2>&1 &
"$BUILD/worker" localhost $PORT >/dev/null 2>&1 &
kill -9 $K 2>/dev/null || true          # force in-flight job reclaim
sleep 0.2
"$BUILD/worker" localhost $PORT >/dev/null 2>&1 &   # late joiner
wait $C; check "resilience+elasticity"

echo "[4] hybrid scheduler: 4 workers, N=8"
PORT=$((PORT+1))
export CBDP_SCHEDULER_MODE=hybrid
"$BUILD/coordinator" "$FILELIST" $PORT 8 > /tmp/runtest_out.txt 2>/dev/null &
C=$!; sleep 0.3
for _ in 1 2 3 4; do "$BUILD/worker" localhost $PORT >/dev/null 2>&1 & done
wait $C; check "hybrid"
unset CBDP_SCHEDULER_MODE

echo "All tests passed."
