#!/usr/bin/env bash
set -euo pipefail
export CBDP_SHARED_DIR=/tmp/cbdp_hybrid_test
export CBDP_SCHEDULER_MODE=hybrid
rm -rf "$CBDP_SHARED_DIR"
FILELIST="file://$(dirname "$(realpath data/test.csv)")/filelist.csv"
PORT=4389
./build/coordinator "$FILELIST" "$PORT" 8 > /tmp/hybrid_out.txt 2>/tmp/hybrid_err.txt &
CP=$!
sleep 0.5
for _ in 1 2 3 4; do
  ./build/worker localhost "$PORT" >/dev/null 2>&1 &
done
wait "$CP"
EC=$?
echo "coordinator exit: $EC"
tail -5 /tmp/hybrid_err.txt
wc -l /tmp/hybrid_out.txt
