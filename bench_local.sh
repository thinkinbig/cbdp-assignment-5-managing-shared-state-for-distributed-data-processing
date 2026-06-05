#!/usr/bin/env bash
# Local scheduler benchmark: central vs hybrid, configurable worker count.
#
# Usage:
#   ./bench_local.sh [workers] [mode]
#     workers  default 4
#     mode     central | hybrid | both   (default both)
#
# Example:
#   BUILD_DIR=build-release CBDP_STATS=1 ./bench_local.sh 16 both
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

BUILD="${BUILD_DIR:-build-release}"
WORKERS="${1:-4}"
MODE="${2:-both}"
PORT_BASE=4800
N=16
export CBDP_SHARED_DIR="${CBDP_SHARED_DIR:-/tmp/cbdp_bench_local}"
FILELIST="file://$(realpath data/filelist.csv)"

test -x "$BUILD/coordinator" || {
   echo "build first: cmake -S . -B $BUILD && cmake --build $BUILD -j" >&2
   exit 1
}

run_one() {
   local label="$1" sched_mode="$2" port="$3"
   rm -rf "$CBDP_SHARED_DIR"
   mkdir -p "$CBDP_SHARED_DIR"
   if [ "$sched_mode" = hybrid ]; then
      export CBDP_SCHEDULER_MODE=hybrid
   else
      unset CBDP_SCHEDULER_MODE
   fi

   local err="/tmp/bench_${label}.err" out="/tmp/bench_${label}.out"
   echo ">>> $label"
   local start end elapsed
   start=$(date +%s.%N)
   "$BUILD/coordinator" "$FILELIST" "$port" "$N" >"$out" 2>"$err" &
   local cpid=$!
   sleep 0.3
   local pids=()
   for ((i = 0; i < WORKERS; i++)); do
      "$BUILD/worker" localhost "$port" >>"$err" 2>&1 &
      pids+=($!)
   done
   wait "$cpid"
   for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
   end=$(date +%s.%N)
   elapsed=$(python3 -c "print(f'{$end - $start:.2f}')")
   echo "  wall=${elapsed}s  lines=$(wc -l <"$out")"
   grep 'dispatch' "$err" 2>/dev/null | sort -u | sed 's/^/  /' || true
   echo
}

echo "Benchmark: $WORKERS workers, N=$N, BUILD=$BUILD"
echo

case "$MODE" in
   central)
      run_one "central-${WORKERS}w" central "$((PORT_BASE + 1))"
      ;;
   hybrid)
      run_one "hybrid-${WORKERS}w" hybrid "$((PORT_BASE + 2))"
      ;;
   both)
      run_one "central-${WORKERS}w" central "$((PORT_BASE + 1))"
      run_one "hybrid-${WORKERS}w" hybrid "$((PORT_BASE + 2))"
      ;;
   *)
      echo "unknown mode: $MODE (use central, hybrid, or both)" >&2
      exit 1
      ;;
esac

if [ "$MODE" = both ]; then
   if diff -q "/tmp/bench_central-${WORKERS}w.out" "/tmp/bench_hybrid-${WORKERS}w.out" >/dev/null; then
      echo "central vs hybrid: identical top-25 output"
   else
      echo "central vs hybrid: OUTPUT MISMATCH" >&2
      exit 1
   fi
fi
