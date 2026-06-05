# Assignment 5 — Managing Shared State for Distributed Query Execution

**Group:** Zeyu Li, Junyi Sun

---

## Overview

We compute, over partitioned CSV input on external storage, **how often each domain
appears** and report the **top 25**. Execution is a two-phase, MapReduce-style job on
top of our Assignment 4 coordinator/worker:

1. **Aggregate (map).** Each worker takes one input partition, extracts the domain of
   every row, builds a partial per-domain count, and **hash-partitions** that count into
   `N` subpartitions written to shared state as `aggregated.<k>.<partition_id>`.
2. **Barrier.** The coordinator starts the merge phase only after *all* partitions are
   aggregated (otherwise a merge could read an incomplete set of blobs).
3. **Merge (reduce).** Each worker takes one subpartition `k`, reads every
   `aggregated.<k>.*` blob, combines the counts, and writes its local top-25 to
   `top25.<k>`.
4. **Collect.** The coordinator reads all `top25.<k>` blobs and prints the overall top 25.

The key invariant: a domain hashes to the same subpartition everywhere, so each merge
worker owns a disjoint slice of the key space and the merges are fully independent.

---

## Section 1: Azure Deployment and Testing

We deployed the distributed query on **Azure Container Instances** in `swedencentral`:
1 coordinator + **4 worker** containers (`cbdp-resourcegroup`). Intermediate results use Azure
Blob shared state (`cbdpa226` / `cbdp-assignment-5`, `N=16` subpartitions). The binary is
instrumented (enable with `CBDP_STATS=1`) to print per-phase wall-clock and per-operation blob
latency, so the analysis below is **measured, not estimated**.

### (i) Query runtime and where the time goes

Representative **blob-input** run (`results/azure-20260605-010309.log`, 4 workers, `N=16`,
`CBDP_PARALLELISM=16`), **byte-exact match** to `result.txt`, exit 0. The instrumentation
decomposes the coordinator lifetime exactly (numbers below are *after* the measurement fix in
§1(iv) — earlier runs misattributed cold-start boot to the aggregate phase):

| Phase | Time | Touches input? | What it does |
|-------|------|----------------|--------------|
| `reset` | 1.45 s | ❌ | coordinator clears ~1600 stale blobs (DELETEs fanned out, see §1(iv)) |
| **startup** | **30.66 s** | ❌ | coordinator is up and listening, but **no worker connects until 30.7 s** — ACI container cold-start (image pull + boot) |
| aggregate | **6.03 s** | ✅ | 4 workers download partitions + write 1600 `aggregated.*` blobs |
| merge | **1.12 s** | ❌ | workers read the 1600 blobs back + write 16 `top25.*` blobs |
| `collect` | 0.01 s | ❌ | coordinator reads 16 `top25.*` blobs |

Total coordinator lifetime ≈ **39.3 s**. Single-blob round-trip latency this run: **7.6 ms/op**
(16 collect reads).

**Where the time actually goes — the dominant term is container cold-start, not I/O.** All four
workers connect within a 2.7 s window (30.7 / 32.2 / 32.4 / 33.3 s after the coordinator is
ready), so the **30.7 s `startup` is ~78 % of the wall-clock** and is pure ACI elasticity
latency: the coordinator sits idle waiting for worker containers to pull their image and boot.
Once the workers are present, **the entire distributed query runs in ~7.2 s**.

**Per-worker work** (`results/worker-stats-20260605-010309.txt`, 100 partitions total):

| worker | aggregate jobs | merge jobs | dispatch idle |
|--------|----------------|------------|---------------|
| worker1 | 15 | 4 | 1.65 ms/job |
| worker2 | 19 | 3 | 2.36 ms/job |
| worker3 | 25 | 4 | 3.11 ms/job |
| worker4 | 41 | 5 | 2.27 ms/job |

**What this shows:** with the blob operations parallelized (§1(iv)) and the measurement
corrected, the per-job **dispatch idle is 1.3–3.1 ms/job** across every worker and both phases —
the coordinator↔worker round-trip is negligible, so dispatch is *not* a bottleneck and
pipelining it would buy nothing. Download+parse is only ~0.1–0.2 s/partition. The residual ~6 s
`aggregate` is set by the **busiest worker** (41 of 100 partitions — the worker that connected
first grabbed more while the others were still booting) plus the one-time cold-connection cost
of each worker's first blob `PUT` (~0.6–1.1 s, see §1(iv)). Every per-operation cost is now
small; the single biggest term in the whole run is the **ACI worker cold-start**.

### (ii) Bottleneck from the monitoring panel

The Azure Portal metrics corroborate that workers are **not CPU-bound** (the instrumentation
above already pins the cost on blob I/O, not aggregation compute).

<img src="screenshots/worker.png" width="512"/>

*Worker (`worker2`): CPU ~120 millicores, memory ~24 MB — far below one core.*

<img src="screenshots/coordinator.png" width="512"/>

*Coordinator: CPU and network near zero; it only fetches the small filelist, runs `reset`, and
collects the 16 top-25 blobs.*

<img src="screenshots/worker-blob.png" width="512"/>

*Worker (`worker1`, blob input): a network-in spike during the aggregate phase while CPU stays
~40 millicores.*

<img src="screenshots/coordinator-blob.png" width="512"/>

*Coordinator (blob input): brief network bursts for `reset`/collect; CPU negligible.*

**Finding:** CPU is idle the whole run. But the panel's coarse network view *understates* the
real bottleneck: the dominant cost is **per-object request latency** on thousands of small blob
operations (each `aggregated.*` blob is only a few KB), not raw bandwidth. A worker's network
graph shows a brief input spike, yet most of its phase time is spent waiting on serial
`PUT`/`GET` round-trips that move little data.

### (iii) Pre-uploading the data into Azure Blob storage

We uploaded all 100 clickbench partitions (~1 GB) to a dedicated input container
**`cbdp-input`** on `cbdpa226` (separate from shared-state container `cbdp-assignment-5`). The
coordinator reads a blob-hosted `filelist.csv` of same-region HTTPS URLs with SAS tokens;
workers download via curl. **Deploy:** `./deployAzure.sh --blob-input` (one-time upload via
`./uploadInputAzure.sh`).

| | HTTP input | Blob input |
|--|------------|------------|
| Input source | Course server (`db.in.tum.de`) | `cbdpa226` / `cbdp-input` (same region) |
| Wall-clock | ~80 s | ~63–81 s (run-to-run variance) |
| Correctness | matches `result.txt` | matches `result.txt` |

(These wall-clocks are from earlier, probe-inflated runs; the corrected breakdown is ~39 s, §2(v).
The point stands: HTTP vs blob input land in the same range, so the input origin is not the lever.)

**Why pre-uploading does not help — now answered with data.** Co-locating the input in
`swedencentral` only shortens the *download+parse* slice, which §1(i) measures at just
**~0.1–0.2 s per partition** — a tiny fraction of the run. The wall-clock is governed by the
**ACI worker cold-start** (~31 s, §2(v)), which is identical regardless of where the input lives.
So changing the input origin moves a small, non-dominant term and leaves the wall-clock
essentially unchanged.

**Where real speedups are:** (1) **parallelize the blob operations** — the 16 `PUT`s per
partition, the ~400 `GET`s per merge worker, and the 1616 `reset` `DELETE`s were all issued
serially; (2) **cut the operation count** (e.g. `reset` could skip per-blob deletes since
keys are deterministically overwritten, and a smaller `N` writes fewer blobs); (3) raise
aggregate parallel efficiency (the busiest worker handles 41 of 100 partitions because it
connects first, a load-balance/elasticity effect, not dispatch idle — see §1(iv)). We acted on
(1) — see §1(iv).

> **Correctness caveat fixed along the way.** An earlier blob-input run silently produced an
> *empty* result (exit 0): the input blobs had been soft-deleted, and `CurlEasyPtr` treated the
> HTTP 404 error body as if it were input data (0 rows parsed). We now check the HTTP status
> code after every transfer, so a download failure fails loudly instead of corrupting the
> result. The numbers above are from a verified, correct run.

### (iv) Parallelizing the shared-state blob operations — and correcting the measurement

We added a bounded fan-out (`parallel.hh`, width set by `CBDP_PARALLELISM`, default 16) over the
three serial blob loops: the `reset` `DELETE`s, the 16 `PUT`s per aggregate partition, and the
`GET`s per merge subpartition (plus the 16 collect `GET`s). The blob client's worker-thread pool
is sized to match; per-op tallies are mutex-guarded. Correctness is unchanged (byte-exact, exit 0).
At the operation level this works as intended:

| Operation | Before (serial) | After (parallel-16) | Effect |
|-----------|-----------------|---------------------|--------|
| `reset` (~1600 `DELETE`) | 13.37 s | **1.45 s** | **~9×** |
| aggregate write (16 `PUT`/partition) | ≥130 ms serial | **~18 ms** | 16 `PUT`s now concurrent |

**But our first instrumented runs reported the aggregate/merge *phases* at 30–59 s, which the
op-level numbers could not explain.** Adding per-worker connect logging and a per-phase
dispatch-idle stat showed the cause was a **measurement artifact, not blob I/O**:

- Azure's platform issues a **TCP health probe to the coordinator's public port every ~15 s**;
  the probe connects and closes without sending anything. The coordinator counted the *first
  probe* (at t ≈ 0, before any worker had booted) as the "first worker" and **anchored the phase
  timer to it**, so `startup` was reported as ≈ 0 s and the ~30 s of cold-start boot leaked into
  the aggregate phase.
- Worse, the coordinator dispatched a partition job to each probe on accept; the probe then
  vanished holding that job "in-flight" until its EOF was swept, during which real workers saw a
  **falsely empty queue and idled** — exactly the 21–28 s of per-worker "idle" we had measured.

**Fix (handshake).** Workers now send a hello frame on connect, and the coordinator treats a
connection as a worker — counting it, anchoring phase timing, and dispatching work — **only
after the hello**. Probes never send a hello, so they are ignored.

After the fix the same deployment (`results/azure-20260605-010309.log`,
`worker-stats-20260605-010309.txt`) gives a clean picture: **exactly four worker connections**
(no 15 s churn), a real `startup` of 30.66 s, **`aggregate` 6.03 s** and **`merge` 1.12 s**, and
**dispatch idle of 1.3–3.1 ms/job** on every worker — confirming the dispatch round-trip is
negligible and **pipelining it would buy nothing**.

**What remains** — now that the artifacts are gone — is two small, real effects: (1) each
worker's first blob `PUT` still costs ~0.6–1.1 s of cold-connection latency (the `warmup()` list
primes auth, but `azure-storage-lite` opens a fresh connection for the first upload); and (2) the
aggregate phase is bounded by the **busiest worker** — partitions split 15/19/25/41 because the
worker that connected first (within the 2.7 s arrival window) grabbed more while the others were
still booting. Both are minor. **The wall-clock is overwhelmingly the ACI container cold-start
(§2(v)), not blob I/O, dispatch, or load balance.**

---

## Section 2: Managing Shared State — Design Questions

### (i) Partitioning method for the partial aggregates
**Hash partitioning by domain.** During the aggregate phase a worker maps each domain to a
subpartition with `subpartition_of(domain, N) = fnv1a(domain) % N`. We use an explicit
FNV-1a hash (not `std::hash`) so the mapping is **identical across every worker process
and machine**, independent of the standard-library build. This guarantees that all
occurrences of a domain — across all input partitions — land in the *same* subpartition,
which is what makes the merge phase correct and independently parallelizable.

(We do *not* range-partition: domain frequencies are highly skewed, so hashing spreads
load far more evenly than lexicographic ranges would.)

### (ii) Number of subpartitions `N`, and is 100 a good choice?
`N` is a coordinator CLI argument (default 16). We measured the merge phase on the real
1 GB clickbench dataset, 8 workers, shared state on tmpfs (best-of-3):

| N | merge phase |
|---|---|
| 1 | 940 ms (one serial reducer — the "merge doesn't scale" problem) |
| 4 | 220 ms |
| **16** | **81 ms** (sweet spot) |
| 64 | 100 ms |
| 100 | 132 ms |

**100 subpartitions is *not* a good choice here.** Two effects make large `N` worse:
- The aggregate phase writes `N` blobs per partition, so `N=100` over 100 partitions
  creates **10,000 tiny shared-state objects**, and the merge does `N × #partitions`
  reads. Per-object overhead (especially Azure blob round-trips) dominates.
- Parallelism is capped by the number of workers, not by `N`. Once `N` exceeds a small
  multiple of the worker count, extra subpartitions add overhead without adding
  concurrency.

**Scalability limit:** good `N` ≈ a small multiple of the worker count (enough jobs to
balance load and let stragglers be re-assigned, but not so many that per-object overhead
and metadata dominate). Too small ⇒ serial merge; too large ⇒ object/overhead explosion.

### (iii) How does the coordinator know which partitions to send for merging?
It doesn't need to track individual blobs. The subpartition space is fixed at `0 … N-1`,
so after the aggregate barrier the coordinator simply enqueues **one merge job per
subpartition index `k`** (`JobQueue` phase transition). A merge worker for `k` then
discovers its inputs at runtime by **listing shared state for the prefix
`aggregated.<k>.`** — so it picks up exactly the blobs every aggregate worker produced for
that subpartition, regardless of how many partitions there were or which worker wrote them.

### (iv) How do workers differentiate the two tasks?
Each coordinator→worker assignment carries an explicit **task-type tag** as the first
field of the message (`task.hh`):
- `A\t<partition_id>\t<N>\t<url>` → aggregate
- `M\t<subpartition>` → merge

The worker decodes the tag (`decode_task`) and dispatches to `run_aggregate` or
`run_merge`. (In A4 there was no tag because the single connection only ever carried one
kind of payload; A5 multiplexes two task kinds, so the tag is required.)

### (v) Query execution time in Azure

**4 workers**, **`N=16`**, **`CBDP_PARALLELISM=16`**, Blob shared state in `swedencentral`. The
instrumented run (`results/azure-20260605-010309.log`), with the health-probe artifact fixed
(§1(iv)), gives the true per-phase breakdown:

| Phase | reset | startup | aggregate | merge | collect | **total** |
|-------|-------|---------|-----------|-------|---------|-----------|
| Time  | 1.45 s | 30.66 s | 6.03 s | 1.12 s | 0.01 s | **≈ 39.3 s** |

The wall-clock is **dominated by `startup` — the ACI worker-container cold-start (image pull +
boot), ~78 % of the run**. The actual distributed query, once workers are connected, completes in
**~7.2 s**. Blob round-trip latency this run was **7.6 ms/op** and per-job dispatch idle was
1.3–3.1 ms/job, so neither blob I/O nor scheduling is on the critical path any more — the only
remaining large term is **container elasticity, a property of the platform rather than the
query**. The lever left for the wall-clock is the cold-start: a smaller worker image, a
pre-pulled image, or a warm worker pool.

Top domains (`go.mail 1050248`, `smeshariki.ru 811723`, `yandex.ru 565057`, …) match
`result.txt` byte-for-byte.

### (vi) Load balancing: central vs. hybrid scheduling

We implement two scheduler modes, selectable at deploy time:

#### Central (default, measured in this report)

The coordinator holds one central work queue (`JobQueue`) and a worker is handed its next task
**only when it reports the previous one done** (`checkout` on completion). Idle workers pull
work on demand: a fast worker drains more jobs, a slow or late one fewer, and a stuck/killed
one's job is reclaimed and re-dispatched. This is **demand-driven self-scheduling (a master–worker
task farm)** — it shares work-stealing's load-balancing principle (idle workers acquire work, so
skew is absorbed automatically) but the mechanism is a single pull queue, not per-worker deques
with peer-to-peer stealing.

Central is the simpler, fitter choice *at this scale*: with only a handful of workers over TCP
and the bottleneck being container cold-start (§2(v)), a central queue has no contention to
speak of. Measured performance: central and hybrid are within noise (§1 reports central; a
local 16-worker run shows hybrid at 3.54 s vs. central 3.40 s). The residual imbalance we do
see (partitions split 15/19/25/41 in §1(i)) is **not** a balancing-algorithm deficiency but a
connect-order effect: the worker that connects first during the ~2.7 s arrival window grabs more
jobs while the others are still booting. It costs ~2 s on a 39 s run, and finer task granularity
or a quorum-before-dispatch wait would trade it for object-overhead with no net gain (cf. §2(ii)).

#### Hybrid (extension, enabled with `CBDP_SCHEDULER_MODE=hybrid`)

For larger deployments, we provide a **decentralized work-stealing** variant:
- Workers claim batches of Partitions atomically from shared state (using linearizable
  compare-and-swap: `If-None-Match: *` on Azure, `O_CREAT|O_EXCL` on local). The CAS
  guarantee means exactly one worker claims each Partition, making the claim **exactly-once**.
- Idle workers steal work from peers' local deques via P2P RPC, with loss-free shedding
  (republish to shared state *before* releasing the claim, so a lost steal reply never orphans work).
- The coordinator is removed from the per-Partition dispatch path — it only bootstrap,
  detects the aggregate barrier (by counting `DONE`s and expired-claim reclaim), and assigns
  coarse Merge tasks.

Hybrid's advantage is *architectural*, not throughput at this scale: it removes the coordinator
from the hot Aggregate path and allows idle workers to rebalance directly, without round-tripping
through a central event loop. This becomes visible with many Partitions or when the coordinator
is a bottleneck. The price: hybrid anchors correctness's efficiency on linearizable CAS, so
workers partitioned from the store cannot proceed (availability under partition, recovered after
lease TTL). More details: [`docs/scheduler-central-to-hybrid.md`](docs/scheduler-central-to-hybrid.md).

#### Why the clickbench domain distribution matters

The distribution is **highly skewed** — `go.mail` appears ~1M times, others far fewer. Any
*static* hash/range assignment of partitions to workers would leave some overloaded and others
idle, and could not adapt to workers joining late or dying. Both central and hybrid handle this
for free: central via the pull queue's greedy dispatch, hybrid via peer stealing. Neither
requires knowledge of the data distribution ahead of time.

---

## Section 3: Notes

### Prerequisites & how to run
```bash
sudo apt install cmake g++ libcurl4-openssl-dev libssl-dev uuid-dev
cmake -S . -B build                 # default: Debug + AddressSanitizer
cmake --build build -j
# Optimized build for benchmarking (no sanitizer):
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release && cmake --build build-release -j
```
Run (local, file-backed shared state):
```bash
data/splitCSV.sh data/test.csv                       # make partitions + filelist
export CBDP_SHARED_DIR=/tmp/cbdp_shared              # shared-state directory (both roles)
./build/coordinator "file://$PWD/data/filelist.csv" 4242 16   # 16 = num subpartitions
./build/worker localhost 4242                        # start several
./runTest.sh                                         # full automated test (below)
```
- **Shared state** is abstracted behind `SharedState` (`shared_state.hh`). A
  `make_shared_state()` factory picks the backend at runtime from the environment:
  - **Local-file backend** (default): directory from `CBDP_SHARED_DIR`
    (default `./shared_state`); on one machine all processes share it.
  - **Azure-blob backend** (`AzureBlobSharedState`): selected when
    `CBDP_AZURE_ACCOUNT` and `CBDP_AZURE_TOKEN` are set; container from
    `CBDP_AZURE_CONTAINER` (default `cbdp-assignment-5`). The coordinator
    creates+clears the container in `reset()`; workers just use it. The
    coordinator/worker code is identical for both backends.

  Azure deployment (build, push, run on ACI, save logs):
  ```bash
  ./deployAzure.sh                    # HTTP input
  ./deployAzure.sh --blob-input       # pre-uploaded blob input (Section 1(iii))
  ./uploadInputAzure.sh               # one-time input upload to cbdp-input
  ./deployAzure.sh --collect          # fetch logs from an existing run
  ```

### Correctness
Running on the real clickbench dataset, our top-25 output is a **byte-exact match** to the
provided `result.txt`.

### Unit tests (`tests/unit_tests.cc`, run via `ctest` or `./build/unit_tests`)
- `getDomain` extraction, including protocol-less rows (matches `result.txt` quirks).
- `subpartition_of` is stable and in range for several `N`.
- Task encode/decode for both task types; rejects unknown tags.
- Shared-state key helpers and the local-file backend (put/get/list/reset; missing key is
  an error, not an exception).
- `parse_counts` / `top_by_count` / `merge_and_top_k` reduce logic, including tie-breaking.
- Chunk-boundary line splitting for the streaming parser.
- `JobQueue` two-phase barrier, including job reclaim/retry ordering.
- `run_merge` end-to-end against a temp shared-state directory.

### `runTest.sh` (correctness, elasticity, resilience)
- **Correctness:** 4 workers, output compared to an independent Python reference.
- **Subpartition invariance:** identical result for `N=1` and `N=100`.
- **Resilience + elasticity:** a worker is `kill -9`'d mid-run (its in-flight job is
  reclaimed and retried — the work is idempotent) and a late worker joins; result is still
  correct.

### Implementation notes / local performance
- **Streaming parse:** workers parse rows as chunks arrive (`performStreaming` +
  `line_stream.hh`) instead of buffering the whole partition, which removed a large
  intermediate copy and overlaps parsing with download. Locally this cut the aggregate phase ~30%.
- **Allocation-free hot path:** the aggregate map uses heterogeneous (`string_view`)
  lookup so a `std::string` is allocated only per *distinct* domain, not per row; the merge
  keeps source blobs alive and keys on `string_view`s into them.
- **CPU is not the bottleneck — confirmed both ways.** Locally the aggregate phase saturates at
  ~4 workers with the input page-cached, and on Azure the instrumentation (Section 1(i)) shows
  CPU idle while the time goes to serial shared-state blob round-trips. The measured driver is
  **blob operation count × per-op latency**, not input download or aggregation compute.
