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

### (i) Assignment 3 query runtime on Azure

We deployed the distributed query on **Azure Container Instances** in `swedencentral`:
1 coordinator + **4 worker** containers (`cbdp-resourcegroup`), reading the course clickbench
filelist over **HTTP** (`https://db.in.tum.de/.../filelist.csv`). Intermediate results use
Azure Blob shared state (`cbdpa226` / `cbdp-assignment-5`, `N=16` subpartitions).

The coordinator container ran from **17:39:30 UTC to 17:40:50 UTC** on 2026-06-03 — a
**wall-clock time of ~80 s** — and exited with code **0**. The printed top 25 is a
**byte-exact match** to the provided `result.txt` (see `results/azure-20260603-194018.log`).

**What we notice:** almost all of those ~80 s is spent in the **aggregate phase**, where
workers download ~1 GB of input partitions from the external course server over the public
internet. CPU utilization on workers stays low (see Section 1(ii)), so the job is not
compute-bound. The coordinator itself does little data transfer; the bottleneck is worker-side
network I/O during download (and, to a lesser extent, blob reads/writes for shared state).

### (ii) Bottleneck from the monitoring panel

Screenshots from the Azure Portal **Overview** metrics (4 workers, `N=16`).

**HTTP input (Section 1(i)):**

<img src="screenshots/worker.png" width="512"/>

*Worker (`worker2`): CPU ~120 millicores, memory ~24 MB — not CPU-saturated. Network activity
visible during the job; CPU stays flat.*

<img src="screenshots/coordinator.png" width="512"/>

*Coordinator: CPU and network near zero; only fetches the small filelist and collects top-25 blobs.*

**Blob input (Section 1(iii)):**

<img src="screenshots/worker-blob.png" width="512"/>

*Worker (`worker1`): a sharp **network-in spike (~10 MB/s scale)** around 7:45 PM while CPU stays
~40 millicores — classic I/O-bound aggregate phase reading from `cbdp-input` in the same region.*

<img src="screenshots/coordinator-blob.png" width="512"/>

*Coordinator: brief network burst when reading the blob filelist and collecting results; CPU
remains negligible.*

**Finding:** both configurations are **network / I/O bound**, not compute bound. Workers spend
most of their time on input download and shared-state blob I/O; CPU stays far below one core.
With blob input the worker network spike is more concentrated (same-region storage read) but
overall job time is still dominated by moving ~1 GB of data plus hundreds of shared-state
blob operations, not by aggregation compute.

### (iii) Pre-uploading the data into Azure Blob storage

We uploaded all 100 clickbench partitions (~1 GB) to a dedicated input container
**`cbdp-input`** on storage account `cbdpa226` (separate from shared-state container
`cbdp-assignment-5`). The coordinator reads a blob-hosted `filelist.csv` whose lines are
HTTPS URLs with SAS tokens; workers download partitions from the same region via curl.

**Deploy:** `./deployAzure.sh --blob-input` (see `uploadInputAzure.sh` for one-time upload).

| | HTTP input (Section 1(i)) | Blob input (Section 1(iii)) |
|--|---------------------------|-----------------------------|
| Input source | Course server (`db.in.tum.de`) | `cbdpa226` / `cbdp-input` |
| Wall-clock | **~80 s** (17:39:30–17:40:50 UTC) | **~81 s** (18:13:14–18:14:35 UTC) |
| Exit code | 0 | 0 |
| Correctness | matches `result.txt` | matches `result.txt` |
| Log | `results/azure-20260603-194018.log` | `results/azure-20260603-201402.log` |

**Observation:** wall-clock is essentially unchanged (~80 s vs ~81 s). Pre-uploading removes
the cross-internet hop to the course server, but the job remains **I/O bound** for other
reasons: (1) workers still pull ~1 GB over HTTPS (SAS blob URLs via curl); (2) the aggregate
phase writes **1600** shared-state blobs (`100 partitions × 16 subpartitions`); (3) merge
reads them back and writes 16 `top25.*` blobs — per-object latency dominates on Azure Blob
regardless of input location. With only **4 workers**, aggregate parallelism is capped anyway.

**Conclusion:** co-locating input in `swedencentral` avoids external download variability
(see sharper worker network spike in `worker-blob.png`) but does **not** materially shorten
this run because shared-state traffic and worker count matter more than input origin. A larger
speedup would require reducing blob round-trips (smaller `N`), more workers, or reading
input through the Azure SDK with fewer HTTP/SAS overheads.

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

Both runs use **4 workers**, **`N=16`**, Blob shared state (`cbdpa226` /
`cbdp-assignment-5`) in `swedencentral`. Only the **input source** differs.

| Run | Input | Wall-clock | Exit | Correctness |
|-----|-------|------------|------|-------------|
| HTTP | Course filelist URL | **~80 s** | 0 | `result.txt` |
| Blob | `cbdp-input` + SAS filelist | **~81 s** | 0 | `result.txt` |

Evidence: `results/azure-20260603-194018.{log,meta}` (HTTP) and
`results/azure-20260603-201402.{log,meta}` (blob). Monitoring screenshots in Section 1(ii).

The coordinator log shows `all partitions aggregated; starting merge phase` in both runs.
Our binary does not print separate aggregate/merge timings; locally (tmpfs, 8 workers) merge
alone is ~81 ms for `N=16`, so on Azure the **aggregate phase** (input download + writing
`aggregated.*` blobs) dominates total time; merge/collect are a small fraction.

Top domains (identical in both runs): `go.mail 1050248`, `smeshariki.ru 811723`,
`yandex.ru 565057`, … — full list matches `result.txt`.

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

### Implementation notes / local performance (supporting Section 1's bottleneck claim)
- **Streaming parse:** workers parse rows as chunks arrive (`performStreaming` +
  `line_stream.hh`) instead of buffering the whole partition, which removed a large
  intermediate copy and **overlaps parsing with download** — a latency win that matters
  most when the source is remote (Azure). Locally this cut the aggregate phase ~30%.
- **Allocation-free hot path:** the aggregate map uses heterogeneous (`string_view`)
  lookup so a `std::string` is allocated only per *distinct* domain, not per row; the merge
  keeps source blobs alive and keys on `string_view`s into them.
- With the input page-cached locally, the aggregate phase saturates at ~4 workers — it is
  not CPU-bound. This is the basis for expecting the **network download** to be the
  bottleneck on Azure (Section 1).
