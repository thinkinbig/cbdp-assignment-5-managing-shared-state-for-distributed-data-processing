# Scheduler: from central dispatch to hybrid claim + steal

Why the **Aggregate** phase moved off the coordinator's queue and onto shared-state
claims with peer-to-peer work stealing, what that buys, and what it costs.

Uses the vocabulary of [`CONTEXT.md`](../CONTEXT.md): *Partition*, *Subpartition*,
*Aggregate*, *Merge*, *Shared State*.

---

## 1. The central baseline

In central mode there is one scheduler: the coordinator owns a `JobQueue` and hands
out tasks one at a time.

```
worker --reply(done)--> coordinator --checkout(next task)--> worker
```

Every task is a round trip *through a single process*: a worker finishes, replies,
the coordinator's event loop dequeues the next task and writes it back. For the
**Merge** phase this is fine (see §5). For **Aggregate** it has two problems that
grow with scale:

1. **Serial dispatch.** With one Aggregate task per Partition, the per-task
   dispatch RTT is paid by every Partition, serialized through the coordinator's
   single event loop. The coordinator is never *computing* — it is a pure
   dispatcher — so the more, finer-grained the tasks, the more the run is shaped
   by one process handing out work.
2. **No peer load-balancing.** A worker that drains its current task can only get
   more work *from the coordinator*. If one worker is slow (a large Partition, a
   slow blob download), its queued-but-undispatched work cannot migrate to an idle
   peer without a coordinator round trip.

Neither is catastrophic at small scale, but both point the same way: for a
fine-grained, embarrassingly-parallel map phase, routing every unit of work
through one coordinator is the wrong shape.

> Aside: an earlier measurement showed central at ~33 s with 30 s idle stalls.
> That was **not** the coordinator-queue cost — it was a separate framing bug in
> the phase handoff (a buffered task frame discarded when the worker switched
> loops; see `worker_session.cc` history). After that fix, central and hybrid are
> within noise of each other locally (§7). The motivation below is *architectural*,
> not "hybrid is faster at this scale."

---

## 2. The hybrid idea

Keep the coordinator for what it is genuinely good at — bootstrap, the phase
barrier, and the coarse Merge phase — but let workers **schedule the Aggregate
phase among themselves** using the Shared State as the source of truth and direct
peer connections for rebalancing.

Three mechanisms, in order of how a worker uses them
(`DistributedScheduler::acquire_next`):

1. **Local deque** — work this worker has already claimed.
2. **Shared-state claim** — atomically take a batch of pending Partitions.
3. **Peer steal** — when the global queue is drained, take surplus from a peer.

### 2a. Atomic claim (the correctness keystone)

The pending Aggregate queue lives in Shared State: one `pending` key per unclaimed
Partition. To take Partition *p* a worker does, in `try_claim_key`:

```
get(pending.p)                      # see the task
put_if_absent(claim.p, lease)       # CAS: create the claim iff absent
remove(pending.p)                   # hand it out of the global queue
```

The middle step is a **linearizable compare-and-swap**. On the local-file backend
it is `O_CREAT|O_EXCL`; on Azure it is a REST `PUT` with `If-None-Match: *`
(`AzureBlobClient::putBlobIfAbsent`). Two workers racing for the same
Partition: exactly one `put_if_absent` succeeds, the other gets `Conflict` and
moves on. This is what makes the claim **exactly-once** rather than
"probably-once."

### 2b. Batch claim → surplus to steal

Workers claim a *batch* (`CBDP_CLAIM_BATCH`, default 8) into a local deque, not one
task at a time. A batch is what gives peers something to steal: a worker holds a
few claimed-but-not-yet-started Partitions, and an idle peer can take the tail.

### 2c. Peer work stealing (loss-free)

When the global pending queue is empty, an idle worker asks up to 3 random peers
for work over a direct TCP steal RPC (`WorkerP2P`). The victim pops the **tail** of
its deque and hands it back. The transfer is **loss-free**: before releasing its
claim, the victim *republishes* the Partition to the pending queue
(`shed_to_pending` does `put_if_absent(pending)` **then** `remove(claim)`). So even
if the steal reply is lost, the task is never orphaned and never double-run — it is
simply re-claimable by anyone. The reply to the thief is only a *hint*; the thief
re-claims via the same atomic CAS.

The steal listener runs on its **own thread**, separate from the worker's main
loop. That separation is deliberate: it means "A steals from B while B steals from
A" cannot deadlock — each side answers on its server thread while its main thread
blocks on the steal it issued.

### 2d. Leases + reclaim (fault tolerance)

A claim carries a lease (owner id + timestamp). The owner renews every `ttl/3`
(`renew_owned`, a CAS via `put_if_match` so it never stomps a claim that was handed
off). If a worker dies mid-Partition, its lease expires and the coordinator's
`reclaim_expired_claims` republishes the Partition to pending. Safety holds at all
times; liveness for that Partition is restored after the TTL.

### 2e. What the coordinator still does in Aggregate

Not dispatch. It:
- hands each worker the **peer roster** in the hello/ack handshake
  (`peer_snapshot`), so workers know whom to steal from;
- receives one `DONE` per completed Partition and a periodic heartbeat — control
  messages, off the data path;
- periodically reconciles progress from durable `jobs.done.A.*` markers in shared
  state, so a lost `DONE` frame cannot stall the barrier;
- detects the **barrier** (all Partitions done ⇒ open Merge) and reclaims expired
  claims / dead workers.

### 2f. Coordinator leader lease (minimal HA)

To survive a coordinator crash without restarting the whole run from scratch, the
coordinator elects a leader through shared state:

```
coord.leader = leader_id \t epoch \t lease_until_ms
```

- On startup each coordinator candidate loops on `put_if_absent` / `put_if_match`
  until it holds the lease (`CBDP_COORD_LEADER_TTL_S`, default 9 s).
- The leader renews the lease every `ttl/3`. If renewal fails it exits so another
  candidate can take over.
- A new leader bumps **epoch**; control messages (`HELLO_ACK`, `PHASE`, `DONE`,
  `HEARTBEAT`) carry epoch so workers ignore stale leaders (fencing).
- If `meta.phase` is already `aggregate` or `merge`, startup skips `reset()` and
  resumes from shared state instead of wiping progress.

Workers retry the same coordinator address for up to 120 s after a disconnect, so
failover assumes the replacement listens on the **same service port** (or a VIP in
front of it). A standby on another port can still compete for the lease but workers
will not find it unless traffic is redirected.

**Local smoke test:**

```bash
cmake -S . -B build && cmake --build build -j
chmod +x runFailoverTest.sh
./runFailoverTest.sh data/test.csv
```

The script kills the primary mid-run, waits for the lease to expire, starts a
replacement on the same port, and checks that the top-25 output still matches the
reference.

---

## 3. Why this is the right shape for Aggregate

- **Dispatch is decentralized.** Claiming is a worker↔store operation; the
  coordinator is no longer the per-task serialization point. Throughput scales with
  the store, not with one event loop.
- **Rebalancing is peer-to-peer.** A drained worker pulls surplus straight from a
  busy peer — no coordinator round trip — which is exactly the straggler case
  central handles poorly.
- **Coordinator fan-in shrinks to O(Partitions) tiny control messages** (`DONE`s),
  not O(Partitions) data-plane dispatches.

---

## 4. Correctness invariants

1. **Exactly-once claim** — guaranteed by the linearizable CAS in §2a.
2. **Loss-free steal** — republish-before-release in §2c: a task in flight is
   recoverable from the global queue before its claim is dropped.
3. **Idempotency backstop** — even if 1–2 were violated, an Aggregate task is
   *deterministic*: re-running Partition *p* writes byte-identical Domain Count
   Blobs. So the worst failure mode is wasted work, never a wrong **Top-25 Result**.

Invariant 3 is the quiet one that matters most: it means the atomic claim buys
**efficiency** (no duplicate compute, a clean exactly-once story), not correctness.
Correctness was already underwritten by determinism.

---

## 5. Why Merge stays central

Merge is *not* migrated, and that is a decision, not an omission:

- There are only `num_subpartitions` Merge tasks (16 by default) and each is heavy
  (read every Partition's Domain Count Blob for one Subpartition, combine, write the
  Top-25 Result). Dispatch RTT ≪ task cost, so the coordinator queue is idle ~all
  of Merge — not a throughput bottleneck.
- The tasks are **coarse and indivisible**. The central queue already assigns them
  greedily (next free worker gets the next task), which for atomic tasks is
  *equivalent* to work stealing. A decentralized Merge would do the same work with
  the same balance, minus 16 negligible RTTs — no speedup.

The real Merge ceiling is parallelism = `min(workers, num_subpartitions)` and
straggler tail; the lever for those is **finer Merge granularity**, not
decentralized dispatch.

---

## 6. What it costs (CAP / PACELC)

CAP applies to the Shared State store, not the scheduler. By anchoring the claim on
linearizable CAS, the system is **CP**:

- **P → C:** a worker partitioned from the store cannot safely claim or renew; it
  stalls or errors rather than proceeding optimistically. We gave up **availability
  under partition** (recovered eventually via lease expiry + reclaim).
- **E → C (PACELC):** even with no partition we pay **latency** — every claim is a
  conditional round trip to a single-region, strongly-consistent store. We chose
  consistency over latency.

Separately — and this is *not* a CAP-of-store property — the coordinator remains a
**single point of failure** for the barrier and Merge dispatch. Keeping it is a
simplicity/store-load trade: centralized barrier detection and greedy Merge dispatch
are trivial; fully decentralizing them means distributed termination detection and
more polling load on the store.

We gave up neither correctness (idempotency had it) nor Merge throughput (greedy
central dispatch is optimal for coarse tasks). What we gave up is denominated in
**availability-under-partition and latency**, not performance — which is why the
change can feel tradeoff-free until a partition or large scale exposes it.

---

## 7. Measured (local, 16 workers)

| mode    | wall  | note |
|---------|-------|------|
| central | 3.40s | post framing-fix |
| hybrid  | 3.54s | claim+steal overhead shows at small scale |

At this scale they are equal within noise; hybrid is marginally slower from claim
and steal overhead. Hybrid's advantage is **architectural** — it appears as
Partitions/workers grow (dispatch no longer serialized through one process) and when
stragglers or coordinator/network limits bite. On Azure (4 workers) a hybrid run
split as Aggregate ~18 s / Merge ~15 s, with correct Top-25 output.

> The point of hybrid is not a smaller number on a 16-Partition laptop run; it is
> removing the coordinator from the hot path of the phase that has the most,
> finest-grained tasks, and giving idle workers a way to help busy ones without
> asking a central scheduler for permission.

---

## 8. Where it lives

| Concern | File |
|---|---|
| Claim, batch, deque, steal order, backoff | `distributed_scheduler.cc` |
| P2P steal RPC + listener thread | `worker_p2p.cc` |
| Worker phase loops (aggregate ↔ merge handoff) | `worker_session.cc` |
| Bootstrap pending queue, reclaim expired claims | `hybrid_coordinator.cc` |
| Leader lease, epoch fencing, barrier/resume | `coordinator.cpp`, `scheduler_keys.hh` |
| Barrier detection, peer roster, Merge dispatch | `coordinator.cpp` |
| Coordinator failover smoke test | `runFailoverTest.sh` |
| Atomic CAS primitives (`If-None-Match` / `If-Match`) | `AzureBlobClient.cpp`, `shared_state.cc` |
| Live CAS smoke test | `tools/azure_cas_smoke.cpp` |
