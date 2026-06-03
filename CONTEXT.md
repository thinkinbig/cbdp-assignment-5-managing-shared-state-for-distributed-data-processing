# Distributed Top-25 Domain Query

Two-phase MapReduce-style query over partitioned CSV input: workers count domains per **Partition**, shuffle counts into **Subpartitions** via shared state, merge locally, then the coordinator collects **Top-25 Results**.

## Language

**Partition**:
One input CSV file listed in the coordinator's filelist, identified by a numeric `partition_id` (0-based index into that list).
_Avoid_: file, shard (when meaning input slice)

**Subpartition**:
A hash bucket (`0 … N-1`) that groups domain counts for the merge phase; chosen by `subpartition_of(domain, N)`.
_Avoid_: aggregate partition (README wording — same concept, different name)

**Aggregate** (phase / task):
Map phase — download one Partition, count every domain, write one **Domain Count Blob** per Subpartition into shared state.
_Avoid_: map (generic), partial aggregate (verbose)

**Merge** (phase / task):
Reduce phase — read all **Domain Count Blobs** for one Subpartition, combine counts, write one **Top-25 Result** blob.
_Avoid_: reduce (generic)

**Shared State**:
The blob store (`SharedState`) where workers exchange intermediate results; keys are flat names built from **Partition** / **Subpartition** ids.
_Avoid_: cache, storage layer

**Domain Count Blob**:
Intermediate shared-state value: lines of `domain\tcount\n` (tab-separated, newline-terminated rows).
_Avoid_: aggregate file, TSV blob

**Top-25 Result**:
A **Domain Count Blob** containing at most 25 domains — the highest counts in a Subpartition (ties broken lexicographically by domain). The coordinator merges all Subpartition Top-25 Results for the final answer.
_Avoid_: top25 file, partial result

## Relationships

- One **Partition** produces N **Domain Count Blobs** (one per **Subpartition**), keyed `aggregated.<subpartition>.<partition_id>`
- One **Merge** task consumes all **Domain Count Blobs** for a single **Subpartition** and produces one **Top-25 Result**, keyed `top25.<subpartition>`
- The coordinator runs **Aggregate** jobs for every Partition, waits (barrier), then **Merge** jobs for every Subpartition, then merges all **Top-25 Results**

## Example dialogue

> **Dev:** "When does a Merge task start?"
> **Domain expert:** "Only after every Aggregate task has finished — otherwise a Merge would read an incomplete set of Domain Count Blobs for that Subpartition."

> **Dev:** "Does the final answer depend on N (number of Subpartitions)?"
> **Domain expert:** "No. N is a performance knob; merge + final top-25 must be associative enough that the overall Top-25 is the same."

## Flagged ambiguities

- README examples use keys like `aggregated.1.test.csv.1` (subpartition + filename). **Code uses `aggregated.<subpartition>.<partition_id>`** — resolved: partition_id is the numeric index, not the URL/filename string.
