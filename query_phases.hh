#pragma once

#include "result.hh"
#include "shared_state.hh"
#include "protocol/task.hh"

#include <cstdint>

class CurlEasyPtr;

/// **Aggregate** phase: download one **Partition**, count domains, write **Domain Count Blobs**.
/// Returns rows processed.
[[nodiscard]] Result<uint64_t> run_aggregate( CurlEasyPtr& curl, SharedState& shared, const Task& task );

/// **Merge** phase: combine **Domain Count Blobs** for one **Subpartition**, write **Top-25 Result**.
/// Returns the number of distinct domains merged.
[[nodiscard]] Result<uint64_t> run_merge( SharedState& shared, const Task& task );

/// Collect every **Top-25 Result** and print the overall top \p top_k to stdout.
[[nodiscard]] Result<> print_overall_top25( SharedState& shared, size_t num_subpartitions );
