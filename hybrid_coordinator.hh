#pragma once

#include "result.hh"
#include "shared_state.hh"

#include <string>
#include <vector>

/// Seed shared-state keys for hybrid aggregate scheduling.
[[nodiscard]] Result<> bootstrap_hybrid_jobs( SharedState& shared, const std::vector<std::string>& urls,
                                              size_t num_subpartitions );

/// Return expired aggregate claims to the shared pending queue.
void reclaim_expired_claims( SharedState& shared, const std::vector<std::string>& urls, size_t num_subpartitions );
