#pragma once

#include "task.hh"

#include <cstdint>
#include <string>

/// Shared-state key helpers for hybrid scheduler metadata (see plan v3).

[[nodiscard]] inline std::string meta_phase_key() { return "meta.phase"; }

[[nodiscard]] inline std::string meta_num_partitions_key() { return "meta.num_partitions"; }

[[nodiscard]] inline std::string meta_num_subpartitions_key() { return "meta.num_subpartitions"; }

[[nodiscard]] inline std::string pending_aggregate_key( size_t partition_id )
{
   return "jobs.pending.A." + std::to_string( partition_id );
}

[[nodiscard]] inline std::string claim_aggregate_key( size_t partition_id )
{
   return "jobs.claim.A." + std::to_string( partition_id );
}

[[nodiscard]] inline std::string done_aggregate_key( size_t partition_id )
{
   return "jobs.done.A." + std::to_string( partition_id );
}

[[nodiscard]] inline std::string pending_merge_key( size_t subpartition )
{
   return "jobs.pending.M." + std::to_string( subpartition );
}

[[nodiscard]] inline std::string claim_merge_key( size_t subpartition )
{
   return "jobs.claim.M." + std::to_string( subpartition );
}

[[nodiscard]] inline std::string done_merge_key( size_t subpartition )
{
   return "jobs.done.M." + std::to_string( subpartition );
}

[[nodiscard]] inline std::string pending_aggregate_prefix() { return "jobs.pending.A."; }

[[nodiscard]] inline std::string claim_aggregate_prefix() { return "jobs.claim.A."; }

[[nodiscard]] inline std::string done_aggregate_prefix() { return "jobs.done.A."; }

[[nodiscard]] inline std::string format_claim_value( int worker_id, int64_t issued_ms, int64_t lease_until_ms )
{
   return std::to_string( worker_id ) + '\t' + std::to_string( issued_ms ) + '\t' + std::to_string( lease_until_ms );
}
