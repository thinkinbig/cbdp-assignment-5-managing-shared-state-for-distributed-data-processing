#pragma once

#include "scheduler_protocol.hh"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

/// Shared-state key helpers for hybrid scheduler metadata (see plan v3).

[[nodiscard]] inline std::string meta_phase_key() { return "meta.phase"; }

[[nodiscard]] inline std::string meta_num_partitions_key() { return "meta.num_partitions"; }

[[nodiscard]] inline std::string meta_num_subpartitions_key() { return "meta.num_subpartitions"; }

[[nodiscard]] inline std::string coord_leader_key() { return "coord.leader"; }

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

[[nodiscard]] inline std::string format_coord_leader_value( std::string_view leader_id, uint64_t epoch, int64_t lease_until_ms )
{
   return std::string( leader_id ) + '\t' + std::to_string( epoch ) + '\t' + std::to_string( lease_until_ms );
}

struct CoordinatorLeaderRecord
{
   std::string leader_id;
   uint64_t epoch = 0;
   int64_t lease_until_ms = 0;
};

[[nodiscard]] inline std::optional<CoordinatorLeaderRecord> parse_coord_leader_record( std::string_view record )
{
   const auto t1 = record.find( '\t' );
   if ( t1 == std::string_view::npos ) return std::nullopt;
   const auto t2 = record.find( '\t', t1 + 1 );
   if ( t2 == std::string_view::npos ) return std::nullopt;
   try {
      CoordinatorLeaderRecord leader;
      leader.leader_id = std::string( record.substr( 0, t1 ) );
      leader.epoch = static_cast<uint64_t>( std::stoull( std::string( record.substr( t1 + 1, t2 - t1 - 1 ) ) ) );
      leader.lease_until_ms = std::stoll( std::string( record.substr( t2 + 1 ) ) );
      return leader;
   } catch ( ... ) {
      return std::nullopt;
   }
}

[[nodiscard]] inline bool coord_leader_lease_expired( std::string_view record, int64_t now_ms )
{
   if ( const auto leader = parse_coord_leader_record( record ) ) return leader->lease_until_ms < now_ms;
   return true;
}

/// Parse the numeric id after the last '.' in a scheduler key.
/// Returns nullopt for malformed keys.
[[nodiscard]] inline std::optional<size_t> parse_scheduler_key_id( std::string_view key )
{
   const auto dot = key.rfind( '.' );
   if ( dot == std::string_view::npos || dot + 1 >= key.size() ) return std::nullopt;
   try {
      return static_cast<size_t>( std::stoull( std::string( key.substr( dot + 1 ) ) ) );
   } catch ( ... ) {
      return std::nullopt;
   }
}

[[nodiscard]] inline std::string format_claim_value( int worker_id, int64_t issued_ms, int64_t lease_until_ms )
{
   return std::to_string( worker_id ) + '\t' + std::to_string( issued_ms ) + '\t' + std::to_string( lease_until_ms );
}

struct ClaimRecord
{
   int worker_id = 0;
   int64_t issued_ms = 0;
   int64_t lease_until_ms = 0;
};

/// Parse `worker_id\tissued_ms\tlease_until_ms` written by `format_claim_value`.
[[nodiscard]] inline std::optional<ClaimRecord> parse_claim_record( std::string_view record )
{
   const auto t1 = record.find( '\t' );
   if ( t1 == std::string_view::npos ) return std::nullopt;
   const auto t2 = record.find( '\t', t1 + 1 );
   if ( t2 == std::string_view::npos ) return std::nullopt;
   try {
      ClaimRecord claim;
      claim.worker_id = std::stoi( std::string( record.substr( 0, t1 ) ) );
      claim.issued_ms = std::stoll( std::string( record.substr( t1 + 1, t2 - t1 - 1 ) ) );
      claim.lease_until_ms = std::stoll( std::string( record.substr( t2 + 1 ) ) );
      return claim;
   } catch ( ... ) {
      return std::nullopt;
   }
}

[[nodiscard]] inline std::optional<int> claim_owner_id( std::string_view record )
{
   if ( const auto claim = parse_claim_record( record ) ) return claim->worker_id;
   return std::nullopt;
}

[[nodiscard]] inline bool claim_lease_expired( std::string_view record, int64_t now_ms )
{
   if ( const auto claim = parse_claim_record( record ) ) return claim->lease_until_ms < now_ms;
   return false;
}

[[nodiscard]] inline std::string make_fresh_claim_value( int worker_id )
{
   const int64_t issued = scheduler_now_ms();
   const int64_t until = issued + static_cast<int64_t>( lease_ttl_seconds() ) * 1000;
   return format_claim_value( worker_id, issued, until );
}
