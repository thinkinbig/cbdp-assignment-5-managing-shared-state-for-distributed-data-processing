#pragma once

#include "result.hh"
#include "scheduler_keys.hh"
#include "shared_state_base.hh"
#include "protocol/task.hh"

#include <string>
#include <vector>

/// Seed shared-state keys for hybrid aggregate scheduling.
template<AtomicSharedStateLike S>
[[nodiscard]] Result<> bootstrap_hybrid_jobs( S& shared, const std::vector<std::string>& urls, size_t num_subpartitions )
{
   if ( auto r = shared.put( meta_phase_key(), "aggregate" ); !r ) return Err( std::move( r ).error() );
   if ( auto r = shared.put( meta_num_partitions_key(), std::to_string( urls.size() ) ); !r )
      return Err( std::move( r ).error() );
   if ( auto r = shared.put( meta_num_subpartitions_key(), std::to_string( num_subpartitions ) ); !r )
      return Err( std::move( r ).error() );
   for ( size_t i = 0; i < urls.size(); ++i ) {
      const auto key = pending_aggregate_key( i );
      const auto payload = encode_aggregate( i, num_subpartitions, urls[i] );
      if ( auto r = shared.put_if_absent( key, payload ); !r ) return Err( std::move( r ).error() );
   }
   return {};
}

/// Return expired aggregate claims to the shared pending queue.
template<AtomicSharedStateLike S>
void reclaim_expired_claims( S& shared, const std::vector<std::string>& urls, size_t num_subpartitions )
{
   const auto keys = shared.list( claim_aggregate_prefix() );
   if ( !keys ) return;
   const int64_t now_ms = scheduler_now_ms();
   for ( const auto& claim_key : *keys ) {
      auto blob = shared.get( claim_key );
      if ( !blob ) continue;
      if ( !claim_lease_expired( *blob, now_ms ) ) continue;

      const auto pid = parse_scheduler_key_id( claim_key );
      if ( !pid ) continue;
      if ( shared.get( done_aggregate_key( *pid ) ) ) continue;
      (void)shared.remove( claim_key );
      if ( *pid < urls.size() ) {
         (void)shared.put_if_absent( pending_aggregate_key( *pid ),
                                     encode_aggregate( *pid, num_subpartitions, urls[*pid] ) );
      }
   }
}
