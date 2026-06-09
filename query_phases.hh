#pragma once

#include "domain_counts.hh"
#include "parallel.hh"
#include "result.hh"
#include "shared_state_base.hh"
#include "state_keys.hh"
#include "protocol/task.hh"

#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

/// **Merge** phase: combine **Domain Count Blobs** for one **Subpartition**, write **Top-25 Result**.
/// Returns the number of distinct domains merged.
template<SharedStateLike S>
[[nodiscard]] Result<uint64_t> run_merge( S& shared, const Task& task )
{
   auto keys = shared.list( aggregated_prefix( task.subpartition ) );
   if ( !keys ) return Err( std::move( keys ).error() );

   // Fetch all Domain Count Blobs for this Subpartition concurrently (the GETs
   // dominate the merge phase on Azure), into fixed slots so string_views stay
   // stable, then fold them single-threaded.
   std::vector<std::string> blobs( keys->size() );
   if ( auto r = parallel_for( keys->size(), blob_parallelism(), [&]( size_t i ) -> Result<> {
           auto blob = shared.get( ( *keys )[i] );
           if ( !blob ) return Err( std::move( blob ).error() );
           blobs[i] = *std::move( blob );
           return {};
        } );
        !r )
      return Err( std::move( r ).error() );

   std::unordered_map<std::string_view, uint64_t> merged;
   for ( const auto& blob : blobs )
      parse_counts( blob, merged );

   const auto top = top_by_count( merged, top_k );
   if ( auto r = shared.put( top25_key( task.subpartition ), format_domain_count_blob( top ) ); !r ) {
      return Err( std::move( r ).error() );
   }
   return static_cast<uint64_t>( merged.size() );
}

/// Collect every **Top-25 Result** and print the overall top \p top_k to stdout.
template<SharedStateLike S>
[[nodiscard]] Result<> print_overall_top25( S& shared, size_t num_subpartitions )
{
   std::vector<std::string> blobs( num_subpartitions );
   if ( auto r = parallel_for( num_subpartitions, blob_parallelism(), [&]( size_t k ) -> Result<> {
           auto blob = shared.get( top25_key( k ) );
           if ( !blob ) return Err( std::move( blob ).error() );
           blobs[k] = *std::move( blob );
           return {};
        } );
        !r )
      return Err( std::move( r ).error() );
   print_top_k_stdout( merge_and_top_k( blobs, top_k ) );
   return {};
}
