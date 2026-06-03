#include "query_phases.hh"

#include "domain_counts.hh"
#include "state_keys.hh"

#include <string>
#include <unordered_map>
#include <vector>

Result<uint64_t> run_merge( SharedState& shared, const Task& task )
{
   auto keys = shared.list( aggregated_prefix( task.subpartition ) );
   if ( !keys ) return Err( std::move( keys ).error() );

   std::vector<std::string> blobs;
   blobs.reserve( keys->size() );
   std::unordered_map<std::string_view, uint64_t> merged;
   for ( const auto& key : *keys ) {
      auto blob = shared.get( key );
      if ( !blob ) return Err( std::move( blob ).error() );
      blobs.push_back( *std::move( blob ) );
      parse_counts( blobs.back(), merged );
   }

   const auto top = top_by_count( merged, top_k );
   if ( auto r = shared.put( top25_key( task.subpartition ), format_domain_count_blob( top ) ); !r ) {
      return Err( std::move( r ).error() );
   }
   return static_cast<uint64_t>( merged.size() );
}

Result<> print_overall_top25( SharedState& shared, size_t num_subpartitions )
{
   std::vector<std::string> blobs;
   blobs.reserve( num_subpartitions );
   for ( size_t k = 0; k < num_subpartitions; ++k ) {
      auto blob = shared.get( top25_key( k ) );
      if ( !blob ) return Err( std::move( blob ).error() );
      blobs.push_back( *std::move( blob ) );
   }
   print_top_k_stdout( merge_and_top_k( blobs, top_k ) );
   return {};
}
