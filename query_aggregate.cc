#include "query_phases.hh"

#include "CurlEasyPtr.h"
#include "domain.hh"
#include "line_stream.hh"
#include "state_keys.hh"

#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace {

[[nodiscard]] std::string_view url_column( std::string_view row )
{
   const auto tab = row.find( '\t' );
   if ( tab == std::string_view::npos ) return {};
   std::string_view col = row.substr( tab + 1 );
   if ( const auto tab2 = col.find( '\t' ); tab2 != std::string_view::npos ) {
      col = col.substr( 0, tab2 );
   }
   return col;
}

struct sv_hash
{
   using is_transparent = void;
   [[nodiscard]] size_t operator()( std::string_view s ) const noexcept { return std::hash<std::string_view> {}( s ); }
};
using HetCounts = std::unordered_map<std::string, uint64_t, sv_hash, std::equal_to<>>;

void count_row( HetCounts& totals, uint64_t& rows, std::string_view row )
{
   const auto col = url_column( row );
   if ( col.empty() ) return;
   ++rows;
   const auto domain = getDomain( col );
   if ( auto it = totals.find( domain ); it != totals.end() ) {
      ++it->second;
   } else {
      totals.emplace( std::string( domain ), uint64_t { 1 } );
   }
}

[[nodiscard]] Result<> write_aggregate_buckets( HetCounts& totals, SharedState& shared, const Task& task )
{
   std::vector<std::string> buckets( task.num_subpartitions );
   for ( const auto& [domain, count] : totals ) {
      auto& out = buckets[subpartition_of( domain, task.num_subpartitions )];
      out.append( domain );
      out += '\t';
      out += std::to_string( count );
      out += '\n';
   }
   for ( size_t k = 0; k < task.num_subpartitions; ++k ) {
      if ( auto r = shared.put( aggregated_key( k, task.partition_id ), buckets[k] ); !r ) {
         return Err( std::move( r ).error() );
      }
   }
   return {};
}

} // namespace

Result<uint64_t> run_aggregate( CurlEasyPtr& curl, SharedState& shared, const Task& task )
{
   HetCounts totals;
   uint64_t rows = 0;
   auto lines = for_each_line_from_chunks(
      [&]( auto&& on_chunk ) {
         curl.setUrl( task.url );
         curl.performStreaming( on_chunk );
      },
      [&]( std::string_view line ) { count_row( totals, rows, line ); } );
   if ( !lines ) return Err( std::move( lines ).error() );
   if ( auto w = write_aggregate_buckets( totals, shared, task ); !w ) return Err( std::move( w ).error() );
   return rows;
}
