#pragma once

#include "CurlEasyPtr.h"
#include "domain.hh"
#include "line_stream.hh"
#include "parallel.hh"
#include "result.hh"
#include "shared_state_base.hh"
#include "state_keys.hh"
#include "protocol/task.hh"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unistd.h>
#include <vector>

namespace aggregate_detail {

[[nodiscard]] inline std::string_view url_column( std::string_view row )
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

inline void count_row( HetCounts& totals, uint64_t& rows, std::string_view row )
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

template<SharedStateLike S>
[[nodiscard]] Result<> write_aggregate_buckets( HetCounts& totals, S& shared, const Task& task )
{
   std::vector<std::string> buckets( task.num_subpartitions );
   for ( const auto& [domain, count] : totals ) {
      auto& out = buckets[subpartition_of( domain, task.num_subpartitions )];
      out.append( domain );
      out += '\t';
      out += std::to_string( count );
      out += '\n';
   }
   // One PUT per subpartition; they target distinct keys and are latency-bound,
   // so issue them concurrently rather than one round-trip at a time.
   return parallel_for( task.num_subpartitions, blob_parallelism(), [&]( size_t k ) -> Result<> {
      return shared.put( aggregated_key( k, task.partition_id ), buckets[k] );
   } );
}

} // namespace aggregate_detail

/// **Aggregate** phase: download one **Partition**, count domains, write **Domain Count Blobs**.
/// Returns rows processed.
template<SharedStateLike S>
[[nodiscard]] Result<uint64_t> run_aggregate( CurlEasyPtr& curl, S& shared, const Task& task )
{
   using namespace aggregate_detail;
   HetCounts totals;
   uint64_t rows = 0;
   const auto t_start = std::chrono::steady_clock::now();
   auto lines = for_each_line_from_chunks(
      [&]( auto&& on_chunk ) {
         curl.setUrl( task.url );
         curl.performStreaming( on_chunk );
      },
      [&]( std::string_view line ) { count_row( totals, rows, line ); } );
   if ( !lines ) return Err( std::move( lines ).error() );
   const auto t_downloaded = std::chrono::steady_clock::now();
   if ( auto w = write_aggregate_buckets( totals, shared, task ); !w ) return Err( std::move( w ).error() );
   const auto t_written = std::chrono::steady_clock::now();

   // Diagnostic: split download+parse cost from blob-write cost per partition so
   // we can see which dominates (and spot per-partition download jitter that would
   // point at TLS/connection reuse rather than bandwidth). Off unless CBDP_STATS set.
   if ( const char* s = std::getenv( "CBDP_STATS" ); s && *s ) {
      const std::chrono::duration<double> dl = t_downloaded - t_start, wr = t_written - t_downloaded;
      std::fprintf( stderr, "[stats pid=%d] aggregate p=%zu  dl+parse %7.3f s  write %7.3f s  rows %llu\n",
                    getpid(), task.partition_id, dl.count(), wr.count(), static_cast<unsigned long long>( rows ) );
   }
   return rows;
}
