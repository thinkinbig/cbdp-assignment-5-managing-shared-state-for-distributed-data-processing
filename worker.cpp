#include "CurlEasyPtr.h"
#include "address.hh"
#include "domain.hh"
#include "result.hh"
#include "shared_state.hh"
#include "socket.hh"
#include "task.hh"
#include "wire_format.hh"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

namespace {

// Borrowed-key map used by the merge phase: keys are string_views into the
// kept-alive blobs, so no std::string allocation per line.
using ViewCounts = std::unordered_map<std::string_view, uint64_t>;

// Transparent hash so the aggregate phase can look up by string_view without
// constructing a std::string (heterogeneous lookup). The aggregate parses
// transient streamed chunks, so its keys must own their bytes — but with this
// map we allocate only when a *new* domain is inserted, not on every row.
struct sv_hash
{
   using is_transparent = void;
   [[nodiscard]] size_t operator()( std::string_view s ) const noexcept { return std::hash<std::string_view> {}( s ); }
};
using HetCounts = std::unordered_map<std::string, uint64_t, sv_hash, std::equal_to<>>;

/// Number of top domains reported per subpartition (and overall).
constexpr size_t top_k = 25;

/// Parse one tab-separated input row and return its URL column (between the
/// first and second tab). Empty view if the row has no URL column.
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

/// Parse `domain\tcount\n` rows into \p into (accumulating). \p into may key on
/// std::string (owning) or std::string_view (borrowing from a live \p blob).
template <typename Map>
void accumulate_counts( std::string_view blob, Map& into )
{
   while ( !blob.empty() ) {
      const auto nl = blob.find( '\n' );
      const std::string_view line = ( nl == std::string_view::npos ) ? blob : blob.substr( 0, nl );
      blob.remove_prefix( line.size() + ( nl == std::string_view::npos ? 0 : 1 ) );
      if ( line.empty() ) continue;
      const auto tab = line.find( '\t' );
      if ( tab == std::string_view::npos ) continue;
      const auto domain = line.substr( 0, tab );
      const auto digits = line.substr( tab + 1 );
      uint64_t count = 0;
      std::from_chars( digits.data(), digits.data() + digits.size(), count );
      into[typename Map::key_type( domain )] += count;
   }
}

/// Top-K domains by count (desc), ties broken by domain (asc) for determinism.
template <typename Map>
[[nodiscard]] auto top_by_count( const Map& counts, size_t k )
{
   std::vector<std::pair<typename Map::key_type, uint64_t>> v( counts.begin(), counts.end() );
   const auto cmp = []( const auto& a, const auto& b ) {
      if ( a.second != b.second ) return a.second > b.second;
      return a.first < b.first;
   };
   if ( v.size() > k ) {
      std::partial_sort( v.begin(), v.begin() + static_cast<std::ptrdiff_t>( k ), v.end(), cmp );
      v.resize( k );
   } else {
      std::sort( v.begin(), v.end(), cmp );
   }
   return v;
}

/// Phase A: download one input partition, count domains, split the aggregate
/// into `num_subpartitions` buckets by hash, and store each bucket in shared
/// state as `aggregated.<bucket>.<partition_id>`. Returns rows processed.
[[nodiscard]] Result<uint64_t> run_aggregate( CurlEasyPtr& curl, SharedState& shared, const Task& task )
{
   HetCounts totals;
   uint64_t rows = 0;
   const auto count_domain = [&]( std::string_view row ) {
      const auto col = url_column( row );
      if ( col.empty() ) return;
      ++rows;
      const auto domain = getDomain( col );
      if ( auto it = totals.find( domain ); it != totals.end() ) {
         ++it->second;
      } else {
         totals.emplace( std::string( domain ), uint64_t { 1 } );
      }
   };

   // Parse rows as chunks stream in, instead of buffering the whole partition.
   // `carry` holds an unfinished trailing line that straddles a chunk boundary.
   std::string carry;
   auto r = try_io( [&] {
      curl.setUrl( task.url );
      curl.performStreaming( [&]( std::string_view chunk ) {
         if ( !carry.empty() ) {
            const auto nl = chunk.find( '\n' );
            if ( nl == std::string_view::npos ) {
               carry.append( chunk );
               return;
            }
            carry.append( chunk.substr( 0, nl ) );
            count_domain( carry );
            carry.clear();
            chunk.remove_prefix( nl + 1 );
         }
         while ( true ) {
            const auto nl = chunk.find( '\n' );
            if ( nl == std::string_view::npos ) {
               carry.assign( chunk );
               break;
            }
            count_domain( chunk.substr( 0, nl ) );
            chunk.remove_prefix( nl + 1 );
         }
      } );
   } );
   if ( !r ) return Err( std::move( r ).error() );
   if ( !carry.empty() ) count_domain( carry ); // final line without trailing newline

   // Split the distinct domains into subpartition buckets and store each.
   std::vector<std::string> buckets( task.num_subpartitions );
   for ( const auto& [domain, count] : totals ) {
      auto& out = buckets[subpartition_of( domain, task.num_subpartitions )];
      out.append( domain );
      out += '\t';
      out += std::to_string( count );
      out += '\n';
   }
   for ( size_t k = 0; k < task.num_subpartitions; ++k ) {
      const std::string key = "aggregated." + std::to_string( k ) + "." + std::to_string( task.partition_id );
      if ( auto rr = shared.put( key, buckets[k] ); !rr ) return Err( std::move( rr ).error() );
   }
   return rows;
}

/// Phase B: read every `aggregated.<subpartition>.*` blob, merge their counts,
/// and store the local top-K in shared state as `top25.<subpartition>`.
/// Returns the number of distinct domains merged.
[[nodiscard]] Result<uint64_t> run_merge( SharedState& shared, const Task& task )
{
   const std::string prefix = "aggregated." + std::to_string( task.subpartition ) + ".";
   auto keys = shared.list( prefix );
   if ( !keys ) return Err( std::move( keys ).error() );

   // Keep every blob alive (reserve up front so addresses are stable) and key
   // the merged map on string_views into them — no per-line string allocation.
   std::vector<std::string> blobs;
   blobs.reserve( keys->size() );
   ViewCounts merged;
   for ( const auto& key : *keys ) {
      auto blob = shared.get( key );
      if ( !blob ) return Err( std::move( blob ).error() );
      blobs.push_back( *std::move( blob ) );
      accumulate_counts( blobs.back(), merged );
   }

   std::string out;
   for ( const auto& [domain, count] : top_by_count( merged, top_k ) ) {
      out += domain;
      out += '\t';
      out += std::to_string( count );
      out += '\n';
   }
   if ( auto r = shared.put( "top25." + std::to_string( task.subpartition ), out ); !r ) {
      return Err( std::move( r ).error() );
   }
   return static_cast<uint64_t>( merged.size() );
}

/// Length-prefixed request/reply loop: read an assignment, run it, reply with a
/// decimal status count. Both task kinds share the same connection (see task.hh).
void assignment_loop( TCPSocket& sock, CurlEasyPtr& curl, SharedState& shared )
{
   LengthPrefixDecoder inbound;
   while ( true ) {
      std::optional<std::string> assignment;
      while ( !assignment ) {
         std::string chunk;
         if ( auto r = sock.read( chunk ); !r ) {
            std::cerr << "recv(" << r.error().kind_str() << "): " << r.error().message << std::endl;
            return;
         }
         if ( chunk.empty() ) return; // coordinator closed the connection
         inbound.append( chunk );
         auto popped = inbound.pop_ready_message();
         if ( !popped ) {
            std::cerr << "frame decode(" << popped.error().kind_str() << "): " << popped.error().message << std::endl;
            return;
         }
         assignment = std::move( *popped );
      }

      auto task = decode_task( *assignment );
      if ( !task ) {
         std::cerr << "task decode(" << task.error().kind_str() << "): " << task.error().message << std::endl;
         return;
      }

      auto status = ( task->type == TaskType::Aggregate ) ? run_aggregate( curl, shared, *task )
                                                          : run_merge( shared, *task );
      if ( !status ) {
         // Drop the connection; the coordinator reclaims and retries the job.
         std::cerr << "task(" << status.error().kind_str() << "): " << status.error().message << std::endl;
         return;
      }

      const std::string reply = std::to_string( *status );
      if ( auto r = write_length_prefixed( sock, std::string_view { reply } ); !r ) {
         std::cerr << "send(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         return;
      }
   }
}

} // namespace

/// Worker process. Contacts the coordinator for work and performs either a
/// partial-aggregation or a subpartition-merge task, exchanging intermediate
/// results through shared state.
/// Example:
///    ./worker localhost 4242
int main( int argc, char* argv[] )
{
   if ( argc != 3 ) {
      std::cerr << "Usage: " << argv[0] << " <host> <port>" << std::endl;
      return 1;
   }

   const Address coordinator_addr( argv[1], argv[2] );
   LocalFileSharedState shared( shared_state_dir() );

   auto curl_setup = CurlGlobalSetup();
   auto curl = CurlEasyPtr::easyInit();

   static constexpr int max_reconnects = 3;
   bool ever_connected = false;
   for ( int attempt = 0; attempt < max_reconnects; ++attempt ) {
      if ( attempt > 0 ) {
         std::this_thread::sleep_for( std::chrono::milliseconds( std::min( 100 * ( 1 << attempt ), 30000 ) ) );
      }
      auto sock = tcp_connect_with_retries( coordinator_addr, 3 );
      if ( !sock ) {
         if ( !ever_connected ) std::cerr << "connect() failed, coordinator unreachable" << std::endl;
         break;
      }
      ever_connected = true;
      attempt = 0; // a successful connection resets the retry budget
      assignment_loop( *sock, curl, shared );
   }

   return 0;
}
