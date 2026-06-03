#include "CurlEasyPtr.h"
#include "address.hh"
#include "eventloop.hh"
#include "result.hh"
#include "shared_state.hh"
#include "socket.hh"
#include "task.hh"
#include "wire_format.hh"

#include <algorithm>
#include <charconv>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace {

constexpr size_t top_k = 25;
constexpr size_t default_subpartitions = 16;

/// Strip CRLF and surrounding whitespace so libcurl never sees a blank line.
void sanitize_line( std::string& line )
{
   while ( !line.empty() && line.back() == '\r' ) line.pop_back();
   while ( !line.empty() && std::isspace( static_cast<unsigned char>( line.front() ) ) ) line.erase( line.begin() );
   while ( !line.empty() && std::isspace( static_cast<unsigned char>( line.back() ) ) ) line.pop_back();
}

struct WorkerState
{
   TCPSocket sock;
   EventLoop::RuleHandle rule;
   LengthPrefixDecoder inbound {};
};

/// Two-phase job dispatch with a barrier between phases.
///
/// Phase Aggregate: one job per input partition (`A\t<part>\t<N>\t<url>`).
/// All aggregation must finish before any merge starts, otherwise a merge could
/// read an incomplete set of `aggregated.<k>.*` blobs.
/// Phase Merge: one job per subpartition (`M\t<k>`).
class JobQueue
{
public:
   enum class Phase
   {
      Aggregate,
      Merge,
      Done
   };

   JobQueue( const std::vector<std::string>& urls, size_t num_subpartitions ) : num_subpartitions_( num_subpartitions )
   {
      for ( size_t i = 0; i < urls.size(); ++i ) {
         pending_.push_back( encode_aggregate( i, num_subpartitions, urls[i] ) );
      }
   }

   [[nodiscard]] Phase phase() const noexcept { return phase_; }
   [[nodiscard]] bool done() const noexcept { return phase_ == Phase::Done; }

   /// Hand the next job for the current phase to \p fd, or nullopt if the phase
   /// has no pending work yet (worker should idle until the barrier opens).
   [[nodiscard]] std::optional<std::string> checkout( int fd )
   {
      if ( pending_.empty() ) return std::nullopt;
      auto job = std::move( pending_.front() );
      pending_.pop_front();
      inflight_.insert_or_assign( fd, job );
      return job;
   }

   /// A worker completed its job; advance the phase if this drained it.
   void complete( int fd )
   {
      inflight_.erase( fd );
      maybe_advance();
   }

   /// A worker vanished or a send failed: requeue its in-flight job (the work is
   /// idempotent, so a retry simply overwrites the same shared-state blobs).
   void reclaim( int fd )
   {
      if ( auto it = inflight_.find( fd ); it != inflight_.end() ) {
         pending_.push_back( std::move( it->second ) );
         inflight_.erase( it );
      }
   }

private:
   void maybe_advance()
   {
      if ( !pending_.empty() || !inflight_.empty() ) return;
      using ms = std::chrono::duration<double, std::milli>;
      const auto now = std::chrono::steady_clock::now();
      if ( phase_ == Phase::Aggregate ) {
         phase_ = Phase::Merge;
         for ( size_t k = 0; k < num_subpartitions_; ++k ) pending_.push_back( encode_merge( k ) );
         std::cerr << "aggregate phase: " << ms( now - start_ ).count() << " ms; starting merge of "
                   << num_subpartitions_ << " subpartitions" << std::endl;
      } else if ( phase_ == Phase::Merge ) {
         phase_ = Phase::Done;
         std::cerr << "merge phase: " << ms( now - merge_start_ ).count() << " ms" << std::endl;
      }
      merge_start_ = now;
   }

   std::chrono::steady_clock::time_point start_ = std::chrono::steady_clock::now();
   std::chrono::steady_clock::time_point merge_start_ = start_;
   size_t num_subpartitions_;
   Phase phase_ = Phase::Aggregate;
   std::deque<std::string> pending_;
   std::unordered_map<int, std::string> inflight_;
};

class Coordinator
{
public:
   Coordinator( EventLoop& loop, size_t worker_cat, const std::vector<std::string>& urls, size_t num_subpartitions )
      : loop_( loop ), worker_cat_( worker_cat ), jobs_( urls, num_subpartitions )
   {}

   [[nodiscard]] bool done() const { return jobs_.done(); }
   [[nodiscard]] bool has_workers() const { return !workers_.empty(); }

   void on_listener_readable( TCPSocket& listener )
   {
      auto accepted = listener.accept();
      if ( !accepted ) {
         std::cerr << "accept(" << accepted.error().kind_str() << "): " << accepted.error().message << std::endl;
         return;
      }
      TCPSocket conn = *std::move( accepted );
      const int fd = conn.fd_num();
      auto handle = loop_.add_rule(
         worker_cat_, conn, Direction::In, [this, fd] { on_worker_readable( fd ); }, [] { return true; },
         [this, fd] { on_worker_cancel( fd ); } );
      workers_.try_emplace( fd, WorkerState { std::move( conn ), std::move( handle ) } );
      try_send( fd );
   }

private:
   /// Send the next job to \p fd, or remember it as idle if the current phase
   /// has nothing pending (it will be woken when the next phase opens).
   void try_send( int fd )
   {
      auto job = jobs_.checkout( fd );
      if ( !job ) {
         idle_.insert( fd );
         return;
      }
      idle_.erase( fd );
      auto& ws = workers_.at( fd );
      if ( auto r = write_length_prefixed( ws.sock, std::string_view { *job } ); !r ) {
         std::cerr << "send(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         jobs_.reclaim( fd );
         ws.rule.cancel();
      }
   }

   void wake_idle()
   {
      std::vector<int> waiting( idle_.begin(), idle_.end() );
      for ( int fd : waiting ) {
         if ( workers_.count( fd ) ) try_send( fd );
      }
   }

   void on_worker_readable( int fd )
   {
      auto& ws = workers_.at( fd );
      std::string chunk;
      if ( auto r = ws.sock.read( chunk ); !r ) {
         std::cerr << "recv(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         ws.rule.cancel();
         return;
      }
      if ( chunk.empty() ) return;

      ws.inbound.append( chunk );
      while ( true ) {
         auto popped = ws.inbound.pop_ready_message();
         if ( !popped ) {
            std::cerr << "frame decode(" << popped.error().kind_str() << "): " << popped.error().message << std::endl;
            ws.rule.cancel();
            return;
         }
         if ( !*popped ) break; // no complete frame yet

         const auto phase_before = jobs_.phase();
         jobs_.complete( fd );
         if ( jobs_.phase() != phase_before ) wake_idle(); // barrier opened: dispatch waiters
         try_send( fd );
      }
   }

   void on_worker_cancel( int fd )
   {
      jobs_.reclaim( fd );
      idle_.erase( fd );
      workers_.erase( fd );
      wake_idle(); // reclaimed job may now be assignable to an idle worker
   }

   EventLoop& loop_;
   size_t worker_cat_;
   JobQueue jobs_;
   std::unordered_map<int, WorkerState> workers_;
   std::unordered_set<int> idle_;
};

/// Read every `top25.<k>` blob, merge, and print the overall top 25 to stdout.
[[nodiscard]] Result<> print_overall_top25( SharedState& shared, size_t num_subpartitions )
{
   std::vector<std::pair<std::string, uint64_t>> all;
   for ( size_t k = 0; k < num_subpartitions; ++k ) {
      auto blob = shared.get( "top25." + std::to_string( k ) );
      if ( !blob ) return Err( std::move( blob ).error() );
      std::string_view rest { *blob };
      while ( !rest.empty() ) {
         const auto nl = rest.find( '\n' );
         const std::string_view line = ( nl == std::string_view::npos ) ? rest : rest.substr( 0, nl );
         rest.remove_prefix( line.size() + ( nl == std::string_view::npos ? 0 : 1 ) );
         if ( line.empty() ) continue;
         const auto tab = line.find( '\t' );
         if ( tab == std::string_view::npos ) continue;
         uint64_t count = 0;
         const auto digits = line.substr( tab + 1 );
         std::from_chars( digits.data(), digits.data() + digits.size(), count );
         all.emplace_back( std::string( line.substr( 0, tab ) ), count );
      }
   }

   const auto cmp = []( const auto& a, const auto& b ) {
      if ( a.second != b.second ) return a.second > b.second;
      return a.first < b.first;
   };
   if ( all.size() > top_k ) {
      std::partial_sort( all.begin(), all.begin() + static_cast<std::ptrdiff_t>( top_k ), all.end(), cmp );
      all.resize( top_k );
   } else {
      std::sort( all.begin(), all.end(), cmp );
   }
   for ( const auto& [domain, count] : all ) {
      std::cout << domain << ' ' << count << '\n';
   }
   return {};
}

} // namespace

/// Leader process. Distributes input partitions for partial aggregation, then —
/// once every partition is aggregated — distributes subpartition-merge jobs,
/// exchanging intermediate aggregates through shared state. Finally collects the
/// per-subpartition top-25 results and prints the overall top 25.
/// Example:
///    ./coordinator http://example.org/filelist.csv 4242 [num_subpartitions]
int main( int argc, char* argv[] )
{
   if ( argc != 3 && argc != 4 ) {
      std::cerr << "Usage: " << argv[0] << " <URL to csv list> <listen port> [num_subpartitions]" << std::endl;
      return 1;
   }

   size_t num_subpartitions = default_subpartitions;
   if ( argc == 4 ) {
      num_subpartitions = std::strtoul( argv[3], nullptr, 10 );
      if ( num_subpartitions == 0 ) {
         std::cerr << "num_subpartitions must be >= 1" << std::endl;
         return 1;
      }
   }

   auto curl_setup = CurlGlobalSetup();
   auto curl = CurlEasyPtr::easyInit();
   curl.setUrl( std::string( argv[1] ) );
   auto file_list = curl.performToStringStream();

   std::vector<std::string> files_todo;
   for ( std::string url; std::getline( file_list, url, '\n' ); ) {
      sanitize_line( url );
      if ( !url.empty() ) files_todo.push_back( std::move( url ) );
   }
   if ( files_todo.empty() ) {
      std::cerr << "filelist is empty" << std::endl;
      return 1;
   }

   // Fresh shared state for this run (mirrors recreating an Azure container).
   LocalFileSharedState shared( shared_state_dir() );
   if ( auto r = shared.reset(); !r ) {
      std::cerr << "shared-state reset(" << r.error().kind_str() << "): " << r.error().message << std::endl;
      return 1;
   }

   auto listener_r = tcp_listen( Address( "0.0.0.0", argv[2] ) );
   if ( !listener_r ) {
      std::cerr << "tcp_listen(" << listener_r.error().kind_str() << "): " << listener_r.error().message << std::endl;
      return 1;
   }
   TCPSocket listener = *std::move( listener_r );

   EventLoop loop;
   const size_t worker_cat = loop.add_category( "worker" );
   Coordinator coord( loop, worker_cat, files_todo, num_subpartitions );
   loop.add_rule( "listener", listener, Direction::In, [&] { coord.on_listener_readable( listener ); } );

   static constexpr int idle_timeout_ms = 120000;
   while ( !coord.done() ) {
      const int timeout = coord.has_workers() ? -1 : idle_timeout_ms;
      const auto result = loop.wait_next_event( timeout );
      if ( result == EventLoop::Result::Exit ) break;
      if ( result == EventLoop::Result::Timeout ) {
         std::cerr << "idle timeout: no workers connected, exiting" << std::endl;
         return 1;
      }
   }

   if ( !coord.done() ) {
      std::cerr << "event loop exited before work completed" << std::endl;
      return 1;
   }

   if ( auto r = print_overall_top25( shared, num_subpartitions ); !r ) {
      std::cerr << "collect results(" << r.error().kind_str() << "): " << r.error().message << std::endl;
      return 1;
   }
   return 0;
}
