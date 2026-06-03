#include "CurlEasyPtr.h"
#include "address.hh"
#include "eventloop.hh"
#include "job_queue.hh"
#include "query_phases.hh"
#include "result.hh"
#include "shared_state.hh"
#include "socket.hh"
#include "task.hh"
#include "wire_format.hh"

#include <cctype>
#include <cstdlib>
#include <iostream>
#include <optional>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace {

constexpr size_t default_subpartitions = 16;

/// Strip CRLF and surrounding whitespace so libcurl never sees a blank line.
void sanitize_line( std::string& line )
{
   while ( !line.empty() && line.back() == '\r' ) line.pop_back();
   while ( !line.empty() && std::isspace( static_cast<unsigned char>( line.front() ) ) ) line.erase( line.begin() );
   while ( !line.empty() && std::isspace( static_cast<unsigned char>( line.back() ) ) ) line.pop_back();
}

[[nodiscard]] std::string encode_task( const Task& task )
{
   if ( task.type == TaskType::Aggregate ) {
      return encode_aggregate( task.partition_id, task.num_subpartitions, task.url );
   }
   return encode_merge( task.subpartition );
}

struct WorkerState
{
   TCPSocket sock;
   EventLoop::RuleHandle rule;
   LengthPrefixDecoder inbound {};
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
   void try_send( int fd )
   {
      auto job = jobs_.checkout( fd );
      if ( !job ) {
         idle_.insert( fd );
         return;
      }
      idle_.erase( fd );
      auto& ws = workers_.at( fd );
      const std::string payload = encode_task( *job );
      if ( auto r = write_length_prefixed( ws.sock, std::string_view { payload } ); !r ) {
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
         if ( jobs_.phase() != phase_before ) {
            if ( jobs_.phase() == JobQueue::Phase::Merge ) {
               std::cerr << "all partitions aggregated; starting merge phase" << std::endl;
            }
            wake_idle();
         }
         try_send( fd );
      }
   }

   void on_worker_cancel( int fd )
   {
      jobs_.reclaim( fd );
      idle_.erase( fd );
      workers_.erase( fd );
      wake_idle();
   }

   EventLoop& loop_;
   size_t worker_cat_;
   JobQueue jobs_;
   std::unordered_map<int, WorkerState> workers_;
   std::unordered_set<int> idle_;
};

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

   auto shared = make_shared_state();
   if ( auto r = shared->reset(); !r ) {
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

   if ( auto r = print_overall_top25( *shared, num_subpartitions ); !r ) {
      std::cerr << "collect results(" << r.error().kind_str() << "): " << r.error().message << std::endl;
      return 1;
   }
   return 0;
}
