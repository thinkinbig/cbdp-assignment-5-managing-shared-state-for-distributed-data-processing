#include "CurlEasyPtr.h"
#include "address.hh"
#include "eventloop.hh"
#include "job_queue.hh"
#include "query_phases.hh"
#include "result.hh"
#include "distributed_scheduler.hh"
#include "scheduler_keys.hh"
#include "scheduler_protocol.hh"
#include "shared_state.hh"
#include "socket.hh"
#include "task.hh"
#include "wire_format.hh"

#include <cctype>
#include <chrono>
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

[[nodiscard]] double job_timeout_seconds()
{
   if ( const char* s = std::getenv( "CBDP_JOB_TIMEOUT_S" ); s && *s ) {
      if ( const double v = std::strtod( s, nullptr ); v > 0 ) return v;
   }
   return 30.0;
}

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

[[nodiscard]] Result<> bootstrap_hybrid_jobs( SharedState& shared, const std::vector<std::string>& urls,
                                            size_t num_subpartitions )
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

struct WorkerState
{
   TCPSocket sock;
   EventLoop::RuleHandle rule;
   LengthPrefixDecoder inbound {};
   bool ready = false;
   bool hybrid = false;
   int worker_id = 0;
   PeerEndpoint p2p {};
   std::chrono::steady_clock::time_point last_heartbeat = std::chrono::steady_clock::now();
};

class Coordinator
{
public:
   Coordinator( EventLoop& loop, size_t worker_cat, SharedState& shared, const std::vector<std::string>& urls,
                size_t num_subpartitions )
      : loop_( loop ), worker_cat_( worker_cat ), shared_( shared ), jobs_( urls, num_subpartitions ),
        urls_( urls ), num_subpartitions_( num_subpartitions ), hybrid_mode_( scheduler_mode_hybrid() ),
        job_timeout_( job_timeout_seconds() )
   {}

   [[nodiscard]] bool done() const
   {
      if ( hybrid_mode_ && run_phase_ != "done" ) return false;
      return jobs_.done();
   }
   [[nodiscard]] bool has_workers() const { return !workers_.empty(); }

   void reclaim_stale_jobs()
   {
      const auto now = std::chrono::steady_clock::now();
      if ( hybrid_mode_ ) reclaim_expired_claims();

      std::vector<int> stale;
      for ( const auto& [fd, sent_at] : dispatched_at_ ) {
         if ( now - sent_at > job_timeout_ ) stale.push_back( fd );
      }
      for ( const int fd : stale ) {
         jobs_.reclaim( fd );
         dispatched_at_.erase( fd );
      }
      if ( !stale.empty() ) wake_idle();

      std::vector<int> dead;
      for ( const auto& [fd, ws] : workers_ ) {
         if ( ws.hybrid && now - ws.last_heartbeat > job_timeout_ ) dead.push_back( fd );
      }
      for ( const int fd : dead ) workers_.at( fd ).rule.cancel();
   }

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
   }

private:
   [[nodiscard]] std::vector<PeerEndpoint> peer_snapshot( int self_id ) const
   {
      std::vector<PeerEndpoint> peers;
      for ( const auto& [id, ep] : registry_ ) {
         if ( id == self_id ) continue;
         peers.push_back( ep );
      }
      return peers;
   }

   void push_phase_to_all( std::string_view phase )
   {
      const auto payload = encode_phase_push( phase );
      for ( auto& [fd, ws] : workers_ ) {
         if ( !ws.ready ) continue;
         (void)write_length_prefixed( ws.sock, std::string_view { payload } );
      }
   }

   void maybe_open_merge_phase()
   {
      if ( !hybrid_mode_ || run_phase_ != "aggregate" ) return;
      if ( aggregate_done_.size() < urls_.size() ) return;

      run_phase_ = "merge";
      (void)shared_.put( meta_phase_key(), "merge" );
      jobs_.open_merge_phase();
      push_phase_to_all( "merge" );
      for ( auto& [fd, ws] : workers_ ) {
         if ( ws.ready ) idle_.insert( fd );
      }
      wake_idle();

      const auto now = std::chrono::steady_clock::now();
      const std::chrono::duration<double> dt = now - phase_start_;
      phase_start_ = now;
      std::cerr << "all partitions aggregated; starting merge phase (aggregate " << dt.count() << " s)" << std::endl;
   }

   void reclaim_expired_claims()
   {
      const auto keys = shared_.list( claim_aggregate_prefix() );
      if ( !keys ) return;
      const int64_t now_ms = DistributedScheduler::now_ms();
      for ( const auto& claim_key : *keys ) {
         auto blob = shared_.get( claim_key );
         if ( !blob ) continue;
         const auto dot = claim_key.rfind( '.' );
         if ( dot == std::string::npos ) continue;
         size_t pid = 0;
         try {
            pid = static_cast<size_t>( std::stoull( claim_key.substr( dot + 1 ) ) );
         } catch ( ... ) {
            continue;
         }
         const auto t1 = blob->find( '\t' );
         const auto t2 = blob->find( '\t', t1 == std::string::npos ? 0 : t1 + 1 );
         if ( t1 == std::string::npos || t2 == std::string::npos ) continue;
         int64_t lease_until = 0;
         try {
            lease_until = std::stoll( blob->substr( t2 + 1 ) );
         } catch ( ... ) {
            continue;
         }
         if ( lease_until >= now_ms ) continue;
         if ( auto done = shared_.get( done_aggregate_key( pid ) ); done ) continue;
         (void)shared_.remove( claim_key );
         if ( pid < urls_.size() ) {
            (void)shared_.put_if_absent( pending_aggregate_key( pid ),
                                          encode_aggregate( pid, num_subpartitions_, urls_[pid] ) );
         }
      }
   }

   bool handle_hybrid_control( int fd, std::string_view frame )
   {
      if ( frame.starts_with( "HEARTBEAT\t" ) ) {
         workers_.at( fd ).last_heartbeat = std::chrono::steady_clock::now();
         return true;
      }
      if ( frame.starts_with( "DONE\t" ) ) {
         if ( auto pid = parse_done_aggregate( frame ); pid ) {
            aggregate_done_.insert( *pid );
            maybe_open_merge_phase();
         }
         return true;
      }
      return false;
   }

   bool handle_hello( int fd, std::string_view frame )
   {
      auto& ws = workers_.at( fd );
      std::string_view rest = frame;
      if ( sched_detail::next_field( rest ) != "W" ) return false;

      std::string mode = "central";
      if ( !rest.empty() ) mode = std::string( sched_detail::next_field( rest ) );

      ws.hybrid = ( mode == "hybrid" ) && hybrid_mode_;
      if ( ws.hybrid && !rest.empty() ) {
         (void)sched_detail::next_field( rest ); // version
         ws.p2p.host = std::string( sched_detail::next_field( rest ) );
         ws.p2p.port = std::string( rest );
      }

      ws.ready = true;
      ws.worker_id = next_worker_id_++;
      ws.last_heartbeat = std::chrono::steady_clock::now();
      registry_[ws.worker_id] = ws.p2p;

      const auto now = std::chrono::steady_clock::now();
      const std::chrono::duration<double> since_ready = now - created_;
      std::cerr << "worker fd=" << fd << " connected (" << since_ready.count() << " s after coordinator ready)"
                << std::endl;
      if ( !first_worker_seen_ ) {
         first_worker_seen_ = true;
         phase_start_ = now;
      }

      const auto ack = encode_hello_ack( ws.worker_id, run_phase_, peer_snapshot( ws.worker_id ) );
      if ( auto r = write_length_prefixed( ws.sock, std::string_view { ack } ); !r ) {
         ws.rule.cancel();
         return true;
      }

      if ( ws.hybrid && run_phase_ == "aggregate" ) {
         idle_.insert( fd );
      } else {
         try_send( fd );
      }
      return true;
   }

   void try_send( int fd )
   {
      if ( hybrid_mode_ && run_phase_ == "aggregate" ) {
         idle_.insert( fd );
         return;
      }
   auto job = jobs_.checkout( fd );
   if ( !job ) {
      idle_.insert( fd );
      dispatched_at_.erase( fd );
      return;
   }
   idle_.erase( fd );
   auto& ws = workers_.at( fd );
   const std::string payload = encode_task( *job );
   if ( auto r = write_length_prefixed( ws.sock, std::string_view { payload } ); !r ) {
         jobs_.reclaim( fd );
         dispatched_at_.erase( fd );
         ws.rule.cancel();
         return;
      }
      dispatched_at_[fd] = std::chrono::steady_clock::now();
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
         ws.rule.cancel();
         return;
      }
      if ( chunk.empty() ) return;

      ws.inbound.append( chunk );
      while ( true ) {
         auto popped = ws.inbound.pop_ready_message();
         if ( !popped ) {
            ws.rule.cancel();
            return;
         }
         if ( !*popped ) break;

         const std::string& frame = **popped;

         if ( !ws.ready ) {
            if ( handle_hello( fd, frame ) ) continue;
            ws.rule.cancel();
            return;
         }

         if ( ws.hybrid && handle_hybrid_control( fd, frame ) ) continue;

         const auto phase_before = jobs_.phase();
         jobs_.complete( fd );
         if ( jobs_.phase() != phase_before ) {
            const auto now = std::chrono::steady_clock::now();
            const std::chrono::duration<double> dt = now - phase_start_;
            phase_start_ = now;
            if ( jobs_.phase() == JobQueue::Phase::Merge ) {
               std::cerr << "all partitions aggregated; starting merge phase (aggregate " << dt.count() << " s)"
                         << std::endl;
            } else if ( jobs_.phase() == JobQueue::Phase::Done ) {
               run_phase_ = "done";
               (void)shared_.put( meta_phase_key(), "done" );
               std::cerr << "merge phase complete (" << dt.count() << " s)" << std::endl;
            }
            wake_idle();
         }
         try_send( fd );
      }
   }

   void on_worker_cancel( int fd )
   {
      if ( auto it = workers_.find( fd ); it != workers_.end() ) {
         registry_.erase( it->second.worker_id );
      }
      jobs_.reclaim( fd );
      idle_.erase( fd );
      dispatched_at_.erase( fd );
      workers_.erase( fd );
      wake_idle();
   }

   EventLoop& loop_;
   size_t worker_cat_;
   SharedState& shared_;
   JobQueue jobs_;
   std::vector<std::string> urls_;
   size_t num_subpartitions_;
   bool hybrid_mode_;
   std::string run_phase_ { "aggregate" };
   std::unordered_set<size_t> aggregate_done_;
   std::unordered_map<int, PeerEndpoint> registry_;
   int next_worker_id_ = 1;
   std::unordered_map<int, WorkerState> workers_;
   std::unordered_set<int> idle_;
   std::unordered_map<int, std::chrono::steady_clock::time_point> dispatched_at_;
   std::chrono::duration<double> job_timeout_;
   std::chrono::steady_clock::time_point created_ = std::chrono::steady_clock::now();
   std::chrono::steady_clock::time_point phase_start_ = created_;
   bool first_worker_seen_ = false;
};

} // namespace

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

   if ( scheduler_mode_hybrid() ) {
      if ( auto r = bootstrap_hybrid_jobs( *shared, files_todo, num_subpartitions ); !r ) {
         std::cerr << "hybrid bootstrap(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         return 1;
      }
   }

   auto listener_r = tcp_listen( Address( "0.0.0.0", argv[2] ) );
   if ( !listener_r ) {
      std::cerr << "tcp_listen(" << listener_r.error().kind_str() << "): " << listener_r.error().message << std::endl;
      return 1;
   }
   TCPSocket listener = *std::move( listener_r );

   EventLoop loop;
   const size_t worker_cat = loop.add_category( "worker" );
   Coordinator coord( loop, worker_cat, *shared, files_todo, num_subpartitions );
   loop.add_rule( "listener", listener, Direction::In, [&] { coord.on_listener_readable( listener ); } );

   static constexpr int idle_timeout_ms = 120000;
   static constexpr int watchdog_tick_ms = 5000;
   while ( !coord.done() ) {
      const int timeout = coord.has_workers() ? watchdog_tick_ms : idle_timeout_ms;
      const auto result = loop.wait_next_event( timeout );
      if ( result == EventLoop::Result::Exit ) break;
      if ( result == EventLoop::Result::Timeout && !coord.has_workers() ) {
         std::cerr << "idle timeout: no workers connected, exiting" << std::endl;
         return 1;
      }
      coord.reclaim_stale_jobs();
   }

   if ( !coord.done() ) {
      std::cerr << "event loop exited before work completed" << std::endl;
      return 1;
   }

   const auto collect_start = std::chrono::steady_clock::now();
   if ( auto r = print_overall_top25( *shared, num_subpartitions ); !r ) {
      std::cerr << "collect results(" << r.error().kind_str() << "): " << r.error().message << std::endl;
      return 1;
   }
   const std::chrono::duration<double> collect_dt = std::chrono::steady_clock::now() - collect_start;
   std::cerr << "collect phase complete (" << collect_dt.count() << " s)" << std::endl;
   return 0;
}
