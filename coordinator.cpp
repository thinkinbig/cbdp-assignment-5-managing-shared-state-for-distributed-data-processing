#include "CurlEasyPtr.h"
#include "address.hh"
#include "eventloop.hh"
#include "hybrid_coordinator.hh"
#include "job_queue.hh"
#include "query_phases.hh"
#include "result.hh"
#include "scheduler_keys.hh"
#include "scheduler_protocol.hh"
#include "shared_state.hh"
#include "socket.hh"
#include "task.hh"
#include "wire_format.hh"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <unistd.h>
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

[[nodiscard]] int coordinator_leader_ttl_seconds()
{
   if ( const char* s = std::getenv( "CBDP_COORD_LEADER_TTL_S" ); s && *s ) {
      if ( const long v = std::strtol( s, nullptr, 10 ); v > 0 ) return static_cast<int>( v );
   }
   return 9;
}

[[nodiscard]] std::string coordinator_id( const std::string_view listen_port )
{
   if ( const char* s = std::getenv( "CBDP_COORD_ID" ); s && *s ) return s;
   return "coord-" + std::to_string( getpid() ) + '-' + std::string( listen_port );
}

[[nodiscard]] std::optional<std::string> read_run_phase( SharedState& shared )
{
   auto phase = shared.get( meta_phase_key() );
   if ( phase ) return *phase;
   return std::nullopt;
}

[[nodiscard]] bool initialize_run_if_needed( SharedState& shared, const std::vector<std::string>& urls, size_t num_subpartitions,
                                             bool hybrid_mode )
{
   auto phase = read_run_phase( shared );
   if ( phase && *phase != "done" ) return true;
   if ( auto r = shared.reset(); !r ) {
      std::cerr << "shared-state reset(" << r.error().kind_str() << "): " << r.error().message << std::endl;
      return false;
   }
   if ( hybrid_mode ) {
      if ( auto r = bootstrap_hybrid_jobs( shared, urls, num_subpartitions ); !r ) {
         std::cerr << "hybrid bootstrap(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         return false;
      }
   }
   return true;
}

[[nodiscard]] bool try_become_leader( SharedState& shared, std::string_view id, uint64_t& epoch )
{
   const int64_t now = scheduler_now_ms();
   const int64_t lease_until = now + static_cast<int64_t>( coordinator_leader_ttl_seconds() ) * 1000;
   const uint64_t candidate_epoch = static_cast<uint64_t>( now );

   auto leader = shared.get_with_etag( coord_leader_key() );
   if ( !leader ) {
      if ( leader.error().kind != Error::Kind::Io ) return false;
      const auto value = format_coord_leader_value( id, candidate_epoch, lease_until );
      if ( auto r = shared.put_if_absent( coord_leader_key(), value ); !r ) return false;
      epoch = candidate_epoch;
      return true;
   }

   const auto parsed = parse_coord_leader_record( leader->data );
   if ( parsed && !coord_leader_lease_expired( leader->data, now ) && parsed->leader_id != id ) return false;

   const auto value = format_coord_leader_value( id, candidate_epoch, lease_until );
   if ( auto r = shared.put_if_match( coord_leader_key(), value, leader->etag ); !r ) return false;
   epoch = candidate_epoch;
   return true;
}

[[nodiscard]] bool renew_leader_lease( SharedState& shared, std::string_view id, uint64_t epoch )
{
   auto leader = shared.get_with_etag( coord_leader_key() );
   if ( !leader ) return false;
   auto parsed = parse_coord_leader_record( leader->data );
   if ( !parsed ) return false;
   if ( parsed->leader_id != id || parsed->epoch != epoch ) return false;
   const int64_t lease_until = scheduler_now_ms() + static_cast<int64_t>( coordinator_leader_ttl_seconds() ) * 1000;
   const auto value = format_coord_leader_value( id, epoch, lease_until );
   return static_cast<bool>( shared.put_if_match( coord_leader_key(), value, leader->etag ) );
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
                size_t num_subpartitions, std::string initial_phase, uint64_t epoch )
      : loop_( loop ), worker_cat_( worker_cat ), shared_( shared ), jobs_( urls, num_subpartitions ),
        urls_( urls ), num_subpartitions_( num_subpartitions ), hybrid_mode_( scheduler_mode_hybrid() ),
        run_phase_( std::move( initial_phase ) ), epoch_( epoch ), job_timeout_( job_timeout_seconds() )
   {
      if ( run_phase_ == "merge" ) jobs_.open_merge_phase();
      if ( run_phase_ == "done" ) done_override_ = true;
   }

   [[nodiscard]] bool done() const
   {
      if ( done_override_ ) return true;
      if ( hybrid_mode_ && run_phase_ != "done" ) return false;
      return jobs_.done();
   }
   [[nodiscard]] bool has_workers() const { return !workers_.empty(); }

   void reclaim_stale_jobs()
   {
      const auto now = std::chrono::steady_clock::now();
      if ( hybrid_mode_ ) {
         reclaim_expired_claims( shared_, urls_, num_subpartitions_ );
         // Recover from lost DONE control frames by deriving progress from durable
         // done markers in shared state.
         reconcile_done_from_shared_state();
      }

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
   void reconcile_done_from_shared_state()
   {
      if ( !hybrid_mode_ || run_phase_ != "aggregate" ) return;
      auto done_keys = shared_.list( done_aggregate_prefix() );
      if ( !done_keys ) return;
      for ( const auto& key : *done_keys ) {
         if ( auto pid = parse_scheduler_key_id( key ) ) aggregate_done_.insert( *pid );
      }
      maybe_open_merge_phase();
   }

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
      const auto payload = encode_phase_push( epoch_, phase );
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

   bool handle_hybrid_control( int fd, std::string_view frame )
   {
      if ( frame.starts_with( "HEARTBEAT\t" ) ) {
         auto hb = parse_heartbeat( frame );
         if ( hb && hb->epoch == epoch_ ) workers_.at( fd ).last_heartbeat = std::chrono::steady_clock::now();
         return true;
      }
      if ( frame.starts_with( "DONE\t" ) ) {
         if ( auto done = parse_done_aggregate( frame ); done && done->epoch == epoch_ ) {
            aggregate_done_.insert( done->partition_id );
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

      const auto ack = encode_hello_ack( ws.worker_id, epoch_, run_phase_, peer_snapshot( ws.worker_id ) );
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
   uint64_t epoch_ = 0;
   bool done_override_ = false;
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
   const bool hybrid_mode = scheduler_mode_hybrid();
   const auto id = coordinator_id( argv[2] );
   uint64_t epoch = 0;
   while ( !try_become_leader( *shared, id, epoch ) ) {
      std::this_thread::sleep_for( std::chrono::seconds( 1 ) );
   }
   if ( !initialize_run_if_needed( *shared, files_todo, num_subpartitions, hybrid_mode ) ) return 1;

   std::string initial_phase = "aggregate";
   if ( auto phase = read_run_phase( *shared ) ) initial_phase = *phase;

   auto listener_r = tcp_listen( Address( "0.0.0.0", argv[2] ) );
   if ( !listener_r ) {
      std::cerr << "tcp_listen(" << listener_r.error().kind_str() << "): " << listener_r.error().message << std::endl;
      return 1;
   }
   TCPSocket listener = *std::move( listener_r );

   EventLoop loop;
   const size_t worker_cat = loop.add_category( "worker" );
   Coordinator coord( loop, worker_cat, *shared, files_todo, num_subpartitions, initial_phase, epoch );
   loop.add_rule( "listener", listener, Direction::In, [&] { coord.on_listener_readable( listener ); } );

   static constexpr int idle_timeout_ms = 120000;
   static constexpr int watchdog_tick_ms = 5000;
   const int leader_renew_ms = std::max( 1000, coordinator_leader_ttl_seconds() * 1000 / 3 );
   auto last_leader_renew = std::chrono::steady_clock::now();
   while ( !coord.done() ) {
      const int base_timeout = coord.has_workers() ? watchdog_tick_ms : idle_timeout_ms;
      const int timeout = std::min( base_timeout, leader_renew_ms );
      const auto result = loop.wait_next_event( timeout );
      if ( result == EventLoop::Result::Exit ) break;
      if ( result == EventLoop::Result::Timeout && !coord.has_workers() ) {
         std::cerr << "idle timeout: no workers connected, exiting" << std::endl;
         return 1;
      }
      const auto now = std::chrono::steady_clock::now();
      if ( now - last_leader_renew >= std::chrono::milliseconds( leader_renew_ms ) ) {
         if ( !renew_leader_lease( *shared, id, epoch ) ) {
            std::cerr << "lost leader lease; exiting for failover" << std::endl;
            return 1;
         }
         last_leader_renew = now;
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
