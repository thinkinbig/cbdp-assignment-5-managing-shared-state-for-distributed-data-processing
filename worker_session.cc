#include "worker_session.hh"

#include "distributed_scheduler.hh"
#include "query_phases.hh"
#include "result.hh"
#include "scheduler_env.hh"
#include "scheduler_keys.hh"
#include "scheduler_protocol.hh"
#include "task.hh"
#include "wire_format.hh"
#include "worker_p2p.hh"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <optional>
#include <string>
#include <unistd.h>

namespace {

struct CoordInbox
{
   std::mutex mu;
   std::string phase { "aggregate" };
   uint64_t epoch = 0;
};

void central_assignment_loop( TCPSocket& sock, CurlEasyPtr& curl, SharedState& shared, LengthPrefixDecoder& inbound,
                              CoordInbox* inbox )
{
   const bool stats_on = [] { const char* s = std::getenv( "CBDP_STATS" ); return s && *s; }();
   double idle_total_s = 0.0;
   uint64_t jobs_done = 0;
   std::optional<std::chrono::steady_clock::time_point> last_reply_sent;
   std::optional<TaskType> phase_type;

   const auto report_dispatch = [&] {
      if ( !stats_on || jobs_done <= 1 ) return;
      const char* label = ( phase_type == TaskType::Merge ) ? "merge" : "aggregate";
      std::fprintf( stderr, "[stats pid=%d] dispatch %-9s %6llu jobs  %8.3f s idle total  %7.2f ms/job idle\n",
                    getpid(), label, static_cast<unsigned long long>( jobs_done ), idle_total_s,
                    1000.0 * idle_total_s / static_cast<double>( jobs_done - 1 ) );
   };

   while ( true ) {
      std::optional<std::string> assignment;
      while ( !assignment ) {
         auto popped = inbound.pop_ready_message();
         if ( !popped ) {
            std::cerr << "frame decode(" << popped.error().kind_str() << "): " << popped.error().message << std::endl;
            return;
         }
         if ( !*popped ) {
            std::string chunk;
            if ( auto r = sock.read( chunk ); !r ) {
               std::cerr << "recv(" << r.error().kind_str() << "): " << r.error().message << std::endl;
               return;
            }
            if ( chunk.empty() ) {
               report_dispatch();
               return;
            }
            inbound.append( chunk );
            continue;
         }
         const std::string& frame = **popped;
         if ( is_control_message( frame ) ) {
            if ( inbox ) {
               if ( auto phase = parse_phase_push( frame ); phase ) {
                  const std::lock_guard lock( inbox->mu );
                  inbox->phase = phase->phase;
                  inbox->epoch = phase->epoch;
               }
            }
            continue;
         }
         assignment = std::move( **popped );
      }

      auto task = decode_task( *assignment );
      if ( !task ) {
         std::cerr << "task decode(" << task.error().kind_str() << "): " << task.error().message << std::endl;
         return;
      }

      if ( phase_type && *phase_type != task->type ) {
         report_dispatch();
         idle_total_s = 0.0;
         jobs_done = 0;
         last_reply_sent.reset();
      }
      phase_type = task->type;

      if ( last_reply_sent ) {
         const std::chrono::duration<double> gap = std::chrono::steady_clock::now() - *last_reply_sent;
         idle_total_s += gap.count();
      }

      auto status = ( task->type == TaskType::Aggregate ) ? run_aggregate( curl, shared, *task )
                                                          : run_merge( shared, *task );
      if ( !status ) {
         std::cerr << "task(" << status.error().kind_str() << "): " << status.error().message << std::endl;
         return;
      }

      const std::string reply = std::to_string( *status );
      if ( auto r = write_length_prefixed( sock, std::string_view { reply } ); !r ) {
         std::cerr << "send(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         return;
      }
      last_reply_sent = std::chrono::steady_clock::now();
      ++jobs_done;
   }
}

void hybrid_aggregate_loop( TCPSocket& sock, CurlEasyPtr& curl, SharedState& shared, DistributedScheduler& scheduler,
                            WorkerP2P& p2p, CoordInbox& inbox )
{
   const int worker_id = scheduler.worker_id();
   const auto renew_interval = std::chrono::milliseconds( lease_ttl_seconds() * 1000 / 3 );
   auto last_heartbeat = std::chrono::steady_clock::now();
   auto last_renew = std::chrono::steady_clock::now();
   std::optional<Task> current;

   while ( true ) {
      if ( auto ph = shared.get( meta_phase_key() ); ph && ( *ph == "merge" || *ph == "done" ) ) {
         const std::lock_guard lock( inbox.mu );
         inbox.phase = *ph;
         break;
      }

      const auto now = std::chrono::steady_clock::now();
      if ( now - last_heartbeat >= renew_interval ) {
         uint64_t epoch = 0;
         {
            const std::lock_guard lock( inbox.mu );
            epoch = inbox.epoch;
         }
         (void)write_length_prefixed( sock, std::string_view { encode_heartbeat( worker_id, epoch ) } );
         last_heartbeat = now;
      }
      if ( now - last_renew >= renew_interval ) {
         (void)scheduler.renew_owned( current );
         last_renew = now;
      }

      if ( !current ) {
         if ( auto t = scheduler.acquire_next() ) {
            current = *t;
         } else {
            continue;
         }
      }

      auto status = run_aggregate( curl, shared, *current );
      if ( !status ) {
         std::cerr << "task(" << status.error().kind_str() << "): " << status.error().message << std::endl;
         p2p.stop_listener();
         return;
      }

      if ( auto r = scheduler.mark_aggregate_done( *current ); !r ) {
         std::cerr << "done marker(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         p2p.stop_listener();
         return;
      }

      uint64_t epoch = 0;
      {
         const std::lock_guard lock( inbox.mu );
         epoch = inbox.epoch;
      }
      if ( auto r = write_length_prefixed( sock, std::string_view { encode_done_aggregate( epoch, current->partition_id ) } );
           !r ) {
         std::cerr << "done notify(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         p2p.stop_listener();
         return;
      }

      current.reset();
   }

   p2p.stop_listener();
}

} // namespace

void run_worker_session( TCPSocket& sock, CurlEasyPtr& curl, SharedState& shared )
{
   const bool hybrid = scheduler_mode_hybrid();
   const std::string mode = hybrid ? "hybrid" : "central";
   const std::string p2p_host = worker_p2p_advertise_host();
   const std::string bind_port = worker_p2p_bind_port();

   WorkerP2P p2p;
   std::string p2p_port = bind_port;
   if ( hybrid ) {
      if ( auto r = p2p.start_listener( "0.0.0.0", bind_port, nullptr ); !r ) {
         std::cerr << "p2p listen(" << r.error().kind_str() << "): " << r.error().message << std::endl;
      } else if ( bind_port == "0" ) {
         p2p_port = p2p.local_port();
      }
   }

   if ( auto r = write_length_prefixed( sock, std::string_view { encode_hello( mode, p2p_host, p2p_port ) } ); !r ) {
      std::cerr << "hello send(" << r.error().kind_str() << "): " << r.error().message << std::endl;
      return;
   }

   LengthPrefixDecoder inbound;
   std::optional<HelloAck> ack;
   while ( !ack ) {
      std::string chunk;
      if ( auto r = sock.read( chunk ); !r ) {
         std::cerr << "recv(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         return;
      }
      if ( chunk.empty() ) return;
      inbound.append( chunk );
      auto popped = inbound.pop_ready_message();
      if ( !popped ) {
         std::cerr << "frame decode(" << popped.error().kind_str() << "): " << popped.error().message << std::endl;
         return;
      }
      if ( !*popped ) continue;
      const std::string& hello_frame = **popped;
      if ( hello_frame.starts_with( "HELLO_ACK" ) ) {
         auto parsed = parse_hello_ack( hello_frame );
         if ( !parsed ) {
            std::cerr << "hello ack(" << parsed.error().kind_str() << "): " << parsed.error().message << std::endl;
            return;
         }
         ack = std::move( *parsed );
         break;
      }
   }

   CoordInbox inbox;
   inbox.phase = ack->phase;
   inbox.epoch = ack->epoch;

   size_t num_subpartitions = 16;
   if ( auto meta = shared.get( meta_num_subpartitions_key() ); meta ) {
      try {
         num_subpartitions = static_cast<size_t>( std::stoull( *meta ) );
      } catch ( ... ) {
      }
   }

   if ( hybrid && ack->phase == "aggregate" ) {
      DistributedScheduler scheduler( shared, ack->worker_id, num_subpartitions );
      scheduler.set_peers( ack->peers );
      scheduler.set_p2p( &p2p );
      p2p.set_scheduler( &scheduler );
      hybrid_aggregate_loop( sock, curl, shared, scheduler, p2p, inbox );
      if ( inbox.phase != "merge" ) return;
   }

   central_assignment_loop( sock, curl, shared, inbound, hybrid ? &inbox : nullptr );
}
