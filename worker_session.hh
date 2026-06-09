#pragma once

#include "CurlEasyPtr.h"
#include "distributed_scheduler.hh"
#include "query_aggregate.hh"
#include "query_phases.hh"
#include "result.hh"
#include "scheduler_env.hh"
#include "scheduler_keys.hh"
#include "shared_state_base.hh"
#include "socket.hh"
#include "worker_p2p.hh"
#include "protocol/framed_session.hh"
#include "protocol/scheduler_messages.hh"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <optional>
#include <string>
#include <unistd.h>

namespace session_detail {

struct CoordInbox
{
   std::mutex mu;
   std::string phase { "aggregate" };
   uint64_t epoch = 0;
};

inline void apply_phase_push( CoordInbox& inbox, const PhasePush& phase )
{
   const std::lock_guard lock( inbox.mu );
   inbox.phase = phase.phase;
   inbox.epoch = phase.epoch;
}

template<SharedStateLike S>
void central_assignment_loop( TCPSocket& sock, CurlEasyPtr& curl, S& shared, FramedSession& session, CoordInbox* inbox )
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
      std::optional<Task> assignment;
      while ( !assignment ) {
         auto frame = session.read_next_frame( sock );
         if ( !frame ) {
            std::cerr << "frame decode(" << frame.error().kind_str() << "): " << frame.error().message << std::endl;
            return;
         }
         if ( !*frame ) {
            report_dispatch();
            return;
         }

         auto message = parse_wire_message( **frame );
         if ( !message ) {
            std::cerr << "wire message(" << message.error().kind_str() << "): " << message.error().message << std::endl;
            return;
         }
         if ( const auto* phase = std::get_if<PhasePush>( &*message ) ) {
            if ( inbox ) apply_phase_push( *inbox, *phase );
            continue;
         }
         if ( const auto* task = std::get_if<Task>( &*message ) ) {
            assignment = *task;
            continue;
         }
         std::cerr << "wire message: unexpected coordinator frame" << std::endl;
         return;
      }

      if ( phase_type && *phase_type != assignment->type ) {
         report_dispatch();
         idle_total_s = 0.0;
         jobs_done = 0;
         last_reply_sent.reset();
      }
      phase_type = assignment->type;

      if ( last_reply_sent ) {
         const std::chrono::duration<double> gap = std::chrono::steady_clock::now() - *last_reply_sent;
         idle_total_s += gap.count();
      }

      auto status = ( assignment->type == TaskType::Aggregate ) ? run_aggregate( curl, shared, *assignment )
                                                                : run_merge( shared, *assignment );
      if ( !status ) {
         std::cerr << "task(" << status.error().kind_str() << "): " << status.error().message << std::endl;
         return;
      }

      if ( auto r = session.write_frame( sock, std::string_view { encode_job_result( *status ) } ); !r ) {
         std::cerr << "send(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         return;
      }
      last_reply_sent = std::chrono::steady_clock::now();
      ++jobs_done;
   }
}

template<AtomicSharedStateLike S>
void hybrid_aggregate_loop( TCPSocket& sock, FramedSession& session, CurlEasyPtr& curl, S& shared,
                            DistributedScheduler<S>& scheduler, WorkerP2P& p2p, CoordInbox& inbox )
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
         (void)session.write_frame( sock, std::string_view { encode_heartbeat( worker_id, epoch ) } );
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
      if ( auto r = session.write_frame( sock, std::string_view { encode_done_aggregate( epoch, current->partition_id ) } );
           !r ) {
         std::cerr << "done notify(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         p2p.stop_listener();
         return;
      }

      current.reset();
   }

   p2p.stop_listener();
}

} // namespace session_detail

/// Run one coordinator session: hello/ack, optional hybrid aggregate phase,
/// then central merge dispatch (also used for full central mode).
template<AtomicSharedStateLike S>
void run_worker_session( TCPSocket& sock, CurlEasyPtr& curl, S& shared )
{
   using namespace session_detail;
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

   FramedSession session;
   if ( auto r = session.write_frame( sock, std::string_view { encode_hello( Hello { .mode = mode, .p2p_host = p2p_host, .p2p_port = p2p_port } ) } ); !r ) {
      std::cerr << "hello send(" << r.error().kind_str() << "): " << r.error().message << std::endl;
      return;
   }

   std::optional<HelloAck> ack;
   while ( !ack ) {
      auto frame = session.read_next_frame( sock );
      if ( !frame ) {
         std::cerr << "recv(" << frame.error().kind_str() << "): " << frame.error().message << std::endl;
         return;
      }
      if ( !*frame ) return;

      auto message = parse_wire_message( **frame );
      if ( !message ) {
         std::cerr << "hello ack(" << message.error().kind_str() << "): " << message.error().message << std::endl;
         return;
      }
      if ( const auto* parsed = std::get_if<HelloAck>( &*message ) ) {
         ack = *parsed;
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
      DistributedScheduler<S> scheduler( shared, ack->worker_id, num_subpartitions );
      scheduler.set_peers( ack->peers );
      scheduler.set_p2p( &p2p );
      p2p.set_scheduler( &scheduler );
      hybrid_aggregate_loop( sock, session, curl, shared, scheduler, p2p, inbox );
      if ( inbox.phase != "merge" ) return;
   }

   central_assignment_loop( sock, curl, shared, session, hybrid ? &inbox : nullptr );
}
