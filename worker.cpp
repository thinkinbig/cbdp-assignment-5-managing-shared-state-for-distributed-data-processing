#include "CurlEasyPtr.h"
#include "address.hh"
#include "query_phases.hh"
#include "result.hh"
#include "shared_state.hh"
#include "socket.hh"
#include "task.hh"
#include "wire_format.hh"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <optional>
#include <string>
#include <thread>
#include <unistd.h>

namespace {

/// Length-prefixed request/reply loop: read an assignment, run it, reply with a
/// decimal status count. Both task kinds share the same connection (see task.hh).
void assignment_loop( TCPSocket& sock, CurlEasyPtr& curl, SharedState& shared )
{
   // Diagnostic (CBDP_STATS): how long the worker sits idle between finishing one
   // job and receiving the next. The aggregate phase wall-clock is ~6× the actual
   // per-worker work, so this isolates per-job dispatch gap from real work, telling
   // us whether the scaling limit is round-trip latency or pure connection stagger.
   // Tallied per phase (aggregate vs merge) and flushed at the phase boundary as
   // well as on connection close, so the aggregate number is captured even if the
   // worker is later killed or its logs are scraped mid-merge.
   const bool stats_on = [] { const char* s = std::getenv( "CBDP_STATS" ); return s && *s; }();
   double idle_total_s = 0.0;
   uint64_t jobs_done = 0;
   std::optional<std::chrono::steady_clock::time_point> last_reply_sent;
   std::optional<TaskType> phase_type; // task type of the phase currently being tallied
   const auto report_dispatch = [&] {
      if ( !stats_on || jobs_done <= 1 ) return; // idle is summed over jobs_done-1 inter-job gaps
      const char* label = ( phase_type == TaskType::Merge ) ? "merge" : "aggregate";
      std::fprintf( stderr, "[stats pid=%d] dispatch %-9s %6llu jobs  %8.3f s idle total  %7.2f ms/job idle\n",
                    getpid(), label, static_cast<unsigned long long>( jobs_done ), idle_total_s,
                    1000.0 * idle_total_s / static_cast<double>( jobs_done - 1 ) );
   };

   // Announce ourselves before waiting for work, so the coordinator can tell a
   // real worker from an Azure platform health probe (which opens the public port
   // and closes without sending anything). The coordinator only counts us as a
   // worker — and only dispatches work — after this hello, which keeps probes from
   // being mistaken for the first worker and poisoning the phase timing.
   if ( auto r = write_length_prefixed( sock, std::string_view { "W" } ); !r ) {
      std::cerr << "hello send(" << r.error().kind_str() << "): " << r.error().message << std::endl;
      return;
   }

   LengthPrefixDecoder inbound;
   while ( true ) {
      std::optional<std::string> assignment;
      while ( !assignment ) {
         std::string chunk;
         if ( auto r = sock.read( chunk ); !r ) {
            std::cerr << "recv(" << r.error().kind_str() << "): " << r.error().message << std::endl;
            return;
         }
         if ( chunk.empty() ) { // coordinator closed the connection (normal end of work)
            report_dispatch();
            return;
         }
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

      // A task-type change marks the aggregate->merge phase boundary: flush the
      // finished phase's dispatch summary and reset the accumulators, dropping the
      // inter-phase barrier wait so it does not pollute the merge phase's idle.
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
         // Drop the connection; the coordinator reclaims and retries the job.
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

   const std::string coord_host = argv[1];
   const std::string coord_port = argv[2];
   auto shared = make_shared_state();
   // Pay the backend's one-time connection warm-up now, off the critical path,
   // so the first aggregate task's blob write is fast like all the others
   // (cold-start was ~0.6-1.0 s on the first blob op per worker vs ~20 ms after).
   if ( auto r = shared->warmup(); !r ) {
      std::cerr << "shared-state warmup(" << r.error().kind_str() << "): " << r.error().message << std::endl;
   }

   auto curl_setup = CurlGlobalSetup();
   auto curl = CurlEasyPtr::easyInit();

   // Resolve + connect, tolerating the coordinator not being up yet. With the
   // containers created in parallel (deployAzure.sh DNS-name mode), a worker can
   // boot before the coordinator's DNS record is published or before it is
   // listening — so Address() (which resolves at construction) may throw and the
   // connect may be refused for tens of seconds. The first connect is therefore
   // patient; reconnects after a drop are short, since a closed connection almost
   // always means the run is over (avoids lingering for minutes on a dead host).
   const auto connect_to_coordinator = [&]( std::chrono::seconds budget ) -> std::optional<TCPSocket> {
      const auto deadline = std::chrono::steady_clock::now() + budget;
      do {
         try {
            const Address addr( coord_host, coord_port );
            if ( auto sock = tcp_connect_with_retries( addr, 1 ) ) return sock;
         } catch ( const std::exception& ) {
            // DNS not resolvable yet — fall through to the backoff and retry.
         }
         std::this_thread::sleep_for( std::chrono::milliseconds( 500 ) );
      } while ( std::chrono::steady_clock::now() < deadline );
      return std::nullopt;
   };

   bool ever_connected = false;
   auto sock = connect_to_coordinator( std::chrono::seconds { 120 } );
   while ( sock ) {
      ever_connected = true;
      assignment_loop( *sock, curl, *shared );
      sock = connect_to_coordinator( std::chrono::seconds { 3 } );
   }
   if ( !ever_connected ) std::cerr << "connect() failed, coordinator unreachable" << std::endl;

   return 0;
}
