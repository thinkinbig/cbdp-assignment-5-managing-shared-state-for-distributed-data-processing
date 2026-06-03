#include "CurlEasyPtr.h"
#include "address.hh"
#include "query_phases.hh"
#include "result.hh"
#include "shared_state.hh"
#include "socket.hh"
#include "task.hh"
#include "wire_format.hh"

#include <chrono>
#include <iostream>
#include <optional>
#include <string>
#include <thread>

namespace {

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
