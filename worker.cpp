#include "CurlEasyPtr.h"
#include "address.hh"
#include "shared_state_factory.hh"
#include "socket.hh"
#include "worker_session.hh"

#include <chrono>
#include <iostream>
#include <optional>
#include <string>
#include <thread>
#include <variant>

int main( int argc, char* argv[] )
{
   if ( argc != 3 ) {
      std::cerr << "Usage: " << argv[0] << " <host> <port>" << std::endl;
      return 1;
   }

   const std::string coord_host = argv[1];
   const std::string coord_port = argv[2];
   auto curl_setup = CurlGlobalSetup();
   auto curl = CurlEasyPtr::easyInit();

   const auto connect_to_coordinator = [&]( std::chrono::seconds budget ) -> std::optional<TCPSocket> {
      const auto deadline = std::chrono::steady_clock::now() + budget;
      do {
         try {
            const Address addr( coord_host, coord_port );
            if ( auto sock = tcp_connect_with_retries( addr, 1 ) ) return sock;
         } catch ( const std::exception& ) {
         }
         std::this_thread::sleep_for( std::chrono::milliseconds( 500 ) );
      } while ( std::chrono::steady_clock::now() < deadline );
      return std::nullopt;
   };

   // Resolve the backend once; the visited lambda is monomorphized per backend
   // so run_worker_session dispatches its shared-state ops statically.
   auto shared_v = make_any_shared_state();
   std::visit(
      [&]( auto& shared ) {
         if ( auto r = shared.warmup(); !r ) {
            std::cerr << "shared-state warmup(" << r.error().kind_str() << "): " << r.error().message << std::endl;
         }
         bool ever_connected = false;
         auto sock = connect_to_coordinator( std::chrono::seconds { 120 } );
         while ( sock ) {
            ever_connected = true;
            run_worker_session( *sock, curl, shared );
            sock = connect_to_coordinator( std::chrono::seconds { 120 } );
         }
         if ( !ever_connected ) std::cerr << "connect() failed, coordinator unreachable" << std::endl;
      },
      shared_v );

   return 0;
}
