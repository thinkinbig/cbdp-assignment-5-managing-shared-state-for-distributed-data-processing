#pragma once

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <string>
#include <string_view>

/// Public hostname peers use to reach this worker's steal listener.
/// Local runs default to loopback; Azure deploy sets each container's FQDN.
[[nodiscard]] inline std::string worker_p2p_advertise_host()
{
   if ( const char* host = std::getenv( "CBDP_P2P_HOST" ); host && *host ) return host;
   return "127.0.0.1";
}

/// Port the P2P listener binds to. `"0"` selects an ephemeral local port.
[[nodiscard]] inline std::string worker_p2p_bind_port()
{
   if ( const char* port = std::getenv( "CBDP_P2P_PORT" ); port && *port ) return port;
   return "0";
}

[[nodiscard]] inline bool scheduler_mode_hybrid()
{
   if ( const char* s = std::getenv( "CBDP_SCHEDULER_MODE" ); s && *s ) {
      return std::string_view { s } == "hybrid";
   }
   return false;
}

[[nodiscard]] inline int64_t scheduler_now_ms()
{
   return std::chrono::duration_cast<std::chrono::milliseconds>( std::chrono::system_clock::now().time_since_epoch() )
      .count();
}

[[nodiscard]] inline int lease_ttl_seconds()
{
   if ( const char* s = std::getenv( "CBDP_LEASE_TTL_S" ); s && *s ) {
      if ( const long v = std::strtol( s, nullptr, 10 ); v > 0 ) return static_cast<int>( v );
   }
   return 30;
}
