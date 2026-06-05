#pragma once

#include <cstdlib>
#include <string>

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
