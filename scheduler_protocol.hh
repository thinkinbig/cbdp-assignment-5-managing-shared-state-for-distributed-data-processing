#pragma once

#include "result.hh"
#include "task.hh"

#include <chrono>
#include <cstdlib>
#include <string>
#include <string_view>
#include <vector>

inline constexpr int scheduler_protocol_version = 1;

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

struct PeerEndpoint
{
   std::string host;
   std::string port;
};

struct HelloAck
{
   int worker_id = 0;
   std::string phase;
   std::vector<PeerEndpoint> peers;
};

[[nodiscard]] inline std::string encode_hello( std::string_view mode, std::string_view p2p_host, std::string_view p2p_port )
{
   return "W\t" + std::string( mode ) + '\t' + std::to_string( scheduler_protocol_version ) + '\t' + std::string( p2p_host )
          + '\t' + std::string( p2p_port );
}

[[nodiscard]] inline std::string encode_hello_ack( int worker_id, std::string_view phase,
                                                   const std::vector<PeerEndpoint>& peers )
{
   std::string out = "HELLO_ACK\t" + std::to_string( worker_id ) + '\t' + std::string( phase );
   for ( const auto& p : peers ) {
      out += '\t';
      out += p.host;
      out += ':';
      out += p.port;
   }
   return out;
}

[[nodiscard]] inline std::string encode_phase_push( std::string_view phase ) { return "PHASE\t" + std::string( phase ); }

[[nodiscard]] inline std::string encode_done_aggregate( size_t partition_id )
{
   return "DONE\tA\t" + std::to_string( partition_id );
}

[[nodiscard]] inline std::string encode_heartbeat( int worker_id ) { return "HEARTBEAT\t" + std::to_string( worker_id ); }

namespace sched_detail {
[[nodiscard]] inline std::string_view next_field( std::string_view& rest )
{
   auto tab = rest.find( '\t' );
   if ( tab == std::string_view::npos ) {
      auto field = rest;
      rest = {};
      return field;
   }
   auto field = rest.substr( 0, tab );
   rest.remove_prefix( tab + 1 );
   return field;
}
} // namespace sched_detail

[[nodiscard]] inline Result<HelloAck> parse_hello_ack( std::string_view line )
{
   std::string_view rest = line;
   if ( sched_detail::next_field( rest ) != "HELLO_ACK" ) return Err( Error::protocol( "expected HELLO_ACK" ) );
   HelloAck ack;
   auto id = sched_detail::next_field( rest );
   auto phase = sched_detail::next_field( rest );
   if ( id.empty() || phase.empty() ) return Err( Error::protocol( "malformed HELLO_ACK" ) );
   try {
      ack.worker_id = std::stoi( std::string( id ) );
   } catch ( ... ) {
      return Err( Error::parse( "HELLO_ACK worker_id" ) );
   }
   ack.phase = std::string( phase );
   while ( !rest.empty() ) {
      auto peer = sched_detail::next_field( rest );
      auto colon = peer.find( ':' );
      if ( colon == std::string_view::npos ) return Err( Error::protocol( "malformed peer endpoint" ) );
      ack.peers.push_back( PeerEndpoint { std::string( peer.substr( 0, colon ) ), std::string( peer.substr( colon + 1 ) ) } );
   }
   return ack;
}

[[nodiscard]] inline Result<std::string> parse_phase_push( std::string_view line )
{
   std::string_view rest = line;
   if ( sched_detail::next_field( rest ) != "PHASE" ) return Err( Error::protocol( "expected PHASE" ) );
   if ( rest.empty() ) return Err( Error::protocol( "missing phase" ) );
   return std::string( rest );
}

[[nodiscard]] inline Result<size_t> parse_done_aggregate( std::string_view line )
{
   std::string_view rest = line;
   if ( sched_detail::next_field( rest ) != "DONE" ) return Err( Error::protocol( "expected DONE" ) );
   if ( sched_detail::next_field( rest ) != "A" ) return Err( Error::protocol( "expected DONE A" ) );
   if ( rest.empty() ) return Err( Error::protocol( "missing partition id" ) );
   try {
      return static_cast<size_t>( std::stoull( std::string( rest ) ) );
   } catch ( ... ) {
      return Err( Error::parse( "DONE partition id" ) );
   }
}

[[nodiscard]] inline bool is_control_message( std::string_view line )
{
   return line.starts_with( "HELLO_ACK" ) || line.starts_with( "PHASE\t" ) || line.starts_with( "HEARTBEAT\t" )
          || line.starts_with( "DONE\t" );
}
