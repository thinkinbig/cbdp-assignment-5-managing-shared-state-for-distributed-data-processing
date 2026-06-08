#pragma once

#include "protocol/tab_fields.hh"
#include "protocol/task.hh"
#include "result.hh"

#include <charconv>
#include <cstdint>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

inline constexpr int scheduler_protocol_version = 1;

struct PeerEndpoint
{
   std::string host;
   std::string port;
};

struct Hello
{
   std::string mode { "central" };
   int protocol_version = scheduler_protocol_version;
   std::string p2p_host;
   std::string p2p_port;
};

struct HelloAck
{
   int worker_id = 0;
   uint64_t epoch = 0;
   std::string phase;
   std::vector<PeerEndpoint> peers;
};

struct PhasePush
{
   uint64_t epoch = 0;
   std::string phase;
};

struct DoneAggregate
{
   uint64_t epoch = 0;
   size_t partition_id = 0;
};

struct Heartbeat
{
   int worker_id = 0;
   uint64_t epoch = 0;
};

struct JobResult
{
   uint64_t count = 0;
};

using SchedulerWireMessage =
   std::variant<Hello, HelloAck, PhasePush, Heartbeat, DoneAggregate, Task, JobResult>;

enum class WireMessageKind
{
   Hello,
   HelloAck,
   PhasePush,
   Heartbeat,
   DoneAggregate,
   Assignment,
   JobResult,
};

[[nodiscard]] inline std::string encode_hello( const Hello& h )
{
   return "W\t" + h.mode + '\t' + std::to_string( h.protocol_version ) + '\t' + h.p2p_host + '\t' + h.p2p_port;
}

[[nodiscard]] inline std::string encode_hello_ack( const HelloAck& ack )
{
   std::string out = "HELLO_ACK\t" + std::to_string( ack.worker_id ) + '\t' + std::to_string( ack.epoch ) + '\t' + ack.phase;
   for ( const auto& p : ack.peers ) {
      out += '\t';
      out += p.host;
      out += ':';
      out += p.port;
   }
   return out;
}

[[nodiscard]] inline std::string encode_phase_push( uint64_t epoch, std::string_view phase )
{
   return "PHASE\t" + std::to_string( epoch ) + '\t' + std::string( phase );
}

[[nodiscard]] inline std::string encode_done_aggregate( uint64_t epoch, size_t partition_id )
{
   return "DONE\tA\t" + std::to_string( epoch ) + '\t' + std::to_string( partition_id );
}

[[nodiscard]] inline std::string encode_heartbeat( int worker_id, uint64_t epoch )
{
   return "HEARTBEAT\t" + std::to_string( worker_id ) + '\t' + std::to_string( epoch );
}

[[nodiscard]] inline std::string encode_assignment( const Task& task )
{
   if ( task.type == TaskType::Aggregate ) {
      return encode_aggregate( task.partition_id, task.num_subpartitions, task.url );
   }
   return encode_merge( task.subpartition );
}

[[nodiscard]] inline std::string encode_job_result( uint64_t count ) { return std::to_string( count ); }

[[nodiscard]] inline Result<Hello> parse_hello( std::string_view line )
{
   std::string_view rest = line;
   if ( proto_detail::next_field( rest ) != "W" ) return Err( Error::protocol( "expected W hello" ) );
   Hello hello;
   if ( rest.empty() ) return hello;
   hello.mode = std::string( proto_detail::next_field( rest ) );
   if ( rest.empty() ) return hello;
   try {
      hello.protocol_version = std::stoi( std::string( proto_detail::next_field( rest ) ) );
   } catch ( ... ) {
      return Err( Error::parse( "HELLO protocol version" ) );
   }
   if ( !rest.empty() ) {
      hello.p2p_host = std::string( proto_detail::next_field( rest ) );
      hello.p2p_port = std::string( rest );
   }
   return hello;
}

[[nodiscard]] inline Result<HelloAck> parse_hello_ack( std::string_view line )
{
   std::string_view rest = line;
   if ( proto_detail::next_field( rest ) != "HELLO_ACK" ) return Err( Error::protocol( "expected HELLO_ACK" ) );
   HelloAck ack;
   auto id = proto_detail::next_field( rest );
   auto epoch_or_phase = proto_detail::next_field( rest );
   if ( id.empty() || epoch_or_phase.empty() ) return Err( Error::protocol( "malformed HELLO_ACK" ) );
   try {
      ack.worker_id = std::stoi( std::string( id ) );
   } catch ( ... ) {
      return Err( Error::parse( "HELLO_ACK worker_id" ) );
   }
   auto phase = proto_detail::next_field( rest );
   if ( phase.empty() ) {
      ack.phase = std::string( epoch_or_phase );
      ack.epoch = 0;
   } else {
      try {
         ack.epoch = static_cast<uint64_t>( std::stoull( std::string( epoch_or_phase ) ) );
      } catch ( ... ) {
         return Err( Error::parse( "HELLO_ACK epoch" ) );
      }
      ack.phase = std::string( phase );
   }
   while ( !rest.empty() ) {
      auto peer = proto_detail::next_field( rest );
      auto colon = peer.find( ':' );
      if ( colon == std::string_view::npos ) return Err( Error::protocol( "malformed peer endpoint" ) );
      ack.peers.push_back( PeerEndpoint { std::string( peer.substr( 0, colon ) ), std::string( peer.substr( colon + 1 ) ) } );
   }
   return ack;
}

[[nodiscard]] inline Result<PhasePush> parse_phase_push( std::string_view line )
{
   std::string_view rest = line;
   if ( proto_detail::next_field( rest ) != "PHASE" ) return Err( Error::protocol( "expected PHASE" ) );
   if ( rest.empty() ) return Err( Error::protocol( "missing phase" ) );
   auto f1 = proto_detail::next_field( rest );
   if ( rest.empty() ) return PhasePush { 0, std::string( f1 ) };
   try {
      const auto epoch = static_cast<uint64_t>( std::stoull( std::string( f1 ) ) );
      return PhasePush { epoch, std::string( rest ) };
   } catch ( ... ) {
      return Err( Error::parse( "PHASE epoch" ) );
   }
}

[[nodiscard]] inline Result<DoneAggregate> parse_done_aggregate( std::string_view line )
{
   std::string_view rest = line;
   if ( proto_detail::next_field( rest ) != "DONE" ) return Err( Error::protocol( "expected DONE" ) );
   if ( proto_detail::next_field( rest ) != "A" ) return Err( Error::protocol( "expected DONE A" ) );
   if ( rest.empty() ) return Err( Error::protocol( "missing DONE fields" ) );
   auto f1 = proto_detail::next_field( rest );
   if ( rest.empty() ) {
      try {
         return DoneAggregate { 0, static_cast<size_t>( std::stoull( std::string( f1 ) ) ) };
      } catch ( ... ) {
         return Err( Error::parse( "DONE partition id" ) );
      }
   }
   try {
      const auto epoch = static_cast<uint64_t>( std::stoull( std::string( f1 ) ) );
      const auto pid = static_cast<size_t>( std::stoull( std::string( rest ) ) );
      return DoneAggregate { epoch, pid };
   } catch ( ... ) {
      return Err( Error::parse( "DONE epoch/pid" ) );
   }
}

[[nodiscard]] inline Result<Heartbeat> parse_heartbeat( std::string_view line )
{
   std::string_view rest = line;
   if ( proto_detail::next_field( rest ) != "HEARTBEAT" ) return Err( Error::protocol( "expected HEARTBEAT" ) );
   auto id = proto_detail::next_field( rest );
   if ( id.empty() ) return Err( Error::protocol( "missing HEARTBEAT worker id" ) );
   Heartbeat heartbeat;
   try {
      heartbeat.worker_id = std::stoi( std::string( id ) );
   } catch ( ... ) {
      return Err( Error::parse( "HEARTBEAT worker id" ) );
   }
   if ( rest.empty() ) {
      heartbeat.epoch = 0;
      return heartbeat;
   }
   try {
      heartbeat.epoch = static_cast<uint64_t>( std::stoull( std::string( rest ) ) );
      return heartbeat;
   } catch ( ... ) {
      return Err( Error::parse( "HEARTBEAT epoch" ) );
   }
}

namespace detail {
[[nodiscard]] inline Result<uint64_t> parse_decimal_u64( std::string_view s )
{
   uint64_t v = 0;
   auto [_, ec] = std::from_chars( s.data(), s.data() + s.size(), v );
   if ( ec != std::errc() ) return Err( Error::parse( "expected decimal job result" ) );
   return v;
}
} // namespace detail

[[nodiscard]] inline WireMessageKind classify_wire_message( std::string_view line )
{
   if ( line.starts_with( "W\t" ) ) return WireMessageKind::Hello;
   if ( line.starts_with( "HELLO_ACK" ) ) return WireMessageKind::HelloAck;
   if ( line.starts_with( "PHASE\t" ) ) return WireMessageKind::PhasePush;
   if ( line.starts_with( "HEARTBEAT\t" ) ) return WireMessageKind::Heartbeat;
   if ( line.starts_with( "DONE\t" ) ) return WireMessageKind::DoneAggregate;
   if ( line.starts_with( "A\t" ) || line.starts_with( "M\t" ) ) return WireMessageKind::Assignment;
   return WireMessageKind::JobResult;
}

[[nodiscard]] inline bool is_coordinator_to_worker_control( std::string_view line )
{
   return line.starts_with( "HELLO_ACK" ) || line.starts_with( "PHASE\t" );
}

[[nodiscard]] inline bool is_control_message( std::string_view line )
{
   return line.starts_with( "HELLO_ACK" ) || line.starts_with( "PHASE\t" ) || line.starts_with( "HEARTBEAT\t" )
          || line.starts_with( "DONE\t" );
}

[[nodiscard]] inline Result<SchedulerWireMessage> parse_wire_message( std::string_view line )
{
   switch ( classify_wire_message( line ) ) {
   case WireMessageKind::Hello: {
      auto hello = parse_hello( line );
      if ( !hello ) return Err( std::move( hello ).error() );
      return SchedulerWireMessage { std::move( *hello ) };
   }
   case WireMessageKind::HelloAck: {
      auto ack = parse_hello_ack( line );
      if ( !ack ) return Err( std::move( ack ).error() );
      return SchedulerWireMessage { std::move( *ack ) };
   }
   case WireMessageKind::PhasePush: {
      auto phase = parse_phase_push( line );
      if ( !phase ) return Err( std::move( phase ).error() );
      return SchedulerWireMessage { std::move( *phase ) };
   }
   case WireMessageKind::Heartbeat: {
      auto hb = parse_heartbeat( line );
      if ( !hb ) return Err( std::move( hb ).error() );
      return SchedulerWireMessage { std::move( *hb ) };
   }
   case WireMessageKind::DoneAggregate: {
      auto done = parse_done_aggregate( line );
      if ( !done ) return Err( std::move( done ).error() );
      return SchedulerWireMessage { std::move( *done ) };
   }
   case WireMessageKind::Assignment: {
      auto task = decode_task( line );
      if ( !task ) return Err( std::move( task ).error() );
      return SchedulerWireMessage { std::move( *task ) };
   }
   case WireMessageKind::JobResult: {
      auto count = detail::parse_decimal_u64( line );
      if ( !count ) return Err( std::move( count ).error() );
      return SchedulerWireMessage { JobResult { *count } };
   }
   }
   return Err( Error::protocol( "unclassified wire message" ) );
}
