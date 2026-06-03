#pragma once

#include "file_descriptor.hh"
#include "result.hh"

#include <arpa/inet.h>

#include <cstring>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

/// Upper bound on a single frame's payload (assignment URL or result digits).
/// Keeps decode bounded when fed hostile lengths.
inline constexpr uint32_t max_frame_payload_bytes = 64u * 1024u * 1024u;

/// Wire format: **big-endian uint32 length N**, followed by **N bytes** of payload.
/// No separate message-type byte: coordinator→worker payloads are always assignments,
/// worker→coordinator payloads are always decimal ASCII counts (same layered convention).
///
/// Returns `Result<void>`: `Protocol` for oversized payload (caller-side bug),
/// `Io` if the underlying `fd.write` throws.
[[nodiscard]] inline Result<> write_length_prefixed( FileDescriptor& fd, std::string_view payload )
{
   if ( payload.size() > max_frame_payload_bytes ) {
      return Err( Error::protocol( "length-prefixed payload exceeds maximum" ) );
   }
   const auto len = static_cast<uint32_t>( payload.size() );
   const uint32_t netlen = htonl( len );
   unsigned char lenbytes[4];
   std::memcpy( lenbytes, &netlen, sizeof( netlen ) );

   const std::vector<std::string_view> parts {
      { reinterpret_cast<const char*>( lenbytes ), sizeof( lenbytes ) },
      payload };

   auto r = fd.write( parts );
   if ( !r ) return Err( std::move( r ).error() );
   return {};
}

/// Incrementally decode length-prefixed frames from a TCP byte stream (handles partial reads).
class LengthPrefixDecoder {
   std::string buf_;

public:
   void append( std::string_view chunk ) { buf_.append( chunk.data(), chunk.size() ); }

   /// `Result<optional<string>>`:
   ///   * `value() == nullopt`: no complete frame buffered yet, keep reading.
   ///   * `value() == string`:  one frame consumed from the buffer.
   ///   * error: peer advertised an oversized frame (`Protocol`).
   [[nodiscard]] Result<std::optional<std::string>> pop_ready_message()
   {
      while ( buf_.size() >= 4 ) {
         uint32_t netlen;
         std::memcpy( &netlen, buf_.data(), sizeof( netlen ) );
         const uint32_t len = ntohl( netlen );
         if ( len > max_frame_payload_bytes ) {
            return Err( Error::protocol( "peer advertised oversized frame length" ) );
         }
         const auto total = static_cast<size_t>( len ) + 4;
         if ( buf_.size() < total ) {
            return std::optional<std::string> {};
         }
         std::string msg = buf_.substr( 4, len );
         buf_.erase( 0, total );
         return std::optional<std::string> { std::move( msg ) };
      }
      return std::optional<std::string> {};
   }

   [[nodiscard]] bool has_pending_bytes() const noexcept { return !buf_.empty(); }
};
