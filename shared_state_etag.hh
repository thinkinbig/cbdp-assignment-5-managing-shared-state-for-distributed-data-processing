#pragma once

#include <cstdint>
#include <string>
#include <string_view>

/// FNV-1a content hash used as an opaque etag for compare-and-swap updates.
/// Shared by every `SharedState` backend so local-file and Azure blobs agree.
[[nodiscard]] inline std::string shared_state_compute_etag( std::string_view data )
{
   uint64_t hash = 14695981039346656037ULL;
   for ( char ch : data ) {
      const unsigned char c = static_cast<unsigned char>( ch );
      hash ^= c;
      hash *= 1099511628211ULL;
   }
   return std::to_string( hash );
}

[[nodiscard]] inline std::string shared_state_etag_sidecar_key( const std::string& key ) { return key + ".etag"; }
