#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

/// Extract the domain from a URL column value. This is the helper provided by
/// the assignment scaffold (it was commented out in coordinator.cpp). For values
/// without a "://" protocol prefix (malformed/encoded rows) the whole value is
/// returned, which is what the expected `result.txt` reflects.
[[nodiscard]] inline std::string_view getDomain( std::string_view url )
{
   using namespace std::literals;
   auto pos = url.find( "://"sv );
   if ( pos != std::string_view::npos ) {
      auto after_protocol = url.substr( pos + 3 );
      auto end_domain = after_protocol.find( '/' );
      return after_protocol.substr( 0, end_domain );
   }
   return url;
}

/// FNV-1a hash. We use an explicit hash (instead of std::hash) so that the
/// subpartition a domain maps to is identical across every worker process and
/// machine, independent of the standard-library implementation.
[[nodiscard]] inline uint64_t fnv1a( std::string_view data ) noexcept
{
   uint64_t h = 1469598103934665603ull; // offset basis
   for ( char c : data ) {
      h ^= static_cast<unsigned char>( c );
      h *= 1099511628211ull; // FNV prime
   }
   return h;
}

/// Map a domain to one of \p num_subpartitions buckets. Every occurrence of a
/// given domain (across all input partitions) lands in the same bucket, so the
/// merge phase can reduce each bucket independently.
[[nodiscard]] inline size_t subpartition_of( std::string_view domain, size_t num_subpartitions ) noexcept
{
   return static_cast<size_t>( fnv1a( domain ) % num_subpartitions );
}
