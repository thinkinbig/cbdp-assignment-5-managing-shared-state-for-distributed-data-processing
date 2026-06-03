#pragma once

#include "state_keys.hh"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <iostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

/// Parse **Domain Count Blob** lines (`domain\tcount\n`) into \p into (accumulating).
/// \p into may use owning or borrowing keys depending on the map type.
template <typename Map>
void parse_counts( std::string_view blob, Map& into )
{
   while ( !blob.empty() ) {
      const auto nl = blob.find( '\n' );
      const std::string_view line = ( nl == std::string_view::npos ) ? blob : blob.substr( 0, nl );
      blob.remove_prefix( line.size() + ( nl == std::string_view::npos ? 0 : 1 ) );
      if ( line.empty() ) continue;
      const auto tab = line.find( '\t' );
      if ( tab == std::string_view::npos ) continue;
      const auto domain = line.substr( 0, tab );
      const auto digits = line.substr( tab + 1 );
      uint64_t count = 0;
      std::from_chars( digits.data(), digits.data() + digits.size(), count );
      into[typename Map::key_type( domain )] += count;
   }
}

/// Top-K domains by count (desc), ties broken by domain (asc) for determinism.
template <typename Map>
[[nodiscard]] auto top_by_count( const Map& counts, size_t k )
{
   std::vector<std::pair<typename Map::key_type, uint64_t>> v( counts.begin(), counts.end() );
   const auto cmp = []( const auto& a, const auto& b ) {
      if ( a.second != b.second ) return a.second > b.second;
      return a.first < b.first;
   };
   if ( v.size() > k ) {
      std::partial_sort( v.begin(), v.begin() + static_cast<std::ptrdiff_t>( k ), v.end(), cmp );
      v.resize( k );
   } else {
      std::sort( v.begin(), v.end(), cmp );
   }
   return v;
}

/// Serialize domain/count pairs as a **Domain Count Blob**.
template <typename PairRange>
[[nodiscard]] std::string format_domain_count_blob( const PairRange& pairs )
{
   std::string out;
   for ( const auto& [domain, count] : pairs ) {
      out.append( domain );
      out += '\t';
      out += std::to_string( count );
      out += '\n';
   }
   return out;
}

/// Merge several **Domain Count Blobs** and return the top \p k entries (owning keys).
[[nodiscard]] inline std::vector<std::pair<std::string, uint64_t>>
merge_and_top_k( const std::vector<std::string>& blobs, size_t k )
{
   std::unordered_map<std::string, uint64_t> merged;
   for ( const auto& blob : blobs ) parse_counts( blob, merged );
   auto top = top_by_count( merged, k );
   std::vector<std::pair<std::string, uint64_t>> out;
   out.reserve( top.size() );
   for ( auto& [domain, count] : top ) {
      out.emplace_back( std::string( domain ), count );
   }
   return out;
}

/// Print final query output: `domain count` lines (space-separated).
template <typename PairRange>
void print_top_k_stdout( const PairRange& pairs )
{
   for ( const auto& [domain, count] : pairs ) {
      std::cout << domain << ' ' << count << '\n';
   }
}
