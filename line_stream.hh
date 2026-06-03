#pragma once

#include "result.hh"

#include <functional>
#include <string>
#include <string_view>

/// Reassemble newline-delimited lines from arbitrary chunk boundaries.
/// \p read_chunks is invoked with a callback that receives each raw chunk; it
/// may throw (e.g. libcurl) and errors are mapped through `try_io`.
/// No virtual dispatch — inlined at each call site.
template <typename ChunkReader, typename LineFn>
[[nodiscard]] Result<> for_each_line_from_chunks( ChunkReader&& read_chunks, LineFn&& on_line )
{
   std::string carry;
   auto r = try_io( [&] {
      read_chunks( [&]( std::string_view chunk ) {
         if ( !carry.empty() ) {
            const auto nl = chunk.find( '\n' );
            if ( nl == std::string_view::npos ) {
               carry.append( chunk );
               return;
            }
            carry.append( chunk.substr( 0, nl ) );
            on_line( carry );
            carry.clear();
            chunk.remove_prefix( nl + 1 );
         }
         while ( true ) {
            const auto nl = chunk.find( '\n' );
            if ( nl == std::string_view::npos ) {
               carry.assign( chunk );
               break;
            }
            on_line( chunk.substr( 0, nl ) );
            chunk.remove_prefix( nl + 1 );
         }
      } );
   } );
   if ( !r ) return Err( std::move( r ).error() );
   if ( !carry.empty() ) on_line( carry );
   return {};
}
