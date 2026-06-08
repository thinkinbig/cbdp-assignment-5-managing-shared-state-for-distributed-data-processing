#pragma once

#include <string_view>

namespace proto_detail {
/// Split off the next tab-delimited field, advancing \p rest past it.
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
} // namespace proto_detail
