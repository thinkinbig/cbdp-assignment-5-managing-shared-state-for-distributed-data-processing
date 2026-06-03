#pragma once

#include <string>

/// Shared-state blob names for the top-25 domain query (see CONTEXT.md).
inline constexpr size_t top_k = 25;

[[nodiscard]] inline std::string aggregated_key( size_t subpartition, size_t partition_id )
{
   return "aggregated." + std::to_string( subpartition ) + "." + std::to_string( partition_id );
}

[[nodiscard]] inline std::string aggregated_prefix( size_t subpartition )
{
   return "aggregated." + std::to_string( subpartition ) + ".";
}

[[nodiscard]] inline std::string top25_key( size_t subpartition )
{
   return "top25." + std::to_string( subpartition );
}
