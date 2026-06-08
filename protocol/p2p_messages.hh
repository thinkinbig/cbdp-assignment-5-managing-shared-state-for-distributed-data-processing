#pragma once

#include "protocol/task.hh"

#include <optional>
#include <string>
#include <string_view>

inline constexpr std::string_view steal_request_payload = "STEAL_REQ";
inline constexpr std::string_view steal_empty_payload = "STEAL_EMPTY";

[[nodiscard]] inline std::string encode_steal_ok( const Task& task )
{
   std::string out = "STEAL_OK\t";
   if ( task.type == TaskType::Aggregate )
      out += encode_aggregate( task.partition_id, task.num_subpartitions, task.url );
   else
      out += encode_merge( task.subpartition );
   return out;
}

[[nodiscard]] inline std::optional<Task> parse_steal_response( std::string_view msg )
{
   if ( msg == steal_empty_payload ) return std::nullopt;
   constexpr std::string_view ok_prefix = "STEAL_OK\t";
   if ( !msg.starts_with( ok_prefix ) ) return std::nullopt;
   auto task = decode_task( msg.substr( ok_prefix.size() ) );
   if ( !task ) return std::nullopt;
   return *task;
}
