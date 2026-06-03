#pragma once

#include "result.hh"

#include <charconv>
#include <string>
#include <string_view>

/// The two kinds of work a worker can be asked to do. A5 multiplexes both kinds
/// of assignment on the same coordinator->worker connection, so — unlike A4 —
/// the payload now carries an explicit task-type tag as its first field.
enum class TaskType
{
   Aggregate,
   Merge
};

/// Coordinator->worker assignment, encoded as a single tab-separated line.
///   Aggregate: "A\t<partition_id>\t<num_subpartitions>\t<url>"
///   Merge:     "M\t<subpartition>"
struct Task
{
   TaskType type;
   size_t partition_id = 0;       // Aggregate: which input partition
   size_t num_subpartitions = 0;  // Aggregate: how many buckets to split into
   size_t subpartition = 0;       // Merge: which bucket to reduce
   std::string url;               // Aggregate: where to download the partition
};

[[nodiscard]] inline std::string encode_aggregate( size_t partition_id, size_t num_subpartitions, std::string_view url )
{
   std::string out = "A\t";
   out += std::to_string( partition_id );
   out += '\t';
   out += std::to_string( num_subpartitions );
   out += '\t';
   out.append( url );
   return out;
}

[[nodiscard]] inline std::string encode_merge( size_t subpartition )
{
   return "M\t" + std::to_string( subpartition );
}

namespace detail {
[[nodiscard]] inline Result<size_t> parse_size( std::string_view s )
{
   size_t v = 0;
   auto [_, ec] = std::from_chars( s.data(), s.data() + s.size(), v );
   if ( ec != std::errc() ) return Err( Error::parse( "expected unsigned integer field" ) );
   return v;
}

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
} // namespace detail

/// Parse an assignment line into a Task.
[[nodiscard]] inline Result<Task> decode_task( std::string_view line )
{
   std::string_view rest = line;
   const auto tag = detail::next_field( rest );
   Task task;
   if ( tag == "A" ) {
      task.type = TaskType::Aggregate;
      auto part = detail::parse_size( detail::next_field( rest ) );
      if ( !part ) return Err( std::move( part ).error() );
      auto nsub = detail::parse_size( detail::next_field( rest ) );
      if ( !nsub ) return Err( std::move( nsub ).error() );
      task.partition_id = *part;
      task.num_subpartitions = *nsub;
      task.url = std::string( rest ); // remainder is the URL (may contain no tabs)
      return task;
   }
   if ( tag == "M" ) {
      task.type = TaskType::Merge;
      auto sub = detail::parse_size( detail::next_field( rest ) );
      if ( !sub ) return Err( std::move( sub ).error() );
      task.subpartition = *sub;
      return task;
   }
   return Err( Error::protocol( "unknown task tag" ) );
}
