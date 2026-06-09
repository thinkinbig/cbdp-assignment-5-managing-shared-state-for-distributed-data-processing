#pragma once

#include "result.hh"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <type_traits>
#include <unistd.h>
#include <vector>

struct BlobWithEtag
{
   std::string data;
   std::string etag;
};

/// CRTP base: injects per-operation timing + stats into each backend.
/// The destructor dumps stats to stderr when CBDP_STATS is set.
/// No virtual functions; dispatch is fully static through the derived type.
/// Stats are fire-and-forget diagnostics: two independent counters updated with
/// relaxed atomics, so the hot path stays lock-free (no mutex contention when
/// several threads PUT concurrently). The only reader is this destructor, run
/// single-threaded at shutdown.
template<typename Derived>
class SharedStateBase
{
public:
   ~SharedStateBase()
   {
      const char* on = std::getenv( "CBDP_STATS" );
      if ( !on || !*on ) return;
      const auto line = [pid = getpid()]( const char* name, const OpStats& st ) {
         const uint64_t count = st.count.load( std::memory_order_relaxed );
         if ( count == 0 ) return;
         const double total_s = static_cast<double>( st.total_ns.load( std::memory_order_relaxed ) ) / 1e9;
         std::fprintf( stderr, "[stats pid=%d] %-5s %6llu ops  %8.3f s total  %7.2f ms/op\n", pid, name,
                       static_cast<unsigned long long>( count ), total_s,
                       1000.0 * total_s / static_cast<double>( count ) );
      };
      line( "reset", reset_stats_ );
      line( "put", put_stats_ );
      line( "get", get_stats_ );
      line( "list", list_stats_ );
   }

   [[nodiscard]] Result<> warmup() { return {}; }

protected:
   struct OpStats
   {
      std::atomic<uint64_t> count { 0 };
      std::atomic<uint64_t> total_ns { 0 }; // integer ns avoids needing atomic<double>
   };
   OpStats reset_stats_, put_stats_, get_stats_, list_stats_;

   template<typename F>
   auto time_op( OpStats& stats, F&& fn ) -> Result<std::invoke_result_t<F>>
   {
      const auto t0 = std::chrono::steady_clock::now();
      auto r = try_io( std::forward<F>( fn ) );
      const auto dt_ns = std::chrono::duration_cast<std::chrono::nanoseconds>( std::chrono::steady_clock::now() - t0 ).count();
      stats.count.fetch_add( 1, std::memory_order_relaxed );
      stats.total_ns.fetch_add( static_cast<uint64_t>( dt_ns ), std::memory_order_relaxed );
      return r;
   }
};

/// Concept that any SharedState backend must satisfy.
/// Enforced at all template call-sites; no runtime vtable needed.
template<typename T>
concept SharedStateLike = requires( T& s, const std::string& key, std::string_view data, std::string_view etag ) {
   { s.reset() } -> std::same_as<Result<>>;
   { s.put( key, data ) } -> std::same_as<Result<>>;
   { s.get( key ) } -> std::same_as<Result<std::string>>;
   { s.list( key ) } -> std::same_as<Result<std::vector<std::string>>>;
   { s.put_if_absent( key, data ) } -> std::same_as<Result<>>;
   { s.put_if_match( key, data, etag ) } -> std::same_as<Result<>>;
   { s.get_with_etag( key ) } -> std::same_as<Result<BlobWithEtag>>;
   { s.remove( key ) } -> std::same_as<Result<>>;
};
