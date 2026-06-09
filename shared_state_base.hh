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

/// A plain blob/KV store: read, write, list, delete. No concurrency guarantees.
/// This is all the data plane (query phases, aggregation) ever needs.
/// Enforced at all template call-sites; no runtime vtable needed.
template<typename T>
concept SharedStateLike = requires( T& s, const std::string& key, std::string_view data ) {
   { s.reset() } -> std::same_as<Result<>>;
   { s.put( key, data ) } -> std::same_as<Result<>>;
   { s.get( key ) } -> std::same_as<Result<std::string>>;
   { s.list( key ) } -> std::same_as<Result<std::vector<std::string>>>;
   { s.remove( key ) } -> std::same_as<Result<>>;
};

/// Refines SharedStateLike with optimistic-concurrency primitives: etag reads
/// plus atomic compare-and-set. Only the coordination plane (claims, leases,
/// hybrid bootstrap) needs these; the data plane is constrained on the base.
template<typename T>
concept AtomicSharedStateLike = SharedStateLike<T>
   && requires( T& s, const std::string& key, std::string_view data, std::string_view etag ) {
   { s.get_with_etag( key ) } -> std::same_as<Result<BlobWithEtag>>;
   { s.put_if_absent( key, data ) } -> std::same_as<Result<>>;
   { s.put_if_match( key, data, etag ) } -> std::same_as<Result<>>;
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

      static_assert( SharedStateLike<Derived>, "backend must satisfy SharedStateLike" );
   }

   /// CRTP entry point: statically dispatches to the derived warmup_impl(),
   /// falling back to the no-op default below. Keeping the single public
   /// warmup() here means a backend can no longer silently *shadow* it — even a
   /// call through SharedStateBase& reaches the derived implementation.
   [[nodiscard]] Result<> warmup() { return self().warmup_impl(); }

   /// Timed public surface: the base owns timing + Result-wrapping, the derived
   /// supplies the throwing core as *_impl. try_io (inside time_op) converts a
   /// thrown exception into Err, so each *_impl just returns its value or throws.
   /// These dispatchers are instantiated only for a backend that actually relies
   /// on them — a backend defining its own put()/get()/... simply hides them.
   /// Note the irregular billing: remove bills to put_stats_, get_with_etag to
   /// get_stats_ — the wrapper is not as uniform as it looks.
   [[nodiscard]] Result<> reset() { return time_op( reset_stats_, [&] { return self().reset_impl(); } ); }
   [[nodiscard]] Result<> put( const std::string& key, std::string_view data )
   {
      return time_op( put_stats_, [&] { return self().put_impl( key, data ); } );
   }
   [[nodiscard]] Result<std::string> get( const std::string& key )
   {
      return time_op( get_stats_, [&] { return self().get_impl( key ); } );
   }
   [[nodiscard]] Result<std::vector<std::string>> list( const std::string& prefix )
   {
      return time_op( list_stats_, [&] { return self().list_impl( prefix ); } );
   }
   [[nodiscard]] Result<BlobWithEtag> get_with_etag( const std::string& key )
   {
      return time_op( get_stats_, [&] { return self().get_with_etag_impl( key ); } );
   }
   [[nodiscard]] Result<> remove( const std::string& key )
   {
      return time_op( put_stats_, [&] { return self().remove_impl( key ); } );
   }

protected:
   Derived& self() { return static_cast<Derived&>( *this ); }

   /// Default: nothing to warm up. A backend overrides by defining its own
   /// warmup_impl() and befriending this base so the dispatch above can reach it.
   [[nodiscard]] Result<> warmup_impl() { return {}; }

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
