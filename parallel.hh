#pragma once

#include "result.hh"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <exception>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

/// Fan-out width for shared-state blob operations. The Azure run is dominated
/// by thousands of tiny, latency-bound blob round-trips issued serially; the
/// fix is to overlap independent ones. Defaults to 16 (matching the blob
/// client's internal thread pool); override with `CBDP_PARALLELISM` for tuning.
[[nodiscard]] inline size_t blob_parallelism()
{
   if ( const char* s = std::getenv( "CBDP_PARALLELISM" ); s && *s ) {
      if ( const long v = std::strtol( s, nullptr, 10 ); v > 0 ) return static_cast<size_t>( v );
   }
   return 16;
}

/// Run `fn(i)` for every `i` in `[0, n)` across up to `max_workers` threads,
/// pulling indices off a shared atomic counter. `fn` returns `Result<>`; the
/// first failure (an `Err` return, or a thrown `std::exception` converted to an
/// Io error) is returned and stops further dispatch. Tasks must be independent
/// — callers write to disjoint slots and do their own merging afterwards.
template <typename F>
[[nodiscard]] Result<> parallel_for( size_t n, size_t max_workers, F&& fn )
{
   if ( n == 0 ) return {};
   const size_t workers = std::min( n, std::max<size_t>( size_t { 1 }, max_workers ) );
   if ( workers == 1 ) {
      for ( size_t i = 0; i < n; ++i )
         if ( auto r = fn( i ); !r ) return Err( std::move( r ).error() );
      return {};
   }

   std::atomic<size_t> next { 0 };
   std::mutex err_mutex;
   std::optional<Error> first_err;

   auto run = [&] {
      for ( size_t i = next.fetch_add( 1, std::memory_order_relaxed ); i < n;
            i = next.fetch_add( 1, std::memory_order_relaxed ) ) {
         {
            std::lock_guard<std::mutex> lock( err_mutex );
            if ( first_err ) return;
         }
         Result<> r;
         try {
            r = fn( i );
         } catch ( const std::exception& e ) {
            r = Err( Error::io( e.what() ) );
         }
         if ( !r ) {
            std::lock_guard<std::mutex> lock( err_mutex );
            if ( !first_err ) first_err = std::move( r ).error();
            return;
         }
      }
   };

   std::vector<std::thread> pool;
   pool.reserve( workers );
   for ( size_t w = 0; w < workers; ++w ) pool.emplace_back( run );
   for ( auto& t : pool ) t.join();

   if ( first_err ) return Err( std::move( *first_err ) );
   return {};
}
