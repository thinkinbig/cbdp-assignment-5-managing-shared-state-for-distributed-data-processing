#pragma once

#include "result.hh"

#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

/// Blob payload plus opaque etag for compare-and-swap updates.
struct BlobWithEtag
{
   std::string data;
   std::string etag;
};

/// Abstraction over the shared state used to exchange intermediate aggregates
/// between the two worker phases. Keys are flat names (e.g. `aggregated.3.7`).
///
/// Errors travel through the project-wide `Result<>` channel (see `result.hh`),
/// not exceptions, so callers handle storage failures the same way they handle
/// socket failures. The local-file backend below is used for single-machine
/// multi-process runs; an Azure-blob backed implementation can be added later
/// (Section 1) without touching the coordinator/worker logic.
class SharedState
{
public:
   /// On destruction, dump per-operation stats to stderr if `CBDP_STATS` is set
   /// (one line per op kind: count, total seconds, mean ms). Off by default so
   /// normal runs and unit tests stay quiet.
   virtual ~SharedState();

   /// Prepare a fresh, empty state for a new run (coordinator calls this once
   /// before dispatching work). Idempotent for workers' purposes.
   [[nodiscard]] virtual Result<> reset() = 0;

   /// Overwrite the blob at \p key with \p data (created if absent).
   [[nodiscard]] virtual Result<> put( const std::string& key, std::string_view data ) = 0;

   /// Read the whole blob at \p key. `Io` error if it does not exist.
   [[nodiscard]] virtual Result<std::string> get( const std::string& key ) = 0;

   /// List all keys that start with \p prefix.
   [[nodiscard]] virtual Result<std::vector<std::string>> list( const std::string& prefix ) = 0;

   /// Create \p key only if absent. `Conflict` if the key already exists.
   [[nodiscard]] virtual Result<> put_if_absent( const std::string& key, std::string_view data ) = 0;

   /// Overwrite \p key only if its current etag matches \p etag. `Conflict` on mismatch.
   [[nodiscard]] virtual Result<> put_if_match( const std::string& key, std::string_view data, std::string_view etag ) = 0;

   /// Read blob and etag. `Io` if missing.
   [[nodiscard]] virtual Result<BlobWithEtag> get_with_etag( const std::string& key ) = 0;

   /// Delete \p key if present. No error if already absent.
   [[nodiscard]] virtual Result<> remove( const std::string& key ) = 0;

   /// Establish backend connections (TLS handshake, auth, client thread pool)
   /// before the first real op, so the first put/get on a worker does not pay
   /// that one-time warm-up on the critical path (measured ~0.6-1.0 s on the
   /// first Azure blob op per worker vs ~20 ms after). Deliberately not folded
   /// into op-stats. No-op for backends with no connection setup (local files).
   [[nodiscard]] virtual Result<> warmup() { return {}; }

protected:
   /// Per-op-kind tally: how many calls and how long they took in aggregate.
   struct OpStats
   {
      uint64_t count = 0;
      double total_s = 0.0;
   };
   OpStats reset_stats_, put_stats_, get_stats_, list_stats_;

   /// Time `fn` (run via try_io) and fold the elapsed wall-clock into \p stats.
   /// Backends call this instead of try_io directly, so both share one
   /// instrumentation path and the numbers are comparable across backends.
   /// `put`/`get` are now issued concurrently (see parallel.hh), so the tally
   /// update is guarded; the lock covers only the counter bump, not the I/O.
   template <typename F>
   auto time_op( OpStats& stats, F&& fn ) -> Result<std::invoke_result_t<F>>
   {
      const auto t0 = std::chrono::steady_clock::now();
      auto r = try_io( std::forward<F>( fn ) );
      const std::chrono::duration<double> dt = std::chrono::steady_clock::now() - t0;
      const std::lock_guard<std::mutex> lock( stats_mutex_ );
      ++stats.count;
      stats.total_s += dt.count();
      return r;
   }

private:
   std::mutex stats_mutex_;
};

/// Shared state backed by files inside a single directory. Each key is one file
/// named exactly after the key (keys only ever contain `[a-z0-9.]`).
class LocalFileSharedState : public SharedState
{
   std::string dir_;

public:
   explicit LocalFileSharedState( std::string dir );

   /// Create the directory if missing and remove any stale intermediate files
   /// from a previous run (mirrors recreating a fresh Azure container).
   [[nodiscard]] Result<> reset() override;

   [[nodiscard]] Result<> put( const std::string& key, std::string_view data ) override;
   [[nodiscard]] Result<std::string> get( const std::string& key ) override;
   [[nodiscard]] Result<std::vector<std::string>> list( const std::string& prefix ) override;
   [[nodiscard]] Result<> put_if_absent( const std::string& key, std::string_view data ) override;
   [[nodiscard]] Result<> put_if_match( const std::string& key, std::string_view data, std::string_view etag ) override;
   [[nodiscard]] Result<BlobWithEtag> get_with_etag( const std::string& key ) override;
   [[nodiscard]] Result<> remove( const std::string& key ) override;

private:
   [[nodiscard]] static std::string compute_etag( std::string_view data );
   [[nodiscard]] static std::string etag_path( const std::string& key );
};

/// Resolve the shared-state directory used by coordinator and workers from the
/// `CBDP_SHARED_DIR` environment variable (default: `./shared_state`). Both
/// processes must agree, which on a single machine they do via this default.
[[nodiscard]] std::string shared_state_dir();

/// Build the shared-state backend for this process. If `CBDP_AZURE_ACCOUNT` and
/// `CBDP_AZURE_TOKEN` are set, returns an Azure-blob backend (container from
/// `CBDP_AZURE_CONTAINER`, default `cbdp-assignment-5`); otherwise the local-file
/// backend. Coordinator and workers must agree, which they do via the same env.
[[nodiscard]] std::unique_ptr<SharedState> make_shared_state();
