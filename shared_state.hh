#pragma once

#include "result.hh"

#include <memory>
#include <string>
#include <string_view>
#include <vector>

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
   virtual ~SharedState() = default;

   /// Prepare a fresh, empty state for a new run (coordinator calls this once
   /// before dispatching work). Idempotent for workers' purposes.
   [[nodiscard]] virtual Result<> reset() = 0;

   /// Overwrite the blob at \p key with \p data (created if absent).
   [[nodiscard]] virtual Result<> put( const std::string& key, std::string_view data ) = 0;

   /// Read the whole blob at \p key. `Io` error if it does not exist.
   [[nodiscard]] virtual Result<std::string> get( const std::string& key ) = 0;

   /// List all keys that start with \p prefix.
   [[nodiscard]] virtual Result<std::vector<std::string>> list( const std::string& prefix ) = 0;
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
