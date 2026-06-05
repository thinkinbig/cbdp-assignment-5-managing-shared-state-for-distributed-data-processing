#pragma once

#include "AzureBlobClient.h"
#include "shared_state.hh"

#include <string>

/// Shared state backed by Azure Blob storage. Every key is one block blob in a
/// single container; `list(prefix)` filters the container's blob names. This is
/// the cross-machine backend used in the Azure deployment (Section 1).
class AzureBlobSharedState : public SharedState
{
   AzureBlobClient client_;
   std::string container_;

public:
   /// \p accountName / \p accessToken authenticate to the storage account;
   /// \p container is the single container that holds all intermediate blobs.
   /// The constructor only selects the container (no network); the coordinator
   /// creates it via reset(), workers just use it.
   AzureBlobSharedState( const std::string& accountName, const std::string& accessToken, std::string container );

   /// Create the container if needed and remove any blobs left from a prior run.
   [[nodiscard]] Result<> reset() override;

   [[nodiscard]] Result<> put( const std::string& key, std::string_view data ) override;
   [[nodiscard]] Result<std::string> get( const std::string& key ) override;
   [[nodiscard]] Result<std::vector<std::string>> list( const std::string& prefix ) override;
   [[nodiscard]] Result<> put_if_absent( const std::string& key, std::string_view data ) override;
   [[nodiscard]] Result<> put_if_match( const std::string& key, std::string_view data, std::string_view etag ) override;
   [[nodiscard]] Result<BlobWithEtag> get_with_etag( const std::string& key ) override;
   [[nodiscard]] Result<> remove( const std::string& key ) override;

   /// Prime the TLS session + auth + client thread pool with one throwaway list,
   /// so the first real put/get does not pay the cold-start latency.
   [[nodiscard]] Result<> warmup() override;

private:
   [[nodiscard]] static std::string compute_etag( std::string_view data );
   [[nodiscard]] static std::string etag_key( const std::string& key );
};
