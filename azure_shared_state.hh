#pragma once

#include "AzureBlobClient.h"
#include "shared_state_base.hh"

#include <string>

/// Shared state backed by Azure Blob storage. Every key is one block blob in a
/// single container; `list(prefix)` filters the container's blob names. This is
/// the cross-machine backend used in the Azure deployment (Section 1).
class AzureBlobSharedState : public SharedStateBase<AzureBlobSharedState>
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
   [[nodiscard]] Result<> reset();

   [[nodiscard]] Result<> put( const std::string& key, std::string_view data );
   [[nodiscard]] Result<std::string> get( const std::string& key );
   [[nodiscard]] Result<std::vector<std::string>> list( const std::string& prefix );
   [[nodiscard]] Result<> put_if_absent( const std::string& key, std::string_view data );
   [[nodiscard]] Result<> put_if_match( const std::string& key, std::string_view data, std::string_view etag );
   [[nodiscard]] Result<BlobWithEtag> get_with_etag( const std::string& key );
   [[nodiscard]] Result<> remove( const std::string& key );

   [[nodiscard]] Result<> warmup();
};
