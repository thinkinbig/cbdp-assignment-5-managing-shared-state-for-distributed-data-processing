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

   // reset/put/get/list/get_with_etag/remove are inherited from SharedStateBase,
   // which times them and dispatches into the *_impl cores below. The two CAS
   // methods stay hand-written: their conflict path must bypass time_op/try_io.
   [[nodiscard]] Result<> put_if_absent( const std::string& key, std::string_view data );
   [[nodiscard]] Result<> put_if_match( const std::string& key, std::string_view data, std::string_view etag );

private:
   // CRTP cores: throwing, untimed. The base's friend access lets it call these.
   friend class SharedStateBase<AzureBlobSharedState>;
   void reset_impl();
   void put_impl( const std::string& key, std::string_view data );
   std::string get_impl( const std::string& key );
   std::vector<std::string> list_impl( const std::string& prefix );
   BlobWithEtag get_with_etag_impl( const std::string& key );
   void remove_impl( const std::string& key );
   [[nodiscard]] Result<> warmup_impl();
};
