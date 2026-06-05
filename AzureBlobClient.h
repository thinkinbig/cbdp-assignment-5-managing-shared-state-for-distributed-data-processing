#ifndef CBDP_AZUREBLOBCLIENT_H
#define CBDP_AZUREBLOBCLIENT_H

#include "blob/blob_client.h"
#include "get_blob_property_request_base.h"
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

/// A simplified wrapper around the Azure storage API
class AzureBlobClient {
   /// The blob client
   azure::storage_lite::blob_client client;
   /// The name of the current container. We create a single global container for this assignment
   std::string containerName;
   /// Storage account name and AAD bearer token, kept for the raw-REST conditional
   /// writes below (the SDK's upload path cannot send If-Match / If-None-Match).
   std::string accountName;
   std::string accessToken;

   /// Create the blob_client with the given credentials
   static azure::storage_lite::blob_client createClient(const std::string& accountName, const std::string& accessToken);

   /// Full blob URL (`https://<account>.blob.core.windows.net/<container>/<blob>`).
   std::string blobUrl(const std::string& blobName) const;

   /// Issue a PUT Blob carrying one access-condition header (e.g. `If-None-Match: *`)
   /// with the bearer token; returns the HTTP status code. Throws on transport error.
   long restPutBlob(const std::string& blobName, std::string_view data, const std::string& conditionHeader);

   public:
   /// Constructor
   /// @accountName: The account name. You should be able to see the account details via:
   ///               az storage account list
   /// @accessToken: An access token for azure. Get an access token via:
   ///               az account get-access-token --resource https://storage.azure.com/ -o tsv --query accessToken
   AzureBlobClient(const std::string& accountName, const std::string& accessToken);
   AzureBlobClient(const AzureBlobClient&) = delete;
   AzureBlobClient& operator=(const AzureBlobClient&) = delete;

   /// Create a container that stores all blobs
   void createContainer(std::string containerName);

   /// Create the container if it does not already exist (idempotent), and select
   /// it for subsequent operations.
   void ensureContainer(std::string containerName);

   /// Select an existing container for subsequent operations without creating it
   /// (no network call). Used by workers, since the coordinator creates it.
   void useContainer(std::string name) { containerName = std::move(name); }

   /// Delete the container that stored all blobs
   void deleteContainer();

   /// Delete a single blob from the current container
   void deleteBlob(const std::string& blobName);

   /// Write a string stream to a blob
   void uploadStringStream(const std::string& blobName, std::stringstream& stream);

   /// Read a string stream from a blob
   std::stringstream downloadStringStream(const std::string& blobName);

   /// List all blobs in the container
   std::vector<std::string> listBlobs();

   /// Return true if \p blobName exists in the current container.
   bool blobExists(const std::string& blobName);

   /// Lightweight existence/properties probe (HEAD semantics). Empty optional if absent.
   [[nodiscard]] std::optional<azure::storage_lite::blob_property> getBlobProperties(const std::string& blobName);

   /// Outcome of a conditional write: the precondition held and the write applied,
   /// or it failed (a racing writer won, or the etag moved on).
   enum class CondWrite { Applied, PreconditionFailed };

   /// Atomic create-if-absent via REST `If-None-Match: *`. This is the primitive
   /// the hybrid scheduler's partition claim relies on; unlike an exists()-then-put
   /// it is a single round trip that the storage service serializes, so two racing
   /// workers can never both win the claim.
   CondWrite putBlobIfAbsent(const std::string& blobName, std::string_view data);

   /// Atomic compare-and-set via REST `If-Match: <etag>` against the blob's native
   /// ETag. Used to renew/hand off a lease without stomping a new owner.
   CondWrite putBlobIfMatch(const std::string& blobName, std::string_view data, const std::string& etag);

   /// GET the blob body together with its native ETag. Empty optional if absent (404).
   [[nodiscard]] std::optional<std::pair<std::string, std::string>> getBlobWithEtag(const std::string& blobName);
};

#endif
