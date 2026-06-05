#include "AzureBlobClient.h"

#include "parallel.hh"

#include <curl/curl.h>

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <ctime>
#include <stdexcept>

namespace {

/// RFC 1123 GMT timestamp for the `x-ms-date` header, formatted without relying
/// on the process locale (strftime's %a/%b would localize the names).
std::string httpDateNowGmt()
{
   static const char* const wday[] = {"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"};
   static const char* const mon[] = {"Jan", "Feb", "Mar", "Apr", "May", "Jun",
                                     "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};
   const std::time_t now = std::time(nullptr);
   std::tm tm {};
   gmtime_r(&now, &tm);
   char buf[40];
   std::snprintf(buf, sizeof(buf), "%s, %02d %s %04d %02d:%02d:%02d GMT", wday[tm.tm_wday], tm.tm_mday,
                 mon[tm.tm_mon], tm.tm_year + 1900, tm.tm_hour, tm.tm_min, tm.tm_sec);
   return buf;
}

size_t appendToString(char* ptr, size_t size, size_t nmemb, void* userdata)
{
   const size_t len = size * nmemb;
   static_cast<std::string*>(userdata)->append(ptr, len);
   return len;
}

/// Capture the response `ETag` header (value kept verbatim, including the quotes
/// Azure wraps it in, so it round-trips back into a later `If-Match`).
size_t captureEtagHeader(char* buffer, size_t size, size_t nitems, void* userdata)
{
   const size_t len = size * nitems;
   std::string_view line(buffer, len);
   constexpr std::string_view key = "etag:";
   if (line.size() >= key.size()) {
      bool match = true;
      for (size_t i = 0; i < key.size(); ++i) {
         if (std::tolower(static_cast<unsigned char>(line[i])) != key[i]) {
            match = false;
            break;
         }
      }
      if (match) {
         std::string_view value = line.substr(key.size());
         while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) value.remove_prefix(1);
         while (!value.empty() && (value.back() == '\r' || value.back() == '\n')) value.remove_suffix(1);
         static_cast<std::string*>(userdata)->assign(value);
      }
   }
   return len;
}

} // namespace

static std::string formatError(const azure::storage_lite::storage_error& error)
// Format an Azure storage error
{
   return "Error " + error.code + ": " + error.code_name + (error.message.empty() ? "" : ": ") + error.message;
}

azure::storage_lite::blob_client AzureBlobClient::createClient(const std::string& accountName, const std::string& accessToken)
// Create a container that stores all blobs
{
   using namespace azure::storage_lite;
   std::shared_ptr<storage_credential> cred = std::make_shared<token_credential>(accessToken);
   std::shared_ptr<storage_account> account = std::make_shared<storage_account>(accountName, std::move(cred), /* use_https */ true);

   // The client's worker-thread pool caps how many of our fanned-out blob
   // requests (parallel.hh) actually run concurrently, so size it to match.
   return {std::move(account), std::max(16, static_cast<int>(blob_parallelism()))};
}

AzureBlobClient::AzureBlobClient(const std::string& accountName, const std::string& accessToken)
   : client(createClient(accountName, accessToken)), accountName(accountName), accessToken(accessToken)
// Constructor
{
}

void AzureBlobClient::createContainer(std::string containerName)
// Create a container that stores all blobs
{
   auto containerRequest = client.create_container(containerName).get();
   if (!containerRequest.success())
      throw std::runtime_error("Azure create container failed: " + formatError(containerRequest.error()));
   this->containerName = std::move(containerName);
}

void AzureBlobClient::ensureContainer(std::string containerName)
// Create the container if it does not already exist (idempotent)
{
   auto containerRequest = client.create_container(containerName).get();
   if (!containerRequest.success()) {
      const auto& error = containerRequest.error();
      // "Container already exists" is fine — we just want to use it.
      if (error.code != "409" && error.code_name != "ContainerAlreadyExists")
         throw std::runtime_error("Azure ensure container failed: " + formatError(error));
   }
   this->containerName = std::move(containerName);
}

void AzureBlobClient::deleteContainer()
// Delete the container that stored all blobs
{
   auto deleteRequest = client.delete_container(containerName).get();
   if (!deleteRequest.success())
      throw std::runtime_error("Azure delete container failed: " + formatError(deleteRequest.error()));
   this->containerName = {};
}

void AzureBlobClient::deleteBlob(const std::string& blobName)
// Delete a single blob from the current container
{
   auto deleteRequest = client.delete_blob(containerName, blobName).get();
   if (!deleteRequest.success())
      throw std::runtime_error("Azure delete blob failed: " + formatError(deleteRequest.error()));
}

void AzureBlobClient::uploadStringStream(const std::string& blobName, std::stringstream& stream)
// Write a string stream to a blob
{
   auto uploadRequest = client.upload_block_blob_from_stream(containerName, blobName, stream, {}).get();
   if (!uploadRequest.success())
      throw std::runtime_error("Azure upload blob failed: " + formatError(uploadRequest.error()));
}

std::stringstream AzureBlobClient::downloadStringStream(const std::string& blobName)
// Read a string stream from a blob
{
   std::stringstream result;
   auto downloadRequest = client.download_blob_to_stream(containerName, blobName, 0, 0, result).get();
   if (!downloadRequest.success())
      throw std::runtime_error("Azure download blob failed: " + formatError(downloadRequest.error()));
   return result;
}

bool AzureBlobClient::blobExists(const std::string& blobName)
{
   const auto props = getBlobProperties( blobName );
   return props.has_value() && props->valid();
}

std::optional<azure::storage_lite::blob_property> AzureBlobClient::getBlobProperties(const std::string& blobName)
{
   auto request = client.get_blob_properties(containerName, blobName).get();
   if (!request.success()) return std::nullopt;
   const auto& props = request.response();
   if (!props.valid()) return std::nullopt;
   return props;
}

std::vector<std::string> AzureBlobClient::listBlobs()
// List all blobs in the container
{
   std::vector<std::string> results;
   std::string continuationToken;

   do {
      auto blobs = client.list_blobs_segmented(containerName, "/", continuationToken, "").get();
      if (!blobs.success())
         throw std::runtime_error("Azure list blobs: " + formatError(blobs.error()));
      for (auto& blob : blobs.response().blobs)
         results.push_back(std::move(blob.name));
      continuationToken = std::move(blobs.response().next_marker);
   } while (!continuationToken.empty());

   return results;
}

std::string AzureBlobClient::blobUrl(const std::string& blobName) const
{
   return "https://" + accountName + ".blob.core.windows.net/" + containerName + "/" + blobName;
}

long AzureBlobClient::restPutBlob(const std::string& blobName, std::string_view data, const std::string& conditionHeader)
// Issue a PUT Blob with a single access-condition header, authenticating with the
// AAD bearer token (so no Shared Key signing is needed). The SDK's upload path
// hardcodes a condition-less request, hence this direct call.
{
   CURL* curl = curl_easy_init();
   if (!curl)
      throw std::runtime_error("Azure REST: curl_easy_init failed");

   const std::string url = blobUrl(blobName);
   const std::string authHeader = "Authorization: Bearer " + accessToken;
   const std::string dateHeader = "x-ms-date: " + httpDateNowGmt();

   curl_slist* headers = nullptr;
   headers = curl_slist_append(headers, authHeader.c_str());
   headers = curl_slist_append(headers, "x-ms-version: 2021-08-06");
   headers = curl_slist_append(headers, dateHeader.c_str());
   headers = curl_slist_append(headers, "x-ms-blob-type: BlockBlob");
   headers = curl_slist_append(headers, "Content-Type: application/octet-stream");
   headers = curl_slist_append(headers, "Expect:"); // disable 100-continue round trip
   headers = curl_slist_append(headers, conditionHeader.c_str());

   std::string responseBody;
   curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
   curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, "PUT");
   curl_easy_setopt(curl, CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(data.size()));
   curl_easy_setopt(curl, CURLOPT_POSTFIELDS, data.data());
   curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
   curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, appendToString);
   curl_easy_setopt(curl, CURLOPT_WRITEDATA, &responseBody);
   curl_easy_setopt(curl, CURLOPT_TIMEOUT, 60L);

   const CURLcode rc = curl_easy_perform(curl);
   long status = 0;
   if (rc == CURLE_OK)
      curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &status);
   curl_slist_free_all(headers);
   curl_easy_cleanup(curl);

   if (rc != CURLE_OK)
      throw std::runtime_error(std::string("Azure REST PUT failed: ") + curl_easy_strerror(rc));
   return status;
}

AzureBlobClient::CondWrite AzureBlobClient::putBlobIfAbsent(const std::string& blobName, std::string_view data)
{
   const long status = restPutBlob(blobName, data, "If-None-Match: *");
   if (status == 201)
      return CondWrite::Applied;
   // A pre-existing blob fails the If-None-Match precondition: Azure answers 409
   // (BlobAlreadyExists) or 412 (PreconditionFailed) depending on the path.
   if (status == 409 || status == 412)
      return CondWrite::PreconditionFailed;
   throw std::runtime_error("Azure put-if-absent unexpected status " + std::to_string(status) + " for " + blobName);
}

AzureBlobClient::CondWrite AzureBlobClient::putBlobIfMatch(const std::string& blobName, std::string_view data,
                                                          const std::string& etag)
{
   const long status = restPutBlob(blobName, data, "If-Match: " + etag);
   if (status == 201)
      return CondWrite::Applied;
   if (status == 412 || status == 409 || status == 404)
      return CondWrite::PreconditionFailed;
   throw std::runtime_error("Azure put-if-match unexpected status " + std::to_string(status) + " for " + blobName);
}

std::optional<std::pair<std::string, std::string>> AzureBlobClient::getBlobWithEtag(const std::string& blobName)
{
   CURL* curl = curl_easy_init();
   if (!curl)
      throw std::runtime_error("Azure REST: curl_easy_init failed");

   const std::string url = blobUrl(blobName);
   const std::string authHeader = "Authorization: Bearer " + accessToken;
   const std::string dateHeader = "x-ms-date: " + httpDateNowGmt();

   curl_slist* headers = nullptr;
   headers = curl_slist_append(headers, authHeader.c_str());
   headers = curl_slist_append(headers, "x-ms-version: 2021-08-06");
   headers = curl_slist_append(headers, dateHeader.c_str());

   std::string body;
   std::string etag;
   curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
   curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
   curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, appendToString);
   curl_easy_setopt(curl, CURLOPT_WRITEDATA, &body);
   curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, captureEtagHeader);
   curl_easy_setopt(curl, CURLOPT_HEADERDATA, &etag);
   curl_easy_setopt(curl, CURLOPT_TIMEOUT, 60L);

   const CURLcode rc = curl_easy_perform(curl);
   long status = 0;
   if (rc == CURLE_OK)
      curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &status);
   curl_slist_free_all(headers);
   curl_easy_cleanup(curl);

   if (rc != CURLE_OK)
      throw std::runtime_error(std::string("Azure REST GET failed: ") + curl_easy_strerror(rc));
   if (status == 404)
      return std::nullopt;
   if (status < 200 || status >= 300)
      throw std::runtime_error("Azure get-with-etag unexpected status " + std::to_string(status) + " for " + blobName);
   return std::make_pair(std::move(body), std::move(etag));
}
