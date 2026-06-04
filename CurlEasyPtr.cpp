#include "CurlEasyPtr.h"
#include <sstream>
#include <stdexcept>
#include <string>
#include <curl/curl.h>

namespace {
// Reject non-success HTTP responses. libcurl reports CURLE_OK whenever it
// receives *any* reply, so a 404/403 error body (e.g. an Azure SAS failure or a
// missing blob) would otherwise be streamed to the parser as if it were input,
// silently yielding an empty result. file:// URLs report code 0 → not an error.
void throwOnHttpError(CURL* handle, const std::string& url)
{
   long httpCode = 0;
   curl_easy_getinfo(handle, CURLINFO_RESPONSE_CODE, &httpCode);
   if (httpCode >= 400)
      throw std::runtime_error("HTTP " + std::to_string(httpCode) + " for " + url);
}
}

CurlGlobalSetup::CurlGlobalSetup()
// Constructor
{
   curl_global_init(CURL_GLOBAL_ALL);
}

CurlGlobalSetup::~CurlGlobalSetup()
// Destructor
{
   curl_global_cleanup();
}

CurlEasyPtr CurlEasyPtr::easyInit()
// Start a libcurl easy session
{
   CURL* handle = curl_easy_init();                                                       
   if (curl_easy_setopt(handle, CURLOPT_CONNECTTIMEOUT, 10L) != CURLE_OK) {
      throw std::runtime_error("Failed to set CURLOPT_CONNECTTIMEOUT");
   }
   curl_easy_setopt(handle, CURLOPT_LOW_SPEED_LIMIT, 1024L);                              
   curl_easy_setopt(handle, CURLOPT_LOW_SPEED_TIME, 30L);                                 
   return CurlEasyPtr(handle); 
}

CurlEasyPtr::~CurlEasyPtr()
// Destructor
{
   if (ptr) curl_easy_cleanup(ptr);
}

void CurlEasyPtr::setUrl(std::string s)
// Set the URL to download
{
   url = std::move(s);
   curl_easy_setopt(ptr, CURLOPT_URL, url.c_str());
}

std::stringstream CurlEasyPtr::performToStringStream()
// Download the specified URL to an in-memory stringstream
{
   std::stringstream responseData;
   curl_easy_setopt(ptr, CURLOPT_WRITEDATA, &responseData);
   size_t (*writeToString)(char*, size_t, size_t, void*) = [](char* contents, size_t size, size_t nmemb, void* userdata) -> size_t {
      auto& responseData = *reinterpret_cast<std::stringstream*>(userdata);
      responseData << std::string_view(contents, size * nmemb);
      return size * nmemb;
   };
   curl_easy_setopt(ptr, CURLOPT_WRITEFUNCTION, writeToString);
   auto res = curl_easy_perform(ptr);
   if (res != CURLE_OK)
      throw std::runtime_error(curl_easy_strerror(res));
   throwOnHttpError(ptr, url);
   return responseData;
}

void CurlEasyPtr::performStreaming(const std::function<void(std::string_view)>& onData)
// Download the specified URL, streaming each received chunk to the callback
{
   using Callback = std::function<void(std::string_view)>;
   curl_easy_setopt(ptr, CURLOPT_WRITEDATA, const_cast<Callback*>(&onData));
   size_t (*writeToCallback)(char*, size_t, size_t, void*) = [](char* contents, size_t size, size_t nmemb, void* userdata) -> size_t {
      auto& callback = *reinterpret_cast<Callback*>(userdata);
      callback(std::string_view(contents, size * nmemb));
      return size * nmemb;
   };
   curl_easy_setopt(ptr, CURLOPT_WRITEFUNCTION, writeToCallback);
   auto res = curl_easy_perform(ptr);
   if (res != CURLE_OK)
      throw std::runtime_error(curl_easy_strerror(res));
   throwOnHttpError(ptr, url);
}
