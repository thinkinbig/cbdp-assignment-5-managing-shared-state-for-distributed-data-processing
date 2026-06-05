// Standalone smoke test for the Azure-blob conditional-write primitives that the
// hybrid scheduler's atomic claim depends on. Unlike the full deploy (whose
// "output is correct" only proves the aggregate is idempotent), this asserts the
// CAS semantics directly: a second create on a live key must lose, and a write
// against a stale etag must lose.
//
// It talks to a real container but never calls reset(), and uses a unique key, so
// it is safe to run against the same storage account as a real run.
//
// Run with:
//   export CBDP_AZURE_ACCOUNT=<acct>
//   export CBDP_AZURE_TOKEN=$(az account get-access-token --resource https://storage.azure.com/ -o tsv --query accessToken)
//   export CBDP_AZURE_CONTAINER=cbdp-assignment-5   # optional, this is the default
//   ./azure_cas_smoke

#include "AzureBlobClient.h"
#include "CurlEasyPtr.h"

#include <cstdlib>
#include <iostream>
#include <string>
#include <unistd.h>

namespace {
std::string env_or( const char* key, const char* fallback )
{
   const char* v = std::getenv( key );
   return ( v && *v ) ? std::string( v ) : std::string( fallback );
}
} // namespace

int main()
{
   const std::string account = env_or( "CBDP_AZURE_ACCOUNT", "" );
   const std::string token = env_or( "CBDP_AZURE_TOKEN", "" );
   const std::string container = env_or( "CBDP_AZURE_CONTAINER", "cbdp-assignment-5" );
   if ( account.empty() || token.empty() ) {
      std::cerr << "set CBDP_AZURE_ACCOUNT and CBDP_AZURE_TOKEN (and optionally CBDP_AZURE_CONTAINER)\n";
      return 2;
   }

   auto curl_setup = CurlGlobalSetup();
   AzureBlobClient client( account, token );
   client.useContainer( container );

   const std::string key = "cas_smoke." + std::to_string( static_cast<long>( getpid() ) );
   using CW = AzureBlobClient::CondWrite;

   int failures = 0;
   const auto check = [&]( bool ok, const std::string& what ) {
      std::cout << ( ok ? "[ ok ] " : "[FAIL] " ) << what << '\n';
      if ( !ok ) ++failures;
   };

   try {
      // Start from a clean key so a leftover from a crashed prior run cannot mask a bug.
      if ( client.blobExists( key ) ) client.deleteBlob( key );

      // 1+2. create-if-absent is exclusive: the first writer wins, the racing
      //      second writer must be rejected (this is the partition-claim guarantee).
      check( client.putBlobIfAbsent( key, "v1" ) == CW::Applied, "putBlobIfAbsent on fresh key => Applied" );
      check( client.putBlobIfAbsent( key, "v2-loser" ) == CW::PreconditionFailed,
             "putBlobIfAbsent on existing key => PreconditionFailed" );

      // 3. the stored value is the first writer's, and we get a native ETag back.
      auto got = client.getBlobWithEtag( key );
      check( got.has_value(), "getBlobWithEtag returns the blob" );
      std::string etag;
      if ( got ) {
         check( got->first == "v1", "stored value is the winner's (v1), not the loser's" );
         check( !got->second.empty(), "native ETag is non-empty" );
         etag = got->second;
      }

      // 4+5. compare-and-set against the live ETag wins; the same (now stale) ETag
      //      must then lose (this is the lease renew/handoff guarantee).
      check( client.putBlobIfMatch( key, "v3", etag ) == CW::Applied, "putBlobIfMatch with live etag => Applied" );
      check( client.putBlobIfMatch( key, "v4-loser", etag ) == CW::PreconditionFailed,
             "putBlobIfMatch with stale etag => PreconditionFailed" );

      // 6. the matched write took effect; the stale-etag write did not.
      auto after = client.getBlobWithEtag( key );
      check( after.has_value() && after->first == "v3", "final value is v3 (matched write won), not v4" );

      if ( client.blobExists( key ) ) client.deleteBlob( key );
   } catch ( const std::exception& e ) {
      std::cerr << "[FAIL] threw: " << e.what() << '\n';
      try {
         if ( client.blobExists( key ) ) client.deleteBlob( key );
      } catch ( ... ) {
      }
      return 1;
   }

   std::cout << ( failures == 0 ? "ALL AZURE CAS SMOKE CHECKS PASSED\n"
                                : std::to_string( failures ) + " CHECK(S) FAILED\n" );
   return failures == 0 ? 0 : 1;
}
