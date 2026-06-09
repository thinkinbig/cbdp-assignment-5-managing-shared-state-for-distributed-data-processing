#include "azure_shared_state.hh"

#include "parallel.hh"

#include <sstream>
#include <stdexcept>

AzureBlobSharedState::AzureBlobSharedState( const std::string& accountName, const std::string& accessToken,
                                            std::string container )
   : client_( accountName, accessToken ), container_( std::move( container ) )
{
   // Select the container for this process. Creation happens in reset() (run by
   // the coordinator); workers just operate on the already-created container.
   client_.useContainer( container_ );
}

void AzureBlobSharedState::reset_impl()
{
   client_.ensureContainer( container_ );
   // Clear blobs left from a previous run so stale aggregates/results cannot
   // leak into this one (we keep the container to avoid Azure's delete/create
   // propagation delay). The deletes are independent, so fan them out instead
   // of paying one round-trip per blob serially — this is the bulk of reset's
   // cost on Azure (~1600 blobs). parallel_for re-throws into try_io on error.
   const auto names = client_.listBlobs();
   if ( auto r = parallel_for( names.size(), blob_parallelism(),
                               [&]( size_t i ) -> Result<> {
                                  client_.deleteBlob( names[i] );
                                  return {};
                               } );
        !r )
      throw std::runtime_error( r.error().message );
}

void AzureBlobSharedState::put_impl( const std::string& key, std::string_view data )
{
   std::stringstream stream;
   stream.write( data.data(), static_cast<std::streamsize>( data.size() ) );
   client_.uploadStringStream( key, stream );
}

std::string AzureBlobSharedState::get_impl( const std::string& key )
{
   return std::move( client_.downloadStringStream( key ) ).str();
}

std::vector<std::string> AzureBlobSharedState::list_impl( const std::string& prefix )
{
   std::vector<std::string> keys;
   for ( auto& name : client_.listBlobs() ) {
      if ( name.rfind( prefix, 0 ) == 0 ) keys.push_back( std::move( name ) );
   }
   return keys;
}

Result<> AzureBlobSharedState::put_if_absent( const std::string& key, std::string_view data )
{
   // Atomic create-if-absent via REST `If-None-Match: *` (a single round trip the
   // storage service serializes), so two racing workers can never both claim the
   // same partition. The Conflict result is a return value, not a thrown one, so it
   // survives try_io (which would otherwise collapse it to an Io error).
   AzureBlobClient::CondWrite outcome = AzureBlobClient::CondWrite::Applied;
   auto r = time_op( put_stats_, [&] { outcome = client_.putBlobIfAbsent( key, data ); } );
   if ( !r ) return Err( std::move( r ).error() );
   if ( outcome == AzureBlobClient::CondWrite::PreconditionFailed )
      return Err( Error::conflict( "key already exists: " + key ) );
   return {};
}

Result<> AzureBlobSharedState::put_if_match( const std::string& key, std::string_view data, std::string_view etag )
{
   // Atomic compare-and-set via REST `If-Match: <etag>` against the blob's native ETag.
   AzureBlobClient::CondWrite outcome = AzureBlobClient::CondWrite::Applied;
   auto r = time_op( put_stats_, [&] { outcome = client_.putBlobIfMatch( key, data, std::string( etag ) ); } );
   if ( !r ) return Err( std::move( r ).error() );
   if ( outcome == AzureBlobClient::CondWrite::PreconditionFailed )
      return Err( Error::conflict( "etag mismatch for key: " + key ) );
   return {};
}

BlobWithEtag AzureBlobSharedState::get_with_etag_impl( const std::string& key )
{
   auto blob = client_.getBlobWithEtag( key );
   if ( !blob ) throw std::runtime_error( "shared-state key not found: " + key );
   return BlobWithEtag { std::move( blob->first ), std::move( blob->second ) };
}

void AzureBlobSharedState::remove_impl( const std::string& key )
{
   if ( client_.blobExists( key ) ) client_.deleteBlob( key );
}

Result<> AzureBlobSharedState::warmup_impl()
{
   // One throwaway list to establish the HTTPS connection, OAuth token use, and
   // the client's worker-thread pool, so the first real put/get does not pay it.
   // Not folded into op-stats (it is not query work). Errors are non-fatal here:
   // if the container is not ready yet, the first real op surfaces it normally.
   return try_io( [&] { (void)client_.listBlobs(); } );
}
