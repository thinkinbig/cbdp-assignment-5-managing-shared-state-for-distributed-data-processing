#include "azure_shared_state.hh"

#include "parallel.hh"

#include <cstdlib>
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

Result<> AzureBlobSharedState::reset()
{
   return time_op( reset_stats_, [&] {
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
   } );
}

Result<> AzureBlobSharedState::put( const std::string& key, std::string_view data )
{
   return time_op( put_stats_, [&] {
      std::stringstream stream;
      stream.write( data.data(), static_cast<std::streamsize>( data.size() ) );
      client_.uploadStringStream( key, stream );
      const auto etag = compute_etag( data );
      std::stringstream etag_stream;
      etag_stream << etag;
      client_.uploadStringStream( etag_key( key ), etag_stream );
   } );
}

Result<std::string> AzureBlobSharedState::get( const std::string& key )
{
   return time_op( get_stats_, [&] { return std::move( client_.downloadStringStream( key ) ).str(); } );
}

Result<std::vector<std::string>> AzureBlobSharedState::list( const std::string& prefix )
{
   return time_op( list_stats_, [&] {
      std::vector<std::string> keys;
      for ( auto& name : client_.listBlobs() ) {
         if ( name.rfind( prefix, 0 ) == 0 ) keys.push_back( std::move( name ) );
      }
      return keys;
   } );
}

std::string AzureBlobSharedState::compute_etag( std::string_view data )
{
   uint64_t hash = 14695981039346656037ULL;
   for ( char ch : data ) {
      const unsigned char c = static_cast<unsigned char>( ch );
      hash ^= c;
      hash *= 1099511628211ULL;
   }
   return std::to_string( hash );
}

std::string AzureBlobSharedState::etag_key( const std::string& key ) { return key + ".etag"; }

Result<> AzureBlobSharedState::put_if_absent( const std::string& key, std::string_view data )
{
   if ( client_.blobExists( key ) ) return Err( Error::conflict( "key already exists: " + key ) );
   return put( key, data );
}

Result<> AzureBlobSharedState::put_if_match( const std::string& key, std::string_view data, std::string_view etag )
{
   auto current = get_with_etag( key );
   if ( !current ) return Err( std::move( current ).error() );
   if ( current->etag != etag ) return Err( Error::conflict( "etag mismatch for key: " + key ) );
   return put( key, data );
}

Result<BlobWithEtag> AzureBlobSharedState::get_with_etag( const std::string& key )
{
   return time_op( get_stats_, [&] {
      auto data = std::move( client_.downloadStringStream( key ) ).str();
      std::string etag;
      if ( client_.blobExists( etag_key( key ) ) ) {
         etag = std::move( client_.downloadStringStream( etag_key( key ) ) ).str();
      } else {
         etag = compute_etag( data );
      }
      return BlobWithEtag { std::move( data ), std::move( etag ) };
   } );
}

Result<> AzureBlobSharedState::remove( const std::string& key )
{
   return time_op( put_stats_, [&] {
      if ( client_.blobExists( key ) ) client_.deleteBlob( key );
      if ( client_.blobExists( etag_key( key ) ) ) client_.deleteBlob( etag_key( key ) );
   } );
}

Result<> AzureBlobSharedState::warmup()
{
   // One throwaway list to establish the HTTPS connection, OAuth token use, and
   // the client's worker-thread pool, so the first real put/get does not pay it.
   // Not folded into op-stats (it is not query work). Errors are non-fatal here:
   // if the container is not ready yet, the first real op surfaces it normally.
   return try_io( [&] { (void)client_.listBlobs(); } );
}

std::unique_ptr<SharedState> make_shared_state()
{
   const char* account = std::getenv( "CBDP_AZURE_ACCOUNT" );
   const char* token = std::getenv( "CBDP_AZURE_TOKEN" );
   if ( account && *account && token && *token ) {
      const char* container = std::getenv( "CBDP_AZURE_CONTAINER" );
      return std::make_unique<AzureBlobSharedState>( account, token,
                                                     container && *container ? container : "cbdp-assignment-5" );
   }
   return std::make_unique<LocalFileSharedState>( shared_state_dir() );
}
