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
