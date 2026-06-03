#include "azure_shared_state.hh"

#include <cstdlib>
#include <sstream>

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
   return try_io( [&] {
      client_.ensureContainer( container_ );
      // Clear blobs left from a previous run so stale aggregates/results cannot
      // leak into this one (we keep the container to avoid Azure's delete/create
      // propagation delay).
      for ( const auto& name : client_.listBlobs() ) {
         client_.deleteBlob( name );
      }
   } );
}

Result<> AzureBlobSharedState::put( const std::string& key, std::string_view data )
{
   return try_io( [&] {
      std::stringstream stream;
      stream.write( data.data(), static_cast<std::streamsize>( data.size() ) );
      client_.uploadStringStream( key, stream );
   } );
}

Result<std::string> AzureBlobSharedState::get( const std::string& key )
{
   return try_io( [&] { return std::move( client_.downloadStringStream( key ) ).str(); } );
}

Result<std::vector<std::string>> AzureBlobSharedState::list( const std::string& prefix )
{
   return try_io( [&] {
      std::vector<std::string> keys;
      for ( auto& name : client_.listBlobs() ) {
         if ( name.rfind( prefix, 0 ) == 0 ) keys.push_back( std::move( name ) );
      }
      return keys;
   } );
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
