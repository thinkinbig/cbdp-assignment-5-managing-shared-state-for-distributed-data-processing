#include "azure_shared_state.hh"
#include "shared_state.hh"

#include <cstdlib>
#include <memory>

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
