#include "shared_state_factory.hh"

#include <cstdlib>

AnySharedState make_any_shared_state()
{
   // etcd backend: CBDP_ETCD_ENDPOINT must be set (e.g. "http://etcd:2379")
   if ( const char* ep = std::getenv( "CBDP_ETCD_ENDPOINT" ); ep && *ep ) {
      const char* prefix = std::getenv( "CBDP_ETCD_PREFIX" );
      return AnySharedState( std::in_place_type<EtcdSharedState>, ep, prefix && *prefix ? prefix : "cbdp/" );
   }

   // Azure blob backend
   const char* account = std::getenv( "CBDP_AZURE_ACCOUNT" );
   const char* token = std::getenv( "CBDP_AZURE_TOKEN" );
   if ( account && *account && token && *token ) {
      const char* container = std::getenv( "CBDP_AZURE_CONTAINER" );
      return AnySharedState( std::in_place_type<AzureBlobSharedState>, account, token,
                             container && *container ? container : "cbdp-assignment-5" );
   }

   return AnySharedState( std::in_place_type<LocalFileSharedState>, shared_state_dir() );
}
