#include "etcd_shared_state.hh"

#include <stdexcept>
#include <string>

EtcdSharedState::EtcdSharedState( std::string endpoint, std::string prefix )
   : client_( std::move( endpoint ), std::move( prefix ) )
{
}

Result<> EtcdSharedState::reset()
{
   return time_op( reset_stats_, [&] {
      // Delete all keys in our namespace prefix so stale data from a prior run
      // cannot bleed into this one (mirrors LocalFile's remove_all + recreate).
      if ( auto r = client_.del_prefix( "" ); !r )
         throw std::runtime_error( r.error().message );
   } );
}

Result<> EtcdSharedState::put( const std::string& key, std::string_view data )
{
   return time_op( put_stats_, [&] {
      if ( auto r = client_.put( key, data ); !r )
         throw std::runtime_error( r.error().message );
   } );
}

Result<std::string> EtcdSharedState::get( const std::string& key )
{
   return time_op( get_stats_, [&] {
      auto r = client_.get( key );
      if ( !r ) throw std::runtime_error( r.error().message );
      if ( !*r ) throw std::runtime_error( "shared-state key not found: " + key );
      return std::move( ( *r )->value );
   } );
}

Result<std::vector<std::string>> EtcdSharedState::list( const std::string& prefix )
{
   return time_op( list_stats_, [&] {
      auto r = client_.get_prefix( prefix );
      if ( !r ) throw std::runtime_error( r.error().message );
      std::vector<std::string> keys;
      keys.reserve( r->size() );
      for ( auto& kv : *r ) keys.push_back( std::move( kv.key ) );
      return keys;
   } );
}

Result<> EtcdSharedState::put_if_absent( const std::string& key, std::string_view data )
{
   auto r = time_op( put_stats_, [&] {
      auto res = client_.put_if_absent( key, data );
      if ( !res ) throw std::runtime_error( res.error().message );
      return *res;
   } );
   if ( !r ) return Err( std::move( r ).error() );
   if ( !*r ) return Err( Error::conflict( "key already exists: " + key ) );
   return {};
}

Result<> EtcdSharedState::put_if_match( const std::string& key, std::string_view data, std::string_view etag )
{
   int64_t rev = 0;
   try {
      rev = std::stoll( std::string( etag ) );
   } catch ( ... ) {
      return Err( Error::conflict( "invalid etag for key: " + key ) );
   }

   auto r = time_op( put_stats_, [&] {
      auto res = client_.put_if_mod_revision( key, data, rev );
      if ( !res ) throw std::runtime_error( res.error().message );
      return *res;
   } );
   if ( !r ) return Err( std::move( r ).error() );
   if ( !*r ) return Err( Error::conflict( "etag mismatch for key: " + key ) );
   return {};
}

Result<BlobWithEtag> EtcdSharedState::get_with_etag( const std::string& key )
{
   return time_op( get_stats_, [&]() -> BlobWithEtag {
      auto r = client_.get( key );
      if ( !r ) throw std::runtime_error( r.error().message );
      if ( !*r ) throw std::runtime_error( "shared-state key not found: " + key );
      return BlobWithEtag { std::move( ( *r )->value ), std::to_string( ( *r )->mod_revision ) };
   } );
}

Result<> EtcdSharedState::remove( const std::string& key )
{
   return time_op( put_stats_, [&] {
      if ( auto r = client_.del( key ); !r )
         throw std::runtime_error( r.error().message );
   } );
}
