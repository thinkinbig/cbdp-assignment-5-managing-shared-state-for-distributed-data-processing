#include "shared_state.hh"

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>

namespace fs = std::filesystem;

LocalFileSharedState::LocalFileSharedState( std::string dir ) : dir_( std::move( dir ) ) {}

Result<> LocalFileSharedState::reset()
{
   return try_io( [&] {
      std::error_code ec;
      fs::remove_all( dir_, ec );
      fs::create_directories( dir_, ec );
      if ( ec ) throw std::runtime_error( "cannot create shared-state dir '" + dir_ + "': " + ec.message() );
   } );
}

Result<> LocalFileSharedState::put( const std::string& key, std::string_view data )
{
   return try_io( [&] {
      // Write to a temp file then rename, so readers never observe a partial blob.
      const auto path = fs::path( dir_ ) / key;
      const auto tmp = fs::path( dir_ ) / ( key + ".tmp" );
      {
         std::ofstream out( tmp, std::ios::binary | std::ios::trunc );
         if ( !out ) throw std::runtime_error( "cannot write shared-state key '" + key + "'" );
         out.write( data.data(), static_cast<std::streamsize>( data.size() ) );
      }
      fs::rename( tmp, path );
   } );
}

Result<std::string> LocalFileSharedState::get( const std::string& key )
{
   return try_io( [&] {
      const auto path = fs::path( dir_ ) / key;
      std::ifstream in( path, std::ios::binary );
      if ( !in ) throw std::runtime_error( "shared-state key not found: '" + key + "'" );
      std::ostringstream ss;
      ss << in.rdbuf();
      return std::move( ss ).str();
   } );
}

Result<std::vector<std::string>> LocalFileSharedState::list( const std::string& prefix )
{
   return try_io( [&] {
      std::vector<std::string> keys;
      for ( const auto& entry : fs::directory_iterator( dir_ ) ) {
         if ( !entry.is_regular_file() ) continue;
         auto name = entry.path().filename().string();
         // Skip the `.tmp` staging files written by put().
         if ( name.rfind( prefix, 0 ) == 0 && !name.ends_with( ".tmp" ) ) {
            keys.push_back( std::move( name ) );
         }
      }
      return keys;
   } );
}

std::string shared_state_dir()
{
   if ( const char* env = std::getenv( "CBDP_SHARED_DIR" ); env && *env ) {
      return env;
   }
   return "./shared_state";
}
