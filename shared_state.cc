#include "shared_state.hh"

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <unistd.h>

namespace fs = std::filesystem;

SharedState::~SharedState()
{
   const char* on = std::getenv( "CBDP_STATS" );
   if ( !on || !*on ) return;
   const auto line = [pid = getpid()]( const char* name, const OpStats& st ) {
      if ( st.count == 0 ) return;
      std::fprintf( stderr, "[stats pid=%d] %-5s %6llu ops  %8.3f s total  %7.2f ms/op\n", pid, name,
                    static_cast<unsigned long long>( st.count ), st.total_s,
                    1000.0 * st.total_s / static_cast<double>( st.count ) );
   };
   line( "reset", reset_stats_ );
   line( "put", put_stats_ );
   line( "get", get_stats_ );
   line( "list", list_stats_ );
}

LocalFileSharedState::LocalFileSharedState( std::string dir ) : dir_( std::move( dir ) ) {}

Result<> LocalFileSharedState::reset()
{
   return time_op( reset_stats_, [&] {
      std::error_code ec;
      fs::remove_all( dir_, ec );
      fs::create_directories( dir_, ec );
      if ( ec ) throw std::runtime_error( "cannot create shared-state dir '" + dir_ + "': " + ec.message() );
   } );
}

Result<> LocalFileSharedState::put( const std::string& key, std::string_view data )
{
   return time_op( put_stats_, [&] {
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
   return time_op( get_stats_, [&] {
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
   return time_op( list_stats_, [&] {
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
