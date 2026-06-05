#include "shared_state.hh"

#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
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
      // The temp name is unique per process+call: a shared "<key>.tmp" lets two
      // concurrent writers of the same key clobber each other's staging file,
      // surfacing as "cannot rename: No such file" when the loser's rename runs
      // after the winner already moved the temp away.
      static std::atomic<uint64_t> tmp_seq { 0 };
      const auto path = fs::path( dir_ ) / key;
      const auto tmp = fs::path( dir_ )
         / ( key + '.' + std::to_string( getpid() ) + '.' + std::to_string( tmp_seq++ ) + ".tmp" );
      {
         std::ofstream out( tmp, std::ios::binary | std::ios::trunc );
         if ( !out ) throw std::runtime_error( "cannot write shared-state key '" + key + "'" );
         out.write( data.data(), static_cast<std::streamsize>( data.size() ) );
      }
      fs::rename( tmp, path );
      const auto etag = compute_etag( data );
      const auto etag_file = fs::path( dir_ ) / etag_path( key );
      {
         std::ofstream out( etag_file, std::ios::binary | std::ios::trunc );
         if ( !out ) throw std::runtime_error( "cannot write etag for '" + key + "'" );
         out.write( etag.data(), static_cast<std::streamsize>( etag.size() ) );
      }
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
         // Skip staging/etag sidecars written by put().
         if ( name.rfind( prefix, 0 ) == 0 && !name.ends_with( ".tmp" ) && !name.ends_with( ".etag" ) ) {
            keys.push_back( std::move( name ) );
         }
      }
      return keys;
   } );
}

std::string LocalFileSharedState::compute_etag( std::string_view data )
{
   uint64_t hash = 14695981039346656037ULL;
   for ( char ch : data ) {
      const unsigned char c = static_cast<unsigned char>( ch );
      hash ^= c;
      hash *= 1099511628211ULL;
   }
   return std::to_string( hash );
}

std::string LocalFileSharedState::etag_path( const std::string& key ) { return key + ".etag"; }

Result<> LocalFileSharedState::put_if_absent( const std::string& key, std::string_view data )
{
   // O_CREAT|O_EXCL is the POSIX atomic "create only if absent" primitive: the
   // kernel guarantees exactly one of several racing processes wins. The old
   // exists()-then-put() was a check-then-act race that let two workers both
   // claim the same task (and then concurrently write its output blob). The
   // Conflict result must be produced outside time_op, since try_io collapses
   // every thrown exception to an Io error and would lose the Conflict kind.
   const auto path = ( fs::path( dir_ ) / key ).string();
   const int fd = ::open( path.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0644 );
   if ( fd < 0 ) {
      if ( errno == EEXIST ) return Err( Error::conflict( "key already exists: " + key ) );
      return Err( Error::io( "cannot create shared-state key '" + key + "': " + std::strerror( errno ) ) );
   }
   return time_op( put_stats_, [&] {
      size_t off = 0;
      while ( off < data.size() ) {
         const ssize_t n = ::write( fd, data.data() + off, data.size() - off );
         if ( n < 0 ) {
            ::close( fd );
            throw std::runtime_error( "cannot write shared-state key '" + key + "'" );
         }
         off += static_cast<size_t>( n );
      }
      ::close( fd );
      // Best-effort etag sidecar; get_with_etag recomputes from data when absent.
      const auto etag = compute_etag( data );
      std::ofstream out( fs::path( dir_ ) / etag_path( key ), std::ios::binary | std::ios::trunc );
      if ( out ) out.write( etag.data(), static_cast<std::streamsize>( etag.size() ) );
   } );
}

Result<> LocalFileSharedState::put_if_match( const std::string& key, std::string_view data, std::string_view etag )
{
   auto current = get_with_etag( key );
   if ( !current ) return Err( std::move( current ).error() );
   if ( current->etag != etag ) return Err( Error::conflict( "etag mismatch for key: " + key ) );
   return put( key, data );
}

Result<BlobWithEtag> LocalFileSharedState::get_with_etag( const std::string& key )
{
   return time_op( get_stats_, [&] {
      const auto path = fs::path( dir_ ) / key;
      std::ifstream in( path, std::ios::binary );
      if ( !in ) throw std::runtime_error( "shared-state key not found: '" + key + "'" );
      std::ostringstream ss;
      ss << in.rdbuf();
      auto data = std::move( ss ).str();
      const auto etag_file = fs::path( dir_ ) / etag_path( key );
      std::string etag;
      if ( std::ifstream et( etag_file, std::ios::binary ); et ) {
         std::ostringstream ess;
         ess << et.rdbuf();
         etag = std::move( ess ).str();
      } else {
         etag = compute_etag( data );
      }
      return BlobWithEtag { std::move( data ), std::move( etag ) };
   } );
}

Result<> LocalFileSharedState::remove( const std::string& key )
{
   return time_op( put_stats_, [&] {
      std::error_code ec;
      fs::remove( fs::path( dir_ ) / key, ec );
      fs::remove( fs::path( dir_ ) / etag_path( key ), ec );
   } );
}

std::string shared_state_dir()
{
   if ( const char* env = std::getenv( "CBDP_SHARED_DIR" ); env && *env ) {
      return env;
   }
   return "./shared_state";
}
