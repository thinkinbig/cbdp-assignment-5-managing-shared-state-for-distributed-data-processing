#include "etcd_client.hh"

#include <curl/curl.h>

#include <array>
#include <cstdint>
#include <string>

namespace {

// ── Base64 ──────────────────────────────────────────────────────────────────

static const char B64C[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

std::string b64_encode( std::string_view s )
{
   std::string out;
   out.reserve( ( s.size() + 2 ) / 3 * 4 );
   for ( size_t i = 0; i < s.size(); i += 3 ) {
      const auto a = static_cast<uint32_t>( static_cast<uint8_t>( s[i] ) );
      const auto b = i + 1 < s.size() ? static_cast<uint32_t>( static_cast<uint8_t>( s[i + 1] ) ) : 0u;
      const auto c = i + 2 < s.size() ? static_cast<uint32_t>( static_cast<uint8_t>( s[i + 2] ) ) : 0u;
      const uint32_t t = ( a << 16 ) | ( b << 8 ) | c;
      out += B64C[( t >> 18 ) & 0x3F];
      out += B64C[( t >> 12 ) & 0x3F];
      out += i + 1 < s.size() ? B64C[( t >> 6 ) & 0x3F] : '=';
      out += i + 2 < s.size() ? B64C[t & 0x3F] : '=';
   }
   return out;
}

std::string b64_decode( std::string_view s )
{
   static const auto T = [] {
      std::array<int8_t, 256> t;
      t.fill( -1 );
      for ( int i = 0; i < 26; i++ ) {
         t[static_cast<uint8_t>( 'A' + i )] = static_cast<int8_t>( i );
         t[static_cast<uint8_t>( 'a' + i )] = static_cast<int8_t>( 26 + i );
      }
      for ( int i = 0; i < 10; i++ ) t[static_cast<uint8_t>( '0' + i )] = static_cast<int8_t>( 52 + i );
      t[static_cast<uint8_t>( '+' )] = 62;
      t[static_cast<uint8_t>( '/' )] = 63;
      return t;
   }();

   std::string out;
   out.reserve( s.size() / 4 * 3 );
   for ( size_t i = 0; i + 1 < s.size(); i += 4 ) {
      const int a = T[static_cast<uint8_t>( s[i] )];
      const int b = T[static_cast<uint8_t>( s[i + 1] )];
      const int c = i + 2 < s.size() ? T[static_cast<uint8_t>( s[i + 2] )] : 0;
      const int d = i + 3 < s.size() ? T[static_cast<uint8_t>( s[i + 3] )] : 0;
      if ( a < 0 || b < 0 ) break;
      out += static_cast<char>( ( a << 2 ) | ( b >> 4 ) );
      if ( i + 2 < s.size() && s[i + 2] != '=' ) out += static_cast<char>( ( ( b & 0xF ) << 4 ) | ( c >> 2 ) );
      if ( i + 3 < s.size() && s[i + 3] != '=' ) out += static_cast<char>( ( ( c & 0x3 ) << 6 ) | d );
   }
   return out;
}

// ── Minimal JSON field extractors ──────────────────────────────────────────

// Extract value of `"name":"<value>"` (etcd uses quoted ints for int64 fields)
std::optional<std::string> json_str( std::string_view json, std::string_view name )
{
   const std::string needle = '"' + std::string( name ) + "\":\"";
   const auto pos = json.find( needle );
   if ( pos == std::string_view::npos ) return std::nullopt;
   const auto start = pos + needle.size();
   const auto end = json.find( '"', start );
   if ( end == std::string_view::npos ) return std::nullopt;
   return std::string( json.substr( start, end - start ) );
}

// Extract `"name":true` / `"name":false`
std::optional<bool> json_bool( std::string_view json, std::string_view name )
{
   const std::string needle = '"' + std::string( name ) + "\":";
   auto pos = json.find( needle );
   if ( pos == std::string_view::npos ) return std::nullopt;
   pos += needle.size();
   if ( json.substr( pos, 4 ) == "true" ) return true;
   if ( json.substr( pos, 5 ) == "false" ) return false;
   return std::nullopt;
}

// Parse all KV objects from an etcd range response, stripping `prefix` from keys.
std::vector<EtcdKV> parse_kvs( std::string_view json, const std::string& prefix )
{
   std::vector<EtcdKV> result;

   const auto array_start = json.find( "\"kvs\":[" );
   if ( array_start == std::string_view::npos ) return result;

   size_t pos = array_start + 7; // skip "kvs":[
   while ( pos < json.size() ) {
      const auto obj_start = json.find( '{', pos );
      if ( obj_start == std::string_view::npos ) break;

      // Find matching closing brace
      int depth = 1;
      size_t p = obj_start + 1;
      while ( p < json.size() && depth > 0 ) {
         if ( json[p] == '{' ) depth++;
         else if ( json[p] == '}' ) depth--;
         p++;
      }
      if ( depth != 0 ) break;

      const auto obj = json.substr( obj_start, p - obj_start );
      const auto key_b64 = json_str( obj, "key" );
      const auto val_b64 = json_str( obj, "value" );
      const auto rev_str = json_str( obj, "mod_revision" );

      if ( key_b64 && rev_str ) {
         EtcdKV kv;
         kv.key = b64_decode( *key_b64 );
         if ( kv.key.rfind( prefix, 0 ) == 0 ) kv.key = kv.key.substr( prefix.size() );
         kv.value = val_b64 ? b64_decode( *val_b64 ) : "";
         try {
            kv.mod_revision = std::stoll( *rev_str );
         } catch ( ... ) {
         }
         result.push_back( std::move( kv ) );
      }

      pos = p;
      while ( pos < json.size() && json[pos] == ',' ) pos++;
      if ( pos < json.size() && json[pos] == ']' ) break;
   }
   return result;
}

// ── CURL write callback ──────────────────────────────────────────────────────

size_t append_to_string( char* ptr, size_t size, size_t nmemb, void* userdata )
{
   const size_t len = size * nmemb;
   static_cast<std::string*>( userdata )->append( ptr, len );
   return len;
}

} // namespace

// ── EtcdClient ───────────────────────────────────────────────────────────────

EtcdClient::EtcdClient( std::string endpoint, std::string prefix )
   : endpoint_( std::move( endpoint ) ), prefix_( std::move( prefix ) )
{
}

std::string EtcdClient::full_key( const std::string& key ) const
{
   return prefix_ + key;
}

std::string EtcdClient::range_end_for_prefix( const std::string& prefixed )
{
   std::string end = prefixed;
   for ( int i = static_cast<int>( end.size() ) - 1; i >= 0; --i ) {
      if ( ++end[static_cast<size_t>( i )] != '\0' ) return end;
   }
   return std::string( 1, '\x00' ); // whole keyspace
}

Result<std::string> EtcdClient::http_post( const std::string& path, const std::string& body )
{
   CURL* curl = curl_easy_init();
   if ( !curl ) return Err( Error::io( "curl_easy_init failed" ) );
   struct Guard { CURL* c; ~Guard() { curl_easy_cleanup( c ); } } guard { curl };

   struct curl_slist* headers = nullptr;
   headers = curl_slist_append( headers, "Content-Type: application/json" );
   struct HGuard { struct curl_slist* h; ~HGuard() { curl_slist_free_all( h ); } } hguard { headers };

   const std::string url = endpoint_ + path;
   std::string response;
   long http_code = 0;

   curl_easy_setopt( curl, CURLOPT_URL, url.c_str() );
   curl_easy_setopt( curl, CURLOPT_POST, 1L );
   curl_easy_setopt( curl, CURLOPT_POSTFIELDS, body.c_str() );
   curl_easy_setopt( curl, CURLOPT_POSTFIELDSIZE, static_cast<long>( body.size() ) );
   curl_easy_setopt( curl, CURLOPT_HTTPHEADER, headers );
   curl_easy_setopt( curl, CURLOPT_WRITEFUNCTION, append_to_string );
   curl_easy_setopt( curl, CURLOPT_WRITEDATA, &response );

   const CURLcode rc = curl_easy_perform( curl );
   if ( rc != CURLE_OK )
      return Err( Error::io( std::string( "etcd curl: " ) + curl_easy_strerror( rc ) ) );

   curl_easy_getinfo( curl, CURLINFO_RESPONSE_CODE, &http_code );
   if ( http_code < 200 || http_code >= 300 )
      return Err( Error::io( "etcd HTTP " + std::to_string( http_code ) + ": " + response ) );

   return response;
}

Result<> EtcdClient::put( const std::string& key, std::string_view value )
{
   const std::string body = "{\"key\":\"" + b64_encode( full_key( key ) ) + "\",\"value\":\"" + b64_encode( value ) + "\"}";
   auto r = http_post( "/v3/kv/put", body );
   if ( !r ) return Err( std::move( r ).error() );
   return {};
}

Result<std::optional<EtcdKV>> EtcdClient::get( const std::string& key )
{
   const std::string body = "{\"key\":\"" + b64_encode( full_key( key ) ) + "\"}";
   auto r = http_post( "/v3/kv/range", body );
   if ( !r ) return Err( std::move( r ).error() );

   auto kvs = parse_kvs( *r, prefix_ );
   if ( kvs.empty() ) return std::optional<EtcdKV> {};
   return std::optional<EtcdKV> { std::move( kvs[0] ) };
}

Result<std::vector<EtcdKV>> EtcdClient::get_prefix( const std::string& prefix )
{
   const std::string pk = full_key( prefix );
   const std::string body = "{\"key\":\"" + b64_encode( pk ) + "\",\"range_end\":\"" +
                            b64_encode( range_end_for_prefix( pk ) ) + "\"}";
   auto r = http_post( "/v3/kv/range", body );
   if ( !r ) return Err( std::move( r ).error() );
   return parse_kvs( *r, prefix_ );
}

Result<> EtcdClient::del( const std::string& key )
{
   const std::string body = "{\"key\":\"" + b64_encode( full_key( key ) ) + "\"}";
   auto r = http_post( "/v3/kv/deleterange", body );
   if ( !r ) return Err( std::move( r ).error() );
   return {};
}

Result<> EtcdClient::del_prefix( const std::string& prefix )
{
   const std::string pk = full_key( prefix );
   const std::string body = "{\"key\":\"" + b64_encode( pk ) + "\",\"range_end\":\"" +
                            b64_encode( range_end_for_prefix( pk ) ) + "\"}";
   auto r = http_post( "/v3/kv/deleterange", body );
   if ( !r ) return Err( std::move( r ).error() );
   return {};
}

Result<bool> EtcdClient::put_if_absent( const std::string& key, std::string_view value )
{
   const auto fk = b64_encode( full_key( key ) );
   const auto fv = b64_encode( value );
   const std::string body =
      "{\"compare\":[{\"target\":\"CREATE\",\"result\":\"EQUAL\",\"key\":\"" + fk +
      "\",\"create_revision\":\"0\"}]"
      ",\"success\":[{\"requestPut\":{\"key\":\"" + fk + "\",\"value\":\"" + fv + "\"}}]"
      ",\"failure\":[]}";
   auto r = http_post( "/v3/kv/txn", body );
   if ( !r ) return Err( std::move( r ).error() );
   return json_bool( *r, "succeeded" ).value_or( false );
}

Result<bool> EtcdClient::put_if_mod_revision( const std::string& key, std::string_view value, int64_t mod_revision )
{
   const auto fk = b64_encode( full_key( key ) );
   const auto fv = b64_encode( value );
   const std::string rev = std::to_string( mod_revision );
   const std::string body =
      "{\"compare\":[{\"target\":\"MOD\",\"result\":\"EQUAL\",\"key\":\"" + fk +
      "\",\"mod_revision\":\"" + rev + "\"}]"
      ",\"success\":[{\"requestPut\":{\"key\":\"" + fk + "\",\"value\":\"" + fv + "\"}}]"
      ",\"failure\":[]}";
   auto r = http_post( "/v3/kv/txn", body );
   if ( !r ) return Err( std::move( r ).error() );
   return json_bool( *r, "succeeded" ).value_or( false );
}
