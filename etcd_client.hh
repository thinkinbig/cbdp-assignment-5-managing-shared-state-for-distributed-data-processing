#pragma once

#include "result.hh"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

struct EtcdKV
{
   std::string key;            // decoded, namespace prefix stripped
   std::string value;          // decoded
   int64_t mod_revision = 0;   // used as etag
};

/// Thin CURL-based client for the etcd v3 gRPC-gateway REST API (HTTP/JSON).
/// All keys are transparently namespaced under `prefix` so callers see plain
/// short keys while etcd stores `prefix + key`.
class EtcdClient
{
public:
   explicit EtcdClient( std::string endpoint, std::string prefix );

   Result<> put( const std::string& key, std::string_view value );
   Result<std::optional<EtcdKV>> get( const std::string& key );
   Result<std::vector<EtcdKV>> get_prefix( const std::string& prefix );
   Result<> del( const std::string& key );
   Result<> del_prefix( const std::string& prefix );

   /// Atomic create-if-absent. Returns true if written, false if key existed.
   Result<bool> put_if_absent( const std::string& key, std::string_view value );

   /// Atomic CAS on mod_revision. Returns true if written, false on mismatch.
   Result<bool> put_if_mod_revision( const std::string& key, std::string_view value, int64_t mod_revision );

private:
   std::string endpoint_;
   std::string prefix_;

   std::string full_key( const std::string& key ) const;
   static std::string range_end_for_prefix( const std::string& prefixed );
   Result<std::string> http_post( const std::string& path, const std::string& body );
};
