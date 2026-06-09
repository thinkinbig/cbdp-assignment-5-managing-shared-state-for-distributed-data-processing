#pragma once

#include "etcd_client.hh"
#include "shared_state_base.hh"

#include <string>

/// SharedState backed by etcd v3 via the gRPC-gateway REST API.
/// Keys are namespaced under `prefix` (env CBDP_ETCD_PREFIX, default "cbdp/").
/// The etcd `mod_revision` is used as the etag for compare-and-swap operations.
class EtcdSharedState : public SharedStateBase<EtcdSharedState>
{
public:
   explicit EtcdSharedState( std::string endpoint, std::string prefix );

   [[nodiscard]] Result<> reset();
   [[nodiscard]] Result<> put( const std::string& key, std::string_view data );
   [[nodiscard]] Result<std::string> get( const std::string& key );
   [[nodiscard]] Result<std::vector<std::string>> list( const std::string& prefix );
   [[nodiscard]] Result<> put_if_absent( const std::string& key, std::string_view data );
   [[nodiscard]] Result<> put_if_match( const std::string& key, std::string_view data, std::string_view etag );
   [[nodiscard]] Result<BlobWithEtag> get_with_etag( const std::string& key );
   [[nodiscard]] Result<> remove( const std::string& key );

private:
   EtcdClient client_;
};
