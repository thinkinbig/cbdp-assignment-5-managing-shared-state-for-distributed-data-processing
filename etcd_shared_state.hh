#pragma once

#include "etcd_client.hh"
#include "shared_state.hh"

#include <string>

/// SharedState backed by etcd v3 via the gRPC-gateway REST API.
/// Keys are namespaced under `prefix` (env CBDP_ETCD_PREFIX, default "cbdp/").
/// The etcd `mod_revision` is used as the etag for compare-and-swap operations.
class EtcdSharedState : public SharedState
{
public:
   explicit EtcdSharedState( std::string endpoint, std::string prefix );

   [[nodiscard]] Result<> reset() override;
   [[nodiscard]] Result<> put( const std::string& key, std::string_view data ) override;
   [[nodiscard]] Result<std::string> get( const std::string& key ) override;
   [[nodiscard]] Result<std::vector<std::string>> list( const std::string& prefix ) override;
   [[nodiscard]] Result<> put_if_absent( const std::string& key, std::string_view data ) override;
   [[nodiscard]] Result<> put_if_match( const std::string& key, std::string_view data, std::string_view etag ) override;
   [[nodiscard]] Result<BlobWithEtag> get_with_etag( const std::string& key ) override;
   [[nodiscard]] Result<> remove( const std::string& key ) override;

private:
   EtcdClient client_;
};
