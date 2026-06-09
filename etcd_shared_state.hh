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

   // reset/put/get/list/get_with_etag/remove are inherited from SharedStateBase,
   // which times them and dispatches into the *_impl cores below. The two CAS
   // methods stay hand-written: their conflict path must bypass time_op/try_io.
   [[nodiscard]] Result<> put_if_absent( const std::string& key, std::string_view data );
   [[nodiscard]] Result<> put_if_match( const std::string& key, std::string_view data, std::string_view etag );

private:
   // CRTP cores: throwing, untimed. The base's friend access lets it call these.
   friend class SharedStateBase<EtcdSharedState>;
   void reset_impl();
   void put_impl( const std::string& key, std::string_view data );
   std::string get_impl( const std::string& key );
   std::vector<std::string> list_impl( const std::string& prefix );
   BlobWithEtag get_with_etag_impl( const std::string& key );
   void remove_impl( const std::string& key );

   EtcdClient client_;
};
