#pragma once

#include "shared_state_base.hh"

#include <string>
#include <string_view>
#include <vector>

/// Shared-state backend backed by files inside a single directory.
/// Each key is one file named after the key. Mirrors the azure/etcd backends:
/// a thin declaration here, the implementation in local_shared_state.cc.
class LocalFileSharedState : public SharedStateBase<LocalFileSharedState>
{
   std::string dir_;

public:
   explicit LocalFileSharedState( std::string dir );

   // reset/put/get/list/get_with_etag/remove are inherited from SharedStateBase,
   // which times them and dispatches into the *_impl cores below. The two CAS
   // methods stay hand-written: their conflict path must bypass time_op/try_io.
   [[nodiscard]] Result<> put_if_absent( const std::string& key, std::string_view data );
   [[nodiscard]] Result<> put_if_match( const std::string& key, std::string_view data, std::string_view etag );

private:
   // CRTP cores: throwing, untimed. The base's friend access lets it call these.
   friend class SharedStateBase<LocalFileSharedState>;
   void reset_impl();
   void put_impl( const std::string& key, std::string_view data );
   std::string get_impl( const std::string& key );
   std::vector<std::string> list_impl( const std::string& prefix );
   BlobWithEtag get_with_etag_impl( const std::string& key );
   void remove_impl( const std::string& key );

   [[nodiscard]] static std::string etag_path( const std::string& key );
};

[[nodiscard]] std::string shared_state_dir();
