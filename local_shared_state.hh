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

   [[nodiscard]] Result<> reset();
   [[nodiscard]] Result<> put( const std::string& key, std::string_view data );
   [[nodiscard]] Result<std::string> get( const std::string& key );
   [[nodiscard]] Result<std::vector<std::string>> list( const std::string& prefix );
   [[nodiscard]] Result<> put_if_absent( const std::string& key, std::string_view data );
   [[nodiscard]] Result<> put_if_match( const std::string& key, std::string_view data, std::string_view etag );
   [[nodiscard]] Result<BlobWithEtag> get_with_etag( const std::string& key );
   [[nodiscard]] Result<> remove( const std::string& key );

private:
   [[nodiscard]] static std::string etag_path( const std::string& key );
};

[[nodiscard]] std::string shared_state_dir();
