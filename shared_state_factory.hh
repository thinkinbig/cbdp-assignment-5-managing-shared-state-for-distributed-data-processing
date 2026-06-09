#pragma once

#include "azure_shared_state.hh"
#include "etcd_shared_state.hh"
#include "local_shared_state.hh"

#include <variant>

/// The set of shared-state backends, selected at runtime. Each backend holds a
/// std::mutex (stats) and is therefore non-movable, so the variant must be
/// constructed in place via std::in_place_type; see make_any_shared_state.
using AnySharedState = std::variant<LocalFileSharedState, AzureBlobSharedState, EtcdSharedState>;

/// Build the backend selected by environment variables (etcd > Azure > local).
/// Returned by value: guaranteed copy elision constructs the variant directly
/// at the call site, so no move of the non-movable backend is needed.
[[nodiscard]] AnySharedState make_any_shared_state();
