// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_ATTACHMENT_RADOS_FDB_OBJECT_METADATA_H
#define RGW_SALAD_ATTACHMENT_RADOS_FDB_OBJECT_METADATA_H

#include "operation/catalog_binding_cache.h"
#include "operation/metadata.h"
#include "operation/metadata_source_cut.h"
#include "salad/attachment/rados/rados_catalog_generation.h"
#include "salad/implementation/object_metadata_value.h"

#include "common/async/yield_context.h"

#include <chrono>
#include <expected>
#include <optional>
#include <stop_token>

class DoutPrefixProvider;
class RGWRados;

namespace rgw::salad {

struct authoritative_fdb_object_metadata final {
  operation::metadata_result<domain::rgw::object_metadata> metadata;
  std::optional<operation::metadata_source_pool> storage_pool;
};

// An empty value means that the selected catalog generation does not claim
// current-HEAD authority. Once it does, every error fails closed:
auto read_authoritative_fdb_object_metadata(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  operation::catalog_binding_cache& bindings,
  const attachment::catalog_binding_selection& selected,
  const operation::object_metadata_request& request,
  bool resolve_data_pool,
  std::chrono::steady_clock::duration timeout,
  std::stop_token cancellation = {},
  optional_yield y = null_yield) noexcept
  -> std::expected<std::optional<authoritative_fdb_object_metadata>, int>;

} // namespace rgw::salad

#endif
