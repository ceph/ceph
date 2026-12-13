// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_IMPLEMENTATION_REQUEST_PREPARATION_H
#define RGW_SALAD_IMPLEMENTATION_REQUEST_PREPARATION_H

#include "salad/attachment/rados/rgw_object_metadata_route.h"

#include <expected>
#include <optional>

class RGWOp;
struct req_state;
struct rgw_bucket;

namespace rgw::salad::integration {

struct multipart_route_features;
struct object_write_route_features;
struct object_copy_route_features;

// Read S3 write headers into the existing request policy and placement facts:
void prepare_s3_write_headers(req_state& state);

// Candidacy defers provider construction; it grants no execution permission:
[[nodiscard]] bool native_object_candidate(const req_state& state) noexcept;

[[nodiscard]] auto multipart_route_features_for(const req_state& state) noexcept
  -> multipart_route_features;
[[nodiscard]] bool uses_vault_managed_bucket_key(const req_state& state) noexcept;
[[nodiscard]] auto object_write_route_features_for(const req_state& state) noexcept
  -> object_write_route_features;
[[nodiscard]] auto object_copy_route_features_for(const req_state& state, bool local_source,
  bool copy_if_newer = false) noexcept -> object_copy_route_features;
[[nodiscard]] auto object_metadata_route_features_for(RGWOp& op, const req_state& state)
  -> std::optional<object_metadata_route_features>;

enum struct resource_preparation {
  declined,
  retained,
  observed
};

// Retain existing facts or observe the requested bucket without a provider
// Only a new observation can require the enclosing remote-copy handoff:
[[nodiscard]] auto prepare_rados_request_resources(RGWOp& op, req_state& state,
  const rgw_bucket& requested, optional_yield y) -> std::expected<resource_preparation, int>;

} // namespace rgw::salad::integration

#endif
