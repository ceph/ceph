// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "salad/include/operation/catalog_authority_status.h"

#include <cstdint>
#include <expected>

class DoutPrefixProvider;
class RGWRados;
struct RGWBucketInfo;

namespace rgw::sal {

class RadosStore;

} // namespace rgw::sal

namespace rgw::salad::attachment {

enum struct catalog_authority_admin_action : std::uint8_t {
  advance,
  abort
};

struct catalog_authority_admin_request final {
  catalog_authority_admin_action action =
    catalog_authority_admin_action::advance;
  operation::catalog_transition_identity transition;
  bool fleet_quiesced = false;
};

struct catalog_authority_admin_status final {
  operation::catalog_authority_status authority;
  bool bucket_enrolled = false;
};

auto inspect_catalog_authority(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket)
  -> std::expected<catalog_authority_admin_status, int>;

// Mutation is deliberately narrow: one call advances at most one durable
// protocol state while the operator keeps the compatible fleet quiesced:
auto manage_catalog_authority(
  const DoutPrefixProvider& dpp,
  rgw::sal::RadosStore& store,
  const RGWBucketInfo& bucket,
  catalog_authority_admin_request request)
  -> std::expected<catalog_authority_admin_status, int>;

} // namespace rgw::salad::attachment
