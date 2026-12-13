// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "operation/catalog_authority.h"

#include "common/async/yield_context.h"

#include <cstdint>
#include <optional>

class DoutPrefixProvider;
class RGWSI_BucketIndex_RADOS;
struct RGWBucketInfo;

namespace rgw::salad::attachment {

// Changes the backend-local generation on every current, target, and retained
// old RADOS index shard named by one quiesced bucket-layout observation:
int transition_rados_catalog_generation(
  const DoutPrefixProvider& dpp,
  optional_yield y,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  operation::catalog_execution_epoch execution,
  std::optional<std::uint64_t> expected_generation,
  std::optional<std::uint64_t> desired_generation,
  const std::optional<operation::prepared_catalog_generation>& preparation =
    std::nullopt);

// Prepare one fenced RADOS generation on every relevant index shard:
int prepare_rados_catalog_generation(
  const DoutPrefixProvider& dpp,
  optional_yield y,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  operation::catalog_execution_epoch execution,
  const operation::prepared_catalog_generation& preparation);

// Verify one active RADOS generation while advancing the execution fence:
int confirm_rados_catalog_generation(
  const DoutPrefixProvider& dpp,
  optional_yield y,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  operation::catalog_execution_epoch execution,
  operation::catalog_authority_generation generation);

// Disable any active RADOS catalog generation under this execution fence:
int disable_rados_catalog(
  const DoutPrefixProvider& dpp,
  optional_yield y,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  operation::catalog_execution_epoch execution);

} // namespace rgw::salad::attachment
