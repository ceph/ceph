// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "model/data.h"
#include "operation/catalog_authority_io.h"

#include "common/async/yield_context.h"
#include "include/rados/librados.hpp"

#include <chrono>
#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>

class DoutPrefixProvider;

namespace rgw::salad::integration {

// This move-only claim makes authority writes conditional on the matching
// RADOS lock and supplies the durable epoch which fences backend work:
class rados_catalog_authority_execution final {
  const DoutPrefixProvider& dpp;
  optional_yield y;
  librados::IoCtx io;
  std::string object;
  std::string cookie;
  operation::catalog_execution_epoch epoch;
  bool owns_lock = true;

  rados_catalog_authority_execution(
    const DoutPrefixProvider& dpp,
    optional_yield y,
    const librados::IoCtx& domain_root,
    std::string object,
    std::string cookie,
    operation::catalog_execution_epoch epoch);

  void require_owned() const;

  friend class rados_catalog_authority_storage;

 public:
  rados_catalog_authority_execution(
    rados_catalog_authority_execution&& other) noexcept;
  rados_catalog_authority_execution(
    const rados_catalog_authority_execution&) = delete;

  ~rados_catalog_authority_execution();

  rados_catalog_authority_execution& operator=(
    rados_catalog_authority_execution&&) = delete;
  rados_catalog_authority_execution& operator=(
    const rados_catalog_authority_execution&) = delete;

  [[nodiscard]] operation::catalog_execution_epoch execution_epoch() const
  {
    require_owned();

    return epoch;
  }

  auto read_catalog_authority()
    -> std::optional<operation::catalog_authority_storage_value>;

  auto commit_catalog_authority(
    std::optional<std::uint64_t> expected_version,
    const operation::validated::catalog_authority& authority)
    -> std::optional<std::uint64_t>;

  [[nodiscard]] int release();
};

// Ordinary reads need no lock. acquire_execution() returns the only production
// adapter which may write this bucket's central authority-control record:
class rados_catalog_authority_storage final {
  const DoutPrefixProvider& dpp;
  optional_yield y;
  librados::IoCtx io;
  std::string object;

 public:
  rados_catalog_authority_storage(
    const DoutPrefixProvider& dpp,
    optional_yield y,
    const librados::IoCtx& domain_root,
    std::string_view zone,
    const data::bucket_identity& bucket);

  auto read_catalog_authority()
    -> std::optional<operation::catalog_authority_storage_value>;

  auto acquire_execution(std::chrono::milliseconds duration)
    -> std::expected<rados_catalog_authority_execution, int>;
};

using rados_catalog_binding = operation::catalog_authority_binding<
  operation::rados_catalog_store>;

auto rados_catalog_binding_for(
  const operation::validated::catalog_authority& authority)
  -> std::expected<rados_catalog_binding, int>;

} // namespace rgw::salad::integration
