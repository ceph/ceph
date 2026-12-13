// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rados_catalog_transition.h"

#include "cls/rgw/cls_rgw_client.h"
#include "driver/rados/shard_io.h"
#include "services/svc_bi_rados.h"

#include "common/async/blocked_completion.h"
#include "common/errno.h"
#include "include/rados/librados.hpp"
#include "rgw_asio_thread.h"
#include "rgw_bucket_layout.h"
#include "rgw_common.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <ranges>
#include <set>
#include <string>
#include <utility>

namespace rgw::salad::attachment {

static_assert(
  operation::maximum_catalog_revision_bytes ==
    rgw_cls_salad_catalog_preparation::maximum_source_revision_bytes);

namespace {

class catalog_generation_writer final
  : public rgwrados::shard_io::RadosWriter {
  operation::catalog_execution_epoch execution;
  std::optional<std::uint64_t> expected_generation;
  std::optional<std::uint64_t> desired_generation;
  std::optional<rgw_cls_salad_catalog_preparation> preparation;
  bool unconditional_disable;

 public:
  catalog_generation_writer(
    const DoutPrefixProvider& dpp,
    boost::asio::any_io_executor executor,
    librados::IoCtx& io,
    const operation::catalog_execution_epoch execution,
    const std::optional<std::uint64_t> expected_generation,
    const std::optional<std::uint64_t> desired_generation,
    std::optional<rgw_cls_salad_catalog_preparation> preparation,
    const bool unconditional_disable)
    : RadosWriter(dpp, std::move(executor), io),
      execution(execution),
      expected_generation(expected_generation),
      desired_generation(desired_generation),
      preparation(std::move(preparation)),
      unconditional_disable(unconditional_disable)
  {}

  void prepare_write(
    int,
    librados::ObjectWriteOperation& operation) override
  {
    cls_rgw_bucket_salad_catalog_transition(
      operation, expected_generation, desired_generation, execution.value,
      preparation, unconditional_disable);
  }

  void add_prefix(std::ostream& out) const override
  {
    out << "transition RADOS catalog generations: ";
  }
};

int add_layout_objects(
  const DoutPrefixProvider& dpp,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  const rgw::bucket_index_layout_generation& layout,
  librados::IoCtx& index_pool,
  std::set<std::string>& objects)
{
  if (rgw::BucketIndexType::Normal != layout.layout.type) {
    return -ENOTSUP;
  }

  std::map<int, std::string> layout_objects;
  const auto result = bucket_index.open_bucket_index(
    &dpp, bucket, std::nullopt, layout, &index_pool, &layout_objects, nullptr);

  if (result < 0) {
    return result;
  }

  for (auto& object : layout_objects | std::views::values) {
    objects.emplace(std::move(object));
  }

  return 0;
}

int collect_catalog_objects(
  const DoutPrefixProvider& dpp,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  librados::IoCtx& index_pool,
  std::map<int, std::string>& indexed_objects)
{
  std::set<std::string> objects;
  auto result = add_layout_objects(
    dpp, bucket_index, bucket, bucket.layout.current_index,
    index_pool, objects);

  if (result < 0) {
    return result;
  }

  if (bucket.layout.target_index) {
    result = add_layout_objects(
      dpp, bucket_index, bucket, *bucket.layout.target_index,
      index_pool, objects);

    if (result < 0) {
      return result;
    }
  }

  for (const auto& log : bucket.layout.logs) {
    switch (log.layout.type) {
    default:
      return -EIO;
    case rgw::BucketLogType::Deleted:
      continue;
    case rgw::BucketLogType::FIFO:
      // FIFO bilogs are separate replication logs, not catalog rows:
      continue;
    case rgw::BucketLogType::InIndex:
      break;
    }

    result = add_layout_objects(
      dpp, bucket_index, bucket, rgw::log_to_index_layout(log),
      index_pool, objects);

    if (result < 0) {
      return result;
    }
  }

  if (static_cast<std::size_t>(std::numeric_limits<int>::max()) <
      std::size(objects)) {
    return -EOVERFLOW;
  }

  auto index = 0;

  for (auto& object : objects) {
    indexed_objects.emplace(index, std::move(object));
    ++index;
  }

  return 0;
}

} // namespace

static int write_rados_catalog_generation(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  const operation::catalog_execution_epoch execution,
  const std::optional<std::uint64_t> expected_generation,
  const std::optional<std::uint64_t> desired_generation,
  const std::optional<operation::prepared_catalog_generation>& preparation,
  const bool unconditional_disable)
{
  operation::validate_catalog_execution_epoch(execution);
  std::optional<rgw_cls_salad_catalog_preparation> cls_preparation;

  if (preparation) {
    operation::validate_prepared_catalog_generation(*preparation);
    cls_preparation = rgw_cls_salad_catalog_preparation {
      .transition = preparation->transition.value,
      .generation = preparation->generation.value,
      .source_revision = preparation->source_revision.bytes,
      .current_head = preparation->current_head
    };
  }

  librados::IoCtx index_pool;
  std::map<int, std::string> objects;
  const auto collected = collect_catalog_objects(
    dpp, bucket_index, bucket, index_pool, objects);

  if (collected < 0) {
    return collected;
  }

  const auto maximum_concurrent =
    std::max(std::size_t {1},
             dpp.get_cct()->_conf->rgw_bucket_index_max_aio);
  boost::system::error_code error;

  if (y) {
    auto yield = y.get_yield_context();
    auto writer = catalog_generation_writer {
      dpp, yield.get_executor(), index_pool,
      execution, expected_generation, desired_generation, cls_preparation,
      unconditional_disable
    };

    rgwrados::shard_io::async_writes(
      writer, objects, maximum_concurrent, yield[error]);

    return ceph::from_error_code(error);
  }

  auto executor = boost::asio::make_strand(boost::asio::system_executor {});
  auto writer = catalog_generation_writer {
    dpp, executor, index_pool,
    execution, expected_generation, desired_generation,
    std::move(cls_preparation), unconditional_disable
  };

  maybe_warn_about_blocking(&dpp);
  rgwrados::shard_io::async_writes(
    writer, objects, maximum_concurrent, ceph::async::use_blocked[error]);

  return ceph::from_error_code(error);
}

int transition_rados_catalog_generation(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  const operation::catalog_execution_epoch execution,
  const std::optional<std::uint64_t> expected_generation,
  const std::optional<std::uint64_t> desired_generation,
  const std::optional<operation::prepared_catalog_generation>& preparation)
{
  return write_rados_catalog_generation(
    dpp, y, bucket_index, bucket, execution,
    expected_generation, desired_generation, preparation, false);
}

int prepare_rados_catalog_generation(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  const operation::catalog_execution_epoch execution,
  const operation::prepared_catalog_generation& preparation)
{
  return transition_rados_catalog_generation(
    dpp, y, bucket_index, bucket, execution,
    std::nullopt, std::nullopt, preparation);
}

int confirm_rados_catalog_generation(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  const operation::catalog_execution_epoch execution,
  const operation::catalog_authority_generation generation)
{
  return transition_rados_catalog_generation(
    dpp, y, bucket_index, bucket, execution,
    generation.value, generation.value);
}

int disable_rados_catalog(
  const DoutPrefixProvider& dpp,
  const optional_yield y,
  RGWSI_BucketIndex_RADOS& bucket_index,
  const RGWBucketInfo& bucket,
  const operation::catalog_execution_epoch execution)
{
  return write_rados_catalog_generation(
    dpp, y, bucket_index, bucket, execution,
    std::nullopt, std::nullopt, std::nullopt, true);
}

} // namespace rgw::salad::attachment
