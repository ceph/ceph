// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rados_metadata_source_change.h"

#include "salad/attachment/rados/rgw_bucket_source.h"
#include "salad/integration/rados_metadata_source_lifecycle.h"

#include "services/svc_zone.h"

#include "common/dout.h"
#include "rgw_common.h"
#include "rgw_zone.h"

#include <cerrno>
#include <exception>
#include <expected>
#include <functional>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

#define dout_subsys ceph_subsys_rgw

namespace rgw::salad::attachment {

namespace {

namespace integration = rgw::salad::integration;
namespace operation = rgw::salad::operation;
using lifecycle_failure_kind =
  operation::metadata_source_lifecycle_failure_kind;

bool metadata_source_enabled(const CephContext& cct)
{
  return cct._conf.get_val<bool>("rgw_salad_metadata_journal");
}

bool lifecycle_enabled(
  const CephContext& cct,
  const RGWBucketInfo& bucket)
{
  return metadata_source_enabled(cct) && !bucket.is_indexless() && !bucket.is_vector();
}

int report_failure(
  const DoutPrefixProvider& dpp,
  const operation::metadata_source_lifecycle_failure& failure)
{
  ldpp_dout(&dpp, 0) << "ERROR: SALad metadata source lifecycle: "
                    << failure.reason << dendl;

  return integration::metadata_source_lifecycle_errno(failure.kind);
}

int report_exception(
  const DoutPrefixProvider& dpp,
  const std::exception& error)
{
  ldpp_dout(&dpp, 0) << "ERROR: SALad metadata source lifecycle: "
                    << error.what() << dendl;

  return -EIO;
}

integration::rados_metadata_source_lifecycle make_lifecycle(
  CephContext& cct,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  optional_yield yield)
{
  const auto& zone = zone_service.get_zone_params();

  return {rados, zone.domain_root, zone.get_pool(&cct), zone.get_id(), yield};
}

} // namespace

struct rados_metadata_source_change::state final {
  enum struct completion {
    write,
    removal
  };

  integration::rados_metadata_source_lifecycle lifecycle;
  integration::rados_metadata_source_transition transition;
  completion action;
};

// Once begin succeeds, publishing the prepared transition must not throw:
static_assert(std::is_nothrow_move_assignable_v<
  integration::rados_metadata_source_transition>);

rados_metadata_source_change::rados_metadata_source_change(
  rados_metadata_source_change&&) noexcept = default;
rados_metadata_source_change::rados_metadata_source_change(
  std::unique_ptr<state> pending)
  : pending(std::move(pending))
{}

rados_metadata_source_change::~rados_metadata_source_change() = default;

int validate_metadata_source_write(
  const CephContext& cct,
  const DoutPrefixProvider& dpp,
  const std::optional<std::reference_wrapper<const RGWBucketInfo>> previous,
  const RGWBucketInfo& intended)
{
  if (!metadata_source_enabled(cct) || (!intended.is_indexless() && !intended.is_vector()) ||
      !previous || previous->get().bucket != intended.bucket ||
      (previous->get().is_indexless() || previous->get().is_vector())) {
    return 0;
  }

  ldpp_dout(&dpp, 0) << "ERROR: SALad metadata source does not support "
                       "transition from a normal to an indexless bucket"
                    << dendl;

  return -EOPNOTSUPP;
}

auto rados_metadata_source_change::prepare_write(
  CephContext& cct,
  const DoutPrefixProvider& dpp,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const std::optional<std::reference_wrapper<
    const RGWBucketInfo>> previous,
  const RGWBucketInfo& intended,
  optional_yield yield)
  -> std::expected<rados_metadata_source_change, int>
try
{
  if (!lifecycle_enabled(cct, intended)) {
    return rados_metadata_source_change {nullptr};
  }

  if (previous && !changes_bucket_metadata_source(previous->get(), intended)) {
    return rados_metadata_source_change {nullptr};
  }

  auto lifecycle = make_lifecycle(cct, rados, zone_service, yield);
  std::optional<const RGWBucketInfo&> prior;

  if (previous && !previous->get().is_indexless() && !previous->get().is_vector() &&
      previous->get().bucket == intended.bucket) {
    prior = previous->get();
  }

  auto pending = std::make_unique<state>(
    std::move(lifecycle), integration::rados_metadata_source_transition {},
    state::completion::write);
  auto begun = pending->lifecycle.begin_write(prior, intended);

  if (!begun) {
    return std::unexpected {report_failure(dpp, begun.error())};
  }

  pending->transition = std::move(*begun);

  return rados_metadata_source_change {std::move(pending)};
}
catch (const std::exception& error)
{
  return std::unexpected {report_exception(dpp, error)};
}

auto rados_metadata_source_change::prepare_removal(
  CephContext& cct,
  const DoutPrefixProvider& dpp,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& current,
  optional_yield yield)
  -> std::expected<rados_metadata_source_change, int>
try
{
  if (!lifecycle_enabled(cct, current)) {
    return rados_metadata_source_change {nullptr};
  }

  auto lifecycle = make_lifecycle(cct, rados, zone_service, yield);
  auto pending = std::make_unique<state>(
    std::move(lifecycle), integration::rados_metadata_source_transition {},
    state::completion::removal);
  auto begun = pending->lifecycle.begin_removal(current);

  if (!begun) {
    return std::unexpected {report_failure(dpp, begun.error())};
  }

  pending->transition = std::move(*begun);

  return rados_metadata_source_change {std::move(pending)};
}
catch (const std::exception& error)
{
  return std::unexpected {report_exception(dpp, error)};
}

int complete_current_metadata_source_write(
  CephContext& cct,
  const DoutPrefixProvider& dpp,
  librados::Rados& rados,
  RGWSI_Zone& zone_service,
  const RGWBucketInfo& current,
  optional_yield yield)
try
{
  if (!metadata_source_enabled(cct) ||
      0 == current.objv_tracker.read_version.ver) {
    return 0;
  }

  auto lifecycle = make_lifecycle(cct, rados, zone_service, yield);
  auto completed = lifecycle.complete_current_write(current);

  if (completed || lifecycle_failure_kind::not_found == completed.error().kind) {
    return 0;
  }

  return report_failure(dpp, completed.error());
}
catch (const std::exception& error)
{
  return report_exception(dpp, error);
}

int rados_metadata_source_change::complete(
  const DoutPrefixProvider& dpp, const RGWBucketInfo& current)
try
{
  if (!pending) {
    return 0;
  }

  auto completed = state::completion::removal == pending->action
    ? pending->lifecycle.confirm_removal(pending->transition)
    : pending->lifecycle.complete_write(pending->transition, current);

  if (completed) {
    pending.reset();

    return 0;
  }

  if (state::completion::write == pending->action &&
      lifecycle_failure_kind::transition_incomplete == completed.error().kind) {
    pending.reset();

    return 0;
  }

  return report_failure(dpp, completed.error());
}
catch (const std::exception& error)
{
  return report_exception(dpp, error);
}

} // namespace rgw::salad::attachment
