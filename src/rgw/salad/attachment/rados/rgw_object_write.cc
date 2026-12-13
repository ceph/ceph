// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_object_write.h"
#include "salad/implementation/diagnostics.h"
#include "salad/implementation/mutation.h"

#include "common/dout_fmt.h"
#include "driver/rados/rgw_bucket.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_putobj_processor.h"
#include "rgw_aio_throttle.h"
#include "rgw_bucket_sync.h"
#include "salad/attachment/serve.h"
#include "salad/include/plumbing/rgw_bridge.h"
#include "services/svc_zone.h"

#include <cerrno>
#include <concepts>
#include <limits>
#include <memory>
#include <type_traits>
#include <utility>
#include <variant>

namespace rgw::salad::integration {

namespace putobj = rgw::putobj;

namespace detail {

struct rados_object_write_state final
{
  using processor_type = std::variant<putobj::AtomicObjectProcessor, putobj::AppendObjectProcessor>;

  RGWObjectCtx context {nullptr};
  rgw_obj object;
  std::string etag;
  std::uint64_t accounted_size = 0;

  std::unique_ptr<Aio> throttle;
  processor_type processor;
  rgw::mutation_state mutation = rgw::mutation_state::not_committed;
  data::byte_count size = 0;

 public:
  rados_object_write_state(
    const DoutPrefixProvider& dpp,
    RGWRados& rados,
    RGWBucketInfo& bucket,
    const rgw_obj_key& key,
    const ACLOwner& owner,
    const rgw_placement_rule& tail_placement,
    const std::uint64_t olh_epoch,
    const std::string& operation_tag,
    jspan_context& trace,
    const std::optional<std::uint64_t> append_position,
    const optional_yield y)
    : object(bucket.bucket, key),
      throttle(rgw::make_throttle(
        rados.ctx()->_conf->rgw_put_obj_min_window_size, y)),
      processor(append_position
        ? processor_type {
            std::in_place_type<putobj::AppendObjectProcessor>,
            throttle.get(), &rados, bucket, &tail_placement, owner, context,
            object, operation_tag, *append_position, &accounted_size, &dpp, y, trace, &etag}
        : processor_type {
            std::in_place_type<putobj::AtomicObjectProcessor>,
            throttle.get(), &rados, bucket, &tail_placement, owner, context,
            object, olh_epoch, operation_tag, &dpp, y, trace})
  {}
};

struct rados_object_write_session_factory final
{
  static auto prepare(const DoutPrefixProvider& dpp, RGWRados& rados,
                       const rados_object_write_request& request,
                       std::optional<std::uint64_t> append_position,
                       std::uint64_t *observed_size, optional_yield y) noexcept
    -> std::expected<rados_object_write_session, int>;
};

operation::object_write_result finish_write(
  std::unique_ptr<rados_object_write_state> state,
  const ceph::real_time mtime,
  const bool canceled,
  const int ret) noexcept
{
  const auto superseded = canceled && 0 <= ret &&
    rgw::mutation_state::not_committed == state->mutation;
  const auto outcome = domain::rgw::mutation_outcome_for(state->mutation, ret);
  if (!outcome && !superseded) {
    return std::unexpected {outcome.error()};
  }

  return operation::object_write_receipt {
    .object = plumbing::rgw_bridge::object_identity_for(
      std::move(state->object)),
    .mtime = plumbing::rgw_bridge::convert_time(mtime),
    .etag = std::move(state->etag),
    .size = state->size,
    .disposition = outcome
      ? operation::object_write_disposition::committed
      : operation::object_write_disposition::superseded,
    .post_commit_error = outcome ? *outcome : std::nullopt
  };
}

} // namespace detail

bool supports_rados_object_write(
  const RGWRados& rados,
  const object_write_route_features features) noexcept
{
  return supports_object_write_route(features) &&
         !rados.svc.zone->need_to_log_data();
}

void generate_rados_object_instance(
  RGWRados& rados,
  rgw_obj_key& object) noexcept
{
  rados.gen_rand_obj_instance_name(&object);
}

int check_rados_object_write_quota(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  RGWQuota& quota,
  const std::uint64_t size,
  const optional_yield y) noexcept
try
{
  return rados.check_quota(
    &dpp, bucket.owner, bucket.bucket, quota, size, y);
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad quota check failed");

  return -EIO;
 }

auto rados_bucket_exports_object(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const std::string& object,
  const RGWObjTags& tags,
  const optional_yield y) noexcept -> std::expected<bool, int>
try
{
  RGWBucketSyncPolicyHandlerRef policy;
  const auto ret = rados.ctl.bucket->get_sync_policy_handler(
    std::nullopt, bucket.bucket, &policy, y, &dpp);

  if (ret < 0) {
    return std::unexpected {ret};
  }

  return policy && policy->bucket_exports_object(object, tags);
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad sync-policy lookup failed");

  return std::unexpected {-EIO};
 }

rados_object_write_session::rados_object_write_session(
  std::unique_ptr<detail::rados_object_write_state> state) noexcept
  : state(std::move(state))
{
}

rados_object_write_session::rados_object_write_session(
  rados_object_write_session&&) noexcept = default;

rados_object_write_session::~rados_object_write_session() = default;

rados_object_write_session& rados_object_write_session::operator=(
  rados_object_write_session&&) noexcept = default;

int rados_object_write_session::process(
  buffer::list&& data, const std::uint64_t offset)
{
  return std::visit([&data, offset](auto& processor) {
    return processor.process(std::move(data), offset);
  }, state->processor);
}

void rados_object_write_session::set_compressed() noexcept
{
  state->context.set_compressed(state->object);
}

operation::object_write_result rados_object_write_session::complete(
  const DoutPrefixProvider& dpp,
  const rados_object_write_completion& completion) && noexcept
try
{
  if (!state) {
    return std::unexpected {operation::object_write_error {
      .code = -EINVAL,
      .kind = operation::mutation_failure_kind::not_committed
    }};
  }

  // Append supplies its combined ETag before publishing the head.
  if (std::holds_alternative<putobj::AtomicObjectProcessor>(state->processor)) {
    state->etag = completion.etag;
  }
  if (completion.size > std::numeric_limits<data::byte_count>::max() - state->accounted_size) {
    return detail::finish_write(std::move(state), ceph::real_time {}, false, -EFBIG);
  }
  state->size = state->accounted_size + completion.size;

  ceph::real_time mtime;
  bool canceled = false;
  const auto ret = std::visit([&completion, &mtime, &canceled, this](auto& processor) {
    return processor.complete(
      completion.size, completion.etag, &mtime, completion.set_mtime,
      completion.attrs, completion.checksum, completion.delete_at,
      completion.if_match, completion.if_none_match,
      completion.user_data ? &completion.user_data->get() : nullptr,
      nullptr, &canceled, completion.context, completion.log_operation,
      &state->mutation);
  }, state->processor);

  return detail::finish_write(std::move(state), mtime, canceled, ret);
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad object write failed");

  return detail::finish_write(
    std::move(state), ceph::real_time {}, false, -EIO);
 }

auto detail::rados_object_write_session_factory::prepare(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_object_write_request& request,
  const std::optional<std::uint64_t> append_position,
  std::uint64_t *observed_size,
  const optional_yield y) noexcept
  -> std::expected<rados_object_write_session, int>
try
{
#ifdef __cpp_contracts
 contract_assert(!request.object.empty());
#else
 ceph_assert(!request.object.empty());
#endif

  auto state = std::make_unique<rados_object_write_state>(
    dpp, rados, request.bucket, request.object, request.owner,
    request.tail_placement, request.olh_epoch, request.operation_tag,
    request.trace, append_position, y);
  const auto ret = std::visit(
    [y, &request](auto& processor) {
      if constexpr (std::same_as<std::remove_cvref_t<decltype(processor)>, putobj::AtomicObjectProcessor>) {
        return processor.prepare(y, request.expected_head_version);
      }
      if constexpr (std::same_as<std::remove_cvref_t<decltype(processor)>, putobj::AppendObjectProcessor>) {
        return request.expected_head_version ? -ENOTSUP : processor.prepare(y);
      }
    }, state->processor);
  if (observed_size) {
    *observed_size = state->accounted_size;
  }

  if (ret < 0) {
    return std::unexpected {ret};
  }

  if (append_position) {
    ldpp_dout_fmt(&dpp, 20, "SALad native append: object={} position={}",
                  request.object, *append_position);
  }
  return rados_object_write_session {std::move(state)};
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad object-write preparation failed");

  return std::unexpected {-EIO};
 }

auto prepare_rados_object_write(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const rados_object_write_request& request, const optional_yield y) noexcept
  -> std::expected<rados_object_write_session, int>
{
  return detail::rados_object_write_session_factory::prepare(
    dpp, rados, request, std::nullopt, nullptr, y);
}

auto prepare_rados_object_write(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const rados_object_write_request& request,
  const std::uint64_t position, std::uint64_t& observed_size, const optional_yield y) noexcept
  -> std::expected<rados_object_write_session, int>
{
  return detail::rados_object_write_session_factory::prepare(
    dpp, rados, request, position, &observed_size, y);
}

} // namespace rgw::salad::integration
