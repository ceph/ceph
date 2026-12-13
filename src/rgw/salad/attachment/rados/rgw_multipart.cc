// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_multipart.h"
#include "salad/implementation/diagnostics.h"
#include "salad/implementation/mutation.h"

#include "common/dout_fmt.h"
#include "driver/rados/rgw_multipart.h"
#include "driver/rados/rgw_rados.h"
#include "include/ceph_assert.h"
#include "rgw_tracer.h"
#include "salad/attachment/serve.h"
#include "salad/include/plumbing/rgw_bridge.h"
#include "services/svc_tier_rados.h"
#include "services/svc_zone.h"

#include <cerrno>
#include <chrono>
#include <memory>
#include <utility>

namespace rgw::salad::integration {

namespace detail {

struct rados_multipart_listing_state final {
  RGWRados& rados;
  RGWBucketInfo& bucket;
  RGWMPObj upload;
  RGWObjectCtx context {nullptr};
  RGWRados::Object metadata;
  RGWRados::Object::Read reading;
  std::optional<const RGWObjState&> selected_metadata;

  rados_multipart_listing_state(
    RGWRados& rados, const rados_multipart_target& target)
    : rados(rados),
      bucket(target.bucket),
      upload(target.object.name, target.upload_id),
      metadata(&rados, bucket, context,
               rgw::multipart::multipart_metadata_object(bucket, upload)),
      reading(&metadata)
  {
    metadata.set_versioning_disabled(true);
    context.set_prefetch_data(metadata.get_obj());
  }
};

struct rados_multipart_listing_session_factory final {
  static rados_multipart_listing_session bind(
    std::unique_ptr<rados_multipart_listing_state> state)
  {
    return rados_multipart_listing_session {std::move(state)};
  }
};

struct rados_multipart_complete_state final {
  RGWRados& rados;
  RGWBucketInfo& bucket;
  RGWMPObj upload;
  rgw_obj metadata;
  rgw::multipart::multipart_metadata_lock lock;
  RGWObjectCtx context {nullptr};
  std::optional<rgw::multipart::multipart_upload_state> upload_state;

  rados_multipart_complete_state(
    const DoutPrefixProvider& dpp,
    RGWRados& rados,
    RGWBucketInfo& bucket,
    const rgw_obj_key& object,
    std::string upload_id,
    boost::asio::any_io_executor executor,
    const optional_yield y)
    : rados(rados),
      bucket(bucket),
      upload(object.name, std::move(upload_id)),
      metadata(rgw::multipart::multipart_metadata_object(bucket, upload)),
      lock(
        dpp, rados, bucket, metadata, "RGWCompleteMultipart",
        std::move(executor), y)
  {
  }
};

struct rados_multipart_complete_session_factory final {
  static rados_multipart_complete_session bind(
    std::unique_ptr<rados_multipart_complete_state> state)
  {
    return rados_multipart_complete_session {std::move(state)};
  }
};

struct rados_multipart_part_state final {
  rgw_obj object;
  std::string upload_id;
  rgw::multipart::multipart_upload_state upload;
  jspan_context upload_trace {false, false};
  rgw::multipart::multipart_part_write_session writer;
  std::uint32_t part_number = 0;

  rados_multipart_part_state(
    const DoutPrefixProvider& dpp,
    RGWRados& rados,
    RGWBucketInfo& bucket,
    const rgw_obj_key& key,
    std::string upload_id,
    const ACLOwner& owner,
    const std::uint32_t part_number,
    const std::string& part_number_text,
    jspan_context& trace,
    rgw::multipart::multipart_upload_state upload,
    const optional_yield y)
    : object(bucket.bucket, key),
      upload_id(std::move(upload_id)),
      upload(std::move(upload)),
      writer(
        dpp, rados, bucket, key, this->upload_id, owner,
        this->upload.information.dest_placement, part_number,
        part_number_text, trace, y),
      part_number(part_number)
  {
    extract_span_context(this->upload.attrs, upload_trace);
  }
};

struct rados_multipart_part_session_factory final {
  static rados_multipart_part_session bind(
    std::unique_ptr<rados_multipart_part_state> state)
  {
    return rados_multipart_part_session {std::move(state)};
  }
};

} // namespace detail

bool supports_rados_multipart_route(
  const RGWRados& rados, const multipart_route_features features) noexcept
{
  return supports_multipart_route(features) &&
         !rados.svc.zone->need_to_log_data();
}

auto read_rados_multipart_destination_tags(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  RGWBucketInfo& bucket, const rgw_obj_key& object, const optional_yield y) noexcept
  -> std::expected<std::optional<ceph::buffer::list>, int>
try
{
  RGWObjectCtx context {nullptr};
  const rgw_obj destination {bucket.bucket, object};
  context.set_atomic(destination, true);
  RGWObjStateManifest *observed = nullptr;
  const auto ret = rados.get_obj_state(
    &dpp, &context, bucket, destination, &observed, true, y);
  if (-ENOENT == ret) {
    return std::nullopt;
  }
  if (ret < 0) {
    return std::unexpected {ret};
  }
  if (!observed) {
    return std::unexpected {-EIO};
  }
  if (!observed->state.exists || observed->state.is_dm) {
    return std::nullopt;
  }
  const auto tags = observed->state.attrset.find(RGW_ATTR_TAGS);
  if (tags == observed->state.attrset.end()) {
    return std::nullopt;
  }
  return std::optional {tags->second};
}
catch (...)
{
  ldpp_dout_fmt(&dpp, 5, "SALad multipart destination tag read failed");
  return std::unexpected {-EIO};
}

auto initiate_rados_multipart(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_multipart_init_request& request,
  const optional_yield y) noexcept
  -> operation::multipart_upload_result
try
{
 #ifdef __cpp_contracts
  contract_assert(!request.object.empty());
 #else
  ceph_assert(!request.object.empty());
 #endif

  const multipart_upload_info information {
    .dest_placement = request.placement,
    .obj_retention_exist = request.retention.has_value(),
    .obj_legal_hold_exist = request.legal_hold.has_value(),
    .obj_retention = request.retention.value_or(RGWObjectRetention {}),
    .obj_legal_hold = request.legal_hold.value_or(RGWObjectLegalHold {}),
    .cksum_type = request.checksum,
    .cksum_flags = request.checksum_flags
  };
  auto receipt_object = plumbing::rgw_bridge::object_identity_for(
    request.bucket.bucket, request.object);
  auto result = rgw::multipart::initiate_multipart_upload(
    dpp, rados, request.bucket, request.object, request.owner,
    request.actor, information, request.attrs, request.trace, y);

  const auto outcome = domain::rgw::mutation_outcome_for(result.mutation, result.code);
  if (!outcome) {
    return std::unexpected {outcome.error()};
  }

  return operation::multipart_upload_receipt {
    .object = std::move(receipt_object),
    .mtime = plumbing::rgw_bridge::convert_time(result.mtime),
    .upload_id = std::move(result.upload_id),
    .post_commit_error = *outcome
  };
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad multipart initiation failed");

  return std::unexpected {operation::multipart_upload_error {
    .code = -EIO,
    .kind = operation::mutation_failure_kind::not_committed
  }};
 }

std::string multipart_upload_metadata_name(const rados_multipart_target& target)
{
  return RGWMPObj {target.object.name, target.upload_id}.get_meta();
}

bool rados_multipart_target_is_delete_marker(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const rados_multipart_target& target, const optional_yield y)
{
  RGWObjectCtx context {nullptr};
  RGWObjStateManifest *metadata = nullptr;
  const rgw_obj destination {target.bucket.bucket, target.object};
  std::ignore = rados.get_obj_state(
    &dpp, &context, target.bucket, destination, &metadata, true, y);

  return metadata && metadata->state.is_dm;
}

rados_multipart_listing_session::rados_multipart_listing_session(
  std::unique_ptr<detail::rados_multipart_listing_state> state) noexcept
  : state(std::move(state))
{
}

rados_multipart_listing_session::rados_multipart_listing_session(
  rados_multipart_listing_session&&) noexcept = default;

rados_multipart_listing_session::~rados_multipart_listing_session() = default;

rados_multipart_listing_session& rados_multipart_listing_session::operator=(
  rados_multipart_listing_session&&) noexcept = default;

detail::rados_multipart_listing_state&
rados_multipart_listing_session::bound_state() const noexcept
{
#ifdef __cpp_contracts
  contract_assert(state && state->selected_metadata);
#else
  ceph_assert(state && state->selected_metadata);
#endif

  return *state;
}

auto rados_multipart_listing_session::attrs() const& noexcept
  -> const std::map<std::string, ceph::buffer::list>&
{
  return bound_state().selected_metadata->attrset;
}

auto prepare_rados_multipart_listing(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_multipart_target& target,
  const optional_yield y) noexcept
  -> std::expected<rados_multipart_listing_session, int>
try
{
#ifdef __cpp_contracts
 contract_assert(!target.object.empty() && !std::empty(target.upload_id));
#else
 ceph_assert(!target.object.empty() && !std::empty(target.upload_id));
#endif

  auto state = std::make_unique<detail::rados_multipart_listing_state>(rados, target);
  const auto ret = state->reading.prepare(y, &dpp);

  if (ret < 0) {
    return std::unexpected {ret};
  }

  state->selected_metadata = state->context.get_state(state->metadata.get_obj())->state;

  return detail::rados_multipart_listing_session_factory::bind(std::move(state));
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad multipart listing preparation failed");

  return std::unexpected {-EIO};
 }

auto rados_multipart_listing_session::list_parts(
  const DoutPrefixProvider& dpp,
  const std::uint32_t max_parts, const std::uint32_t marker,
  const optional_yield y) noexcept
  -> std::expected<operation::multipart_part_page, int>
try
{
  auto& listing = bound_state();
  buffer::list encoded;
  const auto ret = listing.reading.read(
    0, listing.rados.ctx()->_conf->rgw_max_chunk_size, encoded, y, &dpp);

  if (-ENOENT == ret) {
    return std::unexpected {-ERR_NO_SUCH_UPLOAD};
  }

  if (ret < 0) {
    return std::unexpected {ret};
  }

  if (0 == encoded.length()) {
    return std::unexpected {-ERR_NO_SUCH_UPLOAD};
  }

  multipart_upload_info information;
  auto position = std::cbegin(encoded);
  decode(information, position);

  operation::multipart_part_page result {
    .storage_class = information.dest_placement.get_storage_class()
  };

  const auto& checksum = rgw::cksum::Cksum::checksums[
    std::to_underlying(information.cksum_type)];
  if (checksum.aws()) {
    result.checksum = operation::multipart_checksum_spec {
      .algorithm = checksum.name_uc,
      .type = std::get<1>(rgw::cksum::get_part_checksum_type(information.cksum_flags))
    };
  }

  auto native_page = rgw::multipart::read_multipart_parts(
    dpp, listing.rados, listing.bucket, listing.upload, max_parts, marker, y);

  if (!native_page) {
    return std::unexpected {native_page.error()};
  }

  result.next_marker = native_page->next_marker;
  result.truncated = native_page->truncated;
  result.parts.reserve(std::size(native_page->parts));

  for (auto& [part_number, part] : native_page->parts) {
    std::optional<operation::multipart_checksum> checksum;

    if (part.cksum && part.cksum->aws()) {
      checksum = operation::multipart_checksum {
        .element = part.cksum->element_name(),
        .value = part.cksum->to_armor()
      };
    }

    result.parts.push_back(operation::multipart_part {
      .mtime = plumbing::rgw_bridge::convert_time(part.modified),
      .etag = std::move(part.etag),
      .checksum = std::move(checksum),
      .size = part.accounted_size,
      .number = part_number
    });
  }

  return result;
}
catch (const buffer::error& error)
{
  ldpp_dout_fmt(&dpp, 0, "failed to decode multipart listing: {}",
                error.what());

  return std::unexpected {-EIO};
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad multipart listing failed");

  return std::unexpected {-EIO};
 }

auto abort_rados_multipart(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_multipart_target& target,
  const optional_yield y) noexcept
  -> operation::multipart_abort_result
try
{
#ifdef __cpp_contracts
 contract_assert(!target.object.empty() && !std::empty(target.upload_id) && y);
#else
 ceph_assert(!target.object.empty() && !std::empty(target.upload_id) && y);
#endif

  const RGWMPObj upload {target.object.name, target.upload_id};
  auto receipt_object = plumbing::rgw_bridge::object_identity_for(
    target.bucket.bucket, target.object);
  auto receipt_upload_id = target.upload_id;
  const auto metadata =
    rgw::multipart::multipart_metadata_object(target.bucket, upload);
  auto lock = rgw::multipart::multipart_metadata_lock {
    dpp, rados, target.bucket, metadata, "RGWCompleteMultipart",
    y.get_yield_context().get_executor(), y
  };
  const auto duration = std::chrono::seconds(
    rados.ctx()->_conf.get_val<std::int64_t>("rgw_mp_lock_max_time"));
  const auto lock_result = lock.lock(duration);

  if (lock_result < 0) {
    const auto code = -ENOENT == lock_result
      ? -ERR_NO_SUCH_UPLOAD
      : lock_result;

    return std::unexpected {
      operation::multipart_abort_error {
        .code = code,
        .kind = operation::mutation_failure_kind::not_committed
      }
    };
  }

  const auto result = rgw::multipart::abort_multipart_upload(
    dpp, rados, target.bucket, upload, std::cref(lock), y);

  const auto outcome = domain::rgw::mutation_outcome_for(result.mutation, result.code);
  if (!outcome) {
    return std::unexpected {outcome.error()};
  }

  lock.disarm();

  return operation::multipart_abort_receipt {
    .object = std::move(receipt_object),
    .upload_id = std::move(receipt_upload_id),
    .post_commit_error = *outcome
  };
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad multipart abort failed");

  return std::unexpected {
    operation::multipart_abort_error {
      .code = -EIO,
      .kind = operation::mutation_failure_kind::indeterminate
    }
  };
 }

rados_multipart_complete_session::rados_multipart_complete_session(
  std::unique_ptr<detail::rados_multipart_complete_state> state) noexcept
  : state(std::move(state))
{
}

rados_multipart_complete_session::rados_multipart_complete_session(
  rados_multipart_complete_session&&) noexcept = default;

rados_multipart_complete_session::~rados_multipart_complete_session() = default;

rados_multipart_complete_session&
rados_multipart_complete_session::operator=(
  rados_multipart_complete_session&&) noexcept = default;

std::map<std::string, ceph::buffer::list>&
rados_multipart_complete_session::attrs() & noexcept
{
 #ifdef __cpp_contracts
  contract_assert(state && state->upload_state);
 #else
  ceph_assert(state && state->upload_state);
 #endif

  return state->upload_state->attrs;
}

rgw::cksum::Type
rados_multipart_complete_session::checksum_type() const noexcept
{
  ceph_assert(state && state->upload_state);

  return state->upload_state->information.cksum_type;
}

rados_multipart_complete_result rados_multipart_complete_session::complete(
  const DoutPrefixProvider& dpp,
  const rados_multipart_complete_request& request,
  jspan_context& trace,
  const optional_yield y) && noexcept
try
{
  if (!state || !state->upload_state || !state->lock.owns_lock()) {
    return std::unexpected {operation::multipart_complete_error {
      .code = -ERR_INTERNAL_ERROR,
      .kind = operation::mutation_failure_kind::not_committed
    }};
  }

  auto receipt_object = plumbing::rgw_bridge::object_identity_for(
    state->bucket.bucket, request.object);
  rgw_obj object {state->bucket.bucket, request.object};
  auto receipt_upload_id = state->upload.get_upload_id();
  auto completed = rgw::multipart::complete_multipart_upload(
    dpp, state->rados, state->bucket, state->upload,
    *state->upload_state,
    rgw::multipart::multipart_complete_request {
      .part_etags = request.part_etags,
      .attrs = attrs(),
      .context = state->context,
      .object = object,
      .owner = request.owner,
      .tag = request.tag,
      .supplied_checksum = request.supplied_checksum,
      .commit_lock = std::cref(state->lock),
      .if_match = request.if_match,
      .if_none_match = request.if_none_match,
      .olh_epoch = request.olh_epoch
    },
    trace, y);

  const auto outcome = domain::rgw::mutation_outcome_for(completed.mutation, completed.code);
  if (!outcome) {
    return std::unexpected {outcome.error()};
  }

  const auto cleanup = rgw::multipart::finish_multipart_upload(
    dpp, state->rados, state->bucket, state->upload, completed,
    state->lock, y);

  if (0 <= cleanup) {
    state->lock.disarm();
  }

  const auto post_commit_error = *outcome
    ? *outcome
    : cleanup < 0
      ? std::optional {cleanup}
      : std::nullopt;

  return rados_multipart_complete_receipt {
    .receipt = operation::multipart_complete_receipt {
      .object = std::move(receipt_object),
      .upload_time = plumbing::rgw_bridge::convert_time(completed.upload_time),
      .upload_id = std::move(receipt_upload_id),
      .etag = std::move(completed.etag),
      .checksum = std::move(completed.armored_checksum),
      .size = completed.size,
      .post_commit_error = post_commit_error
    },
    .attrs = std::move(attrs()),
    .checksum = std::move(completed.checksum)
  };
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad multipart completion failed");

  return std::unexpected {operation::multipart_complete_error {
    .code = -EIO,
    .kind = operation::mutation_failure_kind::indeterminate
  }};
 }

auto prepare_rados_multipart_completion(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_multipart_target& target,
  const optional_yield y) noexcept
  -> std::expected<rados_multipart_complete_session, int>
try
{
 #ifdef __cpp_contracts
  contract_assert(!target.object.empty() && !target.upload_id.empty() && y);
 #else
  ceph_assert(!target.object.empty() && !target.upload_id.empty() && y);
 #endif

  auto state = std::make_unique<detail::rados_multipart_complete_state>(
    dpp, rados, target.bucket, target.object, target.upload_id,
    y.get_yield_context().get_executor(), y);
  const auto duration = std::chrono::seconds(
    rados.ctx()->_conf.get_val<std::int64_t>("rgw_mp_lock_max_time"));
  const auto locked = state->lock.lock(duration);

  if (locked < 0) {
    return std::unexpected {
      -ENOENT == locked ? -ERR_NO_SUCH_UPLOAD : locked
    };
  }

  auto upload_state = rgw::multipart::read_multipart_upload(
    dpp, rados, target.bucket, state->upload, y);

  if (!upload_state) {
    return std::unexpected {upload_state.error()};
  }

  state->upload_state = std::move(*upload_state);

  return detail::rados_multipart_complete_session_factory::bind(std::move(state));
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad multipart preparation failed");

  return std::unexpected {-EIO};
 }

auto read_rados_multipart_completed_object(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const rgw_obj_key& object,
  const optional_yield y) noexcept
  -> std::expected<rados_multipart_completed_object, int>
try
{
 #ifdef __cpp_contracts
  contract_assert(!object.empty());
 #else
  ceph_assert(!object.empty());
 #endif

  rados_multipart_completed_object observed;
  RGWObjectCtx context {nullptr};
  rgw_obj selected {bucket.bucket, object};
  RGWRados::Object target {&rados, bucket, context, selected};
  RGWRados::Object::Read reading {&target};
  reading.params.attrs = &observed.attrs;
  reading.params.target_obj = &selected;
  reading.params.obj_size = &observed.size;
  reading.params.lastmod = &observed.mtime;

  if (const auto result = reading.prepare(y, &dpp); result < 0) {
    return std::unexpected {result};
  }

  observed.object = std::move(selected.key);

  return observed;
}
catch (...)
{
  return std::unexpected {-EIO};
}

rados_multipart_part_session::rados_multipart_part_session(
  std::unique_ptr<detail::rados_multipart_part_state> state) noexcept
  : state(std::move(state))
{
}

rados_multipart_part_session::rados_multipart_part_session(
  rados_multipart_part_session&&) noexcept = default;

rados_multipart_part_session::~rados_multipart_part_session() = default;

rados_multipart_part_session& rados_multipart_part_session::operator=(
  rados_multipart_part_session&&) noexcept = default;

int rados_multipart_part_session::process(
  buffer::list&& data, const std::uint64_t offset)
{
  return state->writer.process(std::move(data), offset);
}

void rados_multipart_part_session::set_compressed() noexcept
{
  state->writer.set_compressed();
}

const rgw_placement_rule& rados_multipart_part_session::placement() const noexcept
{
  return state->upload.information.dest_placement;
}

std::map<std::string, ceph::buffer::list>&
rados_multipart_part_session::attrs() & noexcept
{
#ifdef __cpp_contracts
 contract_assert(state);
#else
 ceph_assert(state);
#endif

  return state->upload.attrs;
}

rgw::cksum::Type rados_multipart_part_session::checksum() const noexcept
{
  return state->upload.information.cksum_type;
}

std::uint16_t rados_multipart_part_session::checksum_flags() const noexcept
{
  return state->upload.information.cksum_flags;
}

const jspan_context& rados_multipart_part_session::upload_trace() const noexcept
{
  return state->upload_trace;
}

operation::multipart_part_result rados_multipart_part_session::complete(
  const DoutPrefixProvider& dpp,
  const rados_multipart_part_completion& completion) && noexcept
try
{
  if (!state) {
    return std::unexpected {operation::multipart_part_error {
      .code = -EINVAL,
      .kind = operation::mutation_failure_kind::not_committed
    }};
  }

  const auto native_completion = rgw::multipart::multipart_part_write_completion {
    .attrs = completion.attrs,
    .checksum = completion.checksum,
    .context = completion.context,
    .etag = completion.etag,
    .user_data = completion.user_data,
    .if_match = completion.if_match,
    .if_none_match = completion.if_none_match,
    .set_mtime = completion.set_mtime,
    .delete_at = completion.delete_at,
    .size = completion.size,
    .flags = completion.flags
  };
  auto receipt_etag = completion.etag;
  auto receipt_object = plumbing::rgw_bridge::object_identity_for(
    std::move(state->object));
  auto result = std::move(state->writer).complete(dpp, native_completion);

  const auto outcome = domain::rgw::mutation_outcome_for(result.mutation, result.code);
  if (!outcome) {
    return std::unexpected {outcome.error()};
  }

  return operation::multipart_part_receipt {
    .object = std::move(receipt_object),
    .mtime = plumbing::rgw_bridge::convert_time(result.mtime),
    .upload_id = std::move(state->upload_id),
    .etag = std::move(receipt_etag),
    .size = completion.size,
    .part_number = state->part_number,
    .post_commit_error = *outcome
  };
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad multipart part write failed");

  return std::unexpected {operation::multipart_part_error {
    .code = -EIO,
    .kind = operation::mutation_failure_kind::indeterminate
  }};
 }

auto prepare_rados_multipart_part(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const rados_multipart_part_request& request,
  const optional_yield y) noexcept
  -> std::expected<rados_multipart_part_session, int>
try
{
#ifdef __cpp_contracts
 contract_assert(!request.object.empty() && !std::empty(request.upload_id) &&
                 0 < request.part_number && request.part_number <= 10000);
#else
 ceph_assert(!request.object.empty() && !std::empty(request.upload_id) &&
             0 < request.part_number && request.part_number <= 10000);
#endif

  const RGWMPObj upload {request.object.name, request.upload_id};
  auto upload_state = rgw::multipart::read_multipart_upload(
    dpp, rados, request.bucket, upload, y);

  if (!upload_state) {
    return std::unexpected {upload_state.error()};
  }

  auto state = std::make_unique<detail::rados_multipart_part_state>(
    dpp, rados, request.bucket, request.object, request.upload_id,
    request.owner, request.part_number, request.part_number_text,
    request.trace, std::move(*upload_state), y);
  const auto ret = state->writer.prepare(y);

  if (ret < 0) {
    return std::unexpected {ret};
  }

  return detail::rados_multipart_part_session_factory::bind(std::move(state));
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad multipart part preparation failed");

  return std::unexpected {-EIO};
 }

} // namespace rgw::salad::integration
