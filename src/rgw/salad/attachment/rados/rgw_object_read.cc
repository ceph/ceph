// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_object_read_internal.h"
#include "salad/implementation/diagnostics.h"

#include "common/dout_fmt.h"
#include "model/data.h"
#include "operation/multipart.h"
#include "rgw_aio_throttle.h"
#include "rgw_cksum.h"
#include "salad/attachment/yield_stop.h"
#include "salad/attachment/rados/rgw_object_layout.h"
#include "salad/integration/rados_object_metadata.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iterator>
#include <limits>
#include <meta>
#include <set>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <utility>

namespace rgw::salad::integration {

namespace datum = ceph::salad::datum;

namespace detail {

bool expired(const std::chrono::steady_clock::time_point deadline) noexcept
{
  return std::chrono::steady_clock::time_point::max() != deadline &&
         deadline <= std::chrono::steady_clock::now();
}

int read_interruption_error(const std::stop_token cancellation,
                            const std::chrono::steady_clock::time_point deadline) noexcept
{
  if (cancellation.stop_requested()) {
    return -ECANCELED;
  }

  return expired(deadline) ? -ETIMEDOUT : 0;
}

constexpr int optional_xattr_error(const int status) noexcept
{
  return -ENODATA == status ? 0 : asserted_operation_error(status);
}

class guarded_object_consumer final : public RGWGetDataCB {
  RGWGetDataCB& next;
  std::stop_token cancellation;
  std::chrono::steady_clock::time_point deadline;

 public:
  guarded_object_consumer(
    RGWGetDataCB& next,
    const std::stop_token cancellation,
    const std::chrono::steady_clock::time_point deadline) noexcept
    : next(next),
      cancellation(cancellation),
      deadline(deadline)
  {
  }

  int handle_data(buffer::list& data,
                  const off_t offset,
                  const off_t length) override
  {
    if (const auto error = read_interruption_error(cancellation, deadline);
        error < 0) {
      return error;
    }

    return next.handle_data(data, offset, length);
  }
};

rados_object_session rados_object_session_factory::bind(
  std::unique_ptr<rados_object_read_state> state)
{
  return rados_object_session {std::move(state)};
}

rados_object_session rados_object_session_factory::bind(
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const ceph::salad::domain::rgw::object_metadata& metadata,
  operation::metadata_source_pool pool,
  const bool prefetch_data,
  const bool part_request,
  const std::chrono::steady_clock::time_point deadline)
{
  return bind(std::make_unique<rados_object_read_state>(
    rados, bucket, metadata, std::move(pool),
    prefetch_data, part_request, deadline));
}

int open_asserted_head(rados_object_read_state& state, rgw_rados_ref& ref)
{
  if (!state.asserted_pool || 0 == state.asserted_epoch ||
      nullptr == state.rados.get_rados_handle()) {
    return -EINVAL;
  }

  const auto ret = state.rados.get_rados_handle()->ioctx_create2(
    state.asserted_pool->id, ref.ioctx);

  if (ret < 0) {
    return ret;
  }

  ref.ioctx.set_namespace(state.asserted_pool->ns);
  ref.obj.pool = rgw_pool {state.asserted_pool->name, state.asserted_pool->ns};
  get_obj_bucket_and_oid_loc(state.requested, ref.obj.oid, ref.obj.loc);
  ref.ioctx.locator_set_key(ref.obj.loc);

  return 0;
}

int load_asserted_state(const DoutPrefixProvider& dpp,
                        rados_object_read_state& state,
                        const optional_yield y,
                        const bool attributes = false,
                        const std::stop_token cancellation_token = {})
{
  if (state.selected_state && (!attributes || state.attributes_observed)) {
    return 0;
  }
  if (const auto interrupted = read_interruption_error(cancellation_token, state.deadline);
      interrupted < 0) {
    return interrupted;
  }

  rgw_rados_ref ref;
  auto ret = open_asserted_head(state, ref);
  if (ret < 0) {
    return ret;
  }

  std::uint64_t head_size = 0;
  struct timespec mtime;
  ceph::buffer::list encoded_manifest;
  ceph::buffer::list object_tag;
  ceph::buffer::list tail_tag;
  ceph::buffer::list head_data;
  std::map<std::string, buffer::list> part_attrs;
  std::map<std::string, int> part_attr_status;
  auto stat_status = 0;
  auto manifest_status = 0;
  auto object_tag_status = 0;
  auto tail_tag_status = 0;
  auto attrs_status = 0;
  auto head_data_status = 0;
  auto *const selected = state.context.get_state(state.requested);
  auto& head_state = selected->state;
  head_state.is_atomic = true;
  head_state.epoch = state.asserted_epoch;
  if (state.asserted_tag.length()) {
    head_state.obj_tag = std::move(state.asserted_tag);
    head_state.fake_tag = false;
  }
  const auto tag_bound = head_state.obj_tag.length() && !head_state.fake_tag;
  librados::ObjectReadOperation read_operation;
  if (const auto guarded = state.rados.append_atomic_test(&dpp, &head_state, read_operation);
      guarded < 0) {
    return guarded;
  }
  read_operation.stat2(&head_size, &mtime, &stat_status);
  if (attributes) {
    read_operation.getxattrs(&part_attrs, &attrs_status);
  }

  if (!attributes) {
    read_operation.getxattr(RGW_ATTR_MANIFEST, &encoded_manifest, &manifest_status);
    read_operation.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    if (!tag_bound) {
      read_operation.getxattr(RGW_ATTR_ID_TAG, &object_tag, &object_tag_status);
      read_operation.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    }
    read_operation.getxattr(RGW_ATTR_TAIL_TAG, &tail_tag, &tail_tag_status);
    read_operation.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
  }

  if (state.part_request && !attributes) {
    for (const auto name : {rgw::multipart::layout_attribute,
                            RGW_ATTR_CRYPT_MODE, RGW_ATTR_COMPRESSION}) {
      read_operation.getxattr(name, &part_attrs[name], &part_attr_status[name]);
      read_operation.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    }
  }

  if (state.prefetch_data && !state.part_request) {
    read_operation.read(0, 0, &head_data, &head_data_status);
  }

  ceph::buffer::list ignored_output;
  version_t observed = 0;
  ret = rgw_rados_operate(
    &dpp, ref.ioctx, ref.obj.oid, std::move(read_operation), &ignored_output, y,
    0, nullptr, &observed);

  if (const auto interrupted = read_interruption_error(cancellation_token, state.deadline);
      interrupted < 0) {
    return interrupted;
  }
  if (ret = asserted_operation_error(ret, head_state); ret < 0) {
    return ret;
  }

  if (const auto error = asserted_operation_error(stat_status); error < 0) {
    return error;
  }

  if (const auto error = asserted_operation_error(attrs_status); error < 0) {
    return error;
  }

  if (attributes) {
    const auto take = [&part_attrs](const char *name, buffer::list& value) {
      const auto found = part_attrs.find(name);
      if (found == part_attrs.end()) {
        return -ENODATA;
      }
      value = found->second;
      return 0;
    };
    manifest_status = take(RGW_ATTR_MANIFEST, encoded_manifest);
    object_tag_status = take(RGW_ATTR_ID_TAG, object_tag);
    tail_tag_status = take(RGW_ATTR_TAIL_TAG, tail_tag);
  }

  if (const auto error = optional_xattr_error(manifest_status); error < 0) {
    return error;
  }

  if (const auto error = optional_xattr_error(object_tag_status); error < 0) {
    return error;
  }

  if (const auto error = optional_xattr_error(tail_tag_status); error < 0) {
    return error;
  }

  if (state.prefetch_data && !state.part_request && head_data_status < 0) {
    return asserted_operation_error(head_data_status);
  }

  for (const auto& [name, status] : part_attr_status) {
    if (const int error = optional_xattr_error(status); error < 0) {
      return error;
    }
    if (status < 0) {
      part_attrs.erase(name);
    }
  }

  std::optional<RGWObjManifest> manifest;
  if (0 == manifest_status) {
    auto input = std::cbegin(encoded_manifest);
    manifest.emplace();
    decode(*manifest, input);
    manifest->set_head(
      state.bucket.placement_rule, state.requested, head_size);
  }

  selected->state.obj = state.requested;
  selected->state.is_atomic = true;
  selected->state.exists = true;
  selected->state.has_attrs = true;
  selected->state.size = state.catalog_size;
  selected->state.accounted_size = state.accounted_size;
  selected->state.mtime = plumbing::rgw_bridge::convert_time(state.catalog_mtime);
  selected->state.zone_short_id = state.source_zone;
  selected->state.pg_ver = state.placement_group_version;
  selected->state.epoch = observed;
  if (attributes || !tag_bound) {
    selected->state.obj_tag = std::move(object_tag);
    selected->state.fake_tag = false;
  }
  selected->state.tail_tag = std::move(tail_tag);
  selected->state.prefetch_data = state.prefetch_data && !state.part_request;
  selected->state.has_data = state.prefetch_data && !state.part_request;
  selected->state.data = std::move(head_data);
  selected->state.attrset = std::move(part_attrs);
  selected->manifest = std::move(manifest);

  state.selected = state.requested;
  state.asserted_epoch = observed;
  state.selected_state = *selected;
  state.logical_parts_observed = state.part_request;
  state.attributes_observed = attributes;
  state.observed_head.emplace(std::move(ref));

  return 0;
}

int load_part_state(const DoutPrefixProvider& dpp,
                    rados_object_read_state& state, const optional_yield y,
                    const std::stop_token cancellation_token)
{
  state.part_request = true;
  if (state.asserted_pool && !state.logical_parts_observed) {
    state.selected_state.reset();
  }
  const int ret = load_asserted_state(dpp, state, y, false, cancellation_token);
  if (0 == ret) {
    state.logical_parts_observed = true;
  }
  return ret;
}

int iterate_layout(const DoutPrefixProvider& dpp,
                   rados_object_read_state& state,
                   const datum::byte_extent requested,
                   RGWGetDataCB& consume,
                   const std::stop_token cancellation,
                   const optional_yield y)
{
  guarded_object_consumer guarded {
    consume, cancellation, state.deadline
  };
  rgw_rados_ref *observed_head = nullptr;
  const auto& selected_head = *state.selected;
  const auto& requested_head = state.requested;
  const auto& selected_pool = selected_head.in_extra_data
    ? selected_head.bucket.explicit_placement.get_data_extra_pool()
    : selected_head.bucket.explicit_placement.data_pool;
  const auto& requested_pool = requested_head.in_extra_data
    ? requested_head.bucket.explicit_placement.get_data_extra_pool()
    : requested_head.bucket.explicit_placement.data_pool;
  // Native object equality omits namespace, marker and explicit head placement:
  if (state.asserted_pool && selected_head == requested_head &&
      selected_head.key.ns == requested_head.key.ns &&
      selected_head.bucket.marker == requested_head.bucket.marker &&
      selected_head.in_extra_data == requested_head.in_extra_data && selected_pool == requested_pool) {
    if (!state.observed_head) {
      if (const int error = open_asserted_head(state, state.observed_head.emplace()); error < 0) {
        state.observed_head.reset();

        return error;
      }
    }
    observed_head = &*state.observed_head;
  }
  const rados_object_layout layout {
    state.rados, state.bucket, *state.selected_state,
    observed_head ? &observed_head->obj : nullptr
  };
  const auto request_end = datum::end_offset(requested);
  const auto chunk_size = std::min<data::byte_count>(
    state.rados.ctx()->_conf->rgw_get_obj_max_req_size,
    static_cast<data::byte_count>(std::numeric_limits<off_t>::max()));
  if (0 == chunk_size) {
    return -EINVAL;
  }
  auto throttle = rgw::make_throttle(
    state.rados.ctx()->_conf->rgw_get_obj_window_size, y);
  get_obj_data pending {
    &state.rados, &guarded, &*throttle, requested.offset, y
  };
  const auto layout_end = std::end(layout);

  try {
    for (auto position = layout.find(requested.offset);
         position != layout_end; ++position) {
      const auto mapped = *position;
      const auto selected = datum::clip(mapped.geometry, requested);

      if (!selected) {
        if (request_end <= mapped.geometry.logical.offset) {
          break;
        }

        continue;
      }

      const auto end = datum::end_offset(selected->logical);
      const auto backing_end = datum::end_offset(
        datum::byte_extent {selected->backing_offset, selected->logical.length});
      if (!std::in_range<off_t>(backing_end - 1)) {
        throw std::overflow_error {"RADOS read offset is not representable"};
      }
      auto logical = selected->logical.offset;
      auto physical = selected->backing_offset;

      while (logical < end) {
        if (const auto error = read_interruption_error(
              cancellation, state.deadline); error < 0) {
          pending.cancel();

          return error;
        }

        const auto length = std::min(chunk_size, end - logical);
        const auto read = [&](auto ...bound) {
          return state.rados.get_obj_iterate_cb(
            &dpp, mapped.source,
            static_cast<off_t>(logical), static_cast<off_t>(physical),
            static_cast<off_t>(length), mapped.head,
            &state.selected_state->state, &pending, bound...);
        };
        const auto ret = mapped.head && observed_head ? read(observed_head) : read();

        if (ret < 0) {
          pending.cancel();

          return ret;
        }

        logical += length;
        physical += length;
      }

      if (request_end == end) {
        break;
      }
    }

    return pending.drain();
  } catch (...) {
    // Checked geometry or a consumer can throw after earlier reads were queued.
    pending.cancel();
    throw;
  }
}

operation::multipart_part completed_part_for(
  const DoutPrefixProvider& dpp,
  const std::uint32_t number,
  const RGWObjState& state)
{
  operation::multipart_part part {
    .size = state.accounted_size,
    .number = number
  };
  const auto checksum = state.attrset.find(RGW_ATTR_CKSUM);

  if (std::end(state.attrset) == checksum) {
    return part;
  }

  try {
    auto input = std::cbegin(checksum->second);
    rgw::cksum::Cksum decoded;
    decoded.decode(input);

    if (rgw::cksum::Type::none != decoded.type) {
      part.checksum = operation::multipart_checksum {
        .element = decoded.element_name(),
        .value = decoded.to_armor()
      };
    }
  } catch (const ceph::buffer::error& error) {
    ldpp_dout_fmt(&dpp, 4,
                  "SALad could not decode completed part {} checksum: {}",
                  number, error.what());
  }

  return part;
}

} // namespace detail

rados_object_session::rados_object_session(
  std::unique_ptr<detail::rados_object_read_state> state) noexcept
  : state(std::move(state))
{
}

rados_object_session::rados_object_session(
  rados_object_session&&) noexcept = default;

rados_object_session::~rados_object_session() = default;

rados_object_session& rados_object_session::operator=(
  rados_object_session&&) noexcept = default;

auto rados_object_session::set_attributes(
  const DoutPrefixProvider& dpp,
  std::map<std::string, ceph::buffer::list>& observed_attrs,
  std::map<std::string, ceph::buffer::list> attrs,
  std::map<std::string, ceph::buffer::list> removed_attrs,
  const optional_yield y, const bool log_op) && noexcept
  -> std::expected<rados_object_session, int>
try
{
  auto observed = std::move(state);
  if (!observed) {
    return std::unexpected(-EINVAL);
  }

  if (observed->asserted_pool && observed->part_request) {
    return std::unexpected(-ENOTSUP);
  }

  const attachment::yield_stop_bridge cancellation {y};
  if (const auto error = detail::read_interruption_error(cancellation.token(), observed->deadline);
      error < 0) {
    return std::unexpected(error);
  }

  if (observed->asserted_pool && !observed->attributes_observed &&
      observed->head_only_attributes) {
    // A whole-head write needs the catalog snapshot and its native guard:
    auto& selected = *observed->context.get_state(observed->requested);
    selected.state.obj = observed->requested;
    selected.state.is_atomic = true;
    selected.state.exists = true;
    selected.state.has_attrs = true;
    selected.state.size = observed->catalog_size;
    selected.state.accounted_size = observed->accounted_size;
    selected.state.mtime = plumbing::rgw_bridge::convert_time(observed->catalog_mtime);
    selected.state.zone_short_id = observed->source_zone;
    selected.state.pg_ver = observed->placement_group_version;
    selected.state.epoch = observed->asserted_epoch;
    selected.state.obj_tag = std::move(observed->asserted_tag);
    selected.state.fake_tag = false;
    observed->selected = observed->requested;
    observed->selected_state = selected;
    observed->attributes_observed = true;
  }

  const auto load_attributes = observed->asserted_pool && !observed->attributes_observed;
  if (load_attributes) {
    // Complex layouts still need native-only manifest and multipart attributes:
    if (const auto error = detail::load_asserted_state(
          dpp, *observed, y, true, cancellation.token()); error < 0) {
      return std::unexpected(error);
    }
  }

  if (!observed->selected || !observed->selected_state) {
    return std::unexpected(-EINVAL);
  }

  if (const auto error = detail::read_interruption_error(cancellation.token(), observed->deadline);
      error < 0) {
    return std::unexpected(error);
  }

  auto& snapshot = observed->selected_state->state;
  if (!load_attributes) {
    snapshot.attrset = std::move(observed_attrs);
  }
  const auto mtime = log_op ? snapshot.mtime + std::chrono::nanoseconds {1} : snapshot.mtime;

  if ("null" == observed->selected->key.instance) {
    auto physical = *observed->selected;
    physical.key.instance.clear();
    auto& canonical = *observed->context.get_state(physical);

    if (&canonical != &*observed->selected_state) {
      // set_attrs() uses the physical cache key. Transfer every observed field
      // without the native state's incomplete copy constructor or an xattr copy:
      template for (constexpr auto member : std::define_static_array(
        std::meta::nonstatic_data_members_of(
          ^^RGWObjState, std::meta::access_context::unprivileged()))) {
        canonical.state.[:member:] = std::move(snapshot.[:member:]);
      }

      canonical.state.obj = std::move(physical);
      canonical.manifest = std::move(observed->selected_state->manifest);
      observed->selected_state = canonical;
    }
  }

  std::optional<rgw_rados_ref> physical_head;
  if (observed->asserted_pool) {
    if (const auto error = detail::open_asserted_head(*observed, physical_head.emplace()); error < 0) {
      return std::unexpected(error);
    }
  }

  const auto ret = observed->rados.set_attrs(
    &dpp, &observed->context, observed->bucket, *observed->selected,
    attrs, removed_attrs.empty() ? nullptr : &removed_attrs, y, log_op, mtime,
    {}, physical_head ? &*physical_head : nullptr);
  if (ret < 0) {
    if (observed->asserted_pool && (-ECANCELED == ret || -ENOENT == ret) &&
        !cancellation.token().stop_requested()) {
      return std::unexpected(-ESTALE);
    }
    return std::unexpected(ret);
  }

  if (observed->asserted_pool) {
    observed->asserted_epoch = observed->selected_state->state.epoch;
    observed->asserted_tag = observed->selected_state->state.obj_tag;
  }
  observed_attrs = std::move(observed->selected_state->state.attrset);

  return rados_object_session {std::move(observed)};
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad object attribute mutation failed");

  return std::unexpected(-EIO);
 }

auto rados_object_session::torrent_info(
  const DoutPrefixProvider& dpp, const optional_yield y) noexcept
  -> std::expected<ceph::buffer::list, int>
try
 {
  if (!state) {
    return std::unexpected(-EINVAL);
  }
  const attachment::yield_stop_bridge cancellation {y};
  if (const auto error = detail::read_interruption_error(cancellation.token(), state->deadline);
      error < 0) {
    return std::unexpected(error);
  }
  if (const auto loaded = detail::load_asserted_state(
        dpp, *state, y, false, cancellation.token()); loaded < 0) {
    return std::unexpected(loaded);
  }
  if (!state->selected || !state->selected_state || state->selected_state->state.epoch == 0) {
    return std::unexpected(-EIO);
  }

  auto physical = *state->selected;
  if (physical.key.have_null_instance()) {
    physical.key.instance.clear();
  }
  rgw_rados_ref ref;
  if (state->asserted_pool) {
    const int opened = state->rados.get_rados_handle()->ioctx_create2(state->asserted_pool->id, ref.ioctx);
    if (opened < 0) {
      return std::unexpected(opened);
    }
    ref.ioctx.set_namespace(state->asserted_pool->ns);
    std::string locator;
    get_obj_bucket_and_oid_loc(physical, ref.obj.oid, locator);
    ref.ioctx.locator_set_key(locator);
  }
  if (!state->asserted_pool) {
    rgw_raw_obj raw;
    if (!state->rados.obj_to_raw(state->bucket.placement_rule, physical, &raw)) {
      return std::unexpected(-EIO);
    }
    const int opened = rgw_get_rados_ref(&dpp, state->rados.get_rados_handle(), raw, &ref);
    if (opened < 0) {
      return std::unexpected(opened);
    }
  }

  std::map<std::string, bufferlist> values;
  const std::set<std::string> keys {"rgw.torrent"};
  librados::ObjectReadOperation read;
  if (const auto guarded = state->rados.append_atomic_test(
        &dpp, &state->selected_state->state, read); guarded < 0) {
    return std::unexpected(guarded);
  }
  read.omap_get_vals_by_keys(keys, &values, nullptr);
  bufferlist ignored;
  const int ret = rgw_rados_operate(&dpp, ref.ioctx, ref.obj.oid, std::move(read), &ignored, y);
  if (const auto error = detail::read_interruption_error(cancellation.token(), state->deadline);
      error < 0) {
    return std::unexpected(error);
  }
  if (ret < 0) {
    return std::unexpected(detail::asserted_operation_error(ret, state->selected_state->state));
  }
  if (values.empty()) {
    return std::unexpected(-ENOENT);
  }
  return std::move(values.begin()->second);
 }
catch (const std::exception& error)
 {
  ldpp_dout_fmt(&dpp, 5, "SALad torrent metadata read failed: {}", error.what());
  return std::unexpected(-EIO);
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

auto rados_object_session::select_part(
  const DoutPrefixProvider& dpp,
  const int part_number,
  const optional_yield y) noexcept
  -> std::expected<rados_object_part_selection, int>
try
{
  if (!state || part_number < 1) {
    return std::unexpected(-ERR_INVALID_PART);
  }

  const attachment::yield_stop_bridge cancellation {y};

  if (const auto error = detail::read_interruption_error(
        cancellation.token(), state->deadline); error < 0) {
    return std::unexpected(error);
  }

  if (const auto ret = detail::load_part_state(dpp, *state, y, cancellation.token()); ret < 0) {
    return std::unexpected(ret);
  }

  if (const auto error = detail::read_interruption_error(
        cancellation.token(), state->deadline); error < 0) {
    return std::unexpected(error);
  }

  if (!state->selected_state) {
    return std::unexpected(-EIO);
  }

  auto& complete = *state->selected_state;
  const auto logical = rgw::multipart::read_layout(complete.state.attrset);
  if (!logical) {
    return std::unexpected(logical.error());
  }
  if (*logical) {
    const auto& layout = **logical;
    const bool cold = complete.manifest && complete.manifest->is_tier_type_s3() &&
      0 == complete.manifest->get_obj_size();
    const auto size = cold ? std::optional<std::uint64_t>{} : complete.state.size;
    if (const int ret = rgw::multipart::check_layout(layout, complete.state.attrset, size);
        ret < 0) {
      return std::unexpected(ret);
    }
    state->logical_part = layout.extent(part_number);
    if (!state->logical_part) {
      return std::unexpected(-ERR_INVALID_PART);
    }
    rados_object_part_selection selected {
      .size = state->logical_part->length,
      .parts_count = static_cast<std::uint32_t>(layout.parts.size())
    };
    for (const auto& part : layout.parts) {
      if (std::cmp_equal(part.number, part_number) && part.checksum) {
        encode(*part.checksum, selected.checksum.emplace());
        break;
      }
    }
    return selected;
  }
  const auto parts_count = complete.manifest
    ? multipart_parts_count_for(*complete.manifest)
    : std::nullopt;

  // Match RGW's established SDK compatibility behavior: part one of an
  // ordinary object names the complete object.
  if (!parts_count) {
    if (1 != part_number) {
      return std::unexpected(-ERR_INVALID_PART);
    }

    return rados_object_part_selection {
      .size = complete.state.size
    };
  }

  RGWObjState *part_state = nullptr;
  RGWObjManifest *part_manifest = nullptr;
  auto observed_parts = 0;
  const auto ret = RGWRados::get_part_obj_state(
    &dpp, y, &state->rados, state->bucket, &state->context,
    &*complete.manifest, part_number, &observed_parts, state->prefetch_data,
    &part_state, &part_manifest);

  if (const auto error = detail::read_interruption_error(
        cancellation.token(), state->deadline); error < 0) {
    return std::unexpected(error);
  }

  if (ret < 0 || nullptr == part_state || !part_state->exists ||
      nullptr == part_manifest || observed_parts < 1) {
    return std::unexpected(ret < 0 ? -ERR_INVALID_PART : -EIO);
  }

  if (!std::cmp_equal(*parts_count, observed_parts)) {
    return std::unexpected(-ESTALE);
  }

  state->context.set_atomic(part_state->obj, true);
  auto *const selected = state->context.get_state(part_state->obj);

  if (nullptr == selected || !selected->manifest) {
    return std::unexpected(-EIO);
  }

  state->selected = part_state->obj;
  state->selected_state = *selected;

  return rados_object_part_selection {
    .size = selected->state.size,
    .attrs = std::move(selected->state.attrset),
    .parts_count = static_cast<std::uint32_t>(observed_parts)
  };
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad object-part selection failed");

  return std::unexpected(-EIO);
 }

int rados_object_session::iterate(
  const DoutPrefixProvider& dpp,
  const datum::byte_extent extent,
  RGWGetDataCB& consume,
  const optional_yield y) noexcept
try
{
  if (!state) {
    return -EINVAL;
  }

  if (0 == extent.length) {
    return 0;
  }

  // The RGWRados reader still accepts signed inclusive endpoints:
  constexpr auto maximum_endpoint = static_cast<data::byte_count>(
    std::numeric_limits<std::int64_t>::max());

  if (maximum_endpoint < extent.offset ||
      maximum_endpoint - extent.offset < extent.length - 1) {
    return -ERANGE;
  }

  attachment::yield_stop_bridge cancellation {y};

  if (const auto error = detail::read_interruption_error(
        cancellation.token(), state->deadline); error < 0) {
    return error;
  }

  if (const auto ret = detail::load_asserted_state(
        dpp, *state, y, false, cancellation.token()); ret < 0) {
    return ret;
  }

  if (!state->selected || !state->selected_state) {
    return -EIO;
  }

  if (!detail::has_bound_head(*state->selected_state)) {
    return -ENOTSUP;
  }

  auto requested = extent;
  if (state->logical_part) {
    if (datum::end_offset(*state->logical_part) > state->selected_state->state.size) {
      return -ERR_INVALID_OBJECT_STATE;
    }
    requested = datum::subextent(*state->logical_part, extent);
    if (maximum_endpoint < requested.offset ||
        maximum_endpoint - requested.offset < requested.length - 1) {
      return -ERANGE;
    }
  }
  return detail::asserted_operation_error(detail::iterate_layout(
    dpp, *state, requested, consume, cancellation.token(), y));
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad object-data read failed");

  return -EIO;
 }

auto rados_object_session::parts(
  const DoutPrefixProvider& dpp,
  const std::uint32_t maximum,
  const std::uint32_t marker,
  operation::multipart_part_page& page,
  const optional_yield y) noexcept
  -> std::expected<std::uint32_t, int>
try
{
  if (!state) {
    return std::unexpected(-EINVAL);
  }

  const attachment::yield_stop_bridge cancellation {y};

  if (const auto error = detail::read_interruption_error(
        cancellation.token(), state->deadline); error < 0) {
    return std::unexpected(error);
  }

  if (const auto ret = detail::load_part_state(dpp, *state, y, cancellation.token()); ret < 0) {
    return std::unexpected(ret);
  }

  if (const auto error = detail::read_interruption_error(
        cancellation.token(), state->deadline); error < 0) {
    return std::unexpected(error);
  }

  if (!state->selected_state) {
    return std::unexpected(-EIO);
  }

  page = operation::multipart_part_page {
    .next_marker = marker
  };

  const auto logical = rgw::multipart::read_layout(state->selected_state->state.attrset);
  if (!logical) {
    return std::unexpected(logical.error());
  }
  if (*logical) {
    const auto& parts = (**logical).parts;
    for (const auto& part : parts) {
      if (part.number <= marker) {
        continue;
      }
      if (maximum == page.parts.size()) {
        page.truncated = true;
        break;
      }
      operation::multipart_part value;
      value.number = part.number;
      value.size = part.size;
      if (part.checksum) {
        value.checksum = operation::multipart_checksum {
          .element = part.checksum->element_name(),
          .value = part.checksum->to_armor()
        };
      }
      page.parts.push_back(std::move(value));
      page.next_marker = part.number;
    }
    return parts.size();
  }

  if (!state->selected_state->manifest) {
    if (state->asserted_pool) {
      return std::unexpected(-ESTALE);
    }

    return 0;
  }

  auto& manifest = *state->selected_state->manifest;
  const auto manifest_end = manifest.obj_end(&dpp);
  const auto total = multipart_parts_count_for(manifest);

  if (!total) {
    return 0;
  }

  if (*total - 1 < marker) {
    return *total;
  }

  auto position = 0 == marker
    ? manifest.obj_begin(&dpp)
    : manifest.obj_find_part(&dpp, static_cast<int>(1 + marker));

  if (position == manifest_end) {
    return *total;
  }

  auto remaining = maximum;
  auto previous = 0;
  page.parts.reserve(std::min(maximum, *total - marker));

  for (; position != manifest_end; ++position) {
    if (const auto error = detail::read_interruption_error(
          cancellation.token(), state->deadline); error < 0) {
      return std::unexpected(error);
    }

    const auto number = position.get_cur_part_id();

    if (number == previous) {
      continue;
    }

    if (0 == remaining) {
      page.truncated = true;

      break;
    }

    RGWObjState *part_state = nullptr;
    auto *part_manifest = &manifest;
    const auto ret = RGWRados::get_part_obj_state(
      &dpp, y, &state->rados, state->bucket, &state->context,
      &manifest, number, nullptr, false,
      &part_state, &part_manifest);

    if (const auto error = detail::read_interruption_error(
          cancellation.token(), state->deadline); error < 0) {
      return std::unexpected(error);
    }

    if (ret < 0) {
      return std::unexpected(ret);
    }

    page.parts.push_back(detail::completed_part_for(
      dpp, static_cast<std::uint32_t>(number), *part_state));
    ++page.next_marker;
    previous = number;
    --remaining;
  }

  return *total;
}
catch (...)
 {
  domain::rgw::log_current_exception(dpp, "SALad completed-part read failed");

  return std::unexpected(-EIO);
 }

} // namespace rgw::salad::integration
