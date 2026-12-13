// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_multipart.h"

#include "rgw_multi.h"
#include "rgw_hex.h"
#include "rgw_crypt.h"
#include "rgw_rados.h"
#include "rgw_service.h"
#include "rgw_tools.h"
#include "rgw_multipart_marker.h"
#include "rgw_multipart_meta_filter.h"
#include "rgw_multipart_pages.h"
#include "rgw_multipart_inventory.h"
#include "rgw_asio_thread.h"
#include "rgw_aio_throttle.h"
#include "rgw_putobj_processor.h"
#include "common/async/async_cond.h"
#include "common/async/blocked_completion.h"
#include "common/dout_fmt.h"
#include "cls/lock/cls_lock_client.h"
#include "services/svc_sys_obj.h"
#include "services/svc_tier_rados.h"

#include <map>
#include <list>
#include <array>
#include <mutex>
#include <new>
#include <ranges>
#include <tuple>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <string>
#include <vector>
#include <cstdint>
#include <utility>
#include <iterator>
#include <algorithm>
#include <exception>

#include <boost/asio/post.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/bind_executor.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/basic_waitable_timer.hpp>

#include <fmt/format.h>

namespace rgw::multipart {

namespace detail {

struct multipart_metadata_lock_state final {
  const DoutPrefixProvider& dpp;
  optional_yield y;
  librados::IoCtx ioctx;
  ::rados::cls::lock::Lock lock;
  boost::asio::any_io_executor executor;
  boost::asio::basic_waitable_timer<ceph::coarse_mono_clock> timer;
  boost::asio::cancellation_signal signal;
  std::mutex mutex;
  ceph::async::async_cond<> condition;
  std::string object_id;
  std::atomic_bool locked = false;
  int initialization = 0;
  bool renewal_started = false;
  bool renewal_stopped = false;

  multipart_metadata_lock_state(
    const DoutPrefixProvider& dpp,
    RGWRados& rados,
    const RGWBucketInfo& bucket,
    const rgw_obj& metadata,
    std::string lock_name,
    boost::asio::any_io_executor executor,
    const optional_yield y)
    : dpp(dpp),
      y(y),
      lock(std::move(lock_name)),
      executor(boost::asio::make_strand(std::move(executor))),
      timer(this->executor),
      condition(this->executor)
  {
    lock.set_cookie(gen_rand_alphanumeric(rados.ctx(), 32));
    rgw_pool pool;
    rgw_raw_obj raw;
    rados.obj_to_raw(bucket.placement_rule, metadata, &raw);
    object_id = std::move(raw.oid);

    if (!rados.get_obj_data_pool(bucket.placement_rule, metadata, &pool)) {
      initialization = -EINVAL;
      return;
    }

    initialization = rgw_init_ioctx(
      &dpp, rados.get_rados_handle(), pool, ioctx, true, true, true);
  }

  void renew(const ceph::timespan duration,
             boost::asio::yield_context yield)
  {
    auto renewing_lock = lock;
    renewing_lock.set_duration(duration);
    renewing_lock.set_must_renew(true);
    const auto interval = duration / 2;

    while (boost::asio::cancellation_type::none ==
           yield.get_cancellation_state().cancelled()) {
      boost::system::error_code ec;
      timer.expires_after(interval);
      timer.async_wait(yield[ec]);

      if (ec) {
        break;
      }

      ceph_assert(dpp.get_cct());
      const auto injected = dpp.get_cct()->_conf.get_val<std::int64_t>(
        "rgw_mp_lock_inject_renewal_error");

      if (injected < 0) {
        ldpp_dout(&dpp, 0)
          << "multipart lock renewal on " << object_id
          << " failed with injected error " << injected << dendl;
        locked = false;
        return;
      }

      librados::ObjectWriteOperation operation;
      operation.assert_exists();
      renewing_lock.lock_exclusive(&operation);
      const auto ret = rgw_rados_operate(
        &dpp, ioctx, object_id, std::move(operation), yield);

      if (ret < 0) {
        ldpp_dout(&dpp, 0)
          << "multipart lock renewal on " << object_id
          << " failed with " << ret << dendl;
        locked = false;
        return;
      }
    }

    ldpp_dout(&dpp, 20) << "multipart lock renewal canceled" << dendl;
  }

  void start_renewal(const ceph::timespan duration)
  {
    auto guard = std::lock_guard {mutex};
    renewal_started = true;

    struct completion final {
      std::mutex& mutex;
      ceph::async::async_cond<>& condition;
      bool& stopped;
      std::atomic_bool& locked;

      void operator()(std::exception_ptr error)
      {
        if (error) {
          locked = false;
        }
        auto guard = std::unique_lock {mutex};
        stopped = true;
        condition.notify(guard);
      }
    };

    auto completed = completion {mutex, condition, renewal_stopped, locked};
    boost::asio::spawn(
      executor,
      [this, duration](boost::asio::yield_context yield) {
        renew(duration, yield);
      },
      boost::asio::bind_cancellation_slot(
        signal.slot(),
        boost::asio::bind_executor(executor, std::move(completed))));
  }

  void stop_renewal()
  {
    auto guard = std::unique_lock {mutex};

    if (!renewal_started || renewal_stopped) {
      return;
    }

    boost::asio::post(executor, [this] {
      signal.emit(boost::asio::cancellation_type::terminal);
    });

    boost::system::error_code ec;

    if (y) {
      condition.async_wait(guard, y.get_yield_context()[ec]);
      return;
    }

    maybe_warn_about_blocking(&dpp);
    condition.async_wait(guard, ceph::async::use_blocked[ec]);
  }
};

struct multipart_part_write_state final {
  std::unique_ptr<RGWObjectCtx> owned_context;
  RGWObjectCtx& context;
  rgw_obj object;
  std::unique_ptr<Aio> throttle;
  rgw::putobj::MultipartObjectProcessor processor;
  rgw::mutation_state mutation = rgw::mutation_state::not_committed;

  multipart_part_write_state(
    const DoutPrefixProvider& dpp,
    RGWRados& rados,
    RGWBucketInfo& bucket,
    RGWObjectCtx& context,
    const rgw_obj_key& key,
    const std::string& upload_id,
    const ACLOwner& owner,
    const rgw_placement_rule& tail_placement,
    const std::uint64_t part_number,
    const std::string& part_number_text,
    jspan_context& trace,
    const optional_yield y)
    : context(context),
      object(bucket.bucket, key),
      throttle(rgw::make_throttle(
        rados.ctx()->_conf->rgw_put_obj_min_window_size, y)),
      processor(
        throttle.get(), &rados, bucket, &tail_placement, owner, context,
        object, upload_id, part_number, part_number_text, &dpp, y, trace)
  {
  }

  multipart_part_write_state(
    const DoutPrefixProvider& dpp,
    RGWRados& rados,
    RGWBucketInfo& bucket,
    const rgw_obj_key& key,
    const std::string& upload_id,
    const ACLOwner& owner,
    const rgw_placement_rule& tail_placement,
    const std::uint64_t part_number,
    const std::string& part_number_text,
    jspan_context& trace,
    const optional_yield y)
    : owned_context(std::make_unique<RGWObjectCtx>(nullptr)),
      context(*owned_context),
      object(bucket.bucket, key),
      throttle(rgw::make_throttle(
        rados.ctx()->_conf->rgw_put_obj_min_window_size, y)),
      processor(
        throttle.get(), &rados, bucket, &tail_placement, owner, context,
        object, upload_id, part_number, part_number_text, &dpp, y, trace)
  {
  }
};

} // namespace detail

multipart_metadata_lock::multipart_metadata_lock(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const rgw_obj& metadata,
  std::string lock_name,
  boost::asio::any_io_executor executor,
  const optional_yield y)
  : state(std::make_unique<detail::multipart_metadata_lock_state>(
      dpp, rados, bucket, metadata, std::move(lock_name),
      std::move(executor), y))
{
}

multipart_metadata_lock::multipart_metadata_lock(
  multipart_metadata_lock&&) noexcept = default;

multipart_metadata_lock::~multipart_metadata_lock()
{
  try {
    if (state && state->locked) {
      std::ignore = unlock();
    }

    if (state) {
      state->stop_renewal();
    }
  } catch (...) {
  }
}

int multipart_metadata_lock::lock(const ceph::timespan duration)
{
  if (!state) {
    return -EINVAL;
  }

  if (state->initialization < 0) {
    return state->initialization;
  }

  librados::ObjectWriteOperation operation;
  operation.assert_exists();
  state->lock.set_duration(duration);
  state->lock.set_may_renew(false);
  state->lock.lock_exclusive(&operation);
  const auto ret = rgw_rados_operate(
    &state->dpp, state->ioctx, state->object_id, std::move(operation),
    state->y);

  if (ret < 0) {
    return ret;
  }

  state->locked = true;
  state->start_renewal(duration);

  ceph_assert(state->dpp.get_cct());
  const auto injected_delay =
    state->dpp.get_cct()->_conf.get_val<std::int64_t>(
      "rgw_mp_lock_inject_delay");

  if (0 == injected_delay) {
    return 0;
  }

  ldpp_dout(&state->dpp, 10)
    << "multipart lock injecting delay after acquisition" << dendl;
  auto timer = boost::asio::basic_waitable_timer<ceph::coarse_mono_clock> {
    state->executor, std::chrono::seconds(injected_delay)
  };

  if (state->y) {
    timer.async_wait(state->y.get_yield_context());
  }

  if (!state->y) {
    timer.wait();
  }

  return 0;
}

int multipart_metadata_lock::unlock()
{
  if (!state || !state->locked) {
    return 0;
  }

  state->stop_renewal();
  librados::ObjectWriteOperation operation;
  operation.assert_exists();
  state->lock.unlock(&operation);
  const auto ret = rgw_rados_operate(
    &state->dpp, state->ioctx, state->object_id, std::move(operation),
    state->y);

  if (0 <= ret || -ENOENT == ret) {
    state->locked = false;
  }

  return ret;
}

bool multipart_metadata_lock::owns_lock() const noexcept
{
  return state && state->locked;
}

void multipart_metadata_lock::assert_locked(
  librados::ObjectWriteOperation& operation) const
{
  ceph_assert(state);
  state->lock.assert_locked_exclusive(&operation);
}

void multipart_metadata_lock::disarm() noexcept
{
  if (!state) {
    return;
  }

  try {
    state->stop_renewal();
  } catch (...) {
  }

  state->locked = false;
}

rgw_obj multipart_metadata_object(
  const RGWBucketInfo& bucket, const RGWMPObj& upload)
{
  rgw_obj object {
    bucket.bucket,
    rgw_obj_key {upload.get_meta(), {}, RGW_OBJ_NS_MULTIPART}
  };
  object.set_in_extra_data(true);
  object.index_hash_source = upload.get_key();

  return object;
}

namespace {

using part_prefixes = multipart_part_prefixes::mapped_type;

int dispose_chain(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  cls_rgw_obj_chain& chain,
  const std::string& tag,
  const optional_yield y)
{
  if (nullptr == rados.get_gc()) {
    rados.delete_objs_inline(&dpp, chain, tag, y);
    return 0;
  }

  auto [ret, leftover] = rados.send_chain_to_gc(chain, tag, y);

  if (ret < 0 && leftover) {
    ldpp_dout(&dpp, 5)
      << "multipart garbage submission returned " << ret << dendl;

    if (-ENOENT == ret) {
      return -ERR_NO_SUCH_UPLOAD;
    }

    rados.delete_objs_inline(&dpp, *leftover, tag, y);
  }

  return 0;
}

int cleanup_part_history(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  RGWUploadPartInfo& part,
  std::list<rgw_obj_index_key>& remove_objects,
  part_prefixes& processed,
  const optional_yield y)
{
  cls_rgw_obj_chain chain;

  for (const auto& prefix : part.past_prefixes) {
    if (!processed.emplace(prefix).second) {
      continue;
    }

    rgw_obj past_object;
    past_object.init_ns(
      bucket.bucket, prefix + "." + std::to_string(part.num),
      RGW_OBJ_NS_MULTIPART);
    rgw_obj_index_key index_key;
    past_object.key.get_index_key(&index_key);
    remove_objects.push_back(std::move(index_key));

    auto manifest = part.manifest;
    manifest.set_prefix(prefix);

    for (auto stripe = manifest.obj_begin(&dpp);
         stripe != manifest.obj_end(&dpp); ++stripe) {
      const auto raw = stripe.get_location().get_raw_obj(&rados);
      chain.push_obj(
        raw.pool.to_str(), cls_rgw_obj_key {raw.oid}, raw.loc);
    }
  }

  return dispose_chain(dpp, rados, chain, upload.get_upload_id(), y);
}

int delete_unmanifested_part(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  const RGWUploadPartInfo& part,
  const optional_yield y)
{
  RGWObjectCtx context {nullptr};
  rgw_obj object;
  object.init_ns(
    bucket.bucket, upload.get_part(part.num), RGW_OBJ_NS_MULTIPART);
  object.index_hash_source = upload.get_key();
  RGWRados::Object target {&rados, bucket, context, object};
  target.set_versioning_disabled(true);
  RGWRados::Object::Delete deletion {&target};
  deletion.params.bucket_owner = bucket.owner;
  deletion.params.versioning_status = 0;

  const auto ret = deletion.delete_obj(y, &dpp, false, false, false);
  return -ENOENT == ret ? 0 : ret;
}

struct abort_cleanup final {
  std::list<rgw_obj_index_key> remove_objects;
  std::uint64_t accounted_size = 0;
};

auto collect_abort_cleanup(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  const std::optional<
    std::reference_wrapper<const multipart_metadata_lock>> commit_lock,
  const optional_yield y) -> std::expected<abort_cleanup, int>
{
  abort_cleanup cleanup;
  multipart_part_prefixes processed;
  cls_rgw_obj_chain chain;
  const auto metadata = multipart_metadata_object(bucket, upload);
  std::uint32_t marker = 0;

  for (;;) {
    if (commit_lock && !commit_lock->get().owns_lock()) {
      return std::unexpected {-ERR_INTERNAL_ERROR};
    }
    auto page = read_multipart_parts(
      dpp, rados, bucket, upload, 1000, marker, y);

    if (!page) {
      return std::unexpected {page.error()};
    }

    for (auto& [part_number, part] : page->parts) {
      if (commit_lock && !commit_lock->get().owns_lock()) {
        return std::unexpected {-ERR_INTERNAL_ERROR};
      }
      cleanup.accounted_size += part.accounted_size;

      if (std::empty(part.manifest)) {
        const auto ret = delete_unmanifested_part(
          dpp, rados, bucket, upload, part, y);

        if (ret < 0) {
          return std::unexpected {ret};
        }

        continue;
      }

      auto& prefixes = processed[part_number];
      const auto prefix = part.manifest.get_prefix();

      if (prefixes.emplace(prefix).second) {
        rados.update_gc_chain(&dpp, metadata, part.manifest, &chain);
        auto first = part.manifest.obj_begin(&dpp);

        if (first != part.manifest.obj_end(&dpp)) {
          const auto raw = first.get_location().get_raw_obj(&rados);
          rgw_obj head;
          RGWSI_Tier_RADOS::raw_obj_to_obj(bucket.bucket, raw, &head);
          rgw_obj_index_key index_key;
          head.key.get_index_key(&index_key);
          cleanup.remove_objects.push_back(std::move(index_key));
        }
      }

      const auto ret = cleanup_part_history(
        dpp, rados, bucket, upload, part, cleanup.remove_objects,
        prefixes, y);

      if (ret < 0) {
        return std::unexpected {ret};
      }
    }

    if (!page->truncated) {
      break;
    }

    marker = page->next_marker;
  }

  if (commit_lock && !commit_lock->get().owns_lock()) {
    return std::unexpected {-ERR_INTERNAL_ERROR};
  }

  const auto ret = dispose_chain(
    dpp, rados, chain, upload.get_upload_id(), y);

  if (ret < 0) {
    return std::unexpected {ret};
  }

  return cleanup;
}

int collect_completion_orphans(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  multipart_complete_result& completion,
  const optional_yield y)
{
  cls_rgw_obj_chain chain;
  const auto metadata = multipart_metadata_object(bucket, upload);
  std::uint32_t marker = 0;

  for (;;) {
    auto page = read_multipart_parts(
      dpp, rados, bucket, upload, 1000, marker, y);

    if (!page) {
      return page.error();
    }

    for (auto& [part_number, part] : page->parts) {
      auto& prefixes = completion.processed_prefixes[part_number];

      if (std::empty(part.manifest)) {
        const auto ret = delete_unmanifested_part(
          dpp, rados, bucket, upload, part, y);

        if (ret < 0) {
          return ret;
        }

        continue;
      }

      const auto prefix = part.manifest.get_prefix();

      if (prefixes.emplace(prefix).second) {
        rados.update_gc_chain(&dpp, metadata, part.manifest, &chain);
        auto first = part.manifest.obj_begin(&dpp);

        if (first != part.manifest.obj_end(&dpp)) {
          const auto raw = first.get_location().get_raw_obj(&rados);
          rgw_obj head;
          RGWSI_Tier_RADOS::raw_obj_to_obj(bucket.bucket, raw, &head);
          rgw_obj_index_key index_key;
          head.key.get_index_key(&index_key);
          completion.remove_objects.push_back(std::move(index_key));
        }
      }

      const auto ret = cleanup_part_history(
        dpp, rados, bucket, upload, part, completion.remove_objects,
        prefixes, y);

      if (ret < 0) {
        return ret;
      }
    }

    if (!page->truncated) {
      break;
    }

    marker = page->next_marker;
  }

  return dispose_chain(dpp, rados, chain, upload.get_upload_id(), y);
}

void retain_page(multipart_part_page& page, const std::uint32_t max_parts)
{
  const auto retained = std::min<std::size_t>(max_parts, std::size(page.parts));
  auto first_removed = std::next(std::begin(page.parts), retained);

  page.truncated = first_removed != std::end(page.parts);
  page.parts.erase(first_removed, std::end(page.parts));

  if (!std::empty(page.parts)) {
    page.next_marker = std::prev(std::end(page.parts))->first;
  }
}

} // namespace

auto read_multipart_uploads(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, const std::string_view prefix,
  const std::string_view metadata_marker, const std::string_view delimiter,
  const int max_uploads, const optional_yield y) noexcept
  -> std::expected<multipart_upload_page, int>
try
{
  RGWRados::Bucket target {&rados, bucket};
  RGWRados::Bucket::List listing {&target};
  listing.params.prefix = prefix;
  listing.params.marker.name = metadata_marker;
  listing.params.delim = delimiter;
  listing.params.ns = RGW_OBJ_NS_MULTIPART;
  listing.params.access_list_filter = MultipartMetaFilter;

  RGWMPObj marker;
  if (!std::empty(metadata_marker) && marker.from_meta(listing.params.marker.name) &&
      std::empty(marker.get_upload_id())) {
    // Appending an empty upload id changes the key's lexical position. Seek
    // from the logical key, then exclude all of its uploads after projection.
    listing.params.marker = marker.get_key();
    listing.params.after_key = marker.get_key();
  }

  multipart_upload_page page;
  const auto ret = listing.list_objects(
    &dpp, max_uploads, &page.uploads, &page.common_prefixes, &page.truncated, y);
  if (ret < 0) {
    return std::unexpected {ret};
  }
  page.next_marker = listing.get_next_marker();
  return page;
}
catch (...)
{
  ldpp_dout_fmt(&dpp, 5, "multipart upload listing failed");
  return std::unexpected {-EIO};
}

auto read_multipart_upload_listing(
  const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
  const upload_listing_request& request, const optional_yield y) noexcept
  -> std::expected<upload_listing_page, int>
try
{
  if (0 > request.maximum) {
    return std::unexpected {-EINVAL};
  }
  if (const auto marker = parse_upload_marker(request.key_marker, request.upload_id_marker); !marker) {
    return std::unexpected {marker.error()};
  }
  auto mode = multipart_upload_listing_mode(dpp, rados, bucket, y);
  if (!mode) { return std::unexpected {mode.error()}; }
  if (*mode == metadata_index_mode::ordered_v1) {
    return read_multipart_upload_listing(dpp, rados, bucket, bucket.layout.current_index, request, {}, y);
  }
  if (!request.key_marker.empty() && upload_marker_version(request.upload_id_marker)) {
    return std::unexpected {-EINVAL};
  }
  const auto marker = request.key_marker.empty() ? std::string {} :
    RGWMPObj {std::string {request.key_marker}, std::string {request.upload_id_marker}}.get_meta();
  auto native = read_multipart_uploads(
    dpp, rados, bucket, request.prefix, marker, request.delimiter, request.maximum, y);
  if (!native) {
    return std::unexpected {native.error()};
  }
  upload_listing_page page {
    .common_prefixes = std::move(native->common_prefixes),
    .truncated = native->truncated
  };
  page.uploads.reserve(native->uploads.size());
  for (auto& row : native->uploads) {
    auto entry = make_upload_listing_entry(std::move(row));
    if (!entry) {
      return std::unexpected {entry.error()};
    }
    page.uploads.push_back(std::move(*entry));
  }
  page.set_raw_next_marker();
  return page;
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  ldpp_dout_fmt(&dpp, 5, "multipart upload response materialization failed");
  return std::unexpected {-EIO};
}

multipart_upload_init_result initiate_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const rgw_obj_key& object,
  const ACLOwner& owner,
  const std::optional<initiator>& actor,
  const multipart_upload_info& information,
  std::map<std::string, buffer::list>& attrs,
  jspan_context& trace,
  const optional_yield y) noexcept
try
{
  multipart_upload_init_result result;
  RGWObjectCtx context {nullptr};
  const req_context request_context {&dpp, y, nullptr};

  constexpr unsigned maximum_attempts = 4;
  for (unsigned attempt = 0; attempt < maximum_attempts; ++attempt) {
    result.upload_id = MULTIPART_UPLOAD_ID_PREFIX;
    result.upload_id += gen_rand_alphanumeric(rados.ctx(), 32);

    const RGWMPObj upload {object.name, result.upload_id};
    const auto metadata = multipart_metadata_object(bucket, upload);
    auto reservation = reserve_multipart_metadata(dpp, rados, bucket, upload, y);
    if (!reservation) {
      result.code = reservation.error();
      result.mutation = -ETIMEDOUT == result.code
        ? rgw::mutation_state::indeterminate : rgw::mutation_state::not_committed;
      if (-EEXIST == result.code) {
        continue;
      }
      return result;
    }

    context.set_atomic(metadata, true);
    RGWRados::Object target {&rados, bucket, context, metadata};
    target.set_versioning_disabled(true);
    RGWRados::Object::Write write {&target};
    auto stored_information = information;
    const auto initiated = ceph::real_clock::now();
    stored_information.creation = creation_record {
      .initiated = initiated,
      .observed = initiated,
      .actor = actor
    };
    buffer::list encoded;
    encode(stored_information, encoded);

    write.meta.owner = owner;
    write.meta.bucket_owner = bucket.owner;
    write.meta.category = RGWObjCategory::MultiMeta;
    write.meta.multipart_reservation = std::move(*reservation);
    write.meta.set_mtime = initiated;
    write.meta.mtime = &result.mtime;
    write.meta.data = &encoded;
    write.meta.report_mutation_state = true;
    write.meta.multipart = listing_descriptor {
      .creation = *stored_information.creation,
      .storage_class = stored_information.dest_placement.get_storage_class(),
      .checksum_type = stored_information.cksum_type,
      .checksum_flags = stored_information.cksum_flags
    };

    result.code = write.write_meta(
      encoded.length(), 0, attrs, request_context, trace, false);
    result.mutation = write.result.mutation_state;
    if (rgw::mutation_state::not_committed == result.mutation &&
        (-EEXIST == result.code || -ECANCELED == result.code || -ENOENT == result.code)) {
      continue;
    }
    return result;
  }
  result.code = -EAGAIN;
  return result;
}
catch (const std::exception& error)
{
  ldpp_dout_fmt(&dpp, 5, "multipart initiation failed: {}", error.what());

  return multipart_upload_init_result {
    .mutation = rgw::mutation_state::indeterminate, .code = -EIO};
}
catch (...)
{
  ldpp_dout_fmt(&dpp, 5, "multipart initiation failed");

  return multipart_upload_init_result {
    .mutation = rgw::mutation_state::indeterminate, .code = -EIO};
}

auto read_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  const optional_yield y) noexcept
  -> std::expected<multipart_upload_state, int>
try
{
  multipart_upload_state result;
  RGWObjectCtx context {nullptr};
  const auto metadata = multipart_metadata_object(bucket, upload);
  context.set_prefetch_data(metadata);

  RGWRados::Object source {&rados, bucket, context, metadata};
  source.set_versioning_disabled(true);
  RGWRados::Object::Read read {&source};
  read.params.attrs = &result.attrs;
  read.params.lastmod = &result.mtime;
  read.params.objv_tracker = &result.version;

  const auto ret = read.prepare(y, &dpp);

  if (-ENOENT == ret) {
    return std::unexpected {-ERR_NO_SUCH_UPLOAD};
  }

  if (ret < 0) {
    return std::unexpected {ret};
  }

  // Keep the prefetched body with its attrs and class version. Refuse an
  // incomplete observation instead of falling back to another body read.
  const auto& observed = context.get_state(read.state.obj)->state;
  if (0 == observed.size) {
    return std::unexpected {-ERR_NO_SUCH_UPLOAD};
  }
  if (result.attrs.contains(metadata_reservation_attribute)) {
    return std::unexpected {-EIO}; // A reservation cannot also contain a usable body.
  }
  if (observed.size > observed.data.length()) {
    return std::unexpected {-E2BIG};
  }
  if (observed.size != observed.data.length()) {
    return std::unexpected {-EIO};
  }

  auto position = observed.data.cbegin();
  decode(result.information, position);

  return result;
}
catch (const buffer::error& error)
{
  ldpp_dout_fmt(&dpp, 0, "failed to decode multipart upload: {}",
                error.what());

  return std::unexpected {-EIO};
}
catch (const std::exception& error)
{
  ldpp_dout_fmt(&dpp, 5, "multipart metadata read failed: {}", error.what());

  return std::unexpected {-EIO};
}
catch (...)
{
  ldpp_dout_fmt(&dpp, 5, "multipart metadata read failed");

  return std::unexpected {-EIO};
}

multipart_abort_result abort_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  const std::optional<
    std::reference_wrapper<const multipart_metadata_lock>> commit_lock,
  const optional_yield y) noexcept
try
{
  static constexpr std::size_t maximum_attempts = 15;

  for (std::size_t attempt = 0; attempt < maximum_attempts; ++attempt) {
    if (commit_lock && !commit_lock->get().owns_lock()) {
      return multipart_abort_result {.code = -ERR_INTERNAL_ERROR};
    }
    auto upload_state = read_multipart_upload(dpp, rados, bucket, upload, y);

    if (!upload_state) {
      return multipart_abort_result {.code = upload_state.error()};
    }

    auto cleanup = collect_abort_cleanup(dpp, rados, bucket, upload, commit_lock, y);

    if (!cleanup) {
      return multipart_abort_result {.code = cleanup.error()};
    }

    RGWObjectCtx context {nullptr};
    auto metadata = multipart_metadata_object(bucket, upload);
    RGWRados::Object target {&rados, bucket, context, metadata};
    target.set_versioning_disabled(true);
    RGWRados::Object::Delete deletion {&target};
    deletion.params.bucket_owner = bucket.owner;
    deletion.params.versioning_status = 0;
    deletion.params.remove_objs = std::empty(cleanup->remove_objects)
      ? nullptr
      : &cleanup->remove_objects;
    deletion.params.abortmp = true;
    deletion.params.parts_accounted_size = cleanup->accounted_size;
    // Zero is an observed missing class version, not an unconditional delete.
    deletion.params.check_objv = upload_state->version.version_for_read();
    deletion.params.multipart_lock = commit_lock;
    deletion.params.report_mutation_state = true;

    if (commit_lock && !commit_lock->get().owns_lock()) {
      return multipart_abort_result {.code = -ERR_INTERNAL_ERROR};
    }

    const auto ret = deletion.delete_obj(y, &dpp, false, false, false);
    const auto mutation = deletion.result.mutation_state;

    if (-ECANCELED == ret && rgw::mutation_state::not_committed == mutation) {
      ldpp_dout(&dpp, 20)
        << "multipart abort metadata changed during deletion; retrying"
        << dendl;
      continue;
    }

    return multipart_abort_result {
      .mutation = mutation,
      .code = -ENOENT == ret ? -ERR_NO_SUCH_UPLOAD : ret
    };
  }

  return multipart_abort_result {.code = -ECANCELED};
}
catch (const std::exception& error)
{
  ldpp_dout_fmt(&dpp, 5, "multipart abort failed: {}", error.what());

  return multipart_abort_result {.mutation = rgw::mutation_state::indeterminate, .code = -EIO};
}
catch (...)
{
  ldpp_dout_fmt(&dpp, 5, "multipart abort failed");

  return multipart_abort_result {.mutation = rgw::mutation_state::indeterminate, .code = -EIO};
}

multipart_complete_result complete_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  const multipart_upload_state& upload_state,
  multipart_complete_request request,
  jspan_context& trace,
  const optional_yield y) noexcept
try
{
  multipart_complete_result result;
  result.upload_version = upload_state.version;
  result.upload_time = upload_state.mtime;

  MD5 hash;
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  RGWObjManifest manifest;
  std::vector<std::pair<std::uint32_t, std::string>> part_keys;
  std::unique_ptr<rgw::cksum::Combiner> checksum_combiner;
  const auto checksum_type = upload_state.information.cksum_type;

  if (rgw::cksum::Type::none != checksum_type) {
    checksum_combiner = rgw::cksum::CombinerFactory(
      checksum_type, upload_state.information.cksum_flags);
  }

  const auto encryption = request.attrs.find(RGW_ATTR_CRYPT_MODE);
  const auto aead = encryption != std::end(request.attrs) &&
    is_aead_mode(encryption->second.to_str());
  std::uint64_t plaintext_size = 0;
  std::size_t handled_parts = 0;
  std::size_t total_parts = 0;
  auto requested = std::begin(request.part_etags);
  std::uint32_t marker = 0;

  for (;;) {
    auto page = read_multipart_parts(
      dpp, rados, bucket, upload, 1000, marker, y);

    if (!page) {
      result.code = page.error();
      return result;
    }

    total_parts += std::size(page->parts);

    for (auto& [part_number, part] : page->parts) {
      if (requested == std::end(request.part_etags)) {
        break;
      }

      if (1 + handled_parts < std::size(request.part_etags) &&
          part.accounted_size < rados.ctx()->_conf->rgw_multipart_min_part_size) {
        result.code = -ERR_TOO_SMALL;
        return result;
      }

      if (requested->first != static_cast<int>(part_number)) {
        ldpp_dout(&dpp, 0)
          << "multipart part number mismatch: requested " << requested->first
          << ", uploaded " << part_number << dendl;
        result.code = -ERR_INVALID_PART;
        return result;
      }

      const auto requested_etag = rgw_string_unquote(requested->second);

      if (requested_etag != part.etag) {
        ldpp_dout(&dpp, 0)
          << "multipart ETag mismatch for part " << part_number << dendl;
        result.code = -ERR_INVALID_PART;
        return result;
      }

      std::array<char, CEPH_CRYPTO_MD5_DIGESTSIZE> decoded_etag;
      const auto decoded = hex_to_buf(
        part.etag.c_str(), decoded_etag.data(), std::size(decoded_etag));

      if (static_cast<int>(std::size(decoded_etag)) != decoded) {
        result.code = -ERR_INVALID_PART;
        return result;
      }

      hash.Update(
        reinterpret_cast<const unsigned char *>(decoded_etag.data()),
        std::size(decoded_etag));

      if (checksum_combiner) {
        if (!part.cksum || part.cksum->type != checksum_type) {
          result.code = -ERR_INVALID_REQUEST;
          return result;
        }

        checksum_combiner->append(*part.cksum, part.accounted_size);
      }

      rgw_obj source;
      source.init_ns(
        bucket.bucket, upload.get_part(part.num), RGW_OBJ_NS_MULTIPART);
      auto& prefixes = result.processed_prefixes[part.num];

      if (std::empty(part.manifest)) {
        ldpp_dout(&dpp, 0)
          << "empty manifest for multipart object " << source << dendl;
        result.code = -ERR_INVALID_PART;
        return result;
      }

      manifest.append(
        &dpp, part.manifest, rados.svc.zone->get_zonegroup(),
        rados.svc.zone->get_zone_params());
      const auto prefix = part.manifest.get_prefix();
      prefixes.emplace(prefix);

      if (!std::empty(prefix)) {
        source.init_ns(
          bucket.bucket, prefix + "." + std::to_string(part.num),
          RGW_OBJ_NS_MULTIPART);
      }

      const auto part_compressed = "none" != part.cs_info.compression_type;

      if (0 < handled_parts &&
          (part_compressed != result.compressed ||
           result.compression.compression_type !=
             part.cs_info.compression_type ||
           (result.compression.compressor_message &&
            result.compression.compressor_message !=
              part.cs_info.compressor_message))) {
        result.code = -ERR_INVALID_PART;
        return result;
      }

      if (part_compressed) {
        std::uint64_t new_offset = 0;

        if (!std::empty(result.compression.blocks)) {
          const auto& last = result.compression.blocks.back();
          new_offset = last.new_ofs + last.len;
        }

        for (const auto& block : part.cs_info.blocks) {
          auto combined = compression_block {
            .old_ofs = block.old_ofs + result.compression.orig_size,
            .new_ofs = new_offset,
            .len = block.len
          };
          result.compression.blocks.push_back(combined);
          new_offset = combined.new_ofs + combined.len;
        }

        if (!result.compressed) {
          result.compression.compression_type =
            part.cs_info.compression_type;
          result.compression.compressor_message =
            part.cs_info.compressor_message;
        }

        result.compression.orig_size += part.cs_info.orig_size;
        result.compressed = true;
      }

      rgw_obj_index_key remove_key;
      source.key.get_index_key(&remove_key);
      result.remove_objects.push_back(std::move(remove_key));
      const auto cleanup = cleanup_part_history(
        dpp, rados, bucket, upload, part, result.remove_objects,
        prefixes, y);

      if (cleanup < 0) {
        result.code = cleanup;
        return result;
      }

      result.size += part.size;
      result.accounted_size += part.accounted_size;

      if (aead) {
        part_keys.emplace_back(part.num, part.crypt_salt);
        plaintext_size += part_compressed
          ? part.accounted_size
          : aead_encrypted_to_plaintext_size(part.size);
      }

      ++requested;
      ++handled_parts;
    }

    if (!page->truncated) {
      break;
    }

    marker = page->next_marker;
  }

  if (total_parts != std::size(request.part_etags) ||
      requested != std::end(request.part_etags)) {
    result.code = -ERR_INVALID_PART;
    return result;
  }

  std::array<unsigned char, CEPH_CRYPTO_MD5_DIGESTSIZE> final_etag;
  hash.Final(final_etag.data());
  result.etag.reserve(2 * std::size(final_etag) + 16);
  buf_to_hex(final_etag, std::back_inserter(result.etag));
  fmt::format_to(
    std::back_inserter(result.etag), "-{}", std::size(request.part_etags));
  buffer::list etag;
  etag.append(result.etag);
  request.attrs.insert_or_assign(RGW_ATTR_ETAG, std::move(etag));

  if (checksum_combiner) {
    result.checksum = checksum_combiner->final();
    result.armored_checksum = result.checksum->to_armor();

    if (result.checksum->composite()) {
      fmt::format_to(
        std::back_inserter(*result.armored_checksum), "-{}",
        std::size(request.part_etags));
    }

    if (!std::empty(request.supplied_checksum) &&
        request.supplied_checksum != *result.armored_checksum) {
      auto comparable_size = std::size(*result.armored_checksum);

      if (result.checksum->composite()) {
        comparable_size -= std::size(fmt::format(
          "-{}", std::size(request.part_etags)));
      }

      if (request.supplied_checksum.substr(0, comparable_size) !=
          std::string_view {*result.armored_checksum}.substr(
            0, comparable_size)) {
        result.code = -ERR_BAD_DIGEST;
        return result;
      }
    }

    buffer::list encoded_checksum;
    result.checksum->encode(encoded_checksum);
    request.attrs.insert_or_assign(
      RGW_ATTR_CKSUM, std::move(encoded_checksum));
  }

  if (upload_state.information.obj_retention_exist) {
    buffer::list retention;
    upload_state.information.obj_retention.encode(retention);
    request.attrs.insert_or_assign(
      RGW_ATTR_OBJECT_RETENTION, std::move(retention));
  }

  if (upload_state.information.obj_legal_hold_exist) {
    buffer::list legal_hold;
    upload_state.information.obj_legal_hold.encode(legal_hold);
    request.attrs.insert_or_assign(
      RGW_ATTR_OBJECT_LEGAL_HOLD, std::move(legal_hold));
  }

  if (result.compressed) {
    buffer::list compression;
    encode(result.compression, compression);
    request.attrs.insert_or_assign(
      RGW_ATTR_COMPRESSION, std::move(compression));
  }

  if (aead) {
    buffer::list original_size;
    original_size.append(std::to_string(plaintext_size));
    request.attrs.insert_or_assign(
      RGW_ATTR_CRYPT_ORIGINAL_SIZE, std::move(original_size));
    buffer::list encoded_keys;
    using ceph::encode;
    encode(part_keys, encoded_keys);
    request.attrs.insert_or_assign(
      RGW_ATTR_CRYPT_PART_NUMS, std::move(encoded_keys));
  }

  if (request.commit_lock && !request.commit_lock->get().owns_lock()) {
    result.code = -ERR_INTERNAL_ERROR;
    return result;
  }

  request.context.set_atomic(request.object, true);
  RGWRados::Object target {
    &rados, bucket, request.context, request.object
  };
  RGWRados::Object::Write write {&target};
  write.meta.manifest = &manifest;
  write.meta.remove_objs = &result.remove_objects;
  write.meta.ptag = &request.tag;
  write.meta.owner = request.owner;
  write.meta.bucket_owner = bucket.owner;
  write.meta.flags = PUT_OBJ_CREATE;
  write.meta.modify_tail = true;
  write.meta.completeMultipart = true;
  write.meta.olh_epoch = request.olh_epoch;
  write.meta.if_match = request.if_match;
  write.meta.if_nomatch = request.if_none_match;
  write.meta.report_mutation_state = true;
  const req_context context {&dpp, y, nullptr};
  result.code = write.write_meta(
    result.size, result.accounted_size, request.attrs, context, trace);
  result.mutation = write.result.mutation_state;

  return result;
}
catch (const std::exception& error)
{
  ldpp_dout_fmt(&dpp, 5, "multipart completion failed: {}", error.what());

  return multipart_complete_result {
    .mutation = rgw::mutation_state::indeterminate,
    .code = -EIO
  };
}
catch (...)
{
  ldpp_dout_fmt(&dpp, 5, "multipart completion failed");

  return multipart_complete_result {
    .mutation = rgw::mutation_state::indeterminate,
    .code = -EIO
  };
}

int finish_multipart_upload(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  multipart_complete_result& completion,
  const multipart_metadata_lock& commit_lock,
  const optional_yield y) noexcept
try
{
  static constexpr std::size_t maximum_attempts = 15;
  completion.remove_objects.clear();
  auto version = completion.upload_version;

  for (std::size_t attempt = 0; attempt < maximum_attempts; ++attempt) {
    RGWObjectCtx context {nullptr};
    auto metadata = multipart_metadata_object(bucket, upload);
    RGWRados::Object target {&rados, bucket, context, metadata};
    target.set_versioning_disabled(true);
    RGWRados::Object::Delete deletion {&target};
    deletion.params.bucket_owner = bucket.owner;
    deletion.params.versioning_status = 0;
    deletion.params.remove_objs = std::empty(completion.remove_objects)
      ? nullptr
      : &completion.remove_objects;
    deletion.params.check_objv = version.version_for_read();
    deletion.params.multipart_lock = std::cref(commit_lock);

    if (!commit_lock.owns_lock()) {
      return -ERR_INTERNAL_ERROR;
    }

    const auto ret = deletion.delete_obj(y, &dpp, false, false, false);

    if (0 <= ret || -ENOENT == ret) {
      return 0;
    }

    if (-ECANCELED != ret || 1 + attempt == maximum_attempts) {
      return ret;
    }

    ldpp_dout(&dpp, 20)
      << "multipart completion metadata changed during deletion; retrying"
      << dendl;
    auto upload_state = read_multipart_upload(dpp, rados, bucket, upload, y);

    if (!upload_state) {
      return -ERR_NO_SUCH_UPLOAD == upload_state.error()
        ? 0
        : upload_state.error();
    }

    version = upload_state->version;
    const auto cleanup = collect_completion_orphans(
      dpp, rados, bucket, upload, completion, y);

    if (cleanup < 0) {
      return cleanup;
    }
  }

  return -ECANCELED;
}
catch (const std::exception& error)
{
  ldpp_dout_fmt(
    &dpp, 5, "multipart completion cleanup failed: {}", error.what());

  return -EIO;
}
catch (...)
{
  ldpp_dout_fmt(&dpp, 5, "multipart completion cleanup failed");

  return -EIO;
}

multipart_part_write_session::multipart_part_write_session(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  RGWObjectCtx& context,
  const rgw_obj_key& object,
  const std::string& upload_id,
  const ACLOwner& owner,
  const rgw_placement_rule& tail_placement,
  const std::uint64_t part_number,
  const std::string& part_number_text,
  jspan_context& trace,
  const optional_yield y)
  : state(std::make_unique<detail::multipart_part_write_state>(
      dpp, rados, bucket, context, object, upload_id, owner, tail_placement,
      part_number, part_number_text, trace, y))
{
}

multipart_part_write_session::multipart_part_write_session(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  RGWBucketInfo& bucket,
  const rgw_obj_key& object,
  const std::string& upload_id,
  const ACLOwner& owner,
  const rgw_placement_rule& tail_placement,
  const std::uint64_t part_number,
  const std::string& part_number_text,
  jspan_context& trace,
  const optional_yield y)
  : state(std::make_unique<detail::multipart_part_write_state>(
      dpp, rados, bucket, object, upload_id, owner, tail_placement,
      part_number, part_number_text, trace, y))
{
}

multipart_part_write_session::multipart_part_write_session(
  multipart_part_write_session&&) noexcept = default;

multipart_part_write_session::~multipart_part_write_session() = default;

multipart_part_write_session& multipart_part_write_session::operator=(
  multipart_part_write_session&&) noexcept = default;

int multipart_part_write_session::prepare(const optional_yield y)
{
  return state->processor.prepare(y);
}

int multipart_part_write_session::process(
  buffer::list&& data, const std::uint64_t offset)
{
  return state->processor.process(std::move(data), offset);
}

void multipart_part_write_session::set_compressed() noexcept
{
  state->context.set_compressed(state->object);
}

multipart_part_write_result multipart_part_write_session::complete(
  const DoutPrefixProvider& dpp,
  const multipart_part_write_completion& completion) && noexcept
try
{
  multipart_part_write_result result;

  if (!state) {
    result.code = -EINVAL;
    return result;
  }

  result.code = state->processor.complete(
    completion.size, completion.etag, &result.mtime, completion.set_mtime,
    completion.attrs, completion.checksum, completion.delete_at,
    completion.if_match, completion.if_none_match,
    completion.user_data ? &completion.user_data->get() : nullptr,
    nullptr, &result.canceled, completion.context, completion.flags,
    &state->mutation);
  result.mutation = state->mutation;
  state.reset();

  return result;
}
catch (const std::exception& error)
{
  if (state) {
    state->processor.retain_written();
  }

  ldpp_dout_fmt(&dpp, 5, "multipart part write failed: {}", error.what());

  return multipart_part_write_result {
    .mutation = rgw::mutation_state::indeterminate,
    .code = -EIO
  };
}
catch (...)
{
  if (state) {
    state->processor.retain_written();
  }

  ldpp_dout_fmt(&dpp, 5, "multipart part write failed");

  return multipart_part_write_result {
    .mutation = rgw::mutation_state::indeterminate,
    .code = -EIO
  };
}

auto read_multipart_parts(
  const DoutPrefixProvider& dpp,
  RGWRados& rados,
  const RGWBucketInfo& bucket,
  const RGWMPObj& upload,
  const std::uint32_t max_parts,
  const std::uint32_t marker,
  const optional_yield y,
  const bool assume_unsorted) noexcept
  -> std::expected<multipart_part_page, int>
try
{
  auto object = multipart_metadata_object(bucket, upload);

  rgw_raw_obj raw_object;
  rados.obj_to_raw(bucket.placement_rule, object, &raw_object);
  auto system_object = rados.svc.sysobj->get_obj(raw_object);
  const auto sorted = is_v2_upload_id(upload.get_upload_id()) &&
                      !assume_unsorted;
  std::map<std::string, buffer::list> encoded;
  int ret = 0;

  if (sorted) {
    const auto omap_marker = fmt::format("part.{:08}", marker);
    ret = system_object.omap().get_vals(
      &dpp, omap_marker, 1ull + max_parts, &encoded, nullptr, y);
  }

  if (!sorted) {
    ret = system_object.omap().get_all(&dpp, &encoded, y);
  }

  if (ret < 0) {
    return std::unexpected {ret};
  }

  // The extra sorted row witnesses truncation; only retained rows need decoding
  // and the mixed-writer order check:
  const auto lookahead = sorted && encoded.size() > max_parts;
  const auto maximum = sorted ? max_parts : encoded.size();
  std::uint64_t expected = 1ull + marker;
  multipart_part_page page;

  for (auto& encoded_part : encoded | std::views::take(maximum)) {
    auto position = encoded_part.second.cbegin();
    RGWUploadPartInfo part;
    decode(part, position);

    if (sorted && expected != part.num) {
      return read_multipart_parts(dpp, rados, bucket, upload, max_parts, marker, y, true);
    }
    ++expected;

    if (marker < part.num) {
      page.parts.insert_or_assign(part.num, std::move(part));
    }
  }

  retain_page(page, max_parts);
  page.truncated = page.truncated || lookahead;

  return page;
}
catch (const std::exception& error)
{
  ldpp_dout(&dpp, 0) << "ERROR: failed to list multipart parts: "
                     << error.what() << dendl;
  return std::unexpected {-EIO};
}
catch (...)
{
  ldpp_dout(&dpp, 0) << "ERROR: failed to list multipart parts" << dendl;
  return std::unexpected {-EIO};
}

} // namespace rgw::multipart
