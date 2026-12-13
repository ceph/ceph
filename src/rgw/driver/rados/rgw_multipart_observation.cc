#include "rgw_multipart_observation.h"

#include <algorithm>
#include <cerrno>
#include <iterator>
#include <new>
#include <utility>

#include "rgw_acl.h"
#include "rgw_multipart_index.h"
#include "rgw_multipart_inventory.h"
#include "rgw_rados.h"
#include "rgw_tools.h"
#include "cls/version/cls_version_client.h"
#include "common/dout_fmt.h"
#include "services/svc_tier_rados.h"

namespace rgw::multipart {

auto multipart_upload_observation::present::index_entry(const rgw_obj_key& metadata) const noexcept
  -> std::expected<rgw_bucket_dir_entry, int>
try
{
  if (RGW_OBJ_NS_MULTIPART != metadata.ns || !metadata.instance.empty() ||
      !upload.information.creation || 0 > pool || 0 == epoch || 0 == size) {
    return std::unexpected {-EINVAL};
  }
  rgw_bucket_dir_entry entry;
  metadata.get_index_key(&entry.key);
  const auto identity = parse_metadata_index_name(entry.key.name);
  if (!identity || identity->key.empty() || identity->upload_id.empty()) {
    return std::unexpected {-EINVAL};
  }
  const auto acl = upload.attrs.find(RGW_ATTR_ACL);
  if (std::end(upload.attrs) == acl) {
    return std::unexpected {-EIO};
  }
  RGWAccessControlPolicy policy;
  auto position = acl->second.cbegin();
  policy.decode_owner(position);
  const auto& owner = policy.get_owner();
  if (owner.empty()) {
    return std::unexpected {-EIO};
  }
  entry.ver.pool = pool;
  entry.multipart_source_namespace = source_namespace;
  entry.ver.epoch = epoch;
  entry.exists = true;
  entry.meta.category = RGWObjCategory::MultiMeta;
  entry.meta.size = size;
  entry.meta.accounted_size = 0; // Native metadata bodies do not count toward quota.
  entry.meta.mtime = upload.mtime;
  entry.meta.owner = to_string(owner.id);
  entry.meta.owner_display_name = owner.display_name;
  entry.meta.storage_class = upload.information.dest_placement.get_storage_class();
  if (const auto attr = upload.attrs.find(RGW_ATTR_ETAG); std::end(upload.attrs) != attr) {
    entry.meta.etag = rgw_bl_str(attr->second);
  }
  if (const auto attr = upload.attrs.find(RGW_ATTR_CONTENT_TYPE); std::end(upload.attrs) != attr) {
    entry.meta.content_type = rgw_bl_str(attr->second);
  }
  entry.multipart = listing_descriptor {
    .creation = *upload.information.creation,
    .storage_class = entry.meta.storage_class,
    .checksum_type = upload.information.cksum_type,
    .checksum_flags = upload.information.cksum_flags
  };
  if (const auto attr = upload.attrs.find(RGW_ATTR_ID_TAG); upload.attrs.end() != attr) {
    auto tag = attr->second.to_str();
    if (!tag.empty() && '\0' == tag.back()) {
      tag.pop_back();
      if (std::string::npos == tag.find('\0')) {
        entry.tag = std::move(tag);
      }
    }
  }
  return entry;
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

namespace {

auto resolve_multipart_source(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, const RGWMPObj& upload,
  const std::optional<std::reference_wrapper<const rgw_bucket_dir_entry>> index,
  const std::optional<std::reference_wrapper<const metadata_inventory_scope>> source = {}) noexcept
  -> std::expected<rgw_rados_ref, int>
try
{
  if (upload.get_key().empty() || upload.get_upload_id().empty()) {
    return std::unexpected {-EINVAL};
  }
  const auto metadata = multipart_metadata_object(bucket, upload);
  if (index && (index->get().key.name != metadata.key.get_index_key_name() ||
                !index->get().key.instance.empty())) {
    return std::unexpected {-ESTALE};
  }
  rgw_raw_obj raw;
  if (source) {
    const auto& scope = source->get();
    if (scope.cluster.empty() || scope.pool.empty() || 0 > scope.pool_id) {
      return std::unexpected {-EINVAL};
    }
    std::string cluster;
    if (const auto identified = rados.get_rados_handle()->cluster_fsid(&cluster); 0 > identified) {
      return std::unexpected {identified};
    }
    raw.pool = scope.pool;
    get_obj_bucket_and_oid_loc(metadata, raw.oid, raw.loc);
    if (cluster != scope.cluster || scope.bucket_key != bucket.bucket.get_key() ||
        !raw.oid.ends_with(upload.get_meta()) ||
        raw.oid.substr(0, raw.oid.size() - upload.get_meta().size()) != scope.prefix) {
      return std::unexpected {-ESTALE};
    }
  } else if (!rados.obj_to_raw(bucket.placement_rule, metadata, &raw)) {
    return std::unexpected {-EIO};
  }
  rgw_rados_ref reference;
  if (const auto resolved = rados.get_raw_obj_ref(&dpp, std::move(raw), &reference); 0 > resolved) {
    return std::unexpected {resolved};
  }
  const auto pool = reference.ioctx.get_id();
  if (source && pool != source->get().pool_id) {
    return std::unexpected {-ESTALE};
  }
  if (index && 0 <= index->get().ver.pool && pool != index->get().ver.pool) {
    return std::unexpected {-ESTALE};
  }
  if (index && index->get().multipart_source_namespace &&
      *index->get().multipart_source_namespace != reference.obj.pool.ns) {
    return std::unexpected {-ESTALE};
  }
  return reference;
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto observe_multipart_metadata(
  const DoutPrefixProvider& dpp, RGWRados& rados, rgw_rados_ref& reference,
  const std::optional<std::reference_wrapper<const rgw_bucket_dir_entry>> index,
  const bool bound, const std::uint32_t maximum_attempts, const optional_yield y,
  const std::stop_token cancellation_token) noexcept
  -> std::expected<multipart_upload_observation, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  if (0 == maximum_attempts) {
    return std::unexpected {-EAGAIN};
  }
  const auto pool = reference.ioctx.get_id();
  const bool source_pending = bound && index && std::ranges::any_of(index->get().pending_map,
    [](const auto& pending) { return is_multipart_versioned_source(pending.second.op); });
  const auto missing = [&]() -> std::expected<multipart_upload_observation, int> {
    if (cancellation_token.stop_requested()) {
      return std::unexpected {-ECANCELED};
    }
    if (!bound) {
      return std::unexpected {-ERR_NO_SUCH_UPLOAD};
    }
    // A compound version read can fail before STAT: confirm actual object absence.
    std::uint64_t size;
    const auto status = rados.raw_obj_stat(
      &dpp, reference, &size, nullptr, nullptr, nullptr, nullptr, nullptr, y);
    if (cancellation_token.stop_requested()) {
      return std::unexpected {-ECANCELED};
    }
    if (-ENOENT != status) {
      return std::unexpected {status < 0 ? status : -EAGAIN};
    }
    return multipart_upload_observation {.source = multipart_upload_observation::absent {
      .pool = pool, .source_namespace = reference.obj.pool.ns
    }};
  };

  struct snapshot final {
    multipart_upload_observation::present observation;
    bool reserved = false;
    ::ceph::buffer::list body;
    std::size_t tail_offset = 0;
  };
  const auto observe = [&]() -> std::expected<snapshot, int> {
    snapshot result;
    result.observation.pool = pool;
    result.observation.source_namespace = reference.obj.pool.ns;
    auto& size = result.observation.size;
    auto& state = result.observation.upload;
    const auto status = rados.raw_obj_stat(
      &dpp, reference, &size, &state.mtime, &result.observation.epoch,
      &state.attrs, &result.body, &state.version, y);
    if (-ENOENT == status) {
      return std::unexpected {-ERR_NO_SUCH_UPLOAD};
    }
    if (0 > status) {
      return std::unexpected {status};
    }
    if (const auto marker = state.attrs.find(metadata_reservation_attribute);
        state.attrs.end() != marker) {
      if (size || result.body.length() || !result.observation.epoch ||
          1 != marker->second.length() || marker->second[0] != metadata_reservation_value) {
        return std::unexpected {-EIO};
      }
      result.reserved = true;
      return result;
    }
    if (0 == size || 0 == result.observation.epoch) {
      return std::unexpected {-EIO};
    }
    if (size > result.body.length()) {
      return std::unexpected {-E2BIG};
    }
    if (size != result.body.length()) {
      return std::unexpected {-EIO};
    }
    auto position = result.body.cbegin();
    decode(state.information, position);
    result.tail_offset = result.body.length() - position.get_remaining();
    return result;
  };

  for (std::uint32_t attempt = 0; maximum_attempts > attempt; ++attempt) {
    if (cancellation_token.stop_requested()) {
      return std::unexpected {-ECANCELED};
    }
    auto current = observe();
    if (!current) {
      if (-ERR_NO_SUCH_UPLOAD == current.error()) {
        return missing();
      }
      return std::unexpected {current.error()};
    }
    if (cancellation_token.stop_requested()) {
      return std::unexpected {-ECANCELED};
    }
    auto& observed = current->observation;
    if (index && index->get().ver.epoch > observed.epoch) {
      return std::unexpected {-ESTALE};
    }
    if (current->reserved && !bound) {
      return std::unexpected {-EAGAIN};
    }
    const bool already_frozen = current->reserved || observed.upload.information.creation.has_value();
    const bool class_fence = source_pending || current->reserved;
    if (already_frozen && !class_fence) {
      return multipart_upload_observation {.source = std::move(observed)};
    }
    // A compatible future reader may skip fields that this writer cannot retain.
    if (!already_frozen && 5 < static_cast<unsigned char>(current->body[0])) {
      return std::unexpected {-EOPNOTSUPP};
    }
    const bool indexed = index && index->get().exists &&
      index->get().is_visible() && index->get().is_valid();
    ::ceph::buffer::list frozen;
    if (!already_frozen) {
      observed.upload.information.creation = creation_record {
        .initiated = indexed ? index->get().meta.mtime : observed.upload.mtime,
        .observed = ::ceph::real_clock::now(),
        .origin = indexed ? creation_origin::index_observation : creation_origin::metadata_observation
      };
      encode(observed.upload.information, frozen);
      // Preserve data outside the understood native frame, including opaque tails.
      auto position = current->body.cbegin();
      position.seek(current->tail_offset);
      position.copy(position.get_remaining(), frozen);
      if (frozen.length() > rados.ctx()->_conf->rgw_max_chunk_size) {
        return std::unexpected {-E2BIG};
      }
    }

    ::librados::ObjectWriteOperation operation;
    operation.assert_exists();
    operation.assert_version(observed.epoch);
    if (!already_frozen) {
      operation.write_full(frozen);
    }
    auto mtime = ::ceph::real_clock::to_timespec(observed.upload.mtime);
    operation.mtime2(&mtime);
    ::cls_version_inc(operation);
    const auto status = ::rgw_rados_operate(
      &dpp, reference.ioctx, reference.obj.oid, std::move(operation), y);
    if (-ERANGE == status || -EOVERFLOW == status) {
      continue;
    }
    if (-ENOENT == status) {
      return missing();
    }
    if (0 > status) {
      return std::unexpected {status};
    }
    if (cancellation_token.stop_requested()) {
      return std::unexpected {-ECANCELED};
    }
    auto verified = observe();
    if (!verified) {
      if (-ERR_NO_SUCH_UPLOAD == verified.error()) {
        return missing();
      }
      return std::unexpected {verified.error()};
    }
    if (cancellation_token.stop_requested()) {
      return std::unexpected {-ECANCELED};
    }
    if (current->reserved != verified->reserved ||
        !verified->body.contents_equal(already_frozen ? current->body : frozen)) {
      return std::unexpected {-EIO};
    }
    if (class_fence) {
      const auto& before = *observed.upload.version.version_for_read();
      const auto& after = *verified->observation.upload.version.version_for_read();
      if (verified->observation.epoch <= observed.epoch || !after.ver || after.tag.empty() ||
          (before.ver && (before.tag != after.tag || before.ver >= after.ver))) {
        return std::unexpected {-ESTALE};
      }
      verified->observation.version_fenced = true;
    }
    if (verified->reserved) {
      return multipart_upload_observation {.source = multipart_upload_observation::absent {
        .pool = pool, .source_namespace = reference.obj.pool.ns
      }};
    }
    return multipart_upload_observation {.source = std::move(verified->observation)};
  }
  return std::unexpected {-EAGAIN};
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (const std::exception& error)
{
  ldpp_dout_fmt(&dpp, 5, "multipart observation failed: {}", error.what());
  return std::unexpected {-EIO};
}
catch (...)
{
  return std::unexpected {-EIO};
}

auto publish_multipart_observation_impl(
  const std::optional<std::reference_wrapper<const metadata_inventory_scope>> source,
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, const RGWMPObj& upload,
  const std::optional<std::reference_wrapper<const rgw_bucket_dir_entry>> index,
  const std::uint32_t maximum_attempts, const optional_yield y,
  const std::stop_token cancellation_token) noexcept
  -> std::expected<std::optional<rgw_bucket_dir_entry>, int>
try
{
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  if (upload.get_key().empty() || upload.get_upload_id().empty()) {
    return std::unexpected {-EINVAL};
  }
  if (0 == maximum_attempts) {
    return std::unexpected {-EAGAIN};
  }
  auto reference = resolve_multipart_source(dpp, rados, bucket, upload, index, source);
  if (!reference) {
    return std::unexpected {reference.error()};
  }
  if (cancellation_token.stop_requested()) {
    return std::unexpected {-ECANCELED};
  }
  const bool known_source = index && 0 <= index->get().ver.pool &&
    index->get().multipart_source_namespace.has_value();
  const bool bind_source = source && (!index || known_source);
  const auto metadata = multipart_metadata_object(bucket, upload);
  RGWRados::Bucket target {&rados, bucket};
  RGWRados::Bucket::UpdateIndex update {&target, metadata};
  if (const auto prepared = update.prepare(
        &dpp, CLS_RGW_OP_OBSERVE, nullptr, y, std::nullopt,
        bind_source ? source->get().pool_id : -1,
        bind_source ? source->get().pool.ns : std::string {}); 0 > prepared) {
    return std::unexpected {prepared};
  }
  auto published = observe_multipart_metadata(
    dpp, rados, *reference, index, bind_source || known_source, maximum_attempts, y,
    cancellation_token).and_then(
      [&dpp, &update, y, &cancellation_token](const auto& frozen)
          -> std::expected<multipart_publication, int> {
        if (cancellation_token.stop_requested()) {
          return std::unexpected {-ECANCELED};
        }
        return update.complete(&dpp, frozen, y);
      });
  if (!published) {
    if (const auto cancelled = update.cancel(&dpp, nullptr, y, false); 0 > cancelled) {
      ldpp_dout_fmt(&dpp, 5, "multipart observer cancellation failed: {}", cancelled);
    }
    return std::unexpected {published.error()};
  }
  // A successful native completion consumed this observer, even if peers remain pending.
  if (const auto *absent = std::get_if<multipart_publication::absent>(&published->outcome)) {
    if (absent->pending) {
      return std::unexpected {-EAGAIN};
    }
    return std::nullopt;
  }
  auto& present = std::get<multipart_publication::present>(published->outcome);
  // The native reply decoder has already checked its version against this observation.
  if (!present.entry.exists || !present.completion.published || !present.completion.exists) {
    return std::unexpected {-ESTALE};
  }
  if (present.completion.pending) {
    return std::unexpected {-EAGAIN};
  }
  return std::move(present.entry);
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (const std::exception& error)
{
  ldpp_dout_fmt(&dpp, 5, "multipart publication failed: {}", error.what());
  return std::unexpected {-EIO};
}
catch (...)
{
  return std::unexpected {-EIO};
}

} // anonymous namespace

auto publish_multipart_observation(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, const RGWMPObj& upload,
  const std::optional<std::reference_wrapper<const rgw_bucket_dir_entry>> index,
  const std::uint32_t maximum_attempts, const optional_yield y,
  const std::stop_token cancellation_token) noexcept
  -> std::expected<std::optional<rgw_bucket_dir_entry>, int>
{
  return publish_multipart_observation_impl(
    std::nullopt, dpp, rados, bucket, upload, index, maximum_attempts, y, cancellation_token);
}

auto publish_multipart_observation(
  const metadata_inventory_scope& source,
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, const RGWMPObj& upload,
  const std::optional<std::reference_wrapper<const rgw_bucket_dir_entry>> index,
  const std::uint32_t maximum_attempts, const optional_yield y,
  const std::stop_token cancellation_token) noexcept
  -> std::expected<std::optional<rgw_bucket_dir_entry>, int>
{
  return publish_multipart_observation_impl(
    std::cref(source), dpp, rados, bucket, upload, index, maximum_attempts, y, cancellation_token);
}

auto resolve_multipart_candidate(
  const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, rgw_bucket_dir_entry candidate,
  const std::uint32_t maximum_attempts, const optional_yield y) noexcept
  -> std::expected<rgw_bucket_dir_entry, int>
try
{
  const auto identity = parse_metadata_index_name(candidate.key.name);
  if (!identity || identity->key.empty() || identity->upload_id.empty() ||
      !candidate.key.instance.empty() || !candidate.multipart ||
      !candidate.is_visible() || !candidate.is_valid() || candidate.is_common_prefix()) {
    return std::unexpected {-EIO};
  }
  if (candidate.pending_map.empty()) {
    if (!candidate.exists) {
      return std::unexpected {-EAGAIN};
    }
    if (0 > candidate.ver.pool || 0 == candidate.ver.epoch || candidate.meta.owner.empty()) {
      return std::unexpected {-EIO};
    }
    return candidate;
  }
  if (0 == maximum_attempts) {
    return std::unexpected {-EAGAIN};
  }
  const RGWMPObj upload {std::string {identity->key}, std::string {identity->upload_id}};
  auto published = publish_multipart_observation(
    dpp, rados, bucket, upload, std::cref(candidate), maximum_attempts, y, {});
  if (!published) {
    return std::unexpected {-ERR_NO_SUCH_UPLOAD == published.error()
      ? -EAGAIN : published.error()};
  }
  if (!*published) {
    candidate.exists = false;
    candidate.pending_map.clear();
    return candidate;
  }
  auto& present = **published;
  if (present.key != candidate.key || present.multipart != candidate.multipart) {
    return std::unexpected {-ESTALE};
  }
  return std::move(present);
}
catch (const std::bad_alloc&)
{
  return std::unexpected {-ENOMEM};
}
catch (...)
{
  return std::unexpected {-EIO};
}

} // namespace rgw::multipart
