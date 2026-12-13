#include "direct_bucket.h"
#include "direct_object.h"
#include "salad/integration/direct_bucket_profile.h"
#include "operation/direct_bucket.h"
#include "salad/integration/rados_publication.h"
#include "salad/integration/rados_io.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_tools.h"
#include "driver/rados/buckets.h"
#include "services/svc_bucket_sobj.h"
#include "services/svc_sys_obj.h"
#include "services/svc_zone.h"
#include "rgw_acl.h"
#include "rgw_zone.h"

#ifdef WITH_RADOSGW_FDB
#include "salad/integration/libfdb_async.h"
#include "salad/integration/libfdb_publication.h"
#include "salad/integration/libfdb_database.h"
#endif

#include <algorithm>
#include <array>
#include <chrono>
#include <exception>
#include <string>
#include <variant>

namespace rgw::salad::attachment {
namespace {

bool accepts(RGWRados& rados, const direct::bucket_binding& binding)
{
  if (!direct::has_valid_fields(binding) || !rados.svc.bucket_sobj || !rados.svc.sysobj) {
    return false;
  }
  auto *cluster = rados.get_rados_handle();
  std::string observed;

  return cluster && 0 == cluster->cluster_fsid(&observed) && observed == binding.cluster_fsid;
}

auto failed(const int code,
  const operation::mutation_failure_kind kind = operation::mutation_failure_kind::indeterminate)
  -> operation::mutation_result<void>
{
  return std::unexpected(operation::mutation_error {code, kind});
}

bool supported_attribute(const std::string_view name)
{
  static const std::array<std::string_view, 5> supported {RGW_ATTR_ACL, RGW_ATTR_IAM_POLICY,
    RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS, RGW_ATTR_TAGS, RGW_ATTR_PUBLIC_ACCESS};

  return std::ranges::contains(supported, name);
}

bool supported_attributes(const std::map<std::string, ceph::buffer::list>& attrs)
{
  return std::ranges::all_of(attrs, [](const auto& item) {
    return supported_attribute(item.first);
  });
}

bool matching_acl(const RGWBucketInfo& bucket,
  const std::map<std::string, ceph::buffer::list>& attrs)
try
 {
  const auto found = attrs.find(RGW_ATTR_ACL);
  if (attrs.end() == found) {
    return true;
  }
  auto input = found->second.cbegin();
  RGWAccessControlPolicy policy;
  policy.decode(input);

  return input.end() && policy.get_owner().id == bucket.owner;
 }
catch (...)
 {
  return false;
 }

int read_record(const DoutPrefixProvider& dpp, RGWRados& rados, const rgw_raw_obj& object,
  ceph::buffer::list& bytes, const optional_yield y, RGWObjVersionTracker* version = nullptr,
  ceph::real_time* modified = nullptr,
  std::map<std::string, ceph::buffer::list>* attrs = nullptr)
{
  auto source = rados.svc.sysobj->get_obj(object);
  const auto status = source.rop().set_objv_tracker(version).set_last_mod(modified).set_attrs(attrs)
    .read(&dpp, 0, direct::maximum_envelope_bytes, &bytes, y);
  if (status < 0) {
    return status;
  }

  return 0;
}

auto write_record(const DoutPrefixProvider& dpp, RGWRados& rados, const rgw_raw_obj& object,
  ceph::buffer::list& bytes, const ceph::real_time created,
  const std::map<std::string, ceph::buffer::list>& attrs, const optional_yield y)
  -> operation::mutation_result<RGWObjVersionTracker>
{
  RGWObjVersionTracker version;
  version.generate_new_write_ver(dpp.get_cct());
  const auto status = rgw_put_system_obj(&dpp, rados.svc.sysobj, object.pool, object.oid,
    bytes, true, &version, created, y, &attrs);
  if (status < 0) {
    const auto kind = -EEXIST == status ? operation::mutation_failure_kind::not_committed
      : operation::mutation_failure_kind::indeterminate;

    return std::unexpected(operation::mutation_error {status, kind});
  }

  return version;
}

int match_record(const DoutPrefixProvider& dpp, RGWRados& rados, const rgw_raw_obj& object,
  const ceph::buffer::list& bytes,
  const std::map<std::string, ceph::buffer::list>& attrs, const optional_yield y)
{
  ceph::buffer::list observed;
  std::map<std::string, ceph::buffer::list> existing_attrs;
  const auto status = read_record(dpp, rados, object, observed, y,
    nullptr, nullptr, &existing_attrs);
  if (status < 0) {
    return status;
  }
  const auto same_attribute = [](const auto& left, const auto& right) {
    return left.first == right.first && left.second.contents_equal(right.second);
  };

  return observed.contents_equal(bytes) && std::ranges::equal(attrs, existing_attrs, same_attribute)
    ? 0 : -EEXIST;
}

int ensure_record(const DoutPrefixProvider& dpp, RGWRados& rados, const rgw_raw_obj& object,
  ceph::buffer::list& bytes, const ceph::real_time created,
  const std::map<std::string, ceph::buffer::list>& attrs, const optional_yield y)
{
  const auto written = write_record(dpp, rados, object, bytes, created, attrs, y);
  if (written) {
    return 0;
  }

  return -EEXIST == written.error().code ? match_record(dpp, rados, object, bytes, attrs, y)
    : written.error().code;
}

int admit_catalog(RGWRados& rados, const direct::bucket_binding& binding,
  const bool fresh, const optional_yield y)
{
  librados::IoCtx physical;
  auto status = rados.get_rados_handle()->ioctx_create2(binding.storage.pool, physical);
  if (status < 0) {
    return status;
  }
  if (direct::catalog_backend::rados == binding.backend) {
    librados::IoCtx metadata;
    status = rados.get_rados_handle()->ioctx_create2(binding.metadata_pool, metadata);
    if (status < 0) {
      return status;
    }
    integration::rados_publication catalog {metadata, direct::scope_identity(binding)};
    if (!fresh) {
      auto verified = catalog.verify(binding.storage, y);

      return verified ? 0 : verified.error();
    }
    auto result = catalog.initialize(binding.storage, y);

    return result ? 0 : result.error().code;
  }
#ifdef WITH_RADOSGW_FDB
  auto database = integration::fdb_metadata_database();
  if (!database) {
    return -EAGAIN;
  }
  integration::libfdb_publication catalog {std::move(database), direct::scope_identity(binding),
    {.deadline = std::chrono::steady_clock::now() + std::chrono::seconds {30}}};

  return integration::libfdb_async_detail::wait_task(
    fresh ? catalog.initialize(binding.storage) : catalog.verify(binding.storage), y);
#endif
  return -ENOTSUP;
}

auto read_direct_bucket_instance(const DoutPrefixProvider& dpp, RGWRados& rados,
  direct::bucket_binding binding, const optional_yield y)
  -> std::expected<direct_bucket_resources, int>
try
 {
  if (!accepts(rados, binding)) {
    return std::unexpected(-ESTALE);
  }
  const rgw_bucket bucket {binding.bucket.tenant, binding.bucket.name, binding.bucket.instance};
  const auto object = rados.svc.bucket_sobj->instance_object(RGWSI_Bucket::get_bi_meta_key(bucket));
  direct_bucket_resources result;
  ceph::buffer::list bytes;
  RGWObjVersionTracker version;
  const auto status = read_record(dpp, rados, object, bytes, y,
    &version, &result.native.bucket_mtime, &result.native.bucket_attrs);
  if (status < 0) {
    return std::unexpected(status);
  }
  auto decoded = integration::decode_direct_bucket(binding, bytes);
  if (!decoded) {
    return std::unexpected(decoded.error());
  }
  result.native.bucket = std::move(*decoded);
  if (!supported_attributes(result.native.bucket_attrs) ||
      !matching_acl(result.native.bucket, result.native.bucket_attrs)) {
    return std::unexpected(-EIO);
  }
  result.native.bucket.objv_tracker = std::move(version);
  result.binding = std::move(binding);

  return result;
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

} // anonymous namespace

auto enroll_direct_bucket(const DoutPrefixProvider& dpp, RGWRados& rados,
  const direct::bucket_binding& binding, const RGWBucketInfo& bucket,
  const std::map<std::string, ceph::buffer::list>& attrs, const optional_yield y)
  -> operation::mutation_result<void>
try
 {
  if (!accepts(rados, binding) || !rados.svc.user || !rados.svc.zone ||
      !supported_attributes(attrs) || !matching_acl(bucket, attrs)) {
    return failed(-EINVAL, operation::mutation_failure_kind::not_committed);
  }
  const auto& zone = *rados.svc.zone;
  if (zone.get_zonegroup().zones.size() != 1 || zone.need_to_sync() ||
      !zone.get_current_period().is_single_zonegroup() ||
      bucket.zonegroup != zone.get_zonegroup().id) {
    return failed(-ENOTSUP, operation::mutation_failure_kind::not_committed);
  }
  auto instance = integration::encode_direct_bucket(binding, bucket);
  RGWBucketEntryPoint entry;
  entry.bucket = bucket.bucket;
  entry.owner = bucket.owner;
  entry.creation_time = bucket.creation_time;
  entry.linked = true;
  auto entrypoint = integration::encode_direct_entrypoint(binding, entry);
  if (!instance || !entrypoint) {
    return failed(-EINVAL, operation::mutation_failure_kind::not_committed);
  }
  const auto instance_object = rados.svc.bucket_sobj->instance_object(
    RGWSI_Bucket::get_bi_meta_key(bucket.bucket));
  const auto entrypoint_object = rados.svc.bucket_sobj->entrypoint_object(
    RGWSI_Bucket::get_entrypoint_meta_key(bucket.bucket));
  const auto existing_instance = match_record(dpp, rados, instance_object, *instance, attrs, y);
  const auto existing_entrypoint = match_record(dpp, rados, entrypoint_object, *entrypoint, {}, y);
  if ((existing_instance < 0 && -ENOENT != existing_instance) ||
      (existing_entrypoint < 0 && -ENOENT != existing_entrypoint)) {
    return failed(existing_instance < 0 && -ENOENT != existing_instance
      ? existing_instance : existing_entrypoint, operation::mutation_failure_kind::not_committed);
  }
  const auto initialized = admit_catalog(rados, binding,
    -ENOENT == existing_instance && -ENOENT == existing_entrypoint, y);
  if (initialized < 0) {
    return failed(initialized);
  }
  auto status = 0 == existing_instance ? 0 : ensure_record(dpp, rados, instance_object,
    *instance, bucket.creation_time, attrs, y);
  if (status < 0) {
    return failed(status);
  }
  status = 0 == existing_entrypoint ? 0 : ensure_record(dpp, rados, entrypoint_object,
    *entrypoint, bucket.creation_time, {}, y);
  if (status < 0) {
    return failed(status);
  }
  const auto owner_object = std::visit([&](const auto& owner) {
    return rgwrados::buckets::get_owner_buckets_obj(*rados.svc.user, *rados.svc.zone, owner);
  }, bucket.owner);
  status = rgwrados::buckets::add(&dpp, y, *rados.get_rados_handle(), owner_object,
    bucket.bucket, bucket.creation_time);
  if (status < 0) {
    return failed(status);
  }
  // Retirement may race the cold enrollment steps after the first catalog check:
  const auto verified = admit_catalog(rados, binding, false, y);
  if (verified < 0) {
    if (-ESHUTDOWN == verified) {
      status = rgwrados::buckets::remove(&dpp, y, *rados.get_rados_handle(), owner_object, bucket.bucket);
      if (status < 0) { return failed(status); }
      const auto removed = delete_direct_bucket(dpp, rados, binding, bucket, y);
      if (!removed && -ENOENT != removed.error().code) { return removed; }
    }

    return failed(verified);
  }
  auto observed = find_direct_bucket(dpp, rados,
    rgw_bucket {bucket.bucket.tenant, bucket.bucket.name}, y);
  if (!observed && -ENOENT != observed.error()) {
    return failed(observed.error());
  }
  if (!observed || !*observed || (**observed).binding != binding) {
    const auto removed = rgwrados::buckets::remove(&dpp, y, *rados.get_rados_handle(),
      owner_object, bucket.bucket);

    return failed(removed < 0 ? removed : observed ? -ESTALE : observed.error());
  }

  return {};
 }
catch (...)
 {
#ifdef WITH_RADOSGW_FDB
  const auto status = integration::libfdb_failure::errno_for(std::current_exception());
#else
  constexpr auto status = -EIO;
#endif
  return std::unexpected(operation::mutation_error {
    status, operation::mutation_failure_kind::indeterminate});
 }

auto find_direct_bucket(const DoutPrefixProvider& dpp, RGWRados& rados,
  const rgw_bucket& requested, const optional_yield y)
  -> std::expected<std::optional<direct_bucket_resources>, int>
try
 {
  if (!rados.svc.bucket_sobj || !rados.svc.sysobj) {
    return std::unexpected(-EIO);
  }
  const auto object = rados.svc.bucket_sobj->entrypoint_object(
    RGWSI_Bucket::get_entrypoint_meta_key(requested));
  ceph::buffer::list bytes;
  std::map<std::string, ceph::buffer::list> attrs;
  const auto status = read_record(dpp, rados, object, bytes, y, nullptr, nullptr, &attrs);
  if (status < 0) {
    return std::unexpected(status);
  }
  if (bytes.length() < 2) {
    return std::optional<direct_bucket_resources> {};
  }
  const std::array prefix {bytes[0], bytes[1]};
  if (!direct::is_bucket_envelope(std::string_view {prefix.data(), prefix.size()})) {
    return std::optional<direct_bucket_resources> {};
  }
  if (!attrs.empty()) {
    return std::unexpected(-EIO);
  }
  auto entry = integration::decode_direct_entrypoint(bytes);
  if (!entry) {
    return std::unexpected(entry.error());
  }
  if (entry->binding.bucket.tenant != requested.tenant ||
      entry->binding.bucket.name != requested.name ||
      (!requested.bucket_id.empty() && entry->binding.bucket.instance != requested.bucket_id)) {
    return std::unexpected(-ESTALE);
  }
  auto instance = read_direct_bucket_instance(dpp, rados, std::move(entry->binding), y);
  if (!instance) {
    return std::unexpected(instance.error());
  }
  if (instance->native.bucket.owner != entry->native.owner ||
      instance->native.bucket.creation_time != entry->native.creation_time) {
    return std::unexpected(-EIO);
  }

  return std::optional {std::move(*instance)};
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

auto update_direct_bucket_attributes(const DoutPrefixProvider& dpp, RGWRados& rados,
  const direct::bucket_binding& binding, RGWBucketInfo& bucket,
  integration::rados_bucket_attrs& attrs, const domain::rgw::bucket_attribute_change& change,
  const optional_yield y) -> std::expected<void, int>
try
 {
  if (!accepts(rados, binding) || bucket.bucket.tenant != binding.bucket.tenant ||
      bucket.bucket.name != binding.bucket.name || bucket.bucket.bucket_id != binding.bucket.instance ||
      0 == bucket.objv_tracker.read_version.ver || bucket.objv_tracker.read_version.tag.empty()) {
    return std::unexpected(-EINVAL);
  }
  if (!std::ranges::all_of(change.assigned, [](const auto& item) {
        return supported_attribute(item.first) && 0 < item.second.length(); }) ||
      !std::ranges::all_of(change.removed, supported_attribute)) {
    return std::unexpected(-EINVAL);
  }

  const auto object = rados.svc.bucket_sobj->instance_object(
    RGWSI_Bucket::get_bi_meta_key(bucket.bucket));
  const auto owner = bucket.owner;
  const auto created = bucket.creation_time;
  rgw_rados_ref entrypoint;
  if (const auto status = rados.get_raw_obj_ref(&dpp, rados.svc.bucket_sobj->entrypoint_object(
        RGWSI_Bucket::get_entrypoint_meta_key(bucket.bucket)), &entrypoint); status < 0) {
    return std::unexpected(status);
  }
  integration::rados_bucket_attrs removed;

  return integration::detail::update_bucket<std::monostate>(bucket, attrs,
    [&dpp, &change, &removed](RGWBucketInfo& current, integration::rados_bucket_attrs& current_attrs)
      -> std::expected<integration::detail::rados_bucket_update<std::monostate>, int> {
      if (!supported_attributes(current_attrs)) { return std::unexpected(-EIO); }
      if (const auto status = domain::rgw::check_bucket_public_access(
            dpp, current, current_attrs, change); status < 0) { return std::unexpected(status); }

      removed.clear();
      for (const auto& key : change.removed) {
        if (current_attrs.contains(key)) { removed.emplace(key, ceph::buffer::list {}); }
      }

      domain::rgw::apply_bucket_attributes(change, current_attrs);
      if (!matching_acl(current, current_attrs)) { return std::unexpected(-EINVAL); }

      return integration::detail::rados_bucket_update<std::monostate> {};
    },
    [&dpp, &rados, &binding, &object, &entrypoint, &change, &removed, &owner, created, y]
      (RGWBucketInfo& current, integration::rados_bucket_attrs&) {
      // A fresh entrypoint fences the retained instance across delete/recreate:
      ceph::buffer::list bytes;
      librados::ObjectReadOperation observed;
      observed.read(0, 1 + direct::maximum_envelope_bytes, &bytes, nullptr);
      if (const auto completed = integration::rados_io::operate(
            entrypoint.ioctx, entrypoint.obj.oid, std::move(observed), y); completed.status < 0) {
        return completed.status;
      }

      const auto entry = integration::decode_direct_entrypoint(bytes);
      if (!entry) { return entry.error(); }
      if (entry->binding != binding || entry->native.owner != owner ||
          entry->native.creation_time != created) { return -ESTALE; }

      // Update only attributes through the cache-aware native service, preserving SBv1:
      auto target = rados.svc.sysobj->get_obj(object);
      return target.wop().set_objv_tracker(&current.objv_tracker).set_attrs(change.assigned)
        .write_attrs(&dpp, y, &removed);
    },
    [&dpp, &rados, &binding, &owner, created, y]
      (RGWBucketInfo& current, integration::rados_bucket_attrs& current_attrs) {
      auto refreshed = read_direct_bucket_instance(dpp, rados, binding, y);
      if (!refreshed) { return refreshed.error(); }
      if (refreshed->native.bucket.owner != owner || refreshed->native.bucket.creation_time != created) {
        return -ESTALE;
      }
      current = std::move(refreshed->native.bucket);
      current_attrs = std::move(refreshed->native.bucket_attrs);

      return 0;
    }).transform([](std::monostate) {});
 }
catch (...)
 {
  return std::unexpected(-EIO);
 }

auto delete_direct_bucket(const DoutPrefixProvider& dpp, RGWRados& rados,
  const direct::bucket_binding& binding, const RGWBucketInfo& bucket, const optional_yield y)
  -> operation::mutation_result<void>
try
 {
  if (!accepts(rados, binding) || !rados.svc.user || !rados.svc.zone ||
      bucket.bucket.tenant != binding.bucket.tenant || bucket.bucket.name != binding.bucket.name ||
      bucket.bucket.bucket_id != binding.bucket.instance) {
    return failed(-EINVAL, operation::mutation_failure_kind::not_committed);
  }
  const auto object = rados.svc.bucket_sobj->entrypoint_object(
    RGWSI_Bucket::get_entrypoint_meta_key(bucket.bucket));
  ceph::buffer::list bytes;
  std::map<std::string, ceph::buffer::list> attrs;
  RGWObjVersionTracker version;
  auto status = read_record(dpp, rados, object, bytes, y, &version, nullptr, &attrs);
  if (status < 0) { return failed(status, operation::mutation_failure_kind::not_committed); }
  const auto entry = integration::decode_direct_entrypoint(bytes);
  if (!entry || !attrs.empty() || version.read_version.tag.empty()) {
    return failed(entry ? -EIO : entry.error(), operation::mutation_failure_kind::not_committed);
  }
  if (entry->binding != binding || entry->native.owner != bucket.owner ||
      entry->native.creation_time != bucket.creation_time) {
    return failed(-ECANCELED, operation::mutation_failure_kind::not_committed);
  }
  const auto retired = retire_direct_catalog(*rados.get_rados_handle(), binding, y);
  if (!retired) { return retired; }
  const auto owner_object = std::visit([&rados](const auto& owner) {
    return rgwrados::buckets::get_owner_buckets_obj(*rados.svc.user, *rados.svc.zone, owner);
  }, bucket.owner);
  // Keep the closing entrypoint available for retries until owner unlink succeeds:
  status = rgwrados::buckets::remove(&dpp, y, *rados.get_rados_handle(), owner_object, bucket.bucket);
  if (status < 0) { return failed(status); }
  status = rgw_delete_system_obj(&dpp, rados.svc.sysobj, object.pool, object.oid, &version, y);
  if (0 <= status || -ENOENT == status) { return {}; }

  ceph::buffer::list current;
  const auto observed = read_record(dpp, rados, object, current, y);
  if (-ENOENT == observed) { return {}; }
  if (observed < 0) { return failed(status); }
  const std::string_view prefix {current.c_str(), std::min<std::size_t>(2, current.length())};
  if (!direct::is_bucket_envelope(prefix)) { return {}; }
  const auto replacement = integration::decode_direct_entrypoint(current);
  if (replacement && replacement->binding != binding) { return {}; }

  // The retired catalog and immutable instance retain recovery/collection identity:
  return failed(status);
 }
catch (...)
 {
  return std::unexpected(operation::mutation_error {
    -EIO, operation::mutation_failure_kind::indeterminate});
 }

} // namespace rgw::salad::attachment
