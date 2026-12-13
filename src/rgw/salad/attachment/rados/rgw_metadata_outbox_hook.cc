// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_metadata_outbox_hook.h"

#include "salad/integration/rados_object_metadata.h"
#include "salad/integration/rgw_metadata_outbox.h"
#include "plumbing/rgw_bridge.h"

#include <array>
#include <iterator>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>

namespace rgw::salad::attachment {

namespace {

template <typename ValueT>
ValueT decoded_attr_or_default(
  const std::map<std::string, buffer::list>& attrs,
  const std::string_view name)
{
  const auto found = attrs.find(std::string { name });
  if (std::ranges::end(attrs) == found || 0 == found->second.length()) {
    return {};
  }

  using encoded_type = std::conditional_t<
    sizeof(ValueT) == sizeof(std::uint32_t), ceph_le32, ceph_le64>;
  static_assert(std::is_same_v<ValueT, std::uint32_t> ||
                std::is_same_v<ValueT, std::uint64_t>);

  auto value = encoded_type {};
  auto encoded = std::cbegin(found->second);
  try {
    ceph::decode_raw(value, encoded);
  } catch (const ceph::buffer::error&) {
    throw std::invalid_argument {
      "SALad metadata outbox cannot decode an RGW object attribute"
    };
  }

  return static_cast<ValueT>(value);
}

} // namespace

rgw_cls_salad_source_identity metadata_source_identity_for(
  std::string token,
  const rgw_bucket& bucket,
  const rgw_obj_key& object,
  const rgw_cls_salad_source_work_kind kind)
{
  operation::require_metadata_token(token);
  if (!object.ns.empty()) {
    throw std::invalid_argument {
      "SALad metadata source excludes internal object namespaces"
    };
  }

  auto identity = plumbing::rgw_bridge::bucket_identity_for(bucket);

  return {
    .token = std::move(token),
    .tenant = std::move(identity.tenant),
    .bucket_name = std::move(identity.name),
    .bucket_instance = std::move(identity.instance),
    .object_name = object.name,
    .object_namespace = object.ns,
    .object_instance = object.instance,
    .locator = object.get_loc(),
    .kind = kind
  };
}

rgw_cls_salad_outbox_entry metadata_no_op_outbox_for(
  std::string token,
  const rgw_bucket& bucket,
  const rgw_obj_key& object,
  const rgw_cls_salad_source_work_kind kind)
{
  return {
    .source = metadata_source_identity_for(
      std::move(token), bucket, object, kind),
    .apply_mutations = false
  };
}

rgw_cls_salad_outbox_entry metadata_upsert_outbox_for(
  std::string token,
  const rgw_bucket& bucket,
  const rgw_obj_key& object,
  const rgw_bucket_dir_entry_meta& listing,
  const std::map<std::string, buffer::list>& attrs,
  const std::int64_t pool,
  const std::uint64_t storage_epoch,
  const std::uint64_t head_data_bytes,
  const bool resolve_exact_epoch,
  const bool defer_until_link)
{
  auto identity = plumbing::rgw_bridge::object_identity_for(bucket, object);
  data::object_metadata_record metadata {
    .version = {
      .object = identity,
      .visibility = data::version_visibility::noncurrent,
      .kind = data::object_kind::normal,
      .exists = true,
      .listing = plumbing::rgw_bridge::listing_fields_for(listing)
    },
    .storage = {
      .object = std::move(identity),
      .storage_version = {
        .pool = pool,
        .epoch = storage_epoch
      },
      .hints = {
        .compressed = attrs.contains(RGW_ATTR_COMPRESSION),
        .has_head_data = 0 != head_data_bytes,
        .head_data_bytes = head_data_bytes
      },
      .source_zone = decoded_attr_or_default<std::uint32_t>(
        attrs, RGW_ATTR_SOURCE_ZONE),
      .placement_group_version = decoded_attr_or_default<std::uint64_t>(
        attrs, RGW_ATTR_PG_VER)
    },
    .attrs = integration::metadata_source_attrs_for(attrs),
    .multipart_parts_count =
      integration::multipart_parts_count_for(attrs)
  };

  const std::array<operation::metadata_mutation, 1> mutations {{
    operation::metadata_exact_upsert { .metadata = std::move(metadata) }
  }};

  auto outbox = integration::rgw_metadata_outbox_entry_for(
    metadata_source_identity_for(
      std::move(token), bucket, object,
      rgw_cls_salad_source_work_kind::write),
    mutations);

  outbox.resolve_exact_epoch = resolve_exact_epoch;
  outbox.defer_until_link = defer_until_link;

  return outbox;
}

rgw_cls_salad_outbox_entry metadata_remove_outbox_for(
  std::string token,
  const rgw_bucket& bucket,
  const rgw_obj_key& object,
  const bool clear_current)
{
  auto identity = plumbing::rgw_bridge::object_identity_for(bucket, object);
  const std::array<operation::metadata_mutation, 1> mutations {{
    operation::metadata_exact_remove { .object = std::move(identity) }
  }};

  return integration::rgw_metadata_outbox_entry_for(
    metadata_source_identity_for(
      std::move(token), bucket, object,
      clear_current
        ? rgw_cls_salad_source_work_kind::remove
        : rgw_cls_salad_source_work_kind::unlink),
    mutations);
}

rgw_cls_salad_outbox_entry metadata_link_outbox_for(
  std::string token,
  const rgw_bucket& bucket,
  const rgw_obj_key& object,
  const std::optional<std::reference_wrapper<
    const rgw_bucket_dir_entry_meta>> listing,
  const bool delete_marker)
{
  if (!delete_marker) {
    return integration::rgw_metadata_outbox_entry_for(
      metadata_source_identity_for(
        std::move(token), bucket, object,
        rgw_cls_salad_source_work_kind::link),
      std::span<const operation::metadata_mutation> {});
  }

  if (!listing) {
    throw std::invalid_argument {
      "SALad delete-marker outbox requires bucket-index metadata"
    };
  }

  auto identity = plumbing::rgw_bridge::object_identity_for(bucket, object);
  data::object_metadata_record metadata {
    .version = {
      .object = identity,
      .visibility = data::version_visibility::noncurrent,
      .kind = data::object_kind::delete_marker,
      .listing = plumbing::rgw_bridge::listing_fields_for(listing->get())
    },
    .storage = { .object = std::move(identity) }
  };

  const std::array<operation::metadata_mutation, 1> mutations {{
    operation::metadata_exact_upsert { .metadata = std::move(metadata) }
  }};

  auto outbox = integration::rgw_metadata_outbox_entry_for(
    metadata_source_identity_for(
      std::move(token), bucket, object,
      rgw_cls_salad_source_work_kind::link),
    mutations);

  outbox.resolve_exact_epoch = true;

  return outbox;
}

} // namespace rgw::salad::attachment
