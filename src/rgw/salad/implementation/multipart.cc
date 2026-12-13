// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "multipart.h"

#include "policy.h"
#include "rgw_auth.h"
#include "rgw_common.h"
#include "rgw_process_env.h"
#include "rgw_multipart_marker.h"
#include "rgw_sal_filter.h"
#include "salad/attachment/fdb_metadata_config.h"
#include "salad/include/plumbing/rgw_bridge.h"
#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_multipart.h"
#include "driver/rados/rgw_sal_rados.h"
#include "salad/attachment/rados/rgw_multipart.h"
#endif

#include <cerrno>
#include <iterator>
#include <memory>
#include <string>
#include <vector>
#include <utility>

namespace ceph::salad::domain::rgw {

auto multipart_initiator_for(const native::auth::Identity& identity,
  native::sal::User *compatibility_user)
  -> std::optional<native::multipart::initiator>
{
  if (identity.get_account() || TYPE_ROLE == identity.get_identity_type()) {
    if (const auto actor = identity.get_caller_identity()) {
      return native::multipart::initiator {.id = actor->to_string()};
    }
    return std::nullopt;
  }
  if (compatibility_user) {
    return native::multipart::initiator {
      .id = compatibility_user->get_id().to_str(),
      .display_name = compatibility_user->get_display_name()
    };
  }
  const auto actor = identity.get_aclowner();
  return native::multipart::initiator {
    .id = to_string(actor.id), .display_name = actor.display_name
  };
}

auto prepared_multipart_uploads(const DoutPrefixProvider& dpp, native::sal::Bucket& bucket,
  const native::multipart::upload_listing_request& request, optional_yield y)
  -> std::expected<native::multipart::upload_listing_page, int>
{
  auto* provider = &bucket;
  // The retired dedicated FilterBucket method forwarded to its next provider;
  // preserve that behavior, including RADOS logical ordering behind filters.
  while (auto* filter = dynamic_cast<native::sal::FilterBucket*>(provider)) {
    auto* next = filter->get_next();
    if (!next) {
      break;
    }
    provider = next;
  }
#ifdef WITH_RADOSGW_RADOS
  if (auto* rados = dynamic_cast<native::sal::RadosBucket*>(provider)) {
    return native::multipart::read_multipart_upload_listing(
      dpp, rados->native_backend(), rados->get_info(), request, y);
  }
#endif
  if (request.maximum < 0 || (!request.key_marker.empty() &&
      native::multipart::upload_marker_version(request.upload_id_marker))) {
    return std::unexpected {-EINVAL};
  }
  std::string marker;
  if (!request.key_marker.empty()) {
    marker = provider->get_multipart_upload(std::string {request.key_marker},
      std::string {request.upload_id_marker})->get_meta();
  }
  native::multipart::upload_listing_page page;
  std::vector<std::unique_ptr<native::sal::MultipartUpload>> uploads;
  if (const auto status = provider->list_multiparts(&dpp, std::string {request.prefix},
        marker, std::string {request.delimiter}, request.maximum, uploads,
        &page.common_prefixes, &page.truncated, y); status < 0) {
    return std::unexpected {status};
  }
  page.uploads.reserve(std::size(uploads));
  for (const auto& upload : uploads) {
    page.uploads.push_back({
      .key = upload->get_key(),
      .upload_id = upload->get_upload_id(),
      .owner = upload->get_owner(),
      .fallback_mtime = upload->get_mtime()
    });
  }
  page.set_raw_next_marker();
  return page;
}

auto prepared_multipart_parts(const DoutPrefixProvider& dpp, req_state& state,
  const std::string& upload_id, const int maximum, const int marker,
  ACLOwner& owner, optional_yield y)
  -> std::expected<native::salad::operation::multipart_part_page, int>
{
  auto upload = state.bucket->get_multipart_upload(state.object_key.name, upload_id);
  native::sal::Attrs attrs;
  rgw_placement_rule* placement = nullptr;
  if (const auto status = upload->get_info(&dpp, y, &placement, &attrs); status < 0) {
    return std::unexpected {status};
  }
  if (const auto encoded = attrs.find(RGW_ATTR_ACL); attrs.end() != encoded) {
    // Preserve the enclosing provider's response snapshot, which can differ
    // from its earlier authorization read. The pure path retains one session.
    RGWAccessControlPolicy policy;
    if (const auto status = decode_acl(dpp, encoded->second, policy); status < 0) {
      return std::unexpected {status};
    }
    owner = std::move(policy.get_owner());
  }
  native::salad::operation::multipart_part_page page {
    .storage_class = placement->get_storage_class()
  };
  if (native::cksum::Type::none != upload->cksum_type) {
    native::cksum::Cksum checksum {upload->cksum_type};
    checksum.flags = upload->cksum_flags;
    if (checksum.aws()) {
      page.checksum = {
        checksum.uc_type_string(), std::get<1>(native::cksum::get_part_checksum_type(checksum))
      };
    }
  }
  if (const auto status = upload->list_parts(&dpp, state.cct, maximum, marker,
        nullptr, &page.truncated, y); status < 0) {
    return std::unexpected {status};
  }
  page.parts.reserve(std::size(upload->get_parts()));
  for (const auto& [number, part] : upload->get_parts()) {
    std::optional<native::salad::operation::multipart_checksum> checksum;
    if (const auto& value = part->get_cksum(); value && value->aws()) {
      checksum = {value->element_name(), value->to_armor()};
    }
    page.parts.push_back({
      .mtime = native::salad::plumbing::rgw_bridge::convert_time(part->get_mtime()),
      .etag = part->get_etag(), .checksum = std::move(checksum),
      .size = part->get_size(), .number = part->get_num()
    });
    page.next_marker = number;
  }
  return page;
}

int add_multipart_destination_tags(const DoutPrefixProvider& dpp, req_state& state,
  const bool existing_tags, const bool resource_tags)
{
  if (!existing_tags && !resource_tags) {
    return 0;
  }
#ifdef WITH_RADOSGW_RADOS
  if (state.get_bucket_info() && state.penv.salad_rados && !state.object) {
    // A projected catalog HEAD cannot substitute for this native observation.
    const auto switches = native::salad::attachment::fdb_metadata_switches_for(state.cct->_conf);
    if (native::salad::attachment::fdb_metadata_authoritative_head_enabled(switches) ||
        switches.foundationdb_catalog) {
      return -ENOTSUP;
    }
    auto tags = native::salad::integration::read_rados_multipart_destination_tags(
      dpp, state.penv.salad_rados->get(), *state.get_bucket_info(), state.object_key, state.yield);
    if (!tags) {
      return tags.error();
    }
    return *tags ? add_iam_tags(state, state.tagset, state.env,
      **tags, existing_tags, resource_tags) : 0;
  }
#endif
  // Preserve the enclosing provider's existing best-effort tag observation.
  if (!native::sal::Object::empty(state.object)) {
    state.object->set_atomic(true);
    if (const auto status = state.object->get_obj_attrs(state.yield, &dpp); status >= 0) {
      std::ignore = add_iam_tags(state, state.tagset, state.env,
        state.object->get_attrs(), existing_tags, resource_tags);
    }
  }
  return 0;
}

} // namespace ceph::salad::domain::rgw
