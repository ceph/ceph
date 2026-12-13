// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "list_parts.h"

#include "common/strtol.h"
#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "salad/implementation/multipart.h"
#include "salad/implementation/policy.h"
#include "salad/include/plumbing/rgw_bridge.h"

#include <algorithm>
#include <cerrno>
#include <utility>

namespace rgw::salad::attachment::s3 {

int list_parts::get_params()
{
  upload_id = s->info.args.get("uploadId");
  const auto& marker_text = s->info.args.get("part-number-marker");
  if (!marker_text.empty()) {
    std::string error;
    marker = strict_strtol(marker_text.c_str(), 10, &error);
    if (!error.empty()) {
      return -EINVAL;
    }
  }
  return parse_value_and_bound(s->info.args.get("max-parts"), max_parts, 0,
    s->cct->_conf.get_val<std::uint64_t>("rgw_max_listing_results"), max_parts);
}

std::optional<int> list_parts::observe_permissions(optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  if (!s->get_bucket_info() || !s->penv.salad_rados || s->object_key.empty() ||
      s->info.args.get("uploadId").empty() || "s3" != s->dialect ||
      s->system_request || s->info.env->exists("HTTP_X_RGW_CACHE_REQUEST") ||
      0 != (s->prot_flags & RGW_REST_WEBSITE)) {
    return std::nullopt;
  }
  auto& bucket = *s->get_bucket_info();
  if (!s->auth.identity->is_admin() && bucket.bucket_suspended()) {
    return -ERR_BUCKET_SUSPENDED;
  }
  const integration::rados_multipart_target target {
    .bucket = bucket, .object = s->object_key,
    .upload_id = s->info.args.get("uploadId")
  };
  auto prepared = integration::prepare_rados_multipart_listing(
    *this, s->penv.salad_rados->get(), target, y);
  if (!prepared) {
    if (-ENOENT != prepared.error()) {
      return prepared.error();
    }
    const auto status = domain::rgw::missing_object_result(*this, *s, bucket,
      s->bucket_attrs, s->iam_policy, integration::multipart_upload_metadata_name(target));
    if (-ENOENT == status) {
      accept_salad_metadata_status(integration::rados_multipart_target_is_delete_marker(
        *this, s->penv.salad_rados->get(), target, y)
        ? integration::rgw_object_metadata_status::delete_marker
        : integration::rgw_object_metadata_status::missing);
    }
    return status;
  }
  native_upload.emplace(std::move(*prepared));
  return domain::rgw::read_acl(*this, native_upload->attrs(), s->bucket_owner.id,
    s->object_acl, s->bucket_owner.display_name);
#endif
  return std::nullopt;
}

int list_parts::verify_permission(optional_yield y)
{
  const auto [existing_tags, resource_tags] = rgw_check_policy_condition(this, s);
  if (const auto status = domain::rgw::add_multipart_destination_tags(
        *this, *s, existing_tags, resource_tags); status < 0) {
    return status;
  }
  return verify_object_permission(this, s, s->object_key,
    IAM::s3ListMultipartUploadParts) ? 0 : -EACCES;
}

void list_parts::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void list_parts::execute(optional_yield y)
{
  op_ret = get_params();
  if (op_ret < 0) {
    return;
  }
  auto listed = [&] {
#ifdef WITH_RADOSGW_RADOS
    if (native_upload) {
      return native_upload->list_parts(*this, std::max(max_parts, 0),
        std::max(marker, 0), y);
    }
#endif
    return domain::rgw::prepared_multipart_parts(*this, *s, upload_id,
      max_parts, marker, owner, y);
  }();
  if (!listed) {
    op_ret = listed.error();
    return;
  }
  page = std::move(*listed);
}

void list_parts::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format), CHUNKED_TRANSFER_ENCODING);
  if (op_ret) {
    return;
  }
  dump_start(s);
  s->formatter->open_object_section_in_ns("ListPartsResult", XMLNS_AWS_S3);
  if (!s->bucket_tenant.empty()) {
    s->formatter->dump_string("Tenant", s->bucket_tenant);
  }
  s->formatter->dump_string("Bucket", s->bucket_name);
  s->formatter->dump_string("Key", s->object_key.name);
  s->formatter->dump_string("UploadId", upload_id);
  s->formatter->dump_string("StorageClass", page.storage_class);
  s->formatter->dump_int("PartNumberMarker", marker);
  s->formatter->dump_unsigned("NextPartNumberMarker", page.next_marker);
  s->formatter->dump_int("MaxParts", max_parts);
  s->formatter->dump_string("IsTruncated", page.truncated ? "true" : "false");
  const auto& response_owner = [&]() -> const ACLOwner& {
#ifdef WITH_RADOSGW_RADOS
    if (native_upload && native_upload->attrs().contains(RGW_ATTR_ACL)) {
      return s->object_acl.get_owner();
    }
#endif
    return owner;
  }();
  dump_owner(s, response_owner.id, response_owner.display_name);
  // The inherited API does not report Initiator; native metadata can add it later.
  if (page.checksum) {
    s->formatter->dump_string("ChecksumAlgorithm", page.checksum->algorithm);
    s->formatter->dump_string("ChecksumType", page.checksum->type);
  }
  const auto json = RGWFormat::JSON == s->format;
  if (json) {
    s->formatter->open_array_section("Parts");
  }
  for (const auto& part : page.parts) {
    s->formatter->open_object_section("Part");
    dump_time_exact_seconds(s, "LastModified", plumbing::rgw_bridge::convert_time(part.mtime));
    s->formatter->dump_unsigned("PartNumber", part.number);
    s->formatter->dump_format("ETag", "\"%s\"", part.etag.c_str());
    s->formatter->dump_unsigned("Size", part.size);
    if (part.checksum) {
      s->formatter->dump_string(part.checksum->element, part.checksum->value);
    }
    s->formatter->close_section();
  }
  if (json) {
    s->formatter->close_section();
  }
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
