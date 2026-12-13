// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "list_multipart_uploads.h"

#include "rgw_multipart_marker.h"
#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "salad/implementation/multipart.h"
#include "salad/implementation/policy.h"
#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_multipart.h"
#endif

#include <cerrno>
#include <charconv>
#include <cstdint>
#include <iterator>
#include <string_view>
#include <strings.h>
#include <utility>

namespace rgw::salad::attachment::s3 {

void write_multipart_upload(req_state& state, const multipart::upload_listing_entry& upload,
                            const bool encode_url)
{
  if (RGWFormat::JSON == state.format) {
    state.formatter->open_object_section("Upload");
  }
  if (RGWFormat::JSON != state.format) {
    state.formatter->open_array_section("Upload");
  }
  dump_urlsafe(&state, encode_url, "Key", upload.key, false);
  state.formatter->dump_string("UploadId", upload.upload_id);
  if (upload.descriptor && upload.descriptor->creation.actor) {
    const auto& actor = *upload.descriptor->creation.actor;
    dump_owner(&state, actor.id, actor.display_name, "Initiator");
  }
  dump_owner(&state, upload.owner.id, upload.owner.display_name);
  const std::string_view storage_class = upload.descriptor
    ? upload.descriptor->storage_class : upload.fallback_storage_class;
  state.formatter->dump_string("StorageClass",
    storage_class.empty() ? std::string_view {"STANDARD"} : storage_class);
  dump_time(&state, "Initiated", upload.descriptor
    ? upload.descriptor->creation.initiated : upload.fallback_mtime);
  if (upload.descriptor) {
    const auto& checksum = cksum::Cksum::checksums[
      std::to_underlying(upload.descriptor->checksum_type)];
    if (checksum.aws()) {
      state.formatter->dump_string("ChecksumAlgorithm", checksum.name_uc);
      state.formatter->dump_string("ChecksumType", std::get<1>(
        cksum::get_part_checksum_type(upload.descriptor->checksum_flags)));
    }
  }
  state.formatter->close_section();
}

int list_multipart_uploads::get_params()
{
  delimiter = s->info.args.get("delimiter");
  prefix = s->info.args.get("prefix");
  if (const auto status = parse_value_and_bound(s->info.args.get("max-uploads"),
        max_uploads, 0, s->cct->_conf.get_val<std::uint64_t>("rgw_max_listing_results"),
        1000); status < 0) {
    return status;
  }
  if (const auto encoding = s->info.args.get_optional("encoding-type")) {
    if (strcasecmp(encoding->c_str(), "url") != 0) {
      s->err.message = "Invalid Encoding Method specified in Request";
      return -EINVAL;
    }
    encode_url = true;
  }
  marker_key = s->info.args.get("key-marker");
  if (!marker_key.empty()) {
    marker_upload_id = s->info.args.get("upload-id-marker");
  }
  return 0;
}

int list_multipart_uploads::verify_permission(optional_yield y)
{
  return domain::rgw::authorize_bucket(*this, *s, IAM::s3ListBucketMultipartUploads);
}

void list_multipart_uploads::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void list_multipart_uploads::execute(optional_yield y)
{
  op_ret = get_params();
  if (op_ret < 0) {
    return;
  }
  if (s->prot_flags & RGW_REST_SWIFT) {
    const auto& path = s->info.args.get("path");
    if (!path.empty()) {
      if (!delimiter.empty() || !prefix.empty()) {
        op_ret = -EINVAL;
        return;
      }
      prefix = path;
      delimiter = "/";
    }
  }
  std::size_t marker_budget = 0;
  if (const auto value = s->info.env ? s->info.env->get("RGW_REQUEST_TARGET_LIMIT") : nullptr) {
    const std::string_view text {value};
    std::size_t limit = 0;
    const auto parsed = std::from_chars(std::begin(text), std::end(text), limit);
    if (parsed.ec == std::errc {} && parsed.ptr == std::end(text)) {
      marker_budget = multipart::continuation_request_budget(
        s->info.env->get("REQUEST_URI", ""), limit);
    }
  }
  const multipart::upload_listing_request request {
    .prefix = prefix,
    .delimiter = delimiter,
    .key_marker = marker_key,
    .upload_id_marker = marker_upload_id,
    .maximum = max_uploads,
    .maximum_continuation_bytes = marker_budget
  };
  auto listed = [&] {
#ifdef WITH_RADOSGW_RADOS
    if (s->penv.salad_rados) {
      return multipart::read_multipart_upload_listing(
        *this, s->penv.salad_rados->get(), *s->get_bucket_info(), request, y);
    }
#endif
    return domain::rgw::prepared_multipart_uploads(*this, *s->bucket, request, y);
  }();
  if (!listed) {
    op_ret = listed.error() == -EAGAIN ? -EBUSY : listed.error();
    return;
  }
  page = std::move(*listed);
}

void list_multipart_uploads::send_response()
{
  if (op_ret < 0) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format), CHUNKED_TRANSFER_ENCODING);
  dump_start(s);
  if (op_ret < 0) {
    return;
  }
  s->formatter->open_object_section_in_ns("ListMultipartUploadsResult", XMLNS_AWS_S3);
  if (!s->bucket_tenant.empty()) {
    s->formatter->dump_string("Tenant", s->bucket_tenant);
  }
  s->formatter->dump_string("Bucket", s->bucket_name);
  if (!prefix.empty()) {
    dump_urlsafe(s, encode_url, "Prefix", prefix, false);
  }
  if (!marker_key.empty()) {
    dump_urlsafe(s, encode_url, "KeyMarker", marker_key, false);
  }
  if (!marker_upload_id.empty()) {
    s->formatter->dump_string("UploadIdMarker", marker_upload_id);
  }
  if (!page.next_key_marker.empty()) {
    dump_urlsafe(s, encode_url, "NextKeyMarker", page.next_key_marker, false);
  }
  if (!page.next_upload_id_marker.empty()) {
    s->formatter->dump_string("NextUploadIdMarker", page.next_upload_id_marker);
  }
  s->formatter->dump_int("MaxUploads", max_uploads);
  if (!delimiter.empty()) {
    dump_urlsafe(s, encode_url, "Delimiter", delimiter, false);
  }
  if (encode_url) {
    s->formatter->dump_string("EncodingType", "url");
  }
  s->formatter->dump_string("IsTruncated", page.truncated ? "true" : "false");
  const auto json = RGWFormat::JSON == s->format;
  if (json) {
    s->formatter->open_array_section("Uploads");
  }
  for (const auto& upload : page.uploads) {
    write_multipart_upload(*s, upload, encode_url);
  }
  if (json) {
    s->formatter->close_section();
    s->formatter->open_array_section("CommonPrefixes");
  }
  for (const auto& [prefix, grouped] : page.common_prefixes) {
    if (json) {
      s->formatter->open_object_section("CommonPrefixes");
    }
    if (!json) {
      s->formatter->open_array_section("CommonPrefixes");
    }
    dump_urlsafe(s, encode_url, "Prefix", prefix, false);
    s->formatter->close_section();
  }
  if (json) {
    s->formatter->close_section();
  }
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
}

} // namespace rgw::salad::attachment::s3
