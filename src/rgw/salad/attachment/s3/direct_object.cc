#include "direct_object.h"
#include "salad/attachment/rados/direct_bucket.h"
#include "salad/attachment/rados/rgw_object_copy_source.h"
#include "salad/attachment/rados/rgw_object_write.h"
#include "salad/implementation/mutation.h"
#include "driver/rados/rgw_pubsub_rados.h"
#include "rgw_pubsub.h"
#include "salad/attachment/rados/rgw_object_metadata_result.h"
#include "salad/implementation/policy.h"
#include "salad/implementation/request_admission.h"
#include "salad/implementation/tagging.h"
#include "common/ceph_crypto.h"
#include "rgw_hex.h"
#include "rgw_multi_del.h"
#include "operation/object_access.h"
#include "operation/index_mutation.h"
#include "operation/object_read.h"
#include "rgw_auth.h"
#include "rgw_permissions.h"
#include "rgw_s3_metadata.h"
#include "driver/rados/account.h"
#include "driver/rados/rgw_rados.h"
#include "services/svc_zone.h"
#include "salad/implementation/bucket_logging.h"
#include "rgw_perf_counters.h"
#include "rgw_process_env.h"
#include "rgw_tag.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <expected>
#include <iterator>
#include <map>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace rgw::salad::attachment::s3 {
namespace {

namespace policy_api = ceph::salad::domain::rgw;

std::string text(const ceph::buffer::list& bytes)
{
  auto result = bytes.to_str();
  while (result.ends_with('\0')) {
    result.pop_back();
  }

  return result;
}

int admit_request(const req_state& state, const bool bulk = false)
{
  if (!state.object_key.instance.empty() || !state.object_key.ns.empty() || state.system_request ||
      state.info.env->exists("HTTP_X_AMZ_RDMA_TOKEN") || !state.info.crypt_attribute_map.empty()) {
    return -ERR_NOT_IMPLEMENTED;
  }
  static constexpr std::array<std::string_view, 9> arguments {"format", "pretty", "x-id",
    "response-content-type", "response-content-language", "response-expires",
    "response-cache-control", "response-content-disposition", "response-content-encoding"};

  for (const auto& [name, value] : state.info.args.get_params()) {
    if (!(bulk && "delete" == name) &&
        !std::ranges::contains(arguments, std::string_view {name})) {
      return -ERR_NOT_IMPLEMENTED;
    }
    if (std::ranges::any_of(value, [](const unsigned char c) { return c < 32 || 127 == c; })) {
      return -ERR_INVALID_REQUEST;
    }
  }

  return 0;
}

enum struct mutation_kind { object, bulk, copy };

int admit_mutation(const req_state& state, const mutation_kind kind = mutation_kind::object)
{
  const auto bulk = mutation_kind::bulk == kind;
  if (const auto status = admit_request(state, bulk); status < 0) {
    return status;
  }
  for (const auto& [name, value] : state.info.args.get_params()) {
    if ("format" != name && "pretty" != name && "x-id" != name && !(bulk && "delete" == name)) {
      return -ERR_NOT_IMPLEMENTED;
    }
  }
  // Admit only headers whose storage effects this profile actually implements
  static constexpr std::array<std::string_view, 5> common_headers {
    "HTTP_X_AMZ_DATE", "HTTP_X_AMZ_CONTENT_SHA256", "HTTP_X_AMZ_SECURITY_TOKEN",
    "HTTP_X_AMZ_EXPECTED_BUCKET_OWNER", "HTTP_X_AMZ_USER_AGENT"};
  static constexpr std::array<std::string_view, 7> put_headers {"HTTP_X_AMZ_ACL",
    "HTTP_X_AMZ_GRANT_READ", "HTTP_X_AMZ_GRANT_READ_ACP", "HTTP_X_AMZ_GRANT_WRITE_ACP",
    "HTTP_X_AMZ_GRANT_FULL_CONTROL", "HTTP_X_AMZ_TAGGING", "HTTP_X_AMZ_STORAGE_CLASS"};
  static constexpr std::array<std::string_view, 8> copy_headers {
    "HTTP_X_AMZ_COPY_SOURCE", "HTTP_X_AMZ_COPY_SOURCE_IF_MATCH",
    "HTTP_X_AMZ_COPY_SOURCE_IF_NONE_MATCH", "HTTP_X_AMZ_COPY_SOURCE_IF_MODIFIED_SINCE",
    "HTTP_X_AMZ_COPY_SOURCE_IF_UNMODIFIED_SINCE", "HTTP_X_AMZ_METADATA_DIRECTIVE",
    "HTTP_X_AMZ_TAGGING_DIRECTIVE", "HTTP_X_AMZ_SOURCE_EXPECTED_BUCKET_OWNER"};
  const auto put = "PUT" == std::string_view {state.info.method};
  for (const auto& [name, value] : state.info.env->get_map()) {
    if (!name.starts_with("HTTP_X_AMZ_") ||
        std::ranges::contains(common_headers, std::string_view {name})) { continue; }
    if (mutation_kind::copy == kind &&
        std::ranges::contains(copy_headers, std::string_view {name})) { continue; }
    if (put && (name.starts_with("HTTP_X_AMZ_META_") ||
        std::ranges::contains(put_headers, std::string_view {name}))) { continue; }

    return -ERR_NOT_IMPLEMENTED;
  }

  return 0;
}

int storage_status(const int status)
{
  if (-ESHUTDOWN == status) { return -ERR_NO_SUCH_BUCKET; }
  if (-ECANCELED == status) { return -ERR_OPERATION_ABORTED; }
  if (-ENOTSUP == status) { return -ERR_NOT_IMPLEMENTED; }
  if (-EINPROGRESS == status || -EAGAIN == status || -ETIMEDOUT == status) {
    return -ERR_SERVICE_UNAVAILABLE;
  }

  return status;
}

auto object_digest(const std::string_view bytes)
  -> std::array<unsigned char, CEPH_CRYPTO_MD5_DIGESTSIZE>
{
  std::array<unsigned char, CEPH_CRYPTO_MD5_DIGESTSIZE> digest;
  ceph::crypto::MD5 hash;
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  hash.Update(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size());
  hash.Final(digest.data());

  return digest;
}

int publish_direct(const direct_bucket_context& context, attachment::direct_object_put request,
  const optional_yield y)
{
  auto result = attachment::put_direct_object(context.cluster, context.binding, request, y);
  if (!result && result.error().completed) {
    // A positive creator completion permits publication replay with identical inputs:
    result = attachment::put_direct_object(context.cluster, context.binding, std::move(request),
      y, std::move(result.error().completed));
  }

  return storage_status(result ? result->status : result.error().cause.code);
}

void clear_object_tags(req_state& state)
{
  std::erase_if(state.env, [](const auto& entry) {
    return entry.first.starts_with("s3:ExistingObjectTag/") ||
      entry.first.starts_with("s3:ResourceTag/");
  });
  state.tagset = RGWObjTags {};
}

bool supported_attribute(const std::string_view name)
{
  static constexpr std::array<std::string_view, 10> names {RGW_ATTR_ACL, RGW_ATTR_ETAG,
    RGW_ATTR_CONTENT_TYPE, RGW_ATTR_CACHE_CONTROL, RGW_ATTR_CONTENT_DISP, RGW_ATTR_CONTENT_ENC,
    RGW_ATTR_CONTENT_LANG, RGW_ATTR_EXPIRES, RGW_ATTR_STORAGE_CLASS, RGW_ATTR_TAGS};

  if (name.starts_with(RGW_ATTR_META_PREFIX)) {
    const auto suffix = name.substr(std::string_view {RGW_ATTR_META_PREFIX}.size());

    return !suffix.empty() && std::string_view::npos == suffix.find_first_not_of(
      "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!#$%&'*+-.^_`|~");
  }

  return std::ranges::contains(names, name);
}

bool supported_attributes(const std::map<std::string, ceph::buffer::list>& attrs)
{
  return std::ranges::all_of(attrs, [](const auto& attr) {
    return supported_attribute(attr.first);
  });
}

bool permission_failure(const int result)
{
  return -EACCES == result || -EPERM == result || -ERR_AUTHORIZATION == result;
}

int normalize_attributes(std::map<std::string, ceph::buffer::list>& attrs)
{
  if (!supported_attributes(attrs)) { return -ERR_NOT_IMPLEMENTED; }
  for (auto& [name, bytes] : attrs) {
    if (RGW_ATTR_ACL == name || RGW_ATTR_TAGS == name) { continue; }
    auto canonical = text(bytes);
    if (std::ranges::any_of(canonical, [](const unsigned char c) {
        return (c < 32 && '\t' != c) || 127 == c;
      })) {
      return -EIO;
    }
    bytes.clear();
    bytes.append(canonical);
  }

  return 0;
}

int observe_acl(const integration::direct_object_value& value, RGWAccessControlPolicy& policy)
{
  const auto acl = value.attrs.find(RGW_ATTR_ACL);
  if (value.attrs.end() == acl) { return -EIO; }
  auto input = acl->second.cbegin();
  policy.decode(input);
  const auto& owner = policy.get_owner();

  return input.end() && !owner.empty() && to_string(owner.id) == value.listing.owner.id &&
    owner.display_name == value.listing.owner.display_name ? 0 : -EIO;
}

int authorize_representation(RGWOp& operation, req_state& state,
  const std::optional<integration::direct_object_value>& current)
{
  const rgw_obj object {state.get_bucket_info()->bucket, state.object_key};
  if (!current) { return policy_api::authorize_object_read(operation, state, object, {}); }
  RGWAccessControlPolicy acl;
  if (const auto status = observe_acl(*current, acl); status < 0) { return status; }

  return policy_api::authorize_object_read(operation, state, object, current->attrs, acl);
}

} // anonymous namespace

get_direct_object::get_direct_object(const bool data)
{
  set_get_data(data);
}

void get_direct_object::bind_direct(librados::Rados& cluster, direct::bucket_binding binding)
{
  context.emplace(direct_bucket_context {cluster, std::move(binding)});
}

int get_direct_object::observe(const optional_yield y)
try
 {
  if (!context) {
    return -EIO;
  }
  auto head = attachment::read_direct_object(context->cluster, context->binding,
    s->object_key.name, y);
  if (!head) {
    return storage_status(head.error());
  }
  observed = std::move(*head);
  // Object tag conditions belong to this observation, including after an overwrite
  clear_object_tags(*s);
  if (!observed->current) {
    attrs.clear();
    s->resolved_object.reset();
    return policy_api::missing_object_result(*this, *s, *s->get_bucket_info(), s->bucket_attrs,
      s->iam_policy, s->object_key.name);
  }
  auto& value = *observed->current;
  if (const auto status = normalize_attributes(value.attrs); status < 0) { return status; }
  const auto etag = value.attrs.find(RGW_ATTR_ETAG);
  if (const auto status = observe_acl(value, s->object_acl); status < 0) { return status; }
  if (value.attrs.end() == etag || text(etag->second) != value.listing.etag) {
    return -EIO;
  }
  if (32 != value.listing.etag.size() ||
      std::string::npos != value.listing.etag.find_first_not_of("0123456789abcdef") ||
      (!value.listing.storage_class.empty() &&
        RGW_STORAGE_CLASS_STANDARD != value.listing.storage_class)) {
    return -EIO;
  }
  if (const auto storage = value.attrs.find(RGW_ATTR_STORAGE_CLASS);
      value.attrs.end() != storage && RGW_STORAGE_CLASS_STANDARD != text(storage->second)) {
    return -ERR_NOT_IMPLEMENTED;
  }
  if (const auto tags = value.attrs.find(RGW_ATTR_TAGS); value.attrs.end() != tags) {
    auto position = tags->second.cbegin();
    s->tagset.decode(position);
    if (!position.end()) {
      return -EIO;
    }
  }
  integration::rgw_object_metadata_result metadata {
    .status = integration::rgw_object_metadata_status::found,
    .source = direct::catalog_backend::foundationdb == context->binding.backend
      ? integration::rgw_object_metadata_source::foundationdb
      : integration::rgw_object_metadata_source::rados,
    .size = value.listing.size,
    .lastmod = ceph::real_time {value.listing.mtime.time_since_epoch()},
    .conditional_lastmod = ceph::real_time {value.listing.mtime.time_since_epoch()},
    .attrs = std::move(value.attrs)};
  accept_salad_metadata(std::move(metadata));

  return 0;
 }
catch (const ceph::buffer::error&)
 {
  return -EIO;
 }

int get_direct_object::observe_permissions(const optional_yield y)
{
  if (const auto admitted = admit_request(*s); admitted < 0) {
    return admitted;
  }

  return observe(y);
}

void get_direct_object::execute(const optional_yield y)
{
  const auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_get_obj, 1);
  const auto finish_error = [&] {
    std::ignore = send_response_data_error(y);
    // Header-only responses also finish here, including conditional 304 replies
    s->content_started = true;
  };
  op_ret = get_params(y);
  if (0 <= op_ret) {
    op_ret = init_common();
  }
  if (op_ret < 0 || !context || !observed || !observed->current) {
    if (0 <= op_ret) { op_ret = -EIO; }
    finish_error();
    return;
  }
  const auto requested_first = ofs;
  const auto requested_last = end;
  for (auto attempt = 0; attempt < 3; ++attempt) {
    op_ret = evaluate_salad_conditions();
    if (op_ret < 0) {
      finish_error();
      return;
    }
    const auto range = operation::bounded_range_for(s->obj_size,
      {requested_first, requested_last});
    if (!range || (range_str && 0 == s->obj_size)) {
      op_ret = -ERANGE;
      finish_error();
      return;
    }
    ofs = range->first;
    start = ofs;
    end = range->last;
    total_len = ofs <= end ? 1 + end - ofs : 0;
    if (!get_data) {
      ceph::buffer::list empty;
      op_ret = send_response_data(empty, 0, 0);
      rgw::op_counters::inc(counters, l_rgw_op_head_obj, 1);
      rgw::op_counters::tinc(counters, l_rgw_op_head_obj_lat, s->time_elapsed());
      return;
    }
    const auto previous_revision = observed->revision;
    const auto previous_body = observed->current->body;
    auto body = attachment::read_direct_body(context->cluster, context->binding, previous_body, y);
    if (body) {
      ceph::buffer::list bytes;
      bytes.append(body->data(), body->size());
      op_ret = send_response_data(bytes, ofs, total_len);
      rgw::op_counters::inc(counters, l_rgw_op_get_obj_b, total_len);
      rgw::op_counters::tinc(counters, l_rgw_op_get_obj_lat, s->time_elapsed());
      return;
    }
    op_ret = storage_status(body.error());
    if (-ENOENT != op_ret) {
      finish_error();
      return;
    }
    op_ret = observe(y);
    if (op_ret < 0) {
      finish_error();
      return;
    }
    if (previous_revision == observed->revision && previous_body == observed->current->body) {
      op_ret = -EIO;
      finish_error();
      return;
    }
    op_ret = verify_permission(y);
    if (permission_failure(op_ret) && s->auth.identity->is_admin()) {
      op_ret = 0;
    }
    if (op_ret < 0) {
      finish_error();
      return;
    }
  }
  op_ret = -ERR_OPERATION_ABORTED;
  finish_error();
}

void put_direct_object::bind_direct(librados::Rados& cluster, direct::bucket_binding binding)
{
  context.emplace(direct_bucket_context {cluster, std::move(binding)});
}

int put_direct_object::init_processing(const optional_yield y)
{
  if (!context) { return RGWPutObj_ObjStore_S3::init_processing(y); }
  if (const auto status = admit_mutation(*s); status < 0) { return status; }
  if (!s->length || s->info.env->exists("HTTP_TRANSFER_ENCODING") ||
      s->info.env->exists("HTTP_X_OBJECT_MANIFEST") ||
      !s->cct->_conf.get_val<std::string>("rgw_crypt_default_encryption_key").empty() ||
      (!s->info.storage_class.empty() && RGW_STORAGE_CLASS_STANDARD != s->info.storage_class)) {
    return -ERR_NOT_IMPLEMENTED;
  }
  if (s->content_length < 0 || std::cmp_less(payload::maximum_body_bytes, s->content_length)) {
    return -ERR_TOO_LARGE;
  }

  if (const auto status = get_params(y); status < 0) { return status; }
  if (s->public_access_block.BlockPublicAcls && policy.is_public(this)) { return -EACCES; }
  if (const auto status = policy_api::validate_acl_update(*this, *s, {}, policy); status < 0) {
    return status;
  }
  if (const auto status = init_quota(); status < 0) { return status; }

  return quota.bucket_quota.enabled || quota.user_quota.enabled ? -ERR_NOT_IMPLEMENTED : 0;
}

int put_direct_object::verify_permission(const optional_yield y)
{
  if (!context) { return RGWPutObj_ObjStore_S3::verify_permission(y); }
  policy_api::add_acl_conditions(*s);
  policy_api::add_request_tags(*s, obj_tags);
  std::ignore = policy_api::prepare_bucket_iam_tags(*this, *s);
  const auto arn = ARN {rgw_obj {s->get_bucket_info()->bucket, s->object_key}};

  if (!verify_bucket_permission(this, s, arn, rgw::IAM::s3PutObject)) { return -EACCES; }
  if ((!obj_tags.get_tags().empty() || s->info.env->exists("HTTP_X_AMZ_TAGGING")) &&
      !verify_bucket_permission(this, s, arn, rgw::IAM::s3PutObjectTagging)) {
    return -EACCES;
  }

  if (if_match || if_nomatch) {
    auto head = attachment::read_direct_object(context->cluster, context->binding,
      s->object_key.name, y);
    if (!head) { return storage_status(head.error()); }
    observed = std::move(*head);
    if (policy_api::specific_entity_tag(if_match) || policy_api::specific_entity_tag(if_nomatch)) {
      return authorize_representation(*this, *s, observed->current);
    }
  }

  return 0;
}

void put_direct_object::execute(const optional_yield y)
{
  if (!context) {
    RGWPutObj_ObjStore_S3::execute(y);
    return;
  }
  const auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_put_obj, 1);
  auto body = policy_api::read_request_body(policy_api::content_md5::consumer, *s,
    payload::maximum_body_bytes);
  if (!body) { op_ret = body.error(); return; }
  auto bytes = body->to_str();
  const auto size = bytes.size();
  body->clear();
  const auto digest = object_digest(bytes);
  etag.reserve(2 * digest.size());
  buf_to_hex(digest, std::back_inserter(etag));
  if (supplied_md5_b64) {
    op_ret = policy_api::verify_content_md5(digest, supplied_md5_b64);
    if (op_ret < 0) { return; }
  }
  std::optional<std::uint64_t> revision;
  if (if_match || if_nomatch) {
    if (!observed) { op_ret = -EIO; return; }
    const auto matches = [&](const char *condition) {
      return observed->current && operation::object_access_detail::matches_entity_tag(
        condition, observed->current->listing.etag);
    };
    if ((if_match && !matches(if_match)) || (if_nomatch && matches(if_nomatch))) {
      op_ret = -ERR_PRECONDITION_FAILED;
      return;
    }
    revision = observed->revision;
  }
  for (const auto& [name, value] : s->generic_attrs) { attrs[name].append(value); }
  // Request control headers have already been consumed; only user metadata is stored
  rgw::s3::retain_user_metadata(s->info.x_meta_map);
  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs);
  if (op_ret < 0) { return; }
  policy.encode(attrs[RGW_ATTR_ACL]);
  attrs[RGW_ATTR_ETAG].append(etag);
  if (!obj_tags.get_tags().empty()) { obj_tags.encode(attrs[RGW_ATTR_TAGS]); }
  op_ret = normalize_attributes(attrs);
  if (op_ret < 0) { return; }
  mtime = ceph::real_clock::now();
  const auto& owner = policy.get_owner();
  attachment::direct_object_put request {
    .token = s->trans_id, .name = s->object_key.name, .expected_revision = revision,
    .listing = {.category = data::object_category::main, .size = size,
      .accounted_size = size, .mtime = data::object_time {mtime.time_since_epoch()},
      .owner = {to_string(owner.id), owner.display_name}, .etag = etag,
      .storage_class = s->info.storage_class}, .attrs = std::move(attrs), .bytes = std::move(bytes)};
  op_ret = publish_direct(*context, std::move(request), y);
  if (0 <= op_ret) {
    s->obj_size = size;
    rgw::op_counters::inc(counters, l_rgw_op_put_obj_b, size);
    rgw::op_counters::tinc(counters, l_rgw_op_put_obj_lat, s->time_elapsed());
  }
}

void put_direct_object::send_response()
{
  RGWPutObj_ObjStore_S3::send_response();
  if (context) { s->content_started = true; }
}

namespace {

struct bound_copy_source final
{
  attachment::direct_bucket_resources resources;

  std::optional<integration::direct_object_head> head;

};

struct copy_source_observation final
{
  const std::map<std::string, ceph::buffer::list>& attrs;

  std::uint64_t size;

  data::object_time mtime;

  std::string etag;

};

struct ordinary_copy_destination final
{
  RGWObjectCtx context {nullptr};

  RGWObjStateManifest *head = nullptr;

};

class bounded_copy_body final : public RGWGetDataCB
{
  std::string& bytes;

 public:
  explicit bounded_copy_body(std::string& bytes) : bytes(bytes) {}

 public:
  int handle_data(ceph::buffer::list& chunk, const off_t offset, const off_t length) override
  {
    if (offset < 0 || length < 0 || std::cmp_greater(offset, chunk.length()) ||
        std::cmp_greater(length, chunk.length() - offset) ||
        std::cmp_greater(length, payload::maximum_body_bytes - bytes.size())) {
      return -EIO;
    }
    const auto position = bytes.size();
    bytes.resize(position + length);
    auto input = chunk.cbegin(offset);
    input.copy(length, bytes.data() + position);

    return 0;
  }

};

auto& copy_source_resources(auto& source)
{
  return std::visit([](auto& selected) -> integration::rados_request_resources& {
    if constexpr (std::same_as<std::remove_cvref_t<decltype(selected)>, bound_copy_source>) {
      return selected.resources.native;
    }
    if constexpr (std::same_as<std::remove_cvref_t<decltype(selected)>,
        integration::rados_object_copy_source>) {
      return selected.resources();
    }
  }, source);
}

int admit_ordinary_copy_destination(const DoutPrefixProvider& dpp, RGWRados& rados,
  const RGWBucketInfo& bucket, const std::map<std::string, ceph::buffer::list>& attrs,
  const optional_yield y)
{
  if (bucket.versioned() || bucket.has_swift_versioning() || bucket.obj_lock_enabled() ||
      bucket.requester_pays || rados.svc.zone->need_to_log_data() ||
      attrs.contains(RGW_ATTR_BUCKET_ENCRYPTION_POLICY) ||
      attrs.contains(RGW_ATTR_BUCKET_NOTIFICATION)) {
    return -ERR_NOT_IMPLEMENTED;
  }
  rgw_pubsub_bucket_topics topics;
  const auto status = rgw::pubsub::rados::read_bucket_topics(
    rados, dpp, bucket, topics, nullptr, y);
  if (status < 0 && -ENOENT != status) { return status; }

  return topics.topics.empty() ? 0 : -ERR_NOT_IMPLEMENTED;
}

// Physical generation/layout metadata belongs to the source reader, never the new head:
bool ordinary_copy_internal_attribute(const std::string_view name)
{
  static constexpr std::array<std::string_view, 6> internal {RGW_ATTR_ID_TAG,
    RGW_ATTR_TAIL_TAG, RGW_ATTR_MANIFEST, RGW_ATTR_SHADOW_OBJ, RGW_ATTR_PG_VER,
    RGW_ATTR_SOURCE_ZONE};

  // Older S3 writers persisted request controls beside the canonical ACL/tag fields:
  static constexpr std::array<std::string_view, 16> controls {
    RGW_ATTR_PREFIX "x-amz-copy-source", RGW_ATTR_PREFIX "x-amz-copy-source-if-match",
    RGW_ATTR_PREFIX "x-amz-copy-source-if-none-match",
    RGW_ATTR_PREFIX "x-amz-copy-source-if-modified-since",
    RGW_ATTR_PREFIX "x-amz-copy-source-if-unmodified-since",
    RGW_ATTR_PREFIX "x-amz-metadata-directive", RGW_ATTR_PREFIX "x-amz-tagging-directive",
    RGW_ATTR_PREFIX "x-amz-source-expected-bucket-owner", RGW_ATTR_PREFIX "x-amz-acl",
    RGW_ATTR_PREFIX "x-amz-grant-read", RGW_ATTR_PREFIX "x-amz-grant-read-acp",
    RGW_ATTR_PREFIX "x-amz-grant-write-acp", RGW_ATTR_PREFIX "x-amz-grant-full-control",
    RGW_ATTR_PREFIX "x-amz-expected-bucket-owner", RGW_ATTR_PREFIX "x-amz-request-payer",
    RGW_ATTR_PREFIX "x-amz-security-token"};

  return std::ranges::contains(internal, name) || std::ranges::contains(controls, name);
}

} // anonymous namespace

struct copy_direct_object::copy_context final
{
  std::optional<direct_bucket_context> destination;

  std::variant<bound_copy_source, integration::rados_object_copy_source> source;

  const bool destination_direct;

  std::optional<copy_source_observation> observed;

  std::unique_ptr<ordinary_copy_destination> ordinary_destination;

  std::optional<integration::direct_object_head> destination_head;

};

copy_direct_object::copy_direct_object() = default;

copy_direct_object::~copy_direct_object() = default;

int copy_direct_object::prepare_source(const bool destination_direct, const optional_yield y)
{
  std::string bucket_name;
  const auto header = s->info.env->get("HTTP_X_AMZ_COPY_SOURCE");
  if (!header || !parse_copy_location(header, bucket_name, s->src_object_key, s)) {
    return -EINVAL;
  }
  if (const auto status = rgw_parse_url_bucket(bucket_name, s->auth.identity->get_tenant(),
      s->src_tenant_name, s->src_bucket_name); status < 0) { return status; }
  if (const auto status = rgw_validate_tenant_name(s->src_tenant_name); status < 0) {
    return status;
  }
  if (const auto status = RGWHandler_REST::validate_object_name(s->src_object_key.name);
      status < 0) { return status; }
  const rgw_bucket bucket {s->src_tenant_name, s->src_bucket_name};
  auto found = attachment::find_direct_bucket(*this, s->penv.salad_rados->get(), bucket, y);
  if (!found) { return storage_status(found.error()); }
  if (!*found && !destination_direct) { return 0; }
  if (*found) {
    context = std::make_unique<copy_context>(copy_context {
      .source = bound_copy_source {.resources = std::move(**found)},
      .destination_direct = destination_direct});
    return 1;
  }
  auto resources = integration::resolve_rados_request_resources(
    *this, s->penv.salad_rados->get(), bucket, y);
  if (!resources) { return resources.error(); }
  context = std::make_unique<copy_context>(copy_context {
    .source = integration::rados_object_copy_source {
      s->penv.salad_rados->get(), std::move(*resources), s->src_object_key},
    .destination_direct = destination_direct});

  return 1;
}

void copy_direct_object::bind_direct(librados::Rados& cluster, direct::bucket_binding binding)
{
  context->destination.emplace(direct_bucket_context {cluster, std::move(binding)});
}

int copy_direct_object::init_processing(const optional_yield y)
{
  if (!context || context->destination_direct != context->destination.has_value()) { return -EIO; }
  auto& rados = s->penv.salad_rados->get();
  if (!context->destination) {
    if (!s->dest_placement.storage_class.empty() &&
        RGW_STORAGE_CLASS_STANDARD != s->dest_placement.storage_class) {
      return -ERR_NOT_IMPLEMENTED;
    }
    if (const auto status = admit_ordinary_copy_destination(*this, rados,
        *s->get_bucket_info(), s->bucket_attrs, y); status < 0) { return status; }
    if (const auto expected = s->info.env->get("HTTP_X_AMZ_EXPECTED_BUCKET_OWNER")) {
      const auto& owner = s->get_bucket_info()->owner;
      const auto* user = std::get_if<rgw_user>(&owner);
      const std::string_view id = user ? user->id : std::get<rgw_account_id>(owner);
      if (id != expected) { return -EACCES; }
    }
  }
  if (const auto status = admit_mutation(*s, mutation_kind::copy); status < 0) { return status; }
  if (!s->src_object_key.instance.empty() || !s->src_object_key.ns.empty() ||
      s->content_length != 0 || s->info.env->exists("HTTP_TRANSFER_ENCODING") ||
      !s->cct->_conf.get_val<std::string>("rgw_crypt_default_encryption_key").empty() ||
      (!s->info.storage_class.empty() && RGW_STORAGE_CLASS_STANDARD != s->info.storage_class)) {
    return -ERR_NOT_IMPLEMENTED;
  }
  const auto& source = copy_source_resources(context->source);
  if (source.bucket.versioned() || source.bucket.has_swift_versioning() ||
      source.bucket.requester_pays || source.bucket.bucket_suspended() ||
      source.bucket.zonegroup != s->get_bucket_info()->zonegroup ||
      policy_api::needs_bucket_logging_context(source.bucket_attrs, RGW_OP_TYPE_READ)) {
    return -ERR_NOT_IMPLEMENTED;
  }
  if (const auto expected = s->info.env->get("HTTP_X_AMZ_SOURCE_EXPECTED_BUCKET_OWNER")) {
    const auto* user = std::get_if<rgw_user>(&source.bucket.owner);
    const std::string_view owner = user ? user->id : std::get<rgw_account_id>(source.bucket.owner);
    if (owner != expected) { return -EACCES; }
  }
  if (const auto status = get_params(y); status < 0) { return status; }
  if (const auto status = init_dest_policy(); status < 0) { return status; }
  if (s->public_access_block.BlockPublicAcls && dest_policy.is_public(this)) { return -EACCES; }
  if (const auto status = policy_api::validate_acl_update(*this, *s, {}, dest_policy); status < 0) {
    return status;
  }
  if (const auto status = init_quota(); status < 0) { return status; }
  if (quota.bucket_quota.enabled || quota.user_quota.enabled) { return -ERR_NOT_IMPLEMENTED; }
  if (auto* selected = std::get_if<bound_copy_source>(&context->source)) {
    auto head = attachment::read_direct_object(*rados.get_rados_handle(),
      selected->resources.binding, s->src_object_key.name, y);
    if (!head) { return storage_status(head.error()); }
    selected->head = std::move(*head);
    if (const auto& current = selected->head->current; current) {
      context->observed.emplace(copy_source_observation {.attrs = current->attrs,
        .size = current->listing.size, .mtime = current->listing.mtime,
        .etag = current->listing.etag});
    }
  }
  if (auto* ordinary = std::get_if<integration::rados_object_copy_source>(&context->source)) {
    const auto status = ordinary->observe(*this, y);
    if (status < 0 && -ENOENT != status) { return storage_status(status); }
    if (0 <= status) {
      const auto observed = ordinary->observation();
      const auto etag = observed.attrs.find(RGW_ATTR_ETAG);
      if (observed.attrs.end() == etag) { return -EIO; }
      context->observed.emplace(copy_source_observation {.attrs = observed.attrs,
        .size = observed.size, .mtime = data::object_time {observed.mtime.time_since_epoch()},
        .etag = text(etag->second)});
    }
  }
  // Metadata preparation also completes for callers allowed by the enclosing admin rule:
  if (copy_source_tags) {
    obj_tags.emplace();
    if (const auto& current = context->observed; current) {
      if (const auto encoded = current->attrs.find(RGW_ATTR_TAGS);
          current->attrs.end() != encoded) {
        try
         {
          auto position = encoded->second.cbegin();
          obj_tags->decode(position);
          if (!position.end()) { return -EIO; }
         }
        catch (const ceph::buffer::error&)
         {
          return -EIO;
         }
      }
    }
  }
  if (dest_if_match || dest_if_nomatch) {
    if (context->destination) {
      auto destination = attachment::read_direct_object(context->destination->cluster,
        context->destination->binding, s->object_key.name, y);
      if (!destination) { return storage_status(destination.error()); }
      context->destination_head = std::move(*destination);
    }
    if (!context->destination) {
      context->ordinary_destination = std::make_unique<ordinary_copy_destination>();
      auto& observed = *context->ordinary_destination;
      const rgw_obj object {s->get_bucket_info()->bucket, s->object_key};
      const auto status = rados.get_obj_state(this, &observed.context,
        *s->get_bucket_info(), object, &observed.head, true, y);
      if (status < 0 && -ENOENT != status) { return storage_status(status); }
    }
  }

  return 0;
}

int copy_direct_object::verify_permission(const optional_yield y)
try
 {
  const auto& source = copy_source_resources(context->source);
  auto environment = s->env;
  std::erase_if(environment, [](const auto& fact) {
    return fact.first.starts_with("s3:ExistingObjectTag/") ||
      fact.first.starts_with("s3:ResourceTag/");
  });
  RGWAccessControlPolicy bucket_acl;
  if (const auto status = policy_api::read_acl(*this, source.bucket_attrs,
      source.bucket.owner, bucket_acl); status < 0) { return status; }
  const auto bucket_policy = get_iam_policy_from_attr(s->cct, source.bucket_attrs,
    source.bucket.bucket.tenant);
  permission_context permissions {.env = environment, .identity = *s->auth.identity,
    .bucket_owner = source.bucket.owner,
    .bucket_object_ownership = rgw::s3::get_object_ownership(source.bucket_attrs),
    .perm_mask = static_cast<int>(s->perm_mask), .defer_to_bucket_acls = s->defer_to_bucket_acls,
    .requester_pays = source.bucket.requester_pays,
    .enforce_swift_acls = s->cct->_conf->rgw_enforce_swift_acls,
    .referer = s->info.env->get("HTTP_REFERER")};
  permissions.public_access_block = policy_api::read_public_access(source.bucket_attrs);
  if (const auto* account_id = std::get_if<rgw_account_id>(&source.bucket.owner)) {
    RGWAccountInfo account;
    std::map<std::string, ceph::buffer::list> account_attrs;
    ceph::real_time account_mtime;
    RGWObjVersionTracker version;
    auto& rados = s->penv.salad_rados->get();
    if (const auto status = rgwrados::account::read(this, y, *rados.svc.sysobj,
        rados.svc.zone->get_zone_params(), *account_id, account, account_attrs,
        account_mtime, version); status < 0) { return status; }
    permissions.public_access_block = config_union(permissions.public_access_block,
      policy_api::read_public_access(account_attrs));
  }
  const auto [existing, resource] = rgw_check_policy_condition(bucket_policy,
    s->iam_identity_policies, s->session_policies);
  RGWObjTags tags;
  const auto& current = context->observed;
  if (!current) {
    if (resource) {
      if (const auto status = policy_api::add_iam_tags(*this, tags, environment,
          source.bucket_attrs, false, true); status < 0) { return status; }
    }
    environment.emplace("s3:prefix", s->src_object_key.name);
    return s->auth.identity->is_admin() || verify_bucket_permission(this, permissions,
      ARN {source.bucket.bucket}, s->user_acl, bucket_acl, bucket_policy,
      s->iam_identity_policies, s->session_policies, rgw::IAM::s3ListBucket) ? -ENOENT : -EACCES;
  }
  RGWAccessControlPolicy object_acl;
  if (auto* selected = std::get_if<bound_copy_source>(&context->source)) {
    if (const auto status = observe_acl(*selected->head->current, object_acl); status < 0) {
      return status;
    }
  }
  if (std::holds_alternative<integration::rados_object_copy_source>(context->source)) {
    if (const auto status = policy_api::read_acl(*this, current->attrs,
        source.bucket.owner, object_acl); status < 0) { return status; }
  }
  if (existing || resource) {
    if (const auto status = policy_api::add_iam_tags(*this, tags, environment,
        current->attrs, existing, resource); status < 0) { return status; }
  }
  const rgw_obj object {source.bucket.bucket, s->src_object_key};
  if (!verify_object_permission(this, permissions, object, s->user_acl, bucket_acl,
      object_acl, bucket_policy, s->iam_identity_policies, s->session_policies,
      rgw::IAM::s3GetObject) && !s->auth.identity->is_admin()) { return -EACCES; }
  policy_api::add_acl_conditions(*s);
  policy_api::add_request_tags(*s, *obj_tags);
  s->env.emplace("s3:x-amz-copy-source", copy_source);
  if (md_directive) { s->env.emplace("s3:x-amz-metadata-directive", *md_directive); }
  std::ignore = policy_api::prepare_bucket_iam_tags(*this, *s);
  const auto destination = ARN {rgw_obj {s->get_bucket_info()->bucket, s->object_key}};
  if (!verify_bucket_permission(this, s, destination, rgw::IAM::s3PutObject)) { return -EACCES; }
  if ((!obj_tags->get_tags().empty() || !copy_source_tags) &&
      !verify_bucket_permission(this, s, destination, rgw::IAM::s3PutObjectTagging)) {
    return -EACCES;
  }
  if (policy_api::specific_entity_tag(dest_if_match) ||
      policy_api::specific_entity_tag(dest_if_nomatch)) {
    if (context->destination_head) {
      return authorize_representation(*this, *s, context->destination_head->current);
    }
    const auto* head = context->ordinary_destination->head;
    const std::map<std::string, ceph::buffer::list> empty;
    const auto& observed_attrs = head && head->state.exists ? head->state.attrset : empty;
    return policy_api::authorize_object_read(*this, *s,
      rgw_obj {s->get_bucket_info()->bucket, s->object_key}, observed_attrs);
  }

  return 0;
 }
catch (const ceph::buffer::error&)
 {
  return -EIO;
 }
catch (const rgw::IAM::PolicyParseException&)
 {
  return -EACCES;
 }

void copy_direct_object::execute(const optional_yield y)
{
  const auto empty = policy_api::read_request_body(policy_api::content_md5::consumer, *s, 0);
  if (!empty) { op_ret = empty.error(); return; }
  if (!context->observed) { op_ret = -ENOENT; return; }
  if (need_to_check_storage_class) { op_ret = -ERR_INVALID_REQUEST; return; }
  if (auto* ordinary = std::get_if<integration::rados_object_copy_source>(&context->source)) {
    const auto observed = ordinary->observation();
    if (observed.cloud_tiered) { op_ret = -ERR_INVALID_OBJECT_STATE; return; }
    if (!std::ranges::all_of(observed.attrs, [](const auto& attr) {
        return ordinary_copy_internal_attribute(attr.first) || supported_attribute(attr.first);
      })) { op_ret = -ERR_NOT_IMPLEMENTED; return; }
    if (const auto storage = observed.attrs.find(RGW_ATTR_STORAGE_CLASS);
        observed.attrs.end() != storage) {
      const auto name = text(storage->second);
      if (!name.empty() && RGW_STORAGE_CLASS_STANDARD != name) {
        op_ret = -ERR_NOT_IMPLEMENTED;
        return;
      }
    }
  }
  op_ret = init_common();
  if (op_ret < 0) { return; }
  const auto& current = *context->observed;
  if (payload::maximum_body_bytes < current.size) { op_ret = -ERR_TOO_LARGE; return; }
  const operation::object_conditions_view conditions {
    .if_match = if_match ? std::optional<std::string_view> {if_match} : std::nullopt,
    .if_none_match = if_nomatch ? std::optional<std::string_view> {if_nomatch} : std::nullopt,
    .if_modified_since = mod_ptr ? std::optional {data::object_time {
      mod_ptr->time_since_epoch()}} : std::nullopt,
    .if_unmodified_since = unmod_ptr ? std::optional {data::object_time {
      unmod_ptr->time_since_epoch()}} : std::nullopt};
  if (operation::object_condition_outcome::satisfied != operation::evaluate_object_conditions(
      conditions, {.last_modified = current.mtime, .etag = current.etag})) {
    op_ret = -ERR_PRECONDITION_FAILED;
    return;
  }
  std::optional<std::uint64_t> revision;
  if (context->destination_head) {
    const auto matches = [&](const char* condition) {
      return context->destination_head->current &&
        operation::object_access_detail::matches_entity_tag(condition,
          context->destination_head->current->listing.etag);
    };
    if ((dest_if_match && !matches(dest_if_match)) ||
        (dest_if_nomatch && matches(dest_if_nomatch))) {
      op_ret = -ERR_PRECONDITION_FAILED;
      return;
    }
    revision = context->destination_head->revision;
  }
  std::optional<std::uint64_t> head_version;
  const char* destination_none_match = dest_if_nomatch;
  if (context->ordinary_destination) {
    const auto* head = context->ordinary_destination->head;
    const auto exists = head && head->state.exists;
    const auto matches = [&](const char* condition) {
      if (!exists) { return false; }
      const auto etag = head->state.attrset.find(RGW_ATTR_ETAG);

      return head->state.attrset.end() != etag &&
        operation::object_access_detail::matches_entity_tag(condition, text(etag->second));
    };
    if ((dest_if_match && !matches(dest_if_match)) ||
        (dest_if_nomatch && matches(dest_if_nomatch))) {
      op_ret = -ERR_PRECONDITION_FAILED;
      return;
    }
    if (exists) {
      if (0 == head->state.epoch) { op_ret = -EIO; return; }
      head_version = head->state.epoch;
    }
    // Preserve an authorized absence even if the supplied ETag would permit a new object:
    if (!exists && dest_if_nomatch) { destination_none_match = "*"; }
  }
  if (rgw::sal::ATTRSMOD_REPLACE != attrs_mod) {
    auto acl = std::move(attrs.at(RGW_ATTR_ACL));
    auto tags = std::move(attrs.at(RGW_ATTR_TAGS));
    attrs = current.attrs;
    if (std::holds_alternative<integration::rados_object_copy_source>(context->source)) {
      std::erase_if(attrs, [](const auto& attr) {
        return ordinary_copy_internal_attribute(attr.first);
      });
    }
    attrs[RGW_ATTR_ACL] = std::move(acl);
    attrs[RGW_ATTR_TAGS] = std::move(tags);
  }
  op_ret = normalize_attributes(attrs);
  if (op_ret < 0) { return; }
  auto& rados = s->penv.salad_rados->get();
  auto body = std::visit([&](auto& selected) -> std::expected<std::string, int> {
    if constexpr (std::same_as<std::remove_cvref_t<decltype(selected)>, bound_copy_source>) {
      return attachment::read_direct_body(*rados.get_rados_handle(),
        selected.resources.binding, selected.head->current->body, y);
    }
    if constexpr (std::same_as<std::remove_cvref_t<decltype(selected)>,
        integration::rados_object_copy_source>) {
      std::string bytes;
      bytes.reserve(current.size);
      bounded_copy_body consume {bytes};
      if (0 < current.size) {
        if (const auto status = selected.read(*this, 0, current.size - 1, consume, y); status < 0) {
          return std::unexpected {status};
        }
      }

      return bytes;
    }
  }, context->source);
  if (!body) { op_ret = storage_status(body.error()); return; }
  if (body->size() != current.size) { op_ret = -EIO; return; }
  const auto digest = object_digest(*body);
  etag.reserve(2 * digest.size());
  buf_to_hex(digest, std::back_inserter(etag));
  attrs[RGW_ATTR_ETAG].clear();
  attrs[RGW_ATTR_ETAG].append(etag);
  mtime = ceph::real_clock::now();
  const auto size = body->size();
  const auto& owner = dest_policy.get_owner();
  if (context->destination) {
    attachment::direct_object_put request {
      .token = s->trans_id, .name = s->object_key.name, .expected_revision = revision,
      .listing = {.category = data::object_category::main, .size = size, .accounted_size = size,
        .mtime = data::object_time {mtime.time_since_epoch()},
        .owner = {to_string(owner.id), owner.display_name}, .etag = etag,
        .storage_class = s->info.storage_class}, .attrs = std::move(attrs), .bytes = std::move(*body)};
    op_ret = publish_direct(*context->destination, std::move(request), y);
  }
  if (!context->destination) {
    jspan_context trace {false, false};
    auto writer = integration::prepare_rados_object_write(*this, rados,
      integration::rados_object_write_request {.bucket = *s->get_bucket_info(),
        .object = s->object_key, .owner = owner, .tail_placement = s->dest_placement,
        .operation_tag = s->trans_id, .trace = trace, .expected_head_version = head_version}, y);
    if (!writer) { op_ret = storage_status(writer.error()); return; }
    ceph::buffer::list bytes;
    bytes.append(*body);
    if (0 < size) {
      op_ret = writer->process(std::move(bytes), 0);
      if (op_ret < 0) { return; }
    }
    op_ret = writer->process({}, size);
    if (op_ret < 0) { return; }
    const std::optional<rgw::cksum::Cksum> checksum;
    const req_context request_context {this, y, s->trace.get()};
    auto outcome = std::move(*writer).complete(*this,
      integration::rados_object_write_completion {.attrs = attrs, .checksum = checksum,
        .context = request_context, .etag = etag, .if_match = dest_if_match,
        .if_none_match = destination_none_match, .set_mtime = mtime, .size = size});
    if (!outcome) {
      op_ret = storage_status(policy_api::report_mutation_failure(*this, "CopyObject", outcome.error()));
      if (head_version && operation::mutation_failure_kind::not_committed == outcome.error().kind &&
          -ENOENT == op_ret) {
        op_ret = -ERR_OPERATION_ABORTED;
      }
      return;
    }
    policy_api::report_deferred_effect_failure(*this, "CopyObject", outcome->post_commit_error);
    op_ret = 0;
  }
  if (0 <= op_ret) { s->obj_size = size; }
}

void copy_direct_object::send_response()
{
  RGWCopyObj_ObjStore_S3::send_response();
  s->content_started = true;
}

void delete_direct_object::bind_direct(librados::Rados& cluster, direct::bucket_binding binding)
{
  context.emplace(direct_bucket_context {cluster, std::move(binding)});
}

int delete_direct_object::observe(const optional_yield y)
{
  auto head = attachment::read_direct_object(context->cluster, context->binding,
    s->object_key.name, y);
  if (!head) { return storage_status(head.error()); }
  observed = std::move(*head);
  clear_object_tags(*s);
  const auto [existing, resource] = rgw_check_policy_condition(this, s);
  if (observed->current && (existing || resource)) {
    return policy_api::add_iam_tags(*this, s->tagset, s->env, observed->current->attrs,
      existing, resource);
  }

  return 0;
}

int delete_direct_object::init_processing(const optional_yield y)
{
  if (!context) { return -EIO; }
  if (const auto status = admit_mutation(*s); status < 0) { return status; }
  if (s->info.env->exists("HTTP_IF_NONE_MATCH")) { return -ERR_NOT_IMPLEMENTED; }
  op_ret = get_params(y);
  if (op_ret < 0) { return op_ret; }

  return observe(y);
}

int delete_direct_object::verify_permission(const optional_yield y)
{
  const auto arn = ARN {rgw_obj {s->get_bucket_info()->bucket, s->object_key}};
  if (!verify_bucket_permission(this, s, arn, rgw::IAM::s3DeleteObject)) {
    return -EACCES;
  }
  // Comparing a specific ETag additionally requires access to that representation
  if (policy_api::specific_entity_tag(if_match)) {
    return authorize_representation(*this, *s, observed->current);
  }

  return 0;
}

void delete_direct_object::execute(const optional_yield y)
{
  if (!context || !observed) { op_ret = -EIO; return; }
  if (if_match && !observed->current) { op_ret = -ERR_NOT_FOUND; return; }
  if (if_match && !operation::object_access_detail::matches_entity_tag(if_match,
      observed->current->listing.etag)) {
    op_ret = -ERR_PRECONDITION_FAILED;
    return;
  }
  op_ret = 0;
  // An absent unconditional delete linearizes at the coherent read, with no new tombstone
  if (observed->current) {
    const auto result = attachment::erase_direct_object(context->cluster, context->binding,
      s->trans_id, s->object_key.name, observed->revision, y);
    op_ret = storage_status(result ? result->status : result.error().code);
  }
  if (0 <= op_ret) {
    const auto counters = rgw::op_counters::get(s);
    rgw::op_counters::inc(counters, l_rgw_op_del_obj, 1);
    rgw::op_counters::inc(counters, l_rgw_op_del_obj_b,
      observed->current ? observed->current->listing.size : 0);
    rgw::op_counters::tinc(counters, l_rgw_op_del_obj_lat, s->time_elapsed());
  }
}

void delete_direct_object::send_response()
{
  RGWDeleteObj_ObjStore_S3::send_response();
  s->content_started = true;
}


void delete_direct_objects::bind_direct(librados::Rados& cluster, direct::bucket_binding binding)
{
  context.emplace(direct_bucket_context {cluster, std::move(binding)});
}

int delete_direct_objects::init_processing(const optional_yield y)
{
  if (!context) { return -EIO; }
  if (const auto status = admit_mutation(*s, mutation_kind::bulk); status < 0) { return status; }
  if (s->info.env->exists("HTTP_IF_MATCH") || s->info.env->exists("HTTP_IF_NONE_MATCH")) {
    return -ERR_NOT_IMPLEMENTED;
  }

  return get_params(y);
}

int delete_direct_objects::verify_permission(optional_yield)
{
  return s->get_bucket_info() ? 0 : -ERR_NO_SUCH_BUCKET;
}

void delete_direct_objects::execute(const optional_yield y)
{
  if (!context) { op_ret = -EIO; return; }
  RGWMultiDelXMLParser parser;
  if (!parser.init() || !parser.parse(data.c_str(), data.length(), 1)) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }
  const auto deletion = static_cast<RGWMultiDelDelete *>(parser.find_first("Delete"));
  const auto configured = s->cct->_conf->rgw_delete_multi_obj_max_num;
  const auto maximum = configured < 0 ? 1000 : std::min<std::int64_t>(configured, 1000);
  if (!deletion || deletion->objects.empty() ||
      std::cmp_greater(deletion->objects.size(), maximum) ||
      std::ranges::any_of(deletion->objects, [](const auto& object) {
        return object.get_key().empty();
      })) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }
  quiet = deletion->is_quiet();
  const auto& objects = deletion->objects;
  std::vector<int> outcomes(objects.size());
  std::vector<std::size_t> positions;
  positions.reserve(operation::maximum_index_mutation_batch);
  publication::erase_batch batch {context->binding.storage.generation, {}, {}};
  batch.commands.reserve(operation::maximum_index_mutation_batch);
  auto ordinal = 0uz;
  auto encoded_bytes = 1024uz;
  const auto flush = [&] {
    if (batch.commands.empty()) { return; }
    batch.token = fmt::format("{}/bulk/{}", s->trans_id, ordinal++);
    const auto result = attachment::erase_direct_objects(context->cluster, context->binding,
      std::move(batch), y);
    if (!result) {
      for (const auto position : positions) { outcomes[position] = storage_status(result.error().code); }
    }
    if (result) {
      for (auto i = 0uz; i < positions.size(); ++i) {
        const auto bit = std::uint64_t {1} << i;
        outcomes[positions[i]] = 0 != (result->conflicts & bit) ? -ERR_OPERATION_ABORTED :
          0 != ((result->exhausted | result->corrupt) & bit) ? -EIO : 0;
      }
      const auto counters = rgw::op_counters::get(s);
      rgw::op_counters::inc(counters, l_rgw_op_del_obj_b, result->erased_bytes);
    }
    batch = {context->binding.storage.generation, {}, {}};
    batch.commands.reserve(operation::maximum_index_mutation_batch);
    positions.clear();
    encoded_bytes = 1024;
  };
  const auto [existing, resource] = rgw_check_policy_condition(this, s);
  begin_response();
  for (auto position = 0uz; position < objects.size(); ++position) {
    const auto& object = objects[position];
    const auto& name = object.get_key();
    // Duplicate XML positions execute in order, in separate catalog transactions:
    if (batch.commands.size() == operation::maximum_index_mutation_batch ||
        publication::maximum_request_bytes < encoded_bytes + name.size() + 32 ||
        std::ranges::any_of(batch.commands, [&](const auto& command) { return command.name == name; })) {
      flush();
    }
    auto& status = outcomes[position];
    status = RGWHandler_REST::validate_object_name(name);
    if (status < 0) { continue; }
    if (!object.get_version_id().empty()) { status = -ERR_NOT_IMPLEMENTED; continue; }
    const rgw_obj target {s->get_bucket_info()->bucket, rgw_obj_key {name}};
    const auto conditional = object.get_if_match() || object.get_size_match() ||
      object.get_last_mod_time() != ceph::real_time {};
    std::optional<integration::direct_object_head> observed;
    if (conditional || existing || resource) {
      auto head = attachment::read_direct_object(context->cluster, context->binding, name, y);
      if (!head) { status = storage_status(head.error()); continue; }
      observed = std::move(*head);
    }
    static const std::map<std::string, ceph::buffer::list> empty_attrs;
    const auto& attrs = observed && observed->current ? observed->current->attrs : empty_attrs;
    status = policy_api::authorize_object_delete(*this, *s, target, attrs);
    if (status < 0) { continue; }
    if (policy_api::specific_entity_tag(object.get_if_match())) {
      if (observed->current) {
        RGWAccessControlPolicy acl;
        status = observe_acl(*observed->current, acl);
        if (0 <= status) {
          status = policy_api::authorize_object_read(*this, *s, target, attrs, acl);
        }
      }
      if (!observed->current) {
        status = policy_api::authorize_object_read(*this, *s, target, attrs);
      }
      if (status < 0) { continue; }
    }
    if (conditional && !observed->current) { status = -ERR_NOT_FOUND; continue; }
    if (object.get_if_match() && !operation::object_access_detail::matches_entity_tag(
        object.get_if_match(), observed->current->listing.etag)) {
      status = -ERR_PRECONDITION_FAILED;
      continue;
    }
    if (object.get_size_match() && *object.get_size_match() != observed->current->listing.size) {
      status = -ERR_PRECONDITION_FAILED;
      continue;
    }
    if (object.get_last_mod_time() != ceph::real_time {} && object.get_last_mod_time() !=
        ceph::real_time {observed->current->listing.mtime.time_since_epoch()}) {
      status = -ERR_PRECONDITION_FAILED;
      continue;
    }
    batch.commands.push_back({name, observed ? std::optional {observed->revision} : std::nullopt});
    positions.push_back(position);
    encoded_bytes += name.size() + 32;
  }
  flush();
  for (auto i = 0uz; i < objects.size(); ++i) {
    send_partial_response(rgw_obj_key {objects[i].get_key(), objects[i].get_version_id()}, false,
      "", outcomes[i]);
  }
  const auto successes = std::ranges::count(outcomes, 0);
  const auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_del_obj, successes);
  op_ret = 0;
  end_response();
}


void delete_direct_objects::send_response()
{
  if (status_dumped) { return; }
  send_status();
  end_header(s, this);
  s->content_started = true;
}


template <typename Base>
requires std::derived_from<Base, RGWListBucket>
void list_direct_bucket<Base>::bind_direct(librados::Rados& cluster, direct::bucket_binding binding)
{
  context.emplace(direct_bucket_context {cluster, std::move(binding)});
}

template <typename Base>
requires std::derived_from<Base, RGWListBucket>
void list_direct_bucket<Base>::execute_native(const rgw_user& user, const optional_yield y)
{
  if (!context) {
    Base::execute_native(user, y);
    return;
  }
  data::object_list_query query {
    .bucket = context->binding.bucket,
    .prefix = this->prefix,
    .delimiter = this->delimiter,
    .marker = {.name = this->marker.name, .instance = this->marker.instance,
      .exact_instance = !this->marker.instance.empty()},
    .end_marker = {.name = this->end_marker.name, .instance = this->end_marker.instance,
      .exact_instance = !this->end_marker.instance.empty()},
    .include_versions = this->list_versions,
    .limit = this->max
  };
  auto page = list_direct_objects(context->cluster, context->binding, std::move(query), y);
  if (!page) {
    this->op_ret = storage_status(page.error());
    return;
  }
  this->salad_page = std::make_unique<operation::object_listing_page>(std::move(*page));
  const auto counters = rgw::op_counters::get(this->s);
  rgw::op_counters::inc(counters, l_rgw_op_list_obj, 1);
  rgw::op_counters::tinc(counters, l_rgw_op_list_obj_lat, this->s->time_elapsed());
}

void delete_direct_bucket::bind_direct(RGWRados& rados, direct::bucket_binding binding)
{
  context.emplace(bucket_context {rados, std::move(binding)});
}

int delete_direct_bucket::verify_permission(const optional_yield y)
{
  return policy_api::authorize_bucket(*this, *s, IAM::s3DeleteBucket);
}

void delete_direct_bucket::execute(const optional_yield y)
{
  if (!context || !s->get_bucket_info()) {
    op_ret = -EIO;
    return;
  }
  const auto removed = attachment::delete_direct_bucket(*this, context->rados,
    context->binding, *s->get_bucket_info(), y);
  op_ret = removed ? 0 : storage_status(removed.error().code);
}

template class list_direct_bucket<RGWListBucket_ObjStore_S3>;
template class list_direct_bucket<RGWListBucket_ObjStore_S3v2>;

} // namespace rgw::salad::attachment::s3
