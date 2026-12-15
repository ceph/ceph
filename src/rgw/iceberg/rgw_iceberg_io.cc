// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_iceberg_io.h"
#include "rgw_iceberg_types.h"

#include <fmt/format.h>
#include <iterator>
#include <limits>

#include "common/ceph_crypto.h"
#include "common/errno.h"
#include "rgw_acl.h"
#include "rgw_common.h"
#include "rgw_req_context.h"
#include "rgw_sal.h"
#include "driver/rados/rgw_sal_rados.h"
#include "services/svc_zone.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::iceberg {

std::optional<std::string> MetadataJsonCache::get(const std::string& key) {
  std::lock_guard lk(mu_);
  auto it = index_.find(key);
  if (it == index_.end()) {
    return std::nullopt;
  }
  lru_.splice(lru_.begin(), lru_, it->second);
  return it->second->value;
}

void MetadataJsonCache::put(const std::string& key, std::string value) {
  if (max_bytes_ == 0) {
    return;
  }
  const size_t entry_bytes = key.size() + value.size();
  if (entry_bytes > max_bytes_) {
    return;
  }
  std::lock_guard lk(mu_);
  auto it = index_.find(key);
  if (it != index_.end()) {
    current_bytes_ -= (it->second->key.size() + it->second->value.size());
    it->second->value = std::move(value);
    current_bytes_ += entry_bytes;
    lru_.splice(lru_.begin(), lru_, it->second);
  } else {
    lru_.push_front(Entry{key, std::move(value)});
    index_[key] = lru_.begin();
    current_bytes_ += entry_bytes;
  }
  while (current_bytes_ > max_bytes_ && !lru_.empty()) {
    const auto& back = lru_.back();
    current_bytes_ -= (back.key.size() + back.value.size());
    index_.erase(back.key);
    lru_.pop_back();
  }
}

void MetadataJsonCache::erase(const std::string& key) {
  std::lock_guard lk(mu_);
  auto it = index_.find(key);
  if (it != index_.end()) {
    current_bytes_ -= (it->second->key.size() + it->second->value.size());
    lru_.erase(it->second);
    index_.erase(it);
  }
}

void MetadataJsonCache::clear() {
  std::lock_guard lk(mu_);
  lru_.clear();
  index_.clear();
  current_bytes_ = 0;
}

size_t MetadataJsonCache::current_bytes() const {
  std::lock_guard lk(mu_);
  return current_bytes_;
}

ManagedObjectStore::ManagedObjectStore(rgw::sal::Driver* driver,
                                       size_t cache_max_bytes)
    : driver_(driver), cache_(cache_max_bytes) {}

std::string ManagedObjectStore::cache_key(const std::string& tenant,
                                          const std::string& bucket,
                                          const std::string& key) {
  return fmt::format("{}/{}/{}", tenant, bucket, key);
}

int ManagedObjectStore::load_bucket_with_acl(
    const DoutPrefixProvider* dpp,
    const std::string& tenant,
    const std::string& bucket_name,
    std::unique_ptr<rgw::sal::Bucket>& bucket_out,
    optional_yield y) {
  if (!driver_) {
    return -EINVAL;
  }
  rgw_bucket b(tenant, bucket_name);
  int ret = driver_->load_bucket(dpp, b, &bucket_out, y);
  if (ret < 0) {
    return ret;
  }
  auto& acl = bucket_out->get_acl();
  const auto& attrs = bucket_out->get_attrs();
  if (auto it = attrs.find(RGW_ATTR_ACL); it != attrs.end()) {
    try {
      auto p = it->second.cbegin();
      acl.decode(p);
    } catch (const buffer::error&) {
      return -EIO;
    }
  } else {
    acl.create_default(bucket_out->get_info().owner, "");
  }
  return 0;
}

int ManagedObjectStore::ensure_backing_bucket(
    const DoutPrefixProvider* dpp,
    const std::string& tenant,
    const std::string& backing_bucket_name,
    const rgw_owner& owner,
    const std::string& owner_display_name,
    const std::string& table_bucket_arn,
    optional_yield y) {
  if (!driver_) {
    return -EINVAL;
  }
  std::unique_ptr<rgw::sal::Bucket> bucket;
  rgw_bucket b(tenant, backing_bucket_name);
  int ret = driver_->load_bucket(dpp, b, &bucket, y);
  if (ret == 0) {
    return 0; // already exists
  }
  if (ret != -ENOENT) {
    ldpp_dout(dpp, 4) << "iceberg: load_bucket failed for backing bucket '"
                      << backing_bucket_name << "': " << cpp_strerror(-ret) << dendl;
    return ret;
  }
  if (!bucket) {
    return -ENOMEM;
  }

  rgw::sal::Bucket::CreateParams params;
  params.owner = owner;
  if (auto* zone = driver_->get_zone()) {
    auto& zg = zone->get_zonegroup();
    params.zonegroup_id = zg.get_id();
    params.placement_rule.name = zg.get_default_placement_name();
  }
  if (driver_->get_name() == "rados") {
    auto* rados_store = static_cast<rgw::sal::RadosStore*>(driver_);
    const auto& zp = rados_store->svc()->zone->get_zone_params();
    params.zone_placement = rgw::find_zone_placement(dpp, zp, params.placement_rule);
    if (!params.zone_placement) {
      ldpp_dout(dpp, 2) << "iceberg: zone placement not found for rule '"
                        << params.placement_rule.name << "'" << dendl;
      return -EINVAL;
    }
  }
  params.policy.create_default(owner, owner_display_name);

  bufferlist acl_bl;
  params.policy.encode(acl_bl);
  params.attrs[RGW_ATTR_ACL] = std::move(acl_bl);

  bufferlist managed_bl;
  managed_bl.append(table_bucket_arn);
  params.attrs[RGW_ATTR_S3TABLES_MANAGED] = std::move(managed_bl);

  ret = bucket->create(dpp, params, y);
  if (ret == -EEXIST) {
    return 0;
  }
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "iceberg: failed to create backing bucket '"
                      << backing_bucket_name << "': " << cpp_strerror(-ret) << dendl;
  }
  return ret;
}

int ManagedObjectStore::delete_backing_bucket(
    const DoutPrefixProvider* dpp,
    const std::string& tenant,
    const std::string& backing_bucket_name,
    optional_yield y) {
  if (!driver_) {
    return -EINVAL;
  }
  std::unique_ptr<rgw::sal::Bucket> bucket;
  int ret = load_bucket_with_acl(dpp, tenant, backing_bucket_name, bucket, y);
  if (ret == -ENOENT) {
    return 0;
  }
  if (ret < 0) {
    return ret;
  }
  ret = bucket->remove(dpp, /*delete_children=*/true, y);
  if (ret == -ENOENT) {
    return 0;
  }
  return ret;
}

int ManagedObjectStore::read_metadata_json(
    const DoutPrefixProvider* dpp,
    const std::string& tenant,
    const std::string& bucket_name,
    const std::string& key,
    std::string& out_json,
    optional_yield y) {
  const std::string ck = cache_key(tenant, bucket_name, key);
  if (auto cached = cache_.get(ck)) {
    out_json = std::move(*cached);
    return 0;
  }

  std::unique_ptr<rgw::sal::Bucket> bucket;
  int ret = load_bucket_with_acl(dpp, tenant, bucket_name, bucket, y);
  if (ret < 0) {
    return ret;
  }

  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(rgw_obj_key(key));
  if (!obj) {
    return -ENOMEM;
  }

  ret = obj->load_obj_state(dpp, y);
  if (ret < 0) {
    return ret;
  }
  if (!obj->exists()) {
    return -ENOENT;
  }

  const uint64_t obj_size = obj->get_size();
  if (obj_size == 0) {
    out_json.clear();
    return 0;
  }
  if (obj_size > 256ULL * 1024 * 1024) {
    ldpp_dout(dpp, 2) << "iceberg: metadata file too large: " << obj_size << " bytes" << dendl;
    return -EFBIG;
  }

  std::unique_ptr<rgw::sal::Object::ReadOp> read_op = obj->get_read_op();
  ret = read_op->prepare(y, dpp);
  if (ret < 0) {
    return ret;
  }

  bufferlist bl;
  const int64_t end_ofs = static_cast<int64_t>(obj_size - 1);
  uint64_t cur_ofs = 0;
  while (cur_ofs <= static_cast<uint64_t>(end_ofs)) {
    bufferlist chunk;
    ret = read_op->read(cur_ofs, end_ofs, chunk, y, dpp);
    if (ret < 0) {
      return ret;
    }
    if (chunk.length() == 0) {
      ldpp_dout(dpp, 2) << "iceberg: short read on metadata object "
                        << bucket_name << "/" << key << " at " << cur_ofs
                        << "/" << obj_size << dendl;
      return -EIO;
    }
    cur_ofs += chunk.length();
    bl.claim_append(chunk);
  }
  if (bl.length() > obj_size) {
    bl.splice(obj_size, bl.length() - obj_size);
  }

  out_json = bl.to_str();
  cache_.put(ck, out_json);
  return 0;
}

int ManagedObjectStore::write_metadata_json_exclusive(
    const DoutPrefixProvider* dpp,
    const std::string& tenant,
    const std::string& bucket_name,
    const std::string& key,
    const std::string& json_content,
    optional_yield y) {
  std::unique_ptr<rgw::sal::Bucket> bucket;
  int ret = load_bucket_with_acl(dpp, tenant, bucket_name, bucket, y);
  if (ret < 0) {
    return ret;
  }

  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(rgw_obj_key(key));
  if (!obj) {
    return -ENOMEM;
  }
  if (bucket->versioning_enabled()) {
    obj->gen_rand_obj_instance_name();
  }

  const ACLOwner owner = bucket->get_acl().get_owner();
  const rgw_placement_rule& placement_rule = bucket->get_placement_rule();
  const std::string unique_tag = driver_->zone_unique_id(driver_->get_new_req_id());

  std::unique_ptr<rgw::sal::Writer> writer = driver_->get_atomic_writer(
      dpp, y, obj.get(), owner, &placement_rule, 0, unique_tag);
  if (!writer) {
    return -ENOMEM;
  }

  ret = writer->prepare(y);
  if (ret < 0) {
    return ret;
  }

  const size_t len = json_content.size();
  bufferlist data_bl;
  data_bl.append(json_content.data(), len);
  ret = writer->process(std::move(data_bl), 0);
  if (ret < 0) {
    return ret;
  }
  ret = writer->process(bufferlist(), len);
  if (ret < 0) {
    return ret;
  }

  unsigned char md5_digest[CEPH_CRYPTO_MD5_DIGESTSIZE];
  ceph::crypto::MD5 md5_hash;
  md5_hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  md5_hash.Update(reinterpret_cast<const unsigned char*>(json_content.data()), len);
  md5_hash.Final(md5_digest);

  std::string etag;
  etag.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
  buf_to_hex(md5_digest, std::back_inserter(etag));

  rgw::sal::Attrs attrs;
  {
    bufferlist etag_bl;
    etag_bl.append(etag);
    attrs[RGW_ATTR_ETAG] = std::move(etag_bl);
  }
  {
    bufferlist ct_bl;
    ct_bl.append("application/json");
    attrs[RGW_ATTR_CONTENT_TYPE] = std::move(ct_bl);
  }
  {
    RGWAccessControlPolicy obj_acl;
    obj_acl.create_default(owner.id, owner.display_name);
    bufferlist acl_bl;
    obj_acl.encode(acl_bl);
    attrs[RGW_ATTR_ACL] = std::move(acl_bl);
  }

  ceph::real_time mtime = ceph::real_clock::now();
  req_context rctx{dpp, y, nullptr};
  bool was_canceled = false;

  ret = writer->complete(
      len,
      etag,
      &mtime,
      mtime,
      attrs,
      std::nullopt,
      ceph::real_time(),
      nullptr,      /* if_match */
      "*",          /* if_nomatch: exclusive create */
      nullptr,      /* user_data */
      nullptr,      /* zones_trace */
      &was_canceled,
      rctx,
      rgw::sal::FLAG_LOG_OP);

  if (ret == -ERR_PRECONDITION_FAILED || was_canceled) {
    return -EEXIST;
  }
  if (ret == 0) {
    cache_.put(cache_key(tenant, bucket_name, key), json_content);
  }
  return ret;
}

int ManagedObjectStore::delete_metadata_file(
    const DoutPrefixProvider* dpp,
    const std::string& tenant,
    const std::string& bucket_name,
    const std::string& key,
    optional_yield y) {
  cache_.erase(cache_key(tenant, bucket_name, key));

  std::unique_ptr<rgw::sal::Bucket> bucket;
  int ret = load_bucket_with_acl(dpp, tenant, bucket_name, bucket, y);
  if (ret == -ENOENT) {
    return 0;
  }
  if (ret < 0) {
    return ret;
  }

  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(rgw_obj_key(key));
  if (!obj) {
    return -ENOMEM;
  }
  std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = obj->get_delete_op();
  ret = del_op->delete_obj(dpp, y, rgw::sal::FLAG_LOG_OP);
  if (ret == -ENOENT) {
    return 0;
  }
  return ret;
}

ManagedObjectStore::StreamingWriter::~StreamingWriter() {
  if (!completed_ && !aborted_) {
    abort();
  }
}

int ManagedObjectStore::StreamingWriter::write(const char* data, size_t len) {
  if (!writer_ || completed_ || aborted_) {
    return -EINVAL;
  }
  if (len == 0) {
    return 0;
  }
  bufferlist chunk;
  chunk.append(data, len);
  int ret = writer_->process(std::move(chunk), total_written_);
  if (ret < 0) {
    return ret;
  }
  md5_.Update(reinterpret_cast<const unsigned char*>(data), len);
  total_written_ += len;
  return 0;
}

int ManagedObjectStore::StreamingWriter::complete(
    const DoutPrefixProvider* dpp, optional_yield y) {
  if (!writer_ || completed_ || aborted_) {
    return -EINVAL;
  }
  int ret = writer_->process(bufferlist(), total_written_);
  if (ret < 0) {
    return ret;
  }

  unsigned char md5_digest[CEPH_CRYPTO_MD5_DIGESTSIZE];
  md5_.Final(md5_digest);
  std::string etag;
  etag.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
  buf_to_hex(md5_digest, std::back_inserter(etag));

  rgw::sal::Attrs attrs;
  {
    bufferlist etag_bl;
    etag_bl.append(etag);
    attrs[RGW_ATTR_ETAG] = std::move(etag_bl);
  }
  {
    bufferlist ct_bl;
    ct_bl.append(content_type_.empty() ? "application/octet-stream" : content_type_);
    attrs[RGW_ATTR_CONTENT_TYPE] = std::move(ct_bl);
  }
  {
    RGWAccessControlPolicy obj_acl;
    const auto owner = bucket_->get_acl().get_owner();
    obj_acl.create_default(owner.id, owner.display_name);
    bufferlist acl_bl;
    obj_acl.encode(acl_bl);
    attrs[RGW_ATTR_ACL] = std::move(acl_bl);
  }

  ceph::real_time mtime = ceph::real_clock::now();
  req_context rctx{dpp, y, nullptr};
  bool was_canceled = false;

  ret = writer_->complete(
      total_written_,
      etag,
      &mtime,
      mtime,
      attrs,
      std::nullopt,
      ceph::real_time(),
      nullptr,
      "*",
      nullptr,
      nullptr,
      &was_canceled,
      rctx,
      rgw::sal::FLAG_LOG_OP);
  completed_ = true;
  if (ret == -ERR_PRECONDITION_FAILED || was_canceled) {
    return -EEXIST;
  }
  return ret;
}

void ManagedObjectStore::StreamingWriter::abort() {
  aborted_ = true;
  writer_.reset();
  obj_.reset();
  bucket_.reset();
}

int ManagedObjectStore::open_streaming_writer(
    const DoutPrefixProvider* dpp,
    const std::string& tenant,
    const std::string& bucket_name,
    const std::string& key,
    const std::string& content_type,
    optional_yield y,
    std::unique_ptr<StreamingWriter>& out_writer) {
  auto sw = std::make_unique<StreamingWriter>();
  int ret = load_bucket_with_acl(dpp, tenant, bucket_name, sw->bucket_, y);
  if (ret < 0) {
    return ret;
  }
  sw->obj_ = sw->bucket_->get_object(rgw_obj_key(key));
  if (!sw->obj_) {
    return -ENOMEM;
  }
  if (sw->bucket_->versioning_enabled()) {
    sw->obj_->gen_rand_obj_instance_name();
  }
  const ACLOwner owner = sw->bucket_->get_acl().get_owner();
  const rgw_placement_rule& placement_rule = sw->bucket_->get_placement_rule();
  const std::string unique_tag = driver_->zone_unique_id(driver_->get_new_req_id());

  sw->writer_ = driver_->get_atomic_writer(
      dpp, y, sw->obj_.get(), owner, &placement_rule, 0, unique_tag);
  if (!sw->writer_) {
    return -ENOMEM;
  }
  ret = sw->writer_->prepare(y);
  if (ret < 0) {
    return ret;
  }
  sw->md5_.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  sw->content_type_ = content_type;
  out_writer = std::move(sw);
  return 0;
}

int ManagedObjectStore::write_bytes_exclusive(
    const DoutPrefixProvider* dpp,
    const std::string& tenant,
    const std::string& bucket_name,
    const std::string& key,
    const std::string& content_type,
    const char* data,
    size_t len,
    optional_yield y) {
  std::unique_ptr<StreamingWriter> sw;
  int ret = open_streaming_writer(dpp, tenant, bucket_name, key, content_type, y, sw);
  if (ret < 0) {
    return ret;
  }
  if (len > 0) {
    ret = sw->write(data, len);
    if (ret < 0) {
      sw->abort();
      return ret;
    }
  }
  return sw->complete(dpp, y);
}

int ManagedObjectStore::stat_object(
    const DoutPrefixProvider* dpp,
    const std::string& tenant,
    const std::string& bucket_name,
    const std::string& key,
    uint64_t& out_size,
    optional_yield y) {
  std::unique_ptr<rgw::sal::Bucket> bucket;
  int ret = load_bucket_with_acl(dpp, tenant, bucket_name, bucket, y);
  if (ret < 0) {
    return ret;
  }
  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(rgw_obj_key(key));
  if (!obj) {
    return -ENOMEM;
  }
  ret = obj->load_obj_state(dpp, y);
  if (ret < 0) {
    return ret;
  }
  if (!obj->exists()) {
    return -ENOENT;
  }
  out_size = obj->get_size();
  return 0;
}

int ManagedObjectStore::read_object_range(
    const DoutPrefixProvider* dpp,
    const std::string& tenant,
    const std::string& bucket_name,
    const std::string& key,
    uint64_t offset,
    uint64_t length,
    std::string& out_bytes,
    optional_yield y) {
  out_bytes.clear();
  if (length == 0) {
    return 0;
  }
  std::unique_ptr<rgw::sal::Bucket> bucket;
  int ret = load_bucket_with_acl(dpp, tenant, bucket_name, bucket, y);
  if (ret < 0) {
    return ret;
  }
  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(rgw_obj_key(key));
  if (!obj) {
    return -ENOMEM;
  }
  ret = obj->load_obj_state(dpp, y);
  if (ret < 0) {
    return ret;
  }
  if (!obj->exists()) {
    return -ENOENT;
  }
  const uint64_t obj_size = obj->get_size();
  if (offset >= obj_size) {
    return 0;
  }
  const uint64_t clamped_len = std::min<uint64_t>(length, obj_size - offset);
  const int64_t end_ofs = static_cast<int64_t>(offset + clamped_len - 1);

  std::unique_ptr<rgw::sal::Object::ReadOp> read_op = obj->get_read_op();
  ret = read_op->prepare(y, dpp);
  if (ret < 0) {
    return ret;
  }

  out_bytes.reserve(clamped_len);
  uint64_t cur_ofs = offset;
  while (cur_ofs <= static_cast<uint64_t>(end_ofs)) {
    bufferlist chunk;
    ret = read_op->read(cur_ofs, end_ofs, chunk, y, dpp);
    if (ret < 0) {
      return ret;
    }
    if (chunk.length() == 0) {
      return -EIO;
    }
    const uint64_t remaining = static_cast<uint64_t>(end_ofs) - cur_ofs + 1;
    const size_t take = static_cast<size_t>(std::min<uint64_t>(chunk.length(), remaining));
    out_bytes.append(chunk.c_str(), take);
    cur_ofs += take;
  }
  return 0;
}

} // namespace rgw::iceberg
