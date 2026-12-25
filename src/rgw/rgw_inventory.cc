// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_inventory.h"

#include <chrono>
#include <functional>
#include <sstream>
#include <tuple>
#include <variant>

#include <boost/algorithm/string/predicate.hpp>
#include <openssl/evp.h>

#ifdef _ARROW_EXIST
#include <arrow/util/io_util.h>
#include "rgw_inventory_parquet.h"
#include "rgw_output_stream.h"
#endif

#include "common/JSONFormatter.h"
#include "common/ceph_crypto.h"
#include "common/iso_8601.h"
#include "include/ceph_hash.h"
#include "include/uuid.h"
#include "rgw_acl.h"
#include "rgw_acl_s3.h"
#include "rgw_arn.h"
#include "rgw_auth.h"
#include "rgw_b64.h"
#include "rgw_bucket.h"
#include "rgw_bucket_encryption.h"
#include "rgw_cksum.h"
#include "rgw_common.h"
#include "rgw_crypt.h"
#include "rgw_hex.h"
#include "rgw_iam_policy.h"
#include "rgw_inventory_csv.h"
#include "rgw_inventory_manifest.h"
#include "rgw_lc.h"
#include "rgw_object_lock.h"
#include "rgw_req_context.h"
#include "rgw_sal.h"
#include "rgw_tag.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::inventory {

static constexpr int kListChunk = 1000;
static constexpr int64_t kWriteChunkSize = 4 << 20;

// see verify_destination_policy() in rgw_inventory.h
static const std::string service_principal = "s3.amazonaws.com";

static int64_t epoch_millis(ceph::real_time t)
{
  return std::chrono::duration_cast<std::chrono::milliseconds>(
      t.time_since_epoch()).count();
}

#ifdef _ARROW_EXIST
// RGWOutputStream reports SAL errors as IOErrors carrying the errno.
static int status_to_errno(const arrow::Status& s)
{
  const int e = arrow::internal::ErrnoFromStatus(s);
  return e > 0 ? -e : -EIO;
}
#endif

// the source bucket's path segment in the destination: "tenant:bucket" for a
// bucket in a non-default tenant, so that same-named buckets of different
// tenants don't share a folder
static std::string report_source(const rgw_bucket& b)
{
  return b.tenant.empty() ? b.name : b.tenant + ":" + b.name;
}

static std::string config_prefix(const Configuration& cfg,
                                 const rgw_bucket& source)
{
  return inventory_config_prefix(cfg.destination.s3.prefix,
                                 report_source(source), cfg.id);
}

// full-control ACL for the destination bucket owner, plus content type
static rgw::sal::Attrs object_attrs(rgw::sal::Bucket* dest,
                                    const std::string& content_type)
{
  rgw::sal::Attrs attrs;
  {
    RGWAccessControlPolicy policy;
    policy.create_default(dest->get_owner(), "");
    bufferlist bl;
    policy.encode(bl);
    attrs[RGW_ATTR_ACL] = std::move(bl);
  }
  {
    bufferlist bl;
    bl.append(content_type);
    attrs[RGW_ATTR_CONTENT_TYPE] = std::move(bl);
  }
  return attrs;
}

static InventoryEntry entry_from_listing(const std::string& bucket_name,
                                         const rgw_bucket_dir_entry& e,
                                         const FieldSelection& sel)
{
  InventoryEntry ie;
  ie.bucket = bucket_name;
  ie.key = e.key.name;
  if (sel.version_id) {
    ie.version_id = e.key.instance.empty() ? "null" : e.key.instance;
  }
  if (sel.is_latest) {
    ie.is_latest = e.is_current();
  }
  if (sel.is_delete_marker) {
    ie.is_delete_marker = e.is_delete_marker();
  }
  if (sel.last_modified) {
    ie.last_modified_ms = epoch_millis(e.meta.mtime);
  }
  if (sel.object_owner && !e.meta.owner.empty()) {
    ie.object_owner = e.meta.owner;
  }
  if (e.is_delete_marker()) {
    return ie;  // delete markers carry no size/etag/storage class/xattrs
  }
  if (sel.size) {
    ie.size = static_cast<int64_t>(e.meta.accounted_size);
  }
  if (sel.etag) {
    ie.etag = e.meta.etag;
  }
  if (sel.storage_class) {
    ie.storage_class = e.meta.storage_class.empty()
                           ? std::string("STANDARD")
                           : e.meta.storage_class;
  }
  if (sel.is_multipart_uploaded) {
    // multipart ETags carry a "-<parts>" suffix
    ie.is_multipart_uploaded = e.meta.etag.find('-') != std::string::npos;
  }
  return ie;
}

std::string format_acl_json(const RGWAccessControlPolicy& acl)
{
  ceph::JSONFormatter f(false);
  f.open_object_section("");
  f.dump_string("version", "2022-11-10");
  f.dump_string("status", "AVAILABLE");
  f.open_array_section("grants");
  for (const auto& [_, grant] : acl.get_acl().get_grant_map()) {
    const uint32_t flags = grant.get_permission().get_permissions();
    std::vector<const char*> perms;
    if ((flags & RGW_PERM_FULL_CONTROL) == RGW_PERM_FULL_CONTROL) {
      perms.push_back("FULL_CONTROL");
    } else {
      if (flags & RGW_PERM_READ) perms.push_back("READ");
      if (flags & RGW_PERM_WRITE) perms.push_back("WRITE");
      if (flags & RGW_PERM_READ_ACP) perms.push_back("READ_ACP");
      if (flags & RGW_PERM_WRITE_ACP) perms.push_back("WRITE_ACP");
    }
    for (const char* perm : perms) {
      if (const auto* user = grant.get_user(); user) {
        f.open_object_section("");
        f.dump_string("canonicalId", to_string(user->id));
        f.dump_string("type", "CanonicalUser");
        f.dump_string("permission", perm);
        f.close_section();
      } else if (const auto* group = grant.get_group(); group) {
        std::string uri;
        if (rgw::s3::acl_group_to_uri(group->type, uri)) {
          f.open_object_section("");
          f.dump_string("uri", uri);
          f.dump_string("type", "Group");
          f.dump_string("permission", perm);
          f.close_section();
        }
      } else if (const auto* email = grant.get_email(); email) {
        f.open_object_section("");
        f.dump_string("emailAddress", email->address);
        f.dump_string("type", "AmazonCustomerByEmail");
        f.dump_string("permission", perm);
        f.close_section();
      }
    }
  }
  f.close_section();
  f.close_section();
  std::ostringstream oss;
  f.flush(oss);
  return oss.str();
}

std::string encryption_status_from_crypt_mode(std::string_view mode)
{
  if (mode.empty()) {
    return "NOT-SSE";
  }
  if (mode == "SSE-KMS" || mode == "SSE-KMS-GCM") {
    return "SSE-KMS";
  }
  if (mode == "SSE-C-AES256" || mode == "SSE-C-AES256-GCM") {
    return "SSE-C";
  }
  if (mode == "AES256" || mode == "AES256-GCM" ||
      mode == "RGW-AUTO" || mode == "RGW-AUTO-GCM") {
    return "SSE-S3";
  }
  return "NOT-SSE";
}

void populate_entry_from_attrs(const DoutPrefixProvider* dpp,
                               const rgw::sal::Attrs& attrs,
                               const FieldSelection& sel,
                               bool source_bucket_key_enabled,
                               InventoryEntry& entry,
                               RGWObjTags* out_tags)
{
  if (sel.replication_status) {
    if (auto it = attrs.find(RGW_ATTR_OBJ_REPLICATION_STATUS);
        it != attrs.end()) {
      auto val = it->second.to_str();
      if (!val.empty()) {
        entry.replication_status = std::move(val);
      }
    }
  }

  if (sel.encryption_status || sel.bucket_key_status) {
    const std::string mode = get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE);
    const std::string status = encryption_status_from_crypt_mode(mode);
    if (sel.encryption_status) {
      entry.encryption_status = status;
    }
    if (sel.bucket_key_status && status == "SSE-KMS") {
      entry.bucket_key_status =
          source_bucket_key_enabled ? "ENABLED" : "DISABLED";
    }
  }

  if (sel.object_lock_retain_until_date || sel.object_lock_mode) {
    if (auto it = attrs.find(RGW_ATTR_OBJECT_RETENTION); it != attrs.end()) {
      try {
        RGWObjectRetention retention;
        auto bl_it = it->second.cbegin();
        retention.decode(bl_it);
        if (sel.object_lock_mode && !retention.get_mode().empty()) {
          entry.object_lock_mode = retention.get_mode();
        }
        if (sel.object_lock_retain_until_date &&
            !ceph::real_clock::is_zero(retention.get_retain_until_date())) {
          entry.object_lock_retain_until_date_ms =
              epoch_millis(retention.get_retain_until_date());
        }
      } catch (const ceph::buffer::error&) {
        if (dpp) {
          ldpp_dout(dpp, 5) << "WARNING: inventory: failed to decode "
                            << RGW_ATTR_OBJECT_RETENTION << dendl;
        }
      }
    }
  }

  if (sel.object_lock_legal_hold_status) {
    if (auto it = attrs.find(RGW_ATTR_OBJECT_LEGAL_HOLD); it != attrs.end()) {
      try {
        RGWObjectLegalHold lh;
        auto bl_it = it->second.cbegin();
        lh.decode(bl_it);
        if (!lh.get_status().empty()) {
          entry.object_lock_legal_hold_status = lh.get_status();
        }
      } catch (const ceph::buffer::error&) {
        if (dpp) {
          ldpp_dout(dpp, 5) << "WARNING: inventory: failed to decode "
                            << RGW_ATTR_OBJECT_LEGAL_HOLD << dendl;
        }
      }
    }
  }

  if (sel.checksum_algorithm) {
    if (auto it = attrs.find(RGW_ATTR_CKSUM); it != attrs.end()) {
      try {
        rgw::cksum::Cksum cksum;
        auto bl_it = it->second.cbegin();
        decode(cksum, bl_it);
        if (cksum.type != rgw::cksum::Type::none &&
            static_cast<uint16_t>(cksum.type) <
                static_cast<uint16_t>(rgw::cksum::Type::COUNT)) {
          entry.checksum_algorithm = cksum.uc_type_string();
        }
      } catch (const ceph::buffer::error&) {
        if (dpp) {
          ldpp_dout(dpp, 5) << "WARNING: inventory: failed to decode "
                            << RGW_ATTR_CKSUM << dendl;
        }
      }
    }
  }

  if (sel.object_access_control_list ||
      (sel.object_owner && !entry.object_owner)) {
    if (auto it = attrs.find(RGW_ATTR_ACL); it != attrs.end()) {
      try {
        RGWAccessControlPolicy acl;
        auto bl_it = it->second.cbegin();
        acl.decode(bl_it);
        if (sel.object_owner && !entry.object_owner) {
          auto owner = to_string(acl.get_owner().id);
          if (!owner.empty()) {
            entry.object_owner = std::move(owner);
          }
        }
        if (sel.object_access_control_list) {
          entry.object_access_control_list =
              rgw::to_base64(format_acl_json(acl));
        }
      } catch (const ceph::buffer::error&) {
        if (dpp) {
          ldpp_dout(dpp, 5) << "WARNING: inventory: failed to decode "
                            << RGW_ATTR_ACL << dendl;
        }
      }
    }
  }

  if (out_tags) {
    out_tags->clear();
    if (auto it = attrs.find(RGW_ATTR_TAGS); it != attrs.end()) {
      try {
        auto bl_it = it->second.cbegin();
        out_tags->decode(bl_it);
      } catch (const ceph::buffer::error&) {
        if (dpp) {
          ldpp_dout(dpp, 5) << "WARNING: inventory: failed to decode "
                            << RGW_ATTR_TAGS << dendl;
        }
      }
    }
  }
}

bool lc_expiration_uses_tags(const RGWLifecycleConfiguration& lc)
{
  for (const auto& [_, rule] : lc.get_rule_map()) {
    if (!rule.is_enabled()) {
      continue;
    }
    const auto& exp = rule.get_expiration();
    if ((exp.has_days() || exp.has_date()) && rule.get_filter().has_tags()) {
      return true;
    }
  }
  return false;
}

std::optional<int64_t> compute_lifecycle_expiration_ms(
    const RGWLifecycleConfiguration& lc,
    std::string_view key,
    bool is_latest,
    bool is_delete_marker,
    uint64_t accounted_size,
    ceph::real_time mtime,
    const RGWObjTags* obj_tags)
{
  if (!is_latest || is_delete_marker) {
    return std::nullopt;
  }

  constexpr int64_t kSecsPerDay = 24 * 60 * 60;
  std::optional<ceph::real_time> earliest;

  for (const auto& [_, rule] : lc.get_rule_map()) {
    if (!rule.is_enabled()) {
      continue;
    }
    const auto& exp = rule.get_expiration();
    if (!exp.has_date() && !exp.has_days()) {
      continue;
    }

    const auto& filter = rule.get_filter();
    const std::string& prefix =
        filter.has_prefix() ? filter.get_prefix() : rule.get_prefix();
    if (!prefix.empty() && !boost::starts_with(key, prefix)) {
      continue;
    }

    if (filter.has_size_gt() && accounted_size <= filter.get_size_gt()) {
      continue;
    }
    if (filter.has_size_lt() && accounted_size >= filter.get_size_lt()) {
      continue;
    }

    if (filter.has_tags()) {
      if (!obj_tags) {
        continue;
      }
      const auto& obj_tag_map = obj_tags->get_tags();
      bool all_match = true;
      for (const auto& [tk, tv] : filter.get_tags().get_tags()) {
        auto it = obj_tag_map.find(tk);
        if (it == obj_tag_map.end() || it->second != tv) {
          all_match = false;
          break;
        }
      }
      if (!all_match) {
        continue;
      }
    }

    std::optional<ceph::real_time> rule_exp;
    if (exp.has_date()) {
      rule_exp = ceph::from_iso_8601(exp.get_date());
    } else if (exp.has_days()) {
      const int64_t mt = static_cast<int64_t>(ceph::real_clock::to_time_t(mtime));
      int64_t rem = mt % kSecsPerDay;
      if (rem < 0) {
        rem += kSecsPerDay;
      }
      const int64_t day_floor = mt - rem;
      const int64_t exp_t =
          day_floor + (static_cast<int64_t>(exp.get_days()) + 1) * kSecsPerDay;
      rule_exp = ceph::real_clock::from_time_t(static_cast<time_t>(exp_t));
    }

    if (rule_exp && (!earliest || *rule_exp < *earliest)) {
      earliest = rule_exp;
    }
  }

  if (!earliest) {
    return std::nullopt;
  }
  return epoch_millis(*earliest);
}

Encryption resolve_report_encryption(const Configuration& cfg,
                                     const rgw::sal::Attrs& dest_attrs,
                                     const DoutPrefixProvider* dpp)
{
  if (cfg.destination.s3.encryption.enabled()) {
    return cfg.destination.s3.encryption;
  }

  Encryption eff;
  auto it = dest_attrs.find(RGW_ATTR_BUCKET_ENCRYPTION_POLICY);
  if (it == dest_attrs.end()) {
    return eff;
  }
  try {
    RGWBucketEncryptionConfig bconf;
    auto bl_it = it->second.cbegin();
    bconf.decode(bl_it);
    if (!bconf.has_rule()) {
      return eff;
    }
    if (bconf.sse_algorithm() == "AES256") {
      eff.type = EncryptionType::SSES3;
    } else if (bconf.sse_algorithm() == "aws:kms" &&
               !bconf.kms_master_key_id().empty()) {
      eff.type = EncryptionType::SSEKMS;
      eff.kms_key_id = bconf.kms_master_key_id();
    } else if (!bconf.sse_algorithm().empty() && dpp) {
      ldpp_dout(dpp, 1) << "WARNING: inventory: destination bucket default "
                        << "encryption '" << bconf.sse_algorithm()
                        << "' cannot be applied (missing KMS key ID or "
                        << "unsupported algorithm); delivering unencrypted"
                        << dendl;
    }
  } catch (const ceph::buffer::error&) {
    if (dpp) {
      ldpp_dout(dpp, 1) << "WARNING: inventory: failed to decode destination "
                        << "bucket default encryption policy" << dendl;
    }
  }
  return eff;
}

namespace {

// Lightweight Arrow-free atomic SAL object writer with optional BlockCrypt
// encryption and plaintext MD5 tracking. Used for CSV reports, manifest.json,
// and manifest.checksum (so CSV inventory works even without Arrow).
class SalObjectWriter {
public:
  SalObjectWriter(const DoutPrefixProvider* dpp, optional_yield y,
                  rgw::sal::Driver* driver, rgw::sal::Bucket* bucket,
                  const rgw_obj_key& key, rgw::sal::Attrs attrs,
                  std::string unique_tag, std::unique_ptr<BlockCrypt> crypt)
    : dpp_(dpp), y_(y), driver_(driver), bucket_(bucket), key_(key),
      attrs_(std::move(attrs)), unique_tag_(std::move(unique_tag)),
      crypt_(std::move(crypt))
  {
    hash_.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  }

  int open()
  {
    obj_ = bucket_->get_object(key_);
    if (!obj_) {
      return -EIO;
    }
    const ACLOwner owner = bucket_->get_acl().get_owner();
    const rgw_placement_rule& placement = bucket_->get_placement_rule();
    writer_ = driver_->get_atomic_writer(dpp_, y_, obj_.get(), owner,
                                         &placement, /*olh_epoch=*/0,
                                         unique_tag_);
    if (!writer_) {
      return -EIO;
    }
    int r = writer_->prepare(y_);
    if (r < 0) {
      writer_.reset();
      return r;
    }
    if (crypt_) {
      encrypt_ = std::make_unique<RGWPutObj_BlockEncrypt>(
          dpp_, dpp_->get_cct(), writer_.get(), std::move(crypt_), y_);
      processor_ = encrypt_.get();
    } else {
      processor_ = writer_.get();
    }
    return 0;
  }

  int write(const void* data, size_t nbytes)
  {
    if (failed_) {
      return -EIO;
    }
    if (closed_ || !processor_) {
      return -EINVAL;
    }
    if (nbytes == 0) {
      return 0;
    }
    const char* p = static_cast<const char*>(data);
    hash_.Update(reinterpret_cast<const unsigned char*>(p), nbytes);
    pending_.append(p, nbytes);
    pos_ += static_cast<int64_t>(nbytes);
    if (static_cast<int64_t>(pending_.length()) >= kWriteChunkSize) {
      return flush_pending(/*final=*/false);
    }
    return 0;
  }

  int close()
  {
    if (failed_) {
      closed_ = true;
      return -EIO;
    }
    if (closed_) {
      return 0;
    }
    closed_ = true;
    int r = flush_pending(/*final=*/true);
    if (r < 0) {
      return r;
    }

    unsigned char digest[CEPH_CRYPTO_MD5_DIGESTSIZE];
    hash_.Final(digest);
    std::string etag;
    buf_to_hex(digest, std::back_inserter(etag));

    ceph::bufferlist etag_bl;
    etag_bl.append(etag);
    attrs_[RGW_ATTR_ETAG] = std::move(etag_bl);

    if (is_aead_mode(get_str_attribute(attrs_, RGW_ATTR_CRYPT_MODE))) {
      set_attr(attrs_, RGW_ATTR_CRYPT_ORIGINAL_SIZE, std::to_string(pos_));
    }

    ceph::real_time mtime;
    const req_context rctx{dpp_, y_, nullptr};
    r = writer_->complete(pos_, etag, &mtime, ceph::real_time(), attrs_,
                          std::nullopt, ceph::real_time(),
                          /*if_match=*/nullptr, /*if_nomatch=*/nullptr,
                          /*user_data=*/nullptr, /*zones_trace=*/nullptr,
                          /*canceled=*/nullptr, rctx, rgw::sal::FLAG_LOG_OP);
    if (r < 0) {
      failed_ = true;
      return r;
    }
    etag_ = std::move(etag);
    return 0;
  }

  int64_t size() const { return pos_; }
  const std::string& etag() const { return etag_; }

private:
  int flush_pending(bool final)
  {
    if (failed_) {
      return -EIO;
    }
    if (pending_.length() > 0) {
      const int64_t len = pending_.length();
      int r = processor_->process(std::move(pending_), flushed_);
      pending_.clear();
      if (r < 0) {
        failed_ = true;
        return r;
      }
      flushed_ += len;
    }
    if (final) {
      int r = processor_->process(ceph::bufferlist(), flushed_);
      if (r < 0) {
        failed_ = true;
        return r;
      }
    }
    return 0;
  }

  const DoutPrefixProvider* const dpp_;
  const optional_yield y_;
  rgw::sal::Driver* const driver_;
  rgw::sal::Bucket* const bucket_;
  rgw_obj_key key_;
  rgw::sal::Attrs attrs_;
  std::string unique_tag_;
  std::unique_ptr<rgw::sal::Object> obj_;
  std::unique_ptr<rgw::sal::Writer> writer_;
  std::unique_ptr<BlockCrypt> crypt_;
  std::unique_ptr<RGWPutObj_BlockEncrypt> encrypt_;
  rgw::sal::DataProcessor* processor_ = nullptr;
  ceph::crypto::MD5 hash_;
  std::string etag_;
  ceph::bufferlist pending_;
  int64_t flushed_ = 0;
  int64_t pos_ = 0;
  bool closed_ = false;
  bool failed_ = false;
};

// Produces one report for one configuration of a source bucket: the
// data file (.parquet or .csv.gz), then manifest.checksum, then
// manifest.json. The manifest is written last, so its presence means
// the day's report is complete.
class ReportRun {
public:
  ReportRun(const DoutPrefixProvider* dpp, optional_yield y,
            rgw::sal::Driver* driver, rgw::sal::Bucket* source,
            const Configuration& cfg, ceph::real_time now);

  int run();

private:
  int manifest_exists(const std::string& key);
  int prepare_object_write(const std::string& key,
                           const std::string& content_type,
                           rgw::sal::Attrs* attrs,
                           std::unique_ptr<BlockCrypt>* crypt);
  int write_object(const std::string& key, const std::string& data,
                   const std::string& content_type);
  int for_each_entry(const FieldSelection& sel,
                     const std::function<int(const InventoryEntry&)>& emit);
  int write_data(const FieldSelection& sel, const std::string& data_key,
                 uint64_t* out_size, std::string* out_etag);

  const DoutPrefixProvider* dpp;
  optional_yield y;
  rgw::sal::Driver* driver;
  rgw::sal::Bucket* source;
  const Configuration& cfg;
  const ceph::real_time now;
  std::unique_ptr<rgw::sal::Bucket> dest;
  Encryption report_encryption;
  std::string tag;  // unique per run, for the atomic writes
};

} // anonymous namespace

ReportRun::ReportRun(const DoutPrefixProvider* dpp, optional_yield y,
                     rgw::sal::Driver* driver, rgw::sal::Bucket* source,
                     const Configuration& cfg, ceph::real_time now)
  : dpp(dpp), y(y), driver(driver), source(source), cfg(cfg), now(now)
{
  uuid_d run_id;
  run_id.generate_random();
  tag = run_id.to_string();
}

// 0 = exists, -ENOENT = missing, other = error
int ReportRun::manifest_exists(const std::string& key)
{
  std::unique_ptr<rgw::sal::Object> obj = dest->get_object(rgw_obj_key(key));
  std::unique_ptr<rgw::sal::Object::ReadOp> rop = obj->get_read_op();
  int r = rop->prepare(y, dpp);
  return r < 0 ? r : 0;
}

int ReportRun::prepare_object_write(const std::string& key,
                                    const std::string& content_type,
                                    rgw::sal::Attrs* attrs,
                                    std::unique_ptr<BlockCrypt>* crypt)
{
  *attrs = object_attrs(dest.get(), content_type);
  *crypt = nullptr;
  if (!report_encryption.enabled()) {
    return 0;
  }
  const std::string_view algo =
      (report_encryption.type == EncryptionType::SSEKMS) ? "aws:kms" : "AES256";
  int r = rgw_prepare_encrypt_object(dpp, dpp->get_cct(), dest.get(), key,
                                     algo, report_encryption.kms_key_id, y,
                                     *attrs, crypt);
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: inventory: failed to prepare encryption for "
                      << dest->get_name() << "/" << key << ": " << r << dendl;
  }
  return r;
}

int ReportRun::write_object(const std::string& key, const std::string& data,
                            const std::string& content_type)
{
  rgw::sal::Attrs attrs;
  std::unique_ptr<BlockCrypt> crypt;
  int r = prepare_object_write(key, content_type, &attrs, &crypt);
  if (r < 0) {
    return r;
  }
  SalObjectWriter writer(dpp, y, driver, dest.get(), rgw_obj_key(key),
                         std::move(attrs), tag, std::move(crypt));
  r = writer.open();
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: inventory: cannot open " << dest->get_name()
                      << "/" << key << " for writing: " << r << dendl;
    return r;
  }
  r = writer.write(data.data(), data.size());
  if (r == 0) {
    r = writer.close();
  }
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: inventory: writing " << dest->get_name()
                      << "/" << key << " failed: " << r << dendl;
  }
  return r;
}

int ReportRun::for_each_entry(
    const FieldSelection& sel,
    const std::function<int(const InventoryEntry&)>& emit)
{
  // Decode source bucket encryption config once (for BucketKeyStatus)
  bool source_bucket_key_enabled = false;
  if (sel.bucket_key_status) {
    const auto& sattrs = source->get_attrs();
    if (auto it = sattrs.find(RGW_ATTR_BUCKET_ENCRYPTION_POLICY);
        it != sattrs.end()) {
      try {
        RGWBucketEncryptionConfig bconf;
        auto bl_it = it->second.cbegin();
        bconf.decode(bl_it);
        source_bucket_key_enabled = bconf.has_rule() && bconf.bucket_key_enabled();
      } catch (const ceph::buffer::error&) {
        ldpp_dout(dpp, 5) << "WARNING: inventory: cannot decode bucket "
                          << "encryption config on " << source->get_key()
                          << dendl;
      }
    }
  }

  // Decode source bucket lifecycle config once (for LifecycleExpirationDate)
  std::unique_ptr<RGWLifecycleConfiguration> lc_config;
  bool lc_has_tag_rules = false;
  if (sel.lifecycle_expiration_date) {
    const auto& sattrs = source->get_attrs();
    if (auto it = sattrs.find(RGW_ATTR_LC); it != sattrs.end()) {
      try {
        auto lc = std::make_unique<RGWLifecycleConfiguration>(dpp->get_cct());
        auto bl_it = it->second.cbegin();
        lc->decode(bl_it);
        lc_has_tag_rules = lc_expiration_uses_tags(*lc);
        lc_config = std::move(lc);
      } catch (const ceph::buffer::error&) {
        ldpp_dout(dpp, 5) << "WARNING: inventory: cannot decode lifecycle "
                          << "config on " << source->get_key() << dendl;
      }
    }
  }

  const bool stat_objs = sel.needs_object_stat(lc_has_tag_rules);

  rgw::sal::Bucket::ListParams params;
  params.list_versions = (cfg.included_object_versions == ObjectVersions::All);
  params.allow_unordered = false;  // inventory output is key-ordered
  if (!cfg.filter.prefix.empty()) {
    params.prefix = cfg.filter.prefix;
  }

  rgw::sal::Bucket::ListResults results;
  do {
    results.objs.clear();
    int r = source->list(dpp, params, kListChunk, results, y);
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: inventory: listing " << source->get_key()
                        << " failed: " << r << dendl;
      return r;
    }
    for (const auto& e : results.objs) {
      InventoryEntry ie = entry_from_listing(source->get_name(), e, sel);
      if (!e.is_delete_marker()) {
        RGWObjTags obj_tags;
        bool have_tags = false;
        const bool need_stat_this =
            stat_objs || (sel.object_owner && !ie.object_owner);
        if (need_stat_this) {
          rgw_obj_key stat_key = e.key;
          // Non-current pre-versioning/suspended objects have an empty
          // instance in the bucket index; pass "null" so SAL resolves the
          // null-version head object rather than following the OLH.
          if (stat_key.instance.empty() && source->versioned() &&
              !e.is_current()) {
            stat_key.instance = "null";
          }
          std::unique_ptr<rgw::sal::Object> obj = source->get_object(stat_key);
          if (!obj) {
            return -EIO;
          }
          int sr = obj->get_obj_attrs(y, dpp);
          if (sr == -ENOENT) {
            // Object was concurrently deleted between list and stat
            continue;
          }
          if (sr < 0) {
            ldpp_dout(dpp, 5) << "WARNING: inventory: stat failed for "
                              << source->get_key() << "/" << stat_key
                              << ": " << sr << dendl;
            return sr;
          }
          populate_entry_from_attrs(
              dpp, obj->get_attrs(), sel, source_bucket_key_enabled, ie,
              lc_has_tag_rules ? &obj_tags : nullptr);
          if (sel.replication_status && ie.replication_status == "PENDING" &&
              obj->is_sync_completed(dpp, y, e.meta.mtime)) {
            ie.replication_status = "COMPLETED";
          }
          have_tags = lc_has_tag_rules;
        }
        if (sel.lifecycle_expiration_date && lc_config) {
          ie.lifecycle_expiration_date_ms = compute_lifecycle_expiration_ms(
              *lc_config, e.key.name, e.is_current(), e.is_delete_marker(),
              e.meta.accounted_size, e.meta.mtime,
              have_tags ? &obj_tags : nullptr);
        }
      }
      int er = emit(ie);
      if (er < 0) {
        return er;
      }
    }
    params.marker = results.next_marker;
  } while (results.is_truncated);

  return 0;
}

int ReportRun::write_data(const FieldSelection& sel,
                          const std::string& data_key,
                          uint64_t* out_size, std::string* out_etag)
{
  if (cfg.destination.s3.format == Format::CSV) {
    rgw::sal::Attrs attrs;
    std::unique_ptr<BlockCrypt> crypt;
    int r = prepare_object_write(data_key, "application/gzip", &attrs, &crypt);
    if (r < 0) {
      return r;
    }
    SalObjectWriter sal_out(dpp, y, driver, dest.get(), rgw_obj_key(data_key),
                            std::move(attrs), tag, std::move(crypt));
    r = sal_out.open();
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: inventory: cannot open " << dest->get_name()
                        << "/" << data_key << " for writing: " << r << dendl;
      return r;
    }
    auto csv = CsvInventoryWriter::create(
        sel, [&sal_out](const void* data, size_t len) {
          return sal_out.write(data, len);
        });
    if (!csv) {
      ldpp_dout(dpp, 0) << "ERROR: inventory: failed to initialize CSV writer"
                        << dendl;
      return -EIO;
    }
    r = for_each_entry(sel, [&csv](const InventoryEntry& ie) {
      return csv->append(ie);
    });
    if (r < 0) {
      return r;
    }
    r = csv->finish();
    if (r < 0) {
      return r;
    }
    r = sal_out.close();
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: inventory: closing " << dest->get_name()
                        << "/" << data_key << " failed: " << r << dendl;
      return r;
    }
    *out_size = static_cast<uint64_t>(sal_out.size());
    *out_etag = sal_out.etag();
    ldpp_dout(dpp, 5) << "inventory: " << source->get_name() << "/" << cfg.id
                      << " -> " << dest->get_name() << " ("
                      << csv->rows_written() << " rows, " << sal_out.size()
                      << " bytes, CSV)" << dendl;
    return 0;
  }

#ifdef _ARROW_EXIST
  if (cfg.destination.s3.format == Format::Parquet) {
    rgw::sal::Attrs attrs;
    std::unique_ptr<BlockCrypt> crypt;
    int r = prepare_object_write(data_key, "application/octet-stream",
                                 &attrs, &crypt);
    if (r < 0) {
      return r;
    }
    auto out_res = RGWOutputStream::OpenEncrypted(
        dpp, y, driver, dest.get(), rgw_obj_key(data_key),
        std::move(attrs), tag, std::move(crypt));
    if (!out_res.ok()) {
      ldpp_dout(dpp, 0) << "ERROR: inventory: cannot open " << dest->get_name()
                        << "/" << data_key << " for writing: "
                        << out_res.status().ToString() << dendl;
      return status_to_errno(out_res.status());
    }
    auto out = std::move(*out_res);

    auto report_error = [this](const arrow::Status& s) {
      ldpp_dout(dpp, 0) << "ERROR: inventory: writing report for "
                        << source->get_key() << " failed: " << s.ToString()
                        << dendl;
      return status_to_errno(s);
    };

    auto writer = ParquetInventoryWriter::Open(out, sel);
    if (!writer.ok()) {
      return report_error(writer.status());
    }

    r = for_each_entry(sel, [&](const InventoryEntry& ie) -> int {
      auto s = (*writer)->append(ie);
      if (!s.ok()) {
        return report_error(s);
      }
      return 0;
    });
    if (r < 0) {
      return r;  // writer destructor aborts the stream
    }

    if (auto s = (*writer)->close(); !s.ok()) {
      return report_error(s);
    }
    *out_size = static_cast<uint64_t>(out->size());
    *out_etag = out->etag();
    ldpp_dout(dpp, 5) << "inventory: " << source->get_name() << "/" << cfg.id
                      << " -> " << dest->get_name() << " ("
                      << (*writer)->rows_written() << " rows, " << out->size()
                      << " bytes, Parquet)" << dendl;
    return 0;
  }
#endif

  return -ERR_NOT_IMPLEMENTED;
}

int ReportRun::run()
{
  const std::string& src = source->get_name();
  int r = load_destination_bucket(dpp, driver, source->get_tenant(), cfg,
                                  &dest, y);
  if (r < 0) {
    ldpp_dout(dpp, 1) << "WARNING: inventory: destination for " << src << "/"
                      << cfg.id << " unavailable: " << r << dendl;
    return r;
  }

  std::string err;
  r = verify_destination_account(dest.get(), cfg, &err);
  if (r < 0) {
    ldpp_dout(dpp, 1) << "WARNING: inventory: " << src << "/" << cfg.id
                      << ": " << err << dendl;
    return r;
  }

  const std::string prefix = config_prefix(cfg, source->get_key());
  const std::string run_prefix =
      inventory_run_prefix(prefix, ceph::real_clock::to_time_t(now));
  const std::string manifest_key = run_prefix + "manifest.json";

  r = manifest_exists(manifest_key);
  if (r == 0) {
    ldpp_dout(dpp, 20) << "inventory: " << manifest_key
                       << " already delivered" << dendl;
    return 0;
  }
  if (r != -ENOENT) {
    return r;
  }

  // policy may have changed since the config was PUT
  r = verify_destination_policy(dpp, source, dest.get(), cfg, &err);
  if (r < 0) {
    ldpp_dout(dpp, 1) << "WARNING: inventory: " << src << "/" << cfg.id
                      << ": " << err << dendl;
    return r;
  }

  report_encryption = resolve_report_encryption(cfg, dest->get_attrs(), dpp);

  const FieldSelection sel = field_selection_from_config(cfg);
  const std::string data_key =
      inventory_data_key(prefix, cfg.destination.s3.format);
  uint64_t data_size = 0;
  std::string data_etag;
  r = write_data(sel, data_key, &data_size, &data_etag);
  if (r < 0) {
    return r;
  }

  Manifest m;
  m.source_bucket = src;
  m.destination_bucket_arn = cfg.destination.s3.bucket_arn;
  m.creation_timestamp_ms = epoch_millis(now);
  m.file_format = cfg.destination.s3.format;
  m.file_schema = build_file_schema(sel, cfg.destination.s3.format);
  m.files.push_back({data_key, data_size, data_etag});
  const std::string json = m.to_json();

  r = write_object(run_prefix + "manifest.checksum", md5_hex(json),
                   "text/plain");
  if (r < 0) {
    return r;
  }
  return write_object(manifest_key, json, "application/json");
}

FieldSelection field_selection_from_config(const Configuration& cfg)
{
  FieldSelection s;
  const bool all = (cfg.included_object_versions == ObjectVersions::All);
  s.version_id = s.is_latest = s.is_delete_marker = all;
  for (const auto& f : cfg.optional_fields) {
    if (f == "Size") s.size = true;
    else if (f == "LastModifiedDate") s.last_modified = true;
    else if (f == "ETag") s.etag = true;
    else if (f == "StorageClass") s.storage_class = true;
    else if (f == "IsMultipartUploaded") s.is_multipart_uploaded = true;
    else if (f == "ReplicationStatus") s.replication_status = true;
    else if (f == "EncryptionStatus") s.encryption_status = true;
    else if (f == "ObjectLockRetainUntilDate") s.object_lock_retain_until_date = true;
    else if (f == "ObjectLockMode") s.object_lock_mode = true;
    else if (f == "ObjectLockLegalHoldStatus") s.object_lock_legal_hold_status = true;
    else if (f == "ObjectLockEventHoldStatus") s.object_lock_event_hold_status = true;
    else if (f == "ObjectLockEventHoldDuration") s.object_lock_event_hold_duration = true;
    else if (f == "IntelligentTieringAccessTier") s.intelligent_tiering_access_tier = true;
    else if (f == "BucketKeyStatus") s.bucket_key_status = true;
    else if (f == "ChecksumAlgorithm") s.checksum_algorithm = true;
    else if (f == "ObjectAccessControlList") s.object_access_control_list = true;
    else if (f == "ObjectOwner") s.object_owner = true;
    else if (f == "LifecycleExpirationDate") s.lifecycle_expiration_date = true;
    else if (f == "IntelligentTieringReferenceDate") s.intelligent_tiering_reference_date = true;
  }
  return s;
}

bool is_due(const Configuration& cfg, const std::string& bucket_key,
            time_t now)
{
  switch (cfg.schedule.frequency) {
  case Frequency::Daily:
    return true;
  case Frequency::Weekly: {
    std::tm tm_buf{};
    gmtime_r(&now, &tm_buf);
    const unsigned h = ceph_str_hash_linux(bucket_key.c_str(),
                                           bucket_key.size());
    return static_cast<int>(h % 7) == tm_buf.tm_wday;
  }
  }
  return false;
}

int load_destination_bucket(const DoutPrefixProvider* dpp,
                            rgw::sal::Driver* driver,
                            const std::string& source_tenant,
                            const Configuration& cfg,
                            std::unique_ptr<rgw::sal::Bucket>* dest,
                            optional_yield y)
{
  std::string tenant;
  std::string name;
  int r = rgw_parse_url_bucket(cfg.destination.s3.bucket_name(),
                               source_tenant, tenant, name);
  if (r < 0) {
    return r;
  }
  return driver->load_bucket(dpp, rgw_bucket(tenant, name), dest, y);
}

int verify_destination_account(const rgw::sal::Bucket* dest,
                               const Configuration& cfg,
                               std::string* err_message)
{
  const std::string& expected = cfg.destination.s3.account_id;
  if (expected.empty()) {
    return 0;
  }
  const rgw_owner& owner = dest->get_owner();
  const std::string owner_id = std::visit(
      [](const auto& v) -> std::string {
        if constexpr (std::is_same_v<std::decay_t<decltype(v)>, rgw_user>) {
          return v.id;
        } else {
          return v;
        }
      },
      owner);
  const std::string owner_full = to_string(owner);
  if (expected != owner_id && expected != owner_full) {
    if (err_message) {
      *err_message = "Destination bucket '" + dest->get_name() +
                     "' is not owned by expected AccountId '" + expected + "'";
    }
    return -EACCES;
  }
  return 0;
}

int verify_destination_policy(const DoutPrefixProvider* dpp,
                              rgw::sal::Bucket* source,
                              rgw::sal::Bucket* dest,
                              const Configuration& cfg,
                              std::string* err_message)
{
  const auto& dest_id = dest->get_key();
  const auto& dest_attrs = dest->get_attrs();
  const auto policy_it = dest_attrs.find(RGW_ATTR_IAM_POLICY);
  if (policy_it == dest_attrs.end()) {
    if (err_message) {
      *err_message = "Destination bucket '" + dest->get_name() +
                     "' must have a bucket policy allowing inventory delivery";
    }
    return -EACCES;
  }
  try {
    const rgw::IAM::Policy policy{dpp->get_cct(), &dest_id.tenant,
                                  policy_it->second.to_str(), false};
    rgw::auth::ServiceIdentity ident(service_principal);
    rgw::IAM::Environment env;
    env.emplace("aws:SourceArn", rgw::ARN(source->get_key()).to_string());
    env.emplace("aws:SourceAccount", to_string(source->get_owner()));
    const Encryption eff_enc = resolve_report_encryption(cfg, dest_attrs, dpp);
    if (eff_enc.type == EncryptionType::SSES3) {
      env.emplace("s3:x-amz-server-side-encryption", "AES256");
    } else if (eff_enc.type == EncryptionType::SSEKMS) {
      env.emplace("s3:x-amz-server-side-encryption", "aws:kms");
      if (!eff_enc.kms_key_id.empty()) {
        env.emplace("s3:x-amz-server-side-encryption-aws-kms-key-id",
                    eff_enc.kms_key_id);
      }
    }
    const rgw::ARN resource(dest_id, config_prefix(cfg, source->get_key()));
    boost::optional<rgw::auth::Principal> principal;
    if (policy.eval(dpp, env, ident, rgw::IAM::s3PutObject, resource,
                    principal) != rgw::IAM::Effect::Allow) {
      if (err_message) {
        *err_message = "Destination bucket '" + dest->get_name() +
                       "' policy does not allow inventory delivery";
      }
      return -EACCES;
    }
  } catch (const rgw::IAM::PolicyParseException&) {
    if (err_message) {
      *err_message = "Destination bucket '" + dest->get_name() +
                     "' has an invalid policy";
    }
    return -EACCES;
  }
  return 0;
}

int process_bucket(const DoutPrefixProvider* dpp,
                   rgw::sal::Driver* driver,
                   rgw::sal::Bucket* bucket,
                   optional_yield y)
{
  BucketConfigurations all;
  int r = decode_bucket_inventory(bucket->get_attrs(), &all);
  if (r == -ENOENT) {
    return 0;
  }
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: inventory: cannot decode config on "
                      << bucket->get_key() << dendl;
    return r;
  }

  // one clock reading for the whole pass: it picks the configs that are due,
  // the day folder of each report and the manifests' creationTimestamp
  const ceph::real_time now = ceph::real_clock::now();
  const std::string bucket_key =
      bucket->get_tenant() + ":" + bucket->get_name();
  int first_err = 0;
  for (const auto& [id, cfg] : all.configs) {
    if (!cfg.enabled ||
        !is_due(cfg, bucket_key, ceph::real_clock::to_time_t(now))) {
      continue;
    }
    r = ReportRun(dpp, y, driver, bucket, cfg, now).run();
    if (r < 0 && first_err == 0) {
      first_err = r;
    }
  }
  return first_err;
}

} // namespace rgw::inventory
