// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <boost/intrusive_ptr.hpp>
#include <catch2/catch_all.hpp>

#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "common/dout.h"
#include "global/global_context.h"

#include "rgw/driver/rados/rgw_sal_rados.h"
#include "rgw/rgw_acl.h"
#include "rgw/rgw_b64.h"
#include "rgw/rgw_bucket_encryption.h"
#include "rgw/rgw_cksum.h"
#include "rgw/rgw_common.h"
#include "rgw/rgw_crypt.h"
#include "rgw/rgw_inventory.h"
#include "rgw/rgw_lc.h"
#include "rgw/rgw_lc_s3.h"
#include "rgw/rgw_object_lock.h"
#include "rgw/rgw_tag.h"
#include "rgw/rgw_xml.h"

using namespace rgw::inventory;

namespace {

Configuration cfg(ObjectVersions versions, Frequency freq)
{
  Configuration c;
  c.id = "inv";
  c.included_object_versions = versions;
  c.schedule.frequency = freq;
  return c;
}

constexpr time_t kDay = 86400;
constexpr time_t kJan1_2026 = 1767225600;  // Thursday 00:00 UTC

bufferlist make_bl(std::string_view s)
{
  bufferlist bl;
  bl.append(s.data(), s.size());
  return bl;
}

} // anonymous namespace

TEST_CASE("Current versions with no optional fields selects nothing extra",
          "[inventory][fields]")
{
  const auto s = field_selection_from_config(cfg(ObjectVersions::Current, Frequency::Daily));
  CHECK_FALSE(s.version_id);
  CHECK_FALSE(s.is_latest);
  CHECK_FALSE(s.is_delete_marker);
  CHECK_FALSE(s.size);
  CHECK_FALSE(s.last_modified);
  CHECK_FALSE(s.etag);
  CHECK_FALSE(s.storage_class);
  CHECK_FALSE(s.needs_object_stat());
}

TEST_CASE("All versions adds the version columns", "[inventory][fields]")
{
  const auto s = field_selection_from_config(cfg(ObjectVersions::All, Frequency::Daily));
  CHECK(s.version_id);
  CHECK(s.is_latest);
  CHECK(s.is_delete_marker);
  CHECK_FALSE(s.needs_object_stat());
}

TEST_CASE("Optional fields map to columns and needs_object_stat accurately",
          "[inventory][fields]")
{
  auto c = cfg(ObjectVersions::Current, Frequency::Daily);
  c.optional_fields = {"Size", "ETag", "StorageClass", "LastModifiedDate",
                       "IsMultipartUploaded", "ObjectOwner"};
  auto s = field_selection_from_config(c);
  CHECK(s.size);
  CHECK(s.etag);
  CHECK(s.object_owner);
  CHECK_FALSE(s.needs_object_stat());

  c.optional_fields = {"ChecksumAlgorithm"};
  s = field_selection_from_config(c);
  CHECK(s.checksum_algorithm);
  CHECK(s.needs_object_stat());

  c.optional_fields = {"EncryptionStatus"};
  s = field_selection_from_config(c);
  CHECK(s.encryption_status);
  CHECK(s.needs_object_stat());

  c.optional_fields = {"LifecycleExpirationDate"};
  s = field_selection_from_config(c);
  CHECK(s.lifecycle_expiration_date);
  CHECK_FALSE(s.needs_object_stat(/*lc_has_tag_rules=*/false));
  CHECK(s.needs_object_stat(/*lc_has_tag_rules=*/true));
}

TEST_CASE("encryption_status_from_crypt_mode maps all RGW crypt modes",
          "[inventory][encryption]")
{
  CHECK(encryption_status_from_crypt_mode("") == "NOT-SSE");
  CHECK(encryption_status_from_crypt_mode("AES256") == "SSE-S3");
  CHECK(encryption_status_from_crypt_mode("AES256-GCM") == "SSE-S3");
  CHECK(encryption_status_from_crypt_mode("RGW-AUTO") == "SSE-S3");
  CHECK(encryption_status_from_crypt_mode("RGW-AUTO-GCM") == "SSE-S3");
  CHECK(encryption_status_from_crypt_mode("SSE-KMS") == "SSE-KMS");
  CHECK(encryption_status_from_crypt_mode("SSE-KMS-GCM") == "SSE-KMS");
  CHECK(encryption_status_from_crypt_mode("SSE-C-AES256") == "SSE-C");
  CHECK(encryption_status_from_crypt_mode("SSE-C-AES256-GCM") == "SSE-C");
}

TEST_CASE("populate_entry_from_attrs decodes checksum, SSE, object lock, replication, ACL, and tags",
          "[inventory][attrs]")
{
  rgw::sal::Attrs attrs;

  // Replication status
  attrs[RGW_ATTR_OBJ_REPLICATION_STATUS] = make_bl("COMPLETED");

  // SSE-KMS GCM
  attrs[RGW_ATTR_CRYPT_MODE] = make_bl("SSE-KMS-GCM");

  // Object Lock retention & legal hold
  const auto retain_time = ceph::real_clock::from_time_t(kJan1_2026 + 30 * kDay);
  {
    RGWObjectRetention ret("COMPLIANCE", retain_time);
    bufferlist bl;
    ret.encode(bl);
    attrs[RGW_ATTR_OBJECT_RETENTION] = std::move(bl);
  }
  {
    RGWObjectLegalHold lh("ON");
    bufferlist bl;
    lh.encode(bl);
    attrs[RGW_ATTR_OBJECT_LEGAL_HOLD] = std::move(bl);
  }

  // Checksum (CRC64NVME)
  {
    rgw::cksum::Cksum cksum(rgw::cksum::Type::crc64nvme);
    bufferlist bl;
    encode(cksum, bl);
    attrs[RGW_ATTR_CKSUM] = std::move(bl);
  }

  // ACL (CanonicalUser + Group grant)
  {
    RGWAccessControlPolicy acl;
    acl.create_default(rgw_user("alice"), "Alice");
    ACLGrant group_grant;
    group_grant.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ);
    acl.get_acl().add_grant(group_grant);
    bufferlist bl;
    acl.encode(bl);
    attrs[RGW_ATTR_ACL] = std::move(bl);
  }

  // Tags
  {
    RGWObjTags tags;
    tags.add_tag("env", "prod");
    bufferlist bl;
    tags.encode(bl);
    attrs[RGW_ATTR_TAGS] = std::move(bl);
  }

  FieldSelection sel;
  sel.replication_status = true;
  sel.encryption_status = true;
  sel.bucket_key_status = true;
  sel.object_lock_retain_until_date = true;
  sel.object_lock_mode = true;
  sel.object_lock_legal_hold_status = true;
  sel.checksum_algorithm = true;
  sel.object_access_control_list = true;
  sel.object_owner = true;

  InventoryEntry entry;
  RGWObjTags decoded_tags;
  populate_entry_from_attrs(nullptr, attrs, sel, /*source_bucket_key_enabled=*/true,
                            entry, &decoded_tags);

  CHECK(entry.replication_status == "COMPLETED");
  CHECK(entry.encryption_status == "SSE-KMS");
  CHECK(entry.bucket_key_status == "ENABLED");
  CHECK(entry.object_lock_mode == "COMPLIANCE");
  CHECK(entry.object_lock_retain_until_date_ms ==
        static_cast<int64_t>(kJan1_2026 + 30 * kDay) * 1000LL);
  CHECK(entry.object_lock_legal_hold_status == "ON");
  CHECK(entry.checksum_algorithm == "CRC64NVME");
  CHECK(entry.object_owner == "alice");
  REQUIRE(entry.object_access_control_list.has_value());
  const std::string acl_json = rgw::from_base64(*entry.object_access_control_list);
  JSONParser acl_parser;
  REQUIRE(acl_parser.parse(acl_json.c_str(), acl_json.size()));
  std::string acl_version, acl_status;
  JSONDecoder::decode_json("version", acl_version, &acl_parser);
  JSONDecoder::decode_json("status", acl_status, &acl_parser);
  CHECK(acl_version == "2022-11-10");
  CHECK(acl_status == "AVAILABLE");
  CHECK(acl_json.find("\"canonicalId\":\"alice\"") != std::string::npos);
  CHECK(acl_json.find("\"type\":\"CanonicalUser\"") != std::string::npos);
  CHECK(acl_json.find("\"permission\":\"FULL_CONTROL\"") != std::string::npos);
  CHECK(acl_json.find("\"type\":\"Group\"") != std::string::npos);
  CHECK(acl_json.find("http://acs.amazonaws.com/groups/global/AllUsers") != std::string::npos);
  CHECK(acl_json.find("\"permission\":\"READ\"") != std::string::npos);

  REQUIRE(decoded_tags.get_tags().size() == 1);
  auto tag_it = decoded_tags.get_tags().find("env");
  REQUIRE(tag_it != decoded_tags.get_tags().end());
  CHECK(tag_it->second == "prod");

  // BucketKeyStatus is DISABLED when SSE-KMS and bucket key is off
  InventoryEntry entry2;
  populate_entry_from_attrs(nullptr, attrs, sel, /*source_bucket_key_enabled=*/false,
                            entry2);
  CHECK(entry2.bucket_key_status == "DISABLED");

  // Unencrypted object -> NOT-SSE, BucketKeyStatus unset
  rgw::sal::Attrs plain_attrs;
  InventoryEntry entry3;
  populate_entry_from_attrs(nullptr, plain_attrs, sel, true, entry3);
  CHECK(entry3.encryption_status == "NOT-SSE");
  CHECK_FALSE(entry3.bucket_key_status.has_value());
  CHECK_FALSE(entry3.checksum_algorithm.has_value());
}

TEST_CASE("compute_lifecycle_expiration_ms evaluates prefix, days, date, size, disabled, and tags",
          "[inventory][lifecycle]")
{
  const std::string lc_xml =
      "<LifecycleConfiguration>"
      "  <Rule>"
      "    <ID>r1</ID>"
      "    <Status>Enabled</Status>"
      "    <Filter><Prefix>logs/</Prefix></Filter>"
      "    <Expiration><Days>10</Days></Expiration>"
      "  </Rule>"
      "  <Rule>"
      "    <ID>r2</ID>"
      "    <Status>Enabled</Status>"
      "    <Filter><And>"
      "      <Prefix>logs/</Prefix>"
      "      <Tag><Key>tier</Key><Value>temp</Value></Tag>"
      "    </And></Filter>"
      "    <Expiration><Days>3</Days></Expiration>"
      "  </Rule>"
      "  <Rule>"
      "    <ID>r3-disabled</ID>"
      "    <Status>Disabled</Status>"
      "    <Filter><Prefix>logs/</Prefix></Filter>"
      "    <Expiration><Days>1</Days></Expiration>"
      "  </Rule>"
      "  <Rule>"
      "    <ID>r4-date</ID>"
      "    <Status>Enabled</Status>"
      "    <Filter><Prefix>fixed/</Prefix></Filter>"
      "    <Expiration><Date>2026-02-01T00:00:00.000Z</Date></Expiration>"
      "  </Rule>"
      "  <Rule>"
      "    <ID>r5-size</ID>"
      "    <Status>Enabled</Status>"
      "    <Filter><And>"
      "      <Prefix>sized/</Prefix>"
      "      <ObjectSizeGreaterThan>100</ObjectSizeGreaterThan>"
      "      <ObjectSizeLessThan>500</ObjectSizeLessThan>"
      "    </And></Filter>"
      "    <Expiration><Days>5</Days></Expiration>"
      "  </Rule>"
      "</LifecycleConfiguration>";

  boost::intrusive_ptr<CephContext> cct(
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  RGWXMLParser parser;
  REQUIRE(parser.init());
  REQUIRE(parser.parse(lc_xml.c_str(), lc_xml.size(), 1));
  RGWLifecycleConfiguration_S3 lc(cct.get());
  REQUIRE_NOTHROW(RGWXMLDecoder::decode_xml("LifecycleConfiguration", lc, &parser));

  CHECK(lc_expiration_uses_tags(lc));

  const auto mtime = ceph::real_clock::from_time_t(kJan1_2026 + 3600);

  // Without matching tag -> rule 1 applies (disabled rule r3 ignored)
  auto exp1 = compute_lifecycle_expiration_ms(
      lc, "logs/a.txt", /*is_latest=*/true, /*is_delete_marker=*/false,
      100, mtime, nullptr);
  REQUIRE(exp1.has_value());
  CHECK(*exp1 == static_cast<int64_t>(kJan1_2026 + 11 * kDay) * 1000LL);

  // With matching tag -> earlier rule 2 applies (day_floor + 4 days)
  RGWObjTags match_tags;
  match_tags.add_tag("tier", "temp");
  auto exp2 = compute_lifecycle_expiration_ms(
      lc, "logs/a.txt", /*is_latest=*/true, /*is_delete_marker=*/false,
      100, mtime, &match_tags);
  REQUIRE(exp2.has_value());
  CHECK(*exp2 == static_cast<int64_t>(kJan1_2026 + 4 * kDay) * 1000LL);

  // Explicit Date rule (2026-02-01T00:00:00Z = kJan1_2026 + 31 days)
  auto exp_date = compute_lifecycle_expiration_ms(
      lc, "fixed/doc", true, false, 100, mtime, nullptr);
  REQUIRE(exp_date.has_value());
  CHECK(*exp_date == static_cast<int64_t>(kJan1_2026 + 31 * kDay) * 1000LL);

  // ObjectSizeGreaterThan / ObjectSizeLessThan boundaries (strict > and <)
  CHECK_FALSE(compute_lifecycle_expiration_ms(
      lc, "sized/small", true, false, 100, mtime, nullptr).has_value());
  CHECK_FALSE(compute_lifecycle_expiration_ms(
      lc, "sized/large", true, false, 500, mtime, nullptr).has_value());
  auto exp_sized = compute_lifecycle_expiration_ms(
      lc, "sized/mid", true, false, 250, mtime, nullptr);
  REQUIRE(exp_sized.has_value());
  CHECK(*exp_sized == static_cast<int64_t>(kJan1_2026 + 6 * kDay) * 1000LL);

  // Epoch boundary mtime (1970-01-01 23:59:59 UTC -> day_floor = 0; +11 days)
  const auto epoch_end = ceph::real_clock::from_time_t(kDay - 1);
  auto exp_epoch = compute_lifecycle_expiration_ms(
      lc, "logs/old", true, false, 100, epoch_end, nullptr);
  REQUIRE(exp_epoch.has_value());
  CHECK(*exp_epoch == static_cast<int64_t>(11 * kDay) * 1000LL);

  // Non-matching prefix -> none
  CHECK_FALSE(compute_lifecycle_expiration_ms(
      lc, "other/a.txt", true, false, 100, mtime, &match_tags).has_value());

  // Non-latest version or delete marker -> none
  CHECK_FALSE(compute_lifecycle_expiration_ms(
      lc, "logs/a.txt", /*is_latest=*/false, false, 100, mtime, &match_tags).has_value());
  CHECK_FALSE(compute_lifecycle_expiration_ms(
      lc, "logs/a.txt", true, /*is_delete_marker=*/true, 100, mtime, &match_tags).has_value());
}

TEST_CASE("resolve_report_encryption honors explicit Encryption and falls back to bucket default",
          "[inventory][encryption]")
{
  auto c = cfg(ObjectVersions::Current, Frequency::Daily);
  rgw::sal::Attrs dest_attrs;

  CHECK_FALSE(resolve_report_encryption(c, dest_attrs).enabled());

  // Destination bucket default SSE-S3
  {
    RGWBucketEncryptionConfig bconf("AES256");
    bufferlist bl;
    bconf.encode(bl);
    dest_attrs[RGW_ATTR_BUCKET_ENCRYPTION_POLICY] = std::move(bl);
  }
  auto eff = resolve_report_encryption(c, dest_attrs);
  CHECK(eff.type == EncryptionType::SSES3);

  // Destination bucket default SSE-KMS with key ID
  {
    RGWBucketEncryptionConfig bconf("aws:kms", "bucket-default-key");
    bufferlist bl;
    bconf.encode(bl);
    dest_attrs[RGW_ATTR_BUCKET_ENCRYPTION_POLICY] = std::move(bl);
  }
  eff = resolve_report_encryption(c, dest_attrs);
  CHECK(eff.type == EncryptionType::SSEKMS);
  CHECK(eff.kms_key_id == "bucket-default-key");

  // Destination bucket default SSE-KMS without key ID -> disabled
  {
    RGWBucketEncryptionConfig bconf("aws:kms", "");
    bufferlist bl;
    bconf.encode(bl);
    dest_attrs[RGW_ATTR_BUCKET_ENCRYPTION_POLICY] = std::move(bl);
  }
  CHECK_FALSE(resolve_report_encryption(c, dest_attrs).enabled());

  // Malformed bucket encryption policy attr -> disabled
  {
    dest_attrs[RGW_ATTR_BUCKET_ENCRYPTION_POLICY] = make_bl("not-valid-bl");
    CHECK_FALSE(resolve_report_encryption(c, dest_attrs).enabled());
  }

  // Explicit SSE-KMS overrides destination bucket default
  c.destination.s3.encryption.type = EncryptionType::SSEKMS;
  c.destination.s3.encryption.kms_key_id = "kms-key-1";
  eff = resolve_report_encryption(c, dest_attrs);
  CHECK(eff.type == EncryptionType::SSEKMS);
  CHECK(eff.kms_key_id == "kms-key-1");
}

TEST_CASE("verify_destination_account matches user ID, tenant$user, and account ID",
          "[inventory][account]")
{
  RGWBucketInfo info;
  info.bucket = rgw_bucket("t1", "dest");
  info.owner = rgw_user("t1", "alice");
  rgw::sal::RadosBucket dest(nullptr, info);

  auto c = cfg(ObjectVersions::Current, Frequency::Daily);
  std::string err;

  // Empty AccountId -> not checked
  CHECK(verify_destination_account(&dest, c, &err) == 0);

  // Matches bare user ID
  c.destination.s3.account_id = "alice";
  CHECK(verify_destination_account(&dest, c, &err) == 0);

  // Matches tenant$user
  c.destination.s3.account_id = "t1$alice";
  CHECK(verify_destination_account(&dest, c, &err) == 0);

  // Mismatch -> -EACCES
  c.destination.s3.account_id = "bob";
  CHECK(verify_destination_account(&dest, c, &err) == -EACCES);
  CHECK_FALSE(err.empty());
}

TEST_CASE("rgw_prepare_encrypt_object round-trips with rgw_prepare_decrypt_object for CBC and GCM",
          "[inventory][crypt]")
{
  boost::intrusive_ptr<CephContext> cct(
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  struct GlobalCctGuard {
    CephContext* prev;
    explicit GlobalCctGuard(CephContext* c) : prev(g_ceph_context) {
      g_ceph_context = c;
    }
    ~GlobalCctGuard() { g_ceph_context = prev; }
  } global_cct_guard(cct.get());
  const DoutPrefix dpp(cct.get(), ceph_subsys_rgw, "test_inventory: ");

  // Configure local testing KMS backend with a 256-bit base64 test key
  REQUIRE(cct->_conf.set_val("rgw_crypt_s3_kms_backend", "testing") == 0);
  REQUIRE(cct->_conf.set_val(
      "rgw_crypt_s3_kms_encryption_keys",
      "invkey=YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE=") == 0);
  cct->_conf.apply_changes(nullptr);

  RGWBucketInfo binfo;
  binfo.bucket = rgw_bucket("", "dest", "marker-123");
  binfo.owner = rgw_user("alice");
  rgw::sal::RadosBucket dest(nullptr, binfo);

  // Null block_crypt rejected; failed call leaves attrs untouched
  {
    rgw::sal::Attrs attrs;
    CHECK(rgw_prepare_encrypt_object(&dpp, cct.get(), &dest, "k", "aws:kms",
                                     "invkey", null_yield, attrs, nullptr) == -EINVAL);
    std::unique_ptr<BlockCrypt> bc;
    CHECK(rgw_prepare_encrypt_object(&dpp, cct.get(), &dest, "k", "aws:kms",
                                     "nonexistent-key", null_yield, attrs, &bc) < 0);
    CHECK(attrs.empty());
    CHECK(bc == nullptr);
  }

  // Test both AES-256-CBC and AES-256-GCM across empty and multi-chunk payloads
  for (const char* sse_algo : {"aes-256-cbc", "aes-256-gcm"}) {
    REQUIRE(cct->_conf.set_val("rgw_crypt_sse_algorithm", sse_algo) == 0);
    cct->_conf.apply_changes(nullptr);

    for (const size_t payload_len : {size_t{0}, size_t{100}, size_t{10000}}) {
      rgw::sal::Attrs attrs;
      std::unique_ptr<BlockCrypt> enc;
      REQUIRE(rgw_prepare_encrypt_object(
          &dpp, cct.get(), &dest, "reports/data/file.parquet",
          "aws:kms", "invkey", null_yield, attrs, &enc) == 0);
      REQUIRE(enc != nullptr);

      // Verify decrypt setup succeeds from stored attrs
      std::unique_ptr<BlockCrypt> dec;
      REQUIRE(rgw_prepare_decrypt_object(
          &dpp, cct.get(), attrs, dest.get_marker(),
          "reports/data/file.parquet", null_yield, &dec) == 0);
      REQUIRE(dec != nullptr);

      std::string plaintext(payload_len, '\0');
      for (size_t i = 0; i < payload_len; ++i) {
        plaintext[i] = static_cast<char>((i * 31 + 7) & 0xff);
      }

      // Encrypt via RGWPutObj_BlockEncrypt into an in-memory collector
      struct CollectSink : public rgw::sal::DataProcessor {
        bufferlist out;
        int process(bufferlist&& data, uint64_t) override {
          out.claim_append(data);
          return 0;
        }
      } sink;

      RGWPutObj_BlockEncrypt filter(&dpp, cct.get(), &sink, std::move(enc),
                                    null_yield);
      if (payload_len > 0) {
        bufferlist in;
        in.append(plaintext);
        REQUIRE(filter.process(std::move(in), 0) == 0);
      }
      REQUIRE(filter.process(bufferlist{}, payload_len) == 0);

      // Decrypt chunk by chunk via BlockCrypt::decrypt
      std::string recovered;
      const size_t enc_bs = dec->get_encrypted_block_size();
      const size_t plain_bs = dec->get_block_size();
      off_t enc_ofs = 0;
      off_t plain_ofs = 0;
      while (enc_ofs < static_cast<off_t>(sink.out.length())) {
        const size_t chunk = std::min(
            enc_bs, static_cast<size_t>(sink.out.length() - enc_ofs));
        bufferlist dec_out;
        REQUIRE(dec->decrypt(sink.out, enc_ofs, chunk, dec_out, plain_ofs,
                             null_yield));
        recovered.append(dec_out.to_str());
        enc_ofs += static_cast<off_t>(chunk);
        plain_ofs += static_cast<off_t>(plain_bs);
      }
      CHECK(recovered == plaintext);
    }
  }
}

TEST_CASE("Daily is always due", "[inventory][schedule]")
{
  for (int i = 0; i < 7; ++i) {
    CHECK(is_due(cfg(ObjectVersions::All, Frequency::Daily), "t:b",
                 kJan1_2026 + i * kDay));
  }
}

TEST_CASE("Weekly is due exactly once per week", "[inventory][schedule]")
{
  for (const std::string bucket : {"t:a", "t:photos", ":logs", "x:y"}) {
    int due = 0;
    for (int i = 0; i < 7; ++i) {
      due += is_due(cfg(ObjectVersions::All, Frequency::Weekly), bucket,
                    kJan1_2026 + i * kDay) ? 1 : 0;
    }
    CHECK(due == 1);
  }
}

TEST_CASE("Weekly day assignment is stable across calls", "[inventory][schedule]")
{
  for (int i = 0; i < 7; ++i) {
    const time_t t = kJan1_2026 + i * kDay;
    CHECK(is_due(cfg(ObjectVersions::All, Frequency::Weekly), "t:photos", t) ==
          is_due(cfg(ObjectVersions::All, Frequency::Weekly), "t:photos", t));
  }
}
