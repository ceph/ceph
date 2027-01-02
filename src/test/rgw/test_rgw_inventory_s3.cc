// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <catch2/catch_all.hpp>

#include "rgw/rgw_common.h"
#include "rgw/rgw_inventory_s3.h"
#include "rgw/rgw_xml.h"
#include "common/Formatter.h"
#include "common/XMLFormatter.h"

#include <sstream>

using namespace rgw::inventory;

namespace {

Configuration roundtrip_bl(const Configuration& in)
{
  bufferlist bl;
  in.encode(bl);
  auto it = bl.cbegin();
  Configuration out;
  out.decode(it);
  return out;
}

Configuration sample_config()
{
  Configuration cfg;
  cfg.id = "daily-inv";
  cfg.enabled = true;
  cfg.included_object_versions = ObjectVersions::All;
  cfg.schedule.frequency = Frequency::Daily;
  cfg.destination.s3.bucket_arn = "arn:aws:s3:::dest-bucket";
  cfg.destination.s3.format = Format::Parquet;
  cfg.destination.s3.prefix = "inv";
  cfg.optional_fields = {"Size", "ETag", "StorageClass"};
  return cfg;
}

std::string config_xml(const std::string& versions,
                       const std::string& frequency,
                       const std::string& format,
                       const std::string& extra_top = "",
                       const std::string& extra_dest = "")
{
  return "<InventoryConfiguration>"
         "<Id>inv</Id><IsEnabled>true</IsEnabled>"
         + extra_top +
         "<IncludedObjectVersions>" + versions + "</IncludedObjectVersions>"
         "<Schedule><Frequency>" + frequency + "</Frequency></Schedule>"
         "<Destination><S3BucketDestination>"
         "<Bucket>arn:aws:s3:::dest</Bucket>"
         "<Format>" + format + "</Format>"
         + extra_dest +
         "</S3BucketDestination></Destination>"
         "</InventoryConfiguration>";
}

Configuration parse(const std::string& xml)
{
  RGWXMLParser parser;
  REQUIRE(parser.init());
  REQUIRE(parser.parse(xml.c_str(), xml.length(), 1));
  Configuration cfg;
  RGWXMLDecoder::decode_xml("InventoryConfiguration", cfg, &parser, true);
  return cfg;
}

} // anonymous namespace

TEST_CASE("is_valid_optional_field accepts all 19 AWS Smithy fields", "[inventory][s3]")
{
  for (const char* f : {
        "Size", "LastModifiedDate", "StorageClass", "ETag",
        "IsMultipartUploaded", "ReplicationStatus", "EncryptionStatus",
        "ObjectLockRetainUntilDate", "ObjectLockMode",
        "ObjectLockLegalHoldStatus", "ObjectLockEventHoldStatus",
        "ObjectLockEventHoldDuration", "IntelligentTieringAccessTier",
        "BucketKeyStatus", "ChecksumAlgorithm", "ObjectAccessControlList",
        "ObjectOwner", "LifecycleExpirationDate",
        "IntelligentTieringReferenceDate"}) {
    CHECK(is_valid_optional_field(f));
  }
}

TEST_CASE("is_valid_optional_field rejects non-selectable fields", "[inventory][s3]")
{
  CHECK_FALSE(is_valid_optional_field("VersionId"));
  CHECK_FALSE(is_valid_optional_field("IsLatest"));
  CHECK_FALSE(is_valid_optional_field("IsDeleteMarker"));
  CHECK_FALSE(is_valid_optional_field("ObjectTags"));
  CHECK_FALSE(is_valid_optional_field(""));
  CHECK_FALSE(is_valid_optional_field("size"));
}

TEST_CASE("bucket_name extracts name from ARN", "[inventory][s3]")
{
  S3BucketDestination d;
  d.bucket_arn = "arn:aws:s3:::my-dest-bucket";
  CHECK(d.bucket_name() == "my-dest-bucket");
}

TEST_CASE("bucket_name keeps a tenant:bucket name intact", "[inventory][s3]")
{
  S3BucketDestination d;
  d.bucket_arn = "arn:aws:s3:::tenant:bucket";
  CHECK(d.bucket_name() == "tenant:bucket");
}

TEST_CASE("bucket_name passes a bare name through", "[inventory][s3]")
{
  S3BucketDestination d;
  d.bucket_arn = "just-a-name";
  CHECK(d.bucket_name() == "just-a-name");
}

TEST_CASE("validate accepts well-formed Parquet and CSV configs", "[inventory][s3][validate]")
{
  std::string err;
  CHECK(sample_config().validate(&err) == 0);
  CHECK(err.empty());

  auto csv = sample_config();
  csv.destination.s3.format = Format::CSV;
  CHECK(csv.validate(&err) == 0);

  auto kms = sample_config();
  kms.destination.s3.encryption.type = EncryptionType::SSEKMS;
  kms.destination.s3.encryption.kms_key_id = "my-key-id";
  CHECK(kms.validate(&err) == 0);

  auto sses3 = sample_config();
  sses3.destination.s3.encryption.type = EncryptionType::SSES3;
  CHECK(sses3.validate(&err) == 0);
}

TEST_CASE("validate rejects malformed configs", "[inventory][s3][validate]")
{
  std::string err;

  auto c = sample_config(); c.id = "";
  CHECK(c.validate(&err) < 0);

  c = sample_config(); c.id = std::string(65, 'a');
  CHECK(c.validate(&err) < 0);

  c = sample_config(); c.id = "bad/id";
  CHECK(c.validate(&err) < 0);

  c = sample_config(); c.destination.s3.bucket_arn = "";
  CHECK(c.validate(&err) < 0);

  c = sample_config(); c.destination.s3.bucket_arn = "arn:aws:s3:::";
  CHECK(c.validate(&err) < 0);

  c = sample_config(); c.destination.s3.bucket_arn = "dest-bucket";
  CHECK(c.validate(&err) < 0);

  c = sample_config(); c.destination.s3.format = Format::ORC;
  CHECK(c.validate(&err) < 0);

  c = sample_config(); c.destination.s3.encryption.type = EncryptionType::SSEKMS;
  c.destination.s3.encryption.kms_key_id = "";
  CHECK(c.validate(&err) < 0);

  c = sample_config(); c.optional_fields.insert("NotARealField");
  CHECK(c.validate(&err) < 0);
  CHECK(err.find("NotARealField") != std::string::npos);
}

TEST_CASE("Configuration round-trips through bufferlist including Filter and Encryption",
          "[inventory][s3][encode]")
{
  auto cfg = sample_config();
  cfg.filter.prefix = "photos/2026/";
  cfg.destination.s3.account_id = "123456789012";
  cfg.destination.s3.encryption.type = EncryptionType::SSEKMS;
  cfg.destination.s3.encryption.kms_key_id = "arn:aws:kms:us-east-1:123456789012:key/abc";

  auto out = roundtrip_bl(cfg);
  CHECK(out.id == cfg.id);
  CHECK(out.enabled == cfg.enabled);
  CHECK(out.included_object_versions == cfg.included_object_versions);
  CHECK(out.schedule.frequency == cfg.schedule.frequency);
  CHECK(out.destination.s3.account_id == cfg.destination.s3.account_id);
  CHECK(out.destination.s3.bucket_arn == cfg.destination.s3.bucket_arn);
  CHECK(out.destination.s3.format == cfg.destination.s3.format);
  CHECK(out.destination.s3.prefix == cfg.destination.s3.prefix);
  CHECK(out.destination.s3.encryption.type == EncryptionType::SSEKMS);
  CHECK(out.destination.s3.encryption.kms_key_id == cfg.destination.s3.encryption.kms_key_id);
  CHECK(out.filter.prefix == cfg.filter.prefix);
  CHECK(out.optional_fields == cfg.optional_fields);
}

TEST_CASE("BucketConfigurations add, get, remove", "[inventory][s3][bucketconfig]")
{
  BucketConfigurations bcs;
  CHECK(bcs.add_or_replace(sample_config()) == 0);
  REQUIRE(bcs.get("daily-inv") != nullptr);
  CHECK(bcs.get("missing") == nullptr);
  CHECK(bcs.remove("daily-inv"));
  CHECK_FALSE(bcs.remove("daily-inv"));
}

TEST_CASE("BucketConfigurations enforces MAX_CONFIGS for new ids", "[inventory][s3][bucketconfig]")
{
  BucketConfigurations bcs;
  for (size_t i = 0; i < BucketConfigurations::MAX_CONFIGS; ++i) {
    auto c = sample_config();
    c.id = "cfg-" + std::to_string(i);
    REQUIRE(bcs.add_or_replace(c) == 0);
  }
  auto overflow = sample_config();
  overflow.id = "one-too-many";
  CHECK(bcs.add_or_replace(overflow) < 0);

  auto replace = sample_config();
  replace.id = "cfg-0";
  replace.schedule.frequency = Frequency::Weekly;
  CHECK(bcs.add_or_replace(replace) == 0);
  CHECK(bcs.get("cfg-0")->schedule.frequency == Frequency::Weekly);
}

TEST_CASE("paginate_configurations splits into 100-item pages", "[inventory][s3][pagination]")
{
  BucketConfigurations bcs;
  for (int i = 0; i < 250; ++i) {
    auto c = sample_config();
    char buf[16];
    std::snprintf(buf, sizeof(buf), "cfg-%03d", i);
    c.id = buf;
    REQUIRE(bcs.add_or_replace(c) == 0);
  }

  auto p1 = paginate_configurations(bcs, "");
  REQUIRE(p1.items.size() == 100);
  CHECK(p1.is_truncated);
  CHECK(p1.items.front()->id == "cfg-000");
  CHECK(p1.items.back()->id == "cfg-099");
  CHECK(p1.next_continuation_token == "cfg-099");

  auto p2 = paginate_configurations(bcs, p1.next_continuation_token);
  REQUIRE(p2.items.size() == 100);
  CHECK(p2.is_truncated);
  CHECK(p2.items.front()->id == "cfg-100");
  CHECK(p2.items.back()->id == "cfg-199");
  CHECK(p2.next_continuation_token == "cfg-199");

  auto p3 = paginate_configurations(bcs, p2.next_continuation_token);
  REQUIRE(p3.items.size() == 50);
  CHECK_FALSE(p3.is_truncated);
  CHECK(p3.items.front()->id == "cfg-200");
  CHECK(p3.items.back()->id == "cfg-249");
  CHECK(p3.next_continuation_token.empty());

  auto empty_after = paginate_configurations(bcs, "cfg-249");
  CHECK(empty_after.items.empty());
  CHECK_FALSE(empty_after.is_truncated);
}

TEST_CASE("paginate_configurations exact boundary is not truncated", "[inventory][s3][pagination]")
{
  BucketConfigurations bcs;
  for (int i = 0; i < 100; ++i) {
    auto c = sample_config();
    char buf[16];
    std::snprintf(buf, sizeof(buf), "cfg-%03d", i);
    c.id = buf;
    REQUIRE(bcs.add_or_replace(c) == 0);
  }
  auto p1 = paginate_configurations(bcs, "");
  REQUIRE(p1.items.size() == 100);
  CHECK_FALSE(p1.is_truncated);
  CHECK(p1.next_continuation_token.empty());
}

TEST_CASE("bucket_has_inventory reflects attr content", "[inventory][s3]")
{
  std::map<std::string, bufferlist> attrs;
  CHECK_FALSE(bucket_has_inventory(attrs));

  BucketConfigurations empty;
  bufferlist bl;
  empty.encode(bl);
  attrs[RGW_ATTR_INVENTORY] = bl;
  CHECK_FALSE(bucket_has_inventory(attrs));

  BucketConfigurations one;
  one.add_or_replace(sample_config());
  bufferlist bl2;
  one.encode(bl2);
  attrs[RGW_ATTR_INVENTORY] = bl2;
  CHECK(bucket_has_inventory(attrs));

  BucketConfigurations decoded;
  CHECK(decode_bucket_inventory(attrs, &decoded) == 0);
  CHECK(decoded.configs.size() == 1);
}

TEST_CASE("Configuration XML round-trips with Filter and SSE-KMS/SSE-S3", "[inventory][s3][xml]")
{
  for (const auto enc_type : {EncryptionType::None, EncryptionType::SSES3,
                              EncryptionType::SSEKMS}) {
    auto cfg = sample_config();
    cfg.filter.prefix = "logs/2026/";
    cfg.destination.s3.account_id = "123456789012";
    cfg.destination.s3.encryption.type = enc_type;
    if (enc_type == EncryptionType::SSEKMS) {
      cfg.destination.s3.encryption.kms_key_id = "test-kms-key";
    }

    ceph::XMLFormatter xf;
    xf.open_object_section("InventoryConfiguration");
    cfg.dump_xml(&xf);
    xf.close_section();
    std::ostringstream oss;
    xf.flush(oss);
    const std::string xml = oss.str();
    REQUIRE_FALSE(xml.empty());

    RGWXMLParser parser;
    REQUIRE(parser.init());
    REQUIRE(parser.parse(xml.c_str(), xml.length(), 1));

    Configuration parsed;
    REQUIRE_NOTHROW(
        RGWXMLDecoder::decode_xml("InventoryConfiguration", parsed, &parser));
    CHECK(parsed.id == cfg.id);
    CHECK(parsed.enabled == cfg.enabled);
    CHECK(parsed.filter.prefix == cfg.filter.prefix);
    CHECK(parsed.included_object_versions == cfg.included_object_versions);
    CHECK(parsed.schedule.frequency == cfg.schedule.frequency);
    CHECK(parsed.destination.s3.account_id == cfg.destination.s3.account_id);
    CHECK(parsed.destination.s3.bucket_arn == cfg.destination.s3.bucket_arn);
    CHECK(parsed.destination.s3.encryption.type == enc_type);
    CHECK(parsed.destination.s3.encryption.kms_key_id ==
          cfg.destination.s3.encryption.kms_key_id);
    CHECK(parsed.optional_fields == cfg.optional_fields);
  }
}

TEST_CASE("XML enum values, Filter, and Encryption are parsed", "[inventory][s3][xml]")
{
  auto cfg = parse(config_xml("Current", "Weekly", "Parquet",
                              "<Filter><Prefix>photos/</Prefix></Filter>",
                              "<Encryption><SSE-S3/></Encryption>"));
  CHECK(cfg.included_object_versions == ObjectVersions::Current);
  CHECK(cfg.schedule.frequency == Frequency::Weekly);
  CHECK(cfg.destination.s3.format == Format::Parquet);
  CHECK(cfg.filter.prefix == "photos/");
  CHECK(cfg.destination.s3.encryption.type == EncryptionType::SSES3);
  std::string err;
  CHECK(cfg.validate(&err) == 0);

  cfg = parse(config_xml("All", "Daily", "CSV", "",
                         "<Encryption><SSE-KMS><KeyId>k1</KeyId></SSE-KMS></Encryption>"));
  CHECK(cfg.included_object_versions == ObjectVersions::All);
  CHECK(cfg.schedule.frequency == Frequency::Daily);
  CHECK(cfg.destination.s3.format == Format::CSV);
  CHECK(cfg.destination.s3.encryption.type == EncryptionType::SSEKMS);
  CHECK(cfg.destination.s3.encryption.kms_key_id == "k1");
  CHECK(cfg.validate(&err) == 0);

  cfg = parse(config_xml("All", "Daily", "ORC"));
  CHECK(cfg.destination.s3.format == Format::ORC);
  CHECK(cfg.validate(&err) < 0);  // ORC parsed, but not supported
}

TEST_CASE("unknown XML enum values and invalid Encryption are rejected", "[inventory][s3][xml]")
{
  CHECK_THROWS_AS(parse(config_xml("Everything", "Daily", "Parquet")),
                  RGWXMLDecoder::err);
  CHECK_THROWS_AS(parse(config_xml("All", "Hourly", "Parquet")),
                  RGWXMLDecoder::err);
  CHECK_THROWS_AS(parse(config_xml("All", "Daily", "JSON")),
                  RGWXMLDecoder::err);
  CHECK_THROWS_AS(parse(config_xml("all", "Daily", "Parquet")),
                  RGWXMLDecoder::err);
  auto empty_filter = parse(config_xml("Current", "Daily", "Parquet",
                                       "<Filter><Prefix></Prefix></Filter>"));
  CHECK(empty_filter.filter.empty());

  CHECK_THROWS_AS(parse(config_xml("All", "Daily", "Parquet",
                                   "<Filter></Filter>")),
                  RGWXMLDecoder::err);
  CHECK_THROWS_AS(parse(config_xml("All", "Daily", "Parquet", "",
                                   "<Encryption></Encryption>")),
                  RGWXMLDecoder::err);
  CHECK_THROWS_AS(parse(config_xml("All", "Daily", "Parquet", "",
                                   "<Encryption><SSE-S3/><SSE-KMS><KeyId>k</KeyId></SSE-KMS></Encryption>")),
                  RGWXMLDecoder::err);
  CHECK_THROWS_AS(parse(config_xml("All", "Daily", "Parquet", "",
                                   "<Encryption><SSE-KMS></SSE-KMS></Encryption>")),
                  RGWXMLDecoder::err);
}
