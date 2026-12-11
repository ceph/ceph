// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_inventory_s3.h"

#include <errno.h>

#include <fmt/format.h>

#include "common/Formatter.h"
#include "rgw_common.h"

namespace rgw::inventory {

std::string_view to_string(Format f)
{
  switch (f) {
  case Format::CSV:     return "CSV";
  case Format::ORC:     return "ORC";
  case Format::Parquet: return "Parquet";
  }
  return "Unknown";
}

std::string_view to_string(ObjectVersions v)
{
  switch (v) {
  case ObjectVersions::Current: return "Current";
  case ObjectVersions::All:     return "All";
  }
  return "Unknown";
}

std::string_view to_string(Frequency f)
{
  switch (f) {
  case Frequency::Daily:  return "Daily";
  case Frequency::Weekly: return "Weekly";
  }
  return "Unknown";
}

namespace {

// decode element `name` and map it to one of `values` by to_string()
template <typename E, size_t N>
void decode_enum(const char* name, E& val, const E (&values)[N], XMLObj* obj)
{
  std::string str;
  RGWXMLDecoder::decode_xml(name, str, obj, true);
  for (const auto v : values) {
    if (str == to_string(v)) {
      val = v;
      return;
    }
  }
  throw RGWXMLDecoder::err(fmt::format("invalid {}: {}", name, str));
}

} // anonymous namespace

bool is_valid_optional_field(const std::string& f)
{
  // VersionId / IsLatest / IsDeleteMarker are not selectable: AWS emits them
  // implicitly when IncludedObjectVersions is "All".
  // Matches com.amazonaws.s3#InventoryOptionalField (19 values).
  static const std::set<std::string> valid = {
    "Size",
    "LastModifiedDate",
    "StorageClass",
    "ETag",
    "IsMultipartUploaded",
    "ReplicationStatus",
    "EncryptionStatus",
    "ObjectLockRetainUntilDate",
    "ObjectLockMode",
    "ObjectLockLegalHoldStatus",
    "ObjectLockEventHoldStatus",
    "ObjectLockEventHoldDuration",
    "IntelligentTieringAccessTier",
    "BucketKeyStatus",
    "ChecksumAlgorithm",
    "ObjectAccessControlList",
    "ObjectOwner",
    "LifecycleExpirationDate",
    "IntelligentTieringReferenceDate",
  };
  return valid.count(f) > 0;
}

void Filter::decode_xml(XMLObj* obj)
{
  RGWXMLDecoder::decode_xml("Prefix", prefix, obj, true);
}

void Filter::dump_xml(Formatter* f) const
{
  encode_xml("Prefix", prefix, f);
}

void Encryption::decode_xml(XMLObj* obj)
{
  type = EncryptionType::None;
  kms_key_id.clear();

  XMLObj* sse_s3 = obj->find_first("SSE-S3");
  XMLObj* sse_kms = obj->find_first("SSE-KMS");
  if (sse_s3 && sse_kms) {
    throw RGWXMLDecoder::err("Encryption cannot specify both SSE-S3 and SSE-KMS");
  }
  if (!sse_s3 && !sse_kms) {
    throw RGWXMLDecoder::err("Encryption must specify either SSE-S3 or SSE-KMS");
  }
  if (sse_s3) {
    type = EncryptionType::SSES3;
  } else {
    type = EncryptionType::SSEKMS;
    RGWXMLDecoder::decode_xml("KeyId", kms_key_id, sse_kms, true);
  }
}

void Encryption::dump_xml(Formatter* f) const
{
  if (type == EncryptionType::SSES3) {
    f->open_object_section("SSE-S3");
    f->close_section();
  } else if (type == EncryptionType::SSEKMS) {
    f->open_object_section("SSE-KMS");
    encode_xml("KeyId", kms_key_id, f);
    f->close_section();
  }
}

void S3BucketDestination::decode_xml(XMLObj* obj)
{
  RGWXMLDecoder::decode_xml("AccountId", account_id, obj);
  RGWXMLDecoder::decode_xml("Bucket", bucket_arn, obj, true);
  decode_enum("Format", format, {Format::CSV, Format::ORC, Format::Parquet},
              obj);
  RGWXMLDecoder::decode_xml("Prefix", prefix, obj);
  encryption = Encryption{};
  if (XMLObj* enc = obj->find_first("Encryption"); enc) {
    encryption.decode_xml(enc);
  }
}

void S3BucketDestination::dump_xml(Formatter* f) const
{
  if (!account_id.empty()) {
    encode_xml("AccountId", account_id, f);
  }
  encode_xml("Bucket", bucket_arn, f);
  encode_xml("Format", to_string(format), f);
  if (!prefix.empty()) {
    encode_xml("Prefix", prefix, f);
  }
  if (encryption.enabled()) {
    f->open_object_section("Encryption");
    encryption.dump_xml(f);
    f->close_section();
  }
}

void Destination::decode_xml(XMLObj* obj)
{
  RGWXMLDecoder::decode_xml("S3BucketDestination", s3, obj, true);
}

void Destination::dump_xml(Formatter* f) const
{
  f->open_object_section("S3BucketDestination");
  s3.dump_xml(f);
  f->close_section();
}

void Schedule::decode_xml(XMLObj* obj)
{
  decode_enum("Frequency", frequency, {Frequency::Daily, Frequency::Weekly},
              obj);
}

void Schedule::dump_xml(Formatter* f) const
{
  encode_xml("Frequency", to_string(frequency), f);
}

void Configuration::decode_xml(XMLObj* obj)
{
  RGWXMLDecoder::decode_xml("Id", id, obj, true);
  RGWXMLDecoder::decode_xml("IsEnabled", enabled, obj, true);
  decode_enum("IncludedObjectVersions", included_object_versions,
              {ObjectVersions::Current, ObjectVersions::All}, obj);
  RGWXMLDecoder::decode_xml("Schedule", schedule, obj, true);
  RGWXMLDecoder::decode_xml("Destination", destination, obj, true);

  filter = Filter{};
  if (XMLObj* filt = obj->find_first("Filter"); filt) {
    filter.decode_xml(filt);
  }

  // Unknown field names are kept here and rejected by validate().
  optional_fields.clear();
  XMLObjIter iter = obj->find("OptionalFields");
  XMLObj* fields = iter.get_next();
  if (fields) {
    XMLObjIter fi = fields->find("Field");
    XMLObj* field = fi.get_next();
    while (field) {
      optional_fields.insert(field->get_data());
      field = fi.get_next();
    }
  }
}

void Configuration::dump_xml(Formatter* f) const
{
  encode_xml("Id", id, f);
  encode_xml("IsEnabled", enabled ? "true" : "false", f);
  if (!filter.empty()) {
    f->open_object_section("Filter");
    filter.dump_xml(f);
    f->close_section();
  }
  encode_xml("IncludedObjectVersions", to_string(included_object_versions), f);
  f->open_object_section("Schedule");
  schedule.dump_xml(f);
  f->close_section();
  f->open_object_section("Destination");
  destination.dump_xml(f);
  f->close_section();
  if (!optional_fields.empty()) {
    f->open_object_section("OptionalFields");
    for (const auto& field : optional_fields) {
      encode_xml("Field", field, f);
    }
    f->close_section();
  }
}

int Configuration::validate(std::string* err) const
{
  if (id.empty() || id.size() > 64) {
    if (err) *err = "Id must be 1-64 characters";
    return -EINVAL;
  }
  // Id is embedded in destination key paths as a path segment.
  if (id.find_first_of("/\\") != std::string::npos) {
    if (err) *err = "Id must not contain '/' or '\\'";
    return -EINVAL;
  }
  if (destination.s3.bucket_arn.rfind("arn:aws:s3:::", 0) != 0 ||
      destination.s3.bucket_name().empty()) {
    if (err) *err = "Destination bucket must be an ARN (arn:aws:s3:::bucket)";
    return -EINVAL;
  }
  if (destination.s3.format != Format::Parquet &&
      destination.s3.format != Format::CSV) {
    if (err) *err = "Only Parquet and CSV formats are supported";
    return -EINVAL;
  }
  if (destination.s3.encryption.type == EncryptionType::SSEKMS &&
      destination.s3.encryption.kms_key_id.empty()) {
    if (err) *err = "SSE-KMS encryption requires a non-empty KeyId";
    return -EINVAL;
  }
  for (const auto& field : optional_fields) {
    if (!is_valid_optional_field(field)) {
      if (err) *err = "Invalid optional field: " + field;
      return -EINVAL;
    }
  }
  return 0;
}

int BucketConfigurations::add_or_replace(Configuration cfg)
{
  if (configs.size() >= MAX_CONFIGS && !configs.contains(cfg.id)) {
    return -ERR_TOO_MANY_CONFIGURATIONS;
  }
  configs[cfg.id] = std::move(cfg);
  return 0;
}

ListPage paginate_configurations(const BucketConfigurations& all,
                                 const std::string& continuation_token,
                                 size_t max_items)
{
  ListPage page;
  if (max_items == 0) {
    max_items = BucketConfigurations::LIST_PAGE_SIZE;
  }
  auto it = continuation_token.empty()
                ? all.configs.begin()
                : all.configs.upper_bound(continuation_token);
  for (; it != all.configs.end() && page.items.size() < max_items; ++it) {
    page.items.push_back(&it->second);
  }
  if (it != all.configs.end() && !page.items.empty()) {
    page.is_truncated = true;
    page.next_continuation_token = page.items.back()->id;
  }
  return page;
}

int decode_bucket_inventory(const std::map<std::string, bufferlist>& attrs,
                            BucketConfigurations* out)
{
  auto it = attrs.find(RGW_ATTR_INVENTORY);
  if (it == attrs.end()) {
    return -ENOENT;
  }
  try {
    auto bl_it = it->second.cbegin();
    out->decode(bl_it);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  return 0;
}

bool bucket_has_inventory(const std::map<std::string, bufferlist>& attrs)
{
  BucketConfigurations configs;
  return decode_bucket_inventory(attrs, &configs) == 0 &&
         !configs.configs.empty();
}

} // namespace rgw::inventory
