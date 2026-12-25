// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "include/encoding.h"
#include "rgw_xml.h"

class XMLObj;
namespace ceph { class Formatter; }

namespace rgw::inventory {

enum class Format : uint8_t {
  CSV,
  ORC,
  Parquet,
};

enum class ObjectVersions : uint8_t {
  Current,
  All,
};

enum class Frequency : uint8_t {
  Daily,
  Weekly,
};

enum class EncryptionType : uint8_t {
  None = 0,
  SSES3,
  SSEKMS,
};

std::string_view to_string(Format f);
std::string_view to_string(ObjectVersions v);
std::string_view to_string(Frequency f);

// Filter.Prefix
struct Filter {
  std::string prefix;

  bool empty() const { return prefix.empty(); }

  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(prefix, bl);
    ENCODE_FINISH(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(prefix, bl);
    DECODE_FINISH(bl);
  }
  void decode_xml(XMLObj* obj);
  void dump_xml(Formatter* f) const;
};
WRITE_CLASS_ENCODER(Filter)

// Destination.S3BucketDestination.Encryption
struct Encryption {
  EncryptionType type{EncryptionType::None};
  std::string kms_key_id;  // required when type == EncryptionType::SSEKMS

  bool enabled() const { return type != EncryptionType::None; }

  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(static_cast<uint8_t>(type), bl);
    encode(kms_key_id, bl);
    ENCODE_FINISH(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    uint8_t t = 0;
    decode(t, bl);
    type = static_cast<EncryptionType>(t);
    decode(kms_key_id, bl);
    DECODE_FINISH(bl);
  }
  void decode_xml(XMLObj* obj);
  void dump_xml(Formatter* f) const;
};
WRITE_CLASS_ENCODER(Encryption)

// Destination.S3BucketDestination
struct S3BucketDestination {
  std::string account_id;
  std::string bucket_arn;   // "arn:aws:s3:::bucket-name"
  Format format{Format::Parquet};
  std::string prefix;
  Encryption encryption;

  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(account_id, bl);
    encode(bucket_arn, bl);
    encode(static_cast<uint8_t>(format), bl);
    encode(prefix, bl);
    encode(encryption, bl);
    ENCODE_FINISH(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(account_id, bl);
    decode(bucket_arn, bl);
    uint8_t f;
    decode(f, bl);
    format = static_cast<Format>(f);
    decode(prefix, bl);
    if (struct_v >= 2) {
      decode(encryption, bl);
    } else {
      encryption = Encryption{};
    }
    DECODE_FINISH(bl);
  }
  void decode_xml(XMLObj* obj);
  void dump_xml(Formatter* f) const;

  // "arn:aws:s3:::name" -> "name". Only the ARN prefix is stripped, so a
  // "tenant:bucket" name survives intact for rgw_parse_url_bucket().
  std::string bucket_name() const {
    static constexpr std::string_view prefix = "arn:aws:s3:::";
    if (bucket_arn.compare(0, prefix.size(), prefix) == 0) {
      return bucket_arn.substr(prefix.size());
    }
    return bucket_arn;
  }
};
WRITE_CLASS_ENCODER(S3BucketDestination)

struct Destination {
  S3BucketDestination s3;

  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(s3, bl);
    ENCODE_FINISH(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(s3, bl);
    DECODE_FINISH(bl);
  }
  void decode_xml(XMLObj* obj);
  void dump_xml(Formatter* f) const;
};
WRITE_CLASS_ENCODER(Destination)

struct Schedule {
  Frequency frequency{Frequency::Daily};

  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(static_cast<uint8_t>(frequency), bl);
    ENCODE_FINISH(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    uint8_t f;
    decode(f, bl);
    frequency = static_cast<Frequency>(f);
    DECODE_FINISH(bl);
  }
  void decode_xml(XMLObj* obj);
  void dump_xml(Formatter* f) const;
};
WRITE_CLASS_ENCODER(Schedule)

// One InventoryConfiguration document
struct Configuration {
  std::string id;
  bool enabled{true};
  ObjectVersions included_object_versions{ObjectVersions::Current};
  Schedule schedule;
  Destination destination;
  std::set<std::string> optional_fields;
  Filter filter;

  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(id, bl);
    encode(enabled, bl);
    encode(static_cast<uint8_t>(included_object_versions), bl);
    encode(schedule, bl);
    encode(destination, bl);
    encode(optional_fields, bl);
    encode(filter, bl);
    ENCODE_FINISH(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(id, bl);
    decode(enabled, bl);
    uint8_t versions;
    decode(versions, bl);
    included_object_versions = static_cast<ObjectVersions>(versions);
    decode(schedule, bl);
    decode(destination, bl);
    decode(optional_fields, bl);
    if (struct_v >= 2) {
      decode(filter, bl);
    } else {
      filter = Filter{};
    }
    DECODE_FINISH(bl);
  }
  // throws RGWXMLDecoder::err on a missing element or an unknown
  // IncludedObjectVersions/Frequency/Format/Encryption value
  void decode_xml(XMLObj* obj);
  void dump_xml(Formatter* f) const;

  // returns 0 if valid, -EINVAL otherwise; fills err on failure
  int validate(std::string* err) const;
};
WRITE_CLASS_ENCODER(Configuration)

// Bucket-level container stored in RGW_ATTR_INVENTORY
struct BucketConfigurations {
  static constexpr size_t MAX_CONFIGS = 1000;  // AWS limit
  static constexpr size_t LIST_PAGE_SIZE = 100;  // AWS ListBucketInventoryConfigurations page size
  std::map<std::string, Configuration> configs;

  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(configs, bl);
    ENCODE_FINISH(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(configs, bl);
    DECODE_FINISH(bl);
  }

  // -ERR_TOO_MANY_CONFIGURATIONS if cfg is new and MAX_CONFIGS are set
  int add_or_replace(Configuration cfg);
  bool remove(const std::string& id) { return configs.erase(id) > 0; }
  const Configuration* get(const std::string& id) const {
    auto it = configs.find(id);
    return it == configs.end() ? nullptr : &it->second;
  }
};
WRITE_CLASS_ENCODER(BucketConfigurations)

struct ListPage {
  std::vector<const Configuration*> items;
  bool is_truncated{false};
  std::string next_continuation_token;
};

// Paginate bucket inventory configurations in sorted ID order, returning at
// most `max_items` entries strictly after `continuation_token`.
ListPage paginate_configurations(const BucketConfigurations& all,
                                 const std::string& continuation_token,
                                 size_t max_items = BucketConfigurations::LIST_PAGE_SIZE);

bool is_valid_optional_field(const std::string& f);

// Decode RGW_ATTR_INVENTORY from a bucket's attrs.
// Returns 0, -ENOENT if the attr is absent, or -EIO if undecodable.
int decode_bucket_inventory(const std::map<std::string, bufferlist>& attrs,
                            BucketConfigurations* out);

// True if the bucket has at least one inventory configuration.
bool bucket_has_inventory(const std::map<std::string, bufferlist>& attrs);

} // namespace rgw::inventory
