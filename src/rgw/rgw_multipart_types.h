// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_MULTIPART_TYPES_H
 #define CEPH_RGW_MULTIPART_TYPES_H

#include <cstdint>
#include <optional>
#include <string>

#include "common/ceph_time.h"
#include "include/encoding.h"
#include "rgw_cksum.h"

namespace rgw::multipart {

struct initiator final
{
  std::string id;
  std::string display_name;

public:
  void encode(ceph::buffer::list& encoded) const
  {
    ENCODE_START(1, 1, encoded);
    encode(id, encoded);
    encode(display_name, encoded);
    ENCODE_FINISH(encoded);
  }

  void decode(ceph::buffer::list::const_iterator& position)
  {
    DECODE_START(1, position);
    decode(id, position);
    decode(display_name, position);
    DECODE_FINISH(position);
  }

  bool operator==(const initiator&) const = default;

};
WRITE_CLASS_ENCODER(initiator)

enum struct creation_origin : std::uint8_t {
  initiation,
  index_observation,
  metadata_observation
};

// Observed history is frozen once; its origin never claims lost creation facts.
struct creation_record final
{
  ceph::real_time initiated;
  ceph::real_time observed;
  creation_origin origin = creation_origin::initiation;
  std::optional<initiator> actor;

public:
  void encode(ceph::buffer::list& encoded) const
  {
    ENCODE_START(1, 1, encoded);
    ceph::round_trip_encode(initiated, encoded);
    ceph::round_trip_encode(observed, encoded);
    encode(static_cast<std::uint8_t>(origin), encoded);
    encode(actor, encoded);
    ENCODE_FINISH(encoded);
  }

  void decode(ceph::buffer::list::const_iterator& position)
  {
    DECODE_START(1, position);
    ceph::round_trip_decode(initiated, position);
    ceph::round_trip_decode(observed, position);
    std::uint8_t stored_origin;
    decode(stored_origin, position);
    if (static_cast<std::uint8_t>(creation_origin::metadata_observation) < stored_origin) {
      throw ceph::buffer::malformed_input("invalid multipart creation origin");
    }
    origin = static_cast<creation_origin>(stored_origin);
    decode(actor, position);
    DECODE_FINISH(position);
  }

  bool operator==(const creation_record&) const = default;

};
WRITE_CLASS_ENCODER(creation_record)

// Cached body facts on the native identity row; metadata remains authoritative.
struct listing_descriptor final
{
  creation_record creation;
  std::string storage_class;
  ::rgw::cksum::Type checksum_type = ::rgw::cksum::Type::none;
  std::uint16_t checksum_flags = ::rgw::cksum::Cksum::FLAG_CKSUM_NONE;

public:
  void encode(ceph::buffer::list& encoded) const
  {
    ENCODE_START(1, 1, encoded);
    encode(creation, encoded);
    encode(storage_class, encoded);
    encode(static_cast<std::uint16_t>(checksum_type), encoded);
    encode(checksum_flags, encoded);
    ENCODE_FINISH(encoded);
  }

  void decode(ceph::buffer::list::const_iterator& position)
  {
    DECODE_START(1, position);
    decode(creation, position);
    decode(storage_class, position);
    std::uint16_t algorithm;
    decode(algorithm, position);
    if (static_cast<std::uint16_t>(::rgw::cksum::Type::COUNT) <= algorithm) {
      throw ceph::buffer::malformed_input("invalid multipart checksum algorithm");
    }
    checksum_type = static_cast<::rgw::cksum::Type>(algorithm);
    decode(checksum_flags, position);
    DECODE_FINISH(position);
  }

  bool operator==(const listing_descriptor&) const = default;

};
WRITE_CLASS_ENCODER(listing_descriptor)

} // namespace rgw::multipart

#endif
