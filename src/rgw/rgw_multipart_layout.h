// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RGW_MULTIPART_LAYOUT_H
 #define CEPH_RGW_MULTIPART_LAYOUT_H

#include "datum/include/datum/extent.h"
#include "rgw_cksum.h"

#include <cstdint>
#include <expected>
#include <map>
#include <optional>
#include <string>
#include <vector>

namespace rgw::multipart {

extern const char layout_attribute[];

// Observable upload facts survive changes to physical stripes and part objects.
struct completed_part final
{
  std::uint32_t number = 0;
  std::uint64_t size = 0;
  std::optional<rgw::cksum::Cksum> checksum;

  void encode(buffer::list& encoded) const;
  void decode(buffer::list::const_iterator& position);

};
WRITE_CLASS_ENCODER(completed_part)

struct completed_layout final
{
  std::vector<completed_part> parts;

public:
  // Validate ordered native part identities and checked logical size.
  std::uint64_t byte_size() const;
  auto extent(std::uint32_t number) const
    -> std::optional<ceph::salad::datum::byte_extent>;

  void encode(buffer::list& encoded) const;
  void decode(buffer::list::const_iterator& position);

};
WRITE_CLASS_ENCODER(completed_layout)

auto read_layout(const std::map<std::string, buffer::list>& attrs)
  -> std::expected<std::optional<completed_layout>, int>;

// The initial native view supports untransformed bytes. Never apply plaintext
// offsets to a compressed or encrypted stream.
int check_layout(const completed_layout& layout,
                 const std::map<std::string, buffer::list>& attrs,
                 std::optional<std::uint64_t> available_size);

int map_part_range(ceph::salad::datum::byte_extent part, std::int64_t& first,
                   std::int64_t& last);

} // namespace rgw::multipart

#endif
