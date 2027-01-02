// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <gtest/gtest.h>

#include "include/buffer.h"
#include "include/encoding.h"
#include "test/osd/Object.h"

using ceph::buffer::list;

namespace {

list checksum_reply(uint32_t count, std::optional<uint32_t> checksum)
{
  list reply;
  encode(count, reply);
  if (checksum) {
    encode(*checksum, reply);
  }
  return reply;
}

}

// ceph_test_rados's arguments in the thrash workloads: min and max stride
// 1638 and 3276, and no alignment, as on replicated and optimized EC pools.
TEST(RadosModel, AppendToMissingObjectCanBeEmpty)
{
  AppendGenerator gen(0, 0, 1638, 3276, 3);
  uint64_t seqnum = 0;
  for (; seqnum < 1000000; ++seqnum) {
    ContDesc cont(0, 0, seqnum, "");
    if (gen.get_length(cont) == 0) {
      std::map<uint64_t, uint64_t> ranges;
      gen.get_ranges_map(cont, ranges);
      EXPECT_TRUE(ranges.empty());
      break;
    }
  }
  EXPECT_LT(seqnum, 1000000u);
}

// A read of an empty object: the OSD returns no data and a checksum count of
// 0 (seen on teuthology as "checksum ... len=4 ... incorrect, expecting
// 4294967295").
TEST(RadosModel, ChecksumOfEmptyRead)
{
  list empty;
  EXPECT_TRUE(read_checksum_matches(0, checksum_reply(0, std::nullopt), empty));

  list data;
  data.append("x");
  EXPECT_FALSE(read_checksum_matches(0, checksum_reply(0, std::nullopt), data));
  EXPECT_FALSE(read_checksum_matches(0, checksum_reply(0, 0), empty));
}

TEST(RadosModel, ChecksumOfData)
{
  list data;
  data.append("some data");
  uint32_t crc = data.crc32c(-1);
  EXPECT_TRUE(read_checksum_matches(0, checksum_reply(1, crc), data));
  EXPECT_FALSE(read_checksum_matches(0, checksum_reply(1, crc + 1), data));
  EXPECT_FALSE(read_checksum_matches(-EIO, checksum_reply(1, crc), data));
  EXPECT_FALSE(read_checksum_matches(0, checksum_reply(1, std::nullopt), data));
  EXPECT_FALSE(read_checksum_matches(0, list(), data));
  EXPECT_FALSE(read_checksum_matches(0, checksum_reply(2, crc), data));
}
