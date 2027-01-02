// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#include "gtest/gtest.h"

#include "include/buffer.h"
#include "rados_model_checksum.h"

static bufferlist encode_checksum_reply(uint32_t count, uint32_t crc)
{
  bufferlist bl;
  encode(count, bl);
  if (count > 0) {
    encode(crc, bl);
  }
  return bl;
}

TEST(RadosModel, read_checksum_matches_empty_read)
{
  bufferlist data;
  auto csum = encode_checksum_reply(0, 0);
  uint32_t decoded = 0xffffffff;
  EXPECT_TRUE(read_checksum_matches(data, 0, csum, &decoded));
  EXPECT_EQ(decoded, 0U);
}

TEST(RadosModel, read_checksum_matches_nonempty_read)
{
  bufferlist data;
  data.append("xyzzy");
  auto csum = encode_checksum_reply(1, data.crc32c(-1));
  uint32_t decoded = 0;
  EXPECT_TRUE(read_checksum_matches(data, 0, csum, &decoded));
  EXPECT_EQ(decoded, data.crc32c(-1));
}

TEST(RadosModel, read_checksum_matches_empty_read_wrong_count)
{
  bufferlist data;
  auto csum = encode_checksum_reply(1, 0);
  EXPECT_FALSE(read_checksum_matches(data, 0, csum));
}

TEST(RadosModel, read_checksum_matches_nonempty_read_wrong_crc)
{
  bufferlist data;
  data.append("xyzzy");
  auto csum = encode_checksum_reply(1, 0);
  EXPECT_FALSE(read_checksum_matches(data, 0, csum));
}