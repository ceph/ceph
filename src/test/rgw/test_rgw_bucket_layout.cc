// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 */

#include <gtest/gtest.h>
#include "rgw_bucket_layout.h"

using namespace rgw;

namespace {

// the bucket_log_layout codec of the releases before BucketLogType::FIFO
// (v21.2.1 src/rgw/rgw_bucket_layout.cc): the body of a type it does not
// know is skipped on decode and left out on encode
struct v1_log_layout {
  BucketLogType type = BucketLogType::InIndex;
  bucket_index_log_layout in_index;
};

void encode(const v1_log_layout& l, bufferlist& bl)
{
  ENCODE_START(1, 1, bl);
  encode(l.type, bl);
  if (l.type == BucketLogType::InIndex) {
    encode(l.in_index, bl);
  }
  ENCODE_FINISH(bl);
}

void decode(v1_log_layout& l, bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(l.type, bl);
  if (l.type == BucketLogType::InIndex) {
    decode(l.in_index, bl);
  }
  DECODE_FINISH(bl);
}

bucket_log_layout fifo_layout(uint32_t num_shards)
{
  bucket_log_layout l;
  l.type = BucketLogType::FIFO;
  l.fifo.num_shards = num_shards;
  return l;
}

} // anonymous namespace

TEST(BucketLogLayout, FIFORoundTrip)
{
  bufferlist bl;
  encode(fifo_layout(13), bl);

  bucket_log_layout decoded;
  auto p = bl.cbegin();
  decode(decoded, p);
  EXPECT_EQ(BucketLogType::FIFO, decoded.type);
  EXPECT_EQ(13u, decoded.fifo.num_shards);
  EXPECT_EQ(BucketHashType::Mod, decoded.fifo.hash_type);
  EXPECT_TRUE(p.end());
}

TEST(BucketLogLayout, FIFORejectedByVersion1Decoder)
{
  // a version 1 decoder that accepted it would write the bucket back
  // without the FIFO layout, which this decoder can no longer read
  bufferlist bl;
  encode(fifo_layout(7), bl);

  v1_log_layout decoded;
  auto p = bl.cbegin();
  EXPECT_THROW(decode(decoded, p), ceph::buffer::malformed_input);
}

TEST(BucketLogLayout, InIndexAndDeletedReadByVersion1Decoder)
{
  bucket_log_layout in_index;
  in_index.in_index.gen = 3;
  in_index.in_index.layout.num_shards = 11;
  bucket_log_layout deleted;
  deleted.type = BucketLogType::Deleted;

  for (const auto& l : {in_index, deleted}) {
    bufferlist bl;
    encode(l, bl);

    v1_log_layout old;
    auto p = bl.cbegin();
    ASSERT_NO_THROW(decode(old, p));

    bufferlist rewritten;
    encode(old, rewritten);
    bucket_log_layout decoded;
    auto q = rewritten.cbegin();
    ASSERT_NO_THROW(decode(decoded, q));
    EXPECT_EQ(l.type, decoded.type);
    EXPECT_EQ(l.in_index.gen, decoded.in_index.gen);
    EXPECT_EQ(l.in_index.layout, decoded.in_index.layout);
  }
}

TEST(BucketLogLayout, DecodesVersion1FIFO)
{
  const unsigned char v1_fifo[] = {
    0x01, 0x01, 0x0c, 0x00, 0x00, 0x00, // struct_v 1, compat 1, length 12
    0x02,                               // BucketLogType::FIFO
    0x01, 0x01, 0x05, 0x00, 0x00, 0x00, // bucket_fifo_log_layout header
    0x07, 0x00, 0x00, 0x00,             // num_shards
    0x00,                               // BucketHashType::Mod
  };
  bufferlist bl;
  bl.append(reinterpret_cast<const char*>(v1_fifo), sizeof(v1_fifo));

  bucket_log_layout decoded;
  auto p = bl.cbegin();
  decode(decoded, p);
  EXPECT_EQ(BucketLogType::FIFO, decoded.type);
  EXPECT_EQ(7u, decoded.fifo.num_shards);
  EXPECT_TRUE(p.end());
}
