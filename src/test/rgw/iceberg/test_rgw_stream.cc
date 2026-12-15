// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <gtest/gtest.h>

#include "common/Formatter.h"
#include "rgw/iceberg/rgw_stream_types.h"

using namespace rgw::iceberg;

namespace {

template <typename T>
void check_denc_roundtrip() {
  auto instances = T::generate_test_instances();
  ASSERT_FALSE(instances.empty());
  for (const auto& orig : instances) {
    ceph::buffer::list bl;
    encode(orig, bl);
    T decoded;
    auto it = bl.cbegin();
    decode(decoded, it);
    EXPECT_TRUE(it.end());

    std::unique_ptr<ceph::Formatter> f1(ceph::Formatter::create("json"));
    std::unique_ptr<ceph::Formatter> f2(ceph::Formatter::create("json"));
    f1->open_object_section("obj");
    orig.dump(f1.get());
    f1->close_section();
    f2->open_object_section("obj");
    decoded.dump(f2.get());
    f2->close_section();

    std::ostringstream s1, s2;
    f1->flush(s1);
    f2->flush(s2);
    EXPECT_EQ(s1.str(), s2.str());
  }
}

} // namespace

TEST(RgwStreamTypes, DencRoundTrips) {
  check_denc_roundtrip<SegmentRef>();
  check_denc_roundtrip<StreamRecord>();
  check_denc_roundtrip<VisibleRecord>();
  check_denc_roundtrip<WatermarkRecord>();
  check_denc_roundtrip<FlushStateRecord>();
  check_denc_roundtrip<ReadSessionRecord>();
}

TEST(RgwStreamTypes, VisibleRecordFitsPercolatorShortValue) {
  // VisibleRecord must stay well below Percolator's 256-byte inline short value limit.
  for (const auto& v : VisibleRecord::generate_test_instances()) {
    ceph::buffer::list bl;
    encode(v, bl);
    EXPECT_LT(bl.length(), 256U);
  }
}

TEST(RgwStreamTypes, KeyAndOidFormatting) {
  EXPECT_EQ(stream_shard_oid("tbl-1", 3), "st.tbl-1.3");
  EXPECT_EQ(stream_segment_oid("tbl-1", "s-1", 0), "seg.tbl-1.s-1.00000000");
  EXPECT_EQ(stream_segment_oid("tbl-1", "s-1", 26), "seg.tbl-1.s-1.0000001a");
  EXPECT_EQ(read_session_oid("tbl-1"), "rs.tbl-1");
  EXPECT_EQ(stream_record_key("s-1"), "s/s-1");
  EXPECT_EQ(visible_key("s-1"), "v/s-1");
  EXPECT_EQ(watermark_key("s-1"), "w/s-1");
  EXPECT_EQ(flush_state_key(), "f");
  EXPECT_EQ(read_session_key("sess-9"), "r/sess-9");

  // Deterministic shard hashing across calls & within [0, num_shards).
  uint32_t s = stream_shard_for("stream-abc", 8);
  EXPECT_LT(s, 8U);
  EXPECT_EQ(s, stream_shard_for("stream-abc", 8));
  EXPECT_EQ(stream_shard_for("stream-abc", 1), 0U);
}

TEST(RgwStreamTypes, StreamTypeParsing) {
  StreamType t;
  EXPECT_TRUE(stream_type_from_str("DEFAULT", t));
  EXPECT_EQ(t, StreamType::DEFAULT);
  EXPECT_TRUE(stream_type_from_str("COMMITTED", t));
  EXPECT_EQ(t, StreamType::COMMITTED);
  EXPECT_TRUE(stream_type_from_str("PENDING", t));
  EXPECT_EQ(t, StreamType::PENDING);
  EXPECT_TRUE(stream_type_from_str("BUFFERED", t));
  EXPECT_EQ(t, StreamType::BUFFERED);
  EXPECT_FALSE(stream_type_from_str("INVALID", t));
}
