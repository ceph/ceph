// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// Tests of ECCommon::merge_sub_read_reply(), which merges one shard's EC
// sub-read reply into its read op.

#include <cerrno>
#include <list>
#include <map>
#include <ostream>

#include <gtest/gtest.h>

#include "common/dout.h"
#include "common/hobject.h"
#include "include/buffer.h"
#include "osd/ECCommon.h"
#include "osd/ECMsgTypes.h"
#include "osd/ECUtil.h"
#include "osd/osd_types.h"
#include "test/crimson/gtest_seastar.h"

namespace {

using read_request_t = ECCommon::read_request_t;
using read_result_t = ECCommon::read_result_t;
using shard_read_t = ECCommon::shard_read_t;

constexpr unsigned K = 2;
constexpr unsigned M = 1;
constexpr uint64_t CHUNK = 4096;

struct TestDpp : public DoutPrefixProvider {
  std::ostream &gen_prefix(std::ostream &out) const override {
    return out << "test_ec_read_reply ";
  }
  CephContext *get_cct() const override { return nullptr; }
  unsigned get_subsys() const override { return ceph_subsys_osd; }
};

struct ECReadReply : public ::testing::Test {
  const ECUtil::stripe_info_t sinfo{K, M, K * CHUNK};
  const hobject_t hoid{object_t("obj"), "", CEPH_NOSNAP, 0x1234, 1, ""};
  std::map<hobject_t, read_request_t> to_read;
  std::map<hobject_t, read_result_t> complete;
  TestDpp dpp;
  std::list<ECUtil::log_entry_t> debug_log;

  // A fast read of the first chunk of every shard of the given zone, each
  // with some zero padding for decode.
  read_request_t &plan_read(int zone) {
    ECUtil::shard_extent_set_t want(sinfo.get_k_plus_m());
    for (unsigned s = 0; s < K; ++s) {
      want[shard_id_t(s)].insert(0, CHUNK);
    }
    auto [it, inserted] = to_read.emplace(
      hoid,
      read_request_t(want, ECCommon::WantAttrs::No,
                     ECCommon::WantOmapHeader::No, ECCommon::WantOmapKeys::No,
                     "", 0, K * CHUNK));
    EXPECT_TRUE(inserted);
    auto &req = it->second;
    for (unsigned s = 0; s < K + M; ++s) {
      shard_read_t read;
      read.extents.insert(0, CHUNK);
      read.pg_shard = abs_shard(zone, s);
      req.shard_reads[shard_id_t(s)] = read;
      req.zeros_for_decode[shard_id_t(s)].insert(CHUNK, CHUNK);
    }
    return req;
  }

  pg_shard_t abs_shard(int zone, unsigned rel_shard) const {
    const int k_plus_m = K + M;
    return pg_shard_t(10 * zone + rel_shard,
                      shard_id_t(rel_shard + zone * k_plus_m));
  }

  ECSubReadReply data_reply(pg_shard_t from) const {
    ECSubReadReply reply;
    reply.from = from;
    reply.tid = 1;
    ceph::buffer::list bl;
    bl.append_zero(CHUNK);
    reply.buffers_read[hoid].emplace_back(0, bl);
    return reply;
  }

  ECSubReadReply error_reply(pg_shard_t from, int err) const {
    ECSubReadReply reply;
    reply.from = from;
    reply.tid = 1;
    reply.errors[hoid] = err;
    return reply;
  }

  // on the reactor: the crimson dout reads the config of its shard
  void merge(ECSubReadReply reply) {
    seastar_test_suite_t::seastar_env.run([&] {
      ECCommon::merge_sub_read_reply(
        sinfo, false, reply, to_read, complete, debug_log, &dpp);
      return seastar::now();
    });
  }

  const read_result_t &result() const { return complete.at(hoid); }

  bool processed(unsigned rel_shard) const {
    return result().processed_read_requests.contains(shard_id_t(rel_shard));
  }
};

// A reply marks only its own shard's reads as done.
// See: https://tracker.ceph.com/issues/84450
TEST_F(ECReadReply, reply_marks_only_its_own_shard)
{
  plan_read(0);

  merge(data_reply(abs_shard(0, 0)));
  EXPECT_TRUE(processed(0));
  EXPECT_FALSE(processed(1));
  EXPECT_FALSE(processed(2));
  EXPECT_TRUE(result().buffers_read.contains_shard(shard_id_t(0)));

  merge(data_reply(abs_shard(0, 2)));
  EXPECT_TRUE(processed(0));
  EXPECT_FALSE(processed(1));
  EXPECT_TRUE(processed(2));
  EXPECT_EQ(CHUNK, result().processed_read_requests.at(shard_id_t(2)).size());
}

// A failed shard is not done and loses its zero padding.
TEST_F(ECReadReply, error_reply)
{
  auto &req = plan_read(0);

  merge(data_reply(abs_shard(0, 0)));
  merge(error_reply(abs_shard(0, 1), -EIO));
  EXPECT_TRUE(processed(0));
  EXPECT_FALSE(processed(1));
  EXPECT_FALSE(processed(2));
  ASSERT_EQ(1u, result().errors.size());
  EXPECT_EQ(-EIO, result().errors.at(abs_shard(0, 1)));
  EXPECT_FALSE(result().buffers_read.contains_shard(shard_id_t(1)));
  EXPECT_TRUE(req.zeros_for_decode.contains(shard_id_t(0)));
  EXPECT_FALSE(req.zeros_for_decode.contains(shard_id_t(1)));
  EXPECT_TRUE(req.zeros_for_decode.contains(shard_id_t(2)));
}

// A shard with no data for the object is in zero_length_reads.
TEST_F(ECReadReply, zero_length_reply)
{
  plan_read(0);

  ECSubReadReply reply;
  reply.from = abs_shard(0, 1);
  reply.tid = 1;
  reply.buffers_read[hoid];
  merge(std::move(reply));
  EXPECT_TRUE(result().zero_length_reads.contains(shard_id_t(1)));
  EXPECT_FALSE(result().zero_length_reads.contains(shard_id_t(0)));
  EXPECT_TRUE(processed(1));
}

// Second-zone replies are gathered by relative shard.
// See: https://tracker.ceph.com/issues/84448
TEST_F(ECReadReply, second_zone_reply)
{
  plan_read(1);

  merge(data_reply(abs_shard(1, 0)));
  merge(data_reply(abs_shard(1, 2)));
  EXPECT_TRUE(processed(0));
  EXPECT_FALSE(processed(1));
  EXPECT_TRUE(processed(2));
  EXPECT_TRUE(result().buffers_read.contains_shard(shard_id_t(0)));
  EXPECT_FALSE(result().buffers_read.contains_shard(shard_id_t(1)));
  EXPECT_TRUE(result().buffers_read.contains_shard(shard_id_t(2)));
}

TEST_F(ECReadReply, second_zone_error_reply)
{
  auto &req = plan_read(1);

  merge(data_reply(abs_shard(1, 0)));
  merge(error_reply(abs_shard(1, 1), -EIO));
  EXPECT_TRUE(processed(0));
  EXPECT_FALSE(processed(1));
  ASSERT_EQ(1u, result().errors.size());
  // errors keep the absolute shard
  EXPECT_EQ(-EIO, result().errors.at(abs_shard(1, 1)));
  EXPECT_TRUE(req.zeros_for_decode.contains(shard_id_t(0)));
  EXPECT_FALSE(req.zeros_for_decode.contains(shard_id_t(1)));
}

TEST_F(ECReadReply, second_zone_zero_length_reply)
{
  plan_read(1);

  ECSubReadReply reply;
  reply.from = abs_shard(1, 2);
  reply.tid = 1;
  reply.buffers_read[hoid];
  merge(std::move(reply));
  EXPECT_TRUE(result().zero_length_reads.contains(shard_id_t(2)));
  EXPECT_TRUE(processed(2));
}

// A failed shard read again from the other zone: the error keeps the
// failed absolute shard.
TEST_F(ECReadReply, error_then_other_zone_copy)
{
  auto &req = plan_read(0);

  merge(error_reply(abs_shard(0, 1), -EIO));
  EXPECT_FALSE(processed(1));
  req.shard_reads[shard_id_t(1)].pg_shard = abs_shard(1, 1);
  merge(data_reply(abs_shard(1, 1)));
  EXPECT_TRUE(processed(1));
  EXPECT_TRUE(result().buffers_read.contains_shard(shard_id_t(1)));
  ASSERT_EQ(1u, result().errors.size());
  EXPECT_EQ(-EIO, result().errors.at(abs_shard(0, 1)));
}

// A reply for an object whose read was cancelled is dropped.
TEST_F(ECReadReply, cancelled_object)
{
  plan_read(0);
  hobject_t other{object_t("other"), "", CEPH_NOSNAP, 0x5678, 1, ""};

  ECSubReadReply reply = data_reply(abs_shard(0, 0));
  reply.buffers_read[other] = reply.buffers_read[hoid];
  merge(std::move(reply));
  EXPECT_FALSE(complete.contains(other));
  EXPECT_TRUE(processed(0));
}

} // anonymous namespace
