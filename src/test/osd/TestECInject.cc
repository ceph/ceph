// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <limits>
#include <string>
#include <vector>

#include "common/cmdparse.h"
#include "common/io_exerciser/IoOp.h"
#include "gtest/gtest.h"
#include "osd/ECInject.h"

namespace {

ghobject_t make_obj(const std::string& name, int shard) {
  return ghobject_t(hobject_t(object_t(name), "", CEPH_NOSNAP, 0x1234, 1, ""),
                    ghobject_t::NO_GEN, shard_id_t(shard));
}

// What ceph_test_rados_io_sequence sends for an inject that lasts until it
// is cleared: uint64_t max before inject_until_cleared
const std::vector<uint64_t> until_cleared = {
  std::numeric_limits<uint64_t>::max(),
  ceph::io_exerciser::inject_until_cleared};

// The duration the OSD's injectecreaderr and injectecwriteerr commands see
int64_t osd_duration(uint64_t tool_duration) {
  std::vector<std::string> cmd = {
    "{\"prefix\": \"injectecreaderr\", \"duration\": " +
    std::to_string(tool_duration) + "}"};
  cmdmap_t cmdmap;
  std::stringstream ss;
  ceph_assert(ceph::common::cmdmap_from_json(cmd, &cmdmap, ss));
  return ceph::common::cmd_getval_or<int64_t>(cmdmap, "duration", 1);
}

} // namespace

TEST(ECInject, ReadErrorUntilCleared) {
  for (uint64_t d : until_cleared) {
    for (int type : {0, 1}) {
      ghobject_t o = make_obj(fmt::format("until_cleared_{}_{}", type, d), 1);
      auto test = [&] {
        return type == 0 ? ECInject::test_read_error0(o)
                         : ECInject::test_read_error1(o);
      };
      ECInject::read_error(o, type, 0, osd_duration(d));
      for (int i = 0; i < 3; i++) {
        EXPECT_TRUE(test()) << "duration " << d << " type " << type
                            << " read " << i;
      }
      EXPECT_TRUE(ECInject::clear_read_error(o, type).starts_with("ok"));
      EXPECT_FALSE(test()) << "duration " << d << " type " << type
                           << " after clear";
    }
  }
}

TEST(ECInject, ReadErrorDuration) {
  ghobject_t o = make_obj("duration", 2);
  ECInject::read_error(o, 0, 1, 2);
  EXPECT_FALSE(ECInject::test_read_error0(o));
  EXPECT_TRUE(ECInject::test_read_error0(o));
  EXPECT_TRUE(ECInject::test_read_error0(o));
  EXPECT_FALSE(ECInject::test_read_error0(o));
}

TEST(ECInject, WriteErrorUntilCleared) {
  for (uint64_t d : until_cleared) {
    ghobject_t o = make_obj(fmt::format("write_until_cleared_{}", d), 2);
    ECInject::write_error(o, 0, 0, osd_duration(d));
    std::vector<osd_reqid_t> reqids;
    for (ceph_tid_t tid = 1; tid <= 3; tid++) {
      reqids.emplace_back(entity_name_t::CLIENT(1), 0, tid);
      // The first pass arms the inject for this write; it fails on its retry
      EXPECT_FALSE(ECInject::test_write_error0(o.hobj, reqids.back()));
      ECInject::clear_write_error(o, 1);
    }
    for (const auto& reqid : reqids) {
      EXPECT_TRUE(ECInject::test_write_error0(o.hobj, reqid))
          << "duration " << d << " " << reqid;
    }
    EXPECT_TRUE(ECInject::clear_write_error(o, 0).starts_with("ok"));
    osd_reqid_t after(entity_name_t::CLIENT(1), 0, 4);
    EXPECT_FALSE(ECInject::test_write_error0(o.hobj, after));
    EXPECT_FALSE(ECInject::test_write_error0(o.hobj, after));
  }
}
