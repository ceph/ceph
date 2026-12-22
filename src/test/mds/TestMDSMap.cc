// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <initializer_list>
#include <string>

#include "gtest/gtest.h"

#include "include/ceph_features.h"
#include "mds/FSMap.h"
#include "mds/MDSMap.h"

namespace {

MDSMap::mds_info_t make_standby(uint64_t id)
{
  const mds_gid_t gid(id);
  MDSMap::mds_info_t info;
  info.global_id = gid;
  info.name = "mds." + std::to_string(gid);
  info.state = MDSMap::STATE_STANDBY;
  info.compat = MDSMap::get_compat_set_default();
  return info;
}

max_mds_bitset_t make_mask(std::initializer_list<mds_rank_t> ranks)
{
  max_mds_bitset_t mask;
  for (auto r : ranks) {
    mask.set(r);
  }
  return mask;
}

} // namespace

/*
 * A file system with max_mds = 3 and three active ranks, with daemon
 * GIDs 100, 101 and 102 for ranks 0, 1 and 2.
 */
class MDSMapTest : public ::testing::Test {
protected:
  FSMap fsmap;
  fs_cluster_id_t fscid = FS_CLUSTER_ID_NONE;

  void SetUp() override {
    auto fs = fsmap.create_filesystem("a", 1, 2, CEPH_FEATURES_ALL, false);
    fscid = fsmap.commit_filesystem(FS_CLUSTER_ID_NONE, std::move(fs)).get_fscid();
    fsmap.modify_filesystem(fscid, [](auto&& fs) {
      fs.get_mds_map().set_max_mds(3);
    });
    for (mds_rank_t r = 0; r < 3; ++r) {
      const mds_gid_t gid = mds_gid_t(100 + r);
      fsmap.insert(make_standby(gid));
      fsmap.promote(gid, fscid, r);
      fsmap.modify_daemon(gid, [](auto& info) {
        info.state = MDSMap::STATE_ACTIVE;
      });
    }
    fsmap.sanity();
  }

  const MDSMap& mdsmap() const {
    return fsmap.get_filesystem(fscid).get_mds_map();
  }

  void set_state(uint64_t gid, MDSMap::DaemonState s) {
    fsmap.modify_daemon(mds_gid_t(gid), [s](auto& info) { info.state = s; });
  }
};

TEST_F(MDSMapTest, ActiveImportRankEmptyMask)
{
  EXPECT_EQ(MDS_RANK_NONE,
            mdsmap().get_active_import_rank(make_mask({}), 1));
  EXPECT_EQ(MDS_RANK_NONE,
            mdsmap().get_active_import_rank(make_mask({}), MDS_RANK_NONE));
}

TEST_F(MDSMapTest, ActiveImportRankPreferInMask)
{
  // the preferred rank fits: it comes before a lower rank of the mask
  EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({1, 2}), 2));
  EXPECT_EQ(0, mdsmap().get_active_import_rank(make_mask({0, 1, 2}), 0));
  EXPECT_EQ(1, mdsmap().get_active_import_rank(make_mask({0, 1, 2}), 1));
}

TEST_F(MDSMapTest, ActiveImportRankPreferNotInMask)
{
  // the lowest rank of the mask that fits
  EXPECT_EQ(1, mdsmap().get_active_import_rank(make_mask({1, 2}), 0));
  EXPECT_EQ(1,
            mdsmap().get_active_import_rank(make_mask({1, 2}), MDS_RANK_NONE));
}

TEST_F(MDSMapTest, ActiveImportRankAtOrAboveMaxMds)
{
  // max_mds is 3: ranks 3 and 255 do not count
  EXPECT_EQ(MDS_RANK_NONE,
            mdsmap().get_active_import_rank(make_mask({3, 255}), 3));
  EXPECT_EQ(2, mdsmap().get_active_import_rank(make_mask({2, 3}), 3));
  // rank 2 is active, but max_mds is 2
  fsmap.modify_filesystem(fscid, [](auto&& fs) {
    fs.get_mds_map().set_max_mds(2);
  });
  EXPECT_EQ(1, mdsmap().get_active_import_rank(make_mask({1, 2}), 2));
  EXPECT_EQ(MDS_RANK_NONE,
            mdsmap().get_active_import_rank(make_mask({2}), 2));
}

TEST_F(MDSMapTest, ActiveImportRankNotActive)
{
  // a rank in up:stopping does not take metadata
  set_state(102, MDSMap::STATE_STOPPING);
  EXPECT_EQ(1, mdsmap().get_active_import_rank(make_mask({1, 2}), 2));
  // the lowest rank of the mask is not active: the next rank fits
  set_state(102, MDSMap::STATE_ACTIVE);
  set_state(101, MDSMap::STATE_REJOIN);
  EXPECT_EQ(2,
            mdsmap().get_active_import_rank(make_mask({1, 2}), MDS_RANK_NONE));
  // no rank of the mask is active
  set_state(102, MDSMap::STATE_STOPPING);
  EXPECT_EQ(MDS_RANK_NONE,
            mdsmap().get_active_import_rank(make_mask({1, 2}), 2));
  EXPECT_EQ(0,
            mdsmap().get_active_import_rank(make_mask({0, 1, 2}), 2));
}
