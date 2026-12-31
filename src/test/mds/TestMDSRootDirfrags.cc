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

/*
 * Tests for the incompat feature of a fragmented root directory.
 */

#include <string>
#include <utility>

#include "gtest/gtest.h"

#include "include/CompatSet.h"
#include "include/ceph_features.h"
#include "include/ceph_fs.h"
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

/*
 * The incompat feature 13 ("fragmented root directory") protects a file
 * system whose root directory can have dirfrags on ranks other than the
 * root rank. A daemon without the feature must not take a rank of such a
 * file system.
 */
CompatSet compat_without_root_dirfrags()
{
  CompatSet c = MDSMap::get_compat_set_default();
  c.incompat.remove(MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS);
  return c;
}

} // namespace

class RootDirfragsCompatTest : public ::testing::Test {
protected:
  FSMap fsmap;
  fs_cluster_id_t fscid = FS_CLUSTER_ID_NONE;

  // Create a file system with max_mds = `max_mds`, and give ranks 0 to
  // `nranks - 1` to active daemons with the GIDs 100, 101, ... The daemons
  // have the compat set of the file system.
  void make_fs(int max_mds, int nranks, bool with_root_dirfrags) {
    auto fs = fsmap.create_filesystem("a", 1, 2, CEPH_FEATURES_ALL, false);
    fscid = fsmap.commit_filesystem(FS_CLUSTER_ID_NONE, std::move(fs)).get_fscid();
    fsmap.modify_filesystem(fscid, [=](auto&& fs) {
      fs.get_mds_map().set_max_mds(max_mds);
      if (!with_root_dirfrags)
        fs.get_mds_map().compat = compat_without_root_dirfrags();
    });
    for (mds_rank_t r = 0; r < nranks; ++r) {
      const mds_gid_t gid = mds_gid_t(100 + r);
      insert_standby(gid, mdsmap().compat);
      fsmap.promote(gid, fscid, r);
      fsmap.modify_daemon(gid, [](auto& info) {
        info.state = MDSMap::STATE_ACTIVE;
      });
    }
    fsmap.sanity();
  }

  void insert_standby(uint64_t gid, const CompatSet& compat) {
    MDSMap::mds_info_t info = make_standby(gid);
    info.compat = compat;
    fsmap.insert(info);
  }

  const Filesystem& fs() const {
    return fsmap.get_filesystem(fscid);
  }
  const MDSMap& mdsmap() const {
    return fs().get_mds_map();
  }
  bool fs_has_feature() const {
    return mdsmap().compat.incompat.contains(MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS);
  }
  // The GID of the standby that the monitor selects for a rank, or 0.
  uint64_t selected_standby() const {
    const auto* info = fsmap.get_available_standby(fs());
    return info ? uint64_t(info->global_id) : 0;
  }
};

TEST(MDSRootDirfragsCompat, FeatureIsInDefaultAndAllSets)
{
  EXPECT_EQ(13u, MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS.id);
  EXPECT_TRUE(MDSMap::get_compat_set_default().incompat.contains(
      MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS));
  EXPECT_TRUE(MDSMap::get_compat_set_all().incompat.contains(
      MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS));
  // Feature 13 must not reuse the bit of an earlier feature.
  EXPECT_FALSE(compat_without_root_dirfrags().incompat.contains(13));
  EXPECT_TRUE(compat_without_root_dirfrags().incompat.contains(
      MDS_FEATURE_INCOMPAT_QUIESCE_SUBVOLUMES));
}

TEST(MDSRootDirfragsCompat, FeatureIsNotInOldDaemonSets)
{
  EXPECT_FALSE(MDSMap::get_compat_set_base().incompat.contains(
      MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS));
  EXPECT_FALSE(MDSMap::get_compat_set_v16_2_4().incompat.contains(
      MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS));
}

TEST(MDSRootDirfragsCompat, NewFilesystemHasFeature)
{
  FSMap fsmap;
  EXPECT_TRUE(fsmap.get_default_compat().incompat.contains(
      MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS));
  auto fs = fsmap.create_filesystem("a", 1, 2, CEPH_FEATURES_ALL, false);
  EXPECT_TRUE(fs.get_mds_map().compat.incompat.contains(
      MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS));
}

TEST_F(RootDirfragsCompatTest, StandbyWithoutFeatureIsNotSelected)
{
  make_fs(3, 3, true);
  ASSERT_FALSE(fs().is_upgradeable());
  insert_standby(200, compat_without_root_dirfrags());
  EXPECT_EQ(0u, selected_standby());

  // A standby with the feature is selected.
  insert_standby(201, MDSMap::get_compat_set_default());
  EXPECT_EQ(201u, selected_standby());
}

TEST_F(RootDirfragsCompatTest, StandbyWithoutFeatureIsNotSelectedWhenUpgradeable)
{
  // An upgradeable file system does not lose a feature.
  make_fs(1, 0, true);
  ASSERT_TRUE(fs().is_upgradeable());
  insert_standby(200, compat_without_root_dirfrags());
  EXPECT_EQ(0u, selected_standby());
}

TEST_F(RootDirfragsCompatTest, StandbyWithFeatureIsNotSelectedWhenNotUpgradeable)
{
  make_fs(3, 3, false);
  ASSERT_FALSE(fs_has_feature());
  ASSERT_FALSE(fs().is_upgradeable());
  insert_standby(200, MDSMap::get_compat_set_default());
  EXPECT_EQ(0u, selected_standby());

  // A standby with the same compat set as the file system is selected.
  insert_standby(201, compat_without_root_dirfrags());
  EXPECT_EQ(201u, selected_standby());
  EXPECT_FALSE(fs_has_feature());
}

TEST_F(RootDirfragsCompatTest, StandbyWithFeatureIsSelectedWhenOneRankIsIn)
{
  // With max_mds = 1 and no standby-replay, the file system is
  // upgradeable.
  make_fs(1, 1, false);
  ASSERT_TRUE(fs().is_upgradeable());
  insert_standby(200, MDSMap::get_compat_set_default());
  EXPECT_EQ(200u, selected_standby());
}

TEST_F(RootDirfragsCompatTest, PromoteMergesFeatureWhenUpgradeable)
{
  make_fs(1, 0, false);
  ASSERT_FALSE(fs_has_feature());
  ASSERT_TRUE(fs().is_upgradeable());
  insert_standby(200, MDSMap::get_compat_set_default());
  ASSERT_EQ(200u, selected_standby());

  fsmap.promote(mds_gid_t(200), fscid, 0);
  EXPECT_TRUE(fs_has_feature());
  // The file system takes the compat set of the daemon.
  EXPECT_EQ(0, mdsmap().compat.compare(
      mdsmap().get_info_gid(mds_gid_t(200)).compat));
  fsmap.sanity();

  // Now a standby without the feature cannot take a rank.
  fsmap.modify_daemon(mds_gid_t(200), [](auto& info) {
    info.state = MDSMap::STATE_ACTIVE;
  });
  insert_standby(201, compat_without_root_dirfrags());
  EXPECT_EQ(0u, selected_standby());
}

/*
 * The stored default compat set of an upgraded cluster does not have
 * feature 13. "fs reset" keeps the metadata pool, so it keeps the feature
 * of the file system. A standby without the feature must not take rank 0
 * after the reset.
 */
TEST_F(RootDirfragsCompatTest, ResetKeepsFeature)
{
  make_fs(1, 0, true);
  ASSERT_TRUE(fs_has_feature());
  fsmap.get_default_compat().incompat.remove(
      MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS);

  fsmap.reset_filesystem(fscid);
  EXPECT_TRUE(fs_has_feature());
  EXPECT_EQ(1u, mdsmap().get_num_in_mds());
  EXPECT_TRUE(mdsmap().is_failed(mds_rank_t(0)));
  fsmap.sanity();

  insert_standby(200, compat_without_root_dirfrags());
  EXPECT_EQ(0u, selected_standby());
  insert_standby(201, MDSMap::get_compat_set_default());
  EXPECT_EQ(201u, selected_standby());
}

TEST_F(RootDirfragsCompatTest, ResetDoesNotAddFeature)
{
  make_fs(1, 0, false);
  ASSERT_FALSE(fs_has_feature());
  fsmap.get_default_compat().incompat.remove(
      MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS);

  fsmap.reset_filesystem(fscid);
  EXPECT_FALSE(fs_has_feature());
  fsmap.sanity();
}

/*
 * "fs new --recover" has no old map: it copies the stored default compat
 * set only. In an upgraded cluster the file system has no feature 13
 * until a daemon of this release takes rank 0.
 */
TEST(MDSRootDirfragsCompat, RecoverCopiesDefaultSet)
{
  FSMap fsmap;
  fsmap.get_default_compat().incompat.remove(
      MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS);
  auto fs = fsmap.create_filesystem("a", 1, 2, CEPH_FEATURES_ALL, true);
  EXPECT_FALSE(fs.get_mds_map().compat.incompat.contains(
      MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS));
}
