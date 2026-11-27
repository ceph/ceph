// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <stdio.h>

#include <iostream> // for std::cout

#include "global/global_init.h"
#include "common/ceph_argparse.h"
#include "common/ceph_releases.h"
#include "common/ceph_strings.h"
#include "global/global_context.h"
#include "gtest/gtest.h"
#include "include/ceph_features.h"

using namespace std;

TEST(features, release_features)
{
  for (int r = 1; r < CEPH_RELEASE_MAX; ++r) {
    const char *name = ceph_release_name(r);
    ASSERT_NE(string("unknown"), name);
    ASSERT_EQ(ceph_release_t{static_cast<uint8_t>(r)},
	      ceph_release_from_name(name));
    uint64_t features = ceph_release_features(r);
    int rr = ceph_release_from_features(features);
    cout << r << " " << name << " features 0x" << std::hex << features
	 << std::dec << " looks like " << ceph_release_name(rr) << std::endl;
    EXPECT_LE(rr, r);
  }
}

TEST(features, release_from_features) {
  ASSERT_EQ(CEPH_RELEASE_JEWEL, ceph_release_from_features(575862587619852283));
  ASSERT_EQ(CEPH_RELEASE_LUMINOUS,
	    ceph_release_from_features(1152323339925389307));
}

TEST(features, release_server_feature) {
  // a release without its feature here lets OSDs of earlier releases boot
  // once require_osd_release reaches it
  uint64_t previous = 0;
  for (auto r = ceph_release_t::kraken; r <= ceph_release(); ++r) {
    uint64_t f = ceph_release_server_feature(r);
    ASSERT_NE(0u, f) << "no SERVER_* feature for " << r;
    EXPECT_EQ(f, CEPH_FEATURES_ALL & f) << r;
    EXPECT_NE(previous, f) << r;
    previous = f;
  }
  const uint64_t umbrella_osd = CEPH_FEATURES_ALL & ~CEPH_FEATURE_SERVER_VAMPIRE;
  const uint64_t need = ceph_release_server_feature(ceph_release_t::vampire);
  EXPECT_NE(need, umbrella_osd & need);
}

TEST(features, reused_bit_incarnation) {
  // Luminous to Nautilus still advertise bit 54 as OSD_HITSET_GMT, with
  // SERVER_JEWEL and SERVER_MIMIC; the bit's new meaning needs an
  // incarnation that they lack
  const uint64_t nautilus_client = CEPH_FEATUREMASK_SERVER_NAUTILUS | (1ull << 54);
  EXPECT_FALSE(HAVE_FEATURE(nautilus_client, OSD_STRETCH_ZONES));
  EXPECT_TRUE(HAVE_FEATURE(CEPH_FEATURES_ALL, OSD_STRETCH_ZONES));
}

TEST(features, sparse_reads) {
  // an OSD that implements sparse reads advertises the bit
  EXPECT_TRUE(HAVE_FEATURE(CEPH_FEATURES_ALL, SPARSE_READS));

  // bit 55 was retired as HAMMER_0_94_4. It is reused with incarnation 2 (the
  // SERVER_JEWEL marker), matching OSD_STRETCH_ZONES and the other reused bits
  // in this block, so a bare bit 55 without that marker (a pre-Jewel peer that
  // still advertised the old meaning) is not mistaken for sparse read support.
  EXPECT_FALSE(HAVE_FEATURE((1ull << 55), SPARSE_READS));

  // an OSD that predates sparse reads has every feature except this bit. It
  // still has the stretch bit and the umbrella server bit, so only the sparse
  // bit tells it apart from an OSD that supports sparse reads. This is the
  // case the feature bit exists for. Clear only bit 55
  // (CEPH_FEATURE_SPARSE_READS), not the full mask, which shares its
  // incarnation bit (57) with other server features.
  const uint64_t osd_no_sparse = CEPH_FEATURES_ALL & ~CEPH_FEATURE_SPARSE_READS;
  EXPECT_FALSE(HAVE_FEATURE(osd_no_sparse, SPARSE_READS));
  EXPECT_TRUE(HAVE_FEATURE(osd_no_sparse, OSD_STRETCH_ZONES));
  EXPECT_TRUE(HAVE_FEATURE(osd_no_sparse, SERVER_UMBRELLA));
}

int main(int argc, char **argv)
{
  auto args = argv_to_vec(argc, argv);

  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
			 CODE_ENVIRONMENT_UTILITY,
			 CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);

  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
