// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// include/ceph_features_ext.h in a build that fills
// include/ceph_release_local.h.  This is its own test program: the
// registry's inline functions differ from those of every other program,
// which sees that header empty.

#define CEPH_FEATURES_EXT_SKIP_LOCAL_HOOK

// DEV_TEST_A backported to umbrella.  DEV_TEST_B, which needs it, stays
// in vampire.
#define CEPH_FEATURES_EXT_LOCAL_RELEASES(X) \
  X(DEV_TEST_A, umbrella)

// two vendor rows in the test block (word 63)
#define CEPH_FEATURES_EXT_VENDOR_LIST(X)                              \
  X(4032, DEV_VENDOR_A, "dev_vendor_a", OSD, umbrella)                \
  X(4033, DEV_VENDOR_B, "dev_vendor_b", CLIENT | OSD, UNRELEASED)

#include "include/ceph_features_ext.h"

#include "gtest/gtest.h"

using ceph::feature_set_t;
using ceph::features_ext::UNRELEASED;

TEST(features_ext_local, releases)
{
  EXPECT_EQ(ceph_release_t::umbrella,
            ceph_feature_ext_release(CEPH_FEATURE_EXT_DEV_TEST_A));
  EXPECT_EQ(ceph_release_t::vampire,
            ceph_feature_ext_release(CEPH_FEATURE_EXT_DEV_TEST_B));
  EXPECT_EQ(ceph_release_t::umbrella,
            ceph_feature_ext_release(CEPH_FEATURE_EXT_DEV_VENDOR_A));
  EXPECT_EQ(UNRELEASED,
            ceph_feature_ext_release(CEPH_FEATURE_EXT_DEV_VENDOR_B));
  EXPECT_EQ(ceph_release_t::unknown, ceph_feature_ext_release(4034));

  EXPECT_EQ(4032u, CEPH_FEATURE_EXT_DEV_VENDOR_A);
  EXPECT_STREQ("dev_vendor_a",
               ceph_feature_ext_name(CEPH_FEATURE_EXT_DEV_VENDOR_A));
  EXPECT_STREQ("dev_vendor_b",
               ceph_feature_ext_name(CEPH_FEATURE_EXT_DEV_VENDOR_B));
  EXPECT_EQ(nullptr, ceph_feature_ext_name(4034));
}

TEST(features_ext_local, advertised)
{
  EXPECT_EQ(feature_set_t{},
            ceph_features_ext_of_release(ceph_release_t::tentacle));
  EXPECT_EQ((feature_set_t{CEPH_FEATURE_EXT_DEV_TEST_A,
                           CEPH_FEATURE_EXT_DEV_VENDOR_A}),
            ceph_features_ext_of_release(ceph_release_t::umbrella));
  EXPECT_EQ((feature_set_t{CEPH_FEATURE_EXT_DEV_TEST_A,
                           CEPH_FEATURE_EXT_DEV_TEST_B,
                           CEPH_FEATURE_EXT_DEV_VENDOR_A}),
            ceph_features_ext_of_release(ceph_release_t::vampire));
  EXPECT_EQ((feature_set_t{CEPH_FEATURE_EXT_DEV_TEST_A,
                           CEPH_FEATURE_EXT_DEV_TEST_B,
                           CEPH_FEATURE_EXT_DEV_VENDOR_A,
                           CEPH_FEATURE_EXT_DEV_VENDOR_B}),
            ceph_features_ext_of_release(UNRELEASED));

  const auto& supported = ceph_features_ext_supported();
  EXPECT_EQ(ceph_features_ext_of_release(ceph::features_ext::build_release),
            supported);
  if (ceph::features_ext::build_release >= ceph_release_t::umbrella) {
    EXPECT_TRUE(HAVE_FEATURE_EXT(supported, DEV_VENDOR_A));
  }
  EXPECT_FALSE(HAVE_FEATURE_EXT(supported, DEV_VENDOR_B));
}

TEST(features_ext_local, required)
{
  using ceph::features_ext::CLIENT;
  using ceph::features_ext::MON;
  using ceph::features_ext::OSD;
  EXPECT_EQ(feature_set_t{},
            ceph_features_ext_required_by_release(ceph_release_t::tentacle,
                                                  OSD));
  EXPECT_EQ(feature_set_t{CEPH_FEATURE_EXT_DEV_VENDOR_A},
            ceph_features_ext_required_by_release(ceph_release_t::umbrella,
                                                  OSD));
  EXPECT_EQ(feature_set_t{},
            ceph_features_ext_required_by_release(ceph_release_t::vampire,
                                                  CLIENT));
  EXPECT_EQ(feature_set_t{CEPH_FEATURE_EXT_DEV_VENDOR_B},
            ceph_features_ext_required_by_release(UNRELEASED, CLIENT));
  EXPECT_EQ((feature_set_t{CEPH_FEATURE_EXT_DEV_VENDOR_A,
                           CEPH_FEATURE_EXT_DEV_VENDOR_B}),
            ceph_features_ext_required_by_release(UNRELEASED, OSD));
  EXPECT_EQ(feature_set_t{},
            ceph_features_ext_required_by_release(UNRELEASED, MON));
}
