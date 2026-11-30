// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "gtest/gtest.h"
#include "include/msgr.h"
#include "common/ceph_context.h"
#include "osd/OSD.h"

static boost::intrusive_ptr<CephContext> osd_context(const char *target)
{
  boost::intrusive_ptr<CephContext> cct{
    new CephContext(CEPH_ENTITY_TYPE_OSD), false};
  cct->_conf.set_val_or_die("osd_memory_target", target);
  return cct;
}

TEST(OSDMemoryTargetDefaults, scaled_below_4g_and_restored_above)
{
  auto cct = osd_context("1073741824");  // 1 GiB
  OSD::scale_memory_target_defaults(cct.get(), true);
  // by the square root of 1 GiB / 4 GiB
  EXPECT_EQ(150000u, cct->_conf->osd_target_pg_log_entries_per_osd);
  EXPECT_EQ(1500u, cct->_conf->osd_pg_log_dups_tracked);

  // raising the target at runtime restores them
  cct->_conf.set_val_or_die("osd_memory_target", "4294967296");
  OSD::scale_memory_target_defaults(cct.get(), false);
  EXPECT_EQ(300000u, cct->_conf->osd_target_pg_log_entries_per_osd);
  EXPECT_EQ(3000u, cct->_conf->osd_pg_log_dups_tracked);
}

TEST(OSDMemoryTargetDefaults, unchanged_at_the_default_target)
{
  auto cct = osd_context("4294967296");
  OSD::scale_memory_target_defaults(cct.get(), true);
  EXPECT_EQ(300000u, cct->_conf->osd_target_pg_log_entries_per_osd);
  EXPECT_EQ(3000u, cct->_conf->osd_pg_log_dups_tracked);
}

TEST(OSDMemoryTargetDefaults, explicit_values_are_kept)
{
  auto cct = osd_context("1073741824");
  cct->_conf.set_val_or_die("osd_pg_log_dups_tracked", "3000");  // the default
  OSD::scale_memory_target_defaults(cct.get(), true);
  EXPECT_EQ(150000u, cct->_conf->osd_target_pg_log_entries_per_osd);
  EXPECT_EQ(3000u, cct->_conf->osd_pg_log_dups_tracked);
}
