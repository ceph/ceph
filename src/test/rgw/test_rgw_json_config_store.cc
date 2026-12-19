// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "driver/json_config/store.h"

#include <fstream>
#include <string>
#include <string_view>
#include <system_error>

#include <unistd.h>

#include <gtest/gtest.h>

#include "common/dout.h"
#include "global/global_context.h"
#include "rgw_zone.h"

namespace {

class TempJsonFile {
 public:
  explicit TempJsonFile(std::string_view content)
    : path(::testing::TempDir() + "test_rgw_json_config_store." +
           std::to_string(::getpid()) + "." +
           ::testing::UnitTest::GetInstance()->current_test_info()->name() +
           ".json")
  {
    std::ofstream out(path, std::ios::trunc);
    out << content;
  }
  ~TempJsonFile() { ::unlink(path.c_str()); }

  const std::string& name() const { return path; }

 private:
  std::string path;
};

constexpr std::string_view config_json = R"({
  "zonegroup": {
    "id": "zg1-id",
    "name": "zg1",
    "api_name": "zg1-api"
  },
  "zone": {
    "id": "z1-id",
    "name": "z1"
  },
  "period_config": {
    "bucket_quota": {
      "enabled": true,
      "max_objects": 1000
    }
  }
})";

} // anonymous namespace

TEST(JsonConfigStore, ServesZoneFromFile)
{
  NoDoutPrefix dpp{g_ceph_context, ceph_subsys_rgw};
  TempJsonFile file{config_json};
  auto store = rgw::sal::create_json_config_store(&dpp, file.name());
  ASSERT_TRUE(store);

  RGWZoneParams zone;
  ASSERT_EQ(0, store->read_default_zone(&dpp, null_yield, "", zone, nullptr));
  EXPECT_EQ("z1-id", zone.get_id());
  EXPECT_EQ("z1", zone.get_name());
  EXPECT_EQ("z1.rgw.meta", zone.domain_root.name);

  EXPECT_EQ(0, store->read_zone_by_name(&dpp, null_yield, "z1", zone, nullptr));
  EXPECT_EQ(-ENOENT, store->read_zone_by_name(&dpp, null_yield, "default",
                                              zone, nullptr));
}

TEST(JsonConfigStore, ServesZoneGroupFromFile)
{
  NoDoutPrefix dpp{g_ceph_context, ceph_subsys_rgw};
  TempJsonFile file{config_json};
  auto store = rgw::sal::create_json_config_store(&dpp, file.name());
  ASSERT_TRUE(store);

  RGWZoneGroup zonegroup;
  ASSERT_EQ(0, store->read_default_zonegroup(&dpp, null_yield, "", zonegroup,
                                             nullptr));
  EXPECT_EQ("zg1-id", zonegroup.get_id());
  EXPECT_EQ("zg1", zonegroup.get_name());
  EXPECT_EQ("zg1-api", zonegroup.api_name);
  EXPECT_EQ(rgw_zone_id{"z1-id"}, zonegroup.master_zone);
  EXPECT_EQ(1u, zonegroup.zones.count(rgw_zone_id{"z1-id"}));

  EXPECT_EQ(0, store->read_zonegroup_by_name(&dpp, null_yield, "zg1",
                                             zonegroup, nullptr));
  EXPECT_EQ(-ENOENT, store->read_zonegroup_by_name(&dpp, null_yield, "default",
                                                   zonegroup, nullptr));
}

TEST(JsonConfigStore, ServesPeriodConfigFromFile)
{
  NoDoutPrefix dpp{g_ceph_context, ceph_subsys_rgw};
  TempJsonFile file{config_json};
  auto store = rgw::sal::create_json_config_store(&dpp, file.name());
  ASSERT_TRUE(store);

  RGWPeriodConfig period_config;
  ASSERT_EQ(0, store->read_period_config(&dpp, null_yield, "", period_config));
  EXPECT_TRUE(period_config.quota.bucket_quota.enabled);
  EXPECT_EQ(1000, period_config.quota.bucket_quota.max_objects);
}

TEST(JsonConfigStore, EmptyObjectServesDefaults)
{
  NoDoutPrefix dpp{g_ceph_context, ceph_subsys_rgw};
  TempJsonFile file{"{}"};
  auto store = rgw::sal::create_json_config_store(&dpp, file.name());
  ASSERT_TRUE(store);

  RGWZoneParams zone;
  ASSERT_EQ(0, store->read_default_zone(&dpp, null_yield, "", zone, nullptr));
  EXPECT_EQ("default", zone.get_id());
  EXPECT_EQ("default", zone.get_name());

  RGWZoneGroup zonegroup;
  ASSERT_EQ(0, store->read_default_zonegroup(&dpp, null_yield, "", zonegroup,
                                             nullptr));
  EXPECT_EQ("default", zonegroup.get_id());
  EXPECT_EQ("default", zonegroup.get_name());
  EXPECT_EQ("default-placement", zonegroup.default_placement.name);
}

TEST(JsonConfigStore, RejectsZoneGroupWithAnotherZone)
{
  NoDoutPrefix dpp{g_ceph_context, ceph_subsys_rgw};
  TempJsonFile file{R"({
    "zonegroup": {
      "id": "zg1-id",
      "name": "zg1",
      "master_zone": "z2-id",
      "zones": [{"id": "z2-id", "name": "z2"}]
    },
    "zone": {"id": "z1-id", "name": "z1"}
  })"};
  EXPECT_THROW(rgw::sal::create_json_config_store(&dpp, file.name()),
               std::system_error);
}

TEST(JsonConfigStore, RejectsMalformedFile)
{
  NoDoutPrefix dpp{g_ceph_context, ceph_subsys_rgw};
  TempJsonFile file{"{\"zone\": "};
  EXPECT_THROW(rgw::sal::create_json_config_store(&dpp, file.name()),
               std::system_error);
}
