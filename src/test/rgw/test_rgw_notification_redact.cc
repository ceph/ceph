// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "gtest/gtest.h"

#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "rgw_pubsub.h"

namespace {

rgw_pubsub_s3_event sample_event()
{
  rgw_pubsub_s3_event event;
  event.x_amz_id_2 = "i0-default-host-zone-zg";
  event.bucket_id = "abc.0123456789abcdef";
  event.sourceIPAddress = "203.0.113.7";
  return event;
}

void apply_conf(bool redact, const char* host_id)
{
  auto& conf = g_ceph_context->_conf;
  conf.set_val_or_die("rgw_notification_redact_cluster_metadata",
                      redact ? "true" : "false");
  if (host_id) {
    conf.set_val_or_die("rgw_notification_host_id", host_id);
  } else {
    conf.set_val_or_die("rgw_notification_host_id", "");
  }
  conf.apply_changes(nullptr);
}

} // namespace

TEST(RGWNotificationRedact, null_context_is_noop)
{
  auto event = sample_event();
  redact_pubsub_event_for_delivery(nullptr, event);
  EXPECT_EQ("i0-default-host-zone-zg", event.x_amz_id_2);
  EXPECT_EQ("abc.0123456789abcdef", event.bucket_id);
  EXPECT_EQ("203.0.113.7", event.sourceIPAddress);
}

TEST(RGWNotificationRedact, default_leaves_fields)
{
  apply_conf(false, nullptr);
  auto event = sample_event();
  redact_pubsub_event_for_delivery(g_ceph_context, event);
  EXPECT_EQ("i0-default-host-zone-zg", event.x_amz_id_2);
  EXPECT_EQ("abc.0123456789abcdef", event.bucket_id);
  EXPECT_EQ("203.0.113.7", event.sourceIPAddress);
}

TEST(RGWNotificationRedact, redact_clears_sensitive_fields)
{
  apply_conf(true, nullptr);
  auto event = sample_event();
  redact_pubsub_event_for_delivery(g_ceph_context, event);
  EXPECT_TRUE(event.x_amz_id_2.empty());
  EXPECT_TRUE(event.bucket_id.empty());
  EXPECT_TRUE(event.sourceIPAddress.empty());
}

TEST(RGWNotificationRedact, host_id_replaces_x_amz_id_2)
{
  apply_conf(false, "public-host-id");
  auto event = sample_event();
  redact_pubsub_event_for_delivery(g_ceph_context, event);
  EXPECT_EQ("public-host-id", event.x_amz_id_2);
  EXPECT_EQ("abc.0123456789abcdef", event.bucket_id);
  EXPECT_EQ("203.0.113.7", event.sourceIPAddress);
}

TEST(RGWNotificationRedact, redact_ignores_host_id)
{
  apply_conf(true, "public-host-id");
  auto event = sample_event();
  redact_pubsub_event_for_delivery(g_ceph_context, event);
  EXPECT_TRUE(event.x_amz_id_2.empty());
}

int main(int argc, char** argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);

  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
