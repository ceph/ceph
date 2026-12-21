// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/librbd/test_mock_fixture.h"
#include "test/librbd/test_support.h"
#include "librbd/Utils.h"
#include "librbd/migration/Utils.h"
#include "json_spirit/json_spirit.h"
#include "test/librados_test_stub/MockTestMemIoCtxImpl.h"
#include "test/librados_test_stub/MockTestMemRadosClient.h"
#include "gtest/gtest.h"
#include "gmock/gmock.h"

namespace librbd {
namespace migration {
namespace util {

using ::testing::_;
using ::testing::Invoke;

class TestMockMigrationUtils : public TestMockFixture {
public:
};

TEST_F(TestMockMigrationUtils, GetConfigKeyNameIsOneValue) {
  librados::Rados rados(m_ioctx);
  auto& mock_rados_client = *get_mock_io_ctx(m_ioctx).get_mock_rados_client();

  std::vector<std::string> cmds;
  EXPECT_CALL(mock_rados_client, mon_command(_, _, _, _))
    .WillOnce(Invoke([&cmds](const std::vector<std::string>& cmd,
                             const bufferlist&, bufferlist* outbl,
                             std::string*) {
        cmds = cmd;
        outbl->append("value");
        return 0;
      }));

  const std::string name =
    "rbd/a\\b\", \"prefix\": \"status\", \"format\": \"json";
  std::string value;
  ASSERT_EQ(0, librbd::util::get_config_key(rados, "config://" + name,
                                            &value));
  ASSERT_EQ("value", value);

  ASSERT_EQ(1U, cmds.size());
  json_spirit::mValue cmd_value;
  ASSERT_TRUE(json_spirit::read(cmds[0], cmd_value));
  auto& cmd_obj = cmd_value.get_obj();
  ASSERT_EQ(2U, cmd_obj.size());
  ASSERT_EQ("config-key get", cmd_obj["prefix"].get_str());
  ASSERT_EQ(name, cmd_obj["key"].get_str());
}

TEST_F(TestMockMigrationUtils, GetConfigKeyNameBytes) {
  librados::Rados rados(m_ioctx);
  auto& mock_rados_client = *get_mock_io_ctx(m_ioctx).get_mock_rados_client();

  const std::vector<std::string> names = {
    "rbd/ascii-key",
    "rbd/two-byte-\xc3\xa9",            // U+00E9
    "rbd/three-byte-\xe2\x82\xac",     // U+20AC
    "rbd/four-byte-\xf0\x9f\x98\x80", // U+1F600
    "rbd/not-utf-8-\xff\xc3",
    "rbd/control-\x01\x1f\x7f"};
  for (auto& name : names) {
    std::vector<std::string> cmds;
    EXPECT_CALL(mock_rados_client, mon_command(_, _, _, _))
      .WillOnce(Invoke([&cmds](const std::vector<std::string>& cmd,
                               const bufferlist&, bufferlist* outbl,
                               std::string*) {
          cmds = cmd;
          outbl->append("value");
          return 0;
        }));

    std::string value;
    ASSERT_EQ(0, librbd::util::get_config_key(rados, "config://" + name,
                                              &value));
    ASSERT_EQ(1U, cmds.size());
    // the monitor parses the command with json_spirit
    json_spirit::mValue cmd_value;
    ASSERT_TRUE(json_spirit::read(cmds[0], cmd_value)) << cmds[0];
    auto& cmd_obj = cmd_value.get_obj();
    ASSERT_EQ("config-key get", cmd_obj["prefix"].get_str());
    ASSERT_EQ(name, cmd_obj["key"].get_str());
  }
}

TEST_F(TestMockMigrationUtils, ParseUrl) {
   UrlSpec url_spec;
   ASSERT_EQ(-EINVAL, parse_url(g_ceph_context, "", &url_spec));
   ASSERT_EQ(-EINVAL, parse_url(g_ceph_context, "jttp://google.com/path",
                                &url_spec));
   ASSERT_EQ(-EINVAL, parse_url(g_ceph_context, "http://google.com:absd/path",
                                &url_spec));

   ASSERT_EQ(0, parse_url(g_ceph_context, "ceph.io/path", &url_spec));
   ASSERT_EQ(UrlSpec(URL_SCHEME_HTTP, "ceph.io", "80", "/path"), url_spec);

   ASSERT_EQ(0, parse_url(g_ceph_context, "http://google.com/path", &url_spec));
   ASSERT_EQ(UrlSpec(URL_SCHEME_HTTP, "google.com", "80", "/path"), url_spec);

   ASSERT_EQ(0, parse_url(g_ceph_context, "https://ceph.io/", &url_spec));
   ASSERT_EQ(UrlSpec(URL_SCHEME_HTTPS, "ceph.io", "443", "/"), url_spec);

   ASSERT_EQ(0, parse_url(g_ceph_context,
                          "http://google.com:1234/some/other/path", &url_spec));
   ASSERT_EQ(UrlSpec(URL_SCHEME_HTTP, "google.com", "1234", "/some/other/path"),
             url_spec);

   ASSERT_EQ(0, parse_url(g_ceph_context,
                          "http://1.2.3.4/", &url_spec));
   ASSERT_EQ(UrlSpec(URL_SCHEME_HTTP, "1.2.3.4", "80", "/"), url_spec);
}

} // namespace util
} // namespace migration
} // namespace librbd
