// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/librbd/test_mock_fixture.h"
#include "test/librbd/test_support.h"
#include "librbd/Utils.h"
#include "librbd/migration/Utils.h"
#include "json_spirit/json_spirit.h"
#include "include/scope_guard.h"
#include "include/stringify.h"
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

TEST_F(TestMockMigrationUtils, GetConfigKeyPrefix) {
  using librbd::util::get_config_key_prefix;
  ASSERT_EQ("rbd/migration/5/default/", get_config_key_prefix(5, ""));
  ASSERT_EQ("rbd/migration/5/namespace/ns1/", get_config_key_prefix(5, "ns1"));
  ASSERT_EQ("", get_config_key_prefix(5, "ns1/default"));
  ASSERT_EQ("", get_config_key_prefix(5, "."));
  ASSERT_EQ("", get_config_key_prefix(5, ".."));
  ASSERT_EQ("", get_config_key_prefix(5, "ns\n1"));
}

TEST_F(TestMockMigrationUtils, GetConfigKeyInPrefix) {
  auto& mock_rados_client = *get_mock_io_ctx(m_ioctx).get_mock_rados_client();
  const std::string name =
    librbd::util::get_config_key_prefix(m_ioctx.get_id(), "") + "s3-access";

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
  ASSERT_EQ(0, librbd::util::get_config_key(m_ioctx, "config://" + name,
                                            &value));
  ASSERT_EQ("value", value);
  ASSERT_EQ(1U, cmds.size());
  json_spirit::mValue cmd_value;
  ASSERT_TRUE(json_spirit::read(cmds[0], cmd_value));
  ASSERT_EQ(name, cmd_value.get_obj()["key"].get_str());
}

TEST_F(TestMockMigrationUtils, GetConfigKeyOutsidePrefix) {
  auto& mock_rados_client = *get_mock_io_ctx(m_ioctx).get_mock_rados_client();
  EXPECT_CALL(mock_rados_client, mon_command(_, _, _, _)).Times(0);

  const int64_t pool_id = m_ioctx.get_id();
  const std::string id = stringify(pool_id);
  for (auto& name : std::vector<std::string>{
         "rbd/s3/my_access_key",
         "rbd/migration/" + id + "/default/",
         "rbd/migration/" + id + "/default/.",
         "rbd/migration/" + id + "/default/..",
         "rbd/migration/" + id + "/default/a/b",
         "rbd/migration/" + id + "/default//a",
         "rbd/migration/" + id + "/default/a\nb",
         "rbd/migration/" + id + "/defaultx/a",
         "rbd/migration/" + id + "/namespace/ns1/a",
         "rbd/migration/0" + id + "/default/a",
         "rbd/migration/" + stringify(pool_id + 1) + "/default/a"}) {
    std::string value;
    ASSERT_EQ(-EPERM, librbd::util::get_config_key(m_ioctx, "config://" + name,
                                                   &value)) << name;
  }
}

TEST_F(TestMockMigrationUtils, GetConfigKeyNamespace) {
  auto& mock_rados_client = *get_mock_io_ctx(m_ioctx).get_mock_rados_client();
  const std::string id = stringify(m_ioctx.get_id());
  librados::IoCtx io_ctx;
  io_ctx.dup(m_ioctx);

  io_ctx.set_namespace("ns1");
  EXPECT_CALL(mock_rados_client, mon_command(_, _, _, _))
    .WillOnce(Invoke([](const std::vector<std::string>&, const bufferlist&,
                        bufferlist* outbl, std::string*) {
        outbl->append("value");
        return 0;
      }));
  std::string value;
  ASSERT_EQ(0, librbd::util::get_config_key(
    io_ctx, "config://rbd/migration/" + id + "/namespace/ns1/key", &value));
  for (auto& name : std::vector<std::string>{
         "rbd/migration/" + id + "/default/key",
         "rbd/migration/" + id + "/namespace/ns/key",
         "rbd/migration/" + id + "/namespace/ns1x/key",
         "rbd/migration/" + id + "/namespace/ns1/a/key"}) {
    ASSERT_EQ(-EPERM, librbd::util::get_config_key(io_ctx, "config://" + name,
                                                   &value)) << name;
  }

  // no name is resolved for a namespace that holds a '/'
  io_ctx.set_namespace("ns1/a");
  ASSERT_EQ(-EPERM, librbd::util::get_config_key(
    io_ctx, "config://rbd/migration/" + id + "/namespace/ns1/a/key", &value));
}

TEST_F(TestMockMigrationUtils, GetConfigKeyAllowAny) {
  auto cct = reinterpret_cast<CephContext*>(m_ioctx.cct());
  cct->_conf.set_val_or_die("rbd_migration_allow_any_config_key", "true");
  auto reset = make_scope_guard([cct] {
      cct->_conf.set_val_or_die("rbd_migration_allow_any_config_key", "false");
    });

  auto& mock_rados_client = *get_mock_io_ctx(m_ioctx).get_mock_rados_client();
  EXPECT_CALL(mock_rados_client, mon_command(_, _, _, _))
    .WillOnce(Invoke([](const std::vector<std::string>&, const bufferlist&,
                        bufferlist* outbl, std::string*) {
        outbl->append("value");
        return 0;
      }));
  std::string value;
  ASSERT_EQ(0, librbd::util::get_config_key(
    m_ioctx, "config://rbd/s3/my_access_key", &value));
  ASSERT_EQ("value", value);
}

TEST_F(TestMockMigrationUtils, ParseUrl) {
   UrlSpec url_spec;
   ASSERT_EQ(-EINVAL, parse_url(g_ceph_context, "", &url_spec));
   ASSERT_EQ(-EINVAL, parse_url(g_ceph_context, "jttp://google.com/path",
                                &url_spec));
   ASSERT_EQ(-EINVAL, parse_url(g_ceph_context, "http://google.com:absd/path",
                                &url_spec));
   ASSERT_EQ(-EINVAL, parse_url(g_ceph_context,
                                "http://ceph.io/path\r\nX-Added: 1",
                                &url_spec));
   ASSERT_EQ(-EINVAL, parse_url(g_ceph_context,
                                "http://ceph.io\r\nX-Added/path",
                                &url_spec));
   ASSERT_EQ(-EINVAL, parse_url(g_ceph_context, "http://ceph.io/pa\tth",
                                &url_spec));
   ASSERT_EQ(-EINVAL, parse_url(g_ceph_context, "http://ceph.io/path\x7f",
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
