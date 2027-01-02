// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/librbd/test_mock_fixture.h"
#include "test/librbd/test_support.h"
#include "test/librados_test_stub/MockTestMemIoCtxImpl.h"
#include "test/librados_test_stub/MockTestMemRadosClient.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/cmdparse.h"
#include "include/rbd_types.h"
#include "include/stringify.h"
#include "librbd/api/Mirror.h"
#include "json_spirit/json_spirit.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"

namespace librbd {
namespace api {

using ::testing::_;
using ::testing::InSequence;
using ::testing::Invoke;
using ::testing::WithArgs;

using ceph::common::cmd_getval;
using ceph::common::cmd_getval_or;
using ceph::common::cmdmap_from_json;

namespace {

// holds quotes, and text that would read as more members of a command if it
// were written between quotes as it is
const std::string QUOTED_VALUE{
  "v\", \"prefix\": \"status\", \"key\": \"other\", \"zz\": \""};
const std::string ESCAPED_VALUE{"a\\b \"c\"\td\ne\x01"};

} // anonymous namespace

class TestMockApiMirror : public TestMockFixture {
public:
  librados::MockTestMemRadosClient& get_mock_rados_client() {
    return *get_mock_io_ctx(m_ioctx).get_mock_rados_client();
  }

  void expect_mon_command(std::string* cmd, const std::string& out, int r) {
    EXPECT_CALL(get_mock_rados_client(), mon_command(_, _, _, _))
      .WillOnce(WithArgs<0, 2>(Invoke(
        [cmd, out, r](const std::vector<std::string>& cmds,
                      bufferlist* out_bl) {
          *cmd = "";
          for (auto& c : cmds) {
            *cmd += c;
          }
          if (out_bl != nullptr) {
            out_bl->append(out);
          }
          return r;
        })));
  }

  // parses a command as the monitor does
  void parse_command(const std::string& cmd, cmdmap_t* cmdmap) {
    std::stringstream ss;
    ASSERT_TRUE(cmdmap_from_json({cmd}, cmdmap, ss))
      << cmd << ": " << ss.str();
  }

  void enable_mirroring() {
    auto mode = cls::rbd::MIRROR_MODE_DISABLED;
    int r = cls_client::mirror_mode_get(&m_ioctx, &mode);
    ASSERT_TRUE(r == 0 || r == -ENOENT);
    if (mode != cls::rbd::MIRROR_MODE_DISABLED) {
      return;
    }
    ASSERT_EQ(0, cls_client::mirror_uuid_set(&m_ioctx, "local-mirror-uuid"));
    ASSERT_EQ(0, cls_client::mirror_mode_set(&m_ioctx,
                                             cls::rbd::MIRROR_MODE_IMAGE));
  }

  void add_peer(const std::string& site_name, std::string* uuid) {
    ASSERT_NO_FATAL_FAILURE(enable_mirroring());
    ASSERT_EQ(0, Mirror<>::peer_site_add(m_ioctx, uuid,
                                         RBD_MIRROR_PEER_DIRECTION_RX,
                                         site_name, "client.peer"));
  }

  std::string peer_config_key(const std::string& uuid) {
    return RBD_MIRROR_PEER_CONFIG_KEY_PREFIX + stringify(m_ioctx.get_id()) +
             "/" + uuid;
  }

  void expect_config_key_set(const std::string& cmd, const std::string& key,
                             const std::string& val) {
    cmdmap_t cmdmap;
    ASSERT_NO_FATAL_FAILURE(parse_command(cmd, &cmdmap));
    EXPECT_EQ(3U, cmdmap.size()) << cmd;
    EXPECT_EQ("config-key set",
              cmd_getval_or<std::string>(cmdmap, "prefix", ""));
    EXPECT_EQ(key, cmd_getval_or<std::string>(cmdmap, "key", ""));
    EXPECT_EQ(val, cmd_getval_or<std::string>(cmdmap, "val", ""));
  }

  void expect_peer_attributes(const std::string& cmd, const std::string& uuid,
                              const Mirror<>::Attributes& attributes) {
    cmdmap_t cmdmap;
    ASSERT_NO_FATAL_FAILURE(parse_command(cmd, &cmdmap));
    EXPECT_EQ(3U, cmdmap.size()) << cmd;
    EXPECT_EQ("config-key set",
              cmd_getval_or<std::string>(cmdmap, "prefix", ""));
    EXPECT_EQ(peer_config_key(uuid),
              cmd_getval_or<std::string>(cmdmap, "key", ""));

    auto val = cmd_getval_or<std::string>(cmdmap, "val", "");
    json_spirit::mValue json_root;
    ASSERT_TRUE(json_spirit::read(val, json_root)) << val;
    Mirror<>::Attributes stored;
    for (auto& pair : json_root.get_obj()) {
      stored[pair.first] = pair.second.get_str();
    }
    EXPECT_EQ(attributes, stored) << val;
  }
};

TEST_F(TestMockApiMirror, SiteNameSet) {
  librados::Rados rados(m_ioctx);

  std::string cmd;
  expect_mon_command(&cmd, "", 0);
  ASSERT_EQ(0, Mirror<>::site_name_set(rados, "site-a"));

  ASSERT_NO_FATAL_FAILURE(expect_config_key_set(
    cmd, RBD_MIRROR_SITE_NAME_CONFIG_KEY, "site-a"));
}

TEST_F(TestMockApiMirror, SiteNameSetQuoted) {
  librados::Rados rados(m_ioctx);

  std::string cmd;
  expect_mon_command(&cmd, "", 0);
  ASSERT_EQ(0, Mirror<>::site_name_set(rados, QUOTED_VALUE));

  ASSERT_NO_FATAL_FAILURE(expect_config_key_set(
    cmd, RBD_MIRROR_SITE_NAME_CONFIG_KEY, QUOTED_VALUE));
}

TEST_F(TestMockApiMirror, SiteNameSetEscaped) {
  librados::Rados rados(m_ioctx);

  std::string cmd;
  expect_mon_command(&cmd, "", 0);
  ASSERT_EQ(0, Mirror<>::site_name_set(rados, ESCAPED_VALUE));

  ASSERT_NO_FATAL_FAILURE(expect_config_key_set(
    cmd, RBD_MIRROR_SITE_NAME_CONFIG_KEY, ESCAPED_VALUE));
}

TEST_F(TestMockApiMirror, SiteNameGet) {
  librados::Rados rados(m_ioctx);

  std::string cmd;
  expect_mon_command(&cmd, "site-a", 0);
  std::string site_name;
  ASSERT_EQ(0, Mirror<>::site_name_get(rados, &site_name));
  ASSERT_EQ("site-a", site_name);

  cmdmap_t cmdmap;
  ASSERT_NO_FATAL_FAILURE(parse_command(cmd, &cmdmap));
  EXPECT_EQ(2U, cmdmap.size()) << cmd;
  EXPECT_EQ("config-key get",
            cmd_getval_or<std::string>(cmdmap, "prefix", ""));
  EXPECT_EQ(RBD_MIRROR_SITE_NAME_CONFIG_KEY,
            cmd_getval_or<std::string>(cmdmap, "key", ""));
}

TEST_F(TestMockApiMirror, PeerSiteSetAttributes) {
  std::string uuid;
  ASSERT_NO_FATAL_FAILURE(add_peer("site-attributes", &uuid));

  Mirror<>::Attributes attributes{
    {"key", "AQBzaXRlLWF0dHJpYnV0ZXMta2V5LXRleHQ="},
    {"mon_host",
     "[v2:192.0.2.1:3300/0,v1:192.0.2.1:6789/0],[v2:[2001:db8::1]:3300/0]"}};

  std::string cmd;
  expect_mon_command(&cmd, "", 0);
  ASSERT_EQ(0, Mirror<>::peer_site_set_attributes(m_ioctx, uuid, attributes));

  // the stored value keeps its format
  ASSERT_NO_FATAL_FAILURE(expect_config_key_set(
    cmd, peer_config_key(uuid),
    "{\"key\": \"AQBzaXRlLWF0dHJpYnV0ZXMta2V5LXRleHQ=\", "
    "\"mon_host\": \"[v2:192.0.2.1:3300/0,v1:192.0.2.1:6789/0],"
    "[v2:[2001:db8::1]:3300/0]\"}"));
}

TEST_F(TestMockApiMirror, PeerSiteSetAttributesQuoted) {
  std::string uuid;
  ASSERT_NO_FATAL_FAILURE(add_peer("site-quoted", &uuid));

  Mirror<>::Attributes attributes{
    {"key", QUOTED_VALUE},
    {"mon_host", QUOTED_VALUE}};

  std::string cmd;
  expect_mon_command(&cmd, "", 0);
  ASSERT_EQ(0, Mirror<>::peer_site_set_attributes(m_ioctx, uuid, attributes));

  ASSERT_NO_FATAL_FAILURE(expect_peer_attributes(cmd, uuid, attributes));
}

TEST_F(TestMockApiMirror, PeerSiteSetAttributesEscaped) {
  std::string uuid;
  ASSERT_NO_FATAL_FAILURE(add_peer("site-escaped", &uuid));

  Mirror<>::Attributes attributes{
    {"key", ESCAPED_VALUE},
    {"mon_host", "\\"},
    {ESCAPED_VALUE, "name"}};

  std::string cmd;
  expect_mon_command(&cmd, "", 0);
  ASSERT_EQ(0, Mirror<>::peer_site_set_attributes(m_ioctx, uuid, attributes));

  ASSERT_NO_FATAL_FAILURE(expect_peer_attributes(cmd, uuid, attributes));
}

TEST_F(TestMockApiMirror, PeerSiteGetAttributesQuotedUuid) {
  // a peer list entry may carry any uuid
  std::string cmd;
  expect_mon_command(&cmd, "", 0);
  Mirror<>::Attributes attributes;
  Mirror<>::peer_site_get_attributes(m_ioctx, QUOTED_VALUE, &attributes);

  cmdmap_t cmdmap;
  ASSERT_NO_FATAL_FAILURE(parse_command(cmd, &cmdmap));
  EXPECT_EQ(2U, cmdmap.size()) << cmd;
  EXPECT_EQ("config-key get",
            cmd_getval_or<std::string>(cmdmap, "prefix", ""));
  EXPECT_EQ(peer_config_key(QUOTED_VALUE),
            cmd_getval_or<std::string>(cmdmap, "key", ""));
}

TEST_F(TestMockApiMirror, PeerSiteRemoveQuotedUuid) {
  ASSERT_NO_FATAL_FAILURE(enable_mirroring());

  std::string cmd;
  expect_mon_command(&cmd, "", 0);
  Mirror<>::peer_site_remove(m_ioctx, QUOTED_VALUE);

  cmdmap_t cmdmap;
  ASSERT_NO_FATAL_FAILURE(parse_command(cmd, &cmdmap));
  EXPECT_EQ(2U, cmdmap.size()) << cmd;
  EXPECT_EQ("config-key rm",
            cmd_getval_or<std::string>(cmdmap, "prefix", ""));
  EXPECT_EQ(peer_config_key(QUOTED_VALUE),
            cmd_getval_or<std::string>(cmdmap, "key", ""));
}

TEST_F(TestMockApiMirror, PeerBootstrapCreate) {
  ASSERT_NO_FATAL_FAILURE(enable_mirroring());

  const std::string client_id{"peer \"id\" \\"};
  std::string get_cmd;
  std::string auth_cmd;
  {
    InSequence seq;
    expect_mon_command(&get_cmd, client_id, 0);
    expect_mon_command(&auth_cmd,
                       R"([{"entity": "client.x", "key": "AQBrZXk="}])", 0);
  }

  std::string token;
  ASSERT_EQ(0, Mirror<>::peer_bootstrap_create(m_ioctx, &token));

  cmdmap_t cmdmap;
  ASSERT_NO_FATAL_FAILURE(parse_command(get_cmd, &cmdmap));
  EXPECT_EQ("config-key get",
            cmd_getval_or<std::string>(cmdmap, "prefix", ""));
  EXPECT_EQ(RBD_MIRROR_PEER_CLIENT_ID_CONFIG_KEY,
            cmd_getval_or<std::string>(cmdmap, "key", ""));

  cmdmap.clear();
  ASSERT_NO_FATAL_FAILURE(parse_command(auth_cmd, &cmdmap));
  EXPECT_EQ(4U, cmdmap.size()) << auth_cmd;
  EXPECT_EQ("auth get-or-create",
            cmd_getval_or<std::string>(cmdmap, "prefix", ""));
  EXPECT_EQ("client." + client_id,
            cmd_getval_or<std::string>(cmdmap, "entity", ""));
  EXPECT_EQ("json", cmd_getval_or<std::string>(cmdmap, "format", ""));
  std::vector<std::string> caps;
  ASSERT_TRUE(cmd_getval(cmdmap, "caps", caps));
  EXPECT_EQ((std::vector<std::string>{"mon", "profile rbd-mirror-peer",
                                      "osd", "profile rbd"}),
            caps);

  bufferlist base64_bl;
  base64_bl.append(token);
  bufferlist token_bl;
  token_bl.decode_base64(base64_bl);
  json_spirit::mValue json_root;
  ASSERT_TRUE(json_spirit::read(token_bl.to_str(), json_root))
    << token_bl.to_str();
  auto& json_obj = json_root.get_obj();
  EXPECT_EQ(4U, json_obj.size());
  EXPECT_EQ(client_id, json_obj["client_id"].get_str());
  EXPECT_EQ("AQBrZXk=", json_obj["key"].get_str());
}

TEST_F(TestMockApiMirror, PeerBootstrapCreateToken) {
  ASSERT_NO_FATAL_FAILURE(enable_mirroring());

  std::string get_cmd;
  std::string auth_cmd;
  {
    InSequence seq;
    expect_mon_command(&get_cmd, "rbd-mirror-peer", 0);
    expect_mon_command(&auth_cmd,
                       R"([{"entity": "client.x", "key": "AQBrZXk="}])", 0);
  }

  std::string token;
  ASSERT_EQ(0, Mirror<>::peer_bootstrap_create(m_ioctx, &token));

  bufferlist base64_bl;
  base64_bl.append(token);
  bufferlist token_bl;
  token_bl.decode_base64(base64_bl);
  json_spirit::mValue json_root;
  ASSERT_TRUE(json_spirit::read(token_bl.to_str(), json_root));
  auto& json_obj = json_root.get_obj();

  // the token keeps its format
  EXPECT_EQ("{\"fsid\":\"" + json_obj["fsid"].get_str() + "\","
            "\"client_id\":\"rbd-mirror-peer\","
            "\"key\":\"AQBrZXk=\","
            "\"mon_host\":\"" + json_obj["mon_host"].get_str() + "\"}",
            token_bl.to_str());
}

} // namespace api
} // namespace librbd
