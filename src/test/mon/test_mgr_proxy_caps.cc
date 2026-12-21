// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <map>
#include <string>
#include <vector>

#include "common/ceph_context.h"
#include "auth/Auth.h"
#include "auth/KeyRing.h"
#include "auth/cephx/CephxKeyServer.h"
#include "global/global_context.h"
#include "include/encoding.h"
#include "common/cmdparse.h"
#include "mgr/mgr_commands.h"
#include "mon/MgrProxyCaps.h"
#include "mon/MonCap.h"
#include "mon/MonCommand.h"

#include "gtest/gtest.h"

using std::map;
using std::string;

namespace {

#define FLAG(f) (MonCommand::FLAG_##f)
#define COMMAND(parsesig, helptext, modulename, req_perms) \
  {parsesig, helptext, modulename, req_perms, FLAG(NONE)},
#define COMMAND_WITH_FLAG(parsesig, helptext, modulename, req_perms, flags) \
  {parsesig, helptext, modulename, req_perms, flags},
const std::vector<MonCommand> monitor_commands{
#include "mon/MonCommands.h"
};
#undef COMMAND
#undef COMMAND_WITH_FLAG
#undef FLAG

string prefix_of(const MonCommand& c) {
  return ceph::common::cmddesc_get_prefix(c.cmdstring);
}

const MonCommand py_read{"balancer status", "", "mgr", "r",
                         MonCommand::FLAG_MGR};
const MonCommand py_write{"balancer mode", "", "mgr", "w",
                          MonCommand::FLAG_MGR};
// a built-in manager command published under service "mgr"
const MonCommand builtin_read{"device ls", "", "mgr", "r",
                              MonCommand::FLAG_MGR};

class MgrProxyCaps : public ::testing::Test {
protected:
  KeyRing keyring;
  KeyServer keys{g_ceph_context, &keyring};
  EntityName name;
  entity_addr_t addr;

  void SetUp() override {
    name.from_str("client.foo");
    addr.parse("10.1.2.3");
  }

  // the client's entity in the auth database, with this mgr cap ("" = none)
  void set_mgr_caps(const string& mgr) {
    EntityAuth auth;
    if (!mgr.empty()) {
      ceph::encode(mgr, auth.caps["mgr"]);
    }
    keys.add_auth(name, auth);
  }

  bool capable(const string& mon, const MonCommand& cmd,
               const entity_addr_t& from) {
    MonCap mon_caps;
    EXPECT_TRUE(mon_caps.parse(mon, nullptr)) << mon;
    return mgr_proxy_capable(g_ceph_context, keys, name, mon_caps, cmd,
                             cmd.cmdstring, {}, from);
  }
  bool capable(const string& mon, const MonCommand& cmd) {
    return capable(mon, cmd, addr);
  }
};

} // anonymous namespace

TEST_F(MgrProxyCaps, BlanketMonGrantNeedsTheMgrCap) {
  // not in the auth database
  ASSERT_FALSE(capable("allow r", py_read));

  set_mgr_caps("");
  for (const char *mon : {"allow r", "allow rw", "allow rwx",
                          "allow r fsname=a", "allow r network 10.0.0.0/8",
                          "profile read-only", "profile read-write",
                          "allow r, allow service osd r"}) {
    ASSERT_FALSE(capable(mon, py_read)) << mon;
    ASSERT_FALSE(capable(mon, builtin_read)) << mon;
  }

  set_mgr_caps("allow r");
  ASSERT_TRUE(capable("allow r", py_read));
  ASSERT_TRUE(capable("allow r", builtin_read));
  ASSERT_TRUE(capable("profile read-only", py_read));
  ASSERT_FALSE(capable("allow rw", py_write));

  set_mgr_caps("allow rw");
  ASSERT_TRUE(capable("allow rw", py_write));

  set_mgr_caps("allow *");
  ASSERT_TRUE(capable("allow rw", py_write));
}

TEST_F(MgrProxyCaps, ExplicitMonGrantIsEnough) {
  set_mgr_caps("");
  ASSERT_TRUE(capable("allow *", py_write));
  ASSERT_TRUE(capable("profile mgr", py_write));
  ASSERT_TRUE(capable("allow service mon r, allow service mgr r", py_read));
  ASSERT_TRUE(capable("allow command \"balancer status\"", py_read));
  // the explicit grant must allow the bits itself
  ASSERT_FALSE(capable("allow service mgr r, allow rw", py_write));
  ASSERT_TRUE(capable("allow service mgr r, allow rw", py_read));

  // not even in the auth database
  name.from_str("client.bar");
  ASSERT_TRUE(capable("allow service mgr r", py_read));
  ASSERT_FALSE(capable("allow r", py_read));
}

TEST_F(MgrProxyCaps, MgrCapAsTheManagerChecksIt) {
  // a module's command is service "py", a built-in one service "mgr"
  set_mgr_caps("allow service py r");
  ASSERT_TRUE(capable("allow r", py_read));
  ASSERT_FALSE(capable("allow r", builtin_read));
  set_mgr_caps("allow service mgr r");
  ASSERT_FALSE(capable("allow r", py_read));
  ASSERT_TRUE(capable("allow r", builtin_read));

  // a command grant applies to its own command only
  set_mgr_caps("allow command \"balancer status\"");
  ASSERT_TRUE(capable("allow r", py_read));
  ASSERT_FALSE(capable("allow rw", py_write));

  // the module serving a command is not known here: grants limited to a
  // module, as the rbd profiles are, do not count
  for (const char *mgr : {"allow module balancer r", "profile rbd",
                          "profile rbd pool=a", "profile rbd-read-only"}) {
    set_mgr_caps(mgr);
    ASSERT_FALSE(capable("allow r", py_read)) << mgr;
  }

  // a network-limited manager grant, from the client's address
  set_mgr_caps("allow r network 10.0.0.0/8");
  ASSERT_TRUE(capable("allow r", py_read));
  entity_addr_t elsewhere;
  elsewhere.parse("192.168.1.1");
  ASSERT_FALSE(capable("allow r", py_read, elsewhere));
}

TEST_F(MgrProxyCaps, MgrCapIsReadForEachCommand) {
  set_mgr_caps("allow r");
  ASSERT_TRUE(capable("allow r", py_read));
  set_mgr_caps("");
  ASSERT_FALSE(capable("allow r", py_read));
  set_mgr_caps("allow r");
  ASSERT_TRUE(capable("allow r", py_read));
}

TEST_F(MgrProxyCaps, UnparsableMgrCapAllowsNothing) {
  set_mgr_caps("allow bogus");
  ASSERT_FALSE(capable("allow r", py_read));
}

TEST(MgrCommandForPrefix, ExactPrefixNotTheFirstThatStartsWithIt) {
  const std::vector<MonCommand> cmds{
    {"foo bar name=a,type=CephString", "", "mgr", "r", MonCommand::FLAG_MGR},
    {"foo name=b,type=CephString", "", "mgr", "w", MonCommand::FLAG_MGR},
    {"baz", "", "mgr", "r", MonCommand::FLAG_MGR},
    {"baz", "", "mgr", "w", MonCommand::FLAG_MGR},
  };
  ASSERT_EQ(&cmds[1], mgr_command_for_prefix("foo", cmds));
  ASSERT_EQ(&cmds[0], mgr_command_for_prefix("foo bar", cmds));
  // the first of two descriptions with the same prefix, as the manager runs
  ASSERT_EQ(&cmds[2], mgr_command_for_prefix("baz", cmds));
  // a prefix that only begins a command's prefix names none
  ASSERT_EQ(nullptr, mgr_command_for_prefix("fo", cmds));
  ASSERT_EQ(nullptr, mgr_command_for_prefix("foo b", cmds));
  ASSERT_EQ(nullptr, mgr_command_for_prefix("foo bar name=a", cmds));
}

TEST(MonCommandForPrefix, ExactPrefixNotTheFirstThatStartsWithIt) {
  const std::vector<MonCommand> cmds{
    {"foo info name=id,type=CephOsdName,req=false", "", "foo", "r", 0},
    {"foo in name=ids,type=CephString,n=N", "", "foo", "rw", 0},
  };
  ASSERT_EQ(&cmds[1], mon_command_for_prefix("foo in", cmds, nullptr));
  ASSERT_EQ(&cmds[0], mon_command_for_prefix("foo info", cmds, nullptr));
}

TEST(MonCommandForPrefix, EveryMonitorCommandIsFoundByItsPrefix) {
  for (const auto& expected : monitor_commands) {
    const string prefix = prefix_of(expected);
    const MonCommand *c =
      mon_command_for_prefix(prefix, monitor_commands, nullptr);
    ASSERT_NE(nullptr, c) << prefix;
    EXPECT_EQ(prefix, prefix_of(*c));
    EXPECT_EQ(expected.module, c->module) << prefix;
    EXPECT_EQ(expected.req_perms, c->req_perms) << prefix;
  }
}

TEST(MonCommandForPrefix, PrefixThatNamesNoCommand) {
  const std::vector<MonCommand> cmds{
    {"foo info name=id,type=CephOsdName,req=false", "", "foo", "r", 0},
    {"foo set -- name=x,type=CephString", "", "config", "rw", 0},
  };
  // a description that goes on with words its handler does not compare
  ASSERT_EQ(&cmds[1], mon_command_for_prefix("foo set", cmds, nullptr));
  ASSERT_EQ(&cmds[0], mon_command_for_prefix("foo i", cmds, nullptr));
  ASSERT_EQ(nullptr, mon_command_for_prefix("bar", cmds, nullptr));
}

TEST(MonCommandForPrefix, ManagerCommandOnlyWhenNoMonitorCommandMatches) {
  const std::vector<MonCommand> cmds{
    {"foo destroy-actual name=id,type=CephOsdName", "", "foo", "rw", 0},
  };
  const MonCommand destroy{"foo destroy name=id,type=CephOsdName", "", "foo",
                           "rw", MonCommand::FLAG_MGR};
  const MonCommand bar{"foo bar", "", "foo", "r", MonCommand::FLAG_MGR};
  ASSERT_EQ(&cmds[0], mon_command_for_prefix("foo destroy", cmds, &destroy));
  ASSERT_EQ(&cmds[0],
            mon_command_for_prefix("foo destroy-actual", cmds, &destroy));
  ASSERT_EQ(&bar, mon_command_for_prefix("foo bar", cmds, &bar));
}

TEST(MonCommandForPrefix, EveryManagerBuiltInUnlessAMonitorCommandStartsWithIt) {
  for (const auto& expected : mgr_commands) {
    const string prefix = prefix_of(expected);
    const MonCommand *c = mon_command_for_prefix(
      prefix, monitor_commands, mgr_command_for_prefix(prefix, mgr_commands));
    ASSERT_NE(nullptr, c) << prefix;
    const bool shadowed = std::any_of(
      monitor_commands.begin(), monitor_commands.end(),
      [&](const MonCommand& m) {
        return m.cmdstring.compare(0, prefix.size(), prefix) == 0;
      });
    if (shadowed) {
      EXPECT_FALSE(c->is_mgr()) << prefix;
    } else {
      EXPECT_EQ(&expected, c) << prefix;
    }
  }
}

TEST(MonCommandForPrefix, ShadowedManagerCommandIsNotForwarded) {
  // a monitor cap that names "osd destroy" or "osd purge" as a command, with
  // no osd write grant, must not reach the manager's command, which runs the
  // monitor's "-actual" command as the manager
  for (const string prefix : {"osd destroy", "osd purge"}) {
    const MonCommand *mgr = mgr_command_for_prefix(prefix, mgr_commands);
    ASSERT_NE(nullptr, mgr) << prefix;
    const MonCommand *c = mon_command_for_prefix(prefix, monitor_commands, mgr);
    ASSERT_NE(nullptr, c) << prefix;
    EXPECT_FALSE(c->is_mgr()) << prefix;
    EXPECT_NE(prefix, prefix_of(*c));
  }
}

TEST_F(MgrProxyCaps, ForwardedCommandIsCheckedWithItsOwnBits) {
  // a read command whose prefix begins with the prefix of a write command
  // published after it
  const std::vector<MonCommand> cmds{
    {"orch client-keyring ls name=format,type=CephString,req=false", "", "mgr",
     "r", MonCommand::FLAG_MGR},
    {"orch name=action,type=CephString name=service_name,type=CephString", "",
     "mgr", "w", MonCommand::FLAG_MGR},
  };
  const MonCommand *cmd = mgr_command_for_prefix("orch", cmds);
  ASSERT_NE(nullptr, cmd);
  ASSERT_EQ("w", cmd->req_perms);

  auto capable = [&](const string& mon) {
    MonCap mon_caps;
    EXPECT_TRUE(mon_caps.parse(mon, nullptr)) << mon;
    return mgr_proxy_capable(g_ceph_context, keys, name, mon_caps, *cmd,
                             "orch", {}, addr);
  };
  set_mgr_caps("allow r");
  ASSERT_FALSE(capable("allow r"));
  ASSERT_FALSE(capable("allow service mon r, allow service mgr r"));
  set_mgr_caps("allow rw");
  ASSERT_TRUE(capable("allow rw"));
  ASSERT_TRUE(capable("allow service mon r, allow service mgr rw"));
}
