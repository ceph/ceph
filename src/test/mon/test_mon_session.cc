// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "gtest/gtest.h"
#include <filesystem>
#include <memory>
#include "mon/MonMap.h"
#include "mon/Monitor.h"
#include "mon/MonitorDBStore.h"
#include "mon/Session.h"
#include "msg/Messenger.h"
#include "test/osd/MockConnection.h"

#include "global/global_context.h"
#include "global/global_init.h"
#include "common/common_init.h"
#include "common/ceph_argparse.h"

int main(int argc, char **argv) {
  std::vector<const char*> args(argv, argv+argc);
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

class MonitorSessionTest : public ::testing::Test {
protected:
  std::string store_path;
  std::unique_ptr<MonitorDBStore> store;
  MonMap monmap;
  std::unique_ptr<Messenger> messenger;
  std::unique_ptr<Monitor> mon;

  void SetUp() override {
    char path[] = "/tmp/ceph-mon-session-XXXXXX";
    ASSERT_NE(nullptr, mkdtemp(path));
    store_path = path;
    store = std::make_unique<MonitorDBStore>(store_path);
    std::ostringstream errors;
    ASSERT_EQ(0, store->create_and_open(errors)) << errors.str();

    entity_addr_t addr;
    ASSERT_TRUE(addr.parse("v2:127.0.0.1:3300"));
    entity_addrvec_t addrs;
    addrs.v.push_back(addr);
    monmap.add("a", addrs);

    messenger.reset(Messenger::create_client_messenger(
      g_ceph_context, "mon-session-test"));
    mon = std::make_unique<Monitor>(
      g_ceph_context, "a", store.get(), messenger.get(), nullptr, &monmap);
  }

  void TearDown() override {
    mon.reset();
    messenger.reset();
    if (store) {
      store->close();
      store.reset();
    }
    if (!store_path.empty()) {
      std::filesystem::remove_all(store_path);
    }
  }

  void set_shutdown() {
    mon->state = Monitor::STATE_SHUTDOWN;
  }

  void accept(Connection *con) {
    mon->ms_handle_accept(con);
  }
};

// A client that authenticates while the monitor shuts down has a partial
// MonSession in its connection's priv, and the session holds the connection.
// ms_handle_accept marks such a connection down without registering the
// session. A local mark_down delivers no ms_handle_reset, so unless
// ms_handle_accept drops the priv, neither is ever freed.
TEST_F(MonitorSessionTest, accept_during_shutdown_breaks_session_cycle)
{
  auto con = ceph::make_ref<MockConnection>();
  auto s = new MonSession(con.get());
  con->set_priv(RefCountedPtr{s, false});

  set_shutdown();
  accept(con.get());

  EXPECT_EQ(nullptr, con->get_priv());
}
