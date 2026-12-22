// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "TestMgr.h"
#include "mgr/PyModuleRegistry.h"
#include "mon/MgrMap.h"

class PyModuleRegistryTest : public CephContextTestHelper {
public:
  LogChannelRef clog;
  std::unique_ptr<PyModuleRegistry> registry;

  void SetUp() override {
    clog = std::make_shared<LogChannel>(cct.get(), nullptr, "cluster");
    registry = std::make_unique<PyModuleRegistry>(clog);
  }

  void TearDown() override {
    registry.reset();
    clog.reset();
  }
};

namespace {
entity_addrvec_t make_addrs(const char *s) {
  entity_addr_t addr;
  EXPECT_TRUE(addr.parse(s, nullptr));
  return entity_addrvec_t(addr);
}

const char *addr1 = "127.0.0.1:6789";
const char *addr2 = "127.0.0.1:6790";
}  // namespace

TEST_F(PyModuleRegistryTest, EmptyRegistry) {
  EXPECT_TRUE(registry->get_modules().empty());
  EXPECT_FALSE(registry->get_module("nonexistent_module"));
  EXPECT_TRUE(registry->get_clients().empty());
  EXPECT_FALSE(registry->have_standby_modules());
  EXPECT_FALSE(registry->is_standby_running());
}

TEST_F(PyModuleRegistryTest, RegisterClientReplace) {
  registry->register_client("other", make_addrs(addr1), false);
  registry->register_client("client", make_addrs(addr1), false);
  registry->register_client("client", make_addrs(addr2), false);
  EXPECT_EQ(registry->get_clients().count("client"), 2u);

  // replace drops all the old registrations of this client, and only those
  registry->register_client("client", make_addrs(addr2), true);
  auto clients = registry->get_clients();
  EXPECT_EQ(clients.count("other"), 1u);
  ASSERT_EQ(clients.count("client"), 1u);
  EXPECT_EQ(clients.find("client")->second, make_addrs(addr2));
}

TEST_F(PyModuleRegistryTest, UnregisterClientMatchesAddrs) {
  registry->register_client("client", make_addrs(addr1), false);
  registry->register_client("client", make_addrs(addr2), false);

  registry->unregister_client("client", make_addrs(addr1));
  auto clients = registry->get_clients();
  ASSERT_EQ(clients.size(), 1u);
  EXPECT_EQ(clients.find("client")->second, make_addrs(addr2));

  // neither an unknown address nor an unknown name removes anything
  registry->unregister_client("client", make_addrs(addr1));
  registry->unregister_client("other", make_addrs(addr2));
  EXPECT_EQ(registry->get_clients().size(), 1u);
}

TEST_F(PyModuleRegistryTest, HandleMgrMapRequestsRestart) {
  // The first map never needs a restart, whatever is enabled in it.
  MgrMap mgr_map;
  mgr_map.epoch = 1;
  mgr_map.modules.insert("balancer");
  EXPECT_FALSE(registry->handle_mgr_map(mgr_map));

  // Same modules.
  mgr_map.epoch++;
  EXPECT_FALSE(registry->handle_mgr_map(mgr_map));

  mgr_map.epoch++;
  mgr_map.modules.insert("prometheus");
  EXPECT_TRUE(registry->handle_mgr_map(mgr_map));

  mgr_map.epoch++;
  mgr_map.force_disabled_modules.insert("balancer");
  EXPECT_TRUE(registry->handle_mgr_map(mgr_map));

  // The changes were remembered.
  mgr_map.epoch++;
  EXPECT_FALSE(registry->handle_mgr_map(mgr_map));
}
