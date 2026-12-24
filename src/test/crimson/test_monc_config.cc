// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <chrono>
#include <map>
#include <memory>
#include <string>

#include <gtest/gtest.h>
#include <seastar/core/sleep.hh>

#include "crimson/common/auth_handler.h"
#include "crimson/mon/MonClient.h"
#include "crimson/net/Messenger.h"
#include "messages/MConfig.h"
#include "test/crimson/gtest_seastar.h"

// An OSD that starts waits for the configuration of the monitors. These are
// the ways in which it can come.
struct monc_config_test_t : public seastar_test_suite_t {
  struct auth_handler_t : public crimson::common::AuthHandler {
    void handle_authentication(const EntityName&,
                               const AuthCapsInfo&) final {}
  };

  auth_handler_t auth_handler;
  crimson::net::MessengerRef msgr;
  std::unique_ptr<crimson::mon::Client> monc;

  seastar::future<> set_up_fut() final {
    msgr = crimson::net::Messenger::create(
      entity_name_t::CLIENT(), "test_monc_config", 1, true);
    monc = std::make_unique<crimson::mon::Client>(*msgr, auth_handler);
    return seastar::now();
  }

  seastar::future<> tear_down_fut() final {
    return monc->stop().then([this] {
      return msgr->shutdown();
    }).then([this] {
      monc.reset();
      msgr = nullptr;
    });
  }

  // as when a message comes from the active monitor
  void config_arrives() {
    std::map<std::string, std::string, std::less<>> config{
      {"osd_max_backfills", "3"}};
    crimson::mon::Client& client = *monc;
    static_cast<crimson::net::Dispatcher&>(client).ms_dispatch(
      crimson::net::ConnectionRef{},
      ceph::make_message<MConfig>(std::move(config)));
    // let the monitor client finish with it
    seastar::sleep(std::chrono::milliseconds(100)).get();
  }
};

TEST_F(monc_config_test_t, waits_until_it_arrives)
{
  run_async([this] {
    auto config = monc->wait_for_config();
    EXPECT_FALSE(config.available());
    config_arrives();
    ASSERT_TRUE(config.available());
    config.get();
  });
}

TEST_F(monc_config_test_t, does_not_wait_if_it_has_arrived)
{
  run_async([this] {
    config_arrives();
    auto config = monc->wait_for_config();
    ASSERT_TRUE(config.available());
    config.get();
  });
}

// the monitor sends it again when someone changes it
TEST_F(monc_config_test_t, arrives_twice)
{
  run_async([this] {
    auto config = monc->wait_for_config();
    config_arrives();
    config_arrives();
    ASSERT_TRUE(config.available());
    config.get();
  });
}
