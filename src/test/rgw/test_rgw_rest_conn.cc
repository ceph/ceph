// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_rest_conn.h"

#include "common/ceph_argparse.h"
#include "global/global_init.h"

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/use_future.hpp>

#include <atomic>
#include <map>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

using namespace std;

static constexpr const char* EP1 = "http://127.0.0.1:8000";
static constexpr const char* EP2 = "http://127.0.0.2:8000";
// a refresh only looks up names
static constexpr const char* NAMED_EP1 = "http://localhost:8000";
static constexpr const char* NAMED_EP2 = "http://localhost:8001";

static RGWRESTConn make_conn(const list<string>& endpoints)
{
  return RGWRESTConn(g_ceph_context, "remote-zone", endpoints,
                     RGWAccessKey("access", "secret"), "zonegroup", nullopt);
}

static const ResolvedEndpoint& only_endpoint(const RGWRESTConn& conn)
{
  return conn.get_resolved_endpoints().front();
}

static ceph::real_time last_failure(const ResolvedIPs& ips, const std::string& connect_to)
{
  for (const auto& ip : ips) {
    if (ip.connect_to == connect_to) {
      return ip.last_failure.load();
    }
  }
  return {};
}

class RefreshTest : public ::testing::Test {
protected:
  boost::asio::io_context ctx;

  void refresh(RGWRESTConn& conn) {
    auto done = boost::asio::co_spawn(ctx, conn.refresh(), boost::asio::use_future);
    ctx.run();
    ctx.restart();
    done.get();
  }
  // a refresh publishes only a changed list: add an IP DNS won't return
  static void add_stale_ip(const RGWRESTConn& conn) {
    for (const auto& res_ep : conn.get_resolved_endpoints()) {
      auto ips = std::make_shared<ResolvedIPs>();
      for (const auto& ip : *res_ep.resolved_ips.load()) {
        ips->emplace_back(ip.connect_to).last_failure.store(ip.last_failure.load());
      }
      ips->emplace_back(make_connect_to(res_ep.host, res_ep.port,
                                        boost::asio::ip::make_address("10.0.0.1")));
      const_cast<ResolvedEndpoint&>(res_ep).resolved_ips.store(ips);
    }
  }
  void set_conf(const std::string& key, const std::string& val) {
    std::string old;
    g_conf().get_val(key, &old);
    saved.emplace(key, old);
    g_ceph_context->_conf.set_val_or_die(key, val);
    g_ceph_context->_conf.apply_changes(nullptr);
  }
  void TearDown() override {
    for (const auto& [key, val] : saved) {
      g_ceph_context->_conf.set_val_or_die(key, val);
    }
    g_ceph_context->_conf.apply_changes(nullptr);
  }

private:
  std::map<std::string, std::string> saved;
};

TEST(RGWRESTConn, get_endpoint_uses_resolved_ip)
{
  auto conn = make_conn({EP1});
  ASSERT_EQ(1u, conn.get_endpoint_count());

  RGWEndpoint ep;
  ASSERT_EQ(0, conn.get_endpoint(ep));
  EXPECT_EQ(EP1, ep.get_url());
  EXPECT_EQ("127.0.0.1:8000:127.0.0.1:8000", ep.get_connect_to());
}

TEST(RGWRESTConn, make_connect_to_ipv4)
{
  EXPECT_EQ("zone.example.com:8000:192.0.2.1:8000",
            make_connect_to("zone.example.com", 8000,
                            boost::asio::ip::make_address("192.0.2.1")));
}

TEST(RGWRESTConn, make_connect_to_ipv6)
{
  // libcurl rejects an unbracketed IPv6 address in a CONNECT_TO entry
  EXPECT_EQ("zone.example.com:8000:[2001:db8::1]:8000",
            make_connect_to("zone.example.com", 8000,
                            boost::asio::ip::make_address("2001:db8::1")));
}

TEST(RGWRESTConn, make_connect_to_ipv6_host)
{
  EXPECT_EQ("[2001:db8::1]:8000:[2001:db8::1]:8000",
            make_connect_to("2001:db8::1", 8000,
                            boost::asio::ip::make_address("2001:db8::1")));
}

TEST(RGWRESTConn, ipv6_literal_host_without_brackets)
{
  auto conn = make_conn({"http://[::1]:8000"});
  EXPECT_EQ("::1", only_endpoint(conn).host);
}

TEST(RGWRESTConn, get_endpoint_without_endpoints)
{
  auto conn = make_conn({});

  RGWEndpoint ep;
  EXPECT_EQ(-EINVAL, conn.get_endpoint(ep));
}

TEST(RGWRESTConn, get_endpoint_when_all_ips_are_down)
{
  auto conn = make_conn({EP1, EP2});

  for (size_t i = 0; i < conn.get_endpoint_count(); ++i) {
    RGWEndpoint ep;
    ASSERT_EQ(0, conn.get_endpoint(ep));
    ASSERT_FALSE(ep.get_connect_to().empty());
    conn.set_endpoint_unconnectable(ep);
  }

  RGWEndpoint ep;
  ASSERT_EQ(0, conn.get_endpoint(ep));
  EXPECT_FALSE(ep.get_url().empty());
  // no connect_to hint:
  EXPECT_TRUE(ep.get_connect_to().empty());
}

TEST(RGWRESTConn, set_endpoint_unconnectable_with_unknown_ip)
{
  auto conn = make_conn({EP1});

  // an IP the endpoint no longer resolves to, as after a re-resolution
  RGWEndpoint stale(EP1, "127.0.0.1:8000:10.0.0.1:8000");
  conn.set_endpoint_unconnectable(stale);

  RGWEndpoint ep;
  ASSERT_EQ(0, conn.get_endpoint(ep));
  EXPECT_EQ("127.0.0.1:8000:127.0.0.1:8000", ep.get_connect_to());
}

TEST_F(RefreshTest, reresolves_and_keeps_ip_health)
{
  auto conn = make_conn({NAMED_EP1});
  const auto resolved_at_startup = only_endpoint(conn).last_resolved.load();
  ASSERT_FALSE(ceph::real_clock::is_zero(resolved_at_startup));

  RGWEndpoint ep;
  ASSERT_EQ(0, conn.get_endpoint(ep));
  ASSERT_FALSE(ep.get_connect_to().empty());
  conn.set_endpoint_unconnectable(ep);
  const auto ips_at_startup = only_endpoint(conn).resolved_ips.load();

  add_stale_ip(conn);
  refresh(conn);

  EXPECT_GT(only_endpoint(conn).last_resolved.load(), resolved_at_startup);
  auto ips = only_endpoint(conn).resolved_ips.load();
  EXPECT_NE(ips_at_startup, ips);
  EXPECT_FALSE(ceph::real_clock::is_zero(last_failure(*ips, ep.get_connect_to())));
}

TEST_F(RefreshTest, unchanged_ips_keep_the_list)
{
  auto conn = make_conn({NAMED_EP1});
  const auto& res_ep = only_endpoint(conn);
  const auto ips_at_startup = res_ep.resolved_ips.load();
  const auto resolved_at_startup = res_ep.last_resolved.load();

  refresh(conn);

  EXPECT_EQ(ips_at_startup, res_ep.resolved_ips.load());
  EXPECT_GT(res_ep.last_resolved.load(), resolved_at_startup);
}

TEST_F(RefreshTest, failure_on_replaced_list_reaches_current_one)
{
  auto conn = make_conn({NAMED_EP1});
  const auto& res_ep = only_endpoint(conn);
  const auto seen = res_ep.resolved_ips.load();

  add_stale_ip(conn);
  refresh(conn);
  ASSERT_NE(seen, res_ep.resolved_ips.load());

  // as if a refresh landed between a failure report's load and its mark
  const auto& connect_to = seen->front().connect_to;
  mark_unconnectable(res_ep, seen, connect_to);
  EXPECT_FALSE(ceph::real_clock::is_zero(
      last_failure(*res_ep.resolved_ips.load(), connect_to)));
}

TEST_F(RefreshTest, skipped_without_connect_to_resolved_ips)
{
  auto conn = make_conn({NAMED_EP1});
  add_stale_ip(conn);
  const auto ips = only_endpoint(conn).resolved_ips.load();

  set_conf("rgw_rest_conn_connect_to_resolved_ips", "false");
  refresh(conn);

  EXPECT_EQ(ips, only_endpoint(conn).resolved_ips.load());
}

TEST_F(RefreshTest, skips_ip_literal_endpoint)
{
  auto conn = make_conn({EP1});
  add_stale_ip(conn);
  const auto ips = only_endpoint(conn).resolved_ips.load();

  refresh(conn);

  EXPECT_EQ(ips, only_endpoint(conn).resolved_ips.load());
}

TEST_F(RefreshTest, skips_unparseable_endpoint)
{
  // the host parses, the empty port does not
  auto conn = make_conn({"http://127.0.0.1:"});
  ASSERT_TRUE(only_endpoint(conn).resolved_ips.load()->empty());

  refresh(conn);

  EXPECT_TRUE(only_endpoint(conn).resolved_ips.load()->empty());
  EXPECT_TRUE(ceph::real_clock::is_zero(only_endpoint(conn).last_resolved.load()));
}

TEST_F(RefreshTest, requests_during_refreshes)
{
  // IPs come straight back up, so most requests carry a connect_to hint
  set_conf("rgw_rest_conn_ip_fail_timeout_secs", "0");
  auto conn = make_conn({NAMED_EP1, NAMED_EP2});
  const auto resolved_at_startup = only_endpoint(conn).last_resolved.load();

  std::atomic<int> hinted{0};
  std::vector<std::jthread> clients;
  for (int i = 0; i < 4; ++i) {
    clients.emplace_back([&] (std::stop_token stop) {
      while (!stop.stop_requested()) {
        RGWEndpoint ep;
        EXPECT_EQ(0, conn.get_endpoint(ep));
        hinted += !ep.get_connect_to().empty();
        conn.set_endpoint_unconnectable(ep);
      }
    });
  }
  for (int i = 0; i < 200; ++i) {
    add_stale_ip(conn);
    refresh(conn);
  }
  clients.clear();  // stops and joins
  EXPECT_GT(hinted, 0);
  EXPECT_GT(only_endpoint(conn).last_resolved.load(), resolved_at_startup);
}

int main(int argc, char** argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);

  cct->_conf.set_val_or_die("rgw_rest_conn_connect_to_resolved_ips", "true");
  // never let a marked-down IP recover while a test is running
  cct->_conf.set_val_or_die("rgw_rest_conn_ip_fail_timeout_secs", "60");
  cct->_conf.apply_changes(nullptr);

  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
