// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_rest_conn.h"
#include "rgw_http_client.h"

#include "common/ceph_argparse.h"
#include "common/dout.h"
#include "global/global_init.h"

#include <gtest/gtest.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <mutex>
#include <thread>
#include <tuple>
#include <vector>

using namespace std;

static constexpr const char* EP1 = "http://127.0.0.1:8000";
static constexpr const char* EP2 = "http://127.0.0.2:8000";

static RGWRESTConn make_conn(const list<string>& endpoints)
{
  return RGWRESTConn(g_ceph_context, "remote-zone", endpoints,
                     RGWAccessKey("access", "secret"), "zonegroup", nullopt);
}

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

// A server on a loopback port that records the request line of each request
// it receives and answers it with an empty 200.
class RequestLineRecorder {
  int fd;
  std::thread thread;
  std::mutex mutex;
  std::vector<std::string> lines;

  void serve() {
    for (;;) {
      const int c = ::accept(fd, nullptr, nullptr);
      if (c < 0) {
        return;
      }
      std::string head;
      char buf[4096];
      while (head.find("\r\n\r\n") == std::string::npos) {
        const ssize_t n = ::read(c, buf, sizeof(buf));
        if (n <= 0) {
          break;
        }
        head.append(buf, n);
      }
      {
        std::lock_guard l{mutex};
        lines.push_back(head.substr(0, head.find("\r\n")));
      }
      const std::string_view reply =
          "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
      std::ignore = ::write(c, reply.data(), reply.size());
      ::close(c);
    }
  }

 public:
  RequestLineRecorder() : fd(::socket(AF_INET, SOCK_STREAM, 0)) {
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    EXPECT_EQ(0, ::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)));
    EXPECT_EQ(0, ::listen(fd, 8));
    thread = std::thread([this] { serve(); });
  }
  ~RequestLineRecorder() {
    ::shutdown(fd, SHUT_RDWR);
    thread.join();
    ::close(fd);
  }
  std::string endpoint() const {
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    ::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len);
    return "http://127.0.0.1:" + std::to_string(ntohs(addr.sin_port));
  }
  std::vector<std::string> received() {
    std::lock_guard l{mutex};
    return lines;
  }
};

static auto forward_post(RGWRESTConn& conn, const std::string& path,
                         const std::string& param = "",
                         const std::string& effective_uri = "")
{
  RGWEnv env;
  env.set("REQUEST_METHOD", "POST");
  req_info info(g_ceph_context, &env);
  info.request_uri = path;
  info.effective_uri = effective_uri;
  if (!param.empty()) {
    info.args.append(param, "1");
  }
  NoDoutPrefix dpp(g_ceph_context, ceph_subsys_rgw);
  bufferlist inbl, outbl;
  return conn.forward(&dpp, rgw_user("forwarder"), info, 4096,
                      &inbl, &outbl, null_yield);
}

static void expect_sent(RequestLineRecorder& server,
                        const std::vector<std::pair<std::string, std::string>>& paths)
{
  const auto lines = server.received();
  ASSERT_EQ(paths.size(), lines.size());
  for (size_t i = 0; i < paths.size(); ++i) {
    EXPECT_TRUE(lines[i].starts_with("POST " + paths[i].second + "?"))
        << paths[i].first << " was sent as: " << lines[i];
  }
}

TEST(RGWRESTConn, forward_sends_the_path_as_received)
{
  RequestLineRecorder server;
  auto conn = make_conn({server.endpoint()});
  const std::vector<std::pair<std::string, std::string>> paths = {
    {"/", "/"},
    {"/bucket", "/bucket"},
    {"/tenant:bucket/dir/object", "/tenant:bucket/dir/object"},
    {"/bucket%2Dname/object%20name", "/bucket%2Dname/object%20name"},
    {"//object", "//object"},
  };
  for (const auto& path : paths) {
    auto result = forward_post(conn, path.first);
    ASSERT_TRUE(result) << path.first << ": error " << result.error();
    EXPECT_EQ(200, *result) << path.first;
  }
  expect_sent(server, paths);
}

TEST(RGWRESTConn, forward_encodes_an_effective_uri_once)
{
  RequestLineRecorder server;
  auto conn = make_conn({server.endpoint()});
  const std::vector<std::pair<std::string, std::string>> paths = {
    {"/bucket name", "/bucket%20name"},
    {"/bucket%2Dname", "/bucket%252Dname"},
    {"/bucket/object name", "/bucket/object%20name"},
    {"/bucket/object%2Dname", "/bucket/object%252Dname"},
  };
  for (const auto& path : paths) {
    auto result = forward_post(conn, "/", "", path.first);
    ASSERT_TRUE(result) << path.first << ": error " << result.error();
    EXPECT_EQ(200, *result) << path.first;
  }
  expect_sent(server, paths);
}

static void expect_refused(RGWRESTConn& conn, RequestLineRecorder& server,
                           const char* path)
{
  auto result = forward_post(conn, path);
  EXPECT_FALSE(result) << '"' << path << "\" was forwarded as: "
      << (server.received().empty() ? "" : server.received().back());
  if (!result) {
    EXPECT_EQ(-EINVAL, result.error()) << path;
  }
}

TEST(RGWRESTConn, forward_refuses_a_path_without_a_leading_slash)
{
  RequestLineRecorder server;
  auto conn = make_conn({server.endpoint()});
  for (const char* path : {"xbucket/object", "x", ""}) {
    expect_refused(conn, server, path);
  }
  EXPECT_TRUE(server.received().empty());
}

TEST(RGWRESTConn, forward_refuses_a_path_that_is_not_valid_in_a_url)
{
  RequestLineRecorder server;
  auto conn = make_conn({server.endpoint()});
  for (const char* path : {"/bucket/%zz", "/bucket/object%", "/bucket/%"}) {
    expect_refused(conn, server, path);
  }
  EXPECT_TRUE(server.received().empty());
}

TEST(RGWRESTConn, forward_sends_no_system_parameter_of_the_request)
{
  RequestLineRecorder server;
  auto conn = make_conn({server.endpoint()});
  auto result = forward_post(conn, "/", "rgwx-from-client");
  ASSERT_TRUE(result) << "error " << result.error();
  const auto lines = server.received();
  ASSERT_EQ(1u, lines.size());
  EXPECT_EQ(std::string::npos, lines[0].find("rgwx-from-client")) << lines[0];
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

  rgw_http_client_init(g_ceph_context);
  rgw_setup_saved_curl_handles();
  ::testing::InitGoogleTest(&argc, argv);
  const int r = RUN_ALL_TESTS();
  rgw_release_all_curl_handles();
  rgw_http_client_cleanup();
  return r;
}
