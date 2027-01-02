// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <cerrno>
#include <chrono>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>
#include <gtest/gtest.h>
#include "common/async/context_pool.h"
#include "global/global_context.h"
#include "rgw/rgw_asio_frontend.h"
#include "rgw/rgw_dmclock_scheduler_ctx.h"
#include "rgw/rgw_process_env.h"
#include "rgw/rgw_sal_filter.h"

namespace {
using namespace std::chrono_literals;

// longer than the maximum accept backoff of 5s
constexpr std::chrono::milliseconds probe_timeout = 10s;

// RGWAsioFrontend does not expose the ports it bound for endpoint=...:0, so
// find its listening sockets. A fresh test process has far fewer than 4096
// descriptors open.
std::vector<unsigned short> listening_ports()
{
  std::vector<unsigned short> ports;
  for (int fd = 0; fd < 4096; ++fd) {
    int listening = 0;
    socklen_t len = sizeof(listening);
    if (::getsockopt(fd, SOL_SOCKET, SO_ACCEPTCONN, &listening, &len) != 0 ||
        !listening) {
      continue;
    }
    sockaddr_in addr{};
    len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) == 0 &&
        addr.sin_family == AF_INET) {
      ports.push_back(ntohs(addr.sin_port));
    }
  }
  return ports;
}

bool connect_to(int fd, unsigned short port)
{
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  return ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0;
}

// A malformed request line is answered with 400 before any driver call, so a
// response proves that the frontend accepted this connection.
std::string probe(unsigned short port)
{
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return "socket failed";
  }
  std::string result = "connect failed";
  if (connect_to(fd, port)) {
    static constexpr char request[] = "x\r\n\r\n";
    ::send(fd, request, sizeof(request) - 1, MSG_NOSIGNAL);
    pollfd p{fd, POLLIN, 0};
    char buf[64] = {};
    int r;
    while ((r = ::poll(&p, 1, probe_timeout.count())) < 0 && errno == EINTR) {
    }
    if (r <= 0) {
      result = "no response";
    } else if (::recv(fd, buf, sizeof(buf) - 1, 0) <= 0) {
      result = "closed without response";
    } else {
      result = std::string(buf).substr(0, std::string(buf).find('\r'));
    }
  }
  ::close(fd);
  return result;
}

class FrontendEmfile : public ::testing::Test {
 protected:
  class Driver : public rgw::sal::FilterDriver {
   public:
    Driver() : FilterDriver(nullptr) {}
    CephContext* ctx() override { return g_ceph_context; }
  } driver;
  ceph::async::io_context_pool pool;
  RGWProcessEnv env;
  RGWFrontendConfig config{"beast endpoint=127.0.0.1:0 endpoint=127.0.0.1:0"};
  std::unique_ptr<rgw::dmclock::SchedulerCtx> scheduler;
  std::unique_ptr<RGWAsioFrontend> frontend;
  std::vector<unsigned short> ports;
  rlimit saved_limit{};
  std::vector<int> clients;
  std::vector<int> fillers;

  void SetUp() override {
    ASSERT_EQ(0, ::getrlimit(RLIMIT_NOFILE, &saved_limit));
    env.driver = &driver;
    ASSERT_EQ(0, config.init());
    scheduler = std::make_unique<rgw::dmclock::SchedulerCtx>(g_ceph_context);
    frontend = std::make_unique<RGWAsioFrontend>(env, &config, *scheduler,
                                                 pool);
    ASSERT_EQ(0, frontend->init());
    ports = listening_ports();
    ASSERT_EQ(2u, ports.size());
    // rgw runs the accept loops on several threads without a strand
    pool.start(4);
  }

  void TearDown() override {
    restore_limit();
    if (frontend) {
      frontend->stop();
      frontend->join();
    }
    pool.finish();
    frontend.reset();
  }

  // Queue connections on both listeners while the process has no free
  // descriptors, so every accept() fails with EMFILE until restore_limit().
  void exhaust_descriptors(int connections_per_listener) {
    for (int i = 0; i < 2 * connections_per_listener; ++i) {
      const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
      ASSERT_LE(0, fd);
      clients.push_back(fd);
    }
    rlimit low = saved_limit;
    low.rlim_cur = clients.back() + 1;
    ASSERT_EQ(0, ::setrlimit(RLIMIT_NOFILE, &low));
    for (int fd; (fd = ::dup(clients.front())) >= 0;) {
      fillers.push_back(fd);
    }
    ASSERT_EQ(EMFILE, errno);
    for (size_t i = 0; i < clients.size(); ++i) {
      ASSERT_TRUE(connect_to(clients[i], ports[i % 2])) << strerror(errno);
    }
  }

  void restore_limit() {
    ::setrlimit(RLIMIT_NOFILE, &saved_limit);
    for (int fd : fillers) {
      ::close(fd);
    }
    fillers.clear();
    for (int fd : clients) {
      ::close(fd);
    }
    clients.clear();
  }
};

TEST_F(FrontendEmfile, BothListenersRecover)
{
  ASSERT_EQ("HTTP/1.1 400 Bad Request", probe(ports[0]));
  ASSERT_EQ("HTTP/1.1 400 Bad Request", probe(ports[1]));

  ASSERT_NO_FATAL_FAILURE(exhaust_descriptors(8));
  // long enough for both listeners to fail and back off several times
  std::this_thread::sleep_for(1500ms);
  restore_limit();

  EXPECT_EQ("HTTP/1.1 400 Bad Request", probe(ports[0]));
  EXPECT_EQ("HTTP/1.1 400 Bad Request", probe(ports[1]));
}

} // namespace
