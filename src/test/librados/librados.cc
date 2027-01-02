//#include "common/config.h"
#include "include/rados/librados.h"

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <string.h>
#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>

#include "gtest/gtest.h"

TEST(Librados, CreateShutdown) {
  rados_t cluster;
  int err;
  err = rados_create(&cluster, "someid");
  EXPECT_EQ(err, 0);

  rados_shutdown(cluster);
}

#ifndef _WIN32
// Return true when a thread of this process has the given name.
static bool has_thread(const std::string& name)
{
#ifdef __linux__
  for (const auto& e : std::filesystem::directory_iterator("/proc/self/task")) {
    std::ifstream in(e.path() / "comm");
    std::string comm;
    std::getline(in, comm);
    if (comm == name) {
      return true;
    }
  }
#endif
  return false;
}

static constexpr int fatal_signals[] = {SIGSEGV, SIGABRT, SIGBUS, SIGILL,
                                        SIGFPE, SIGXCPU, SIGXFSZ, SIGSYS};

// The signal state of the process that librados must not change.
struct signal_state {
  struct sigaction acts[std::size(fatal_signals)];
  sigset_t mask;
};

static void get_signal_state(signal_state& state)
{
  for (size_t i = 0; i < std::size(fatal_signals); ++i) {
    ASSERT_EQ(0, sigaction(fatal_signals[i], nullptr, &state.acts[i]));
  }
  ASSERT_EQ(0, pthread_sigmask(SIG_SETMASK, nullptr, &state.mask));
}

// Expect the signal state of old, and no crash_handler thread.
static void expect_signal_state(const signal_state& old)
{
  signal_state now;
  ASSERT_NO_FATAL_FAILURE(get_signal_state(now));
  for (size_t i = 0; i < std::size(fatal_signals); ++i) {
    SCOPED_TRACE(fatal_signals[i]);
    // sa_handler and sa_sigaction share their storage.
    EXPECT_EQ(old.acts[i].sa_handler, now.acts[i].sa_handler);
    EXPECT_EQ(old.acts[i].sa_flags, now.acts[i].sa_flags);
  }
  for (int signum = 1; signum < NSIG; ++signum) {
    SCOPED_TRACE(signum);
    EXPECT_EQ(sigismember(&old.mask, signum), sigismember(&now.mask, signum));
  }
  EXPECT_FALSE(has_thread("crash_handler"));
}

// librados does not call global_init(). It must not install the fatal
// signal handlers, change the signal mask of the caller or start the
// crash_handler thread: not in rados_create(), and not in rados_connect().
TEST(Librados, NoFatalSignalHandler) {
  // The test program can install its own handlers. Compare with the state
  // before rados_create().
  signal_state old;
  ASSERT_NO_FATAL_FAILURE(get_signal_state(old));

  // A monitor address that refuses the connection: a bound socket that
  // does not listen.
  const int sock = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  ASSERT_LE(0, sock) << strerror(errno);
  struct sockaddr_in addr = {};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  ASSERT_EQ(0, bind(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
    << strerror(errno);
  socklen_t len = sizeof(addr);
  ASSERT_EQ(0, getsockname(sock, reinterpret_cast<sockaddr*>(&addr), &len));
  const std::string mon_host =
    "v2:127.0.0.1:" + std::to_string(ntohs(addr.sin_port));

  rados_t cluster;
  ASSERT_EQ(0, rados_create(&cluster, "someid"));
  ASSERT_EQ(0, rados_conf_set(cluster, "fatal_signal_handlers", "true"));
  ASSERT_EQ(0, rados_conf_set(cluster, "log_to_stderr", "false"));
  ASSERT_EQ(0, rados_conf_set(cluster, "err_to_stderr", "false"));
  ASSERT_EQ(0, rados_conf_set(cluster, "mon_host", mon_host.c_str()));
  ASSERT_EQ(0, rados_conf_set(cluster, "auth_client_required", "none"));
  ASSERT_EQ(0, rados_conf_set(cluster, "client_mount_timeout", "1"));
  {
    SCOPED_TRACE("rados_create");
    expect_signal_state(old);
  }

  // rados_connect() starts the log, the messenger and the monitor client.
  // It fails after client_mount_timeout.
  const auto start = std::chrono::steady_clock::now();
  EXPECT_GT(0, rados_connect(cluster));
  EXPECT_LT(std::chrono::steady_clock::now() - start,
            std::chrono::seconds(10));
  {
    SCOPED_TRACE("rados_connect");
    expect_signal_state(old);
  }

  rados_shutdown(cluster);
  close(sock);
}
#endif
