#include "common/config.h"
#include "common/signal.h"
#include "common/signal_safe.h"
#include "global/signal_handler.h"
#include "common/debug.h"
#include "include/coredumpctl.h"
#include "log/Log.h"

#include "gtest/gtest.h"

#include <climits>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string>
#include <unistd.h>

#include "include/ceph_assert.h"

#define dout_context g_ceph_context
static volatile sig_atomic_t got_sigusr1 = 0;

static void handle_sigusr1(int signo)
{
  got_sigusr1 = 1;
}

TEST(SignalApi, SimpleInstall)
{
  install_sighandler(SIGPIPE, handle_sigusr1, 0);
}

TEST(SignalApi, SimpleInstallAndTest)
{
  install_sighandler(SIGPIPE, handle_sigusr1, 0);

  // SIGPIPE starts out blocked
  int ret = kill(getpid(), SIGPIPE);
  ASSERT_EQ(ret, 0);
  ASSERT_EQ(got_sigusr1, 0);

  // handle SIGPIPE
  sigset_t mask;
  sigemptyset(&mask);
  ret = sigsuspend(&mask);
  if (ret == -1)
    ret = errno;

  // we should have gotten it
  ASSERT_EQ(ret, EINTR);
  ASSERT_EQ(got_sigusr1, 1);
}

TEST(SignalEffects, ErrnoTest1)
{
}

bool usr1 = false;
bool usr2 = false;

void reset()
{
  usr1 = false;
  usr2 = false;
}

void testhandler(int signal)
{
  switch (signal) {
  case SIGUSR1:
    usr1 = true;
    break;
  case SIGUSR2:
    usr2 = true;
    break;
  default:
    ceph_abort_msg("unexpected signal");
  }
}

TEST(SignalHandler, Single)
{
  reset();
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, testhandler);
  ASSERT_TRUE(usr1 == false);

  int ret = kill(getpid(), SIGUSR1);
  ASSERT_EQ(ret, 0);

  sleep(1);
  ASSERT_TRUE(usr1 == true);

  unregister_async_signal_handler(SIGUSR1, testhandler);
  shutdown_async_signal_handler();
}

TEST(SignalHandler, Multiple)
{
  int ret;

  reset();
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, testhandler);
  register_async_signal_handler(SIGUSR2, testhandler);
  ASSERT_TRUE(usr1 == false);
  ASSERT_TRUE(usr2 == false);

  ret = kill(getpid(), SIGUSR1);
  ASSERT_EQ(ret, 0);
  ret = kill(getpid(), SIGUSR2);
  ASSERT_EQ(ret, 0);

  sleep(1);
  ASSERT_TRUE(usr1 == true);
  ASSERT_TRUE(usr2 == true);

  unregister_async_signal_handler(SIGUSR1, testhandler);
  unregister_async_signal_handler(SIGUSR2, testhandler);
  shutdown_async_signal_handler();
}

TEST(SignalHandler, LogInternal)
{
  g_ceph_context->_log->inject_segv();
  {
    PrCtl unset_dumpable;
    ASSERT_DEATH(derr << "foo" << dendl, ".*");
  }
  g_ceph_context->_log->reset_segv();
}

using ceph::signal_safe::text;

// Expect that the text is s, and that the NUL follows it.
template <std::size_t N>
static void expect_text(const text<N>& txt, std::string_view s)
{
  EXPECT_EQ(std::string_view(txt.data(), txt.size()), s);
  EXPECT_EQ(txt.size(), s.size());
  EXPECT_EQ(txt.data()[txt.size()], '\0');
}

TEST(SignalSafeText, Empty)
{
  text<16> t;
  expect_text(t, "");
  t.append("");
  expect_text(t, "");
  t.append(std::string_view());
  expect_text(t, "");
}

TEST(SignalSafeText, AppendString)
{
  text<16> t;
  t.append("abc");
  expect_text(t, "abc");
  t.append(std::string_view("defgh", 2));
  expect_text(t, "abcde");
  // A view with an embedded NUL appends all its characters.
  t.append(std::string_view("x\0y", 3));
  expect_text(t, std::string_view("abcdex\0y", 8));
}

TEST(SignalSafeText, AppendNullPointer)
{
  text<8> t;
  const char* null = nullptr;
  t.append(null);
  expect_text(t, "");
  t.append("ab").append(null);
  expect_text(t, "ab");
}

TEST(SignalSafeText, ExactFit)
{
  text<4> a;
  a.append("abc");
  expect_text(a, "abc");
  a.append("");
  expect_text(a, "abc");
  a.append(std::string_view());
  expect_text(a, "abc");

  text<4> b;
  b.append(std::string_view("abc"));
  expect_text(b, "abc");

  text<4> e;
  e.append_hex(0xfffULL);
  expect_text(e, "fff");

  text<4> f;
  f.append("a").append("b").append("c");
  expect_text(f, "abc");
}

TEST(SignalSafeText, TruncateString)
{
  text<4> a;
  a.append("abcdef");
  expect_text(a, "abc");

  text<4> b;
  b.append(std::string_view("abcdef"));
  expect_text(b, "abc");

  text<4> c;
  c.append("ab").append("cd");
  expect_text(c, "abc");

  text<4> d;
  d.append(std::string_view("ab")).append(std::string_view("cd"));
  expect_text(d, "abc");
}

TEST(SignalSafeText, TruncateHexadecimal)
{
  text<4> c;
  c.append_hex(0xabcdefULL);
  expect_text(c, "abc");

  text<4> f;
  f.append("ab").append_hex(0x1fULL);
  expect_text(f, "ab1");
}

TEST(SignalSafeText, SizeOne)
{
  text<1> t;
  expect_text(t, "");
  t.append("");
  expect_text(t, "");
  t.append(std::string_view());
  expect_text(t, "");
  t.append(static_cast<const char*>(nullptr));
  expect_text(t, "");

  text<1> a;
  a.append("a");
  expect_text(a, "");

  text<1> b;
  b.append(std::string_view("a"));
  expect_text(b, "");

  text<1> e;
  e.append_hex(0ULL);
  expect_text(e, "");
}

TEST(SignalSafeText, Hexadecimal)
{
  unsigned long long cases[] = {
    0x0ULL, 0x1ULL, 0x9ULL, 0xaULL, 0xfULL, 0x10ULL, 0xabcdefULL,
    0x123456789abcdef0ULL, ULLONG_MAX,
  };
  for (unsigned long long v : cases) {
    char expected[64];
    snprintf(expected, sizeof(expected), "%llx", v);
    text<64> t;
    t.append_hex(v);
    expect_text(t, expected);
  }
  {
    text<32> t;
    t.append_hex(0ULL);
    expect_text(t, "0");
  }
  {
    // A hexadecimal of 16 digits fills a buffer of 17 bytes exactly.
    text<17> t;
    t.append_hex(ULLONG_MAX);
    expect_text(t, "ffffffffffffffff");
  }
}

TEST(SignalSafeText, ErrnoNotChanged)
{
  errno = 12345;
  text<8> t;
  t.append("abc").append(std::string_view("de"));
  t.append_hex(0xabcULL).append(nullptr);
  expect_text(t, "abcdeab");
  EXPECT_EQ(errno, 12345);

  EXPECT_NE(ceph::signal_safe::signal_description(SIGSEGV), nullptr);
  EXPECT_NE(ceph::signal_safe::signal_description(-1), nullptr);
  EXPECT_NE(ceph::signal_safe::signal_description(INT_MAX), nullptr);
  EXPECT_NE(ceph::signal_safe::fallback_signal_description(-1), nullptr);
  EXPECT_EQ(errno, 12345);
}

TEST(SignalSafeDescription, KnownSignals)
{
  using ceph::signal_safe::signal_description;
  EXPECT_STREQ(signal_description(SIGSEGV), "Segmentation fault");
  EXPECT_STREQ(signal_description(SIGABRT), "Aborted");
  EXPECT_STREQ(signal_description(SIGBUS), "Bus error");
  EXPECT_STREQ(signal_description(SIGILL), "Illegal instruction");
  EXPECT_STREQ(signal_description(SIGFPE), "Floating point exception");
  EXPECT_STREQ(signal_description(SIGTERM), "Terminated");
}

TEST(SignalSafeDescription, UnknownSignals)
{
  using ceph::signal_safe::signal_description;
  using ceph::signal_safe::fallback_signal_description;
  const char* unknown = ceph::signal_safe::unknown_signal_text;
  EXPECT_STREQ(unknown, "Unknown signal");
  for (int signum : {0, -1, -11, INT_MIN, INT_MAX, 1000}) {
    SCOPED_TRACE(signum);
    EXPECT_STREQ(signal_description(signum), unknown);
    EXPECT_STREQ(fallback_signal_description(signum), unknown);
  }
}

TEST(SignalSafeDescription, FallbackTable)
{
  using ceph::signal_safe::signal_texts;
  using ceph::signal_safe::fallback_signal_description;

  // The table contains each standard signal one time.
  const int required[] = {
    SIGHUP, SIGINT, SIGQUIT, SIGILL, SIGTRAP, SIGABRT, SIGBUS, SIGFPE,
    SIGKILL, SIGUSR1, SIGSEGV, SIGUSR2, SIGPIPE, SIGALRM, SIGTERM, SIGXCPU,
    SIGXFSZ, SIGSYS,
  };
  for (int signum : required) {
    SCOPED_TRACE(signum);
    int count = 0;
    for (const auto& entry : signal_texts) {
      if (entry.signum == signum) {
        ++count;
      }
    }
    EXPECT_EQ(count, 1);
  }

  for (const auto& entry : signal_texts) {
    SCOPED_TRACE(entry.signum);
    ASSERT_NE(entry.description, nullptr);
    EXPECT_GT(entry.signum, 0);
    EXPECT_EQ(fallback_signal_description(entry.signum), entry.description);
#if defined(HAVE_SIGDESCR_NP)
    // The fallback gives the same text as glibc.
    EXPECT_STREQ(entry.description, sigdescr_np(entry.signum));
    EXPECT_STREQ(ceph::signal_safe::signal_description(entry.signum),
                 entry.description);
#endif
  }
}

#if defined(HAVE_SIGDESCR_NP)
TEST(SignalSafeDescription, SameAsSigdescrNp)
{
  for (int signum = 1; signum < NSIG; ++signum) {
    SCOPED_TRACE(signum);
    const char* expected = sigdescr_np(signum);
    if (expected == nullptr) {
      expected = ceph::signal_safe::unknown_signal_text;
    }
    EXPECT_STREQ(ceph::signal_safe::signal_description(signum), expected);
  }
}
#endif

// Build the first line of the fatal signal report, as
// handle_oneshot_fatal_signal() does with snprintf(), and compare the two
// texts.
TEST(SignalSafeText, CaughtSignalMessage)
{
  const char* thread_names[] = {"", "msgr-worker-0", "fifteen_chars__"};
  // The signals of install_standard_sighandlers().
  for (int signum : {SIGSEGV, SIGABRT, SIGBUS, SIGILL, SIGFPE, SIGXCPU,
                     SIGXFSZ, SIGSYS}) {
    for (const char* pthread_name : thread_names) {
      SCOPED_TRACE(signum);
      SCOPED_TRACE(pthread_name);
      char buf[1024];
      snprintf(buf, sizeof(buf), "*** Caught signal (%s) **\n "
               "in thread %llx thread_name:%s\n", sig_str(signum),
               (unsigned long long)pthread_self(), pthread_name);

      text<1024> t;
      t.append("*** Caught signal (")
       .append(ceph::signal_safe::signal_description(signum))
       .append(") **\n in thread ")
       .append_hex((unsigned long long)pthread_self())
       .append(" thread_name:")
       .append(pthread_name)
       .append("\n");
      expect_text(t, buf);
    }
  }
}


/*
TEST(SignalHandler, MultipleBigFd)
{
  int ret;

  for (int i = 0; i < 1500; i++)
    ::open(".", O_RDONLY);

  reset();
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, testhandler);
  register_async_signal_handler(SIGUSR2, testhandler);
  ASSERT_TRUE(usr1 == false);
  ASSERT_TRUE(usr2 == false);

  ret = kill(getpid(), SIGUSR1);
  ASSERT_EQ(ret, 0);
  ret = kill(getpid(), SIGUSR2);
  ASSERT_EQ(ret, 0);

  sleep(1);
  ASSERT_TRUE(usr1 == true);
  ASSERT_TRUE(usr2 == true);

  unregister_async_signal_handler(SIGUSR1, testhandler);
  unregister_async_signal_handler(SIGUSR2, testhandler);
  shutdown_async_signal_handler();
}
*/
