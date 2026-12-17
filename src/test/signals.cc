#include "common/config.h"
#include "common/signal.h"
#include "common/signal_safe.h"
#include "global/signal_handler.h"
#include "common/debug.h"
#include "include/coredumpctl.h"
#include "log/Log.h"

#include "gtest/gtest.h"

#include <chrono>
#include <climits>
#include <condition_variable>
#include <errno.h>
#include <fcntl.h>
#include <fstream>
#include <future>
#include <mutex>
#include <pthread.h>
#include <set>
#include <signal.h>
#include <sstream>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <string>
#include <sys/ioctl.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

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
  // An earlier run of this test can have set the flag.
  got_sigusr1 = 0;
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

// Tests of the async signal handler. The callbacks run on the signal
// thread. The tests wait for them with a time limit, and do not sleep.

// The time limit of one wait.
static constexpr auto wait_limit = std::chrono::seconds(10);
// The time limit of a child process, in seconds.
static constexpr unsigned child_time_limit = 30;

// A count that a callback increments and that a test waits for.
class Counter {
public:
  void reset() {
    std::lock_guard l(m);
    n = 0;
  }
  void add() {
    std::lock_guard l(m);
    ++n;
    c.notify_all();
  }
  int get() {
    std::lock_guard l(m);
    return n;
  }
  // Wait until the count is target or more. Return false at the time limit.
  bool wait_for(int target) {
    std::unique_lock l(m);
    return c.wait_for(l, wait_limit, [&] { return n >= target; });
  }
private:
  std::mutex m;
  std::condition_variable c;
  int n = 0;
};

// A gate that stops a callback until the test opens it.
class Gate {
public:
  void close() {
    std::lock_guard l(m);
    is_open = false;
  }
  void open() {
    std::lock_guard l(m);
    is_open = true;
    c.notify_all();
  }
  // Wait until the gate is open. Return false at the time limit.
  bool wait() {
    std::unique_lock l(m);
    return c.wait_for(l, wait_limit, [&] { return is_open; });
  }
private:
  std::mutex m;
  std::condition_variable c;
  bool is_open = false;
};

static Counter usr1_calls;
static Counter usr2_calls;
static Counter gated_entered;
static Gate gate;

static void count_usr1(int)
{
  usr1_calls.add();
}

static void count_usr2(int)
{
  usr2_calls.add();
}

// Record the start, wait at the gate, then count the call.
static void gated_usr1(int)
{
  gated_entered.add();
  gate.wait();
  usr1_calls.add();
}

static void reset_async_test_state()
{
  usr1_calls.reset();
  usr2_calls.reset();
  gated_entered.reset();
  gate.close();
}

// Stop a child process with a message if cond is false.
static void child_check(bool cond, const char* what)
{
  if (!cond) {
    fprintf(stderr, "child check failed: %s\n", what);
    _exit(1);
  }
}

// The statement of a death test. alarm() stops a child that hangs.
[[noreturn]] static void run_child(void (*body)())
{
  PrCtl unset_dumpable;
  alarm(child_time_limit);
  reset_async_test_state();
  body();
  _exit(0);
}

// Run body in a new process, and expect that the end of the process
// agrees with predicate. The process does not share the state of this
// process.
template <typename Predicate>
static void expect_child_exit(void (*body)(), Predicate predicate)
{
  const std::string old_style = GTEST_FLAG_GET(death_test_style);
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(run_child(body), predicate, "");
  GTEST_FLAG_SET(death_test_style, old_style);
}

// Run body in a new process, and expect that the process exits with
// status 0.
static void expect_clean_exit(void (*body)())
{
  expect_child_exit(body, ::testing::ExitedWithCode(0));
}

// Return the open file descriptors of this process. Ask each descriptor
// number with fcntl(), because /proc/self/fd is not on each platform.
static std::set<int> list_open_fds()
{
  // The log thread can open a file for a short time while it writes an
  // entry, for example the time zone file. Write all entries first.
  g_ceph_context->_log->flush();
  long max_fd = sysconf(_SC_OPEN_MAX);
  if (max_fd < 0 || max_fd > (1 << 20)) {
    max_fd = 1 << 20;
  }
  std::set<int> fds;
  for (int fd = 0; fd < max_fd; ++fd) {
    if (fcntl(fd, F_GETFD) != -1) {
      fds.insert(fd);
    }
  }
  child_check(!fds.empty(), "no open file descriptors");
  return fds;
}

static void unregister_own_signal(int signum)
{
  unregister_async_signal_handler(signum, unregister_own_signal);
  usr1_calls.add();
}

static void callback_unregisters_own_signal()
{
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, unregister_own_signal);
  child_check(kill(getpid(), SIGUSR1) == 0, "kill");
  child_check(usr1_calls.wait_for(1), "the callback did not return");
  shutdown_async_signal_handler();
}

TEST(AsyncSignalHandler, CallbackUnregistersOwnSignal)
{
  expect_clean_exit(callback_unregisters_own_signal);
}

static void register_other_signal(int)
{
  register_async_signal_handler(SIGUSR2, count_usr2);
  usr1_calls.add();
}

static void callback_registers_other_signal()
{
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, register_other_signal);
  child_check(kill(getpid(), SIGUSR1) == 0, "kill");
  child_check(usr1_calls.wait_for(1), "the callback did not return");
  child_check(kill(getpid(), SIGUSR2) == 0, "kill");
  child_check(usr2_calls.wait_for(1), "the new callback did not run");
  unregister_async_signal_handler(SIGUSR1, register_other_signal);
  unregister_async_signal_handler(SIGUSR2, count_usr2);
  shutdown_async_signal_handler();
}

TEST(AsyncSignalHandler, CallbackRegistersOtherSignal)
{
  expect_clean_exit(callback_registers_other_signal);
}

static void unregister_other_signal(int)
{
  unregister_async_signal_handler(SIGUSR2, count_usr2);
  usr1_calls.add();
}

static void callback_unregisters_other_signal()
{
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, unregister_other_signal);
  register_async_signal_handler(SIGUSR2, count_usr2);
  child_check(kill(getpid(), SIGUSR1) == 0, "kill");
  child_check(usr1_calls.wait_for(1), "the callback did not return");
  struct sigaction old;
  child_check(sigaction(SIGUSR2, nullptr, &old) == 0, "sigaction");
  child_check(old.sa_handler == SIG_DFL, "SIGUSR2 has a handler");
  unregister_async_signal_handler(SIGUSR1, unregister_other_signal);
  shutdown_async_signal_handler();
}

TEST(AsyncSignalHandler, CallbackUnregistersOtherSignal)
{
  expect_clean_exit(callback_unregisters_other_signal);
}

// More signals than a pipe can hold: a pipe holds 1 MiB or less.
static constexpr int burst_signals = 1 << 17;

static void full_pipe()
{
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, gated_usr1);
  register_async_signal_handler(SIGUSR2, count_usr2);
  child_check(kill(getpid(), SIGUSR1) == 0, "kill");
  child_check(gated_entered.wait_for(1), "the first callback did not start");

  // The signal thread waits in the callback, and does not read the pipe.
  // pthread_kill() to this thread runs the handler before it returns. The
  // handler must not block when the pipe is full.
  for (int i = 0; i < burst_signals; ++i) {
    child_check(pthread_kill(pthread_self(), SIGUSR1) == 0, "pthread_kill");
  }
  // The pipe is full. The handler must keep this signal for later.
  child_check(pthread_kill(pthread_self(), SIGUSR2) == 0, "pthread_kill");

  gate.open();
  child_check(usr2_calls.wait_for(1), "SIGUSR2 was lost");
  child_check(usr1_calls.wait_for(2), "the second SIGUSR1 was lost");
  unregister_async_signal_handler(SIGUSR1, gated_usr1);
  unregister_async_signal_handler(SIGUSR2, count_usr2);
  shutdown_async_signal_handler();
}

TEST(AsyncSignalHandler, FullPipeDoesNotBlockHandler)
{
  expect_clean_exit(full_pipe);
}

static void shutdown_with_callback()
{
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, count_usr1);
  shutdown_async_signal_handler();

  struct sigaction old;
  child_check(sigaction(SIGUSR1, nullptr, &old) == 0, "sigaction");
  child_check(!(old.sa_flags & SA_SIGINFO), "SA_SIGINFO stays set");
  child_check(old.sa_handler == SIG_DFL, "the handler stays installed");
}

TEST(AsyncSignalHandler, ShutdownRestoresDefaultAction)
{
  expect_clean_exit(shutdown_with_callback);
}

static void init_and_shutdown_many_times()
{
  // The first start in a process can open descriptors that stay open.
  init_async_signal_handler();
  shutdown_async_signal_handler();

  const std::set<int> before = list_open_fds();
  for (int i = 0; i < 100; ++i) {
    init_async_signal_handler();
    register_async_signal_handler(SIGUSR1, count_usr1);
    register_async_signal_handler(SIGUSR2, count_usr2);
    unregister_async_signal_handler(SIGUSR2, count_usr2);
    unregister_async_signal_handler(SIGUSR1, count_usr1);
    shutdown_async_signal_handler();
  }
  child_check(list_open_fds() == before, "a file descriptor leaked");
}

TEST(AsyncSignalHandler, InitAndShutdownDoNotLeakFds)
{
  expect_clean_exit(init_and_shutdown_many_times);
}

static void register_again()
{
  init_async_signal_handler();
  const std::set<int> before = list_open_fds();
  register_async_signal_handler(SIGUSR1, count_usr2);
  register_async_signal_handler(SIGUSR1, count_usr1);
  child_check(kill(getpid(), SIGUSR1) == 0, "kill");
  child_check(usr1_calls.wait_for(1), "the second callback did not run");
  unregister_async_signal_handler(SIGUSR1, count_usr1);
  child_check(list_open_fds() == before, "a file descriptor leaked");
  shutdown_async_signal_handler();
  child_check(usr2_calls.get() == 0, "the first callback ran");
}

TEST(AsyncSignalHandler, RegisterAgainReplacesCallback)
{
  expect_clean_exit(register_again);
}

static void errno_with_full_pipe()
{
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, gated_usr1);
  register_async_signal_handler(SIGUSR2, count_usr2);
  child_check(kill(getpid(), SIGUSR1) == 0, "kill");
  child_check(gated_entered.wait_for(1), "the first callback did not start");
  for (int i = 0; i < burst_signals; ++i) {
    child_check(pthread_kill(pthread_self(), SIGUSR1) == 0, "pthread_kill");
  }

  // The pipe is full, so each write of the handler fails with EAGAIN.
  // pthread_kill() does not change errno, and runs the handler on this
  // thread before it returns.
  errno = 12345;
  int r = pthread_kill(pthread_self(), SIGUSR2);
  int saved_errno = errno;
  child_check(r == 0, "pthread_kill");
  child_check(saved_errno == 12345, "the handler changed errno");

  gate.open();
  child_check(usr2_calls.wait_for(1), "SIGUSR2 was lost");
  shutdown_async_signal_handler();
}

TEST(AsyncSignalHandler, HandlerKeepsErrno)
{
  expect_clean_exit(errno_with_full_pipe);
}

// Return the text of a file.
static std::string read_file(const std::string& path)
{
  std::ifstream in(path);
  std::stringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

// Return the lines of text that contain s.
static std::vector<std::string> lines_with(const std::string& text,
                                           const std::string& s)
{
  std::vector<std::string> lines;
  std::istringstream in(text);
  std::string line;
  while (std::getline(in, line)) {
    if (line.find(s) != std::string::npos) {
      lines.push_back(line);
    }
  }
  return lines;
}

static void callback_once_with_sender()
{
  const char* tmpdir = getenv("TMPDIR");
  std::string path = std::string(tmpdir ? tmpdir : "/tmp") +
    "/unittest_signals_log.XXXXXX";
  int fd = mkstemp(path.data());
  child_check(fd >= 0, "mkstemp");
  close(fd);
  g_ceph_context->_log->set_log_file(path);
  g_ceph_context->_log->reopen_log_file();

  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, count_usr1);
  register_async_signal_handler(SIGUSR2, count_usr2);
  child_check(kill(getpid(), SIGUSR1) == 0, "kill");
  child_check(usr1_calls.wait_for(1), "the callback did not run");
  // The pipe keeps the order of the records. After the callback of a
  // later signal, no record of SIGUSR1 waits.
  queue_async_signal(SIGUSR2);
  child_check(usr2_calls.wait_for(1), "the queued signal did not run");
  child_check(usr1_calls.get() == 1, "the callback ran more than once");
  unregister_async_signal_handler(SIGUSR1, count_usr1);
  unregister_async_signal_handler(SIGUSR2, count_usr2);
  shutdown_async_signal_handler();

  g_ceph_context->_log->flush();
  const std::string log = read_file(path);
  unlink(path.c_str());

  const std::string usr1_line =
    std::string("received  signal: ") + sig_str(SIGUSR1) + " from ";
  const std::string sender = "(PID: " + std::to_string(getpid()) +
    ") UID: " + std::to_string(getuid());
  const auto usr1_lines = lines_with(log, usr1_line);
  child_check(usr1_lines.size() == 1, "not one log line for SIGUSR1");
  child_check(usr1_lines[0].find(sender) != std::string::npos,
              "the log line has no sender PID");
  // A queued signal has no siginfo_t. The line shows zero values and
  // the SI_USER text. The name of PID 0 is different on each platform.
  const std::string usr2_line =
    std::string("received  signal: ") + sig_str(SIGUSR2) + " from ";
  const std::string no_sender = " ( Could be generated by pthread_kill(), "
    "raise(), abort(), alarm() ) UID: 0";
  const auto usr2_lines = lines_with(log, usr2_line);
  child_check(usr2_lines.size() == 1, "not one log line for SIGUSR2");
  child_check(usr2_lines[0].find(no_sender) != std::string::npos,
              "the log line of the queued signal has a sender");
}

TEST(AsyncSignalHandler, CallbackRunsOnceAndLogsSender)
{
  expect_clean_exit(callback_once_with_sender);
}

static void oneshot_second_signal()
{
  init_async_signal_handler();
  register_async_signal_handler_oneshot(SIGUSR1, count_usr1);
  child_check(pthread_kill(pthread_self(), SIGUSR1) == 0, "pthread_kill");
  child_check(usr1_calls.wait_for(1), "the callback did not run");
  // The default action of SIGUSR1 ends the process before pthread_kill()
  // returns.
  pthread_kill(pthread_self(), SIGUSR1);
  child_check(false, "the second signal did not end the process");
}

TEST(AsyncSignalHandler, OneshotSecondSignalEndsProcess)
{
  expect_child_exit(oneshot_second_signal,
                    ::testing::KilledBySignal(SIGUSR1));
}

static void queue_runs_callback()
{
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, count_usr1);
  queue_async_signal(SIGUSR1);
  child_check(usr1_calls.wait_for(1), "the callback did not run");
  unregister_async_signal_handler(SIGUSR1, count_usr1);
  shutdown_async_signal_handler();
  child_check(usr1_calls.get() == 1, "the callback ran more than once");
}

TEST(AsyncSignalHandler, QueueAsyncSignalRunsCallback)
{
  expect_clean_exit(queue_runs_callback);
}

static void send_usr2_to_self(int)
{
  pthread_kill(pthread_self(), SIGUSR2);
  usr1_calls.add();
}

static void signal_on_signal_thread()
{
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, send_usr2_to_self);
  register_async_signal_handler(SIGUSR2, count_usr2);
  queue_async_signal(SIGUSR1);
  child_check(usr1_calls.wait_for(1), "the callback did not run");
  child_check(usr2_calls.wait_for(1), "the signal of the callback was lost");
  unregister_async_signal_handler(SIGUSR1, send_usr2_to_self);
  unregister_async_signal_handler(SIGUSR2, count_usr2);
  shutdown_async_signal_handler();
}

TEST(AsyncSignalHandler, SignalOnSignalThread)
{
  expect_clean_exit(signal_on_signal_thread);
}

static void fork_child_gets_default_action()
{
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, count_usr1);
  register_async_signal_handler(SIGUSR2, count_usr2);

  pid_t child = fork();
  if (child == 0) {
    // The child keeps the handler and does not call exec(). It waits for
    // the signal. alarm() ends a child that does not get it.
    alarm(child_time_limit);
    for (;;) {
      pause();
    }
  }
  child_check(child > 0, "fork");
  child_check(kill(child, SIGUSR1) == 0, "kill");
  int status = 0;
  child_check(waitpid(child, &status, 0) == child, "waitpid");
  child_check(WIFSIGNALED(status) && WTERMSIG(status) == SIGUSR1,
              "the child did not die from SIGUSR1");

  // The pipe keeps the order of the records. After the callback of a
  // later signal, no record of the child waits.
  queue_async_signal(SIGUSR2);
  child_check(usr2_calls.wait_for(1), "the queued signal did not run");
  child_check(usr1_calls.get() == 0, "the signal of the child ran a callback");
  unregister_async_signal_handler(SIGUSR1, count_usr1);
  unregister_async_signal_handler(SIGUSR2, count_usr2);
  shutdown_async_signal_handler();
}

TEST(AsyncSignalHandler, ForkChildGetsDefaultAction)
{
  expect_clean_exit(fork_child_gets_default_action);
}

static void signal_interrupts_system_call()
{
  int fds[2];
  child_check(pipe(fds) == 0, "pipe");
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, count_usr1);

  std::mutex m;
  std::condition_variable c;
  bool done = false;
  ssize_t result = 0;
  int result_errno = 0;
  std::thread reader([&] {
    char ch;
    ssize_t r = read(fds[0], &ch, 1);
    int e = errno;
    std::lock_guard l(m);
    result = r;
    result_errno = e;
    done = true;
    c.notify_all();
  });

  // A signal that comes before the reader is in read() does not
  // interrupt it. Send the signal again until read() returns.
  const auto deadline = std::chrono::steady_clock::now() + wait_limit;
  bool timed_out = false;
  {
    std::unique_lock l(m);
    while (!done) {
      if (std::chrono::steady_clock::now() > deadline) {
        timed_out = true;
        break;
      }
      pthread_kill(reader.native_handle(), SIGUSR1);
      c.wait_for(l, std::chrono::milliseconds(10), [&] { return done; });
    }
  }
  if (timed_out) {
    // Let the reader return.
    child_check(write(fds[1], "x", 1) == 1, "write");
  }
  reader.join();
  child_check(!timed_out, "the signal did not interrupt read()");
  child_check(result == -1 && result_errno == EINTR,
              "read() did not fail with EINTR");
  child_check(usr1_calls.wait_for(1), "the callback did not run");

  unregister_async_signal_handler(SIGUSR1, count_usr1);
  shutdown_async_signal_handler();
  close(fds[0]);
  close(fds[1]);
}

TEST(AsyncSignalHandler, SignalInterruptsSystemCall)
{
  expect_clean_exit(signal_interrupts_system_call);
}

// Unregister a callback in a different thread while the gated callback
// of SIGUSR1 runs.
static void unregister_waits(int signum, signal_handler_t handler)
{
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, gated_usr1);
  if (signum != SIGUSR1) {
    register_async_signal_handler(signum, handler);
  }
  queue_async_signal(SIGUSR1);
  child_check(gated_entered.wait_for(1), "the callback did not start");

  // The value is the number of finished calls of the gated callback when
  // unregister returns.
  std::promise<int> returned;
  std::future<int> calls_at_return = returned.get_future();
  std::thread t([&] {
    unregister_async_signal_handler(signum, handler);
    returned.set_value(usr1_calls.get());
  });
  // unregister must not return while the callback waits at the gate.
  // Give it time to return too early.
  child_check(calls_at_return.wait_for(std::chrono::milliseconds(200)) ==
              std::future_status::timeout,
              "unregister returned while the callback ran");
  gate.open();
  child_check(calls_at_return.wait_for(wait_limit) ==
              std::future_status::ready,
              "unregister did not return after the callback");
  t.join();
  child_check(calls_at_return.get() == 1,
              "unregister returned before the callback ended");

  if (signum != SIGUSR1) {
    unregister_async_signal_handler(SIGUSR1, gated_usr1);
  }
  shutdown_async_signal_handler();
}

static void unregister_own_signal_waits()
{
  unregister_waits(SIGUSR1, gated_usr1);
}

TEST(AsyncSignalHandler, UnregisterWaitsForRunningCallback)
{
  expect_clean_exit(unregister_own_signal_waits);
}

static void unregister_other_signal_waits()
{
  unregister_waits(SIGUSR2, count_usr2);
}

TEST(AsyncSignalHandler, UnregisterOtherSignalWaitsForRunningCallback)
{
  expect_clean_exit(unregister_other_signal_waits);
}

// Return the read end of the signal pipe: the descriptor that is open for
// reading only, of the two that the first init_async_signal_handler() of
// this process opens. Return -1 if this is not true.
static int start_and_find_signal_pipe()
{
  const std::set<int> before = list_open_fds();
  init_async_signal_handler();
  const std::set<int> after = list_open_fds();
  int read_fd = -1;
  int count = 0;
  for (int fd : after) {
    if (before.count(fd) == 0) {
      ++count;
      if ((fcntl(fd, F_GETFL) & O_ACCMODE) == O_RDONLY) {
        read_fd = fd;
      }
    }
  }
  return count == 2 ? read_fd : -1;
}

// Return the number of bytes in a pipe.
static int pipe_bytes(int fd)
{
  int n = -1;
  child_check(ioctl(fd, FIONREAD, &n) == 0, "FIONREAD");
  return n;
}

static void drain(int fd)
{
  char buf[4096];
  while (read(fd, buf, sizeof(buf)) > 0) {
  }
}

static Counter term_calls;

static void count_term(int)
{
  term_calls.add();
}

// Fill the pipe with records of signum while the gated callback runs.
// The last records do not go into the pipe, so the handler sets the
// pending bit of signum. Then empty the pipe: only the bit stays.
static void set_pending_bit(int read_fd, int signum)
{
  for (int i = 0; i < burst_signals; ++i) {
    queue_async_signal(signum);
  }
  drain(read_fd);
}

static void old_records_dropped()
{
  // This process is new, so the first start opens the pipe.
  const int read_fd = start_and_find_signal_pipe();
  child_check(read_fd >= 0, "cannot find the signal pipe");
  register_async_signal_handler(SIGUSR1, gated_usr1);
  register_async_signal_handler(SIGUSR2, count_usr2);
  queue_async_signal(SIGUSR1);
  child_check(gated_entered.wait_for(1), "the first callback did not start");

  // Keep a pending bit and a record of SIGUSR2 for the next start.
  set_pending_bit(read_fd, SIGUSR2);
  queue_async_signal(SIGUSR2);
  const int bytes = pipe_bytes(read_fd);
  child_check(bytes > 0, "the record is not in the pipe");

  // shutdown sets the stop flag, and then writes a wake record. When the
  // wake record is in the pipe, the thread stops after the callback, and
  // does not read the pipe again.
  std::thread stopper([] { shutdown_async_signal_handler(); });
  const auto deadline = std::chrono::steady_clock::now() + wait_limit;
  while (pipe_bytes(read_fd) == bytes &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  child_check(pipe_bytes(read_fd) > bytes, "shutdown did not wake the thread");
  gate.open();
  stopper.join();
  child_check(usr2_calls.get() == 0, "the thread did not stop");

  // The next start must drop the old record and the old bit.
  reset_async_test_state();
  init_async_signal_handler();
  child_check(pipe_bytes(read_fd) == 0, "the old record is in the pipe");
  register_async_signal_handler(SIGUSR1, gated_usr1);
  register_async_signal_handler(SIGUSR2, count_usr2);
  register_async_signal_handler(SIGTERM, count_term);
  queue_async_signal(SIGUSR1);
  child_check(gated_entered.wait_for(1), "the callback did not start");
  // The thread dispatches the pending bits in the order of the signal
  // numbers, after it finds the pipe empty. SIGTERM comes after SIGUSR2.
  set_pending_bit(read_fd, SIGTERM);
  gate.open();
  child_check(term_calls.wait_for(1), "SIGTERM was lost");
  child_check(usr2_calls.get() == 0, "an old signal was delivered");
  shutdown_async_signal_handler();
}

TEST(AsyncSignalHandler, OldRecordsAreDroppedAtInit)
{
  expect_clean_exit(old_records_dropped);
}

static void fork_child_starts_own_handler()
{
  // This process is new, so the first start opens the pipe.
  const int read_fd = start_and_find_signal_pipe();
  child_check(read_fd >= 0, "cannot find the signal pipe");
  // Stop the signal thread, so that a record of the child would stay in
  // the pipe. Empty the log queue, so that the log thread is idle at
  // fork().
  shutdown_async_signal_handler();
  g_ceph_context->_log->flush();
  // The wake record of shutdown can stay in the pipe.
  const int bytes = pipe_bytes(read_fd);

  pid_t child = fork();
  if (child == 0) {
    // The child does not call exec(). It starts its own signal thread.
    alarm(child_time_limit);
    const std::set<int> before = list_open_fds();
    init_async_signal_handler();
    const std::set<int> after = list_open_fds();
    child_check(after.count(read_fd) == 1,
                "the child closed its copy of the pipe of the parent");
    child_check(after.size() == before.size() + 2,
                "the child did not open its own pipe");
    register_async_signal_handler(SIGUSR1, count_usr1);
    child_check(pthread_kill(pthread_self(), SIGUSR1) == 0, "pthread_kill");
    child_check(usr1_calls.wait_for(1), "the callback of the child did not run");
    unregister_async_signal_handler(SIGUSR1, count_usr1);
    shutdown_async_signal_handler();
    _exit(0);
  }
  child_check(child > 0, "fork");
  int status = 0;
  child_check(waitpid(child, &status, 0) == child, "waitpid");
  child_check(WIFEXITED(status) && WEXITSTATUS(status) == 0,
              "the child failed");
  child_check(pipe_bytes(read_fd) == bytes,
              "the child wrote into the pipe of the parent");

  // The parent starts again. No callback of the parent runs for the
  // signal of the child.
  init_async_signal_handler();
  register_async_signal_handler(SIGUSR1, count_usr1);
  register_async_signal_handler(SIGUSR2, count_usr2);
  queue_async_signal(SIGUSR2);
  child_check(usr2_calls.wait_for(1), "the queued signal did not run");
  child_check(usr1_calls.get() == 0, "the signal of the child ran a callback");
  shutdown_async_signal_handler();
}

TEST(AsyncSignalHandler, ForkChildStartsOwnHandler)
{
  expect_clean_exit(fork_child_starts_own_handler);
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
