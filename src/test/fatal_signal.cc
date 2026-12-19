// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

// Tests of the fatal signal handler. Each test crashes a child process on
// purpose and examines how the child ended and the crash report that it
// wrote. The program replaces the global operator new, thus it is a
// separate program.

#include <dlfcn.h>
#include <errno.h>
#include <execinfo.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#ifdef __linux__
#include <sys/prctl.h>
#include <sys/syscall.h>
#endif
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <memory>
#include <new>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/Formatter.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "global/signal_handler.h"
#include "include/ceph_assert.h"
#include "include/compat.h"
#include "include/coredumpctl.h"

#include "gtest/gtest.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_
#undef dout_prefix
#define dout_prefix *_dout

namespace fs = std::filesystem;

// --- replacement of the allocation functions ---

#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
#  define FATAL_SIGNAL_TEST_SANITIZER 1
#elif defined(__has_feature)
#  if __has_feature(address_sanitizer) || \
      __has_feature(thread_sanitizer) || \
      __has_feature(memory_sanitizer)
#    define FATAL_SIGNAL_TEST_SANITIZER 1
#  endif
#endif

// The program replaces malloc() and its related functions only with glibc,
// and not with a sanitizer, which replaces them too.
#if defined(__GLIBC__) && !defined(FATAL_SIGNAL_TEST_SANITIZER)
#  define FATAL_SIGNAL_TEST_REPLACE_MALLOC 1
#endif

// Some tests need Linux and glibc: the test hooks of the crash_handler
// thread read the name of the thread from the kernel, the tests read the
// raw frames in the glibc form of backtrace_symbols_fd(), and some tests
// use the replacement of backtrace().
#if defined(__linux__) && defined(__GLIBC__)
#  define SKIP_WITHOUT_LINUX_GLIBC() do { } while (0)
#else
#  define SKIP_WITHOUT_LINUX_GLIBC() \
  GTEST_SKIP() << "the test needs Linux and glibc"
#endif

// When this flag is set, an allocation on this thread ends the process with
// kAllocationExitCode. The flag has a constant initializer, thus the
// allocation functions can read it at all times, also before main() and at
// the start of a thread.
static thread_local bool forbid_allocation = false;

static constexpr int kAllocationExitCode = 77;

// What an allocation on the crash_handler thread does.
enum class crash_thread_action : int {
  none,
  // Wait for all time.
  block,
  // Call abort().
  abort,
  // Write through a null pointer.
  fault,
};
static std::atomic<crash_thread_action> crash_thread_allocation{
  crash_thread_action::none};

// Set when an allocation on the crash_handler thread starts to wait. The
// thread writes the first line of the report before its first allocation.
static std::atomic<bool> crash_thread_blocked{false};

extern volatile int* volatile fatal_signal_test_null;

// Return true on the crash_handler thread of the fatal signal handler.
static bool on_crash_handler_thread()
{
#ifdef __linux__
  char name[16] = {};
  return prctl(PR_GET_NAME, name) == 0 &&
    strcmp(name, "crash_handler") == 0;
#else
  return false;
#endif
}

// what is the name of the allocation function.
static void check_allocation(const char* what)
{
  if (const auto action = crash_thread_allocation.load();
      action != crash_thread_action::none && on_crash_handler_thread()) {
    if (action == crash_thread_action::abort) {
      abort();
    }
    if (action == crash_thread_action::fault) {
      *fatal_signal_test_null = 0;
    }
    crash_thread_blocked = true;
    // pause() returns after a signal handler runs. Wait again.
    for (;;) {
      pause();
    }
  }
  if (forbid_allocation) {
    static const char prefix[] = "unittest_fatal_signal: ";
    static const char suffix[] = " on a thread that must not allocate\n";
    ssize_t r = ::write(STDERR_FILENO, prefix, sizeof(prefix) - 1);
    r = ::write(STDERR_FILENO, what, strlen(what));
    r = ::write(STDERR_FILENO, suffix, sizeof(suffix) - 1);
    (void)r;
    _exit(kAllocationExitCode);
  }
}

#ifdef FATAL_SIGNAL_TEST_REPLACE_MALLOC
// Replace the functions of the malloc() family, as the glibc manual
// describes in "Replacing malloc". The replacements use the allocator of
// glibc, thus the functions that this program does not replace, for example
// malloc_usable_size(), stay correct. free() is always allowed.
extern "C" {
void* __libc_malloc(size_t size);
void* __libc_calloc(size_t nmemb, size_t size);
void* __libc_realloc(void* p, size_t size);
void __libc_free(void* p);
void* __libc_memalign(size_t alignment, size_t size);
void* __libc_valloc(size_t size);
void* __libc_pvalloc(size_t size);

void* malloc(size_t size)
{
  check_allocation("malloc");
  return __libc_malloc(size);
}

void* calloc(size_t nmemb, size_t size)
{
  check_allocation("calloc");
  return __libc_calloc(nmemb, size);
}

void* realloc(void* p, size_t size)
{
  check_allocation("realloc");
  return __libc_realloc(p, size);
}

void free(void* p)
{
  __libc_free(p);
}

void* memalign(size_t alignment, size_t size)
{
  check_allocation("memalign");
  return __libc_memalign(alignment, size);
}

void* aligned_alloc(size_t alignment, size_t size)
{
  check_allocation("aligned_alloc");
  return __libc_memalign(alignment, size);
}

int posix_memalign(void** memptr, size_t alignment, size_t size)
{
  check_allocation("posix_memalign");
  if (alignment % sizeof(void*) != 0 ||
      (alignment & (alignment - 1)) != 0 || alignment == 0) {
    return EINVAL;
  }
  void* p = __libc_memalign(alignment, size);
  if (!p) {
    return ENOMEM;
  }
  *memptr = p;
  return 0;
}

void* valloc(size_t size)
{
  check_allocation("valloc");
  return __libc_valloc(size);
}

void* pvalloc(size_t size)
{
  check_allocation("pvalloc");
  return __libc_pvalloc(size);
}
} // extern "C"
#endif // FATAL_SIGNAL_TEST_REPLACE_MALLOC

// operator new checks the flag itself, thus the check also works where the
// program does not replace malloc().
static void* allocate(std::size_t size) noexcept
{
  check_allocation("operator new");
  return malloc(size ? size : 1);
}

static void* allocate(std::size_t size, std::align_val_t al) noexcept
{
  check_allocation("operator new");
  std::size_t alignment = std::max(static_cast<std::size_t>(al),
                                   sizeof(void*));
  void* p = nullptr;
  if (posix_memalign(&p, alignment, size ? size : 1) != 0) {
    return nullptr;
  }
  return p;
}

void* operator new(std::size_t size)
{
  void* p = allocate(size);
  if (!p) {
    throw std::bad_alloc();
  }
  return p;
}

void* operator new[](std::size_t size)
{
  return operator new(size);
}

void* operator new(std::size_t size, const std::nothrow_t&) noexcept
{
  return allocate(size);
}

void* operator new[](std::size_t size, const std::nothrow_t&) noexcept
{
  return allocate(size);
}

void* operator new(std::size_t size, std::align_val_t al)
{
  void* p = allocate(size, al);
  if (!p) {
    throw std::bad_alloc();
  }
  return p;
}

void* operator new[](std::size_t size, std::align_val_t al)
{
  return operator new(size, al);
}

void* operator new(std::size_t size, std::align_val_t al,
                   const std::nothrow_t&) noexcept
{
  return allocate(size, al);
}

void* operator new[](std::size_t size, std::align_val_t al,
                     const std::nothrow_t&) noexcept
{
  return allocate(size, al);
}

void operator delete(void* p) noexcept
{
  free(p);
}

void operator delete[](void* p) noexcept
{
  free(p);
}

void operator delete(void* p, std::size_t) noexcept
{
  free(p);
}

void operator delete[](void* p, std::size_t) noexcept
{
  free(p);
}

void operator delete(void* p, const std::nothrow_t&) noexcept
{
  free(p);
}

void operator delete[](void* p, const std::nothrow_t&) noexcept
{
  free(p);
}

void operator delete(void* p, std::align_val_t) noexcept
{
  free(p);
}

void operator delete[](void* p, std::align_val_t) noexcept
{
  free(p);
}

void operator delete(void* p, std::size_t, std::align_val_t) noexcept
{
  free(p);
}

void operator delete[](void* p, std::size_t, std::align_val_t) noexcept
{
  free(p);
}

void operator delete(void* p, std::align_val_t,
                     const std::nothrow_t&) noexcept
{
  free(p);
}

void operator delete[](void* p, std::align_val_t,
                       const std::nothrow_t&) noexcept
{
  free(p);
}

// --- replacement of backtrace() ---

// The program replaces backtrace() only with glibc. Other C libraries
// declare it with different types, for example FreeBSD declares
// size_t backtrace(void**, size_t). The tests that need the replacement
// skip without it.
#if defined(__GLIBC__)
#  define FATAL_SIGNAL_TEST_REPLACE_BACKTRACE 1
#  define SKIP_WITHOUT_BACKTRACE_REPLACEMENT() do { } while (0)
#else
#  define SKIP_WITHOUT_BACKTRACE_REPLACEMENT() \
  GTEST_SKIP() << "the test replaces backtrace() only with glibc"
#endif

// What backtrace() does.
enum class backtrace_action : int {
  // Call the backtrace() of the C library.
  none,
  // Cause SIGSEGV.
  fault,
  // Wait for all time.
  block,
  // Set backtrace_reached, then call the backtrace() of the C library.
  set_flag,
};
static std::atomic<backtrace_action> backtrace_mode{backtrace_action::none};

// backtrace() was called with the mode set_flag. A different thread then
// knows that the crashed thread claimed the crash.
static std::atomic<bool> backtrace_reached{false};
static_assert(std::atomic<bool>::is_always_lock_free);

#ifdef FATAL_SIGNAL_TEST_REPLACE_BACKTRACE
using backtrace_fn = int (*)(void**, int);

static backtrace_fn find_libc_backtrace()
{
  return reinterpret_cast<backtrace_fn>(dlsym(RTLD_NEXT, "backtrace"));
}

// The maximum number of frames that the replacement of backtrace() gives.
static constexpr int kMaxBacktraceFrames = 64;

// Find the function before the first call of backtrace(), thus not in a
// signal handler.
static const backtrace_fn libc_backtrace = find_libc_backtrace();

// The program defines backtrace(), thus the fatal signal handler, which is
// in the static library libglobal, calls this function. A test can make the
// capture of the frames fault or wait.
extern "C" int backtrace(void** buffer, int size)
{
  switch (backtrace_mode.load()) {
  case backtrace_action::fault:
    *fatal_signal_test_null = 0;
    break;
  case backtrace_action::block:
    for (;;) {
      pause();
    }
  case backtrace_action::set_flag:
    backtrace_reached = true;
    break;
  case backtrace_action::none:
    break;
  }
  if (!libc_backtrace || size <= 0) {
    return 0;
  }
  // Remove the frame of this function, thus the result is the same as the
  // result of the backtrace() of the C library.
  void* frames[kMaxBacktraceFrames + 1];
  int n = libc_backtrace(frames, std::min(size, kMaxBacktraceFrames) + 1);
  n = std::max(n - 1, 0);
  std::copy_n(frames + 1, n, buffer);
  return n;
}
#endif // FATAL_SIGNAL_TEST_REPLACE_BACKTRACE

// --- functions that crash ---

// The tests write through this pointer to cause a fault. The pointer is
// volatile, thus the compiler cannot see that it is null and keeps the
// store. A real fault gives the signal to the faulting thread, with the
// faulting instruction in the signal frame, as in a real crash.
volatile int* volatile fatal_signal_test_null = nullptr;

// Cause SIGSEGV. The function has external linkage and is not inline, thus
// the backtrace shows its name.
__attribute__((noinline)) void fatal_signal_test_fault()
{
  *fatal_signal_test_null = 0;
}

__attribute__((noinline)) void fatal_signal_test_abort()
{
  ceph_abort_msg("fatal signal test abort");
}

// --- helpers of the child process ---

// The longest time that a child process can run. A child that runs longer
// gets SIGALRM. Under CPU load, a child that does not wait can run for some
// seconds.
static constexpr unsigned kChildTimeLimit = 15;

// The time limit of the crash report on the crashed thread, in seconds, for
// the tests that block the crash report.
static constexpr unsigned kHandlerTimeout = 1;

// The longest time that a child process can run after the fault, when the
// test blocks the crash report: the time limit of the report and a margin
// for CPU load.
static constexpr unsigned kBlockedReportTimeLimit = kHandlerTimeout + 9;

// The time limits of the crash_handler thread in src/global/signal_handler.cc:
// the wait for the frames of the crashed thread, and the wait for the end of
// the process after the report.
static constexpr unsigned kFramesTimeLimit = 5;
static constexpr unsigned kEndTimeLimit = 2;

// The longest time that a child process can run after the fault, when the
// capture of the frames does not end. The crash_handler thread ends the
// process after its two time limits. The rest is a margin for CPU load.
static constexpr unsigned kCaptureBlockedTimeLimit =
  kFramesTimeLimit + kEndTimeLimit + 9;

// The timeout of the crashed thread in the tests in which a fatal signal
// stops the report on the crash_handler thread. The alarm of the child
// process comes long before it.
static constexpr unsigned kLongHandlerTimeout = 60;
static_assert(kChildTimeLimit * 3 < kLongHandlerTimeout);

// The time limit of the crash_handler thread after a failed report: it
// ends the process when the crashed thread does not.
static constexpr unsigned kFailedReportTimeLimit =
  kFramesTimeLimit + kEndTimeLimit;

// The longest time that a child process can run after the fault, when the
// capture of the frames does not end and the report fails. The
// crash_handler thread waits for the frames, fails, and ends the process
// after kFailedReportTimeLimit. The rest is a margin for CPU load.
static constexpr unsigned kFailedReportBlockedTimeLimit =
  kFramesTimeLimit + kFailedReportTimeLimit + 9;
static_assert(kFailedReportBlockedTimeLimit < kLongHandlerTimeout);

// The exit status of a child process that cannot prepare its test.
static constexpr int kSetupFailedExitCode = 3;

[[noreturn]] static void child_fail(const std::string& what)
{
  std::string msg = "unittest_fatal_signal: " + what + "\n";
  ssize_t r = ::write(STDERR_FILENO, msg.data(), msg.size());
  (void)r;
  _exit(kSetupFailedExitCode);
}

// The longest wait of a test for an event, for example for a thread.
static constexpr auto kWaitLimit = std::chrono::seconds(3);

// Wait until done() returns true. If it does not in kWaitLimit, end the
// child process with kSetupFailedExitCode. what names the event.
template <typename F>
static void wait_until(F done, const char* what)
{
  const auto end = std::chrono::steady_clock::now() + kWaitLimit;
  while (!done()) {
    if (std::chrono::steady_clock::now() > end) {
      child_fail(std::string("timeout: ") + what);
    }
    std::this_thread::yield();
  }
}

// Prepare the child process for a crash.
static void prepare_child()
{
  // Prevent core dumps for the full life of the child process, also outside
  // the scope of PrCtl. When core_pattern is a pipe, the kernel ignores a
  // limit of 0, but it does not dump a core when the limit is 1. When
  // core_pattern is a file, a limit of 1 also prevents the core. A process
  // cannot raise its hard limit. With a hard limit of 0, use 0: a file
  // core_pattern then gets no core, and a pipe core_pattern gets the limit
  // 0. systemd-coredump, for example, then stores no core file.
  struct rlimit rlim;
  if (getrlimit(RLIMIT_CORE, &rlim) < 0) {
    child_fail(std::string("getrlimit: ") + strerror(errno));
  }
  const rlim_t limit = rlim.rlim_max < 1 ? rlim.rlim_max : 1;
  rlim.rlim_cur = limit;
  rlim.rlim_max = limit;
  if (setrlimit(RLIMIT_CORE, &rlim) < 0) {
    child_fail(std::string("setrlimit: ") + strerror(errno));
  }
  alarm(kChildTimeLimit);
}

// Run fn on a new thread with the given name, and wait for the thread.
template <typename F>
static void run_on_thread(const char* name, F fn)
{
  std::thread t([name, fn] {
    ceph_pthread_setname(name);
    fn();
  });
  t.join();
}

static void crash_on_thread(const char* name)
{
  PrCtl unset_dumpable;
  run_on_thread(name, [] { fatal_signal_test_fault(); });
}

// Crash on a new thread that must not allocate memory.
static void crash_without_allocation(const char* name)
{
  PrCtl unset_dumpable;
  run_on_thread(name, [] {
    forbid_allocation = true;
    fatal_signal_test_fault();
  });
}

#ifdef __linux__
// Return the ID of the thread with the given name, or 0.
static pid_t find_thread(const std::string& name)
{
  for (const auto& e : fs::directory_iterator("/proc/self/task")) {
    std::ifstream in(e.path() / "comm");
    std::string comm;
    std::getline(in, comm);
    if (comm == name) {
      return atoi(e.path().filename().c_str());
    }
  }
  return 0;
}

// Return the ID of the thread with the given name, or 0 if no such thread
// exists after kWaitLimit. A new thread sets its own name when it starts to
// run, thus one call of find_thread() can miss it.
static pid_t wait_for_thread(const std::string& name)
{
  const auto end = std::chrono::steady_clock::now() + kWaitLimit;
  for (;;) {
    if (const pid_t tid = find_thread(name); tid != 0) {
      return tid;
    }
    if (std::chrono::steady_clock::now() > end) {
      return 0;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

// The number of the system call in which the thread waits, or -1.
static long current_syscall(pid_t tid)
{
  std::ifstream in("/proc/self/task/" + std::to_string(tid) + "/syscall");
  // The first field is the number of the system call, or "running".
  long nr = -1;
  in >> nr;
  return in ? nr : -1;
}

// Return true when the thread waits in the write() system call.
static bool is_in_write(pid_t tid)
{
  return current_syscall(tid) == SYS_write;
}

// Return true when the thread waits in poll().
static bool is_in_poll(pid_t tid)
{
  const long nr = current_syscall(tid);
#ifdef SYS_poll
  if (nr == SYS_poll) {
    return true;
  }
#endif
  return nr == SYS_ppoll;
}

// Make the log thread wait in write() for all time. The log thread then
// holds the flush lock of the log.
static void block_log_thread(const fs::path& dir)
{
  const fs::path fifo = dir / "log.fifo";
  if (mkfifo(fifo.c_str(), 0600) < 0) {
    child_fail(std::string("mkfifo: ") + strerror(errno));
  }
  // The log opens the write end of the FIFO. That open waits until the FIFO
  // has a reader. Thus open the read end first. Never read from it.
  const int rfd = ::open(fifo.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC);
  if (rfd < 0) {
    child_fail(std::string("open: ") + strerror(errno));
  }
  // Make the FIFO small: the default size depends on the page size.
  const long page_size = sysconf(_SC_PAGESIZE);
  if (fcntl(rfd, F_SETPIPE_SZ, static_cast<int>(page_size)) < 0) {
    child_fail(std::string("F_SETPIPE_SZ: ") + strerror(errno));
  }
  const int fifo_size = fcntl(rfd, F_GETPIPE_SZ);
  if (fifo_size < 0) {
    child_fail(std::string("F_GETPIPE_SZ: ") + strerror(errno));
  }
  g_conf().set_val_or_die("log_file", fifo.string());
  g_conf().apply_changes(nullptr);

  // Log more text than the FIFO holds. The log thread fills the FIFO, and
  // then waits in write(). Stay below log_max_new entries, thus this thread
  // does not wait for the log thread.
  const std::string text(2048, 'x');
  const int64_t count = fifo_size / static_cast<int64_t>(text.size()) + 16;
  if (count >= g_conf().get_val<int64_t>("log_max_new")) {
    child_fail("the FIFO is too large: " + std::to_string(fifo_size));
  }
  for (int64_t i = 0; i < count; ++i) {
    ldout(g_ceph_context, 0) << text << dendl;
  }

  const pid_t tid = wait_for_thread("log");
  if (tid == 0) {
    child_fail("cannot find the log thread");
  }
  wait_until([tid] { return is_in_write(tid); },
             "the log thread waits in write()");
}
#endif // __linux__

// Replace stderr with a full pipe that nobody reads. A write to stderr then
// waits for all time.
static void block_stderr()
{
  int fds[2];
  if (pipe(fds) < 0) {
    child_fail(std::string("pipe: ") + strerror(errno));
  }
  for (int fd : fds) {
    if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
      child_fail(std::string("fcntl: ") + strerror(errno));
    }
  }
  const int flags = fcntl(fds[1], F_GETFL);
  if (flags < 0 || fcntl(fds[1], F_SETFL, flags | O_NONBLOCK) < 0) {
    child_fail(std::string("fcntl: ") + strerror(errno));
  }
  // Fill the pipe with large writes, then with writes of one byte. A small
  // write must also wait.
  const char buf[4096] = {};
  for (std::size_t len : {sizeof(buf), std::size_t(1)}) {
    for (;;) {
      if (::write(fds[1], buf, len) < 0) {
        if (errno == EAGAIN) {
          break;
        }
        child_fail(std::string("write: ") + strerror(errno));
      }
    }
  }
  if (fcntl(fds[1], F_SETFL, flags) < 0) {
    child_fail(std::string("fcntl: ") + strerror(errno));
  }
  // Keep the read end open, else a write gets EPIPE.
  if (dup2(fds[1], STDERR_FILENO) < 0) {
    child_fail(std::string("dup2: ") + strerror(errno));
  }
}

// The name of the file that gets stderr of the child process.
static constexpr const char* kStderrFile = "stderr";

// Send stderr to a file in dir. The parent process then reads the full text.
static void capture_stderr(const fs::path& dir)
{
  const fs::path path = dir / kStderrFile;
  const int fd = ::open(path.c_str(),
                        O_WRONLY | O_CREAT | O_TRUNC | O_APPEND | O_CLOEXEC,
                        0600);
  if (fd < 0) {
    child_fail(std::string("open: ") + strerror(errno));
  }
  if (dup2(fd, STDERR_FILENO) < 0) {
    child_fail(std::string("dup2: ") + strerror(errno));
  }
  ::close(fd);
}

// Wait until flag is true, at most kWaitLimit.
static void wait_for(const std::atomic<bool>& flag, const char* what)
{
  wait_until([&flag] { return flag.load(); }, what);
}

// Wait for a child process. Return true when it ended by signum.
static bool child_killed_by(pid_t pid, int signum)
{
  int status = 0;
  while (waitpid(pid, &status, 0) < 0) {
    if (errno != EINTR) {
      child_fail(std::string("waitpid: ") + strerror(errno));
    }
  }
  return WIFSIGNALED(status) && WTERMSIG(status) == signum;
}

// --- helpers of the parent process ---

static std::string read_file(const fs::path& path)
{
  std::ifstream in(path);
  std::ostringstream ss;
  ss << in.rdbuf();
  return ss.str();
}

static std::size_t count_of(std::string_view text, std::string_view what)
{
  std::size_t n = 0;
  for (auto pos = text.find(what); pos != std::string_view::npos;
       pos = text.find(what, pos + what.size())) {
    ++n;
  }
  return n;
}

// The text of the first line of a crash report.
static constexpr std::string_view kCaughtSegv =
  "*** Caught signal (Segmentation fault) **\n in thread ";

// A frame of backtrace_symbols_fd(): no space before the address. The report
// of the crash_handler thread has " [0x".
static constexpr std::string_view kRawFrameEnd = ")[0x";

// A frame of the report of the crash_handler thread.
static constexpr std::string_view kReportFrame = "\n 1: ";

// Return true when err has a raw frame of fatal_signal_test_fault(). The
// name is not demangled.
static bool has_raw_fault_frame(const std::string& err)
{
  std::istringstream in(err);
  for (std::string line; std::getline(in, line); ) {
    if (line.find("fatal_signal_test_fault") != std::string::npos &&
        line.find(kRawFrameEnd) != std::string::npos) {
      return true;
    }
  }
  return false;
}

static std::string json_string(JSONParser& parser, std::string_view key)
{
  JSONObj* obj = parser.find_obj(key);
  return obj ? obj->get_data() : std::string();
}

// The parent process gives the test directory to the child process with
// these environment variables.
static constexpr const char* kDirEnv = "CEPH_TEST_FATAL_SIGNAL_DIR";
static constexpr const char* kParentEnv = "CEPH_TEST_FATAL_SIGNAL_PARENT";

class FatalSignalDeathTest : public ::testing::Test {
protected:
  void SetUp() override {
    const char* parent = getenv(kParentEnv);
    const char* d = getenv(kDirEnv);
    if (parent && d && atoi(parent) == getppid()) {
      // This is the child process of a death test.
      is_child = true;
      dir = d;
    } else {
      std::string tmpl =
        (fs::temp_directory_path() / "unittest_fatal_signal.XXXXXX").string();
      ASSERT_NE(nullptr, mkdtemp(tmpl.data())) << strerror(errno);
      dir = tmpl;
      if (const char* args = getenv("CEPH_ARGS"); args) {
        saved_ceph_args = args;
      }
      setenv(kDirEnv, dir.c_str(), 1);
      setenv(kParentEnv, std::to_string(getpid()).c_str(), 1);
    }
    crash_dir = dir / "crash";
    log_file = dir / "log";
    if (!is_child) {
      ASSERT_TRUE(fs::create_directory(crash_dir));
    }
  }

  void TearDown() override {
    if (is_child) {
      return;
    }
    unsetenv(kDirEnv);
    unsetenv(kParentEnv);
    if (saved_ceph_args) {
      setenv("CEPH_ARGS", saved_ceph_args->c_str(), 1);
    } else {
      unsetenv("CEPH_ARGS");
    }
    std::error_code ec;
    fs::remove_all(dir, ec);
    EXPECT_FALSE(ec) << ec.message();
  }

  // Set the options of the child process. The child process reads them
  // from CEPH_ARGS in global_init(). extra adds options.
  void set_child_args(const std::string& extra = {}) {
    if (is_child) {
      return;
    }
    std::string args = "--crash_dir=" + crash_dir.string() +
      " --log_file=" + log_file.string() +
      " --log_to_file=true --log_to_stderr=false --err_to_stderr=false";
    if (!extra.empty()) {
      args += " " + extra;
    }
    setenv("CEPH_ARGS", args.c_str(), 1);
  }

  std::vector<fs::path> crash_entries() const {
    std::vector<fs::path> entries;
    for (const auto& e : fs::directory_iterator(crash_dir)) {
      entries.push_back(e.path());
    }
    return entries;
  }

  // Parse the meta file of the only crash entry.
  void parse_meta(JSONParser& parser) {
    auto entries = crash_entries();
    ASSERT_EQ(1u, entries.size());
    std::string meta = read_file(entries[0] / "meta");
    ASSERT_TRUE(parser.parse(meta)) << meta;
  }

  // The frames of the meta file of the only crash entry. Each element is
  // the JSON text of a string.
  void meta_frames(std::vector<std::string>& frames) {
    JSONParser parser;
    ASSERT_NO_FATAL_FAILURE(parse_meta(parser));
    JSONObj* bt = parser.find_obj("backtrace");
    ASSERT_NE(nullptr, bt);
    ASSERT_TRUE(bt->is_array());
    frames = bt->get_array_elements();
  }

  // The stderr of the child process, after capture_stderr().
  std::string child_stderr() const {
    return read_file(dir / kStderrFile);
  }

  // A fatal signal on the crash_handler thread stops its report. The
  // crashed thread writes the raw frames, with no allocation, and ends the
  // process by its own signal. The alarm of prepare_child() is shorter
  // than the timeout of the crashed thread, thus the crashed thread does
  // not wait for its timeout.
  void expect_failed_report(crash_thread_action action) {
    set_child_args("--fatal_signal_handler_timeout=" +
                   std::to_string(kLongHandlerTimeout));
    EXPECT_EXIT({
        prepare_child();
        capture_stderr(dir);
        PrCtl unset_dumpable;
        run_on_thread("crasher", [action] {
          crash_thread_allocation = action;
          forbid_allocation = true;
          fatal_signal_test_fault();
        });
      }, testing::KilledBySignal(SIGSEGV), "");

    // The crash_handler thread wrote the first line before its first
    // allocation, and the crashed thread wrote the frames.
    const std::string err = child_stderr();
    EXPECT_EQ(1u, count_of(err, kCaughtSegv)) << err;
    EXPECT_NE(std::string::npos, err.find("thread_name:crasher\n")) << err;
    EXPECT_TRUE(has_raw_fault_frame(err)) << err;
    EXPECT_EQ(std::string::npos, err.find(kReportFrame)) << err;
    EXPECT_TRUE(crash_entries().empty());
  }

  // Examine the stderr of a degraded report: the first line of the crashed
  // thread and its raw frames, and no report of the crash_handler thread.
  void expect_degraded_report(const std::string& err) {
    EXPECT_EQ(1u, count_of(err, kCaughtSegv)) << err;
    EXPECT_TRUE(has_raw_fault_frame(err)) << err;
    EXPECT_EQ(std::string::npos, err.find(kReportFrame)) << err;
    EXPECT_TRUE(crash_entries().empty());
  }

  bool is_child = false;
  fs::path dir;
  fs::path crash_dir;
  fs::path log_file;
  std::optional<std::string> saved_ceph_args;
};

// The operator new of this program must replace the operator new that the
// Ceph libraries use. Else the test of the allocations in the fatal signal
// handler cannot find them.
TEST_F(FatalSignalDeathTest, NewReplacementCoversCephCommon)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      PrCtl unset_dumpable;
      // Formatter::create() is in libceph-common. It calls operator new.
      run_on_thread("allocator", [] {
        forbid_allocation = true;
        std::unique_ptr<ceph::Formatter> f(
          ceph::Formatter::create("json", "json-pretty", ""));
        forbid_allocation = false;
      });
    }, testing::ExitedWithCode(kAllocationExitCode),
    "operator new on a thread that must not allocate");
}

// The malloc() of this program must replace the malloc() that the libraries
// use, for example glibc.
TEST_F(FatalSignalDeathTest, MallocReplacementCoversLibraries)
{
#ifndef FATAL_SIGNAL_TEST_REPLACE_MALLOC
  GTEST_SKIP() << "this build does not replace malloc()";
#endif
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      PrCtl unset_dumpable;
      run_on_thread("allocator", [] {
        // The first call of backtrace() can load a library. Do it before the
        // flag is set.
        void* frame[1];
        int n = backtrace(frame, 1);
        forbid_allocation = true;
        // backtrace_symbols() is in glibc. It calls malloc().
        char** symbols = backtrace_symbols(frame, n);
        forbid_allocation = false;
        free(symbols);
      });
    }, testing::ExitedWithCode(kAllocationExitCode),
    "malloc on a thread that must not allocate");
}

TEST_F(FatalSignalDeathTest, ReportContent)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      crash_on_thread("crasher");
    }, testing::KilledBySignal(SIGSEGV),
    "\\*\\*\\* Caught signal \\(Segmentation fault\\) \\*\\*\n"
    " in thread [0-9a-f]+ thread_name:crasher\n"
    ".* 1: .*\n 2: ");

  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  for (auto f : {"meta", "log", "done"}) {
    EXPECT_TRUE(fs::exists(entries[0] / f)) << f;
  }

  JSONParser parser;
  ASSERT_NO_FATAL_FAILURE(parse_meta(parser));
  for (auto key : {"crash_id", "timestamp", "process_name", "entity_name",
                   "ceph_version", "backtrace"}) {
    EXPECT_NE(nullptr, parser.find_obj(key)) << key;
  }
  EXPECT_EQ(entries[0].filename().string(), json_string(parser, "crash_id"));
  // The process name is the name of the main thread: at most 15 characters.
  std::string process_name = json_string(parser, "process_name");
  EXPECT_FALSE(process_name.empty());
  EXPECT_TRUE(std::string_view("unittest_fatal_signal").starts_with(
                process_name)) << process_name;
  EXPECT_EQ(nullptr, parser.find_obj("assert_condition"));
  EXPECT_EQ(nullptr, parser.find_obj("io_error"));

  JSONObj* bt = parser.find_obj("backtrace");
  ASSERT_NE(nullptr, bt);
  ASSERT_TRUE(bt->is_array());
  // Each element is the JSON text of a string.
  auto frames = bt->get_array_elements();
  ASSERT_FALSE(frames.empty());
  for (const auto& frame : frames) {
    ASSERT_GE(frame.size(), 2u);
    EXPECT_EQ('"', frame.front()) << frame;
  }
  // Do not examine the order of the frames: the first frames depend on the
  // build type.
  EXPECT_TRUE(std::any_of(frames.begin(), frames.end(), [](const auto& f) {
    return f.find("fatal_signal_test_fault") != std::string::npos;
  }));

  std::string crash_log = read_file(entries[0] / "log");
  EXPECT_NE(std::string::npos,
            crash_log.find("--- begin dump of recent events ---"));
  EXPECT_NE(std::string::npos,
            crash_log.find("--- end dump of recent events ---"));

  std::string log = read_file(log_file);
  EXPECT_NE(std::string::npos,
            log.find("*** Caught signal (Segmentation fault) **"));
}

TEST_F(FatalSignalDeathTest, AbortContent)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      PrCtl unset_dumpable;
      run_on_thread("aborter", [] { fatal_signal_test_abort(); });
    }, testing::KilledBySignal(SIGABRT),
    "\\*\\*\\* Caught signal \\(Aborted\\) \\*\\*\n"
    " in thread [0-9a-f]+ thread_name:aborter\n");

  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  EXPECT_TRUE(fs::exists(entries[0] / "done"));

  JSONParser parser;
  ASSERT_NO_FATAL_FAILURE(parse_meta(parser));
  EXPECT_EQ("abort", json_string(parser, "assert_condition"));
  EXPECT_NE(std::string::npos,
            json_string(parser, "assert_func").find("fatal_signal_test_abort"));
  EXPECT_NE(std::string::npos,
            json_string(parser, "assert_file").find("fatal_signal.cc"));
  EXPECT_GT(atoi(json_string(parser, "assert_line").c_str()), 0);
  EXPECT_EQ("aborter", json_string(parser, "assert_thread_name"));
  EXPECT_NE(std::string::npos,
            json_string(parser, "assert_msg").find(
              "ceph_abort_msg(\"fatal signal test abort\")"));
}

TEST_F(FatalSignalDeathTest, KillFromOtherThread)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      PrCtl unset_dumpable;
      run_on_thread("killer", [] {
        kill(getpid(), SIGABRT);
        // A different thread can handle the signal. Wait for the end of the
        // process.
        for (;;) {
          pause();
        }
      });
    }, testing::KilledBySignal(SIGABRT),
    "\\*\\*\\* Caught signal \\(Aborted\\) \\*\\*\n");

  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  EXPECT_TRUE(fs::exists(entries[0] / "meta"));
  EXPECT_TRUE(fs::exists(entries[0] / "done"));
}

// After an I/O error, the fatal signal handler ends the process with the
// exit status EIO, and does not raise the signal again.
TEST_F(FatalSignalDeathTest, IoErrorExitsWithEIO)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      // The device code records the error before it aborts.
      note_io_error_event("fatal_signal_test_dev", "/fatal/signal/test", -EIO,
                          2, 4096, 8192);
      crash_on_thread("crasher");
    }, testing::ExitedWithCode(EIO),
    "\\*\\*\\* Caught signal \\(Segmentation fault\\) \\*\\*\n");

  JSONParser parser;
  ASSERT_NO_FATAL_FAILURE(parse_meta(parser));
  EXPECT_EQ("true", json_string(parser, "io_error"));
  EXPECT_EQ("fatal_signal_test_dev", json_string(parser, "io_error_devname"));
  EXPECT_EQ("/fatal/signal/test", json_string(parser, "io_error_path"));
  EXPECT_EQ(std::to_string(-EIO), json_string(parser, "io_error_code"));
}

// The fatal signal handler must not allocate memory on the crashed thread:
// the crashed thread can hold the lock of the allocator, or the heap can be
// corrupt.
TEST_F(FatalSignalDeathTest, CrashedThreadDoesNotAllocate)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      PrCtl unset_dumpable;
      run_on_thread("crasher", [] {
        forbid_allocation = true;
        fatal_signal_test_fault();
      });
    }, testing::KilledBySignal(SIGSEGV), "");

  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  EXPECT_TRUE(fs::exists(entries[0] / "done"));
}

// The log thread holds a log lock and does not continue. The crash report
// must not wait for all time on the log, and the process must end.
#ifdef __linux__
TEST_F(FatalSignalDeathTest, ReportEndsWhenLogLockIsHeld)
{
  set_child_args("--fatal_signal_handler_timeout=" +
                 std::to_string(kHandlerTimeout));
  EXPECT_EXIT({
      prepare_child();
      block_log_thread(dir);
      // The time limit starts after the setup.
      alarm(kBlockedReportTimeLimit);
      crash_on_thread("crasher");
    }, testing::KilledBySignal(SIGSEGV),
    "\\*\\*\\* Caught signal \\(Segmentation fault\\) \\*\\*\n");

  // The part of the report before the log is complete.
  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  EXPECT_TRUE(fs::exists(entries[0] / "meta"));
}
#endif // __linux__

// Nobody reads stderr, and stderr is full. The process must end.
TEST_F(FatalSignalDeathTest, ReportEndsWhenStderrIsBlocked)
{
  set_child_args("--fatal_signal_handler_timeout=" +
                 std::to_string(kHandlerTimeout));
  // stderr of the child is not available, thus do not examine it.
  EXPECT_EXIT({
      prepare_child();
      PrCtl unset_dumpable;
      block_stderr();
      alarm(kBlockedReportTimeLimit);
      run_on_thread("crasher", [] { fatal_signal_test_fault(); });
    }, testing::KilledBySignal(SIGSEGV), "");
}

// The report starts at the signal trampoline: the frames of the handler are
// not in it. The trampoline is a frame of the C library or of the kernel
// (vDSO, signal page), thus not a frame of this program. The function that
// got the signal comes next. A sanitizer adds frames of its own handler,
// thus the test examines the order only without a sanitizer.
TEST_F(FatalSignalDeathTest, FirstFramesStartAtTheTrampoline)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      crash_on_thread("crasher");
    }, testing::KilledBySignal(SIGSEGV), "");

  std::vector<std::string> frames;
  ASSERT_NO_FATAL_FAILURE(meta_frames(frames));
  auto fault = std::find_if(frames.begin(), frames.end(), [](const auto& f) {
    return f.find("fatal_signal_test_fault") != std::string::npos;
  });
  ASSERT_NE(frames.end(), fault);
#ifndef FATAL_SIGNAL_TEST_SANITIZER
  EXPECT_EQ(1, fault - frames.begin()) << frames[0];
  EXPECT_EQ(std::string::npos, frames[0].find("unittest_fatal_signal("))
    << frames[0];
#endif
}

// Two threads crash at the same time. One of them writes the report, and the
// other one waits for the end of the process.
TEST_F(FatalSignalDeathTest, TwoThreadsCrash)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      PrCtl unset_dumpable;
      std::atomic<int> ready{0};
      auto crasher = [&ready](const char* name) {
        ceph_pthread_setname(name);
        ++ready;
        while (ready.load() < 2) {
        }
        fatal_signal_test_fault();
      };
      std::thread a(crasher, "crasher_a");
      std::thread b(crasher, "crasher_b");
      a.join();
      b.join();
    }, testing::KilledBySignal(SIGSEGV), "");

  const std::string err = child_stderr();
  EXPECT_EQ(1u, count_of(err, kCaughtSegv)) << err;
  EXPECT_EQ(1u, count_of(err, kReportFrame)) << err;
  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  for (auto f : {"meta", "log", "done"}) {
    EXPECT_TRUE(fs::exists(entries[0] / f)) << f;
  }
}

// HeartbeatMap sends SIGABRT to a thread that does not make progress. The
// report names that thread.
TEST_F(FatalSignalDeathTest, PthreadKillNamesTheThread)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      PrCtl unset_dumpable;
      std::atomic<bool> started{false};
      std::thread victim([&started] {
        ceph_pthread_setname("victim");
        started = true;
        for (;;) {
          pause();
        }
      });
      while (!started) {
        std::this_thread::yield();
      }
      std::ofstream(dir / "victim") << std::hex
        << (unsigned long long)victim.native_handle() << std::endl;
      pthread_kill(victim.native_handle(), SIGABRT);
      victim.join();
    }, testing::KilledBySignal(SIGABRT), "");

  std::string victim;
  std::ifstream(dir / "victim") >> victim;
  ASSERT_FALSE(victim.empty());
  const std::string err = child_stderr();
  EXPECT_NE(std::string::npos,
            err.find("*** Caught signal (Aborted) **\n in thread " + victim +
                     " thread_name:victim\n")) << err;
  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  EXPECT_TRUE(fs::exists(entries[0] / "meta"));
  EXPECT_TRUE(fs::exists(entries[0] / "done"));
}

// The crashed thread holds a log lock. The report does not use the log, and
// the process ends without the timeout of the crashed thread: the default
// timeout is longer than the time limit of the child process.
TEST_F(FatalSignalDeathTest, CrashInsideLogLock)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      PrCtl unset_dumpable;
      run_on_thread("crasher", [] {
        g_ceph_context->_log->inject_segv();
        ldout(g_ceph_context, 0) << "fatal signal test" << dendl;
      });
    }, testing::KilledBySignal(SIGSEGV),
    "\\*\\*\\* Caught signal \\(Segmentation fault\\) \\*\\*\n"
    " in thread [0-9a-f]+ thread_name:crasher\n");

  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  EXPECT_TRUE(fs::exists(entries[0] / "meta"));
  EXPECT_TRUE(fs::exists(entries[0] / "done"));
  // The log part of the report writes this file.
  EXPECT_FALSE(fs::exists(entries[0] / "log"));
}

// An allocation on the crash_handler thread waits for all time, as if the
// crashed thread held the lock of the allocator. After its timeout, the
// crashed thread writes the raw frames, with no allocation, and ends the
// process.
TEST_F(FatalSignalDeathTest, ReportEndsWhenCrashHandlerBlocks)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  set_child_args("--fatal_signal_handler_timeout=" +
                 std::to_string(kHandlerTimeout));
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      alarm(kBlockedReportTimeLimit);
      PrCtl unset_dumpable;
      run_on_thread("crasher", [] {
        crash_thread_allocation = crash_thread_action::block;
        forbid_allocation = true;
        fatal_signal_test_fault();
      });
    }, testing::KilledBySignal(SIGSEGV), "");

  // The crash_handler thread wrote the first line before its first
  // allocation, and the crashed thread wrote the frames.
  const std::string err = child_stderr();
  EXPECT_EQ(1u, count_of(err, kCaughtSegv)) << err;
  EXPECT_NE(std::string::npos, err.find("thread_name:crasher\n")) << err;
  EXPECT_TRUE(has_raw_fault_frame(err)) << err;
  EXPECT_EQ(std::string::npos, err.find(kReportFrame)) << err;
  EXPECT_TRUE(crash_entries().empty());
}

// abort() on the crash_handler thread during a report, as malloc() does on
// a corrupt heap. The crashed thread writes the raw frames, with no
// allocation, and ends the process by its own signal.
TEST_F(FatalSignalDeathTest, AbortOnCrashHandlerThread)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  expect_failed_report(crash_thread_action::abort);
}

// A fault on the crash_handler thread during a report. The crashed thread
// writes the raw frames, with no allocation, and ends the process by its
// own signal.
//
// No test covers a fatal signal on the idle crash_handler thread, which
// waits for a request: that test needs a hook in the production code to
// make the idle thread fault or call abort().
TEST_F(FatalSignalDeathTest, FaultOnCrashHandlerThread)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  expect_failed_report(crash_thread_action::fault);
}

// global_init_prefork() stops the crash_handler thread before the fork, and
// global_init_postfork_start() starts it again. A crash after that gets one
// full report.
TEST_F(FatalSignalDeathTest, ReportAfterPreforkAndPostfork)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      g_ceph_context->notify_pre_fork();
      g_ceph_context->notify_post_fork();
      crash_on_thread("crasher");
    }, testing::KilledBySignal(SIGSEGV), "");

  const std::string err = child_stderr();
  EXPECT_EQ(1u, count_of(err, kCaughtSegv)) << err;
  EXPECT_EQ(1u, count_of(err, kReportFrame)) << err;
  EXPECT_FALSE(has_raw_fault_frame(err)) << err;
  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  for (auto f : {"meta", "log", "done"}) {
    EXPECT_TRUE(fs::exists(entries[0] / f)) << f;
  }
}

// With the crash_handler thread stopped, the crashed thread writes the first
// line and the raw frames, with no allocation, and ends the process.
TEST_F(FatalSignalDeathTest, DegradedReportAfterStop)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      g_ceph_context->notify_pre_fork();
      crash_without_allocation("crasher");
    }, testing::KilledBySignal(SIGSEGV), "");

  const std::string err = child_stderr();
  EXPECT_NE(std::string::npos, err.find("thread_name:crasher\n")) << err;
  expect_degraded_report(err);
}

// A child of fork() opens new pipes when it starts the crash_handler
// thread. Here it cannot open them, because it has no free file
// descriptor. The log gets an error line, and a crash in the child uses
// degraded mode.
TEST_F(FatalSignalDeathTest, DegradedReportWhenPipesCannotOpen)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      g_ceph_context->notify_pre_fork();
      g_ceph_context->_log->flush();
      g_ceph_context->_log->stop();
      const pid_t pid = fork();
      if (pid < 0) {
        child_fail(std::string("fork: ") + strerror(errno));
      }
      if (pid == 0) {
        alarm(kChildTimeLimit);
        g_ceph_context->_log->start();
        struct rlimit rlim;
        if (getrlimit(RLIMIT_NOFILE, &rlim) < 0) {
          child_fail(std::string("getrlimit: ") + strerror(errno));
        }
        rlim.rlim_cur = std::min<rlim_t>(rlim.rlim_cur, 256);
        if (setrlimit(RLIMIT_NOFILE, &rlim) < 0) {
          child_fail(std::string("setrlimit: ") + strerror(errno));
        }
        // Use all free file descriptors.
        while (dup(STDERR_FILENO) >= 0) {
        }
        if (errno != EMFILE) {
          child_fail(std::string("dup: ") + strerror(errno));
        }
        g_ceph_context->notify_post_fork();
        g_ceph_context->_log->flush();
        crash_without_allocation("crasher");
        _exit(kSetupFailedExitCode);
      }
      _exit(child_killed_by(pid, SIGSEGV) ? 0 : 1);
    }, testing::ExitedWithCode(0), "");

  const std::string err = child_stderr();
  EXPECT_NE(std::string::npos, err.find("thread_name:crasher\n")) << err;
  expect_degraded_report(err);
  const std::string log = read_file(log_file);
  EXPECT_NE(std::string::npos,
            log.find("crash_handler: cannot open its pipes: (24) Too many "
                     "open files")) << log;
}

// A child of fork() without global_init_prefork() has no crash_handler
// thread. It must not send its request to the thread of its parent.
TEST_F(FatalSignalDeathTest, DegradedReportInForkChild)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      const pid_t pid = fork();
      if (pid < 0) {
        child_fail(std::string("fork: ") + strerror(errno));
      }
      if (pid == 0) {
        PrCtl unset_dumpable;
        fatal_signal_test_fault();
        _exit(kSetupFailedExitCode);
      }
      _exit(child_killed_by(pid, SIGSEGV) ? 0 : 1);
    }, testing::ExitedWithCode(0), "");

  expect_degraded_report(child_stderr());
}

// backtrace() faults on the crashed thread. The report has no frames, and
// the process ends by the signal. The empty backtrace also shows that the
// handler calls the backtrace() of this program.
TEST_F(FatalSignalDeathTest, FaultInCapture)
{
  SKIP_WITHOUT_BACKTRACE_REPLACEMENT();
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      PrCtl unset_dumpable;
      run_on_thread("crasher", [] {
        backtrace_mode = backtrace_action::fault;
        fatal_signal_test_fault();
      });
    }, testing::KilledBySignal(SIGSEGV),
    "\\*\\*\\* Caught signal \\(Segmentation fault\\) \\*\\*\n"
    " in thread [0-9a-f]+ thread_name:crasher\n");

  std::vector<std::string> frames;
  ASSERT_NO_FATAL_FAILURE(meta_frames(frames));
  EXPECT_TRUE(frames.empty());
  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  EXPECT_TRUE(fs::exists(entries[0] / "log"));
  EXPECT_TRUE(fs::exists(entries[0] / "done"));
}

// backtrace() does not return on the crashed thread, thus the crashed thread
// never reaches its timeout. The crash_handler thread writes the report
// without frames after kFramesTimeLimit, and ends the process kEndTimeLimit
// after the report.
TEST_F(FatalSignalDeathTest, BlockInCapture)
{
  SKIP_WITHOUT_BACKTRACE_REPLACEMENT();
  set_child_args();
  const auto start = std::chrono::steady_clock::now();
  EXPECT_EXIT({
      prepare_child();
      alarm(kCaptureBlockedTimeLimit);
      PrCtl unset_dumpable;
      run_on_thread("crasher", [] {
        backtrace_mode = backtrace_action::block;
        fatal_signal_test_fault();
      });
    }, testing::KilledBySignal(SIGSEGV),
    "\\*\\*\\* Caught signal \\(Segmentation fault\\) \\*\\*\n"
    " in thread [0-9a-f]+ thread_name:crasher\n");
  const auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_GE(elapsed, std::chrono::seconds(kFramesTimeLimit + kEndTimeLimit));

  std::vector<std::string> frames;
  ASSERT_NO_FATAL_FAILURE(meta_frames(frames));
  EXPECT_TRUE(frames.empty());
  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  EXPECT_TRUE(fs::exists(entries[0] / "done"));
}

// backtrace() does not return on the crashed thread. The crash_handler
// thread waits for the frames, and abort() then stops its report. Neither
// thread writes the raw frames. After kFailedReportTimeLimit, the
// crash_handler thread ends the process by the signal of the crashed
// thread, long before the timeout of the crashed thread.
TEST_F(FatalSignalDeathTest, FailedReportEndsWhenCaptureBlocks)
{
  SKIP_WITHOUT_BACKTRACE_REPLACEMENT();
  SKIP_WITHOUT_LINUX_GLIBC();
  set_child_args("--fatal_signal_handler_timeout=" +
                 std::to_string(kLongHandlerTimeout));
  const auto start = std::chrono::steady_clock::now();
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      alarm(kFailedReportBlockedTimeLimit);
      PrCtl unset_dumpable;
      run_on_thread("crasher", [] {
        backtrace_mode = backtrace_action::block;
        crash_thread_allocation = crash_thread_action::abort;
        fatal_signal_test_fault();
      });
    }, testing::KilledBySignal(SIGSEGV), "");
  const auto elapsed = std::chrono::steady_clock::now() - start;
  EXPECT_GE(elapsed, std::chrono::seconds(kFailedReportTimeLimit));

  const std::string err = child_stderr();
  EXPECT_EQ(1u, count_of(err, kCaughtSegv)) << err;
  EXPECT_EQ(1u, count_of(err, "thread_name:crasher\n")) << err;
  EXPECT_FALSE(has_raw_fault_frame(err)) << err;
  EXPECT_EQ(std::string::npos, err.find(kReportFrame)) << err;
  EXPECT_TRUE(crash_entries().empty());
}

// A thread name of 16 or more characters: the first line shows its first 15
// characters, as the kernel keeps them.
TEST_F(FatalSignalDeathTest, LongThreadName)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      PrCtl unset_dumpable;
      run_on_thread("twenty_character_nam", [] { fatal_signal_test_fault(); });
    }, testing::KilledBySignal(SIGSEGV),
    "\\*\\*\\* Caught signal \\(Segmentation fault\\) \\*\\*\n"
    " in thread [0-9a-f]+ thread_name:twenty_characte\n");
}

// A value of fatal_signal_handler_timeout that changes at run time applies,
// as a value from the configuration database of the monitors does. The
// default timeout is longer than the time limit of the child process.
TEST_F(FatalSignalDeathTest, TimeoutChangesAtRunTime)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      g_conf().set_val_or_die("fatal_signal_handler_timeout",
                              std::to_string(kHandlerTimeout));
      g_conf().apply_changes(nullptr);
      alarm(kBlockedReportTimeLimit);
      PrCtl unset_dumpable;
      run_on_thread("crasher", [] {
        crash_thread_allocation = crash_thread_action::block;
        fatal_signal_test_fault();
      });
    }, testing::KilledBySignal(SIGSEGV), "");
}

// A second thread crashes while the first crashed thread waits for the
// report. The second thread must wait for the end of the process: a return
// from the handler would let it continue.
TEST_F(FatalSignalDeathTest, SecondCrashedThreadWaits)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  set_child_args("--fatal_signal_handler_timeout=" +
                 std::to_string(kHandlerTimeout));
  EXPECT_EXIT({
      prepare_child();
      alarm(kBlockedReportTimeLimit);
      PrCtl unset_dumpable;
      std::thread second([] {
        ceph_pthread_setname("second");
        wait_for(backtrace_reached, "the crashed thread calls backtrace()");
        raise(SIGABRT);
        _exit(42);
      });
      run_on_thread("crasher", [] {
        crash_thread_allocation = crash_thread_action::block;
        backtrace_mode = backtrace_action::set_flag;
        fatal_signal_test_fault();
      });
      second.join();
    }, testing::KilledBySignal(SIGSEGV), "");
}

// A thread crashes and waits for the report. A different thread calls
// fork(), as SubProcess does. The child does not own the crash of its
// parent: a crash in the child ends the child.
TEST_F(FatalSignalDeathTest, CrashInForkChildOfACrashedProcess)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      PrCtl unset_dumpable;
      std::thread crasher([] {
        ceph_pthread_setname("crasher");
        crash_thread_allocation = crash_thread_action::block;
        backtrace_mode = backtrace_action::set_flag;
        fatal_signal_test_fault();
      });
      wait_for(backtrace_reached, "the crashed thread calls backtrace()");
      // The crash_handler thread wrote the first line of the crash.
      wait_for(crash_thread_blocked, "the crash_handler thread blocks");
      const pid_t pid = fork();
      if (pid < 0) {
        child_fail(std::string("fork: ") + strerror(errno));
      }
      if (pid == 0) {
        // A child of fork() does not inherit the alarm.
        alarm(kChildTimeLimit);
        fatal_signal_test_fault();
        _exit(kSetupFailedExitCode);
      }
      _exit(child_killed_by(pid, SIGSEGV) ? 0 : 1);
    }, testing::ExitedWithCode(0), "");

  // The crash_handler thread of the parent wrote the first line of the
  // parent. The child wrote its own first line and its raw frames.
  const std::string err = child_stderr();
  EXPECT_EQ(2u, count_of(err, kCaughtSegv)) << err;
  EXPECT_NE(std::string::npos, err.find("thread_name:crasher\n")) << err;
  EXPECT_TRUE(has_raw_fault_frame(err)) << err;
}

// A second CephContext that calls start_crash_handler() does not start a
// second thread, and its destruction does not stop the thread of the first
// CephContext.
TEST_F(FatalSignalDeathTest, SecondCephContext)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      CephContext* cct = new CephContext(CEPH_ENTITY_TYPE_CLIENT);
      start_crash_handler(cct);
      cct->put();
      crash_on_thread("crasher");
    }, testing::KilledBySignal(SIGSEGV),
    "\\*\\*\\* Caught signal \\(Segmentation fault\\) \\*\\*\n"
    " in thread [0-9a-f]+ thread_name:crasher\n");

  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  for (auto f : {"meta", "log", "done"}) {
    EXPECT_TRUE(fs::exists(entries[0] / f)) << f;
  }
}

// The steps of global_init_prefork(), fork() and
// global_init_postfork_start(), as a daemon does. A crash in the child gets
// a full report. The parent has no crash_handler thread, and uses degraded
// mode.
TEST_F(FatalSignalDeathTest, DaemonizeFork)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      g_ceph_context->notify_pre_fork();
      g_ceph_context->_log->flush();
      g_ceph_context->_log->stop();
      const pid_t pid = fork();
      if (pid < 0) {
        child_fail(std::string("fork: ") + strerror(errno));
      }
      if (pid == 0) {
        alarm(kChildTimeLimit);
        g_ceph_context->_log->start();
        g_ceph_context->notify_post_fork();
        crash_on_thread("daemon");
        _exit(kSetupFailedExitCode);
      }
      if (!child_killed_by(pid, SIGSEGV)) {
        child_fail("the daemon did not end by SIGSEGV");
      }
      crash_on_thread("parent");
    }, testing::KilledBySignal(SIGSEGV), "");

  const std::string err = child_stderr();
  EXPECT_EQ(2u, count_of(err, kCaughtSegv)) << err;
  EXPECT_EQ(1u, count_of(err, "thread_name:daemon\n")) << err;
  EXPECT_EQ(1u, count_of(err, "thread_name:parent\n")) << err;
  // The report of the daemon.
  EXPECT_EQ(1u, count_of(err, kReportFrame)) << err;
  // The degraded report of the parent.
  EXPECT_TRUE(has_raw_fault_frame(err)) << err;
  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  for (auto f : {"meta", "log", "done"}) {
    EXPECT_TRUE(fs::exists(entries[0] / f)) << f;
  }
}

// The crashed thread holds the stdio lock of stderr. The crash_handler
// thread writes the first line with write(), and waits for the lock when
// it writes the backtrace with std::cerr. After its timeout, the crashed
// thread writes what is missing, without stdio.
TEST_F(FatalSignalDeathTest, ReportEndsWhenStdioLockIsHeld)
{
  set_child_args("--fatal_signal_handler_timeout=" +
                 std::to_string(kHandlerTimeout));
  EXPECT_EXIT({
      prepare_child();
      capture_stderr(dir);
      alarm(kBlockedReportTimeLimit);
      PrCtl unset_dumpable;
      run_on_thread("crasher", [] {
        flockfile(stderr);
        fatal_signal_test_fault();
      });
    }, testing::KilledBySignal(SIGSEGV), "");

  // The first line, one time, and the frames: from the thread or from the
  // crashed thread.
  const std::string err = child_stderr();
  EXPECT_EQ(1u, count_of(err, kCaughtSegv)) << err;
  EXPECT_NE(std::string::npos, err.find("thread_name:crasher\n")) << err;
  EXPECT_NE(std::string::npos, err.find("fatal_signal_test_fault")) << err;
}

#ifdef __linux__
// The thread id of the crasher of ReentryInWaitPhase.
static std::atomic<pid_t> crasher_tid{0};

// The timeout of the crashed thread in ReentryInWaitPhase. The test must
// see the end of the handler for SIGABRT in this time. Under CPU load, that
// can take more than one second.
static constexpr unsigned kReentryHandlerTimeout = 5;

// A fatal signal comes to the crashed thread while it waits for the report.
// The handler sets the default action of the second signal, and returns to
// the wait. The process ends by the first signal, after the timeout.
TEST_F(FatalSignalDeathTest, ReentryInWaitPhase)
{
  SKIP_WITHOUT_LINUX_GLIBC();
  set_child_args("--fatal_signal_handler_timeout=" +
                 std::to_string(kReentryHandlerTimeout));
  EXPECT_EXIT({
      prepare_child();
      alarm(kReentryHandlerTimeout + 9);
      // No PrCtl: only a dumpable process can read
      // /proc/self/task/<tid>/syscall. The core limit of prepare_child()
      // prevents the core.
      std::thread crasher([] {
        ceph_pthread_setname("crasher");
        crasher_tid = static_cast<pid_t>(syscall(SYS_gettid));
        crash_thread_allocation = crash_thread_action::block;
        fatal_signal_test_fault();
      });
      // The crashed thread calls poll() only to wait for the answer.
      wait_until([] {
        const pid_t tid = crasher_tid.load();
        return tid != 0 && is_in_poll(tid);
      }, "the crashed thread waits in poll()");
      pthread_kill(crasher.native_handle(), SIGABRT);
      wait_until([] {
        struct sigaction act;
        return sigaction(SIGABRT, nullptr, &act) == 0 &&
          act.sa_handler == SIG_DFL;
      }, "the handler sets the default action of SIGABRT");
      static const char seen[] =
        "unittest_fatal_signal: SIGABRT entered the handler\n";
      ssize_t r = ::write(STDERR_FILENO, seen, sizeof(seen) - 1);
      (void)r;
      crasher.join();
    }, testing::KilledBySignal(SIGSEGV), "SIGABRT entered the handler");
}

// The test program keeps the CephContext of global_init() here.
static boost::intrusive_ptr<CephContext>* main_cct = nullptr;

// The CephContext that owns the crash_handler thread is destroyed. A
// CephContext that calls start_crash_handler() after that starts a new
// thread, and a crash gets a full report.
TEST_F(FatalSignalDeathTest, CephContextAfterTheOwner)
{
  set_child_args();
  EXPECT_EXIT({
      prepare_child();
      CephContext* next = new CephContext(CEPH_ENTITY_TYPE_CLIENT);
      next->_conf.set_val_or_die("crash_dir", crash_dir.string());
      next->_conf.apply_changes(nullptr);
      next->_log->start();
      // The CephContext of global_init() stops its thread in its
      // destructor. The kernel can remove the thread after
      // pthread_join() returns.
      main_cct->reset();
      wait_until([] { return find_thread("crash_handler") == 0; },
                 "the thread of the first CephContext ends");
      g_ceph_context = next;
      start_crash_handler(next);
      // The new thread sets its name itself.
      wait_until([] { return find_thread("crash_handler") != 0; },
                 "start_crash_handler() starts a thread");
      crash_on_thread("crasher");
    }, testing::KilledBySignal(SIGSEGV),
    "\\*\\*\\* Caught signal \\(Segmentation fault\\) \\*\\*\n"
    " in thread [0-9a-f]+ thread_name:crasher\n");

  auto entries = crash_entries();
  ASSERT_EQ(1u, entries.size());
  for (auto f : {"meta", "log", "done"}) {
    EXPECT_TRUE(fs::exists(entries[0] / f)) << f;
  }
}

// The crash_handler thread blocks the fatal signals and the signals of the
// async signal handler while it waits for a request. A signal from kill()
// then goes to a different thread.
TEST(CrashHandlerThread, BlocksSignals)
{
  const pid_t tid = wait_for_thread("crash_handler");
  ASSERT_NE(0, tid);
  std::ifstream in("/proc/self/task/" + std::to_string(tid) + "/status");
  unsigned long long blocked = 0;
  bool found = false;
  for (std::string line; std::getline(in, line); ) {
    if (line.starts_with("SigBlk:")) {
      blocked = std::stoull(line.substr(7), nullptr, 16);
      found = true;
    }
  }
  ASSERT_TRUE(found);
  for (int signum : {SIGSEGV, SIGABRT, SIGBUS, SIGILL, SIGFPE, SIGXCPU,
                     SIGXFSZ, SIGSYS, SIGTERM, SIGHUP, SIGINT}) {
    EXPECT_TRUE(blocked & (1ULL << (signum - 1))) << signum;
  }
}
#endif // __linux__

int main(int argc, char **argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE |
                         CINIT_FLAG_NO_MON_CONFIG);
  main_cct = &cct;
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  // Each death test runs in a new process that runs main() again. Thus
  // global_init() installs the fatal signal handlers in the child process.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  return RUN_ALL_TESTS();
}
