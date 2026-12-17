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
#include <sys/syscall.h>
#endif
#include <unistd.h>

#include <algorithm>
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
#include "common/ceph_json.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/Formatter.h"
#include "global/global_context.h"
#include "global/global_init.h"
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

// The program replaces malloc() and its related functions only with glibc,
// and not with a sanitizer, which replaces them too.
#if defined(__GLIBC__) && !defined(__SANITIZE_ADDRESS__) && \
    !defined(__SANITIZE_THREAD__)
#  define FATAL_SIGNAL_TEST_REPLACE_MALLOC 1
#  if defined(__has_feature)
#    if __has_feature(address_sanitizer) || \
        __has_feature(thread_sanitizer) || \
        __has_feature(memory_sanitizer)
#      undef FATAL_SIGNAL_TEST_REPLACE_MALLOC
#    endif
#  endif
#endif

// When this flag is set, an allocation on this thread ends the process with
// kAllocationExitCode. The flag has a constant initializer, thus the
// allocation functions can read it at all times, also before main() and at
// the start of a thread.
static thread_local bool forbid_allocation = false;

static constexpr int kAllocationExitCode = 77;

// what is the name of the allocation function.
static void check_allocation(const char* what)
{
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

// Return true when the thread waits in the write() system call.
static bool is_in_write(pid_t tid)
{
  std::ifstream in("/proc/self/task/" + std::to_string(tid) + "/syscall");
  // The first field is the number of the system call, or "running".
  long nr = -1;
  in >> nr;
  return in && nr == SYS_write;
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

// --- helpers of the parent process ---

static std::string read_file(const fs::path& path)
{
  std::ifstream in(path);
  std::ostringstream ss;
  ss << in.rdbuf();
  return ss.str();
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
  // When the fatal signal handler has an option for its time limit, set it
  // here to kHandlerTimeout.
  set_child_args();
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
  // When the fatal signal handler has an option for its time limit, set it
  // here to kHandlerTimeout.
  set_child_args();
  // stderr of the child is not available, thus do not examine it.
  EXPECT_EXIT({
      prepare_child();
      PrCtl unset_dumpable;
      block_stderr();
      alarm(kBlockedReportTimeLimit);
      run_on_thread("crasher", [] { fatal_signal_test_fault(); });
    }, testing::KilledBySignal(SIGSEGV), "");
}

int main(int argc, char **argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE |
                         CINIT_FLAG_NO_MON_CONFIG);
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  // Each death test runs in a new process that runs main() again. Thus
  // global_init() installs the fatal signal handlers in the child process.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  return RUN_ALL_TESTS();
}
