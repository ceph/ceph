// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "signal_handler.h"

#include <sys/utsname.h>

#include "include/compat.h"
#include "pthread.h"

#include "common/ceph_context.h"
#include "common/config_obs.h"
#include "common/ceph_mutex.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/BackTrace.h"
#include "common/debug.h"
#include "common/JSONFormatter.h"
#include "common/safe_io.h"
#include "common/signal.h"
#include "common/signal_safe.h"
#include "common/Thread.h"
#include "common/version.h"

#include "include/uuid.h"
#include "global/pidfile.h"
#include "log/Log.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <climits>
#include <limits>
#include <cstdint>
#include <fcntl.h>
#include <memory>
#include <poll.h>
#include <signal.h>
#include <sstream>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>
#include <time.h>
#include <type_traits>
#include <utility>
#include <vector>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#include "common/errno.h"
#if defined(_AIX)
extern char *sys_siglist[]; 
#endif 

#define dout_context g_ceph_context

using std::ostringstream;
using std::string;

using ceph::BackTrace;
using ceph::JSONFormatter;

void install_sighandler(int signum, signal_handler_t handler, int flags)
{
  int ret;
  struct sigaction oldact;
  struct sigaction act;
  memset(&act, 0, sizeof(act));

  act.sa_handler = handler;
  sigemptyset(&act.sa_mask);
  act.sa_flags = flags;

  ret = sigaction(signum, &act, &oldact);
  if (ret != 0) {
    char buf[1024];
#if defined(__sun)
    char message[SIG2STR_MAX];
    sig2str(signum,message);
    snprintf(buf, sizeof(buf), "install_sighandler: sigaction returned "
	    "%d when trying to install a signal handler for %s\n",
	     ret, message);
#else
    snprintf(buf, sizeof(buf), "install_sighandler: sigaction returned "
	    "%d when trying to install a signal handler for %s\n",
	     ret, sig_str(signum));
#endif
    dout_emergency(buf);
    exit(1);
  }
}

void sighup_handler(int signum)
{
  g_ceph_context->reopen_logs();
}

// /etc/os-release looks like
//
//   NAME=Fedora
//   VERSION="28 (Server Edition)"
//   ID=fedora
//   VERSION_ID=28
//
// or
//
//   NAME="Ubuntu"
//   VERSION="16.04.3 LTS (Xenial Xerus)"
//   ID=ubuntu
//   ID_LIKE=debian
//
// get_from_os_release("FOO=bar\nTHIS=\"that\"\n", "FOO=", ...) will
// write "bar\0" to out buffer, which is assumed to be as large as the input
// file.
static int parse_from_os_release(
  const char *file, const char *key,
  char *out)
{
  const char *p = strstr(file, key);
  if (!p) {
    return -1;
  }
  const char *start = p + strlen(key);
  const char *end = strchr(start, '\n');
  if (!end) {
    return -1;
  }
  if (*start == '"' && *(end - 1) == '"') {
    ++start;
    --end;
  }
  if (start >= end) {
    return -1;
  }
  memcpy(out, start, end - start);
  out[end - start] = 0;
  return 0;
}


void generate_crash_dump(char *base,
			 const BackTrace& bt,
			 std::map<std::string,std::string> *extra)
{
  if (g_ceph_context &&
      g_ceph_context->_conf->crash_dir.size()) {

    // -- crash dump --
    // id
    ostringstream idss;
    utime_t now = ceph_clock_now();
    now.gmtime(idss);
    uuid_d uuid;
    uuid.generate_random();
    idss << "_" << uuid;
    string id = idss.str();
    std::replace(id.begin(), id.end(), ' ', '_');

    snprintf(base, PATH_MAX, "%s/%s",
	     g_ceph_context->_conf->crash_dir.c_str(),
	     id.c_str());
    int r = ::mkdir(base, 0700);
    if (r >= 0) {
      char fn[PATH_MAX*2];
      snprintf(fn, sizeof(fn)-1, "%s/meta", base);
      int fd = ::open(fn, O_CREAT|O_WRONLY|O_CLOEXEC, 0600);
      if (fd >= 0) {
	JSONFormatter jf(true);
	jf.open_object_section("crash");
	jf.dump_string("crash_id", id);
	now.gmtime(jf.dump_stream("timestamp"));
	jf.dump_string("process_name", g_process_name);
	jf.dump_string("entity_name", g_ceph_context->_conf->name.to_str());
	jf.dump_string("ceph_version", ceph_version_to_str());

	struct utsname u;
	r = uname(&u);
	if (r >= 0) {
	  jf.dump_string("utsname_hostname", u.nodename);
	  jf.dump_string("utsname_sysname", u.sysname);
	  jf.dump_string("utsname_release", u.release);
	  jf.dump_string("utsname_version", u.version);
	  jf.dump_string("utsname_machine", u.machine);
	}
#if defined(__linux__)
	// os-release
	int in = ::open("/etc/os-release", O_RDONLY|O_CLOEXEC);
	if (in >= 0) {
	  char buf[4096];
	  r = safe_read(in, buf, sizeof(buf)-1);
	  if (r >= 0) {
	    buf[r] = 0;
	    char v[4096];
	    if (parse_from_os_release(buf, "NAME=", v) >= 0) {
	      jf.dump_string("os_name", v);
	    }
	    if (parse_from_os_release(buf, "ID=", v) >= 0) {
	      jf.dump_string("os_id", v);
	    }
	    if (parse_from_os_release(buf, "VERSION_ID=", v) >= 0) {
	      jf.dump_string("os_version_id", v);
	    }
	    if (parse_from_os_release(buf, "VERSION=", v) >= 0) {
	      jf.dump_string("os_version", v);
	    }
	  }
	  ::close(in);
	}
#endif

	// assert?
	if (g_assert_condition) {
	  jf.dump_string("assert_condition", g_assert_condition);
	}
	if (g_assert_func) {
	  jf.dump_string("assert_func", g_assert_func);
	}
	if (g_assert_file) {
	  jf.dump_string("assert_file", g_assert_file);
	}
	if (g_assert_line) {
	  jf.dump_unsigned("assert_line", g_assert_line);
	}
	if (g_assert_thread_name[0]) {
	  jf.dump_string("assert_thread_name", g_assert_thread_name);
	}
	if (g_assert_msg[0]) {
	  jf.dump_string("assert_msg", g_assert_msg);
	}

	// eio?
	if (g_eio) {
	  jf.dump_bool("io_error", true);
	  if (g_eio_devname[0]) {
	    jf.dump_string("io_error_devname", g_eio_devname);
	  }
	  if (g_eio_path[0]) {
	    jf.dump_string("io_error_path", g_eio_path);
	  }
	  if (g_eio_error) {
	    jf.dump_int("io_error_code", g_eio_error);
	  }
	  if (g_eio_iotype) {
	    jf.dump_int("io_error_optype", g_eio_iotype);
	  }
	  if (g_eio_offset) {
	    jf.dump_unsigned("io_error_offset", g_eio_offset);
	  }
	  if (g_eio_length) {
	    jf.dump_unsigned("io_error_length", g_eio_length);
	  }
	}

	bt.dump(&jf);

	if (extra) {
	  for (auto& i : *extra) {
	    jf.dump_string(i.first, i.second);
	  }
	}

	jf.close_section();
	ostringstream oss;
	jf.flush(oss);
	string s = oss.str();
	r = safe_write(fd, s.c_str(), s.size());
	(void)r;
	::close(fd);
      }
      snprintf(fn, sizeof(fn)-1, "%s/done", base);
      #ifdef _WIN32
      ::creat(fn, _S_IREAD);
      #else
      ::creat(fn, 0444);
      #endif
    }
  }
}

/// --- fatal signals ---

/**
 * Fatal signal handler and crash_handler thread
 *
 * The fatal signal handler runs on the crashed thread T, in a signal
 * context. The thread "crash_handler" runs in a normal context. It writes
 * the crash report. It blocks all signals while it waits for a request.
 *
 * T does these steps, in this order:
 *   1. Claim the crash, with the fatal signals blocked. Only one thread of
 *      a process writes a crash report. A child of fork() ignores the
 *      claim of its parent.
 *   2. If a crash_handler thread runs in this process, write a request
 *      record into the request pipe.
 *   3. Open the fatal signals. Capture the stack frames, and write a
 *      frames record.
 *   4. Wait for one byte on the answer pipe, at most
 *      fatal_signal_handler_timeout seconds.
 *   5. After the timeout, or with no crash_handler thread (degraded mode),
 *      write to stderr the parts of the report that are missing: the first
 *      line and the raw stack frames.
 *   6. End the process.
 *
 * The crash_handler thread writes the first line to stderr, opens the
 * fatal signals, removes the pid file, waits at most frames_time_limit for
 * the frames, and writes the report. Then it answers T. If the process
 * continues for end_time_limit after the answer, the thread ends the
 * process.
 *
 * A fatal signal on the crash_handler thread during a report, for example
 * abort() or a fault in malloc() on a corrupt heap, stops the report. The
 * handler on that thread answers T with answer_failed and waits, with the
 * fatal signals blocked by sa_mask. T then writes the missing parts, as
 * after its timeout, and ends the process by its own signal. If the
 * process still runs after failed_report_time_limit, the thread ends it
 * by the signal of T. For example, T can be stopped in backtrace(), or
 * the thread can hold the lock of the dynamic loader that
 * backtrace_symbols_fd() on T needs. A fatal signal from a different
 * process can also come to the crash_handler thread while it writes a
 * report. That signal also stops the report.
 *
 * The crash_handler thread blocks all signals while it waits for a
 * request. A synchronous fault there, for example SIGSEGV, thus ends the
 * process by the default action of the kernel, with no output. A fatal
 * signal from pthread_kill() waits until the thread opens the fatal
 * signals for the next request, and then stops that report. abort() can
 * reach the handler on the idle thread, if the C library opens SIGABRT
 * before it raises the signal. The handler then uses the degraded mode of
 * an ordinary crashed thread.
 *
 * Rules for each function that runs on T:
 *   - It calls only async-signal-safe functions. The exceptions are:
 *     backtrace() after ClibBackTrace::prime(); backtrace_symbols_fd() when
 *     the report does not have the frames; and on platforms other than
 *     Linux, the function that reads the thread name (see
 *     get_own_thread_name()). backtrace() and backtrace_symbols_fd() use
 *     the lock of the dynamic loader.
 *   - It does not allocate, lock, log, assert or read the configuration.
 *   - It uses only stack memory and static lock-free atomics.
 *
 * Limits:
 *   - A crash while a different thread holds the lock of the dynamic
 *     loader can stop T in backtrace(). The crash_handler thread then
 *     writes a report with no backtrace, and ends the process.
 *   - If T holds a lock that the report needs, for example the lock of the
 *     allocator, the report stops. After its timeout, T writes the raw
 *     frames. The crash directory then has no complete entry.
 *   - Degraded mode writes no crash directory entry, and does not remove
 *     the pid file.
 *   - If T is stopped in backtrace(), see the first limit, and the
 *     crash_handler thread waits for all time for a lock, with no fatal
 *     signal, the process does not end.
 *   - No stop() joins the crash_handler thread after answer_failed: T or
 *     the thread ends the process first.
 *
 * The pipes follow the pattern of the async signal handler below: they are
 * not blocking, have O_CLOEXEC, and are never closed in the process that
 * opened them. A child of fork() opens new pipes when it starts the thread.
 * Until then, a crash in the child uses degraded mode. After a read error,
 * the next start also opens new pipes (see crash_pipes_broken).
 */

namespace {

/// The longest time that the crash_handler thread waits for the frames of
/// the crashed thread. After this time, the report has no backtrace.
constexpr std::chrono::seconds frames_time_limit{5};

/// The longest time that the crash_handler thread waits for the end of the
/// process after its answer. After this time, the thread ends the process.
constexpr std::chrono::seconds end_time_limit{2};

/// The longest time that the crash_handler thread waits for the end of the
/// process after answer_failed. After this time, the thread ends the
/// process by the signal of the crashed thread.
constexpr std::chrono::seconds failed_report_time_limit =
  frames_time_limit + end_time_limit;

/// The number of frames at the start of the captured frames that belong
/// to the signal handler. The report does not show them.
constexpr int handler_frames = 1;

/// The maximum number of frames in a report.
constexpr size_t max_frames = ceph::ClibBackTrace::max;

enum class crash_record_kind : int {
  /// The crashed thread requests a report.
  request = 1,
  /// The frames of the crashed thread.
  frames,
  /// The crash_handler thread must stop.
  stop,
};

/// One record in the request pipe.
struct crash_record {
  crash_record_kind kind;
  /// request: the signal number.
  int signum;
  /// request: the crashed thread.
  pthread_t thread;
  /// request: the name of the crashed thread, NUL-terminated.
  char thread_name[16];
  /// frames: the number of frames.
  uint32_t count;
  /// frames: the return addresses.
  void* frames[max_frames];
};
static_assert(std::is_trivially_copyable_v<crash_record>);
// A write of PIPE_BUF bytes or less into a pipe is atomic.
static_assert(sizeof(crash_record) <= PIPE_BUF);

/// The phase of the crashed thread.
enum crash_phase_t : int {
  phase_none = 0,
  /// T claimed the crash and sends the request.
  phase_request,
  /// T captures its frames.
  phase_capture,
  /// T waits for the report, or writes the missing parts.
  phase_wait,
};

/// The byte that the crash_handler thread writes into the answer pipe.
enum crash_answer_t : char {
  /// The report is complete.
  answer_done = 0,
  /// A fatal signal stopped the report.
  answer_failed = 1,
};

/// The parts of the report that the crash_handler thread wrote to stderr.
enum crash_progress_t : int {
  progress_none = 0,
  /// The first line.
  progress_header,
  /// The first line and the backtrace.
  progress_backtrace,
};

/// The pipes: T writes requests into crash_request_write, and the thread
/// writes its answer into crash_answer_write.
std::atomic<int> crash_request_read{-1};
std::atomic<int> crash_request_write{-1};
std::atomic<int> crash_answer_read{-1};
std::atomic<int> crash_answer_write{-1};

/// The process that opened the pipes and runs the crash_handler thread. A
/// child of fork() has a different PID, and uses degraded mode.
std::atomic<pid_t> crash_pipe_owner{0};

/// True while the crash_handler thread reads requests.
std::atomic<bool> crash_thread_running{false};

/// True after the crash_handler thread ended on an error of its pipe. The
/// next start then opens new pipes.
std::atomic<bool> crash_pipes_broken{false};

/// The crash_handler thread. It has a meaning only in crash_pipe_owner.
std::atomic<pthread_t> crash_thread_id{};

/// fatal_signal_handler_timeout, in seconds.
std::atomic<unsigned> crash_wait_seconds{60};

/// The state of the crash. Only the first crashed thread of a process sets
/// it. A child of fork() inherits the state of its parent. The child
/// ignores a state with a different PID.
///
/// The process that claimed the crash, or 0.
std::atomic<pid_t> crash_claim_pid{0};
/// The crashed thread. It has a meaning only when crash_owner_pid is equal
/// to crash_claim_pid.
std::atomic<pthread_t> crash_owner{};
/// The process that stored crash_owner. The crashed thread stores it last.
std::atomic<pid_t> crash_owner_pid{0};
std::atomic<int> crash_signum{0};
std::atomic<int> crash_phase{phase_none};
/// True when the crash_handler thread got the request.
std::atomic<bool> crash_use_thread{false};
std::atomic<int> crash_progress{progress_none};
/// The process in which a fatal signal stopped the report of the
/// crash_handler thread, or 0. The PID makes a child of fork() ignore the
/// state of its parent.
std::atomic<pid_t> crash_report_failed_pid{0};

static_assert(std::atomic<int>::is_always_lock_free);
static_assert(std::atomic<pid_t>::is_always_lock_free);
static_assert(std::atomic<bool>::is_always_lock_free);
static_assert(std::atomic<unsigned>::is_always_lock_free);
static_assert(std::atomic<pthread_t>::is_always_lock_free);

/// The signals of the fatal signal handler.
constexpr int fatal_signals[] = {
  SIGSEGV, SIGABRT, SIGBUS, SIGILL, SIGFPE, SIGXCPU, SIGXFSZ, SIGSYS,
};

/// Write the set of fatal_signals into set. This function is
/// async-signal-safe.
void make_fatal_signal_set(sigset_t& set)
{
  sigemptyset(&set);
  for (int signum : fatal_signals) {
    sigaddset(&set, signum);
  }
}

/// The first line of a crash report.
using crash_header = ceph::signal_safe::text<256>;

/// Write the first line of a crash report into header. This function is
/// async-signal-safe.
void make_crash_header(crash_header& header, int signum, pthread_t thread,
                       const char *thread_name)
{
  header.append("*** Caught signal (")
    .append(ceph::signal_safe::signal_description(signum))
    .append(") **\n in thread ")
    .append_hex((unsigned long long)thread)
    .append(" thread_name:")
    .append(thread_name)
    .append("\n");
}

/// Write the name of the calling thread into name. On Linux, this function
/// is async-signal-safe: prctl() is a system call. On other platforms,
/// ceph_pthread_getname() reads a thread-local copy of the name, or calls
/// pthread_getname_np(). POSIX does not list these functions as
/// async-signal-safe.
void get_own_thread_name(char (&name)[16])
{
  name[0] = '\0';
#if defined(__linux__)
  if (prctl(PR_GET_NAME, name) != 0) {
    name[0] = '\0';
  }
#else
  if (ceph_pthread_getname(name, sizeof(name)) != 0) {
    name[0] = '\0';
  }
#endif
  name[sizeof(name) - 1] = '\0';
}

/// Write one record. Return true when the full record went into the pipe.
/// This function is async-signal-safe.
bool write_crash_record(int fd, const crash_record& rec)
{
  for (;;) {
    ssize_t r = ::write(fd, &rec, sizeof(rec));
    if (r == (ssize_t)sizeof(rec)) {
      return true;
    }
    if (r < 0 && errno == EINTR) {
      continue;
    }
    return false;
  }
}

/// The time now plus the given seconds, on the monotonic clock. This
/// function is async-signal-safe.
timespec deadline_after(unsigned seconds)
{
  timespec ts = {};
  clock_gettime(CLOCK_MONOTONIC, &ts);
  ts.tv_sec += seconds;
  return ts;
}

/// The number of milliseconds until end, rounded up. 0 if end is in the
/// past. This function is async-signal-safe.
int ms_until(const timespec& end)
{
  timespec now = {};
  clock_gettime(CLOCK_MONOTONIC, &now);
  if (now.tv_sec > end.tv_sec ||
      (now.tv_sec == end.tv_sec && now.tv_nsec >= end.tv_nsec)) {
    return 0;
  }
  long long ns = (long long)(end.tv_sec - now.tv_sec) * 1000000000LL +
    (end.tv_nsec - now.tv_nsec);
  long long ms = (ns + 999999) / 1000000;
  return ms > INT_MAX ? INT_MAX : (int)ms;
}

/// Wait until fd has one of events, or until end. Return true when fd is
/// ready. This function is async-signal-safe.
bool poll_until(int fd, short events, const timespec& end)
{
  for (;;) {
    pollfd pfd = {};
    pfd.fd = fd;
    pfd.events = events;
    int r = ::poll(&pfd, 1, ms_until(end));
    if (r > 0) {
      return true;
    }
    if (r == 0) {
      if (ms_until(end) == 0) {
        return false;
      }
      continue;
    }
    if (errno != EINTR) {
      return false;
    }
  }
}

/// Return true when a write to stderr does not block: poll() reports
/// POLLOUT and no error. A different writer can fill a pipe after the
/// poll(). This function is async-signal-safe.
bool stderr_is_writable()
{
  pollfd pfd = {};
  pfd.fd = STDERR_FILENO;
  pfd.events = POLLOUT;
  if (::poll(&pfd, 1, 0) != 1) {
    return false;
  }
  return (pfd.revents & POLLOUT) &&
    !(pfd.revents & (POLLERR | POLLHUP | POLLNVAL));
}

/// Set the default action of signum. This function is async-signal-safe.
void set_fatal_default_action(int signum)
{
  struct sigaction act;
  memset(&act, 0, sizeof(act));
  act.sa_handler = SIG_DFL;
  sigemptyset(&act.sa_mask);
  sigaction(signum, &act, nullptr);
}

/// End the process: with the exit status EIO after an I/O error, else with
/// the default action of signum. The default action can dump a core. This
/// function is async-signal-safe.
[[noreturn]] void end_crashed_process(int signum)
{
  if (g_eio) {
    // if this was an EIO crash, we don't need to trigger a core dump,
    // since the problem is hardware, or some layer beneath us.
    _exit(EIO);
  }
  set_fatal_default_action(signum);
  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, signum);
  pthread_sigmask(SIG_UNBLOCK, &set, nullptr);
  raise(signum);
  // The default action did not end the process, for example because the
  // process is PID 1 in a container.
  _exit(1);
}

/// Write to stderr the parts of the report that the crash_handler thread
/// did not write. Write only when stderr does not block. This function is
/// async-signal-safe, except backtrace_symbols_fd().
void write_missing_report(int signum, void* const* frames, size_t count)
{
  const int progress = crash_progress.load();
  if (progress < progress_header && stderr_is_writable()) {
    char name[16];
    get_own_thread_name(name);
    crash_header header;
    make_crash_header(header, signum, pthread_self(), name);
    ssize_t r = safe_write(STDERR_FILENO, header.data(), header.size());
    (void)r;
  }
#ifdef HAVE_EXECINFO_H
  if (progress < progress_backtrace) {
    // One frame for each call: each write is small, and stderr is
    // examined before each write.
    for (size_t i = handler_frames; i < count; ++i) {
      if (!stderr_is_writable()) {
        break;
      }
      backtrace_symbols_fd(const_cast<void**>(frames + i), 1, STDERR_FILENO);
    }
  }
#endif
}

/// Send the frames, wait for the report, and end the process. frames is
/// null and count is 0 when the capture faulted. This function is
/// async-signal-safe, except backtrace_symbols_fd().
[[noreturn]] void finish_crash(void* const* frames, size_t count)
{
  const int signum = crash_signum.load();
  crash_phase.store(phase_wait);
  if (crash_use_thread.load()) {
    crash_record rec;
    memset(&rec, 0, sizeof(rec));
    rec.kind = crash_record_kind::frames;
    rec.count = static_cast<uint32_t>(std::min(count, max_frames));
    for (size_t i = 0; i < rec.count; ++i) {
      rec.frames[i] = frames[i];
    }
    if (write_crash_record(crash_request_write.load(), rec)) {
      const timespec end = deadline_after(crash_wait_seconds.load());
      const int fd = crash_answer_read.load();
      if (poll_until(fd, POLLIN, end)) {
        char answer = answer_failed;
        const bool done = ::read(fd, &answer, 1) == 1 &&
          answer == answer_done &&
          crash_report_failed_pid.load() != getpid();
        if (done) {
          end_crashed_process(signum);
        }
        // A fatal signal stopped the report. Continue as after the
        // timeout.
      }
    }
  }
  write_missing_report(signum, frames, count);
  end_crashed_process(signum);
}

/// Return true when the calling thread is the crash_handler thread. This
/// function is async-signal-safe.
bool is_crash_handler_thread(pthread_t self)
{
  return crash_pipe_owner.load() == getpid() &&
    pthread_equal(crash_thread_id.load(), self);
}

/// A fatal signal came to the crash_handler thread during the report of a
/// different thread T. Tell T, wait until T ends the process, and end the
/// process after failed_report_time_limit. This function is
/// async-signal-safe.
///
/// The fatal signals stay blocked by sa_mask, thus a second fatal signal
/// on this thread waits. The thread does not write to stderr: T writes the
/// parts that crash_progress shows as missing, and ends the process by its
/// own signal, usually in some milliseconds. The time limit ends the
/// process when T cannot: T can be stopped in backtrace(), or this thread
/// can hold a lock that T needs, for example the lock of the dynamic
/// loader. The limit cannot cut a core dump of T: the kernel stops all
/// other threads when a core dump starts.
[[noreturn]] void fail_crash_report(pid_t pid, int own_signum)
{
  crash_report_failed_pid.store(pid);
  const char answer = answer_failed;
  // The pipe is not full: the thread writes at most one other byte.
  ssize_t r = ::write(crash_answer_write.load(), &answer, 1);
  (void)r;

  const timespec end = deadline_after(failed_report_time_limit.count());
  for (;;) {
    const int ms = ms_until(end);
    if (ms == 0) {
      break;
    }
    ::poll(nullptr, 0, ms);
  }

  // T stores crash_signum before its release store of crash_owner_pid. If
  // T did not publish its owner yet, use the signal of this thread.
  int signum = 0;
  if (crash_owner_pid.load(std::memory_order_acquire) == pid) {
    signum = crash_signum.load();
  }
  if (signum == 0) {
    signum = own_signum;
  }
  end_crashed_process(signum);
}

/// The fatal signal handler. It runs on the crashed thread. This function
/// is async-signal-safe, except backtrace() and backtrace_symbols_fd() (see
/// the rules above).
///
/// The handler starts with the fatal signals blocked (sa_mask), thus the
/// claim and the store of the owner occur with no re-entry. The handler
/// opens the mask before the capture, so that a fault in the capture
/// enters the handler again.
///
/// This function captures the frames itself: frame 0 is this function. The
/// next frame is the signal trampoline, and then the function that got the
/// signal.
void handle_oneshot_fatal_signal(int signum)
{
  const int saved_errno = errno;
  const pthread_t self = pthread_self();
  const pid_t pid = getpid();

  // Claim the crash. A claim of a different process is the state of the
  // parent of a fork(): this process has no claim.
  pid_t claim = crash_claim_pid.load();
  while (claim != pid) {
    if (crash_claim_pid.compare_exchange_weak(claim, pid)) {
      break;
    }
  }
  if (claim == pid) {
    // This process has a claim already.
    if (crash_owner_pid.load(std::memory_order_acquire) == pid &&
        pthread_equal(crash_owner.load(), self)) {
      if (crash_phase.load() == phase_capture) {
        // backtrace() faulted, for example on a damaged stack. Continue
        // with no frames.
        finish_crash(nullptr, 0);
      }
      // The handler code faulted, or a signal came from a different
      // thread or process. SIG_DFL followed by return specifies that the
      // default action -- presumably dump core -- handles the signal when
      // it occurs again.
      set_fatal_default_action(signum);
      errno = saved_errno;
      return;
    }
    if (is_crash_handler_thread(self)) {
      // The report of the owner failed, for example on a corrupt heap.
      fail_crash_report(pid, signum);
    }
    // A different thread owns the crash and ends the process. A return
    // would execute the faulting instruction again, in a loop.
    for (;;) {
      pause();
    }
  }

  // This thread owns the crash. Clear the state that a parent of fork()
  // left, then publish the owner.
  crash_phase.store(phase_none);
  crash_progress.store(progress_none);
  crash_use_thread.store(false);
  crash_signum.store(signum);
  crash_owner.store(self);
  crash_owner_pid.store(pid, std::memory_order_release);

  crash_record req;
  memset(&req, 0, sizeof(req));
  req.kind = crash_record_kind::request;
  req.signum = signum;
  req.thread = self;
  get_own_thread_name(req.thread_name);

  // The crash_handler thread does an acquire load of crash_phase before it
  // reads g_assert_*, g_eio and the log locks of this thread.
  crash_phase.store(phase_request, std::memory_order_release);
  // The crash_handler thread can crash too, for example by abort() in its
  // wait for a request. It does not send a request to itself: it uses
  // degraded mode.
  bool use_thread = false;
  if (crash_pipe_owner.load() == pid && crash_thread_running.load() &&
      !is_crash_handler_thread(self)) {
    // Read crash_thread_running again after the write. If a stop cleared
    // it, the thread can stop before it reads the request.
    use_thread = write_crash_record(crash_request_write.load(), req) &&
      crash_thread_running.load();
  }
  crash_use_thread.store(use_thread);

  // Open the fatal signals. A signal that waits now enters the handler in
  // the request phase, and does not stop the capture.
  sigset_t fatal_set;
  make_fatal_signal_set(fatal_set);
  pthread_sigmask(SIG_UNBLOCK, &fatal_set, nullptr);

  crash_phase.store(phase_capture);
  void* frames[max_frames];
  const size_t count = ceph::ClibBackTrace::capture(frames, max_frames);
  finish_crash(frames, count);
}

/// Install handle_oneshot_fatal_signal() for signum. The handler blocks all
/// fatal signals while it runs, and opens them itself.
void install_fatal_signal_handler(int signum)
{
  struct sigaction act;
  memset(&act, 0, sizeof(act));
  act.sa_handler = handle_oneshot_fatal_signal;
  make_fatal_signal_set(act.sa_mask);
  act.sa_flags = 0;
  if (sigaction(signum, &act, nullptr) != 0) {
    char buf[1024];
    snprintf(buf, sizeof(buf), "install_fatal_signal_handler: sigaction "
             "failed for %s\n", sig_str(signum));
    dout_emergency(buf);
    exit(1);
  }
}

/// The result of read_crash_record().
enum class read_result {
  /// rec holds one record.
  record,
  /// The time limit passed.
  timeout,
  /// The read failed, or returned a part of a record. For example, a host
  /// program closed the descriptor, and a different file got its number.
  error,
};

/// Read one record from fd. Wait until end, or with no time limit if end is
/// null.
read_result read_crash_record(int fd, crash_record& rec, const timespec* end)
{
  for (;;) {
    ssize_t r = ::read(fd, &rec, sizeof(rec));
    if (r == (ssize_t)sizeof(rec)) {
      return read_result::record;
    }
    if (r < 0 && errno == EINTR) {
      continue;
    }
    // Each write is one full record, and the pipe is never closed. Do not
    // assert: an abort() here would end the process with no crash.
    if (!(r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))) {
      return read_result::error;
    }
    if (end) {
      if (!poll_until(fd, POLLIN, *end)) {
        return read_result::timeout;
      }
    } else {
      pollfd pfd = {};
      pfd.fd = fd;
      pfd.events = POLLIN;
      if (::poll(&pfd, 1, -1) < 0 && errno != EINTR) {
        return read_result::error;
      }
    }
  }
}

/// Read and drop all data in a pipe that is not blocking.
void drain_crash_pipe(int fd)
{
  char buf[512];
  for (;;) {
    ssize_t r = ::read(fd, buf, sizeof(buf));
    if (r > 0 || (r < 0 && errno == EINTR)) {
      continue;
    }
    break;
  }
}

/// Open the pipes at the first start in this process, and after a read
/// error. At a different start, drop the data that the last thread did not
/// read. Return 0, or a negative error code when the pipes cannot be
/// opened. A fatal signal then uses degraded mode.
int open_crash_pipes()
{
  const pid_t pid = getpid();
  if (crash_pipe_owner.load() == pid && !crash_pipes_broken.load()) {
    drain_crash_pipe(crash_request_read.load());
    drain_crash_pipe(crash_answer_read.load());
    return 0;
  }

  // Do not close the old descriptors. A child of fork() has copies of the
  // pipes of its parent, and after a read error the program can have
  // closed a descriptor and reused its number. Thus the numbers can belong
  // to different files now. The copies have O_CLOEXEC, so exec() closes
  // them. Each restart after a read error thus leaks four descriptors.
  int request[2] = {-1, -1};
  int answer[2] = {-1, -1};
  // pipe_cloexec() returns -1 and sets errno.
  int r = 0;
  if (pipe_cloexec(request, 0) != 0 || pipe_cloexec(answer, 0) != 0) {
    r = -errno;
  }
  for (int fd : {request[0], request[1], answer[0], answer[1]}) {
    if (r == 0 && fcntl(fd, F_SETFL, O_NONBLOCK) != 0) {
      r = -errno;
    }
  }
  if (r < 0) {
    for (int fd : {request[0], request[1], answer[0], answer[1]}) {
      if (fd >= 0) {
        ::close(fd);
      }
    }
    return r;
  }

  crash_request_read.store(request[0]);
  crash_request_write.store(request[1]);
  crash_answer_read.store(answer[0]);
  crash_answer_write.store(answer[1]);
  // The thread of the parent does not run in this process, and the last
  // thread of this process ended.
  crash_thread_id.store(pthread_t{});
  crash_pipes_broken.store(false);
  // Store the PID last. A handler that sees this PID then also sees the
  // new descriptors.
  crash_pipe_owner.store(pid);
  return 0;
}

} // anonymous namespace

// Write the crash report: the backtrace on stderr, the crash dump, and the
// log. header is the first line of the report. crashed_thread is the thread
// that got the fatal signal.
static void write_crash_report(const char *header, pthread_t crashed_thread,
                               const ceph::ClibBackTrace& bt)
{
  ostringstream oss;
  bt.print(oss);
  dout_emergency(oss.str());
  if (bt.strings && bt.size > static_cast<size_t>(std::max(bt.skip, 0))) {
    crash_progress.store(progress_backtrace);
  }

  char crash_base[PATH_MAX] = { 0 };

  generate_crash_dump(crash_base, bt);

  // avoid recursion back into logging code if that is where
  // we got the SEGV. The answer can be false in short windows while the
  // crashed thread holds a log lock (see TrackedMutex::is_held_by()). The
  // report then waits for the lock until the crashed thread ends the
  // process at its timeout.
  if (g_ceph_context &&
      g_ceph_context->_log &&
      !g_ceph_context->_log->is_inside_log_lock(crashed_thread)) {
    // dump to log.  this uses the heap extensively, but we're better
    // off trying than not.
    derr << header << std::endl;
    bt.print(*_dout);
    *_dout << " NOTE: a copy of the executable, or `objdump -rdS <executable>` "
	   << "is needed to interpret this.\n"
	   << dendl;

    g_ceph_context->_log->dump_recent();

    if (crash_base[0]) {
      char fn[PATH_MAX*2];
      snprintf(fn, sizeof(fn)-1, "%s/log", crash_base);
      g_ceph_context->_log->set_log_file(fn);
      g_ceph_context->_log->reopen_log_file();
      g_ceph_context->_log->dump_recent();
    }
  }
}

/// Write the report of one request, and end the process. This function
/// runs on the crash_handler thread, in a normal context.
[[noreturn]] static void write_requested_report(const crash_record& req)
{
  // Synchronize with the store of the crashed thread before its request.
  (void)crash_phase.load(std::memory_order_acquire);

  // Write the first line with write(), not with dout_emergency(): the
  // crashed thread can hold the lock of std::cerr.
  crash_header header;
  make_crash_header(header, req.signum, req.thread, req.thread_name);
  ssize_t r = safe_write(STDERR_FILENO, header.data(), header.size());
  (void)r;
  crash_progress.store(progress_header);

  // Open the fatal signals after the first line and its progress, before
  // the first work that can fault. A fatal signal on this thread then
  // tells the crashed thread that the report failed (see
  // fail_crash_report()), and the crashed thread does not write the first
  // line again. A fatal signal from a different process can also come to
  // this thread now. The report then also ends early, and the crashed
  // thread writes the missing parts.
  sigset_t fatal_set;
  make_fatal_signal_set(fatal_set);
  pthread_sigmask(SIG_UNBLOCK, &fatal_set, nullptr);

  pidfile_remove();

  void* frames[max_frames];
  size_t count = 0;
  const timespec end = deadline_after(frames_time_limit.count());
  crash_record rec;
  // A read error gives a report with no backtrace.
  while (read_crash_record(crash_request_read.load(), rec, &end) ==
         read_result::record) {
    if (rec.kind == crash_record_kind::frames) {
      count = std::min(static_cast<size_t>(rec.count), max_frames);
      std::copy_n(rec.frames, count, frames);
      break;
    }
  }
  ceph::ClibBackTrace bt(frames, count, handler_frames);
  write_crash_report(header.data(), req.thread, bt);

  // Tell the crashed thread to end the process.
  const char answer = answer_done;
  r = ::write(crash_answer_write.load(), &answer, 1);
  (void)r;

  std::this_thread::sleep_for(end_time_limit);
  end_crashed_process(req.signum);
}

namespace {

/// The crash_handler thread.
class CrashHandlerThread : public Thread {
protected:
  void *entry() override {
    crash_thread_id.store(pthread_self());
    const int fd = crash_request_read.load();
    crash_record rec;
    // The records come in the order of the writes. A request that comes
    // after the stop record saw crash_thread_running false, and its thread
    // uses degraded mode.
    for (;;) {
      if (read_crash_record(fd, rec, nullptr) != read_result::record) {
        // The pipe does not work. A later crash uses degraded mode at
        // once, and the next start opens new pipes.
        crash_pipes_broken.store(true);
        crash_thread_running.store(false);
        break;
      }
      if (rec.kind == crash_record_kind::stop) {
        break;
      }
      if (rec.kind == crash_record_kind::request) {
        write_requested_report(rec);
      }
      // A frames record without a request is from a crash that a
      // different thread handled. Drop it.
    }
    // A later thread can get the same ID. Then is_crash_handler_thread()
    // must not be true for it.
    crash_thread_id.store(pthread_t{});
    return nullptr;
  }
};

/// Store fatal_signal_handler_timeout into crash_wait_seconds.
void set_crash_wait_seconds(std::chrono::seconds timeout)
{
  const auto seconds = std::clamp<std::chrono::seconds::rep>(
    timeout.count(), 1, std::numeric_limits<unsigned>::max());
  crash_wait_seconds.store(static_cast<unsigned>(seconds));
}

constexpr const char* crash_timeout_option = "fatal_signal_handler_timeout";

/// True while a CrashHandler object owns the crash_handler thread.
std::atomic<bool> crash_handler_made{false};

/// Owns the crash_handler thread. The CephContext owns this object.
///
/// Only one object at a time starts the thread and observes the
/// configuration. A second CephContext that calls start_crash_handler()
/// while the first one exists gets an object that does nothing. After the
/// destruction of the owner, the next object owns the thread.
class CrashHandler : public CephContext::ForkWatcher,
                     public md_config_obs_t {
public:
  explicit CrashHandler(CephContext *cct)
    : cct(cct), owner(!crash_handler_made.exchange(true)) {
    if (owner) {
      set_crash_wait_seconds(
        cct->_conf.get_val<std::chrono::seconds>(crash_timeout_option));
      cct->register_fork_watcher(this);
      cct->_conf.add_observer(this);
    }
  }

  ~CrashHandler() override {
    if (owner) {
      // remove_observer() waits for a call of handle_conf_change() that
      // runs now.
      cct->_conf.remove_observer(this);
    }
    stop();
    if (owner) {
      crash_handler_made.store(false);
    }
  }

  /// Start the thread, if no crash_handler thread runs in this process.
  void start() {
    if (!owner) {
      return;
    }
    if (crash_pipe_owner.load() == getpid() && crash_thread_running.load()) {
      return;
    }
    // After a read error, the thread ended itself. Wait for it.
    stop();
    if (int r = open_crash_pipes(); r < 0) {
      lderr(cct) << "crash_handler: cannot open its pipes: "
                 << cpp_strerror(r) << "; a fatal signal will write only "
                 << "the first line and the raw stack frames to stderr"
                 << dendl;
      return;
    }
    // A request that comes before the thread starts stays in the pipe.
    crash_thread_running.store(true);
    // The thread gets the signal mask of this thread. Block all signals:
    // a fatal signal from kill() then goes to a different thread. The
    // thread opens the fatal signals for a report.
    sigset_t old_sigset;
    block_signals(nullptr, &old_sigset);
    thread.create("crash_handler");
    restore_sigset(&old_sigset);
  }

  /// Stop the thread of this object and wait for it, if it runs in this
  /// process. After this function, a fatal signal uses degraded mode.
  void stop() {
    // A different object can own the thread. In a child of fork(), the
    // thread of the parent does not exist.
    if (!thread.is_started() || crash_pipe_owner.load() != getpid()) {
      return;
    }
    // The thread can have ended itself after a read error. Then it does
    // not need the stop record.
    if (crash_thread_running.exchange(false)) {
      crash_record rec;
      memset(&rec, 0, sizeof(rec));
      rec.kind = crash_record_kind::stop;
      // Only a crashed thread and this function write into the pipe, thus
      // the pipe is not full. If the write fails, the read of the thread
      // fails too, and the thread ends.
      write_crash_record(crash_request_write.load(), rec);
    }
    thread.join();
    crash_thread_id.store(pthread_t{});
  }

  void handle_pre_fork() override {
    stop();
  }

  void handle_post_fork() override {
    start();
  }

  std::vector<std::string> get_tracked_keys() const noexcept override {
    return {crash_timeout_option};
  }

  /// Runs without the lock of the configuration. Store the new value only.
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override {
    if (changed.count(crash_timeout_option)) {
      set_crash_wait_seconds(
        conf.get_val<std::chrono::seconds>(crash_timeout_option));
    }
  }

private:
  CephContext *cct;
  /// True when this object owns the crash_handler thread.
  const bool owner;
  CrashHandlerThread thread;
};

} // anonymous namespace

void install_standard_sighandlers(void)
{
  if (g_ceph_context) {
    set_crash_wait_seconds(
      g_ceph_context->_conf.get_val<std::chrono::seconds>(
        crash_timeout_option));
  }
  // The first backtrace() call of the process can load a library and
  // allocate memory. Do it here, not in the signal handler.
  ceph::ClibBackTrace::prime();

  for (int signum : fatal_signals) {
    install_fatal_signal_handler(signum);
  }
}

void start_crash_handler(CephContext *cct)
{
  // The object does not move: the CephContext constructs it in place.
  auto& handler = cct->lookup_or_create_singleton_object<CrashHandler>(
    "global::crash_handler", false, cct);
  handler.start();
}



/// --- safe handler ---

#include "common/Thread.h"
#include <errno.h>

#ifdef __APPLE__
#include <libproc.h>

string get_name_by_pid(pid_t pid)
{
  char buf[PROC_PIDPATHINFO_MAXSIZE];
  int ret = proc_pidpath(pid, buf, sizeof(buf));
  if (ret == 0) {
    derr << "Fail to proc_pidpath(" << pid << ")"
	 << " error = " << cpp_strerror(ret)
	 << dendl;
    return "<unknown>";
  }
  return string(buf, ret);
}
#else
string get_name_by_pid(pid_t pid)
{
  // If the PID is 0, its means the sender is the Kernel itself
  if (pid == 0) {
    return "Kernel";
  }
  char proc_pid_path[PATH_MAX] = {0};
  snprintf(proc_pid_path, PATH_MAX, PROCPREFIX "/proc/%d/cmdline", pid);
  int fd = open(proc_pid_path, O_RDONLY);

  if (fd < 0) {
    fd = -errno;
    derr << "Fail to open '" << proc_pid_path 
         << "' error = " << cpp_strerror(fd) 
         << dendl;
    return "<unknown>";
  }
  // assuming the cmdline length does not exceed PATH_MAX. if it
  // really does, it's fine to return a truncated version.
  char buf[PATH_MAX] = {0};
  int ret = read(fd, buf, sizeof(buf));
  close(fd);
  if (ret < 0) {
    ret = -errno;
    derr << "Fail to read '" << proc_pid_path
         << "' error = " << cpp_strerror(ret)
         << dendl;
    return "<unknown>";
  }
  std::replace(buf, buf + ret, '\0', ' ');
  return string(buf, ret);
}
#endif
 
/**
 * safe async signal handler / dispatcher
 *
 * This is an async unix signal handler based on the design from
 *
 *  http://evbergen.home.xs4all.nl/unix-signals.html
 *
 * The signal handler writes one record into a pipe. The thread
 * "signal_handler" reads the records and calls the registered
 * callbacks.
 *
 * Rules for the signal handler:
 *   - It uses only static storage that has a trivial destructor. The
 *     data that two threads use is in lock-free atomics.
 *   - It does not read the registry, the SignalHandler object or
 *     g_signal_handler.
 *   - It saves and restores errno. It does not lock, allocate, log or
 *     assert.
 *   - It does not block: the pipe is non-blocking. When the pipe is
 *     full, the handler sets the bit of the signal in a pending set.
 *     The signal is then merged with other instances of the same
 *     signal, as the kernel does for a standard signal.
 *
 * Rules for a callback:
 *   - It runs on the signal thread, with no lock held.
 *   - It can register and unregister callbacks, also for its own signal.
 *   - It must not call shutdown_async_signal_handler().
 *   - unregister_async_signal_handler() and
 *     ceph::async_signal::registration::reset() in a different thread
 *     wait until the callback returns.
 *
 * Each signal has a list of callbacks. The thread keeps the numbers of
 * the callbacks of a signal when it starts to dispatch the signal. Before
 * each call, it finds the callback again under the lock, and sets
 * dispatching in the same critical section. Thus a removal that returns
 * before that time prevents the call.
 */

namespace {

/// The number of signals that the registry holds.
constexpr int num_signals = 32;

/// One signal, as the handler writes it into the pipe.
struct signal_record {
  /// The signal number. 0 only wakes the signal thread.
  int signum;
  siginfo_t info;
};
static_assert(std::is_trivially_copyable_v<signal_record>);
// A write of PIPE_BUF bytes or less into a pipe is atomic.
static_assert(sizeof(signal_record) <= PIPE_BUF);

/// A record that only wakes the signal thread.
constexpr signal_record wake_record = {};

/// The pipe of all signals: the handler writes into [1], the thread reads
/// from [0]. The process opens the pipe at the first
/// init_async_signal_handler() and never closes it, because a handler in
/// a different thread can be between its load of the descriptor and its
/// write. A child of fork() opens its own pipe at its first start.
std::atomic<int> signal_pipe_read{-1};
std::atomic<int> signal_pipe_write{-1};

/// The process that opened the pipe. A child of fork() has a different
/// PID. It must not write into the pipe of its parent.
std::atomic<pid_t> signal_pipe_owner{0};

/// The signals that did not go into the pipe. Bit n is signal n.
std::atomic<uint32_t> pending_signals{0};

static_assert(std::atomic<int>::is_always_lock_free);
static_assert(std::atomic<pid_t>::is_always_lock_free);
static_assert(std::atomic<uint32_t>::is_always_lock_free);
static_assert(num_signals <= 32);

/// Write one record into the pipe. Return false if the write fails, for
/// example because the pipe is full. This function is async-signal-safe.
bool write_record(int fd, const signal_record& rec)
{
  for (;;) {
    ssize_t r = ::write(fd, &rec, sizeof(rec));
    if (r == (ssize_t)sizeof(rec)) {
      return true;
    }
    if (r < 0 && errno == EINTR) {
      continue;
    }
    return false;
  }
}

/**
 * Send one record to the signal thread. This function is
 * async-signal-safe.
 *
 * If the pipe is full, set the bit of the signal in pending_signals, and
 * then write a wake record. The thread examines pending_signals each time
 * it finds the pipe empty, so no wake-up is lost:
 *   - If the wake record goes into the pipe, the thread reads it. Then it
 *     finds the pipe empty and examines pending_signals.
 *   - If the wake record does not go into the pipe, the pipe holds data
 *     that the thread did not read. The thread can find the pipe empty
 *     only after it reads that data, thus after the bit was set.
 */
void post_record(const signal_record& rec)
{
  const int fd = signal_pipe_write.load();
  if (write_record(fd, rec)) {
    return;
  }
  if (rec.signum > 0 && rec.signum < num_signals) {
    pending_signals.fetch_or(1u << rec.signum);
  }
  write_record(fd, wake_record);
}

/// Read and drop all records in the pipe.
void drain_signal_pipe()
{
  const int fd = signal_pipe_read.load();
  signal_record records[16];
  for (;;) {
    ssize_t r = ::read(fd, records, sizeof(records));
    if (r > 0 || (r < 0 && errno == EINTR)) {
      continue;
    }
    break;
  }
  pending_signals.store(0);
}

/// Open the pipe at the first start in this process. At a later start,
/// drop the records that the last signal thread did not read.
void open_signal_pipe()
{
  const pid_t pid = getpid();
  if (signal_pipe_owner.load() == pid) {
    drain_signal_pipe();
    return;
  }

  // This is the first start in this process. A child of fork() does not
  // close its copies of the pipe of the parent: the child can have closed
  // them already, and then the numbers can belong to different files.
  // The copies have O_CLOEXEC, so exec() closes them.
  int fds[2];
  int r = pipe_cloexec(fds, 0);
  ceph_assert(r == 0);
  r = fcntl(fds[0], F_SETFL, O_NONBLOCK);
  ceph_assert(r == 0);
  r = fcntl(fds[1], F_SETFL, O_NONBLOCK);
  ceph_assert(r == 0);

  signal_pipe_read.store(fds[0]);
  signal_pipe_write.store(fds[1]);
  // Store the PID last. A handler that sees this PID then also sees the
  // new descriptors. A handler that sees the old PID does not write.
  signal_pipe_owner.store(pid);
  pending_signals.store(0);
}

/// The siginfo_t of a signal that has no siginfo_t: a queued signal or a
/// pending bit. All fields are zero, and si_code is SI_USER. SI_USER is 0
/// on Linux but not on each platform, so the log line is the same on
/// each platform.
siginfo_t queued_siginfo()
{
  siginfo_t info;
  memset(&info, 0, sizeof(info));
  info.si_code = SI_USER;
  return info;
}

/// Set the default action of a signal. Do not call in a signal handler.
void set_default_action(int signum)
{
  struct sigaction act;
  memset(&act, 0, sizeof(act));
  act.sa_handler = SIG_DFL;
  sigemptyset(&act.sa_mask);
  int ret = sigaction(signum, &act, nullptr);
  ceph_assert(ret == 0);
}

/// The signal handler of all registered signals.
void handler_signal_hook(int signum, siginfo_t *siginfo, void *)
{
  const int saved_errno = errno;
  if (getpid() != signal_pipe_owner.load()) {
    // This process is a child of fork() that did not call exec(), for
    // example SubProcess between fork() and exec(). Set the default
    // action and send the signal again. The signal stays blocked until
    // the handler returns. Then the default action occurs.
    struct sigaction act;
    memset(&act, 0, sizeof(act));
    act.sa_handler = SIG_DFL;
    sigemptyset(&act.sa_mask);
    sigaction(signum, &act, nullptr);
    raise(signum);
  } else {
    signal_record rec;
    memset(&rec, 0, sizeof(rec));
    rec.signum = signum;
    if (siginfo) {
      rec.info = *siginfo;
    }
    post_record(rec);
  }
  errno = saved_errno;
}

using ceph::async_signal::callback;

/// The source of the registration numbers. A number is unique in the
/// process, also after a new start of the signal thread. Thus an old
/// registration cannot remove a new callback.
std::atomic<uint64_t> last_registration_id{0};

uint64_t next_registration_id()
{
  return ++last_registration_id;
}

/// Install handler_signal_hook for a signal. Do not call in a signal
/// handler.
void install_signal_hook(int signum, bool oneshot)
{
  struct sigaction act;
  memset(&act, 0, sizeof(act));

  act.sa_sigaction = handler_signal_hook;
  sigfillset(&act.sa_mask);  // mask all signals in the handler
  // No SA_RESTART: callers depend on EINTR. For example, RGW interrupts
  // a system call with pthread_kill(SIGUSR1). With SA_RESETHAND, a second
  // signal has the default action, for example a second SIGTERM ends a
  // daemon that hangs in its shutdown.
  act.sa_flags = SA_SIGINFO | (oneshot ? SA_RESETHAND : 0);
  int ret = sigaction(signum, &act, nullptr);
  ceph_assert(ret == 0);
}

} // anonymous namespace

struct SignalHandler : public Thread {
  /// One registered callback.
  struct callback_entry {
    /// The registration number.
    uint64_t id;
    /// A shared pointer, because the signal thread calls the callback
    /// without the lock, and a removal can occur during the call.
    std::shared_ptr<callback> fn;
    /// The function of register_async_signal_handler(), or nullptr for a
    /// callback of ceph::async_signal. A signal has one such entry or
    /// none.
    signal_handler_t legacy;
  };

  // Who destroys a removed callback:
  //   - A removal holds a reference until it returns. The signal thread
  //     releases its copy before it increments finished_calls. Thus a
  //     removal in a different thread destroys the callback before it
  //     returns.
  //   - A removal on the signal thread destroys the callback before it
  //     returns, except when a callback removes itself. Then the signal
  //     thread destroys it when the callback returns.
  //   - shutdown() joins the thread first, and then destroys the
  //     callbacks in its own thread.
  //   - A replacement through register_async_signal_handler() can leave
  //     the old callback to the signal thread. That callback holds only a
  //     function pointer.

  /// The callbacks of one signal.
  struct signal_entries {
    /// In the order of registration.
    std::vector<callback_entry> entries;
    /// The mode of all entries. It has a meaning only if entries is not
    /// empty.
    bool oneshot = false;
  };

  /// to signal shutdown. The thread examines it after each wake-up.
  std::atomic<bool> stop{false};

  /// to protect signals, dispatching and finished_calls
  ceph::mutex lock = ceph::make_mutex("SignalHandler::lock");

  /// notified when a callback returns
  ceph::condition_variable cond;

  /// the callbacks of each signal
  signal_entries signals[num_signals];

  /// true while the thread calls a callback
  bool dispatching = false;

  /// the number of callbacks that returned. A removal waits until this
  /// number changes, if a callback ran when the removal occurred.
  uint64_t finished_calls = 0;

  SignalHandler() {
    // create thread
    create("signal_handler");
  }

  ~SignalHandler() override {
    shutdown();
  }

  void shutdown() {
    stop = true;
    // If the pipe is full, this write fails. The thread then has data to
    // read, and it examines stop after it wakes up.
    write_record(signal_pipe_write.load(), wake_record);
    join();

    // Do not keep a handler without a thread. Destroy the callbacks after
    // the lock is released, because a callback can own a registration.
    std::vector<std::shared_ptr<callback>> dropped;
    std::lock_guard l(lock);
    for (int signum = 0; signum < num_signals; ++signum) {
      auto& entries = signals[signum].entries;
      if (!entries.empty()) {
        set_default_action(signum);
        for (auto& e : entries) {
          dropped.push_back(std::move(e.fn));
        }
        entries.clear();
      }
    }
  }

  // thread entry point
  void *entry() override {
    const int fd = signal_pipe_read.load();
    signal_record records[16];
    while (!stop) {
      struct pollfd pfd;
      pfd.fd = fd;
      pfd.events = POLLIN;
      pfd.revents = 0;
      int r = poll(&pfd, 1, -1);
      if (r < 0) {
        // EINTR: a signal ran its handler on this thread. Another error
        // would repeat in a tight loop, so stop the process.
        if (errno == EINTR) {
          continue;
        }
        ceph_abort_msg("poll on the signal pipe failed");
      }

      // Read and dispatch the records until the pipe is empty.
      for (;;) {
        if (stop) {
          return NULL;
        }
        ssize_t n = ::read(fd, records, sizeof(records));
        if (n < 0) {
          if (errno == EINTR) {
            continue;
          }
          ceph_assert(errno == EAGAIN || errno == EWOULDBLOCK);
          break;
        }
        // Each write is one whole record, and each read takes whole
        // records.
        ceph_assert(n > 0);
        ceph_assert(n % sizeof(signal_record) == 0);
        for (size_t i = 0; i < n / sizeof(signal_record); ++i) {
          if (stop) {
            return NULL;
          }
          dispatch(records[i].signum, records[i].info);
        }
      }

      // The pipe was empty. Dispatch the signals that did not go into
      // the pipe. They have no siginfo_t.
      const uint32_t pending = pending_signals.exchange(0);
      const siginfo_t no_info = queued_siginfo();
      for (int signum = 1; signum < num_signals; ++signum) {
        if (stop) {
          return NULL;
        }
        if (pending & (1u << signum)) {
          dispatch(signum, no_info);
        }
      }
    }
    return NULL;
  }

  /// Call the callbacks of a signal without the lock. Drop a signal that
  /// has no callback.
  void dispatch(int signum, const siginfo_t& siginfo) {
    if (signum <= 0 || signum >= num_signals) {
      return;
    }
    // Keep the numbers of the callbacks that are registered now. A
    // callback that a different callback adds is not called for this
    // signal.
    std::vector<uint64_t> ids;
    {
      std::lock_guard l(lock);
      const auto& entries = signals[signum].entries;
      if (entries.empty()) {
        return;
      }
      ids.reserve(entries.size());
      for (const auto& e : entries) {
        ids.push_back(e.id);
      }
    }

    log_signal(signum, siginfo);
    const ceph::async_signal::info info = {
      signum, siginfo.si_code, siginfo.si_pid, siginfo.si_uid};
    for (uint64_t id : ids) {
      std::shared_ptr<callback> fn;
      {
        // Find the callback again: a callback or a different thread can
        // have removed it. A removal waits for the callback that runs.
        std::lock_guard l(lock);
        auto& entries = signals[signum].entries;
        auto it = std::find_if(entries.begin(), entries.end(),
                               [id](const auto& e) { return e.id == id; });
        if (it == entries.end()) {
          continue;
        }
        fn = it->fn;
        dispatching = true;
      }

      (*fn)(info);
      // Release the copy before a waiting removal can return. Then the
      // removal holds the last reference, and destroys the callback in
      // its own thread before it returns.
      fn.reset();

      std::lock_guard l(lock);
      dispatching = false;
      ++finished_calls;
      cond.notify_all();
    }
  }

  void log_signal(int signum, const siginfo_t& siginfo) {
    ostringstream message;
    message << "received  signal: " << sig_str(signum);
    switch (siginfo.si_code) {
      case SI_USER:
        message << " from " << get_name_by_pid(siginfo.si_pid);
        // If PID is undefined, it doesn't have a meaning to be displayed
        if (siginfo.si_pid) {
          message << " (PID: " << siginfo.si_pid << ")";
        } else {
          message << " ( Could be generated by pthread_kill(), raise(), abort(), alarm() )";
        }
        message << " UID: " << siginfo.si_uid;
        break;
      default:
        /* As we have a not expected signal, let's report the structure to help debugging */
        message << ", si_code : " << siginfo.si_code;
        message << ", si_value (int): " << siginfo.si_value.sival_int;
        message << ", si_value (ptr): " << siginfo.si_value.sival_ptr;
        message << ", si_errno: " << siginfo.si_errno;
        message << ", si_pid : " << siginfo.si_pid;
        message << ", si_uid : " << siginfo.si_uid;
        message << ", si_addr" << siginfo.si_addr;
        message << ", si_status" << siginfo.si_status;
        break;
    }
    derr << message.str() << dendl;
  }

  void queue_signal(int signum) {
    ceph_assert(signum >= 0 && signum < num_signals);
    {
      // The signal must have a callback.
      std::lock_guard l(lock);
      ceph_assert(!signals[signum].entries.empty());
    }
    // A queued signal has no siginfo_t. The log line shows zero values.
    signal_record rec;
    memset(&rec, 0, sizeof(rec));
    rec.signum = signum;
    rec.info = queued_siginfo();
    post_record(rec);
  }

  void register_handler(int signum, signal_handler_t handler, bool oneshot);
  void unregister_handler(int signum, signal_handler_t handler);
  uint64_t add_handler(int signum, callback cb, bool oneshot);
  void remove_handler(int signum, uint64_t id);

private:
  using entry_iterator = std::vector<callback_entry>::iterator;

  void check_mode(int signum, bool oneshot, entry_iterator except);
  void remove_entry(std::unique_lock<ceph::mutex>& l, int signum,
                    entry_iterator pos, std::shared_ptr<callback>& dropped);
};

static SignalHandler *g_signal_handler = NULL;

/// Stop the process if a different entry of the signal has a different
/// mode. Ignore the entry at except.
void SignalHandler::check_mode(int signum, bool oneshot, entry_iterator except)
{
  auto& s = signals[signum];
  const size_t others = s.entries.size() - (except != s.entries.end() ? 1 : 0);
  if (others > 0 && s.oneshot != oneshot) {
    ceph_abort_msgf("signal %d: a oneshot callback and a persistent "
                    "callback cannot be registered for the same signal",
                    signum);
  }
}

/// Remove an entry. If it is the last entry of the signal, set the
/// default action first. Then wait until the callback that runs now
/// returns. The signal thread cannot wait for itself. The caller destroys
/// dropped after it releases the lock.
void SignalHandler::remove_entry(std::unique_lock<ceph::mutex>& l, int signum,
                                 entry_iterator pos,
                                 std::shared_ptr<callback>& dropped)
{
  auto& entries = signals[signum].entries;
  if (entries.size() == 1) {
    // restore to default
    set_default_action(signum);
  }

  // _then_ remove our entry. The thread drops a record of this signal
  // that is still in the pipe.
  dropped = std::move(pos->fn);
  entries.erase(pos);

  // Wait until the callback that runs now returns. Then the caller can
  // free what the callback uses. A callback that starts later does not
  // find the entry.
  if (!am_self() && dispatching) {
    const uint64_t calls = finished_calls;
    cond.wait(l, [this, calls] { return finished_calls != calls; });
  }
}

void SignalHandler::register_handler(int signum, signal_handler_t handler, bool oneshot)
{
  ceph_assert(signum >= 0 && signum < num_signals);
  auto fn = std::make_shared<callback>(
    [handler](const ceph::async_signal::info& info) {
      handler(info.signum);
    });

  std::shared_ptr<callback> dropped;
  std::lock_guard l(lock);
  auto& s = signals[signum];
  auto legacy = std::find_if(s.entries.begin(), s.entries.end(),
                             [](const auto& e) { return e.legacy; });
  // The entry of these functions can change its mode if it is alone.
  check_mode(signum, oneshot, legacy);
  if (legacy != s.entries.end()) {
    // A second registration replaces the callback of the first one, at
    // the same position. The entry keeps its number, so a dispatch that
    // runs now calls the new callback, as it did before.
    dropped = std::move(legacy->fn);
    legacy->fn = std::move(fn);
    legacy->legacy = handler;
  } else {
    s.entries.push_back(
      callback_entry{next_registration_id(), std::move(fn), handler});
  }
  s.oneshot = oneshot;

  // install our handler
  install_signal_hook(signum, oneshot);
}

void SignalHandler::unregister_handler(int signum, signal_handler_t handler)
{
  ceph_assert(signum >= 0 && signum < num_signals);
  std::shared_ptr<callback> dropped;
  std::unique_lock l(lock);
  auto& entries = signals[signum].entries;
  auto legacy = std::find_if(entries.begin(), entries.end(),
                             [](const auto& e) { return e.legacy; });
  ceph_assert(legacy != entries.end());
  ceph_assert(legacy->legacy == handler);
  remove_entry(l, signum, legacy, dropped);
}

uint64_t SignalHandler::add_handler(int signum, callback cb, bool oneshot)
{
  ceph_assert(signum >= 0 && signum < num_signals);
  ceph_assert(cb);
  auto fn = std::make_shared<callback>(std::move(cb));

  std::lock_guard l(lock);
  auto& s = signals[signum];
  check_mode(signum, oneshot, s.entries.end());
  const uint64_t id = next_registration_id();
  s.entries.push_back(callback_entry{id, std::move(fn), nullptr});
  s.oneshot = oneshot;
  install_signal_hook(signum, oneshot);
  return id;
}

void SignalHandler::remove_handler(int signum, uint64_t id)
{
  ceph_assert(signum >= 0 && signum < num_signals);
  std::shared_ptr<callback> dropped;
  std::unique_lock l(lock);
  auto& entries = signals[signum].entries;
  auto it = std::find_if(entries.begin(), entries.end(),
                         [id](const auto& e) { return e.id == id; });
  // shutdown_async_signal_handler() removed the entry.
  if (it == entries.end()) {
    return;
  }
  remove_entry(l, signum, it, dropped);
}


// -------

void init_async_signal_handler()
{
  ceph_assert(!g_signal_handler);
  open_signal_pipe();
  g_signal_handler = new SignalHandler;
}

void shutdown_async_signal_handler()
{
  ceph_assert(g_signal_handler);
  delete g_signal_handler;
  g_signal_handler = NULL;
}

void queue_async_signal(int signum)
{
  ceph_assert(g_signal_handler);
  g_signal_handler->queue_signal(signum);
}

void register_async_signal_handler(int signum, signal_handler_t handler)
{
  ceph_assert(g_signal_handler);
  g_signal_handler->register_handler(signum, handler, false);
}

void register_async_signal_handler_oneshot(int signum, signal_handler_t handler)
{
  ceph_assert(g_signal_handler);
  g_signal_handler->register_handler(signum, handler, true);
}

void unregister_async_signal_handler(int signum, signal_handler_t handler)
{
  ceph_assert(g_signal_handler);
  g_signal_handler->unregister_handler(signum, handler);
}

namespace ceph::async_signal {

registration add_handler(int signum, callback cb)
{
  ceph_assert(g_signal_handler);
  return registration(signum,
                      g_signal_handler->add_handler(signum, std::move(cb), false));
}

registration add_oneshot_handler(int signum, callback cb)
{
  ceph_assert(g_signal_handler);
  return registration(signum,
                      g_signal_handler->add_handler(signum, std::move(cb), true));
}

void registration::reset()
{
  if (!id) {
    return;
  }
  const uint64_t old_id = std::exchange(id, 0);
  // After shutdown_async_signal_handler(), no callback is registered.
  if (g_signal_handler) {
    g_signal_handler->remove_handler(signum, old_id);
  }
}

} // namespace ceph::async_signal



