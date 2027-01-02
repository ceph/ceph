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

#include "common/ceph_mutex.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/BackTrace.h"
#include "common/debug.h"
#include "common/JSONFormatter.h"
#include "common/safe_io.h"
#include "common/version.h"

#include "include/uuid.h"
#include "global/pidfile.h"
#include "log/Log.h"

#include <algorithm>
#include <atomic>
#include <climits>
#include <cstdint>
#include <fcntl.h>
#include <memory>
#include <poll.h>
#include <signal.h>
#include <sstream>
#include <stdlib.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <type_traits>
#include <utility>
#include <vector>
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

static void reraise_fatal(int signum)
{
  // Use default handler to dump core
  signal(signum, SIG_DFL);
  int ret = raise(signum);

  // Normally, we won't get here. If we do, something is very weird.
  char buf[1024];
  if (ret) {
    snprintf(buf, sizeof(buf), "reraise_fatal: failed to re-raise "
	    "signal %d\n", signum);
    dout_emergency(buf);
  }
  else {
    snprintf(buf, sizeof(buf), "reraise_fatal: default handler for "
	    "signal %d didn't terminate the process?\n", signum);
    dout_emergency(buf);
  }
  // not exit(): runs atexit handlers; not abort(): re-enters this handler
  _exit(1);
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

// Write the crash report: the backtrace on stderr, the crash dump, and the
// log. header is the first line of the report. crashed_thread is the thread
// that got the fatal signal.
static void write_crash_report(const char *header, pthread_t crashed_thread,
                               const BackTrace& bt)
{
  ostringstream oss;
  bt.print(oss);
  dout_emergency(oss.str());

  char crash_base[PATH_MAX] = { 0 };
  
  generate_crash_dump(crash_base, bt);

  // avoid recursion back into logging code if that is where
  // we got the SEGV.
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

static void handle_oneshot_fatal_signal(int signum)
{
  constexpr static pid_t NULL_TID{0};
  static std::atomic<pid_t> handler_tid{NULL_TID};
  if (auto expected{NULL_TID};
      !handler_tid.compare_exchange_strong(expected, ceph_gettid())) {
    if (expected == ceph_gettid()) {
      // The handler code may itself trigger a SIGSEGV if the heap is corrupt.
      // In that case, SIG_DFL followed by return specifies that the default
      // signal handler -- presumably dump core -- will handle it.
      signal(signum, SIG_DFL);
    } else {
      // Huh, another thread got into troubles while we are handling the fault.
      // If this is i.e. SIGSEGV handler, returning means retrying the faulty
      // instruction one more time, and thus all those extra threads will run
      // into a busy-wait basically.
    }
    return;
  }

  char buf[1024];
  char pthread_name[16] = {0}; //limited by 16B include terminating null byte.
  int r = ceph_pthread_getname(pthread_name, sizeof(pthread_name));
  (void)r;
#if defined(__sun)
  char message[SIG2STR_MAX];
  sig2str(signum,message);
  snprintf(buf, sizeof(buf), "*** Caught signal (%s) **\n "
	    "in thread %llx thread_name:%s\n", message, (unsigned long long)pthread_self(),
	    pthread_name);
#else
  snprintf(buf, sizeof(buf), "*** Caught signal (%s) **\n "
	    "in thread %llx thread_name:%s\n", sig_str(signum), (unsigned long long)pthread_self(),
	    pthread_name);
#endif
  dout_emergency(buf);
  pidfile_remove();

  // TODO: don't use an ostringstream here. It could call malloc(), which we
  // don't want inside a signal handler.
  // Also fix the backtrace code not to allocate memory.
  ClibBackTrace bt(1);
  write_crash_report(buf, pthread_self(), bt);

  if (g_eio) {
    // if this was an EIO crash, we don't need to trigger a core dump,
    // since the problem is hardware, or some layer beneath us.
    _exit(EIO);
  } else {
    reraise_fatal(signum);
  }
}

void install_standard_sighandlers(void)
{
  install_sighandler(SIGSEGV, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGABRT, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGBUS, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGILL, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGFPE, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGXCPU, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGXFSZ, handle_oneshot_fatal_signal, SA_NODEFER);
  install_sighandler(SIGSYS, handle_oneshot_fatal_signal, SA_NODEFER);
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



