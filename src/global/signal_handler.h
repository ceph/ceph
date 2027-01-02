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

#ifndef CEPH_GLOBAL_SIGNAL_HANDLER_H
#define CEPH_GLOBAL_SIGNAL_HANDLER_H

#include <signal.h>
#include <sys/types.h>
#include "acconfig.h"
#include "include/common_fwd.h"
#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <utility>

#ifdef _WIN32
#include "include/win32/fs_compat.h" // for uid_t
#endif

typedef void (*signal_handler_t)(int);
namespace ceph {
struct BackTrace;
}

#if defined(HAVE_SIGDESCR_NP)
# define sig_str(signum) sigdescr_np(signum)
#elif defined(HAVE_REENTRANT_STRSIGNAL)
# define sig_str(signum) strsignal(signum)
#else
# define sig_str(signum) sys_siglist[signum]
#endif

void install_sighandler(int signum, signal_handler_t handler, int flags);

// handles SIGHUP
void sighup_handler(int signum);

// Install the standard Ceph signal handlers: the fatal signal handler for
// SIGSEGV, SIGABRT, SIGBUS, SIGILL, SIGFPE, SIGXCPU, SIGXFSZ and SIGSYS.
// Read fatal_signal_handler_timeout from g_ceph_context.
//
// The handler on the crashed thread does only async-signal-safe work. It
// sends the request for the crash report to the thread crash_handler (see
// start_crash_handler()), and ends the process when the report is complete
// or after the timeout. With no crash_handler thread in the process, the
// handler writes the first line of the report and the raw stack frames to
// stderr, and ends the process.
void install_standard_sighandlers(void);

// Start the thread crash_handler, which writes the crash report of a fatal
// signal: the backtrace, the crash directory entry and the recent log
// events. cct owns the thread. It stops the thread before a fork of
// global_init_prefork(), starts it again in the child, and stops it in its
// destructor. The thread follows changes of fatal_signal_handler_timeout
// in the configuration of cct. Call this function after
// install_standard_sighandlers(). Only one CephContext at a time owns the
// thread. A call for a different CephContext while the owner exists does
// nothing. After the destruction of the owner, the next call starts a
// thread.
void start_crash_handler(CephContext *cct);


/// initialize async signal handler framework
void init_async_signal_handler();

/// shutdown async signal handler framework. Set the default action of
/// each signal that still has a callback, and remove the callback.
void shutdown_async_signal_handler();

/// queue an async signal. The signal must have a callback.
void queue_async_signal(int signum);

/// install a safe, async, callback for the given signal. The callback
/// runs on the signal thread, with no lock held. It can register and
/// unregister callbacks. These functions keep one callback for each
/// signal. A second registration replaces that callback at the same
/// position in the list of the signal (see ceph::async_signal). A
/// dispatch that runs calls the callback that is in the position at the
/// time of the call. A replacement can change the oneshot mode only if
/// the signal has no other callback.
void register_async_signal_handler(int signum, signal_handler_t handler);
/// as above, but the second signal has the default action.
void register_async_signal_handler_oneshot(int signum, signal_handler_t handler);

/// uninstall a safe async signal callback. If the signal has no other
/// callback, set the default action of the signal. Then wait until the
/// callback that runs now returns, unless a callback calls this function.
void unregister_async_signal_handler(int signum, signal_handler_t handler);

/**
 * Several callbacks for each async signal.
 *
 * Each signal has a list of callbacks. The functions above and the
 * functions of this namespace use the same list. The signal thread calls
 * all callbacks of a signal, one after the other, in the order of their
 * registration.
 *
 * Rules for a callback:
 *   - It runs on the signal thread, with no lock held.
 *   - It can add and remove callbacks, also for its own signal.
 *   - It must not call shutdown_async_signal_handler().
 *   - A long callback delays the callbacks of all signals.
 *
 * When the signal thread starts to call the callbacks of a signal, it
 * keeps a list of the callbacks that it must call. A callback that is
 * added after that time is not called for that signal. A callback that is
 * removed before its call is not called.
 *
 * The mode oneshot belongs to the signal, because it is the flag
 * SA_RESETHAND of sigaction(). With oneshot, the first signal calls all
 * callbacks of the signal. Then the kernel sets the default action, and
 * the second signal has the default action. All callbacks of a signal
 * must use the same mode. A registration that does not agree with the
 * mode of the other callbacks of the signal stops the process.
 *
 * The log gets one line for each received signal that has a callback.
 *
 * Limit: shutdown_async_signal_handler() must not run at the same time as
 * a registration or a removal in a different thread.
 *
 * The namespace is not ceph::signal: ceph_assert.h has "using namespace
 * ceph" at global scope. With ceph::signal, each unqualified call of the
 * function signal() would be ambiguous, and would not compile.
 */
namespace ceph::async_signal {

/// What is known about one received signal.
struct info {
  /// The signal number.
  int signum;
  /// si_code of the siginfo_t. SI_USER for a signal of
  /// queue_async_signal(), and for a signal that the full pipe merged.
  int code;
  /// si_pid of the siginfo_t: the sender of kill(). 0 if not known.
  /// The value has a meaning only for a signal that a process sent.
  pid_t pid;
  /// si_uid of the siginfo_t: the user of the sender. 0 if not known.
  uid_t uid;
};

using callback = std::function<void(const info&)>;

/// Owns one registered callback. The destructor removes the callback.
class registration;

/// Add a callback for a signal. init_async_signal_handler() must have
/// started the signal thread. cb must not be empty. Install the signal
/// handler again with the persistent mode.
[[nodiscard]] registration add_handler(int signum, callback cb);

/// As add_handler(), but with the mode oneshot.
[[nodiscard]] registration add_oneshot_handler(int signum, callback cb);

class registration {
public:
  registration() noexcept = default;
  registration(registration&& other) noexcept
    : signum(other.signum), id(std::exchange(other.id, 0)) {}
  /// Remove the callback of *this. Then take the callback of other.
  registration& operator=(registration&& other) noexcept {
    if (this != &other) {
      reset();
      signum = other.signum;
      id = std::exchange(other.id, 0);
    }
    return *this;
  }
  ~registration() {
    reset();
  }

  /**
   * Remove the callback. Do nothing if *this is empty.
   *
   * If the signal has no other callback, set the default action of the
   * signal. When this function returns, the callback does not run and
   * will not be called again. To make sure of this, the function waits
   * until the callback that runs now returns.
   *
   * In a callback, the function does not wait, because the signal thread
   * cannot wait for itself. The removed callback is not called again, but
   * a callback that removes itself continues to its end.
   *
   * The callback object and its captured state are destroyed:
   *   - before this function returns, if the caller is not the signal
   *     thread;
   *   - before this function returns, if a callback removes a different
   *     callback;
   *   - by the signal thread when the callback returns, if a callback
   *     removes itself.
   * shutdown_async_signal_handler() destroys all callbacks before it
   * returns.
   *
   * After shutdown_async_signal_handler(), the function only makes *this
   * empty, also after a later init_async_signal_handler().
   */
  void reset();

  /// True if *this owns a callback. shutdown_async_signal_handler()
  /// does not change this value.
  explicit operator bool() const noexcept {
    return id != 0;
  }

private:
  friend registration add_handler(int signum, callback cb);
  friend registration add_oneshot_handler(int signum, callback cb);

  registration(int signum, uint64_t id) noexcept
    : signum(signum), id(id) {}

  int signum = 0;
  /// A number that is unique in the process. 0 if *this is empty.
  uint64_t id = 0;
};

} // namespace ceph::async_signal

void generate_crash_dump(char *base,
			 const ceph::BackTrace& bt,
			 std::map<std::string,std::string> *extra = 0);

#endif
