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

#ifndef CEPH_COMMON_SIGNAL_SAFE_H
#define CEPH_COMMON_SIGNAL_SAFE_H

// Text helpers for code that runs in a signal handler.
//
// Each function in this file is async-signal-safe. It does not allocate
// memory, does not use the locale or stdio, does not change errno, does
// not throw and has no mutable static state. Use these helpers in place
// of snprintf(), strsignal() and std::ostream in a signal handler.
// Use safe_write() from common/safe_io.h to write the text.

#include <cstddef>
#include <string_view>

#include <signal.h>
#include <string.h>

#include "acconfig.h"

namespace ceph::signal_safe {

/// A text in a fixed buffer of N bytes.
///
/// The text holds at most N - 1 characters and a terminating NUL. The
/// buffer is always NUL-terminated. When an append does not fit, the text
/// keeps the leading part that fits.
template <std::size_t N>
class text {
  static_assert(N > 0, "the buffer must have space for the NUL");

public:
  text() noexcept = default;

  /// Append the characters of s.
  text& append(std::string_view s) noexcept {
    std::size_t n = s.size();
    if (n > available()) {
      n = available();
    }
    for (std::size_t i = 0; i < n; ++i) {
      buf[len++] = s[i];
    }
    buf[len] = '\0';
    return *this;
  }

  /// Append the NUL-terminated string s. A null pointer appends nothing.
  text& append(const char* s) noexcept {
    if (s == nullptr) {
      return *this;
    }
    while (*s != '\0' && available() > 0) {
      buf[len++] = *s++;
    }
    buf[len] = '\0';
    return *this;
  }

  /// Append v in lowercase hexadecimal, with no prefix and no padding,
  /// the same as "%llx".
  text& append_hex(unsigned long long v) noexcept {
    char digits[max_digits];
    std::size_t pos = max_digits;
    do {
      digits[--pos] = "0123456789abcdef"[v & 0xf];
      v >>= 4;
    } while (v != 0);
    return append(std::string_view(digits + pos, max_digits - pos));
  }

  /// The NUL-terminated text.
  const char* data() const noexcept {
    return buf;
  }

  /// The length of the text, without the NUL.
  std::size_t size() const noexcept {
    return len;
  }

private:
  // The hexadecimal form of an unsigned long long has at most 16 digits.
  static constexpr std::size_t max_digits = 16;
  static_assert(sizeof(unsigned long long) <= 8);

  std::size_t available() const noexcept {
    return N - 1 - len;
  }

  char buf[N] = {};
  std::size_t len = 0;
};

/// A signal number and its description.
struct signal_text {
  int signum;
  const char* description;
};

/// The glibc English descriptions of the standard signals.
///
/// The SIG* macros of the platform give the numbers. The table contains
/// only the signals that the platform defines.
inline constexpr signal_text signal_texts[] = {
  {SIGHUP, "Hangup"},
  {SIGINT, "Interrupt"},
  {SIGQUIT, "Quit"},
  {SIGILL, "Illegal instruction"},
  {SIGTRAP, "Trace/breakpoint trap"},
  {SIGABRT, "Aborted"},
  {SIGBUS, "Bus error"},
  {SIGFPE, "Floating point exception"},
  {SIGKILL, "Killed"},
  {SIGUSR1, "User defined signal 1"},
  {SIGSEGV, "Segmentation fault"},
  {SIGUSR2, "User defined signal 2"},
  {SIGPIPE, "Broken pipe"},
  {SIGALRM, "Alarm clock"},
  {SIGTERM, "Terminated"},
#ifdef SIGSTKFLT
  {SIGSTKFLT, "Stack fault"},
#endif
  {SIGCHLD, "Child exited"},
  {SIGCONT, "Continued"},
  {SIGSTOP, "Stopped (signal)"},
  {SIGTSTP, "Stopped"},
  {SIGTTIN, "Stopped (tty input)"},
  {SIGTTOU, "Stopped (tty output)"},
  {SIGURG, "Urgent I/O condition"},
  {SIGXCPU, "CPU time limit exceeded"},
  {SIGXFSZ, "File size limit exceeded"},
  {SIGVTALRM, "Virtual timer expired"},
  {SIGPROF, "Profiling timer expired"},
#ifdef SIGWINCH
  {SIGWINCH, "Window changed"},
#endif
#if defined(SIGIO)
  {SIGIO, "I/O possible"},
#elif defined(SIGPOLL)
  {SIGPOLL, "I/O possible"},
#endif
#ifdef SIGPWR
  {SIGPWR, "Power failure"},
#endif
  {SIGSYS, "Bad system call"},
};

/// The text for a signal number that has no description.
inline constexpr const char unknown_signal_text[] = "Unknown signal";

/// The description of signum from signal_texts, or unknown_signal_text.
/// Never returns a null pointer.
inline const char* fallback_signal_description(int signum) noexcept {
  for (const auto& entry : signal_texts) {
    if (entry.signum == signum) {
      return entry.description;
    }
  }
  return unknown_signal_text;
}

/// The description of signum, for example "Segmentation fault".
///
/// Use sigdescr_np() when the platform has it: glibc documents it as
/// AS-Safe. Otherwise use fallback_signal_description(). Return
/// unknown_signal_text for an unknown or negative signal number. Never
/// returns a null pointer.
inline const char* signal_description(int signum) noexcept {
#if defined(HAVE_SIGDESCR_NP)
  const char* description = sigdescr_np(signum);
  return description != nullptr ? description : unknown_signal_text;
#else
  return fallback_signal_description(signum);
#endif
}

} // namespace ceph::signal_safe

#endif // CEPH_COMMON_SIGNAL_SAFE_H
