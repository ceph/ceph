// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_BACKTRACE_H
#define CEPH_BACKTRACE_H

#include "acconfig.h"
#include <iosfwd>
#ifdef HAVE_EXECINFO_H
#include <execinfo.h>
#endif
#include <limits.h>
#include <stdlib.h>

#include <list>
#include <string>

namespace ceph {

class Formatter;

struct BackTrace {
  virtual ~BackTrace() {}
  virtual void print(std::ostream& out) const = 0;
  virtual void dump(Formatter *f) const = 0;
};

inline std::ostream& operator<<(std::ostream& out, const BackTrace& bt) {
  bt.print(out);
  return out;
}


struct ClibBackTrace : public BackTrace {
  const static int max = 32;

  int skip;
  void *array[max]{};
  size_t size;
  char **strings;

  explicit ClibBackTrace(int s) {
#ifdef HAVE_EXECINFO_H
    skip = s;
    size = capture(array, max);
    strings = backtrace_symbols(array, size);
#else
    skip = 0;
    size = 0;
    strings = nullptr;
#endif
  }

  // Make a backtrace from frames that capture() collected, possibly on a
  // different thread. Copy at most max frames. Skip the first s frames
  // when the backtrace is printed or dumped. If s is negative, print()
  // and dump() write no frame, as with ClibBackTrace(int).
  ClibBackTrace(void* const* frames, size_t count, int s);

  ~ClibBackTrace() {
    free(strings);
  }

  ClibBackTrace(const ClibBackTrace& other);
  const ClibBackTrace& operator=(const ClibBackTrace& other);

  void print(std::ostream& out) const override;
  void dump(Formatter *f) const override;

  static std::string demangle(const char* name);

  // Write the return addresses of the current call stack to frames.
  // Write at most count addresses. Return the number of addresses.
  // Frame 0 is the function that calls capture(). This function does not
  // symbolize the frames and does not allocate memory. A signal handler
  // can call this function after prime(). The function is always inline, so
  // that it adds no frame in each build type.
  __attribute__((always_inline))
  static inline size_t capture(void** frames, size_t count) noexcept {
#ifdef HAVE_EXECINFO_H
    if (count > INT_MAX) {
      count = INT_MAX;
    }
    int n = backtrace(frames, static_cast<int>(count));
    return n > 0 ? static_cast<size_t>(n) : 0;
#else
    (void)frames;
    (void)count;
    return 0;
#endif
  }

  // Make the first backtrace() call of the process. In glibc, the first
  // call loads libgcc_s and can allocate memory. Call prime() before a
  // signal handler can call capture(). You can call prime() more than one
  // time and from more than one thread.
  static void prime() noexcept;
};


struct PyBackTrace : public BackTrace {
  std::list<std::string> strings;

  explicit PyBackTrace(std::list<std::string>& s) : strings(s) {}

  void dump(Formatter *f) const override;
  void print(std::ostream& out) const override;
};


}

#endif
