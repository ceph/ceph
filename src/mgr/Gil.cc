// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 SUSE LLC
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#include "Python.h"
#include <frameobject.h>
#include "mgr/mgr_perf_counters.h"
#include "common/perf_counters.h"

#include "common/ceph_time.h"
#include "common/debug.h"
#include "global/global_context.h"

#include <fmt/format.h>

#include <ostream>
#include <string>
#include <string_view>
#include <utility>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "

#include "Gil.h"

using namespace std::literals;

// gil_holder.c
extern "C" PyThreadState *ceph_gil_holder(void);
extern "C" int ceph_live_thread_frame(PyThreadState *ts,
                                      PyFrameObject **frame);

namespace {

// The module the thread is tagged with, or nullptr. Points at a name that
// outlives the tag (see Gil.h), so tagging copies nothing.
thread_local const std::string *thread_module_name = nullptr;

// Empty when the thread isn't tagged with a module.
std::string_view thread_tag()
{
  return thread_module_name ? *thread_module_name : std::string_view{};
}

// The thread state a tagged Gil last released the GIL from, and its
// module: Gil deletes a new thread state as it releases the GIL, so a
// waiter can't look it up anymore. Written by ~Gil before releasing and
// read by a waiter after acquiring, so the GIL serializes them.
struct {
  PyThreadState *ts = nullptr;
  std::string mgr_module;
} last_tagged_release;

// CPython's default sys.getswitchinterval(): how long a waiter lets the
// holder run before asking it to drop the GIL.
constexpr auto slow_wait_threshold = 5ms;
constexpr auto slow_wait_log_interval = 1s;

// At debug_mgr 5, at most one slow wait is logged per interval; the rest
// are summed up in the next report. Only used with the GIL held.
struct {
  ceph::mono_time next_report;
  uint64_t skipped = 0;
  ceph::timespan worst_skipped{};
  std::string worst_skipped_module;
} slow_wait_log_limit;

// Read once: called with the GIL held, and get_val() takes a lock.
std::string_view module_root()
{
  static const std::string root =
    g_conf().get_val<std::string>("mgr_module_path");
  return root;
}

// "balancer" for <root>/balancer/module.py, empty for files outside a
// module package (mgr_module.py, stdlib, <root>2/...).
std::string_view module_package(std::string_view path, std::string_view root)
{
  if (root.ends_with('/')) {
    root.remove_suffix(1);
  }
  if (root.empty() || !path.starts_with(root) ||
      !path.substr(root.size()).starts_with('/')) {
    return {};
  }
  path.remove_prefix(root.size() + 1);
  const auto slash = path.find('/');
  return slash == path.npos ? std::string_view{} : path.substr(0, slash);
}

// str as UTF-8, or "?" (clearing the error) if it can't be converted.
const char *utf8_or_unknown(PyObject *str)
{
  if (const char *s = PyUnicode_AsUTF8(str)) {
    return s;
  }
  PyErr_Clear();
  return "?";
}

struct python_context {
  std::string mgr_module;
  std::string location; // "func (file:line)", empty without Python frames
};

// Gets two things from the Python stack, from innermost (borrowed) out:
// - mgr_module: package of the outermost frame under mgr_module_path, the
//   module that owns the thread. Inner frames can be shared packages such
//   as orchestrator.
// - location: the innermost frame, or, when that one is outside any module
//   (e.g. MgrModule.get()), the innermost frame inside one, so the log
//   points at the module code that made the call.
// Needs the GIL.
python_context get_python_context(PyFrameObject *innermost)
{
  python_context ctx;
  if (PyErr_Occurred()) {
    // Reading names clears errors, which would lose this one.
    ctx.location = "?";
    return ctx;
  }
  const auto root = module_root();
  bool location_in_module = false;
  PyFrameObject *frame = innermost;
  Py_XINCREF(frame);
  while (frame != nullptr) {
    PyCodeObject *code = PyFrame_GetCode(frame);
    const std::string_view path = utf8_or_unknown(code->co_filename);
    const auto package = module_package(path, root);
    if (!package.empty()) {
      ctx.mgr_module = package;
    }
    if (ctx.location.empty() || (!location_in_module && !package.empty())) {
      ctx.location = fmt::format("{} ({}:{})", utf8_or_unknown(code->co_name),
                                 path, PyFrame_GetLineNumber(frame));
      location_in_module = !package.empty();
    }
    Py_DECREF(code);
    PyFrameObject *back = PyFrame_GetBack(frame);
    Py_DECREF(frame);
    frame = back;
  }
  return ctx;
}

// One finished GIL acquire.
struct gil_wait {
  const char *caller; // "Gil::Gil" or "without_gil_t::acquire_gil"
  ceph::timespan wait;
  PyThreadState *holder; // from ceph_gil_holder(), right before the wait
};

// Walks Python stacks, so only stream it once the line is gathered.
std::ostream &operator<<(std::ostream &out, const gil_wait &w)
{
  // The waiter's tag is exact, so it wins over its stack.
  auto waiter_ctx = get_python_context(PyEval_GetFrame());
  if (const auto tag = thread_tag(); !tag.empty()) {
    waiter_ctx.mgr_module = tag;
  }
  out << w.caller << ": module '"
      << (waiter_ctx.mgr_module.empty() ? "(unknown)" : waiter_ctx.mgr_module)
      << "' waited " << w.wait << " for the GIL";
  if (!waiter_ctx.location.empty()) {
    out << ", python frame: " << waiter_ctx.location;
  }
  if (w.holder == nullptr || w.holder == PyThreadState_Get()) {
    return out;
  }
  // The release record is only for a deleted thread state; a live one at
  // the same address is a newer thread state.
  PyFrameObject *frame;
  const bool alive = ceph_live_thread_frame(w.holder, &frame);
  auto holder_ctx = get_python_context(frame);
  Py_XDECREF(frame);
  if (!alive && w.holder == last_tagged_release.ts) {
    holder_ctx.mgr_module = last_tagged_release.mgr_module;
  }
  out << ", held by module '"
      << (holder_ctx.mgr_module.empty() ? "(unknown)"
                                        : holder_ctx.mgr_module)
      << "'";
  if (!holder_ctx.location.empty()) {
    out << " at " << holder_ctx.location;
  }
  return out;
}

// Called with the GIL held, right after a slow acquire.
void log_slow_wait(const gil_wait &w)
{
  if (g_conf()->subsys.should_gather<ceph_subsys_mgr, 20>()) {
    dout(20) << w << dendl;
    return;
  }
  if (!g_conf()->subsys.should_gather<ceph_subsys_mgr, 5>()) {
    return;
  }
  auto &limit = slow_wait_log_limit;
  const auto now = ceph::mono_clock::now();
  if (now < limit.next_report) {
    ++limit.skipped;
    if (w.wait > limit.worst_skipped) {
      limit.worst_skipped = w.wait;
      limit.worst_skipped_module = thread_tag();
    }
    return;
  }
  const auto ended =
    std::exchange(limit, {.next_report = now + slow_wait_log_interval});
  dout(5) << w;
  if (ended.skipped > 0) {
    const auto &worst_module = ended.worst_skipped_module;
    *_dout << " (" << ended.skipped << " slow waits not logged since the "
           << "last report, worst " << ended.worst_skipped << " in '"
           << (worst_module.empty() ? "(unknown)" : worst_module) << "')";
  }
  *_dout << dendl;
}

void record_gil_wait(int counter, const gil_wait &w)
{
  const bool slow = w.wait > slow_wait_threshold;
  if (perfcounter) {
    perfcounter->tinc_with_max(counter, w.wait);
    if (slow) {
      perfcounter->inc(l_mgr_gil_slow_waits);
    }
  }
  if (slow) {
    log_slow_wait(w);
  }
}

// Restores ts, taking the GIL. caller names the waiting code in the log.
gil_wait timed_restore_thread(const char *caller, PyThreadState *ts)
{
  PyThreadState *holder = ceph_gil_holder();
  const auto start = ceph::mono_clock::now();
  PyEval_RestoreThread(ts);
  return {caller, ceph::mono_clock::now() - start, holder};
}

} // anonymous namespace

static void assert_gil()
{
  /* Using PyGILState_Check() isn't appropriate:
   *
   * https://docs.python.org/3/c-api/init.html#c.PyGILState_Check
   *
   * "Only if it has had its thread state initialized via PyGILState_Ensure()
   * will it return 1."
   *
   * We got away with it for a while due to:
   *
   * "Note: If the current Python process has ever created a subinterpreter,
   * this function will always return 1."
   *
   * Instead, use PyThreadState_Get() and use ts->thread_id to confirm that it's
   * the right thread (ts->thread_id isn't necessarily stable, and may need to
   * change in the future).  Once we no longer need to support python versions
   * prior to 3.13, this can be PyThreadState_GetUnchecked().
   */
  auto *ts = PyThreadState_Get();
  ceph_assert(ts != nullptr);
  ceph_assert(ts->thread_id == PyThread_get_thread_ident());
}

SafeThreadState::SafeThreadState(PyThreadState *ts_)
    : ts(ts_)
{
  ceph_assert(ts != nullptr);
  thread = pthread_self();
}

Gil::Gil(SafeThreadState &ts, bool new_thread, const std::string &module_name)
  : pThreadState(ts), pPreviousModuleName(thread_module_name)
{
  // Tag before acquiring, so a slow acquisition is logged under this
  // module. ~Gil() puts the previous tag back: dispatch_remote() runs
  // module B on module A's thread, which must not stay tagged as B.
  if (!module_name.empty()) {
    thread_module_name = &module_name;
  }

  //
  // If called from a separate OS thread (i.e. a thread not created
  // by Python, that does't already have a python thread state that
  // was created when that thread was active), we need to manually
  // create and switch to a python thread state specifically for this
  // OS thread.
  //
  // Note that instead of requring the caller to set new_thread == true
  // when calling this from a separate OS thread, we could figure out
  // if this was necessary automatically, as follows:
  //
  //   if (pThreadState->thread_id != PyThread_get_thread_ident()) {
  //
  // However, this means we're accessing pThreadState->thread_id, but
  // the Python C API docs say that "The only public data member is
  // PyInterpreterState *interp", i.e. doing this would violate
  // something that's meant to be a black box.
  //
  PyThreadState *tstate = pThreadState.ts;
  if (new_thread) {
    tstate = pNewThreadState = PyThreadState_New(tstate->interp);
  }
  // Acquire the GIL, set the current thread state
  const auto w = timed_restore_thread("Gil::Gil", tstate);
  if (new_thread) {
    dout(20) << "Switched to new thread state " << tstate << dendl;
  } else {
    ceph_assert(pthread_self() == pThreadState.thread);
  }
  dout(25) << "GIL acquired for thread state " << tstate << " in " << w.wait
           << dendl;
  record_gil_wait(l_mgr_gil_acquire_lat, w);
  assert_gil();
}

Gil::~Gil()
{
  // A copy, not the pointer: it's read after the name's owner may be gone.
  if (const auto tag = thread_tag(); !tag.empty()) {
    last_tagged_release.ts = PyThreadState_Get();
    last_tagged_release.mgr_module = tag;
  }
  // Release the GIL, reset the thread state to NULL
  if (pNewThreadState != nullptr) {
    dout(20) << "Destroying new thread state " << pNewThreadState << dendl;
    PyThreadState_Clear(pNewThreadState);
    // Deletes it with the GIL held, then releases the GIL.
    PyThreadState_DeleteCurrent();
  } else {
    PyEval_SaveThread();
  }
  dout(25) << "GIL released for thread state " << pThreadState.ts << dendl;
  thread_module_name = pPreviousModuleName;
}

without_gil_t::without_gil_t()
{
  assert_gil();
  release_gil();
}

without_gil_t::~without_gil_t()
{
  if (save) {
    acquire_gil();
  }
}

void without_gil_t::release_gil()
{
  save = PyEval_SaveThread();
}

void without_gil_t::acquire_gil()
{
  assert(save);
  const auto w = timed_restore_thread("without_gil_t::acquire_gil", save);
  save = nullptr;
  record_gil_wait(l_mgr_gil_reacquire_lat, w);
}

with_gil_t::with_gil_t(without_gil_t& allow_threads)
  : allow_threads{allow_threads}
{
  allow_threads.acquire_gil();
}

with_gil_t::~with_gil_t()
{
  allow_threads.release_gil();
}
