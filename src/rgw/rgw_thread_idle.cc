// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_thread_idle.h"

#include <atomic>
#include <chrono>

#include "common/ceph_context.h"
#include "common/config.h"

namespace rgw {

static std::atomic<thread_idle_hook_t> thread_idle_hook{nullptr};

void set_thread_idle_hook(thread_idle_hook_t hook)
{
  thread_idle_hook = hook;
}

ceph::real_time mark_thread_idle(CephContext* cct, ceph::real_time last)
{
  const auto hook = thread_idle_hook.load();
  if (!hook) {
    return last;
  }
  const auto now = ceph::real_clock::now();
  const auto interval = cct->_conf.get_val<std::chrono::seconds>(
      "rgw_heap_release_interval");
  // 0 disables idle marking, same as it disables the heap release thread
  if (interval.count() == 0 || now - last < interval) {
    return last;
  }
  hook();
  return now;
}

} // namespace rgw
