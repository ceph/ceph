// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * The parts of rgw::AppMain that use the tcmalloc heap profiler.
 *
 * This file is built into the radosgw executable only, not into librgw.
 * perfglue/heap_profiler links libtcmalloc, and librgw must not make the
 * programs that load it (nfs-ganesha, samba) link it too.
 */

#include <condition_variable>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

#include "common/admin_socket.h"
#include "common/ceph_context.h"
#include "common/cmdparse.h"
#include "common/config.h"
#include "common/dout.h"
#include "global/global_context.h"
#include "include/compat.h"
#include "include/str_list.h"
#include "perfglue/heap_profiler.h"
#include "rgw_main.h"
#include "rgw_thread_idle.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;
using TOPNSPC::common::cmd_getval;

namespace {

class RGWHeapProfilerHook : public AdminSocketHook {
public:
  int call(std::string_view command,
	   const cmdmap_t& cmdmap,
	   const ceph::buffer::list&,
	   ceph::Formatter*,
	   std::ostream& errss,
	   ceph::buffer::list& out) override {
    if (!ceph_using_tcmalloc()) {
      errss << "not using tcmalloc";
      return -EOPNOTSUPP;
    }
    string heapcmd;
    if (!cmd_getval(cmdmap, "heapcmd", heapcmd)) {
      errss << "unable to get value for command \"heap\"";
      return -EINVAL;
    }
    vector<string> cmd_vec;
    get_str_vec(heapcmd, cmd_vec);
    string value;
    if (cmd_getval(cmdmap, "value", value)) {
      cmd_vec.push_back(value);
    }
    ostringstream ss;
    ceph_heap_profiler_handle_command(cmd_vec, ss);
    out.append(ss.str());
    return 0;
  }
};

} // anonymous namespace

void rgw::AppMain::init_heap_profiler()
{
  ceph_heap_profiler_init();
  unregister_heap_profiler_hook();
  heap_profiler_hook = new RGWHeapProfilerHook();
  int r = g_ceph_context->get_admin_socket()->register_command(
    "heap "
    "name=heapcmd,type=CephChoices,strings="
    "dump|start_profiler|stop_profiler|release|get_release_rate|set_release_rate|stats "
    "name=value,type=CephString,req=false",
    heap_profiler_hook,
    "show heap usage info (available only if compiled with tcmalloc)");
  if (r < 0) {
    delete heap_profiler_hook;
    heap_profiler_hook = nullptr;
  }
}

void rgw::AppMain::init_heap_release()
{
  if (!ceph_using_tcmalloc()) {
    return;
  }
  // lets the background threads in rgw_common release their thread caches
  // when they go idle (see rgw_thread_idle.h)
  rgw::set_thread_idle_hook(ceph_heap_mark_thread_temporarily_idle);
  heap_releaser = std::jthread([dpp = dpp] (std::stop_token stop) {
    ceph_pthread_setname("rgw_heap_rel");
    std::mutex mutex;
    std::condition_variable_any cond;
    std::unique_lock lock{mutex};
    while (!stop.stop_requested()) {
      // re-read every pass so it can be changed at runtime; 0 disables
      const auto interval = g_conf().get_val<std::chrono::seconds>(
          "rgw_heap_release_interval");
      if (interval.count()) {
        const uint64_t bytes = g_conf().get_val<Option::size_t>(
            "rgw_heap_release_bytes");
        // memory handed back to the OS has to be faulted in again when it is
        // reused, so only make a pass once a full pass's worth is free
        size_t free_bytes = 0;
        if (bytes &&
            ceph_heap_get_numeric_property("tcmalloc.pageheap_free_bytes",
                                           &free_bytes) &&
            free_bytes < bytes) {
          ldpp_dout(dpp, 20) << "not releasing tcmalloc memory: " << free_bytes
                             << " bytes free in page heap, below "
                             << bytes << dendl;
        } else {
          ldpp_dout(dpp, 20) << "releasing free tcmalloc memory, "
                             << free_bytes << " bytes free in page heap"
                             << dendl;
          if (bytes) {
            ceph_heap_release_to_system(bytes);
          } else {
            ceph_heap_release_free_memory();
          }
        }
      }
      cond.wait_for(lock, stop, std::max(interval, std::chrono::seconds(1)),
                    [] { return false; });
    }
  });
}
