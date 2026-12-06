// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/ceph_time.h"
#include "include/common_fwd.h"

namespace rgw {

/*
 * Lets a background thread tell the memory allocator that it is about to go
 * idle, so that its thread-local cache can be reclaimed.
 *
 * This code is part of librgw, which must not depend on tcmalloc, so it
 * does not call tcmalloc itself. radosgw installs the hook at startup.
 * Until a hook is installed, and in programs that load librgw, it does
 * nothing.
 */
using thread_idle_hook_t = void (*)();

void set_thread_idle_hook(thread_idle_hook_t hook);

/*
 * Call the hook, at most once per rgw_heap_release_interval for the calling
 * thread. 'last' is the time of the previous call that ran the hook; the
 * caller keeps it and passes it back. Returns the new value for 'last'.
 * An interval of 0 disables it.
 */
ceph::real_time mark_thread_idle(CephContext* cct, ceph::real_time last);

} // namespace rgw
