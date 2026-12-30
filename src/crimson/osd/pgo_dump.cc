// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "pgo_dump.h"

#ifdef CRIMSON_PGO_GENERATE
#include <csignal>
#include <cstdlib>
#include <seastar/core/signal.hh>
#include "crimson/common/log.h"

#if defined(__clang__)
extern "C" int __llvm_profile_write_file(void);
#elif defined(__GNUC__)
extern "C" void __gcov_dump(void);
#endif

SET_SUBSYS(osd);
#endif

namespace crimson::osd {

void maybe_install_pgo_dump_handler()
{
#ifdef CRIMSON_PGO_GENERATE
  LOG_PREFIX(maybe_install_pgo_dump_handler);
  // Register after osd.start() so helper/alien threads spawned during
  // startup inherit SIGUSR2 blocked and delivery goes to shard 0.
  seastar::handle_signal(SIGUSR2, [FNAME] {
    INFO("flushing PGO profile data on SIGUSR2");
#if defined(__clang__)
    __llvm_profile_write_file();
#elif defined(__GNUC__)
    __gcov_dump();
#endif
    std::_Exit(0);
  });
#endif
}

} // namespace crimson::osd
