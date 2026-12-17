// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

namespace crimson::osd {

/// In CRIMSON_PGO_GENERATE builds, installs a SIGUSR2 handler on shard 0 to
/// flush profile counters and exit cleanly. No-op in all other builds.
void maybe_install_pgo_dump_handler();

} // namespace crimson::osd
