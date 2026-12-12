// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <string>
#include <vector>

#include "extblkdev/ExtBlkDevInterface.h"

namespace crimson::os::seastore {

/**
 * Crimson's ExtBlkDev plugin loader.
 *
 * Deliberately separate from ceph::extblkdev in src/extblkdev/, for two
 * reasons:
 *
 *  - crimson-osd links crimson-alienstore, which compiles ExtBlkDevPlugin.cc
 *    *without* WITH_CRIMSON so the hosted classic BlueStore gets a classic
 *    CephContext. A second copy compiled with WITH_CRIMSON would give the
 *    linker two incompatible definitions of the same mangled symbols.
 *
 *  - the shared implementation logs through ldout, which under Crimson
 *    resolves the subsystem map via the calling shard. Detection runs on a
 *    non-reactor thread (plugin init() opens the device and issues ioctls,
 *    which block), so it cannot log at all; these entry points report through
 *    their return values and leave logging to the caller.
 *
 * None of these functions is thread safe; callers serialise through
 * ExtBlkDevPoller.
 */
namespace extblkdev_loader {

/**
 * dlopen the named plugins. Safe to call with an empty list.
 *
 * Must run on a reactor: it reads the config and the registry logs.
 *
 * @return 0, or the first plugin's negative errno.
 */
int preload(const std::vector<std::string> &names);

/// Union of the config keys every loaded plugin declared, so the caller can
/// sample them on a reactor and pass them to detect().
std::vector<std::string> collect_tunable_keys();

/**
 * Offer `path` to each loaded plugin until one claims it.
 *
 * Blocks: the winning plugin's init() opens the device. Run it off-reactor.
 *
 * @param [in] tunables config values to hand each plugin before init()
 * @param [out] impl the claiming plugin's instance
 * @param [out] plugin_name the library name of the plugin that claimed it
 * @return 0 on success, -ENOENT when no plugin claims the device (the normal
 *         case for an ordinary drive), -ENOTSUP if a registered plugin is not
 *         an ExtBlkDev plugin.
 */
int detect(const std::string &path,
           const std::map<std::string, std::string> &tunables,
           ceph::ExtBlkDevInterfaceRef &impl,
           std::string &plugin_name);

}

}
