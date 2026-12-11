// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <mutex>
#include <string>

#include "include/common_fwd.h"

namespace ceph {
  class Plugin;
}

namespace crimson::common {

/**
 * PluginRegistry
 *
 * Crimson's dlopen()-based plugin registry.
 *
 * This deliberately duplicates src/common/PluginRegistry.cc rather than
 * reusing it. crimson-osd links crimson-alienstore, which compiles that file
 * *without* WITH_CRIMSON so that the hosted classic BlueStore gets a classic
 * ceph::common::CephContext. Compiling a second copy with WITH_CRIMSON would
 * give the linker two incompatible definitions of the same mangled symbols
 * -- and silently picking either one would hand a CephContext of one layout
 * to code expecting the other.
 *
 * Living in crimson::common instead keeps the symbols distinct, so both
 * flavours can coexist in one binary. The logic is otherwise the same, minus
 * the pieces Crimson does not use (preload-by-type).
 *
 * Not thread safe beyond `lock`, and intended to be mutated only during
 * startup, before any sharded service is running.
 */
class PluginRegistry {
public:
  CephContext *cct;
  std::mutex lock;
  std::map<std::string, std::map<std::string, ceph::Plugin*>> plugins;

  explicit PluginRegistry(CephContext *cct);
  ~PluginRegistry();

  /// Register a plugin. Called by a plugin's __ceph_plugin_init().
  /// Caller must hold `lock`.
  int add(const std::string& type, const std::string& name,
          ceph::Plugin *factory);

  /// Look up an already-loaded plugin. Caller must hold `lock`.
  ceph::Plugin *get(const std::string& type, const std::string& name);

  /**
   * dlopen() <plugin_dir>/<type>/libceph_<name>.so and run its
   * __ceph_plugin_init(). Caller must hold `lock`.
   *
   * Rejects any plugin whose __ceph_plugin_version() differs from this
   * build's, which is what makes it safe to extend plugin interfaces: a
   * stale binary cannot load, so it can never present a short vtable.
   *
   * @return 0, or a negative errno.
   */
  int load(const std::string& type, const std::string& name);
};

/**
 * Register a plugin with `cct`'s registry.
 *
 * Exists so that a plugin can treat CephContext as an opaque handle: this is
 * declarable with CephContext incomplete, so a plugin's __ceph_plugin_init()
 * need not include common/ceph_context.h. That matters because under
 * WITH_CRIMSON that header reaches Seastar, whose template code would then be
 * instantiated into the plugin -- and a dlopen()ed plugin cannot resolve
 * Seastar symbols, which crimson-osd holds as LOCAL.
 *
 * Like PluginRegistry::add(), the caller must already hold the registry
 * lock. In practice the only caller path is load(), which holds it across
 * __ceph_plugin_init().
 */
int register_plugin(CephContext *cct,
                    const std::string& type,
                    const std::string& name,
                    ceph::Plugin *plugin);

}
