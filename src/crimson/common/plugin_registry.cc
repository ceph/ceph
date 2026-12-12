// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/common/plugin_registry.h"

#include "ceph_ver.h"
#include "common/PluginRegistry.h"   // for ceph::Plugin and the ABI entry points
#include "common/ceph_context.h"
#include "common/errno.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/log.h"
#include "include/dlfcn_compat.h"

#define PLUGIN_PREFIX "libceph_"
#define PLUGIN_SUFFIX SHARED_LIB_SUFFIX
#define PLUGIN_INIT_FUNCTION "__ceph_plugin_init"
#define PLUGIN_VERSION_FUNCTION "__ceph_plugin_version"

namespace {
seastar::logger &logger() {
  return crimson::get_logger(ceph_subsys_bdev);
}
}

namespace crimson::common {

PluginRegistry::PluginRegistry(CephContext *cct)
  : cct(cct)
{
}

PluginRegistry::~PluginRegistry()
{
  for (auto &[type, by_name] : plugins) {
    for (auto &[name, plugin] : by_name) {
      void *library = plugin->library;
      delete plugin;
      if (library) {
        dlclose(library);
      }
    }
  }
}

int PluginRegistry::add(const std::string& type,
                        const std::string& name,
                        ceph::Plugin *plugin)
{
  if (plugins.count(type) && plugins[type].count(name)) {
    return -EEXIST;
  }
  logger().debug("plugin_registry: registered {} {}", type, name);
  plugins[type][name] = plugin;
  return 0;
}

ceph::Plugin *PluginRegistry::get(const std::string& type,
                                  const std::string& name)
{
  auto i = plugins.find(type);
  if (i == plugins.end()) {
    return nullptr;
  }
  auto j = i->second.find(name);
  if (j == i->second.end()) {
    return nullptr;
  }
  return j->second;
}

int register_plugin(CephContext *cct,
                    const std::string& type,
                    const std::string& name,
                    ceph::Plugin *plugin)
{
  auto *reg = cct->get_plugin_registry();
  if (reg == nullptr) {
    return -ENOENT;
  }
  // load() already holds the lock while it calls __ceph_plugin_init(), which
  // is what calls this, so recursion would deadlock -- but add() documents
  // that the caller holds the lock, and load() is the only caller path.
  return reg->add(type, name, plugin);
}

int PluginRegistry::load(const std::string &type, const std::string &name)
{
  const auto plugin_dir =
    crimson::common::local_conf().get_val<std::string>("plugin_dir");
  std::string fname =
    plugin_dir + "/" + type + "/" + PLUGIN_PREFIX + name + PLUGIN_SUFFIX;

  void *library = dlopen(fname.c_str(), RTLD_NOW);
  if (!library) {
    std::string err1(dlerror());
    // Fall back to the flat plugin_dir, as the classic loader does.
    fname = plugin_dir + "/" + PLUGIN_PREFIX + name + PLUGIN_SUFFIX;
    library = dlopen(fname.c_str(), RTLD_NOW);
    if (!library) {
      logger().error("plugin_registry: failed dlopen(): \"{}\" or \"{}\"",
                     err1, dlerror());
      return -EIO;
    }
  }

  auto code_version =
    reinterpret_cast<const char *(*)()>(dlsym(library, PLUGIN_VERSION_FUNCTION));
  if (code_version == nullptr) {
    logger().error("plugin_registry: {} has no {}", fname,
                   PLUGIN_VERSION_FUNCTION);
    dlclose(library);
    return -EXDEV;
  }
  if (code_version() != std::string(CEPH_GIT_NICE_VER)) {
    // A plugin built against a different Ceph is not merely untested: its
    // view of the interface's vtable may be shorter than ours.
    logger().error("plugin_registry: plugin {} version {} != expected {}",
                   fname, code_version(), CEPH_GIT_NICE_VER);
    dlclose(library);
    return -EXDEV;
  }

  auto code_init = reinterpret_cast<int (*)(CephContext *,
                                            const std::string&,
                                            const std::string&)>(
    dlsym(library, PLUGIN_INIT_FUNCTION));
  if (code_init == nullptr) {
    logger().error("plugin_registry: {} has no {}", fname,
                   PLUGIN_INIT_FUNCTION);
    dlclose(library);
    return -ENOENT;
  }

  int r = code_init(cct, type, name);
  if (r != 0) {
    logger().error("plugin_registry: {} {}({}, {}): {}", fname,
                   PLUGIN_INIT_FUNCTION, type, name, cpp_strerror(r));
    dlclose(library);
    return r;
  }

  ceph::Plugin *plugin = get(type, name);
  if (plugin == nullptr) {
    logger().error("plugin_registry: {} {}() did not register {} {}",
                   fname, PLUGIN_INIT_FUNCTION, type, name);
    dlclose(library);
    return -EBADF;
  }
  plugin->library = library;

  logger().info("plugin_registry: {} {} loaded from {}", type, name, fname);
  return 0;
}

}
