// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <set>

#include "common/ceph_context.h"
#include "crimson/common/plugin_registry.h"
#include "crimson/os/seastore/extblkdev_loader.h"

namespace crimson::os::seastore::extblkdev_loader {

namespace {

constexpr const char *PLUGIN_TYPE = "extblkdev";

/**
 * The process-wide CephContext handed to plugins.
 *
 * Plugins are a C ABI keyed on CephContext, so one has to exist. Created on
 * a reactor -- its constructor binds shard-local references -- and then used
 * only for its plugin registry. A Crimson plugin must not touch anything
 * else on it; see the threading contract in ExtBlkDevInterface.h.
 */
CephContext &plugin_cct()
{
  static CephContext cct;
  return cct;
}

crimson::common::PluginRegistry &registry()
{
  return *plugin_cct().get_plugin_registry();
}

} // anonymous namespace

int preload(const std::vector<std::string> &names)
{
  auto &reg = registry();
  std::lock_guard l(reg.lock);
  for (const auto &name : names) {
    int r = reg.load(PLUGIN_TYPE, std::string("ebd_") + name);
    if (r != 0) {
      return r;
    }
  }
  return 0;
}

std::vector<std::string> collect_tunable_keys()
{
  std::set<std::string> keys;
  auto &reg = registry();
  std::lock_guard l(reg.lock);
  auto it = reg.plugins.find(PLUGIN_TYPE);
  if (it != reg.plugins.end()) {
    for (auto &[name, plugin] : it->second) {
      auto *ebd = dynamic_cast<ceph::ExtBlkDevPlugin*>(plugin);
      if (ebd == nullptr) {
        continue;
      }
      for (auto &k : ebd->get_tunable_keys()) {
        keys.insert(k);
      }
    }
  }
  return std::vector<std::string>(keys.begin(), keys.end());
}

int detect(const std::string &path,
           const std::map<std::string, std::string> &tunables,
           ceph::ExtBlkDevInterfaceRef &impl,
           std::string &plugin_name)
{
  auto &reg = registry();
  std::lock_guard l(reg.lock);
  auto it = reg.plugins.find(PLUGIN_TYPE);
  if (it == reg.plugins.end()) {
    return -ENOENT;
  }

  int rc = -ENOENT;
  for (auto &[name, plugin] : it->second) {
    auto *ebd = dynamic_cast<ceph::ExtBlkDevPlugin*>(plugin);
    if (ebd == nullptr) {
      plugin_name = name;
      return -ENOTSUP;
    }
    rc = ebd->factory(path, impl, tunables);
    if (rc == 0) {
      plugin_name = name;
      break;
    }
  }
  return rc;
}

}
