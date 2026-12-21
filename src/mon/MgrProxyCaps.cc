// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "mon/MgrProxyCaps.h"

#include "common/ceph_context.h"
#include "auth/Auth.h"
#include "auth/cephx/CephxKeyServer.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "mgr/MgrCap.h"
#include "mgr/mgr_commands.h"
#include "mon/MonCap.h"
#include "mon/MonCommand.h"

using std::map;
using std::string;

// whether the manager takes the prefix for one of its built-in commands:
// it matches a prefix against the beginning of each built-in command
static bool is_builtin(const string& prefix)
{
  for (const auto& c : mgr_commands) {
    if (c.cmdstring.compare(0, prefix.size(), prefix) == 0) {
      return true;
    }
  }
  return false;
}

bool mgr_proxy_capable(CephContext *cct,
                       const KeyServer& keys,
                       const EntityName& name,
                       const MonCap& mon_caps,
                       const MonCommand& cmd,
                       const string& prefix,
                       const map<string, string>& args,
                       const entity_addr_t& addr)
{
  const bool r = cmd.requires_perm('r');
  const bool w = cmd.requires_perm('w');
  const bool x = cmd.requires_perm('x');

  if (mon_caps.is_capable(cct, name, "mgr", prefix, args, r, w, x, addr,
                          false)) {
    return true;
  }

  AuthCapsInfo caps_info;
  if (!keys.get_caps(name, "mgr", caps_info)) {
    return false;
  }
  MgrCap mgr_caps;
  if (caps_info.allow_all) {
    mgr_caps.set_allow_all();
  } else {
    if (caps_info.caps.length() == 0) {
      return false;
    }
    string text;
    try {
      auto p = caps_info.caps.cbegin();
      ceph::decode(text, p);
    } catch (const ceph::buffer::error&) {
      return false;
    }
    if (!mgr_caps.parse(text, nullptr)) {
      return false;
    }
  }
  return mgr_caps.is_capable(cct, name, is_builtin(prefix) ? "mgr" : "py", "",
                             prefix, args, r, w, x, addr);
}
