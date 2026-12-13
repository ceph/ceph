// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_LUA_SCRIPTS_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_LUA_SCRIPTS_H

#include "domain.h"
#include "salad/integration/request_services.h"

#include <memory>
#include <string>
#include <tuple>

class RGWRados;
class optional_yield;
namespace rgw::lua { class Background; struct script_source; }

namespace ceph::salad::domain::rgw {

// Native script storage shares Ceph's bytecode cache and update watches:
class lua_scripts final {
  struct state;
  std::unique_ptr<state> impl;

public:
  lua_scripts(RGWRados& rados, std::string package_path);

  ~lua_scripts();

public:
  int get(const DoutPrefixProvider *dpp, optional_yield y,
    const std::string& key, std::string& script);
  auto read(const DoutPrefixProvider *dpp, optional_yield y, const std::string& key)
    -> std::tuple<native::lua::LuaCodeType, int>;
  int put(const DoutPrefixProvider *dpp, optional_yield y,
    const std::string& key, const std::string& script);
  int remove(const DoutPrefixProvider *dpp, optional_yield y, const std::string& key);

  void background(native::lua::Background *value) noexcept;
  // Preserve SAL's reference ABI; native consumers use scoped setup or a snapshot.
  const std::string& package_path() const noexcept;
  std::string package_path_snapshot() const;
  void package_path(const std::string& value);
  void configure_path(lua_State *state) const;

};

native::salad::request_lua bind_lua_scripts(std::shared_ptr<lua_scripts> scripts);
// The stopped/joined background worker must not outlive its borrowed source.
native::lua::script_source bind_lua_background(lua_scripts& scripts);

} // namespace ceph::salad::domain::rgw

#endif
