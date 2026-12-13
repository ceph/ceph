// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_REQUEST_SERVICES_H
 #define CEPH_RGW_SALAD_REQUEST_SERVICES_H

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <tuple>

#include "rgw_lua_types.h"

class DoutPrefixProvider;
class optional_yield;
class RGWRados;
struct RGWRateLimitInfo;
struct lua_State;

namespace rgw::lua { enum class context; }

namespace rgw::salad {

struct request_user;

struct request_lua final
{
  std::move_only_function<std::tuple<lua::LuaCodeType, int>(const DoutPrefixProvider *,
    const optional_yield&, const std::string&, lua::context) const> read;

  std::move_only_function<void(lua_State *) const> configure_path;

  explicit operator bool() const noexcept { return read && configure_path; }

};

struct request_ids final
{
  std::string request;
  std::string transaction;
  std::string host;
};

// Process-owned native services; no request-time provider discovery:
struct request_services final
{
  std::move_only_function<int(const DoutPrefixProvider *, const optional_yield&,
    const std::string&, request_user&) const> user;

  std::move_only_function<request_ids(std::uint64_t) const> ids;

  std::move_only_function<void(RGWRateLimitInfo&, RGWRateLimitInfo&,
    RGWRateLimitInfo&, RGWRateLimitInfo&) const> limits;

  request_lua lua;

  // Some providers expose one fixed location rather than site/period locations.
  std::optional<std::string> fixed_bucket_location;

  explicit operator bool() const noexcept { return user && ids && limits; }

};

request_services bind_request_services(RGWRados& rados);

} // namespace rgw::salad

#endif
