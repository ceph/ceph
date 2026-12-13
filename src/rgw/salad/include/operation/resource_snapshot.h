// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "model/data.h"

#include <string>
#include <variant>

namespace rgw::salad::operation {

struct user_principal_identity final {
  std::string tenant;
  std::string ns;
  std::string id;

  constexpr bool operator==(const user_principal_identity&) const = default;
};

struct account_principal_identity final {
  std::string id;

  constexpr bool operator==(const account_principal_identity&) const = default;
};

// Keep RGW's user/account distinction without importing its owner type:
using principal_identity = std::variant<
  user_principal_identity, account_principal_identity>;

// Owning principal state captured once for the completed request routes:
struct principal_snapshot final {
  principal_identity identity;
  std::string request_tenant;

  constexpr bool operator==(const principal_snapshot&) const = default;
};

// Owning bucket state captured once for the completed request routes. Native
// records remain at the RGW/RADOS adapter boundary:
struct bucket_snapshot final {
  data::bucket_identity identity;
  bool suspended = false;

  constexpr bool operator==(const bucket_snapshot&) const = default;
};

} // namespace rgw::salad::operation
