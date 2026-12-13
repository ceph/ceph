// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ROUTE_CONFIG_H
 #define CEPH_RGW_SALAD_ROUTE_CONFIG_H

#include <string_view>

class DoutPrefixProvider;

namespace rgw::salad {

[[nodiscard]] bool configured_route_enabled(
  const DoutPrefixProvider& dpp, std::string_view development_option) noexcept;

} // namespace rgw::salad

#endif
