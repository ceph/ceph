// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "route_config.h"

#include "common/ceph_context.h"
#include "common/dout.h"

#include <string>

namespace rgw::salad {

bool configured_route_enabled(
  const DoutPrefixProvider& dpp, const std::string_view development_option) noexcept
try
 {
  auto *const context = dpp.get_cct();

  if (!context || development_option.empty()) {
    return false;
  }

  const auto& conf = context->_conf;

  const auto profile = conf.get_val<std::string>("rgw_salad_profile");

  if ("ordinary-s3" == profile || "direct-s3" == profile) {
    return true;
  }

  return "none" == profile && conf.get_val<bool>(development_option);
 }
catch (...)
 {
  return false;
 }

} // namespace rgw::salad
