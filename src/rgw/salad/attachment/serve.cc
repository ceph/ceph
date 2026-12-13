// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/route_options.h"
#include "salad/attachment/route_config.h"

#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/options.h"

#include <chrono>
#include <string>

namespace rgw::salad {

std::int64_t route_elapsed_us(const ceph::coarse_mono_clock::time_point begin,
                              const ceph::coarse_mono_clock::time_point end) noexcept
{
  return std::chrono::duration_cast<std::chrono::microseconds>(end - begin)
    .count();
}

bool route_diagnostics_enabled(const DoutPrefixProvider& dpp) noexcept
{
  auto *const cct = dpp.get_cct();

  return nullptr != cct && cct->_conf->subsys.should_gather(
    dpp.get_subsys(), route_diagnostic_dout_level);
}

bool route_enabled(const DoutPrefixProvider& dpp, const request_route route) noexcept
{
  if (detail::mandatory_route(route)) {
    return true;
  }

  return configured_route_enabled(dpp, detail::development_option_for(route));
}

} // namespace rgw::salad
