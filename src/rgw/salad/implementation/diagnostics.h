// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef RGW_SALAD_IMPLEMENTATION_DIAGNOSTICS_H
 #define RGW_SALAD_IMPLEMENTATION_DIAGNOSTICS_H

#include "domain.h"

#include "common/dout_fmt.h"

#include <exception>
#include <string_view>

namespace ceph::salad::domain::rgw {

// Call from an active exception handler; the caller retains its error policy.
inline void log_current_exception(const DoutPrefixProvider& dpp, const std::string_view message)
try
 {
  throw;
 }
catch (const std::exception& error)
 {
  ldpp_dout_fmt(&dpp, 5, "{}: {}", message, error.what());
 }
catch (...)
 {
  ldpp_dout_fmt(&dpp, 5, "{}", message);
 }

} // namespace ceph::salad::domain::rgw

#endif // RGW_SALAD_IMPLEMENTATION_DIAGNOSTICS_H
