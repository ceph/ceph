// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_NATIVE_REQUEST_H
 #define CEPH_RGW_SALAD_NATIVE_REQUEST_H

#include "common/ceph_time.h"
#include "salad/attachment/serve.h"

#include <string>

struct req_state;
class RGWRestfulIO;
class optional_yield;
namespace rgw::dmclock { class Scheduler; }

namespace rgw::salad {

struct request_user;

// Unsupported attempts consume no request body or response and retain SAL handling:
serve_attempt try_process_request(req_state& state, request_user& observed,
  const std::string& frontend_prefix, RGWRestfulIO& client, optional_yield y,
  rgw::dmclock::Scheduler *scheduler, std::string *user,
  ceph::coarse_real_clock::duration *latency, int *http_status);

} // namespace rgw::salad

#endif
