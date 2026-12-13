// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_IMPLEMENTATION_BUCKET_QUOTA_H
 #define CEPH_RGW_SALAD_IMPLEMENTATION_BUCKET_QUOTA_H

#include "domain.h"

struct req_state;
struct RGWUserInfo;

namespace ceph::salad::domain::rgw {

void dump_bucket_quota_headers(req_state& state, const RGWUserInfo& user);

} // namespace ceph::salad::domain::rgw

#endif
