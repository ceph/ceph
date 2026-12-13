// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_REQUEST_USER_H
 #define CEPH_RGW_SALAD_REQUEST_USER_H

#include "rgw_common.h"
#include "rgw_iam_policy.h"

namespace rgw::salad {

// One owning observation; identity and synchronous request consumers borrow it:
struct request_user final
{
  RGWUserInfo info;

  std::map<std::string, bufferlist> attrs;

  std::optional<RGWAccountInfo> account;

  std::map<std::string, bufferlist> account_attrs;

  std::vector<rgw::IAM::Policy> policies;

  // Set only after complete bodyless local authentication, for a deferred request.
  std::string access_key_id;
  bool authenticated = false;
};

} // namespace rgw::salad

#endif
