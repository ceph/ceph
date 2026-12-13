// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/async/yield_context.h"

#include <string_view>

class RGWRados;
class RGWAccessControlPolicy;
class DoutPrefixProvider;
struct ACLOwner;
struct req_state;

namespace rgw::salad::integration {

int object_acl_policy_for(const DoutPrefixProvider& dpp, RGWRados& rados,
                          req_state& request, const ACLOwner& owner,
                          std::string_view document,
                          RGWAccessControlPolicy& policy, optional_yield y);

int bucket_acl_policy_for(const DoutPrefixProvider& dpp, RGWRados& rados,
  req_state& request, const ACLOwner& owner, std::string_view document,
  RGWAccessControlPolicy& policy, optional_yield y);

} // namespace rgw::salad::integration
