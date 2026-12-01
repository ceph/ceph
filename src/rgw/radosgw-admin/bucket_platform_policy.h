// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>

#include "radosgw-admin/radosgw-admin.h"

class DoutPrefixProvider;
namespace rgw::sal { class Driver; }

struct rgw_admin_bucket_platform_policy_options {
  rgw_admin::OPT command = rgw_admin::OPT::NO_CMD;
  std::string tenant;
  std::string bucket_name;
  std::string bucket_id;
  std::string policy_doc;
  std::string infile;
};

int rgw_admin_bucket_platform_policy(const DoutPrefixProvider* dpp,
                                     rgw::sal::Driver* driver,
                                     const rgw_admin_bucket_platform_policy_options& opts);