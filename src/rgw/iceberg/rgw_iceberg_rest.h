// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <string_view>

#include "rgw_rest.h"

namespace rgw::iceberg {

// Returns true if the (post-vhost-transformed) URI targets /<rgw_iceberg_prefix>/v1/...
bool is_iceberg_rest_request(const req_state* s, std::string_view uri);

} // namespace rgw::iceberg

// REST manager for Apache Iceberg REST Catalog API under /<rgw_iceberg_prefix>/v1/...
class RGWRESTMgr_Iceberg : public RGWRESTMgr {
  friend class RGWRESTMgr_S3;
public:
  RGWRESTMgr_Iceberg() = default;
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
                               req_state* s,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& frontend_prefix) override;
};
