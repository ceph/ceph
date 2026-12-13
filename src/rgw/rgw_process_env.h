// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <memory>
#include <optional>
#include <functional>

#include "rgw_auth_registry.h"
#include "rgw_kms_cache.h"
#include "salad/integration/owner_buckets.h"
#include "salad/integration/request_services.h"

class ActiveRateLimiter;
class OpsLogSink;
class RGWREST;
class RGWRados;

namespace rgw {
  class SiteConfig;
}
namespace rgw::auth {
  class StrategyRegistry;
}
namespace rgw::lua {
  class Background;
}
namespace rgw::dedup {
  class Background;
}
namespace rgw::salad::operation {
  class catalog_binding_cache;
}
namespace rgw::sal {
  class ConfigStore;
  class Driver;
  class LuaManager;
}

#ifdef WITH_ARROW_FLIGHT
namespace rgw::flight {
  class FlightServer;
  class FlightStore;
}
#endif

namespace salad_op = rgw::salad::operation;

struct RGWLuaProcessEnv {
  rgw::lua::Background* background = nullptr;
  std::unique_ptr<rgw::sal::LuaManager> manager;
};

struct RGWProcessEnv {
  RGWLuaProcessEnv lua;
  rgw::sal::ConfigStore* cfgstore = nullptr;
  rgw::sal::Driver* driver = nullptr;

  std::optional<std::reference_wrapper<RGWRados>> salad_rados;
  std::shared_ptr<salad_op::catalog_binding_cache>
    salad_catalog_bindings;
  rgw::SiteConfig* site = nullptr;
  RGWREST *rest = nullptr;
  std::unique_ptr<OpsLogSink> olog;
  std::unique_ptr<rgw::auth::StrategyRegistry> auth_registry;
  ActiveRateLimiter* ratelimiting = nullptr;
  std::unique_ptr<rgw::kms::KMSCache> kms_cache;

#ifdef WITH_ARROW_FLIGHT
  // managed by rgw:flight::FlightFrontend in rgw_flight_frontend.cc
  rgw::flight::FlightServer* flight_server = nullptr;
  rgw::flight::FlightStore* flight_store = nullptr;
#endif
  rgw::salad::owner_bucket_reader owner_buckets;
  rgw::salad::owner_user_reader owner_user;
  rgw::salad::request_services native_requests;
};
