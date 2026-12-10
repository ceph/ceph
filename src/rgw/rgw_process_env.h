// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <memory>

#include "rgw_auth_registry.h"
#include "rgw_cors.h"
#include "rgw_kms_cache.h"

class ActiveRateLimiter;
class OpsLogSink;
class RGWREST;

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

struct RGWLuaProcessEnv {
  rgw::lua::Background* background = nullptr;
  std::unique_ptr<rgw::sal::LuaManager> manager;
};

struct RGWProcessEnv {
  RGWLuaProcessEnv lua;
  rgw::sal::ConfigStore* cfgstore = nullptr;
  rgw::sal::Driver* driver = nullptr;
  rgw::SiteConfig* site = nullptr;
  RGWREST *rest = nullptr;
  std::unique_ptr<OpsLogSink> olog;
  std::unique_ptr<rgw::auth::StrategyRegistry> auth_registry;
  ActiveRateLimiter* ratelimiting = nullptr;
  std::unique_ptr<rgw::kms::KMSCache> kms_cache;
  // global (zone-wide) CORS rule derived from the rgw_gcors_* options
  std::unique_ptr<RGWGlobalCORS> global_cors;

#ifdef WITH_ARROW_FLIGHT
  // managed by rgw:flight::FlightFrontend in rgw_flight_frontend.cc
  rgw::flight::FlightServer* flight_server = nullptr;
  rgw::flight::FlightStore* flight_store = nullptr;
#endif
};

