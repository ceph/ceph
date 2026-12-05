// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <vector>
#include <map>
#include <string>
#include <thread>

#include "common/async/context_pool.h"

#include "rgw_common.h"
#include "rgw_rest.h"
#include "rgw_frontend.h"
#include "rgw_period_pusher.h"
#include "rgw_realm_reloader.h"
#include "rgw_ldap.h"
#include "rgw_lua.h"
#ifdef WITH_RADOSGW_RADOS
#include "rgw_dedup.h"
#endif
#ifdef WITH_RADOSGW_LANCEDB
#include "rgw_s3vector_background.h"
#endif
#include "rgw_dmclock_scheduler_ctx.h"
#include "rgw_ratelimit.h"


class RGWPauser : public RGWRealmReloader::Pauser {
  std::vector<Pauser*> pausers;

public:
  ~RGWPauser() override = default;

  void add_pauser(Pauser* pauser) {
    pausers.push_back(pauser);
  }

  void pause() override {
    std::for_each(pausers.begin(), pausers.end(), [](Pauser* p){p->pause();});
  }
  void resume(rgw::sal::Driver* driver) override {
    std::for_each(pausers.begin(), pausers.end(), [driver](Pauser* p){p->resume(driver);});
  }

};

#ifdef WITH_RADOSGW_LANCEDB
class S3VectorPauser : public RGWRealmReloader::Pauser {
  const DoutPrefixProvider* dpp;
public:
  S3VectorPauser(const DoutPrefixProvider* dpp) : dpp(dpp) {}
  void pause() override {
    rgw::s3vector::pause();
  }
  void resume(rgw::sal::Driver* driver) override {
    rgw::s3vector::resume(dpp, driver);
  }
};
#endif

namespace rgw {

namespace lua { class Background; }
#ifdef WITH_RADOSGW_RADOS
namespace dedup{ class Background; }
#endif
namespace sal { class ConfigStore; }

// Distinguishes how the RGW instance was constructed
enum class InstanceType {
  Daemon,   // Standalone daemon process (e.g., radosgw)
  Library   // Library instance (e.g., librgw for NFS/SMB)
};

// Identifies the protocol/frontend being served
enum class ProtocolType {
  HTTP_S3,  // HTTP/S3 frontend (beast/civetweb) - daemon only
  NFS,      // NFS protocol - library only
  SMB       // SMB protocol - library only
};

class RGWLib;
class AppMain {
  /* several components should be initalized only if librgw is
    * also serving HTTP */
  bool have_http_frontend{false};
  InstanceType instance_type{InstanceType::Daemon};
  ProtocolType protocol_type{ProtocolType::HTTP_S3};

  std::vector<RGWFrontend*> fes;
  std::vector<RGWFrontendConfig*> fe_configs;
  std::multimap<string, RGWFrontendConfig*> fe_map;
  std::unique_ptr<rgw::LDAPHelper> ldh;
  RGWREST rest;
  std::unique_ptr<rgw::lua::Background> lua_background;
#ifdef WITH_RADOSGW_LANCEDB
  std::unique_ptr<S3VectorPauser> s3vector_pauser;
#endif
#ifdef WITH_RADOSGW_RADOS
  std::unique_ptr<rgw::dedup::Background> dedup_background;
#endif
  std::unique_ptr<rgw::auth::ImplicitTenants> implicit_tenant_context;
  std::unique_ptr<rgw::dmclock::SchedulerCtx> sched_ctx;
  std::unique_ptr<ActiveRateLimiter> ratelimiter;
  std::map<std::string, std::string> service_map_meta;
  // wow, realm reloader has a lot of parts
  std::unique_ptr<RGWRealmReloader> reloader;
#ifdef WITH_RADOSGW_RADOS
  std::unique_ptr<RGWPeriodPusher> pusher;
#endif
  std::unique_ptr<RGWFrontendPauser> fe_pauser;
  std::unique_ptr<RGWRealmWatcher> realm_watcher;
  std::unique_ptr<RGWPauser> rgw_pauser;
  std::unique_ptr<sal::ConfigStore> cfgstore;
  SiteConfig site;
  // the realm's current period that the site configuration was loaded with,
  // recorded by init_storage() for reload_if_period_changed(). the site
  // configuration itself can't be read for that once the realm watch exists,
  // because a reload rewrites it
  struct LoadedPeriod {
    bool has_realm = false;
    std::string realm_id;
    std::string zone_id;
    bool has_period = false;
    std::string period_id;
    epoch_t period_epoch = 0;
  } loaded_period;
  static bool realm_period_changed(const DoutPrefixProvider* dpp,
                                   sal::ConfigStore* cfgstore,
                                   const LoadedPeriod& loaded,
                                   RGWPeriod& stored_period);
  const DoutPrefixProvider* dpp;
  RGWProcessEnv env;
  class AdminSocketHook* heap_profiler_hook{nullptr};
  void unregister_heap_profiler_hook(); // idempotent; used by shutdown() and ~AppMain()
  std::jthread heap_releaser;

  class IOContextPoolHolder {
  private:
    std::optional<ceph::async::io_context_pool> pool_;
    const DoutPrefixProvider* dpp_;

  public:
    explicit IOContextPoolHolder(const DoutPrefixProvider* dpp) : dpp_(dpp) {};
    IOContextPoolHolder(const IOContextPoolHolder&) = delete;
    IOContextPoolHolder& operator=(const IOContextPoolHolder&) = delete;

    ceph::async::io_context_pool& get();
    ceph::async::io_context_pool& operator*() { return get(); }
    ceph::async::io_context_pool* operator->() { return std::addressof(get()); }
  };

  IOContextPoolHolder context_pool;

public:
  // Helper methods for instance and protocol handling
  bool is_library_instance() const;
  bool is_http_protocol() const;
  std::string get_config_prefix() const;
  std::string get_frontend_name() const;

  AppMain(const DoutPrefixProvider* dpp);
  ~AppMain();

  void shutdown(std::function<void(void)> finalize_async_signals
	       = []() { /* nada */});

  sal::ConfigStore* get_config_store() const {
    return cfgstore.get();
  }
  rgw::sal::Driver* get_driver() {
    return env.driver;
  }

  rgw::LDAPHelper* get_ldh() {
    return ldh.get();
  }

  void init_frontends1(InstanceType inst_type = InstanceType::Daemon,
                       ProtocolType proto_type = ProtocolType::HTTP_S3);
  void init_numa();
  int init_storage();
  void init_perfcounters();
  // defined in rgw_heap_profiler.cc, which only the radosgw executable
  // builds: librgw must not call these, or it would need libtcmalloc
  void init_heap_profiler();
  void init_heap_release();
  void init_http_clients();
  void cond_init_apis();
  void init_ldap();
  void init_opslog();
  int init_frontends2(RGWLib* rgwlib = nullptr);
  void reload_if_period_changed();
  void init_tracepoints();
  void init_lua();
  void init_kms_cache();
#ifdef WITH_RADOSGW_LANCEDB
  void init_s3vector();
#endif
#ifdef WITH_RADOSGW_RADOS
  void init_dedup();
#endif

  bool have_http() {
    return have_http_frontend;
  }

  static OpsLogFile* ops_log_file;
}; /* AppMain */
} // namespace rgw

static inline RGWRESTMgr *set_logging(RGWRESTMgr* mgr)
{
  mgr->set_logging(true);
  return mgr;
}

#ifdef WITH_RADOSGW_RADOS
static inline RGWRESTMgr *rest_filter(rgw::sal::Driver* driver, int dialect, RGWRESTMgr* orig)
{
  RGWSyncModuleInstanceRef sync_module = driver->get_sync_module();
  if (sync_module) {
    return sync_module->get_rest_filter(dialect, orig);
  } else {
    return orig;
  }
}
#else
// sync modules (and their REST filters) are a RADOS-only feature; the
// complete RGWSyncModuleInstance type lives in the rados driver, so avoid
// referring to it in no-RADOS builds
static inline RGWRESTMgr *rest_filter(rgw::sal::Driver*, int, RGWRESTMgr* orig)
{
  return orig;
}
#endif

