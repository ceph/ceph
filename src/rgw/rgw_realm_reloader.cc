// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_realm_reloader.h"

#include "rgw_auth_registry.h"
#include "rgw_bucket.h"
#include "rgw_log.h"
#include "rgw_lua_background.h"
#include "rgw_rest.h"
#include "driver/rados/rgw_user.h"
#include "rgw_process_env.h"
#include "rgw_sal.h"
#ifdef WITH_RADOSGW_RADOS
#include "rgw_sal_rados.h"
#endif

#include "services/svc_zone.h"

#include "common/errno.h"

#include "salad/attachment/sal/rgw_attachment.h"
#ifdef WITH_RADOSGW_RADOS
#include "salad/include/operation/catalog_binding_cache.h"
#endif

#ifdef WITH_RADOSGW_RADOS
namespace salad_op = rgw::salad::operation;
#endif
namespace salad_api = rgw::salad;

#define dout_subsys ceph_subsys_rgw

#undef dout_prefix
#define dout_prefix (*_dout << "rgw realm reloader: ")


// safe callbacks from SafeTimer are unnecessary. reload() can take a long
// time, so we don't want to hold the mutex and block handle_notify() for the
// duration
static constexpr bool USE_SAFE_TIMER_CALLBACKS = false;


RGWRealmReloader::RGWRealmReloader(RGWProcessEnv& env,
                                   const rgw::auth::ImplicitTenants& implicit_tenants,
                                   std::map<std::string, std::string>& service_map_meta,
                                   Pauser* frontends,
				   boost::asio::io_context& io_context)
  : env(env),
    implicit_tenants(implicit_tenants),
    service_map_meta(service_map_meta),
    frontends(frontends),
    io_context(io_context),
    timer(env.driver->ctx(), mutex, USE_SAFE_TIMER_CALLBACKS),
    mutex(ceph::make_mutex("RGWRealmReloader")),
    reload_scheduled(nullptr)
{
  timer.init();
}

RGWRealmReloader::~RGWRealmReloader()
{
  std::lock_guard lock{mutex};
  timer.shutdown();
}

class RGWRealmReloader::C_Reload : public Context {
  RGWRealmReloader* reloader;
 public:
  explicit C_Reload(RGWRealmReloader* reloader) : reloader(reloader) {}
  void finish(int r) override { reloader->reload(); }
};

void RGWRealmReloader::handle_notify(RGWRealmNotify type,
                                     bufferlist::const_iterator& p)
{
  if (!env.driver) {
    /* we're in the middle of reload */
    return;
  }

  CephContext *const cct = env.driver->ctx();

  std::lock_guard lock{mutex};
  if (reload_scheduled) {
    ldout(cct, 4) << "Notification on realm, reconfiguration "
        "already scheduled" << dendl;
    return;
  }

  reload_scheduled = new C_Reload(this);
  cond.notify_one(); // wake reload() if it blocked on a bad configuration

  // schedule reload() without delay
  timer.add_event_after(0, reload_scheduled);

  ldout(cct, 4) << "Notification on realm, reconfiguration scheduled" << dendl;
}

void RGWRealmReloader::reload()
{
  CephContext *const cct = env.driver->ctx();
  const DoutPrefix dp(cct, dout_subsys, "rgw realm reloader: ");
  ldpp_dout(&dp, 1) << "Pausing frontends for realm update..." << dendl;

  frontends->pause();

  ldpp_dout(&dp, 1) << "Frontends paused" << dendl;

  const auto lua_path = salad_api::lua_package_path(env.lua.manager.get());
  if (env.lua.background) {
    env.lua.background->shutdown();
  }
#ifdef WITH_RADOSGW_RADOS
  if (auto *const manager = dynamic_cast<rgw::sal::RadosLuaManager *>(env.lua.manager.get())) {
    std::ignore = manager->unwatch_reload(&dp);
  }
#endif

  env.owner_buckets = nullptr;
  env.owner_user = nullptr;
  env.native_requests = {};
  env.lua.manager.reset();
  if (env.lua.background) {
    env.lua.background->set_script_source({});
  }

#ifdef WITH_RADOSGW_RADOS
  env.salad_catalog_bindings.reset();
  env.salad_rados.reset();
#endif

  // TODO: make RGWRados responsible for rgw_log_usage lifetime
  rgw_log_usage_finalize();

  env.driver->shutdown();
  // destroy the existing driver
  DriverManager::close_storage(env.driver);
  env.driver = nullptr;

  ldpp_dout(&dp, 1) << "driver closed" << dendl;
  {
    // allow a new notify to reschedule us. it's important that we do this
    // before we start loading the new realm, or we could miss some updates
    std::lock_guard lock{mutex};
    reload_scheduled = nullptr;
  }


  rgw::salad::owner_bucket_reader owner_buckets;
  rgw::salad::owner_user_reader owner_user;
  rgw::salad::request_services native_requests;

  while (!env.driver) {
    // reload the new configuration from ConfigStore
    int r = env.site->load(&dp, null_yield, env.cfgstore);
    if (r == 0) {
      ldpp_dout(&dp, 1) << "Creating new driver" << dendl;

      // recreate and initialize a new driver
      DriverManager::Config cfg = DriverManager::get_config(false, g_ceph_context);
      cfg.owner_buckets = &owner_buckets;
      cfg.owner_user = &owner_user;
      cfg.native_requests = &native_requests;
      cfg.filter_name = "none";
      env.driver = DriverManager::get_storage(&dp, cct, cfg, io_context,
	  *env.site,
          cct->_conf->rgw_enable_gc_threads,
          cct->_conf->rgw_enable_lc_threads,
	  cct->_conf->rgw_enable_restore_threads,
          cct->_conf->rgw_enable_quota_threads,
          cct->_conf->rgw_run_sync_thread,
          cct->_conf.get_val<bool>("rgw_dynamic_resharding"),
          true,
          true, // run notification thread
          true, // run bucket logging thread
          null_yield, env.cfgstore,
          cct->_conf->rgw_cache_enabled);
    }

    rgw::sal::Driver* store_cleanup = nullptr;
    {
      std::unique_lock lock{mutex};

      // failure to recreate RGWRados is not a recoverable error, but we
      // don't want to assert or abort the entire cluster.  instead, just
      // sleep until we get another notification, and retry until we get
      // a working configuration
      if (env.driver == nullptr) {
        ldpp_dout(&dp, -1) << "Failed to reload realm after a period "
            "configuration update. Waiting for a new update." << dendl;

        // sleep until another event is scheduled
	cond.wait(lock, [this] { return reload_scheduled; });
        ldpp_dout(&dp, 1) << "Woke up with a new configuration, retrying "
            "realm reload." << dendl;
      }

      if (reload_scheduled) {
        // cancel the event; we'll handle it now
        timer.cancel_event(reload_scheduled);
        reload_scheduled = nullptr;

        // if we successfully created a driver, clean it up outside of the lock,
        // then continue to loop and recreate another
        std::swap(env.driver, store_cleanup);
      }
    }

    if (store_cleanup) {
      ldpp_dout(&dp, 4) << "Got another notification, restarting realm "
          "reload." << dendl;

      owner_buckets = nullptr;
      owner_user = nullptr;
      native_requests = {};
      DriverManager::close_storage(store_cleanup);
    }
  }

  int r = env.driver->register_to_service_map(&dp, "rgw", service_map_meta);
  if (r < 0) {
    ldpp_dout(&dp, -1) << "ERROR: failed to register to service map: " << cpp_strerror(-r) << dendl;

    /* ignore error */
  }

  ldpp_dout(&dp, 1) << "Finishing initialization of new driver" << dendl;
  // finish initializing the new driver
  ldpp_dout(&dp, 1) << " - REST subsystem init" << dendl;
  rgw_rest_init(cct, env.driver->get_zone()->get_zonegroup());
  ldpp_dout(&dp, 1) << " - usage subsystem init" << dendl;
  rgw_log_usage_init(cct, env.driver);

  /* Initialize the registry of auth strategies which will coordinate
   * the dynamic reconfiguration. */
  env.auth_registry = rgw::auth::StrategyRegistry::create(
      cct, implicit_tenants, env.driver);
  if (lua_path) {
    env.lua.manager = env.driver->get_lua_manager(*lua_path);
  }
  if (env.lua.manager) {
#ifdef WITH_RADOSGW_RADOS
    if (env.driver->get_name() == "rados") {
      static_cast<rgw::sal::RadosLuaManager*>(env.lua.manager.get())->watch_reload(&dp);
    }
#endif
    if (env.lua.background) {
      auto source = salad_api::bind_background_lua(env.lua.manager.get());
      if (source) {
        env.lua.background->set_script_source(std::move(source));
        env.lua.manager->set_lua_background(env.lua.background);
        env.lua.background->start();
      }
    }
  }

#ifdef WITH_RADOSGW_RADOS
  env.salad_rados = salad_api::native_rados_backend(*env.driver);
  env.salad_catalog_bindings = std::make_shared<
    salad_op::catalog_binding_cache>();
#endif

  env.owner_buckets = std::move(owner_buckets);
  env.owner_user = std::move(owner_user);
  if (env.lua.manager) {
    native_requests.lua = salad_api::bind_request_lua(env.lua.manager.get());
  }
  env.native_requests = std::move(native_requests);

  ldpp_dout(&dp, 1) << "Resuming frontends with new realm configuration." << dendl;

  frontends->resume(env.driver);
}
