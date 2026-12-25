// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd.h"

#include <sys/utsname.h>

#include <algorithm>
#include <cmath>
#include <iterator>
#include <random>
#include <ranges>

#include <boost/iterator/counting_iterator.hpp>
#include <boost/range/join.hpp>
#include <fmt/format.h>
#include <fmt/os.h>
#include <fmt/ostream.h>
#include <fmt/ranges.h>
#include <seastar/util/defer.hh>
#include <seastar/core/timer.hh>
#include <seastar/coroutine/parallel_for_each.hh>

#include "common/pick_address.h"
#include "crimson/common/failsafe_full_ratio.h"
#include "include/util.h"
#include "include/utime_fmt.h"
#include "include/uuid_fmt.h"

#include "messages/MCommand.h"
#include "messages/MMonGetPurgedSnaps.h"
#include "messages/MMonGetPurgedSnapsReply.h"
#include "messages/MOSDBeacon.h"
#include "messages/MOSDBoot.h"
#include "messages/MOSDFull.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDMarkMeDown.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDPeeringOp.h"
#include "messages/MOSDPGCreate2.h"
#include "messages/MOSDPGRemove.h"
#include "messages/MOSDPGUpdateLogMissing.h"
#include "messages/MOSDPGUpdateLogMissingReply.h"
#include "messages/MOSDRepOpReply.h"
#include "messages/MOSDScrub2.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "messages/MOSDPGPCT.h"
#include "messages/MPGStats.h"

#include "os/Transaction.h"
#include "osd/ClassHandler.h"
#include "osd/OSDCap.h"
#include "osd/PGPeeringEvent.h"
#include "osd/PeeringState.h"

#include "crimson/admin/osd_admin.h"
#include "crimson/admin/pg_commands.h"
#include "crimson/common/buffer_io.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/mon/MonClient.h"
#include "crimson/net/Connection.h"
#include "crimson/net/Messenger.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"
#include "crimson/osd/heartbeat.h"
#include "crimson/osd/osd_connection_priv.h"
#include "crimson/osd/osd_meta.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/watch.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/pg_meta.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/osd_operations/ecrep_request.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/osd_operations/pgpct_request.h"
#include "crimson/osd/osd_operations/pg_advance_map.h"
#include "crimson/osd/osd_operations/recovery_subrequest.h"
#include "crimson/osd/osd_operations/replicated_request.h"
#include "crimson/osd/osd_operations/replicated_request_reply.h"
#include "crimson/osd/osd_operations/scrub_events.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/crush/CrushLocation.h"

SET_SUBSYS(osd);

namespace {
  static constexpr int TICK_INTERVAL = 1;
  static constexpr int TRIM_QLENGTHS_UPDATE_PERIOD = 5;
}

using std::make_unique;
using std::map;
using std::pair;
using std::string;
using std::unique_ptr;
using std::vector;

using crimson::common::local_conf;
using crimson::os::FuturizedStore;
namespace purged_snaps = ceph::osd::purged_snaps;

using namespace std::string_literals;

namespace crimson::osd {

OSD::OSD(int id, uint32_t nonce,
	 seastar::abort_source& abort_source,
         crimson::os::FuturizedStore& store,
         crimson::net::MessengerRef cluster_msgr,
         crimson::net::MessengerRef public_msgr,
         crimson::net::MessengerRef hb_front_msgr,
         crimson::net::MessengerRef hb_back_msgr)
  : whoami{id},
    nonce{nonce},
    abort_source{abort_source},
    // do this in background
    beacon_timer{[this] { (void)send_beacon(); }},
    cluster_msgr{cluster_msgr},
    public_msgr{public_msgr},
    hb_front_msgr{hb_front_msgr},
    hb_back_msgr{hb_back_msgr},
    monc{new crimson::mon::Client{*public_msgr, *this}},
    mgrc{new crimson::mgr::Client{
      *public_msgr,
      *this,
      // one lambda to perf-query them all
      [this](const ConfigPayload &config_payload) {
	return set_perf_queries(config_payload);
      },
      // one lambda to help _send_report() report them all
      [this] {
	return get_perf_reports();
      },
      // one lambda to log-warn if pg stats report is stuck
      [this](uint32_t skips) {
	clog->warn() << fmt::format(
	  "pg stats report stuck for ~{}s, store may be overloaded",
	  skips * 5);
      }
    }},
    store{store},
    pg_shard_manager{osd_singleton_state,
                     shard_services,
                     pg_to_shard_mappings},
    // do this in background -- continuation rearms timer when complete
    tick_timer{[this] {
      std::ignore = update_heartbeat_peers(
      ).then([this] {
	update_stats();
	check_debug_levels();
        maybe_get_purged_snaps();
        maybe_scrub_purged_snaps();
        mgrc->update_daemon_health(get_health_metrics());
	if (++trim_queue_length_countdown >= TRIM_QLENGTHS_UPDATE_PERIOD) {
	  trim_queue_length_countdown = 0;
	  std::ignore = pg_shard_manager.calc_snap_trim_queue_total(
	  ).then([this](uint64_t total) {
	    LOG_PREFIX(OSD::tick);
	    snap_trim_queue_total = total;
	    DEBUG("snap_trim_queue_total: {}", total);
	  });
	}
	tick_timer.arm(
	  std::chrono::seconds(TICK_INTERVAL));
      });
    }},
    asok{seastar::make_lw_shared<crimson::admin::AdminSocket>()},
    log_client(cluster_msgr.get(), LogClient::NO_FLAGS),
    clog(log_client.create_channel())
{
  LOG_PREFIX(OSD::OSD);
  DEBUG("");
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);

  // Register as config observer to handle config changes
  crimson::common::local_conf().add_observer(this);

  for (auto msgr : {std::ref(cluster_msgr), std::ref(public_msgr),
                    std::ref(hb_front_msgr), std::ref(hb_back_msgr)}) {
    msgr.get()->set_auth_server(monc.get());
    msgr.get()->set_auth_client(monc.get());
  }

  if (local_conf()->osd_open_classes_on_start) {
    const int r = ClassHandler::get_instance().open_all_classes();
    if (r) {
      WARN("warning: got an error loading one or more classes: {}",
	   cpp_strerror(r));
    }
  }
  INFO("nonce is {}", nonce);
  monc->set_log_client(&log_client);
  clog->set_log_to_monitors(true);
}

OSD::~OSD()
{
  // Balances the add_observer() in the constructor: the config proxy keeps a
  // raw pointer to the observer, so leaving it registered lets a later config
  // change dereference a destroyed OSD.
  crimson::common::local_conf().remove_observer(this);
}

namespace {
// Initial features in new superblock.
// Features here are also automatically upgraded
CompatSet get_osd_initial_compat_set()
{
  CompatSet::FeatureSet ceph_osd_feature_compat;
  CompatSet::FeatureSet ceph_osd_feature_ro_compat;
  CompatSet::FeatureSet ceph_osd_feature_incompat;
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_BASE);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_PGINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_OLOC);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_LEC);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_CATEGORIES);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_HOBJECTPOOL);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_BIGINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_LEVELDBINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_LEVELDBLOG);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_SNAPMAPPER);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_HINTS);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_PGMETA);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_MISSING);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_FASTINFO);
  ceph_osd_feature_incompat.insert(CEPH_OSD_FEATURE_INCOMPAT_RECOVERY_DELETES);
  return CompatSet(ceph_osd_feature_compat,
                   ceph_osd_feature_ro_compat,
                   ceph_osd_feature_incompat);
}
}

seastar::future<> OSD::open_meta_coll()
{
  LOG_PREFIX(OSD::open_meta_coll);
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  DEBUG("opening metadata collection");   
  return store.get_sharded_store().open_collection(
    coll_t::meta()
  ).then([this, FNAME](auto ch) {
    DEBUG("registering metadata collection");    
    pg_shard_manager.init_meta_coll(ch, store.get_backend_store(META_STORE_INDEX));
    return seastar::now();
  });
}

seastar::future<> OSD::set_perf_queries(const ConfigPayload &config_payload) {
  LOG_PREFIX(OSD::set_perf_queries);
  const OSDConfigPayload &osd_config_payload =
    std::get<OSDConfigPayload>(config_payload);
  const std::map<OSDPerfMetricQuery, OSDPerfMetricLimits> &queries =
    osd_config_payload.config;
  DEBUG("setting {} queries", queries.size());

  std::list<OSDPerfMetricQuery> supported_queries;
  for (auto &it : queries) {
    auto &query = it.first;
    if (!query.key_descriptor.empty()) {
      supported_queries.push_back(query);
    }
  }
  if (supported_queries.size() < queries.size()) {
    DEBUG("{} unsupported queries", queries.size() - supported_queries.size());
  }

  return shard_services.invoke_on_all(
    [supported_queries, queries](auto &local_service) {
    auto &pgs = local_service.local_state.pg_map.get_pgs();
    local_service.local_state.m_perf_queries = supported_queries;
    local_service.local_state.m_perf_limits = queries;
    for (auto &[id, pg] : pgs) {
      pg->set_dynamic_perf_stats_queries(supported_queries);
    }
  });
}

seastar::future<MetricPayload> OSD::get_perf_reports() {
  LOG_PREFIX(OSD::get_perf_reports);
  OSDMetricPayload payload;
  std::map<OSDPerfMetricQuery, OSDPerfMetricReport> &reports = payload.report;

  auto dps = co_await shard_services.map_reduce0(
    [FNAME](auto &local_service) {
      auto &pgs = local_service.local_state.pg_map.get_pgs();
      auto &m_perf_queries = local_service.local_state.m_perf_queries;
      DynamicPerfStats dps;
      for (auto &[id, pg] : pgs) {
	// m_perf_queries can be modified only in set_perf_queries by mgr client
	// request, and it is protected by by mgr client's lock, which is held
	// when set_perf_queries/get_perf_reports are called, so we may not hold
	// m_perf_queries_lock here.
	DynamicPerfStats pg_dps(m_perf_queries);
	pg->get_dynamic_perf_stats(&pg_dps);
	dps.merge(pg_dps);
	DEBUG("reporting for pg {}", pg->get_pgid());
      }
      return dps;
    },
    DynamicPerfStats(shard_services.local().local_state.m_perf_queries),
    [](auto left, auto right) {
      left.merge(right);
      return left;
    });

  dps.add_to_reports(shard_services.local().local_state.m_perf_limits, &reports);
  DEBUG("reports for {} queries", reports.size());

  co_return payload;
}

seastar::future<OSDMeta> OSD::open_or_create_meta_coll(FuturizedStore &store)
{
  LOG_PREFIX(OSD::open_or_create_meta_coll); 
  DEBUG("");
  return store.get_sharded_store().open_collection(coll_t::meta()).then([&store, FNAME](auto ch) {
    if (!ch) {
      DEBUG("creating new metadata collection");
      return store.get_sharded_store().create_new_collection(
	coll_t::meta()
      ).then([&store](auto ch) {
	return OSDMeta(ch, store.get_backend_store(META_STORE_INDEX));
      });
    } else {
      DEBUG("meta collection already exists");
      return seastar::make_ready_future<OSDMeta>(ch, store.get_backend_store(META_STORE_INDEX));
    }
  });
}

namespace {

/// Fail a --mkfs step with a plain error exit rather than an abort.
///
/// mkfs is a one-shot tool invocation, and its failures are overwhelmingly
/// environmental: no space for the backing device files, wrong permissions
/// on osd_data, a path that is not there. Aborting turns every one of those
/// into a SIGABRT plus a core dump, which buries the single line that says
/// what actually went wrong. Throwing instead lets main() report the error
/// and exit non-zero.
auto mkfs_step_failed(std::string what)
{
  return crimson::stateful_ec::handle(
    [what = std::move(what)](const std::error_code &ec) {
      LOG_PREFIX(OSD::mkfs);
      auto osd_data = local_conf().get_val<std::string>("osd_data");
      ERROR("{} in {}: {}", what, osd_data, ec.message());
      return seastar::make_exception_future<>(
        std::system_error(ec, fmt::format("{} in {}", what, osd_data)));
    });
}

}

seastar::future<> OSD::mkfs(
  FuturizedStore &store,
  unsigned whoami,
  uuid_d osd_uuid,
  uuid_d cluster_fsid,
  std::string osdspec_affinity)
{
  LOG_PREFIX(OSD::mkfs);
  DEBUG("starting store mkfs");
  co_await store.start();

  // Every exit past start() must go through stop(): destroying a started
  // seastar::sharded<> asserts, which would turn the error exit back into
  // an abort.
  bool mounted = false;
  std::exception_ptr failure;
  try {
    DEBUG("calling store mkfs");
    co_await store.mkfs(osd_uuid).handle_error(
      mkfs_step_failed("error creating empty object store")
    );

    DEBUG("mounting store mkfs");
    co_await store.mount().handle_error(
      mkfs_step_failed("error mounting object store")
    );
    // set only once the whole mount succeeded, and cleared before umount():
    // SeaStore::umount() closes every device unconditionally, and closing a
    // seastar::file that was never opened (or was already closed) dereferences
    // a null impl. stop() alone is safe after a partial mount or umount; the
    // destructors close whatever is still open.
    mounted = true;

    {
      auto meta_coll = co_await open_or_create_meta_coll(store);

      OSDSuperblock superblock;
      superblock.cluster_fsid = cluster_fsid;
      superblock.osd_fsid = store.get_fsid();
      superblock.whoami = whoami;
      superblock.compat_features = get_osd_initial_compat_set();
      co_await _write_superblock(
        store, std::move(meta_coll), std::move(superblock));
    }

    co_await store.write_meta("ceph_fsid", cluster_fsid.to_string());

    co_await store.write_meta("magic", CEPH_OSD_ONDISK_MAGIC);

    co_await store.write_meta("whoami", std::to_string(whoami));

    co_await _write_key_meta(store);

    co_await store.write_meta("osdspec_affinity", osdspec_affinity);

    co_await store.write_meta("ready", "ready");

    INFO("created object store {} for osd.{} fsid {}\n",
         local_conf().get_val<std::string>("osd_data"),
         whoami, cluster_fsid);
    mounted = false;
    co_await store.umount();
  } catch (...) {
    failure = std::current_exception();
  }

  if (failure && mounted) {
    co_await store.umount().handle_exception([FNAME](auto ep) {
      ERROR("umount after a failed mkfs also failed: {}", ep);
    });
  }
  co_await store.stop().handle_exception([FNAME, failure](auto ep) {
    if (!failure) {
      return seastar::make_exception_future<>(ep);
    }
    // keep the original error: it is the one the operator needs to see
    ERROR("stop after a failed mkfs also failed: {}", ep);
    return seastar::make_ready_future<>();
  });
  if (failure) {
    std::rethrow_exception(failure);
  }
}

seastar::future<> OSD::_write_superblock(
  FuturizedStore &store,
  OSDMeta meta_coll,
  OSDSuperblock superblock)
{
  LOG_PREFIX(OSD::_write_superblock);
  DEBUG("try loading existing superblock");
  co_await meta_coll.load_superblock(
      ).safe_then([&superblock, FNAME](OSDSuperblock&& sb) {
	if (sb.cluster_fsid != superblock.cluster_fsid) {
	  ERROR("provided cluster fsid {} != superblock's {}",
		sb.cluster_fsid, superblock.cluster_fsid);
	  throw std::invalid_argument("mismatched fsid");
	}
	if (sb.whoami != superblock.whoami) {
	  ERROR("provided osd id {} != superblock's {}",
		sb.whoami, superblock.whoami);
	  throw std::invalid_argument("mismatched osd id");
	}
      }).handle_error(
	crimson::ct_error::enoent::handle([&store, &meta_coll, &superblock,
					   FNAME] {
	  // meta collection does not yet, create superblock
	  INFO("writing superblock cluster_fsid {} osd_fsid {}",
	       superblock.cluster_fsid,
	       superblock.osd_fsid);
	  ceph::os::Transaction t;
	  meta_coll.create(t);
	  meta_coll.store_superblock(t, superblock);
	  DEBUG("do_transaction: create meta collection and store superblock");
	  return store.get_sharded_store().do_transaction(
	    meta_coll.collection(),
	    std::move(t));
	}),
	crimson::ct_error::assert_all("_write_superblock error")
      );
}

// this `to_string` sits in the `crimson::osd` namespace, so we don't brake
// the language rule on not overloading in `std::`.
static std::string to_string(const seastar::temporary_buffer<char>& temp_buf)
{
  return {temp_buf.get(), temp_buf.size()};
}

seastar::future<> OSD::_write_key_meta(FuturizedStore &store)
{
  LOG_PREFIX(OSD::_write_key_meta);
  if (auto key = local_conf().get_val<std::string>("key"); !std::empty(key)) {
    co_await store.write_meta("osd_key", key);
  } else if (auto keyfile = local_conf().get_val<std::string>("keyfile");
             !std::empty(keyfile)) {
    try {
      const auto temp_buf = co_await read_file(keyfile);
      // it's on a truly cold path, so don't worry about memcpy.
      co_await store.write_meta("osd_key", to_string(temp_buf));
    } catch (...) {
      ERROR("_write_key_meta: failed to handle keyfile {}: {}",
	    keyfile, std::current_exception());
      ceph_abort();
    };
  }
}

namespace {
  entity_addrvec_t pick_addresses(int what) {
    LOG_PREFIX(osd.cc:pick_addresses);
    entity_addrvec_t addrs;
    crimson::common::CephContext cct;
    // we're interested solely in v2; crimson doesn't do v1
    const auto flags = what | CEPH_PICK_ADDRESS_MSGR2;
    if (int r = ::pick_addresses(&cct, flags, &addrs, -1); r < 0) {
      throw std::runtime_error("failed to pick address");
    }
    for (auto addr : addrs.v) {
      INFO("picked address {}", addr);
    }
    return addrs;
  }
  std::pair<entity_addrvec_t, bool>
  replace_unknown_addrs(entity_addrvec_t maybe_unknowns,
                        const entity_addrvec_t& knowns) {
    bool changed = false;
    auto maybe_replace = [&](entity_addr_t addr) {
      if (!addr.is_blank_ip()) {
        return addr;
      }
      for (auto& b : knowns.v) {
        if (addr.get_family() == b.get_family()) {
          auto a = b;
          a.set_nonce(addr.get_nonce());
          a.set_type(addr.get_type());
          a.set_port(addr.get_port());
          changed = true;
          return a;
        }
      }
      throw std::runtime_error("failed to replace unknown address");
    };
    entity_addrvec_t replaced;
    std::transform(maybe_unknowns.v.begin(),
                   maybe_unknowns.v.end(),
                   std::back_inserter(replaced.v),
                   maybe_replace);
    return {replaced, changed};
  }
}

seastar::future<> OSD::report_osd_stats()
{
  LOG_PREFIX(OSD::report_osd_stats);
  co_await shard_services.invoke_on_all(
    [this](auto &local_service) {
      auto stats = local_service.report_stats();
      shard_stats[seastar::this_shard_id()] = stats;
    });
  std::ostringstream oss;
  double agg_ru = 0;
  int cnt = 0;
  for (const auto &stats : shard_stats) {
    agg_ru += stats.reactor_utilization;
    ++cnt;
    oss << int(stats.reactor_utilization);
    oss << ",";
  }
  INFO("reactor_utilizations: {}({})",
       int(agg_ru/cnt), oss.str());
}

seastar::future<> OSD::start()
{
  LOG_PREFIX(OSD::start);
  INFO("smp shard count {}", seastar::this_smp_shard_count());
  if (auto cpu_cores =
        local_conf().get_val<std::string>("crimson_cpu_set");
      cpu_cores.empty()) {
    clog->info() << "for optimal performance please set crimson_cpu_set";
  }

  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  DEBUG("starting store");
  uint32_t store_shards_num = co_await store.start();
  co_await pg_to_shard_mappings.start(0, seastar::this_smp_shard_count(), store_shards_num);
  co_await osd_singleton_state.start_single(
        whoami, std::ref(*cluster_msgr), std::ref(*public_msgr),
        std::ref(*monc), std::ref(*mgrc));
  co_await osd_states.start();
  co_await shard_services.start(
        std::ref(osd_singleton_state),
        std::ref(pg_to_shard_mappings),
        store_shards_num,
        whoami,
        osd_singleton_state.local().perf,
        osd_singleton_state.local().recoverystate_perf,
        std::ref(store),
        std::ref(osd_states));
  heartbeat = std::make_unique<Heartbeat>(
    whoami, get_shard_services(),
    *monc, *hb_front_msgr, *hb_back_msgr);
  DEBUG("mounting store");
  co_await store.mount().handle_error(
      crimson::stateful_ec::assert_failure(
        "{} error mounting object store in {}",
        FNAME, local_conf().get_val<std::string>("osd_data"))
    );
  auto stats_seconds = local_conf().get_val<int64_t>("crimson_osd_stat_interval");
  if (stats_seconds > 0) {
    shard_stats.resize(seastar::this_smp_shard_count());
    stats_timer.set_callback([this] {
      gate.dispatch_in_background("stats_osd", *this, [this] {
        return report_osd_stats();
      });
      gate.dispatch_in_background("stats_store", *this, [this] {
        return store.report_stats();
      });
    });
    stats_timer.arm_periodic(std::chrono::seconds(stats_seconds));
  }

  DEBUG("open metadata collection");
  co_await open_meta_coll();

  DEBUG("loading superblock");
  superblock = co_await pg_shard_manager.get_meta_coll().load_superblock(
    ).handle_error(
      crimson::ct_error::assert_all("open_meta_coll error")
    );
  if (!superblock.cluster_osdmap_trim_lower_bound) {
    superblock.cluster_osdmap_trim_lower_bound = superblock.get_oldest_map();
  }
  co_await pg_shard_manager.set_superblock(superblock);
  auto local_map = co_await pg_shard_manager.get_local_map(superblock.current_epoch);
  osdmap = make_local_shared_foreign(OSDMapService::local_cached_map_t(local_map));
  co_await pg_shard_manager.update_map(std::move(local_map));
  co_await shard_services.invoke_on_all([this](auto &local_service) {
    local_service.local_state.osdmap_gate.got_map(osdmap->get_epoch());
  });

  bind_epoch = osdmap->get_epoch();
  DEBUG("loading PGs");
  co_await pg_shard_manager.load_pgs(store);

  uint64_t osd_required =
    CEPH_FEATURE_UID |
    CEPH_FEATURE_PGID64 |
    CEPH_FEATURE_OSDENC;
  using crimson::net::SocketPolicy;

  public_msgr->set_default_policy(SocketPolicy::stateless_server(0));
  public_msgr->set_policy(entity_name_t::TYPE_MON,
                          SocketPolicy::lossy_client(osd_required));
  public_msgr->set_policy(entity_name_t::TYPE_MGR,
                          SocketPolicy::lossy_client(osd_required));
  public_msgr->set_policy(entity_name_t::TYPE_OSD,
                          SocketPolicy::stateless_server(0));

  cluster_msgr->set_default_policy(SocketPolicy::stateless_server(0));
  cluster_msgr->set_policy(entity_name_t::TYPE_MON,
                           SocketPolicy::lossy_client(0));
  cluster_msgr->set_policy(entity_name_t::TYPE_OSD,
                           SocketPolicy::lossless_peer(osd_required));
  cluster_msgr->set_policy(entity_name_t::TYPE_CLIENT,
                           SocketPolicy::stateless_server(0));

  crimson::net::dispatchers_t dispatchers{this, monc.get(), mgrc.get()};
  co_await seastar::when_all_succeed(
    cluster_msgr->bind(pick_addresses(CEPH_PICK_ADDRESS_CLUSTER))
    .safe_then([this, dispatchers]() mutable {
      return cluster_msgr->start(dispatchers);
    }, crimson::net::Messenger::bind_ertr::assert_all_func(
      [FNAME] (const std::error_code& e) {
        ERROR("cluster messenger bind(): {}", e);
      })),
    public_msgr->bind(pick_addresses(CEPH_PICK_ADDRESS_PUBLIC))
    .safe_then([this, dispatchers]() mutable {
      return public_msgr->start(dispatchers);
    }, crimson::net::Messenger::bind_ertr::assert_all_func(
      [FNAME] (const std::error_code& e) {
        ERROR("public messenger bind(): {}", e);
      }))
  ).then_unpack([this, FNAME] {
    DEBUG("starting mon and mgr clients");
    return seastar::when_all_succeed(monc->start(),
                                     mgrc->start());
  }).then_unpack([this, FNAME] {    
    DEBUG("adding to crush");
    return _add_me_to_crush();
  });
  co_await _add_device_class();
  if (!is_rotational.has_value()) {
    WARN("no device class set, defaulting is_rotational to false");
    is_rotational = false;
  }
  co_await shard_services.invoke_on_all([this](auto &local_service) {
    local_service.local_state.initialize_scheduler(local_service.get_cct(), *is_rotational);
  });
  monc->sub_want("osd_pg_creates", last_pg_create_epoch, 0);
  monc->sub_want("mgrmap", 0, 0);
  monc->sub_want("osdmap", 0, 0);
  co_await monc->renew_subs();

  if (auto [addrs, changed] =
      replace_unknown_addrs(cluster_msgr->get_myaddrs(),
                            public_msgr->get_myaddrs()); changed) {
    DEBUG("replacing unkwnown addrs of cluster messenger");
    cluster_msgr->set_myaddrs(addrs);
  }
  co_await start_cluster_lanes(osd_required);
  co_await heartbeat->start(pick_addresses(CEPH_PICK_ADDRESS_PUBLIC),
                            pick_addresses(CEPH_PICK_ADDRESS_CLUSTER));
  // create the admin-socket server, and the objects that register
  // to handle incoming commands
  co_await start_asok_admin();
  co_await log_client.set_fsid(monc->get_fsid());
  DEBUG("starting boot");
  co_await start_boot();
}

seastar::future<> OSD::start_cluster_lanes(uint64_t osd_required)
{
  LOG_PREFIX(OSD::start_cluster_lanes);
  INFO("starting a cluster messenger on each reactor");
  co_await shard_services.invoke_on_all(
    [this, osd_required, addrs=cluster_msgr->get_myaddrs()]
    (auto &local_service) {
    return local_service.start_cluster_lane(
      nonce, addrs, osd_required, *this, monc.get(), monc.get());
  });
}

seastar::future<> OSD::start_boot()
{
  pg_shard_manager.set_preboot();
  return monc->get_version("osdmap").then([this](auto&& ret) {
    auto [newest, oldest] = ret;
    return _preboot(oldest, newest);
  });
}

seastar::future<> OSD::_preboot(version_t oldest, version_t newest)
{
  LOG_PREFIX(OSD::_preboot);
  INFO("osd.{}", whoami);
  if (osdmap->get_epoch() == 0) {
    INFO("waiting for initial osdmap");
  } else if (osdmap->is_destroyed(whoami)) {
    INFO("osdmap says I am destroyed");
    // provide a small margin so we don't livelock seeing if we
    // un-destroyed ourselves.
    if (osdmap->get_epoch() > newest - 1) {
      throw std::runtime_error("i am destroyed");
    }
  } else if (osdmap->is_noup(whoami)) {
    WARN("osdmap NOUP flag is set, waiting for it to clear");
  } else if (!osdmap->test_flag(CEPH_OSDMAP_SORTBITWISE)) {
    ERROR("osdmap SORTBITWISE OSDMap flag is NOT set; please set it");
  } else if (osdmap->require_osd_release < ceph_release_t::octopus) {
    ERROR("osdmap require_osd_release < octopus; please upgrade to octopus");
  } else if (false) {
    // TODO: update mon if current fullness state is different from osdmap
  } else if (version_t n = local_conf()->osd_map_message_max;
             osdmap->get_epoch() >= oldest - 1 &&
             osdmap->get_epoch() + n > newest) {
    return _send_boot();
  }
  // get all the latest maps
  if (osdmap->get_epoch() + 1 >= oldest) {
    return get_shard_services().osdmap_subscribe(osdmap->get_epoch() + 1, false);
  } else {
    return get_shard_services().osdmap_subscribe(oldest - 1, true);
  }
}

seastar::future<> OSD::_send_boot()
{
  LOG_PREFIX(OSD::_send_boot);
  pg_shard_manager.set_booting();

  entity_addrvec_t public_addrs = public_msgr->get_myaddrs();
  entity_addrvec_t cluster_addrs = cluster_msgr->get_myaddrs();
  entity_addrvec_t hb_back_addrs = heartbeat->get_back_addrs();
  entity_addrvec_t hb_front_addrs = heartbeat->get_front_addrs();
  if (cluster_msgr->set_addr_unknowns(public_addrs)) {
    cluster_addrs = cluster_msgr->get_myaddrs();
  }
  if (heartbeat->get_back_msgr().set_addr_unknowns(cluster_addrs)) {
    hb_back_addrs = heartbeat->get_back_addrs();
  }
  if (heartbeat->get_front_msgr().set_addr_unknowns(public_addrs)) {
    hb_front_addrs = heartbeat->get_front_addrs();
  }
  INFO("hb_back_msgr: {}", hb_back_addrs);
  INFO("hb_front_msgr: {}", hb_front_addrs);
  INFO("cluster_msgr: {}", cluster_addrs);

  auto m = crimson::make_message<MOSDBoot>(superblock,
                                  osdmap->get_epoch(),
                                  boot_epoch,
                                  hb_back_addrs,
                                  hb_front_addrs,
                                  cluster_addrs,
                                  CEPH_FEATURES_ALL);
  collect_sys_info(&m->metadata, NULL);

  // See OSDMonitor::preprocess_boot, prevents boot without allow_crimson
  // OSDMap flag
  m->metadata["osd_type"] = "crimson";

  auto [ret, type] = co_await store.read_meta("type");
  if (ret == 0) {
    m->metadata["osd_objectstore"] = type;
  }
  // devices, device_ids and device_paths, which "ceph device ls" and the
  // devicehealth module need
  auto device_metadata = co_await store.get_device_metadata();
  m->metadata.insert(device_metadata.begin(), device_metadata.end());
  auto data_backend = co_await store.get_data_backend_type_name();
  if (!data_backend.empty()) {
    m->metadata["seastore_data_backend"] = data_backend;
  }
  auto cache_backend = co_await store.get_cache_backend_type_name();
  if (!cache_backend.empty()) {
    m->metadata["seastore_cache_backend"] = cache_backend;
  }
  co_await monc->send_message(std::move(m));
}

seastar::future<> OSD::_add_device_class()
{
  LOG_PREFIX(OSD::_add_device_class);
  if (!local_conf().get_val<bool>("osd_class_update_on_start")) {
    co_return;
  }

  std::string device_class = co_await store.get_default_device_class();
  if (device_class.empty()) {
    WARN("Device class is empty; skipping crush update.");
    co_return;
  }

  INFO("device_class is {} ", device_class);
  std::string lowered = device_class;
  std::transform(lowered.begin(), lowered.end(), lowered.begin(), ::tolower);
  is_rotational = !(lowered == "ssd" || lowered == "random_block_ssd");

  std::string cmd = fmt::format(
    R"({{"prefix": "osd crush set-device-class", "class": "{}", "ids": ["{}"]}})",
    device_class, stringify(whoami)
  );

  auto [code, message, out] = co_await monc->run_command(std::move(cmd), {});
  if (code) {
    // to be caught by crimson/osd/main.cc
    WARN("fail to set device_class : {} ({})", message, code);
    throw std::runtime_error("fail to set device_class");
  } else {
    INFO("device_class was set: {}", message);
  }
}

seastar::future<> OSD::_add_me_to_crush()
{
  LOG_PREFIX(OSD::_add_me_to_crush);
  if (!local_conf().get_val<bool>("osd_crush_update_on_start")) {
    co_return;
  }
  double weight = 0;
  if (auto w = local_conf().get_val<double>("osd_crush_initial_weight");
      w >= 0) {
    weight = w;
  } else {
    auto st = co_await store.stat();
    auto total = st.total;
    weight = std::max(.00001,
                      double(total) / double(1ull << 40)); // TB
  }
  crimson::crush::CrushLocation loc;
  co_await loc.init_on_startup();
  INFO("crush location is {}", loc);
  string cmd = fmt::format(R"({{
          "prefix": "osd crush create-or-move",
          "id": {},
          "weight": {:.4f},
          "args": [{}]
        }})", whoami, weight, loc);
  [[maybe_unused]] auto [code, message, out] = co_await monc->run_command(std::move(cmd), {});
  if (code) {
    WARN("fail to add to crush: {} ({})", message, code);
    throw std::runtime_error("fail to add to crush");
  }
  INFO("added to crush: {}", message);
}

seastar::future<> OSD::handle_command(
  crimson::net::ConnectionRef conn,
  Ref<MCommand> m)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  return asok->handle_command(conn, std::move(m));
}

/*
  The OSD's Admin Socket object created here has two servers (i.e. - blocks of commands
  to handle) registered to it:
  - OSD's specific commands are handled by the OSD object;
  - there are some common commands registered to be directly handled by the AdminSocket object
    itself.
*/
seastar::future<> OSD::start_asok_admin()
{
  auto asok_path = local_conf().get_val<std::string>("admin_socket");
  using namespace crimson::admin;
  return asok->start(asok_path).then([this] {
    asok->register_admin_commands();
    asok->register_command(make_asok_hook<OsdStatusHook>(std::as_const(*this)));
    asok->register_command(make_asok_hook<SendBeaconHook>(*this));
    asok->register_command(make_asok_hook<ScrubPurgedSnapsHook>(*this));
    asok->register_command(make_asok_hook<ResetPurgedSnapsLastHook>(*this));
    asok->register_command(make_asok_hook<RunOSDBenchHook>(*this));
    asok->register_command(make_asok_hook<FlushPgStatsHook>(*this));
    asok->register_command(make_asok_hook<GetLatestOSDMapHook>(*this));
    asok->register_command(
      make_asok_hook<DumpPGStateHistory>(std::as_const(pg_shard_manager)));
    asok->register_command(make_asok_hook<DumpMetricsHook>());
    asok->register_command(make_asok_hook<DumpPerfCountersHook>());
    asok->register_command(make_asok_hook<DumpScrubsHook>(get_shard_services()));
    asok->register_command(make_asok_hook<DumpScrubReservationsHook>(get_shard_services()));
    asok->register_command(make_asok_hook<AssertAlwaysHook>());
    asok->register_command(make_asok_hook<InjectDataErrorHook>(get_shard_services()));
    asok->register_command(make_asok_hook<InjectMDataErrorHook>(get_shard_services()));
    asok->register_command(make_asok_hook<SetOmapValHook>(get_shard_services()));
    asok->register_command(make_asok_hook<RmOmapKeyHook>(get_shard_services()));
    asok->register_command(make_asok_hook<SetOmapHeaderHook>(get_shard_services()));
    asok->register_command(make_asok_hook<TruncObjHook>(get_shard_services()));
    asok->register_command(make_asok_hook<WriteObjHook>(get_shard_services()));
    asok->register_command(make_asok_hook<RemoveObjHook>(get_shard_services()));
    // PG commands
    asok->register_command(make_asok_hook<pg::PGOldFormCommand>(*this));
    asok->register_command(make_asok_hook<pg::QueryCommand>(*this));
    asok->register_command(make_asok_hook<pg::LogCommand>(*this));
    asok->register_command(make_asok_hook<pg::ListUnfoundCommand>(*this));
    asok->register_command(make_asok_hook<pg::MarkUnfoundLostCommand>(*this));
    asok->register_command(make_asok_hook<pg::ScrubCommand<true>>(*this,
                                                                  std::string_view{"deep_scrub"}));
    asok->register_command(make_asok_hook<pg::ScrubCommand<true>>(*this,
                                                                  std::string_view{"deep-scrub"}));
    asok->register_command(make_asok_hook<pg::ScrubCommand<false>>(*this,
                                                                   std::string_view{"scrub"}));
    asok->register_command(make_asok_hook<pg::ScheduleScrubCommand<false>>(*this,
                                                                           std::string_view{"schedule-scrub"}));
    asok->register_command(make_asok_hook<pg::ScheduleScrubCommand<true>>(*this,
                                                                          std::string_view{"schedule-deep-scrub"}));
    asok->register_command(make_asok_hook<pg::ScrubMetricsCommand>(*this));
    asok->register_command(make_asok_hook<pg::ScrubDebugCommand>(*this));
    // ops commands
    asok->register_command(
      make_asok_hook<DumpInFlightOpsHook>(
	std::as_const(pg_shard_manager)));
    asok->register_command(
      make_asok_hook<DumpHistoricOpsHook>(
	std::as_const(get_shard_services().get_registry())));
    asok->register_command(
      make_asok_hook<DumpSlowestHistoricOpsHook>(
	std::as_const(get_shard_services().get_registry())));
    asok->register_command(
      make_asok_hook<DumpRecoveryReservationsHook>(get_shard_services()));
    asok->register_command(
      make_asok_hook<DumpReactorBackendHook>());
    asok->register_command(
      make_asok_hook<StoreShardNumsHook>(get_shard_services()));
  });
}

seastar::future<> OSD::stop()
{
  LOG_PREFIX(OSD::stop);
  INFO();
  beacon_timer.cancel();
  tick_timer.cancel();
  // see also OSD::shutdown()
  co_await prepare_to_stop();
  co_await pg_shard_manager.set_stopping();

  try {
    DEBUG("prepared to stop");
    public_msgr->stop();
    cluster_msgr->stop();
    co_await shard_services.invoke_on_all([](auto &local_service) {
      local_service.stop_cluster_lane();
    });
    auto gate_close_fut = gate.close_all();
    co_await asok->stop();
    co_await heartbeat->stop();
    co_await pg_shard_manager.stop_registries();
    // The purged snaps scrub scans the PGs and reads from the store: it
    // must be done before the PGs are stopped and the store is unmounted.
    // It is not a registered operation (those were stopped above). And
    // 'gate', through which the scrub is dispatched, is only waited for
    // after the PGs are stopped. Hence a gate of its own.
    co_await purged_snaps_scrub_gate.close();
    // No store write may still be in flight when the store is unmounted.
    // Stop the PGs, then wait for the work dispatched through the OSD gate
    // (e.g. the commit of the osdmap transaction in _handle_osd_map(), still
    // running when the map marking us down acked the stop) before umount.
    // As the classic OSD::shutdown(), which waits for the PGs' commits.
    co_await pg_shard_manager.stop_pgs();
    co_await std::move(gate_close_fut);
    co_await store.umount();
    co_await store.stop();
    co_await monc->stop();
    co_await mgrc->stop();
    co_await shard_services.invoke_on_all([](auto &local_service) {
      return local_service.shutdown_cluster_lane();
    });
    co_await shard_services.stop();
    co_await osd_states.stop();
    co_await osd_singleton_state.stop();
    co_await pg_to_shard_mappings.stop();
    co_await when_all_succeed(
      public_msgr->shutdown(),
      cluster_msgr->shutdown()).discard_result();
  } catch (...) {
    ERROR("error while stopping osd: {}", std::current_exception());
  };
}

void OSD::dump_status(Formatter* f) const
{
  f->dump_stream("cluster_fsid") << superblock.cluster_fsid;
  f->dump_stream("osd_fsid") << superblock.osd_fsid;
  f->dump_unsigned("whoami", superblock.whoami);
  f->dump_string("state", pg_shard_manager.get_osd_state_string());
  f->dump_stream("maps") << superblock.get_maps();
  f->dump_stream("oldest_map") << superblock.get_oldest_map();
  f->dump_stream("newest_map") << superblock.get_newest_map();
  f->dump_unsigned("cluster_osdmap_trim_lower_bound",
                   superblock.cluster_osdmap_trim_lower_bound);
  f->dump_unsigned("num_pgs", pg_shard_manager.get_num_pgs());
}

void OSD::print(std::ostream& out) const
{
  out << "{osd." << superblock.whoami << " "
      << superblock.osd_fsid << " maps " << superblock.get_maps()
      << " tlb:" << superblock.cluster_osdmap_trim_lower_bound
      << " pgs:" << pg_shard_manager.get_num_pgs()
      << "}";
}

namespace {
// The message types OSD::do_ms_dispatch() handles. ms_dispatch() returns
// std::nullopt for the others, so that the next dispatchers in the chain
// (the monitor and mgr clients) get them.
bool is_osd_message_type(int type)
{
  switch (type) {
  case CEPH_MSG_OSD_MAP:
  case MSG_MON_GET_PURGED_SNAPS_REPLY:
  case CEPH_MSG_OSD_OP:
  case CEPH_MSG_PING:
  case MSG_OSD_PG_CREATE2:
  case MSG_COMMAND:
  case MSG_OSD_MARK_ME_DOWN:
  case MSG_OSD_PG_PULL:
  case MSG_OSD_PG_PUSH:
  case MSG_OSD_PG_PUSH_REPLY:
  case MSG_OSD_PG_RECOVERY_DELETE:
  case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
  case MSG_OSD_PG_SCAN:
  case MSG_OSD_PG_BACKFILL:
  case MSG_OSD_PG_BACKFILL_REMOVE:
  case MSG_OSD_PG_LEASE:
  case MSG_OSD_PG_LEASE_ACK:
  case MSG_OSD_PG_NOTIFY2:
  case MSG_OSD_PG_INFO2:
  case MSG_OSD_PG_QUERY2:
  case MSG_OSD_BACKFILL_RESERVE:
  case MSG_OSD_RECOVERY_RESERVE:
  case MSG_OSD_POOLMIGRATION_RESERVE:
  case MSG_OSD_PG_LOG:
  case MSG_OSD_PG_REMOVE:
  case MSG_OSD_REPOP:
  case MSG_OSD_REPOPREPLY:
  case MSG_OSD_SCRUB2:
  case MSG_OSD_REP_SCRUB:
  case MSG_OSD_REP_SCRUBMAP:
  case MSG_OSD_SCRUB_RESERVE:
  case MSG_OSD_PG_UPDATE_LOG_MISSING:
  case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
  case MSG_OSD_PG_PCT:
  case MSG_OSD_EC_WRITE:
  case MSG_OSD_EC_WRITE_REPLY:
  case MSG_OSD_EC_READ:
  case MSG_OSD_EC_READ_REPLY:
    return true;
  default:
    return false;
  }
}
} // anonymous namespace

namespace {
using dispatch_ordering_t = OSDConnectionPriv::dispatch_ordering_t;

// Waits until seq is the next message of its connection to run, and
// takes its turn. Runs on the connection's home core. Only for a message
// that does not run: a co_await on this future can yield after the turn
// is taken, so the connection's next message could run first.
seastar::future<> wait_for_turn(
  const crimson::net::Connection &conn,
  dispatch_ordering_t &ordering,
  dispatch_ordering_t::seq_t seq)
{
  LOG_PREFIX(OSD::wait_for_turn);
  while (!ordering.proceed_or_wait(seq)) {
    DEBUG("{} message {} waits for {}", conn, seq, ordering.get_in_seq());
    co_await ordering.wait(seq);
  }
}

// Takes seq's turn on the connection's home core without running its
// message, so that the connection's later messages do not wait for it
// for ever. For a message that could not be run there.
seastar::future<> skip_on_home_core(
  core_id_t home_core,
  dispatch_ordering_t::seq_t seq,
  crimson::net::ConnectionRef conn)
{
  LOG_PREFIX(OSD::skip_on_home_core);
  // conn, held until the end, keeps the connection and its
  // OSDConnectionPriv alive
  const crimson::net::Connection &c = *conn;
  auto &ordering = get_osd_priv(&*conn).dispatch_ordering;
  std::exception_ptr eptr;
  try {
    co_await seastar::smp::submit_to(home_core, [&c, &ordering, seq] {
      return wait_for_turn(c, ordering, seq);
    });
    WARN("{} skipped message {}", c, seq);
    co_return;
  } catch (...) {
    eptr = std::current_exception();
  }
  // every later message of the connection would wait for this one
  ceph_abort_msg(fmt::format(
    "{} cannot skip message {} on core {}: {}", c, seq, home_core, eptr));
}
} // anonymous namespace

std::optional<seastar::future<>>
OSD::ms_dispatch(crimson::net::ConnectionRef conn, MessageRef m)
{
  LOG_PREFIX(OSD::ms_dispatch);
  if (pg_shard_manager.is_stopping()) {
    return seastar::now();
  }
  if (conn->has_user_private() && is_osd_message_type(m->get_type())) {
    auto &priv = get_osd_priv(&*conn);
    auto seq = priv.dispatch_ordering.prepare_submit();
    if (priv.home_core != seastar::this_shard_id() ||
        !priv.dispatch_ordering.proceed_or_wait(seq)) {
      // The connection has moved to this core since its OSDConnectionPriv
      // was created, or messages dispatched before this one still wait to
      // run on its home core: run this one there, after them. From here
      // on, seq must take its turn on the home core, whether its message
      // runs or not: the connection's later messages wait for it.
      if (priv.home_core != seastar::this_shard_id() &&
          !priv.forwarding_logged) {
        priv.forwarding_logged = true;
        INFO("{} runs its messages from core {} on its home core {}",
             *conn, seastar::this_shard_id(), priv.home_core);
      }
      if (gate.is_closed()) {
        // Not expected: OSD::stop() closes the gates after set_stopping()
        // has run on every core, and is_stopping() was false above.
        WARN("{} the OSD gate is closed, skipping message {}",
             *conn, seq);
        std::ignore = skip_on_home_core(priv.home_core, seq, conn);
        return seastar::now();
      }
      gate.dispatch_in_background(
          "dispatch_on_home_core", *this,
          [this, home_core=priv.home_core, seq, conn, m=std::move(m)]() mutable {
        return dispatch_on_home_core(
          home_core, seq, std::move(conn), std::move(m));
      });
      return seastar::now();
    }
  }
  auto maybe_ret = do_ms_dispatch(conn, std::move(m));
  if (!maybe_ret.has_value()) {
    return std::nullopt;
  }

  gate.dispatch_in_background(
      __func__, *this, [ret=std::move(maybe_ret.value())]() mutable {
    return std::move(ret);
  });
  return seastar::now();
}

seastar::future<> OSD::dispatch_on_home_core(
  core_id_t home_core,
  OSDConnectionPriv::dispatch_ordering_t::seq_t seq,
  crimson::net::ConnectionRef conn,
  MessageRef m)
{
  LOG_PREFIX(OSD::dispatch_on_home_core);
  std::exception_ptr eptr;
  try {
    if (home_core == seastar::this_shard_id()) {
      co_await dispatch_in_order(seq, conn, std::move(m));
    } else {
      DEBUG("{} running {} on the connection's home core {}",
            *conn, *m, home_core);
      auto f_conn = co_await conn.get_foreign();
      co_await seastar::smp::submit_to(home_core,
          [this, seq, f_conn=std::move(f_conn), m=std::move(m)]() mutable {
        return dispatch_in_order(
          seq, make_local_shared_foreign(std::move(f_conn)), std::move(m));
      });
    }
    co_return;
  } catch (...) {
    eptr = std::current_exception();
  }
  // dispatch_in_order() fails only before seq takes its turn
  ERROR("{} cannot run message {} on core {}: {}",
        *conn, seq, home_core, eptr);
  co_await skip_on_home_core(home_core, seq, std::move(conn));
}

seastar::future<> OSD::dispatch_in_order(
  OSDConnectionPriv::dispatch_ordering_t::seq_t seq,
  crimson::net::ConnectionRef conn,
  MessageRef m)
{
  auto &priv = get_osd_priv(&*conn);
  ceph_assert(priv.home_core == seastar::this_shard_id());
  // Take the turn here, not with co_await wait_for_turn(): co_await on a
  // ready future still yields to the reactor when need_preempt() is true,
  // and a later message of the connection would then run before this one.
  auto &ordering = priv.dispatch_ordering;
  while (!ordering.proceed_or_wait(seq)) {
    LOG_PREFIX(OSD::dispatch_in_order);
    DEBUG("{} message {} waits for {}", *conn, seq, ordering.get_in_seq());
    co_await ordering.wait(seq);
  }
  // seq has its turn. Nothing below may throw or wait, or
  // dispatch_on_home_core() would take the turn a second time, and the
  // connection's next message could run first; the message runs in this
  // core's gate, as one that ms_dispatch() runs here.
  if (pg_shard_manager.is_stopping()) {
    co_return;
  }
  std::optional<seastar::future<>> ret;
  try {
    ret = do_ms_dispatch(conn, std::move(m));
  } catch (...) {
    ret = seastar::make_exception_future<>(std::current_exception());
  }
  // ms_dispatch() sends only is_osd_message_type() messages here
  ceph_assert(ret.has_value());
  gate.dispatch_in_background(
      __func__, *this, [fut=std::move(*ret)]() mutable {
    return std::move(fut);
  });
}

std::optional<seastar::future<>>
OSD::do_ms_dispatch(
   crimson::net::ConnectionRef conn,
   MessageRef m)
{
  if (!is_osd_message_type(m->get_type())) {
    return std::nullopt;
  }
  if (seastar::this_shard_id() != PRIMARY_CORE) {
    switch (m->get_type()) {
    case CEPH_MSG_OSD_MAP:
    case MSG_COMMAND:
    case MSG_OSD_MARK_ME_DOWN:
    case MSG_MON_GET_PURGED_SNAPS_REPLY:
      // FIXME: order is not guaranteed in this path
      return conn.get_foreign(
      ).then([this, m=std::move(m)](auto f_conn) {
        return seastar::smp::submit_to(PRIMARY_CORE,
            [f_conn=std::move(f_conn), m=std::move(m), this]() mutable {
          auto conn = make_local_shared_foreign(std::move(f_conn));
          auto ret = do_ms_dispatch(conn, std::move(m));
          assert(ret.has_value());
          return std::move(ret.value());
        });
      });
    }
  }

  switch (m->get_type()) {
  case CEPH_MSG_OSD_MAP:
    return handle_osd_map(boost::static_pointer_cast<MOSDMap>(m));
  case MSG_MON_GET_PURGED_SNAPS_REPLY:
    if (!conn->peer_is_mon()) {
      // only the monitor may tell us which snaps were purged
      LOG_PREFIX(OSD::do_ms_dispatch);
      WARN("ignoring a purged snaps reply from non-monitor {}",
           conn->get_peer_name());
      return seastar::now();
    }
    return handle_get_purged_snaps_reply(
      boost::static_pointer_cast<MMonGetPurgedSnapsReply>(m));
  case CEPH_MSG_OSD_OP:
    return handle_osd_op(conn, boost::static_pointer_cast<MOSDOp>(m));
  case CEPH_MSG_PING:
    // clients ping connections with laggy ops, only to detect their reset
    return seastar::now();
  case MSG_OSD_PG_CREATE2:
    return handle_pg_create(
      conn, boost::static_pointer_cast<MOSDPGCreate2>(m));
    return seastar::now();
  case MSG_COMMAND:
    return handle_command(conn, boost::static_pointer_cast<MCommand>(m));
  case MSG_OSD_MARK_ME_DOWN:
    return handle_mark_me_down(conn, boost::static_pointer_cast<MOSDMarkMeDown>(m));
  case MSG_OSD_PG_PULL:
    [[fallthrough]];
  case MSG_OSD_PG_PUSH:
    [[fallthrough]];
  case MSG_OSD_PG_PUSH_REPLY:
    [[fallthrough]];
  case MSG_OSD_PG_RECOVERY_DELETE:
    [[fallthrough]];
  case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    [[fallthrough]];
  case MSG_OSD_PG_SCAN:
    [[fallthrough]];
  case MSG_OSD_PG_BACKFILL:
    [[fallthrough]];
  case MSG_OSD_PG_BACKFILL_REMOVE:
    return handle_recovery_subreq(conn, boost::static_pointer_cast<MOSDFastDispatchOp>(m));
  case MSG_OSD_PG_LEASE:
    [[fallthrough]];
  case MSG_OSD_PG_LEASE_ACK:
    [[fallthrough]];
  case MSG_OSD_PG_NOTIFY2:
    [[fallthrough]];
  case MSG_OSD_PG_INFO2:
    [[fallthrough]];
  case MSG_OSD_PG_QUERY2:
    [[fallthrough]];
  case MSG_OSD_BACKFILL_RESERVE:
    [[fallthrough]];
  case MSG_OSD_RECOVERY_RESERVE:
    [[fallthrough]];
  case MSG_OSD_POOLMIGRATION_RESERVE:
    [[fallthrough]];
  case MSG_OSD_PG_LOG:
    return handle_peering_op(conn, boost::static_pointer_cast<MOSDPeeringOp>(m));
  case MSG_OSD_PG_REMOVE:
    return handle_pg_remove(conn, boost::static_pointer_cast<MOSDPGRemove>(m));
  case MSG_OSD_REPOP:
    return handle_rep_op(conn, boost::static_pointer_cast<MOSDRepOp>(m));
  case MSG_OSD_REPOPREPLY:
    return handle_rep_op_reply(conn, boost::static_pointer_cast<MOSDRepOpReply>(m));
  case MSG_OSD_SCRUB2:
    return handle_scrub_command(
      conn, boost::static_pointer_cast<MOSDScrub2>(m));
  case MSG_OSD_REP_SCRUB:
  case MSG_OSD_REP_SCRUBMAP:
  case MSG_OSD_SCRUB_RESERVE:
    return handle_scrub_message(
      conn,
      boost::static_pointer_cast<MOSDFastDispatchOp>(m));
  case MSG_OSD_PG_UPDATE_LOG_MISSING:
    return handle_update_log_missing(conn, boost::static_pointer_cast<
      MOSDPGUpdateLogMissing>(m));
  case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
    return handle_update_log_missing_reply(conn, boost::static_pointer_cast<
      MOSDPGUpdateLogMissingReply>(m));
  case MSG_OSD_PG_PCT:
    return handle_pg_pct(conn, boost::static_pointer_cast<
      MOSDPGPCT>(m));
  case MSG_OSD_EC_WRITE:
    return handle_some_ec_messages(conn, boost::static_pointer_cast<MOSDECSubOpWrite>(m));
  case MSG_OSD_EC_WRITE_REPLY:
    return handle_some_ec_messages(conn, boost::static_pointer_cast<MOSDECSubOpWriteReply>(m));
  case MSG_OSD_EC_READ:
    return handle_some_ec_messages(conn, boost::static_pointer_cast<MOSDECSubOpRead>(m));
  case MSG_OSD_EC_READ_REPLY:
    return handle_some_ec_messages(conn, boost::static_pointer_cast<MOSDECSubOpReadReply>(m));
#if 0
  case MSG_OSD_PG_PUSH:
    [[fallthrough]];
  case MSG_OSD_PG_PUSH_REPLY:
    return handle_ec_messages(conn, m);
#endif
  default:
    ceph_abort_msgf(
      "is_osd_message_type() lists message type %d, which do_ms_dispatch()"
      " does not handle", m->get_type());
  }
}

void OSD::ms_handle_reset(crimson::net::ConnectionRef conn, bool is_replace)
{
  // Runs on the connection's I/O core. Watches are only on lossy client
  // connections, which do not move between cores, so that is the core of
  // the connection's OSDConnectionPriv. Disconnect every watch reachable over
  // this connection so notifies buffer (and are replayed on reconnect) and the
  // watch timeout can eventually reap it -- mirrors classic
  // WatchConState::reset() driven from OSD::ms_handle_reset(). Fire-and-forget:
  // the reset() fans out one cross-core hop per watch; keep `conn` alive until
  // it finishes.
  LOG_PREFIX(OSD::ms_handle_reset);
  WARN("{}", *conn);
  if (!conn->has_user_private()) {
    INFO("{} has no user private - nothing to reset", *conn);
    return;
  }
  auto& priv = get_osd_priv(&*conn);
  if (!priv.watch_conn_state) {
    INFO("{} has no watch connection state - nothing to reset", *conn);
    return;
  }
  std::ignore = priv.watch_conn_state->reset(&*conn).finally([conn] {});
}

void OSD::ms_handle_shard_change(
  crimson::net::ConnectionRef conn,
  seastar::shard_id new_shard,
  bool is_accept_or_connect)
{
  LOG_PREFIX(OSD::ms_handle_shard_change);
  if (!conn->has_user_private()) {
    return;
  }
  // nothing to move: ms_dispatch() runs the connection's messages on the
  // core of its OSDConnectionPriv. The connection's I/O handler has stopped
  // dispatching here, as for prepare_submit().
  get_osd_priv(&*conn).forwarding_logged = false;
  INFO("{} moves from core {} to core {}, its messages run on core {}",
       *conn, seastar::this_shard_id(), new_shard,
       get_osd_priv(&*conn).home_core);
}

void OSD::ms_handle_remote_reset(crimson::net::ConnectionRef conn)
{
  LOG_PREFIX(OSD::ms_handle_remote_reset);
  WARN("{}", *conn);
}

void OSD::handle_authentication(const EntityName& name,
				const AuthCapsInfo& caps_info)
{
  LOG_PREFIX(OSD::handle_authentication);
  // TODO: store the parsed cap and associate it with the connection
  if (caps_info.allow_all) {
    DEBUG("{} has all caps", name);
    return;
  }
  if (caps_info.caps.length() > 0) {
    auto p = caps_info.caps.cbegin();
    string str;
    try {
      decode(str, p);
    } catch (ceph::buffer::error& e) {
      WARN("{} failed to decode caps string", name);
      return;
    }
    OSDCap caps;
    if (caps.parse(str)) {
      DEBUG("{} has caps {}", name, str);
    } else {
      WARN("{} failed to parse caps {}", name, str);
    }
  }
}

std::vector<std::string> OSD::get_tracked_keys() const noexcept
{
  return {
    "osd_beacon_report_interval"s,
    "osd_scrub_min_interval"s,
    "osd_scrub_max_interval"s,
    "osd_scrub_interval_randomize_ratio"s,
    "osd_deep_scrub_interval"s,
    "osd_deep_scrub_interval_cv"s,
    "osd_scrub_begin_hour"s,
    "osd_scrub_end_hour"s,
    "osd_scrub_begin_week_day"s,
    "osd_scrub_end_week_day"s,
    "osd_scrub_auto_repair"s
  };
}

void OSD::handle_conf_change(
  const crimson::common::ConfigProxy& conf,
  const std::set <std::string> &changed)
{
  LOG_PREFIX(OSD::handle_conf_change);
  if (changed.contains("osd_beacon_report_interval")) {
    beacon_timer.rearm_periodic(
      std::chrono::seconds(conf->osd_beacon_report_interval));
  }

  // Check if any scrub-related config changed
  static const std::set<std::string> scrub_configs = {
    "osd_scrub_min_interval",
    "osd_scrub_max_interval",
    "osd_scrub_interval_randomize_ratio",
    "osd_deep_scrub_interval",
    "osd_deep_scrub_interval_cv",
    "osd_scrub_begin_hour",
    "osd_scrub_end_hour",
    "osd_scrub_begin_week_day",
    "osd_scrub_end_week_day",
    "osd_scrub_auto_repair"
  };

  for (const auto& config : scrub_configs) {
    if (changed.contains(config)) {
      INFO("Scrub config changed: {}, updating scrub schedules", config);
      if (shard_services.local_is_initialized()) {
        (void)shard_services.invoke_on_all([](auto &local_service) {
          local_service.get_scrub_scheduler().on_config_change();
        });
      }
      break;
    }
  }
}

void OSD::check_debug_levels()
{
  auto threshold = local_conf().get_val<int64_t>(
    "high_debug_level_threshold");
  if (threshold <= 0) {
    return;
  }
  auto timeout = local_conf().get_val<std::chrono::seconds>(
    "high_debug_level_reset_timeout");
  auto actions = debug_level_guard.check(
    local_conf()->subsys, threshold, timeout);
  for (auto& a : actions) {
    auto val = std::to_string(a.to_log) + "/" + std::to_string(a.to_gather);
    LOG_PREFIX(OSD::check_debug_levels);
    ERROR("Auto-reverted {} from {} to {} after {}s",
	  a.name, a.from_level, val, timeout.count());
    gate.dispatch_in_background(
      "debug_level_revert", *this, [name=a.name, val, FNAME] {
	return local_conf().set_val(name, val).handle_exception(
	  [name, val, FNAME](auto ep) {
	    ERROR("failed to revert {} to {}: {}", name, val, ep);
	  });
      });
  }
}

void OSD::update_stats()
{
  gate.dispatch_in_background("statfs", *this, [this] {
    return store.stat().then([this](store_statfs_t&& st) {
      return get_shard_services().update_osd_stat(
        get_shard_services().get_up_epoch(),
        heartbeat->get_peers(),
        st
      ).then([this, st] {
        return check_full_status(st);
      });
    });
  });

}

std::string_view OSD::full_state_name(full_state_t state)
{
  switch (state) {
  case full_state_t::none:
    return "none";
  case full_state_t::nearfull:
    return "nearfull";
  case full_state_t::backfillfull:
    return "backfillfull";
  case full_state_t::full:
    return "full";
  case full_state_t::failsafe:
    return "failsafe";
  }
  return "???";
}

OSD::full_state_t OSD::calc_full_state(double ratio, bool any_shard_full) const
{
  // as classic's OSDService::recalc_full_state(): the OSDMap ratios take
  // precedence, so the failsafe ratio is never below the full ratio.
  // (The OSDMap holds them as float; they widen to double exactly.)
  double nearfull_ratio = osdmap->get_nearfull_ratio();
  double backfillfull_ratio =
    std::max<double>(osdmap->get_backfillfull_ratio(), nearfull_ratio);
  double full_ratio =
    std::max<double>(osdmap->get_full_ratio(), backfillfull_ratio);
  double failsafe_ratio =
    std::max(crimson::common::get_failsafe_full_ratio(), full_ratio);
  if (full_ratio <= 0 || backfillfull_ratio <= 0 || nearfull_ratio <= 0) {
    full_ratio = backfillfull_ratio = nearfull_ratio = failsafe_ratio;
  }

  // A store shard past its local full limit rejects writes (see
  // OpsExecuter::do_execute_op()), even when the OSD as a whole has space
  // left. Report failsafe, so that the monitor marks the pools full and the
  // clients stop sending writes that are bound to be rejected.
  if (any_shard_full || ratio > failsafe_ratio) {
    return full_state_t::failsafe;
  } else if (ratio > full_ratio) {
    return full_state_t::full;
  } else if (ratio > backfillfull_ratio) {
    return full_state_t::backfillfull;
  } else if (ratio > nearfull_ratio) {
    return full_state_t::nearfull;
  }
  return full_state_t::none;
}

seastar::future<> OSD::check_full_status(store_statfs_t st)
{
  LOG_PREFIX(OSD::check_full_status);
  if (st.total == 0 || !osdmap || osdmap->get_epoch() == 0) {
    co_return;
  }
  const bool any_shard_full = co_await store.is_any_shard_storage_full();
  const double ratio = double(st.get_used_raw()) / double(st.total);
  const auto new_state = calc_full_state(ratio, any_shard_full);
  if (new_state != full_state) {
    INFO("full state {} -> {}, {:.2f}% used{}",
         full_state_name(full_state), full_state_name(new_state),
         ratio * 100, any_shard_full ? ", a store shard is full" : "");
    const auto percent = static_cast<int>(std::round(ratio * 100));
    if (new_state == full_state_t::failsafe) {
      clog->error() << fmt::format(
        "full status failsafe engaged, now {}% full{}",
        percent,
        any_shard_full ?
          ", a store shard is past its full limit and rejects writes" : "");
    } else if (full_state == full_state_t::failsafe) {
      clog->error() << fmt::format(
        "full status failsafe disengaged, now {}% full", percent);
    }
    full_state = new_state;
  }
  co_await send_full_update();
}

seastar::future<> OSD::send_full_update()
{
  LOG_PREFIX(OSD::send_full_update);
  // only the monitor's record of an up OSD can be changed
  if (!pg_shard_manager.is_active() || !osdmap->exists(whoami)) {
    co_return;
  }
  unsigned want = 0;
  if (full_state >= full_state_t::full) {
    want = CEPH_OSD_FULL;
  } else if (full_state >= full_state_t::backfillfull) {
    want = CEPH_OSD_BACKFILLFULL;
  } else if (full_state >= full_state_t::nearfull) {
    want = CEPH_OSD_NEARFULL;
  }
  // as classic's OSDService::need_fullness_update(): compare the most
  // severe of the flags the osdmap holds for this OSD
  const unsigned osd_state = osdmap->get_state(whoami);
  unsigned cur = 0;
  if (osd_state & CEPH_OSD_FULL) {
    cur = CEPH_OSD_FULL;
  } else if (osd_state & CEPH_OSD_BACKFILLFULL) {
    cur = CEPH_OSD_BACKFILLFULL;
  } else if (osd_state & CEPH_OSD_NEARFULL) {
    cur = CEPH_OSD_NEARFULL;
  }
  if (want == cur) {
    co_return;
  }
  // repeated on every tick until the osdmap shows the new state. The
  // monitor ignores the copies that arrive after it has updated the map.
  std::set<std::string> states;
  OSDMap::calc_state_set(want, states);
  INFO("want state {}, osdmap e{}", states, osdmap->get_epoch());
  co_await monc->send_message(
    crimson::make_message<MOSDFull>(osdmap->get_epoch(), want));
}

seastar::future<MessageURef> OSD::get_stats()
{
  // MPGStats::had_map_for is not used since PGMonitor was removed
  auto m = crimson::make_message<MPGStats>(monc->get_fsid(), osdmap->get_epoch());
  m->osd_stat = co_await get_shard_services().get_osd_stat();

  auto stats = co_await pg_shard_manager.get_pg_stats();
  min_last_epoch_clean = osdmap->get_epoch();
  min_last_epoch_clean_pgs.clear();

  std::map<int64_t, store_statfs_t> pool_stat;
  for (auto [pgid, stat] : stats) {
    min_last_epoch_clean = std::min(min_last_epoch_clean,
                                    stat.get_effective_last_epoch_clean());
    min_last_epoch_clean_pgs.push_back(pgid);

    if (int64_t pool_id = pgid.pool(); !pool_stat.contains(pool_id)) {
      pool_stat[pool_id] = co_await store.pool_statfs(pool_id);
    }
  }
  m->pg_stat = std::move(stats);
  m->pool_stat = std::move(pool_stat);
  co_return std::move(m);
}

seastar::future<uint64_t> OSD::send_pg_stats()
{
  const auto osd_stat = co_await get_shard_services().get_osd_stat();
  // mgr client sends the report message in background
  mgrc->report();
  co_return osd_stat.seq;
}

seastar::future<epoch_t> OSD::wait_for_latest_osdmap()
{
  LOG_PREFIX(OSD::wait_for_latest_osdmap);
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  const auto [newest, oldest] = co_await monc->get_version("osdmap");
  DEBUG("newest osdmap: {}, mine: {}", newest, osdmap->get_epoch());
  // the OSD-level gate is updated only after all PGs have advanced
  co_return co_await
    get_shard_services().local_state.osdmap_gate.wait_for_map_untracked(
      newest, &get_shard_services());
}

seastar::future<> OSD::handle_osd_map(Ref<MOSDMap> m)
{
  /* Ensure that only one MOSDMap is processed at a time.  Allowing concurrent
  * processing may eventually be worthwhile, but such an implementation would
  * need to ensure (among other things)
  * 1. any particular map is only processed once
  * 2. PGAdvanceMap operations are processed in order for each PG
  * As map handling is not presently a bottleneck, we stick to this
  * simpler invariant for now.
  * See https://tracker.ceph.com/issues/59165
  */
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  const auto lock = co_await seastar::get_unique_lock(handle_osd_map_lock);
  co_await _handle_osd_map(m);
}

seastar::future<> OSD::_handle_osd_map(Ref<MOSDMap> m)
{
  LOG_PREFIX(OSD::_handle_osd_map);
  INFO("{}", *m);
  if (m->fsid != superblock.cluster_fsid) {
    WARN("fsid mismatched");
    co_return;
  }
  if (pg_shard_manager.is_initializing()) {
    WARN("i am still initializing");
    co_return;
  }

  const auto first = m->get_first();
  const auto last = m->get_last();
  INFO(" epochs [{}..{}], i have {}, src has [{}..{}]",
       first, last, superblock.get_newest_map(),
       m->cluster_osdmap_trim_lower_bound, m->newest_map);

  if (superblock.cluster_osdmap_trim_lower_bound <
      m->cluster_osdmap_trim_lower_bound) {
    superblock.cluster_osdmap_trim_lower_bound =
      m->cluster_osdmap_trim_lower_bound;
    DEBUG("superblock cluster_osdmap_trim_lower_bound new epoch is: {}",
	  superblock.cluster_osdmap_trim_lower_bound);
    ceph_assert(
      superblock.cluster_osdmap_trim_lower_bound >= superblock.get_oldest_map());
  }
  // make sure there is something new, here, before we bother flushing
  // the queues and such
  if (last <= superblock.get_newest_map()) {
    co_return;
  }
  // missing some?
  epoch_t start = superblock.get_newest_map() + 1;
  if (first > start) {
    INFO("message skips epochs {}..{}",
	 start, first - 1);
    if (m->cluster_osdmap_trim_lower_bound <= start) {
      co_return co_await get_shard_services().osdmap_subscribe(start, false);
    }
    // always try to get the full range of maps--as many as we can.  this
    //  1- is good to have
    //  2- is at present the only way to ensure that we get a *full* map as
    //     the first map!
    if (m->cluster_osdmap_trim_lower_bound < first) {
      co_return co_await get_shard_services().osdmap_subscribe(
        m->cluster_osdmap_trim_lower_bound - 1, true);
    }
    start = first;
  }

  ceph::os::Transaction t;
  purged_snaps::by_epoch_t new_purged;
  co_await pg_shard_manager.store_maps(t, start, m, new_purged);

  // even if this map isn't from a mon, we may have satisfied our subscription
  monc->sub_got("osdmap", last);

  if (!superblock.is_maps_empty()) {
    pg_shard_manager.trim_maps(t, superblock);
  }

  if (superblock.purged_snaps_last == start - 1) {
    co_await record_purged_snaps(t, new_purged);
    superblock.purged_snaps_last = last;
  } else {
    // some epochs are missing: their purged snaps (and those of these
    // maps) are fetched from the monitor - see maybe_get_purged_snaps()
    DEBUG("superblock purged_snaps_last is {}, not recording new purged_snaps",
          superblock.purged_snaps_last);
  }

  superblock.insert_osdmap_epochs(first, last);
  superblock.current_epoch = last;

  // note in the superblock that we were clean thru the prior epoch
  if (boot_epoch && boot_epoch >= superblock.mounted) {
    superblock.mounted = boot_epoch;
    superblock.clean_thru = last;
  }
  pg_shard_manager.get_meta_coll().store_superblock(t, superblock);
  co_await pg_shard_manager.set_superblock(superblock);

  DEBUG("submitting transaction");
  co_await store.get_sharded_store().do_transaction(
    pg_shard_manager.get_meta_coll().collection(), std::move(t));

  // TODO: write to superblock and commit the transaction
  co_await committed_osd_maps(start, last, m);
}

seastar::future<> OSD::record_purged_snaps(
  ceph::os::Transaction& t,
  const purged_snaps::by_epoch_t& new_purged)
{
  LOG_PREFIX(OSD::record_purged_snaps);
  const auto added =
    purged_snaps::normalize(purged_snaps::flatten(new_purged));
  if (added.empty()) {
    co_return;
  }

  // the rows on disk that the new intervals may merge with
  auto meta_coll = pg_shard_manager.get_meta_coll();
  std::vector<purged_snaps::interval_t> existing;
  for (const auto& iv : added) {
    std::ranges::copy(
      co_await meta_coll.load_purged_snaps_touching(iv),
      std::back_inserter(existing));
  }
  // a row may touch two consecutive new intervals
  std::ranges::sort(existing);
  const auto [dups_begin, dups_end] = std::ranges::unique(existing);
  existing.erase(dups_begin, dups_end);

  const auto upd = purged_snaps::merge_rows(existing, added);
  DEBUG("epochs [{}, {}]: {} new purged intervals, touching {} rows: "
        "removing {} rows, setting {}",
        new_purged.begin()->first, new_purged.rbegin()->first,
        added.size(), existing.size(), upd.rm_keys.size(),
        upd.set_rows.size());
  meta_coll.update_purged_snaps(t, upd);
}

void OSD::maybe_get_purged_snaps()
{
  // the request (or its reply) may be lost with the monitor session
  static constexpr std::chrono::seconds retry_interval{30};
  const epoch_t start = superblock.purged_snaps_last;
  if (start >= superblock.current_epoch) {
    // nothing is missing (the common case)
    return;
  }
  if (purged_snaps_request && purged_snaps_request->start == start &&
      seastar::lowres_clock::now() <
        purged_snaps_request->sent + retry_interval) {
    // waiting for the monitor's reply
    return;
  }
  gate.dispatch_in_background("get_purged_snaps", *this, [this] {
    return get_purged_snaps();
  });
}

seastar::future<> OSD::get_purged_snaps()
{
  LOG_PREFIX(OSD::get_purged_snaps);
  // The monitor returns the epochs (start, last]. Only ask for the epochs
  // we have maps for. No purged snaps are recorded from the maps that
  // arrive while epochs are missing (see _handle_osd_map()): those maps
  // are covered by the request that follows this one.
  const epoch_t start = superblock.purged_snaps_last;
  if (start >= superblock.current_epoch) {
    co_return;
  }
  const auto now = seastar::lowres_clock::now();
  const bool resend =
    purged_snaps_request && purged_snaps_request->start == start;
  if (resend) {
    // the same range: a reply to either request then covers it
    purged_snaps_request->sent = now;
  } else {
    purged_snaps_request = purged_snaps_request_t{
      start, superblock.current_epoch, now};
  }
  const epoch_t last = purged_snaps_request->last;
  INFO("requesting the purged snaps of epochs ({}, {}]{}",
       start, last, resend ? " (again)" : "");
  co_await monc->send_message(
    crimson::make_message<MMonGetPurgedSnaps>(start, last));
}

seastar::future<> OSD::handle_get_purged_snaps_reply(
  Ref<MMonGetPurgedSnapsReply> m)
{
  LOG_PREFIX(OSD::handle_get_purged_snaps_reply);
  bool all_recorded = false;
  {
    const auto lock = co_await seastar::get_unique_lock(handle_osd_map_lock);
    INFO("epochs ({}, {}], purged_snaps_last {}",
         m->start, m->last, superblock.purged_snaps_last);
    if (pg_shard_manager.is_stopping() || !purged_snaps_request ||
        m->start != purged_snaps_request->start ||
        m->start != superblock.purged_snaps_last) {
      DEBUG("stopping, or not matching the pending request: ignored");
      co_return;
    }
    // The reply covers the epochs (start, last] - but its 'last' may be
    // beyond the requested range: the monitor may report the first epoch
    // it did not return, or (if it found nothing) the requested 'last'.
    // Capping at the current epoch would not do: maps may have advanced
    // since the request was sent.
    const epoch_t covered = std::min(m->last, purged_snaps_request->last);
    // the rows of the epochs beyond 'covered' are fetched again later
    m->purged_snaps.erase(
      m->purged_snaps.upper_bound(covered), m->purged_snaps.end());

    ceph::os::Transaction t;
    co_await record_purged_snaps(t, m->purged_snaps);
    superblock.purged_snaps_last = covered;
    auto meta_coll = pg_shard_manager.get_meta_coll();
    meta_coll.store_superblock(t, superblock);
    co_await pg_shard_manager.set_superblock(superblock);
    co_await store.get_sharded_store().do_transaction(
      meta_coll.collection(), std::move(t));
    // only now: if anything above fails, the request is re-sent (see
    // maybe_get_purged_snaps())
    purged_snaps_request.reset();
    all_recorded = superblock.purged_snaps_last >= superblock.current_epoch;
  }
  if (all_recorded) {
    INFO("the purged snaps of all epochs (up to {}) are recorded",
         superblock.purged_snaps_last);
  } else {
    // the monitor limits the size of each reply, and maps may have
    // arrived since the request was sent
    co_await get_purged_snaps();
  }
}

void OSD::maybe_scrub_purged_snaps()
{
  LOG_PREFIX(OSD::maybe_scrub_purged_snaps);
  if (purged_snaps_scrub_running) {
    return;
  }
  // as Classic: once per (randomized) scrub interval
  const auto& conf = local_conf();
  const utime_t last = superblock.last_purged_snaps_scrub;
  // a seed that is stable for each scrub interval, but varies by OSD,
  // to avoid any herds
  std::mt19937 rng(whoami + last.sec());
  const double r = (rng() % 1024) / 1024.0;
  utime_t next = last;
  next += conf->osd_scrub_min_interval *
          (1.0 + conf->osd_scrub_interval_randomize_ratio * r);
  if (next >= ceph_clock_now()) {
    return;
  }
  if (superblock.purged_snaps_last < superblock.current_epoch) {
    // Wait for the purged snaps of all epochs to be recorded (see
    // maybe_get_purged_snaps()): a scrub now may miss strays.
    DEBUG("due at {}, but the purged snaps of epochs ({}, {}] are not "
          "recorded yet", next, superblock.purged_snaps_last,
          superblock.current_epoch);
    return;
  }
  DEBUG("last_purged_snaps_scrub {}, was due at {}", last, next);
  gate.dispatch_in_background("purged_snaps_scrub", *this, [this] {
    return scrub_purged_snaps();
  });
}

seastar::future<> OSD::scrub_purged_snaps()
{
  LOG_PREFIX(OSD::scrub_purged_snaps);
  const auto holder = purged_snaps_scrub_gate.try_hold();
  if (!holder) {
    DEBUG("stopping");
    co_return;
  }
  if (purged_snaps_scrub_running) {
    INFO("already running");
    co_return;
  }
  purged_snaps_scrub_running = true;
  const auto done = seastar::defer([this] {
    purged_snaps_scrub_running = false;
  });

  // If the purged snaps of some epochs are not recorded yet (see
  // maybe_get_purged_snaps()), strays may be missed: such a scrub does
  // not count as the last one.
  // The superblock (in memory) is updated before the purged_snaps rows
  // are committed, and both are done under handle_osd_map_lock. Under the
  // lock, 'all_recorded' therefore matches the rows that are loaded.
  bool all_recorded = false;
  purged_snaps::index_t purged;
  auto meta_coll = pg_shard_manager.get_meta_coll();
  {
    const auto lock = co_await seastar::get_shared_lock(handle_osd_map_lock);
    all_recorded = superblock.purged_snaps_last >= superblock.current_epoch;
    if (!all_recorded) {
      INFO("the purged snaps of epochs ({}, {}] are not recorded yet: "
           "strays may be missed",
           superblock.purged_snaps_last, superblock.current_epoch);
    }
    clog->debug() << "purged_snaps scrub starts";
    purged = purged_snaps::index_t{co_await meta_coll.load_purged_snaps()};
  }
  INFO("{} purged intervals", purged.size());
  if (const auto requeued = co_await pg_shard_manager.scrub_purged_snaps(purged);
      requeued > 0) {
    clog->debug() << fmt::format("purged_snaps scrub found {} strays", requeued);
  } else {
    clog->debug() << "purged_snaps scrub ok";
  }

  if (!all_recorded || pg_shard_manager.is_stopping()) {
    co_return;
  }
  const auto lock = co_await seastar::get_unique_lock(handle_osd_map_lock);
  // reported to the monitor by the next beacon
  superblock.last_purged_snaps_scrub = ceph_clock_now();
  ceph::os::Transaction t;
  meta_coll.store_superblock(t, superblock);
  co_await pg_shard_manager.set_superblock(superblock);
  co_await store.get_sharded_store().do_transaction(
    meta_coll.collection(), std::move(t));
}

seastar::future<> OSD::reset_purged_snaps_last()
{
  LOG_PREFIX(OSD::reset_purged_snaps_last);
  const auto lock = co_await seastar::get_unique_lock(handle_osd_map_lock);
  INFO("purged_snaps_last was {}", superblock.purged_snaps_last);
  superblock.purged_snaps_last = 0;
  ceph::os::Transaction t;
  auto meta_coll = pg_shard_manager.get_meta_coll();
  meta_coll.store_superblock(t, superblock);
  co_await pg_shard_manager.set_superblock(superblock);
  co_await store.get_sharded_store().do_transaction(
    meta_coll.collection(), std::move(t));
}

seastar::future<> OSD::committed_osd_maps(
  epoch_t first,
  epoch_t last,
  Ref<MOSDMap> m)
{
  LOG_PREFIX(OSD::committed_osd_maps);
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  INFO("osd.{} ({}, {})", whoami, first, last);
  // advance through the new maps
  auto old_map = osdmap;
  for (epoch_t cur = first; cur <= last; cur++) {
    OSDMapService::local_cached_map_t&& o = co_await pg_shard_manager.get_local_map(cur);
    osdmap = make_local_shared_foreign(OSDMapService::local_cached_map_t(o));
    std::set<int> old_osds;
    old_map->get_all_osds(old_osds);
    co_await seastar::coroutine::parallel_for_each(old_osds,
        [this, FNAME, old_map](auto &osd_id) -> seastar::future<> {
      if (osd_id == whoami ||
          !old_map->is_up(osd_id) ||
          !osdmap->is_down(osd_id)) {
        co_return;
      }
      DEBUG("osd.{}: mark osd.{} down", whoami, osd_id);
      // osd_id came from old_map->get_all_osds(); if it was purged in the new
      // osdmap, osdmap->get_cluster_addrs(osd_id) would ceph_assert(exists()).
      // old_map is guaranteed to contain osd_id and holds its last-known addr.
      const auto addr = old_map->get_cluster_addrs(osd_id).front();
      // its lanes connected to us from their own ports
      co_await cluster_msgr->mark_down_all_ports(addr);
      co_await shard_services.invoke_on_all([addr](auto &local_service) {
        return local_service.mark_down_cluster_lane(addr);
      });
    });

    co_await pg_shard_manager.update_map(std::move(o));
    if (get_shard_services().get_up_epoch() == 0 &&
        osdmap->is_up(whoami) &&
        osdmap->get_addrs(whoami) == public_msgr->get_myaddrs()) {
      co_await pg_shard_manager.set_up_epoch(osdmap->get_epoch());
      if (!boot_epoch) {
        boot_epoch = osdmap->get_epoch();
      }
    }
    old_map = osdmap;
  }

  // Drop merge-ready bookkeeping for PGs removed by the map we just
  // consumed, mirroring classic OSD::consume_map().
  co_await get_shard_services().prune_sent_ready_to_merge();

  if (osdmap->is_up(whoami)) {
    const auto up_from = osdmap->get_up_from(whoami);
    INFO("osd.{}: map e {} marked me up: up_from {}, bind_epoch {}, state {}",
         whoami, osdmap->get_epoch(), up_from, bind_epoch,
         pg_shard_manager.get_osd_state_string());
    if (bind_epoch < up_from &&
        osdmap->get_addrs(whoami) == public_msgr->get_myaddrs() &&
        pg_shard_manager.is_booting()) {
      INFO("osd.{}: activating...", whoami);
      co_await pg_shard_manager.set_active();
      beacon_timer.arm_periodic(
        std::chrono::seconds(local_conf()->osd_beacon_report_interval));
      // timer continuation rearms when complete
      tick_timer.arm(std::chrono::seconds(TICK_INTERVAL));
    }
    co_await update_heartbeat_peers();
    co_await check_osdmap_features();
    // yay!
    INFO("osd.{}: committed_osd_maps: broadcasting osdmaps up"
         " to {} epoch to pgs", whoami, osdmap->get_epoch());
    co_await pg_shard_manager.broadcast_map_to_pgs(osdmap->get_epoch());
  } else {
    if (pg_shard_manager.is_prestop()) {
      got_stop_ack("committed_osd_maps");
    }
  }

  if (!pg_shard_manager.is_stopping()) {
    /*
     * TODO: Missing start_waiting_for_healthy() counterpart.
     * Only subscribe to the next map until implemented.
     * See https://tracker.ceph.com/issues/66832
    */
    co_await get_shard_services().osdmap_subscribe(osdmap->get_epoch() + 1, false);
  }
  if (pg_shard_manager.is_active()) {
    INFO("osd.{}: now active", whoami);
    if (!osdmap->exists(whoami) || osdmap->is_stop(whoami)) {
      co_await shutdown();
    } else if (should_restart()) {
      co_await restart();
    }
  } else if (pg_shard_manager.is_preboot()) {
    INFO("osd.{}: now preboot", whoami);
    if (m->get_source().is_mon()) {
      co_await _preboot(m->cluster_osdmap_trim_lower_bound, m->newest_map);
    } else {
      INFO("osd.{}: start_boot", whoami);
      co_await start_boot();
    }
  }
  INFO("osd.{}: now {}", whoami, pg_shard_manager.get_osd_state_string());
}

seastar::future<> OSD::handle_osd_op(
  crimson::net::ConnectionRef conn,
  Ref<MOSDOp> m)
{
  return pg_shard_manager.start_pg_operation<ClientRequest>(
    get_shard_services(),
    conn,
    std::move(m)).second;
}

seastar::future<> OSD::handle_pg_create(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPGCreate2> m)
{
  LOG_PREFIX(OSD::handle_pg_create);
  for (auto& [pgid, when] : m->pgs) {
    const auto &[created, created_stamp] = when;
    auto q = m->pg_extra.find(pgid);
    ceph_assert(q != m->pg_extra.end());
    auto& [history, pi] = q->second;
    DEBUG(
      "e{} @{} "
      "history {} pi {}",
      pgid, created, created_stamp,
      history, pi);
    if (!pi.empty() &&
	m->epoch < pi.get_bounds().second) {
      ERROR(
        "got pg_create on {} epoch {}  "
        "unmatched past_intervals {} (history {})",
        pgid, m->epoch,
        pi, history);
      continue;
    }
    co_await pg_shard_manager.start_pg_operation<RemotePeeringEvent>(
      conn,
      pg_shard_t(),
      pgid,
      m->epoch,
      m->epoch,
      NullEvt(),
      true,
      new PGCreateInfo(pgid, m->epoch, history, pi, true)).second;
  }
}

seastar::future<> OSD::handle_update_log_missing(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPGUpdateLogMissing> m)
{
  return pg_shard_manager.start_pg_operation_active<LogMissingRequest>(
    std::move(conn),
    std::move(m));
}

seastar::future<> OSD::handle_update_log_missing_reply(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPGUpdateLogMissingReply> m)
{
  return pg_shard_manager.start_pg_operation_active<LogMissingRequestReply>(
    std::move(conn),
    std::move(m));
}

seastar::future<> OSD::handle_pg_pct(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPGPCT> m)
{
  return pg_shard_manager.start_pg_operation_active<PGPCTRequest>(
    std::move(conn),
    std::move(m));
}

seastar::future<> OSD::handle_rep_op(
  crimson::net::ConnectionRef conn,
  Ref<MOSDRepOp> m)
{
  return pg_shard_manager.start_pg_operation_active<RepRequest>(
    std::move(conn),
    std::move(m));
}

seastar::future<> OSD::handle_rep_op_reply(
  crimson::net::ConnectionRef conn,
  Ref<MOSDRepOpReply> m)
{
  return pg_shard_manager.start_pg_operation_active<ReplicatedRequestReply>(
    std::move(conn),
    std::move(m));
}

seastar::future<> OSD::handle_scrub_command(
  crimson::net::ConnectionRef conn,
  Ref<MOSDScrub2> m)
{
  LOG_PREFIX(OSD::handle_scrub_command);
  if (m->fsid != superblock.cluster_fsid) {
    WARN("fsid mismatched");
    co_return;
  }
  co_await seastar::parallel_for_each(std::move(m->scrub_pgs),
    [m, conn, this](spg_t pgid) {
    return pg_shard_manager.start_pg_operation<
      crimson::osd::ScrubRequested
      >(m->deep, m->repair, conn, m->epoch, pgid).second;
  });
}

seastar::future<> OSD::handle_scrub_message(
  crimson::net::ConnectionRef conn,
  Ref<MOSDFastDispatchOp> m)
{
  return pg_shard_manager.start_pg_operation_active<
    crimson::osd::ScrubMessage
    >(m, conn, m->get_min_epoch(), m->get_spg());
}

seastar::future<> OSD::handle_mark_me_down(
  crimson::net::ConnectionRef conn,
  Ref<MOSDMarkMeDown> m)
{
  ceph_assert(seastar::this_shard_id() == PRIMARY_CORE);
  if (pg_shard_manager.is_prestop()) {
    got_stop_ack("handle_mark_me_down");
  }
  co_return;
}

seastar::future<> OSD::handle_recovery_subreq(
  crimson::net::ConnectionRef conn,
  Ref<MOSDFastDispatchOp> m)
{
  return pg_shard_manager.start_pg_operation_active<RecoverySubRequest>(
    conn, std::move(m));
}

vector<DaemonHealthMetric> OSD::get_health_metrics()
{
  LOG_PREFIX(OSD::get_health_metrics);
  vector<DaemonHealthMetric> metrics;

  const utime_t now = ceph_clock_now();
  utime_t oldest_secs = now;
  utime_t too_old = now;
  too_old -= local_conf()->osd_op_complaint_time;
  int slow = 0;
  ClientRequest::ICRef oldest_op;
  map<uint64_t, int> slow_op_pools;
  bool log_aggregated_slow_op = local_conf()->osd_aggregated_slow_ops_logging;
  auto count_slow_ops = [&](const ClientRequest& op) {
    if (op.get_started() < too_old) {
      std::stringstream ss;
      ss << "slow request ";
      op.print(ss);
      ss << " initiated "
         << op.get_started();
      WARN("{}", ss.str());
      if (log_aggregated_slow_op) {
        uint64_t pool_id = op.get_pgid().pgid.m_pool;
        if (pool_id > 0 && pool_id <= (uint64_t) osdmap->get_pool_max()) {
          slow_op_pools[pool_id]++;
        }
      } else {
        clog->warn() << ss.str();
      }
      ++slow;
      if (!oldest_op || op.get_started() < oldest_op->get_started()) {
        oldest_op = &op;
      }
    }
  };

  auto& op_registry = get_shard_services().get_registry();
  op_registry.visit_ops_in_flight(count_slow_ops);
  if (slow) {
    std::stringstream ss;
    ss << __func__ << " reporting " << slow << " slow ops, oldest is ";
    ceph_assert(oldest_op);
    oldest_op->print(ss);
    ERROR("{}", ss.str());
    if (log_aggregated_slow_op && !slow_op_pools.empty()) {
      std::stringstream ss;
      auto slow_pool_it = std::max_element(slow_op_pools.begin(), slow_op_pools.end(),
                             [](std::pair<uint64_t, int> p1, std::pair<uint64_t, int> p2) {
                               return p1.second < p2.second;
                             });
      if (osdmap->get_pools().find(slow_pool_it->first) != osdmap->get_pools().end()) {
        string pool_name = osdmap->get_pool_name(slow_pool_it->first);
        ss << "slow requests (most affected pool [ '"
           << pool_name
           << "' : "
           << slow_pool_it->second
           << " ])";
      }
      WARN("{}", ss.str());
      clog->warn() << ss.str();
    }
    oldest_secs = now - oldest_op->get_started();
    metrics.emplace_back(daemon_metric::SLOW_OPS, slow, oldest_secs);
  }

  {
    auto threshold = local_conf().get_val<int64_t>("high_debug_level_threshold");
    auto [count, max_level] = DebugLevelGuard::count_elevated(
      local_conf()->subsys, threshold);
    metrics.emplace_back(daemon_metric::HIGH_DEBUG_LEVEL, count, max_level);
  }

  return metrics;
}

bool OSD::should_restart() const
{
  LOG_PREFIX(OSD::should_restart);
  if (!osdmap->is_up(whoami)) {
    INFO("map e {} marked osd.{} down",
	 osdmap->get_epoch(), whoami);
    return true;
  } else if (osdmap->get_addrs(whoami) != public_msgr->get_myaddrs()) {
    ERROR("map e {} had wrong client addr ({} != my {})",
	  osdmap->get_epoch(),
	  osdmap->get_addrs(whoami),
	  public_msgr->get_myaddrs());
    return true;
  } else if (osdmap->get_cluster_addrs(whoami) != cluster_msgr->get_myaddrs()) {
    ERROR("map e {} had wrong cluster addr ({} != my {})",
	  osdmap->get_epoch(),
	  osdmap->get_cluster_addrs(whoami),
	  cluster_msgr->get_myaddrs());
    return true;
  } else {
    return false;
  }
}

template <class MessageRefT>
seastar::future<>
OSD::handle_some_ec_messages(crimson::net::ConnectionRef conn, MessageRefT&& m)
{
  m->decode_payload();
  //m->set_features(conn->get_features());
  (void) pg_shard_manager.start_pg_operation<ECRepRequest>(
    std::move(conn),
    std::forward<MessageRefT>(m));
  co_return;
}


seastar::future<> OSD::restart()
{
  beacon_timer.cancel();
  tick_timer.cancel();
  stats_timer.cancel();
  co_await pg_shard_manager.set_up_epoch(0);
  bind_epoch = osdmap->get_epoch();
  // TODO: promote to shutdown if being marked down for multiple times
  // rebind messengers
  co_await start_boot();
}

seastar::future<> OSD::shutdown()
{
  LOG_PREFIX(OSD::shutdown);
  INFO("shutting down per osdmap");
  abort_source.request_abort();
  co_return;
}

seastar::future<> OSD::send_beacon()
{
  LOG_PREFIX(OSD::send_beacon);
  if (!pg_shard_manager.is_active()) {
    co_return;
  }
  auto beacon = crimson::make_message<MOSDBeacon>(osdmap->get_epoch(),
                                    min_last_epoch_clean,
                                    superblock.last_purged_snaps_scrub,
                                    local_conf()->osd_beacon_report_interval);
  beacon->pgs = min_last_epoch_clean_pgs;
  DEBUG("{}", *beacon);
  co_await monc->send_message(std::move(beacon));
}

seastar::future<double> OSD::run_bench(int64_t count, int64_t bsize, int64_t osize, int64_t onum) {
    LOG_PREFIX(OSD::run_bench);
    DEBUG();
    std::vector<seastar::future<>> futures;
    std::vector<seastar::future<>> cleanup_futures;
    
    auto collection_future = store.get_sharded_store().open_collection(
      coll_t::meta());
    auto collection_ref = co_await std::move(collection_future);
    ceph::os::Transaction cleanup_t;

    if (osize && onum) {
      std::string data(osize, 'a');
      ceph::buffer::list bl;
      bl.append(data);

      for (int i = 0; i < onum; ++i) {
        ceph::os::Transaction t;
        std::string oid_str = fmt::format("disk_bw_test_{}", i);
        ghobject_t oid(hobject_t(sobject_t(object_t(oid_str), 0)),
                        ghobject_t::NO_GEN,
                        shard_id_t::NO_SHARD);
        t.write(coll_t::meta(), oid, 0, data.size(), bl);
        futures.push_back(store.get_sharded_store().do_transaction(
          collection_ref, std::move(t)));
        cleanup_t.remove(coll_t::meta(), oid);
        cleanup_futures.push_back(store.get_sharded_store().do_transaction(
          collection_ref, std::move(cleanup_t)));
      }
    }

    co_await seastar::when_all_succeed(futures.begin(), futures.end());
    std::mt19937 gen(std::random_device{}());
    std::vector<seastar::future<>> futures_bench;
    auto start = std::chrono::steady_clock::now();

    for (int i = 0; i < count / bsize; ++i) {
      ceph::os::Transaction t;
      ceph::buffer::ptr bp(bsize);
      std::generate_n(bp.c_str(), bp.length(), [&gen]() {
          return static_cast<char>(gen() & 0xff);
      });
      ceph::buffer::list bl(bsize);
      bl.push_back(std::move(bp));
      bl.rebuild_page_aligned();

      std::string oid_str;
      uint64_t offset = 0;
      if (onum && osize) {
        oid_str = fmt::format("disk_bw_test_{}", (int)(gen() % onum));
        offset = gen() % (osize / bsize) * bsize;
      } else {
        oid_str = fmt::format("disk_bw_test_{}", i * bsize);
      }
      ghobject_t oid(hobject_t(sobject_t(object_t(oid_str), 0)));

      t.write(coll_t::meta(), oid, offset, bsize, bl);

      futures_bench.push_back(store.get_sharded_store().do_transaction(
        collection_ref, std::move(t)));

      if (!onum || !osize) {
        cleanup_t.remove(coll_t::meta(), oid);
        cleanup_futures.push_back(store.get_sharded_store().do_transaction(
          collection_ref, std::move(cleanup_t)));
      }
    }
    co_await seastar::when_all_succeed(futures_bench.begin(), futures_bench.end());
    auto end = std::chrono::steady_clock::now();
    double elapsed = std::chrono::duration<double>(end - start).count();
    co_await seastar::when_all_succeed(cleanup_futures.begin(), cleanup_futures.end());
    co_return elapsed;
}

seastar::future<> OSD::update_heartbeat_peers()
{
  if (!pg_shard_manager.is_active()) {
    co_return;
  }

  pg_shard_manager.for_each_pgid([this](auto &pgid) {
    vector<int> up, acting;
    osdmap->pg_to_up_acting_osds(pgid.pgid,
                                 &up, nullptr,
                                 &acting, nullptr);
    for (int osd : boost::join(up, acting)) {
      if (osd == CRUSH_ITEM_NONE || osd == whoami) {
        continue;
      } else {
        heartbeat->add_peer(osd, osdmap->get_epoch());
      }
    }
  });
  heartbeat->update_peers(whoami);
}

seastar::future<> OSD::handle_peering_op(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPeeringOp> m)
{
  LOG_PREFIX(OSD::handle_peering_op);
  const int from = m->get_source().num();
  DEBUG("{} from {}", m->get_spg(), from);
  m->set_features(conn->get_features());
  std::unique_ptr<PGPeeringEvent> evt(m->get_event());
  return pg_shard_manager.start_pg_operation<RemotePeeringEvent>(
    conn,
    pg_shard_t{from, m->get_spg().shard},
    m->get_spg(),
    std::move(*evt)).second;
}

seastar::future<> OSD::handle_pg_remove(
  crimson::net::ConnectionRef conn,
  Ref<MOSDPGRemove> m)
{
  LOG_PREFIX(OSD::handle_pg_remove);
  const int from = m->get_source().num();
  std::vector<seastar::future<>> futs;
  for (auto &pg : m->pg_list) {
    DEBUG("{} from {}", pg, from);
    futs.emplace_back(
      pg_shard_manager.start_pg_operation<RemotePeeringEvent>(
	conn,
	pg_shard_t{from, pg.shard},
	pg,
	m->get_epoch(),
	m->get_epoch(),
	PeeringState::DeleteStart()).second);
  }
  return seastar::when_all_succeed(std::move(futs));
}

seastar::future<> OSD::check_osdmap_features()
{
  LOG_PREFIX(OSD::check_osdmap_features);
  assert(seastar::this_shard_id() == PRIMARY_CORE);
  if (osdmap->require_osd_release != last_require_osd_release) {
    DEBUG("updating require_osd_release from {} to {}",
          to_string(last_require_osd_release),
          to_string(osdmap->require_osd_release));
    last_require_osd_release = osdmap->require_osd_release;
    co_await store.write_meta(
        "require_osd_release",
        stringify((int)osdmap->require_osd_release));
  }
}

void OSD::got_stop_ack(const char* from)
{
  LOG_PREFIX(OSD::got_stop_ack);
  if (!stop_acked.available()) {
    INFO("osd.{}: stop acked via {}", whoami, from);
    stop_acked.set_value();
  } else {
    DEBUG("osd.{}: stop already acked, ignoring {}", whoami, from);
  }
}

seastar::future<> OSD::prepare_to_stop()
{
  if (osdmap && osdmap->is_up(whoami)) {
    pg_shard_manager.set_prestop();
    const auto timeout =
      std::chrono::duration_cast<std::chrono::milliseconds>(
	std::chrono::duration<double>(
	  local_conf().get_val<double>("osd_mon_shutdown_timeout")));

    try {
      co_await seastar::with_timeout(
        seastar::timer<>::clock::now() + timeout,
        monc->send_message(
	  crimson::make_message<MOSDMarkMeDown>(
	    monc->get_fsid(),
	    whoami,
	    osdmap->get_addrs(whoami),
	    osdmap->get_epoch(),
	    true)).then([this] {
	return stop_acked.get_shared_future();
      }));
    } catch (seastar::timed_out_error&) {}
  }
}

}
