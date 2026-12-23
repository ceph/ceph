// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/admin/osd_admin.h"
#include <string>
#include <string_view>

#include <fmt/format.h>
#include <seastar/core/do_with.hh>
#include <seastar/core/future.hh>
#include <seastar/core/thread.hh>
#include <seastar/core/scollectd_api.hh>
#include <seastar/core/with_timeout.hh>

#include "common/config.h"
#include "crimson/admin/admin_socket.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/common/smp_helpers.h"
#include "crimson/common/metrics_helpers.h"
#include "crimson/common/perf_counters_collection.h"
#include "crimson/osd/exceptions.h"
#include "crimson/osd/osd.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/shard_services.h"

SET_SUBSYS(osd);
namespace {
seastar::logger& logger()
{
  return crimson::get_logger(ceph_subsys_osd);
}
}  // namespace

using namespace std::literals;
using std::string_view;
using std::unique_ptr;
using crimson::osd::OSD;
using crimson::common::local_conf;
using namespace crimson::common;
using ceph::common::cmd_getval;
using ceph::common::cmd_getval_or;

namespace crimson::admin {

template <class Hook, class... Args>
std::unique_ptr<AdminSocketHook> make_asok_hook(Args&&... args)
{
  return std::make_unique<Hook>(std::forward<Args>(args)...);
}

/**
 * An OSD admin hook: OSD status
 */
class OsdStatusHook : public AdminSocketHook {
public:
  explicit OsdStatusHook(const crimson::osd::OSD& osd) :
    AdminSocketHook{"status", "", "OSD status"},
    osd(osd)
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::OsdStatusHook);
    DEBUG("");
    unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
    f->open_object_section("status");
    osd.dump_status(f.get());
    f->close_section();
    co_return std::move(f);
  }
private:
  const crimson::osd::OSD& osd;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<OsdStatusHook>(const crimson::osd::OSD& osd);

/**
 * An OSD admin hook: send beacon
 */
class SendBeaconHook : public AdminSocketHook {
public:
  explicit SendBeaconHook(crimson::osd::OSD& osd) :
    AdminSocketHook{"send_beacon",
		    "",
		    "send OSD beacon to mon immediately"},
    osd(osd)
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::SendBeaconHook);
    DEBUG("");
    co_await osd.send_beacon();
    co_return tell_result_t();
  }
private:
  crimson::osd::OSD& osd;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<SendBeaconHook>(crimson::osd::OSD& osd);

/**
 * An OSD admin hook: scrub the purged snaps
 */
class ScrubPurgedSnapsHook : public AdminSocketHook {
public:
  explicit ScrubPurgedSnapsHook(crimson::osd::OSD& osd) :
    AdminSocketHook{"scrub_purged_snaps",
		    "",
		    "Scrub purged_snaps vs snapmapper index"},
    osd(osd)
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::ScrubPurgedSnapsHook);
    DEBUG("");
    co_await osd.scrub_purged_snaps();
    co_return tell_result_t();
  }
private:
  crimson::osd::OSD& osd;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<ScrubPurgedSnapsHook>(crimson::osd::OSD& osd);

/**
 * An OSD admin hook: reset the superblock's purged_snaps_last
 */
class ResetPurgedSnapsLastHook : public AdminSocketHook {
public:
  explicit ResetPurgedSnapsLastHook(crimson::osd::OSD& osd) :
    AdminSocketHook{"reset_purged_snaps_last",
		    "",
		    "Reset the superblock's purged_snaps_last"},
    osd(osd)
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::ResetPurgedSnapsLastHook);
    DEBUG("");
    co_await osd.reset_purged_snaps_last();
    co_return tell_result_t();
  }
private:
  crimson::osd::OSD& osd;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<ResetPurgedSnapsLastHook>(crimson::osd::OSD& osd);

/**
 * An OSD admin hook: run bench
 * Usage parameters:
 *   count=Count of bytes to write
 *   bsize=block size
 *   osize=Object size
 *   onum=Number of objects
 */
class RunOSDBenchHook : public AdminSocketHook {
public:
  explicit RunOSDBenchHook(crimson::osd::OSD& osd) :
    AdminSocketHook{"bench",
      "name=count,type=CephInt,req=false "
      "name=size,type=CephInt,req=false "
      "name=object_size,type=CephInt,req=false "
      "name=object_num,type=CephInt,req=false",
      "run OSD bench"},
    osd(osd)
  {}
  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
              std::string_view format,
              ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::RunOSDBenchHook::call);
    DEBUG("");
    int64_t count = cmd_getval_or<int64_t>(cmdmap, "count", 1LL << 30);
    int64_t bsize = cmd_getval_or<int64_t>(cmdmap, "size", 4LL << 20);
    int64_t osize = cmd_getval_or<int64_t>(cmdmap, "object_size", 0);
    int64_t onum = cmd_getval_or<int64_t>(cmdmap, "object_num", 0);
    auto duration = local_conf()->osd_bench_duration;
    auto max_block_size = local_conf()->osd_bench_max_block_size;
    if (bsize > static_cast<int64_t>(max_block_size)) {
      // let us limit the block size because the next checks rely on it
      // having a sane value.  If we allow any block size to be set things
      // can still go sideways.
      INFO("block 'size' values are capped at {}. If you wish to use"
        " a higher value, please adjust 'osd_bench_max_block_size'",
        byte_u_t(max_block_size));
      co_return tell_result_t(-EINVAL, "block size too large");
    } else if (bsize < (1LL << 20)) {
      // entering the realm of small block sizes.
      // limit the count to a sane value, assuming a configurable amount of
      // IOPS and duration, so that the OSD doesn't get hung up on this,
      // preventing timeouts from going off
      int64_t max_count = bsize * duration * local_conf()->osd_bench_small_size_max_iops;
      if (count > max_count) {
        INFO("bench count {} > osd_bench_small_size_max_iops {}",
          count, max_count);
        co_return tell_result_t(-EINVAL, "count too large");
      }
    } else {
      // 1MB block sizes are big enough so that we get more stuff done.
      // However, to avoid the osd from getting hung on this and having
      // timers being triggered, we are going to limit the count assuming
      // a configurable throughput and duration.
      // NOTE: max_count is the total amount of bytes that we believe we
      //       will be able to write during 'duration' for the given
      //       throughput.  The block size hardly impacts this unless it's
      //       way too big.  Given we already check how big the block size
      //       is, it's safe to assume everything will check out.
      int64_t max_count = local_conf()->osd_bench_large_size_max_throughput * duration;
      if (count > max_count) {
        INFO("'count' values greater than {} for a block size of {},"
          " assuming {} IOPS, for {} seconds, can cause ill effects"
          " on osd. Please adjust 'osd_bench_small_size_max_iops'"
          " with a higher value if you wish to use a higher 'count'.",
          max_count, byte_u_t(bsize), local_conf()->osd_bench_small_size_max_iops,
          duration);
        co_return tell_result_t(-EINVAL, "count too large");
      }
    }
    if (osize && bsize > osize) {
      bsize = osize;
    }

    auto elapsed = co_await osd.run_bench(count, bsize, osize, onum);
    if (elapsed < 0) {
      co_return tell_result_t(elapsed, "bench failed with error");
    }

    unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
    f->open_object_section("osd_bench_results");
    f->dump_int("bytes_written", count);
    f->dump_int("blocksize", bsize);
    f->dump_float("elapsed_sec", elapsed);
    f->dump_float("bytes_per_sec", (elapsed > 0) ? count / elapsed : 0);
    f->dump_float("iops", (elapsed > 0) ? (count / elapsed) / bsize : 0);
    f->close_section();

    co_return std::move(f);
  }
private:
  crimson::osd::OSD& osd;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<RunOSDBenchHook>(crimson::osd::OSD& osd);

/**
 * send the latest pg stats to mgr
 */
class FlushPgStatsHook : public AdminSocketHook {
public:
  explicit FlushPgStatsHook(crimson::osd::OSD& osd) :
    AdminSocketHook("flush_pg_stats",
		    "",
		    "flush pg stats"),
    osd{osd}
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&&) const final
  {
    LOG_PREFIX(AdminSocketHook::FlushPgStatsHook);
    DEBUG("");
    return osd.send_pg_stats().then([format](uint64_t seq) {
      unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
      f->dump_unsigned("stat_seq", seq);
      return seastar::make_ready_future<tell_result_t>(std::move(f));
    });
  }

private:
  crimson::osd::OSD& osd;
};
template std::unique_ptr<AdminSocketHook> make_asok_hook<FlushPgStatsHook>(crimson::osd::OSD& osd);

/**
 * fetch the newest osdmap from the mon, and wait until all PGs have it
 */
class GetLatestOSDMapHook : public AdminSocketHook {
public:
  explicit GetLatestOSDMapHook(crimson::osd::OSD& osd) :
    AdminSocketHook("get_latest_osdmap",
		    "",
		    "force osd to update the latest map from the mon"),
    osd{osd}
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&&) const final
  {
    LOG_PREFIX(AdminSocketHook::GetLatestOSDMapHook);
    DEBUG("");
    // unlike classic, do not wait forever: nothing would interrupt the
    // wait on OSD shutdown
    static constexpr auto timeout = std::chrono::seconds(60);
    epoch_t epoch = 0;
    try {
      epoch = co_await seastar::with_timeout(
	seastar::lowres_clock::now() + timeout,
	osd.wait_for_latest_osdmap());
    } catch (const seastar::timed_out_error&) {
      co_return tell_result_t{-ETIMEDOUT, "timed out waiting for the osdmap"};
    } catch (const crimson::common::system_shutdown_exception&) {
      co_return tell_result_t{-ESHUTDOWN, "osd is shutting down"};
    }
    unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
    f->open_object_section("osdmap");
    f->dump_unsigned("epoch", epoch);
    f->close_section();
    co_return std::move(f);
  }

private:
  crimson::osd::OSD& osd;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<GetLatestOSDMapHook>(crimson::osd::OSD& osd);

/**
 * dump scrubs
 * list all scheduled scrubs
 */
class DumpScrubsHook : public AdminSocketHook {
public:
  explicit DumpScrubsHook(crimson::osd::ShardServices& shard_services) :
    AdminSocketHook("dump_scrubs",
		    "",
		    "print scheduled scrubs"),
    shard_services{shard_services}
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&&) const final
  {
    unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
    shard_services.get_scrub_scheduler().get_queue().dump_scrubs(f.get());
    return seastar::make_ready_future<tell_result_t>(std::move(f));
  }

private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook> make_asok_hook<DumpScrubsHook>(crimson::osd::ShardServices& shard_services);

/**
 * list all scrub reservations
 */
class DumpScrubReservationsHook : public AdminSocketHook {
public:
  explicit DumpScrubReservationsHook(crimson::osd::ShardServices& shard_services) :
    AdminSocketHook("dump_scrub_reservations",
		    "",
		    "print scrub reservations"),
    shard_services{shard_services}
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&&) const final
  {
    unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
    shard_services.get_scrub_scheduler().dump_scrub_reservations(f.get());
    return seastar::make_ready_future<tell_result_t>(std::move(f));
  }

private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook> make_asok_hook<DumpScrubReservationsHook>(crimson::osd::ShardServices& shard_services);

/// dump the history of PGs' peering state
class DumpPGStateHistory final: public AdminSocketHook {
public:
  explicit DumpPGStateHistory(const crimson::osd::PGShardManager &pg_shard_manager) :
    AdminSocketHook{"dump_pgstate_history",
                    "",
                    "dump history of PGs' peering state"},
    pg_shard_manager{pg_shard_manager}
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
                                      std::string_view format,
                                      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::DumpPGStateHistory);
    DEBUG("");
    std::unique_ptr<Formatter> fref{
      Formatter::create(format, "json-pretty", "json-pretty")};
    fref->open_object_section("pgstate_history");
    fref->open_array_section("pgs");
    co_await pg_shard_manager.for_each_pg([f = fref.get()](auto &pgid, auto &pg) {
      f->open_object_section("pg");
      f->dump_stream("pg") << pgid;
      const auto& peering_state = pg->get_peering_state();
      f->dump_string("currently", peering_state.get_current_state());
      peering_state.dump_history(f);
      f->close_section();
    });
    fref->close_section();
    fref->close_section();
    co_return std::move(fref);
  }

private:
  const crimson::osd::PGShardManager &pg_shard_manager;
};
template std::unique_ptr<AdminSocketHook> make_asok_hook<DumpPGStateHistory>(
  const crimson::osd::PGShardManager &);

//dump the contents of perfcounters in osd and store
class DumpPerfCountersHook final: public AdminSocketHook {
public:
  explicit DumpPerfCountersHook() :
    AdminSocketHook{"perfcounters_dump",
                    "name=logger,type=CephString,req=false "
                    "name=counter,type=CephString,req=false",
                    "dump perfcounters in osd and store"}
  {}
  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
                                      std::string_view format,
                                      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::DumpPerfCountersHook);
    DEBUG("");
    std::unique_ptr<Formatter> f{Formatter::create(format,
                                                   "json-pretty",
                                                   "json-pretty")};
    std::string logger;
    std::string counter;
    cmd_getval(cmdmap, "logger", logger);
    cmd_getval(cmdmap, "counter", counter);

    crimson::common::local_perf_coll().dump_formatted(f.get(), false,
      select_labeled_t::unlabeled, logger, counter);
    co_return std::move(f);
  }
};
template std::unique_ptr<AdminSocketHook> make_asok_hook<DumpPerfCountersHook>();



/**
 * A CephContext admin hook: calling assert (if allowed by
 * 'debug_asok_assert_abort')
 */
class AssertAlwaysHook : public AdminSocketHook {
public:
  AssertAlwaysHook()  :
    AdminSocketHook{"assert",
		    "",
		    "asserts"}
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::AssertAlwaysHook);
    DEBUG("");
    if (local_conf().get_val<bool>("debug_asok_assert_abort")) {
      ceph_assert_always(0);
      co_return tell_result_t();
    } else {
      co_return tell_result_t{-EPERM, "configuration set to disallow asok assert"};
    }
  }
};
template std::unique_ptr<AdminSocketHook> make_asok_hook<AssertAlwaysHook>();

/**
 * A Seastar admin hook: fetching the values of configured metrics
 */
class DumpMetricsHook : public AdminSocketHook {
public:
  DumpMetricsHook() :
    AdminSocketHook("dump_metrics",
                    "name=group,type=CephString,req=false",
                    "dump current configured seastar metrics and their values")
  {}
  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
                                      std::string_view format,
                                      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::DumpMetricsHook);
    DEBUG("");
    std::unique_ptr<Formatter> fref{Formatter::create(format, "json-pretty", "json-pretty")};
    std::string prefix;
    cmd_getval(cmdmap, "group", prefix);
    fref->open_object_section("metrics");
    fref->open_array_section("metrics");
    co_await crimson::invoke_on_all_seq([f = fref.get(), &prefix] {
      crimson::metrics::dump_metric_value_map(
	seastar::scollectd::get_value_map(),
	f,
	[prefix](const auto &full_name) {
	  return prefix.empty() || full_name.compare(0, prefix.size(), prefix) == 0;
	});
    });
    fref->close_section();
    fref->close_section();
    co_return std::move(fref);
  }
};
template std::unique_ptr<AdminSocketHook> make_asok_hook<DumpMetricsHook>();


// Helper: returns both the ghobject_t and the spg_t for the named object,
// used by hooks that need to dispatch to the correct PG store shard.
static std::pair<ghobject_t, spg_t> test_ops_get_object_and_pg(
  const OSDMap& osdmap,
  const cmdmap_t& cmdmap)
{
  auto pool_id = [&] {
    auto pool_arg = cmd_getval<std::string>(cmdmap, "pool");
    if (!pool_arg) {
      throw std::invalid_argument{"No 'pool' specified"};
    }
    int64_t pool = osdmap.lookup_pg_pool_name(*pool_arg);
    if (pool < 0 && std::isdigit((*pool_arg)[0])) {
      pool = std::atoll(pool_arg->c_str());
    }
    if (pool < 0) {
      throw std::invalid_argument{fmt::format("Invalid pool '{}'", *pool_arg)};
    }
    return pool;
  }();

  auto [objname, nspace, raw_pg] = [&] {
    auto obj_arg = cmd_getval<std::string>(cmdmap, "objname");
    if (!obj_arg) {
      throw std::invalid_argument{"No 'objname' specified"};
    }
    std::string objname, nspace;
    if (std::size_t sep = obj_arg->find_first_of('/'); sep != obj_arg->npos) {
      nspace  = obj_arg->substr(0, sep);
      objname = obj_arg->substr(sep + 1);
    } else {
      objname = *obj_arg;
    }
    pg_t raw_pg;
    if (object_locator_t oloc(pool_id, nspace);
        osdmap.object_locator_to_pg(object_t(objname), oloc, raw_pg) < 0) {
      throw std::invalid_argument{"Invalid namespace/objname"};
    }
    return std::make_tuple(std::move(objname), std::move(nspace), raw_pg);
  }();

  auto shard_id = cmd_getval_or<int64_t>(cmdmap, "shardid",
                                         static_cast<int64_t>(shard_id_t::NO_SHARD));
  ghobject_t gobj{
    hobject_t{object_t{objname}, std::string{}, CEPH_NOSNAP,
              raw_pg.ps(), pool_id, nspace},
    ghobject_t::NO_GEN,
    shard_id_t{static_cast<int8_t>(shard_id)}
  };
  spg_t pgid{osdmap.raw_pg_to_pg(raw_pg),
             shard_id_t{static_cast<int8_t>(shard_id)}};
  return {gobj, pgid};
}

static tell_result_t pg_not_found(spg_t pgid)
{
  return tell_result_t(
    -ENOENT, fmt::format("this OSD does not have pg {}", pgid));
}

// Usage:
//   injectdataerr <pool> [namespace/]<obj-name> [shardid]
class InjectDataErrorHook : public AdminSocketHook {
public:
  InjectDataErrorHook(crimson::osd::ShardServices& shard_services)  :
   AdminSocketHook("injectdataerr",
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=shardid,type=CephInt,req=false,range=0|255",
    "inject data error to an object"),
   shard_services(shard_services) {
  }

  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::InjectDataErrorHook);
    DEBUG("");
    ghobject_t obj;
    spg_t pgid;
    try {
      std::tie(obj, pgid) =
        test_ops_get_object_and_pg(*shard_services.get_map(), cmdmap);
    } catch (const std::invalid_argument& e) {
      logger().info("error during data error injection: {}", e.what());
      co_return tell_result_t(-EINVAL, e.what());
    }
    const auto location = shard_services.find_pg_core_and_store(pgid);
    if (!location) {
      co_return pg_not_found(pgid);
    }
    const auto [core, store_index] = *location;
    co_await crimson::submit_to(core, [&shard_services=shard_services,
                                       obj, store_index] () mutable {
      auto store = shard_services.container().local().get_store(store_index);
      return crimson::os::with_store<
        &crimson::os::FuturizedStore::Shard::inject_data_error>(store, obj);
    });
    logger().info("successfully injected data error for obj={}", obj);
    ceph::bufferlist bl;
    bl.append("ok"sv);
    co_return tell_result_t(0,
                            std::string{}, // no err
                            std::move(bl));
  }

private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook> make_asok_hook<InjectDataErrorHook>(
  crimson::osd::ShardServices&);


// Usage:
//   injectmdataerr <pool> [namespace/]<obj-name> [shardid]
class InjectMDataErrorHook : public AdminSocketHook {
public:
  InjectMDataErrorHook(crimson::osd::ShardServices& shard_services)  :
   AdminSocketHook("injectmdataerr",
    "name=pool,type=CephString " \
    "name=objname,type=CephObjectname " \
    "name=shardid,type=CephInt,req=false,range=0|255",
    "inject metadata error to an object"),
   shard_services(shard_services) {
  }

  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::InjectMDataErrorHook);
    DEBUG("");
    ghobject_t obj;
    spg_t pgid;
    try {
      std::tie(obj, pgid) =
        test_ops_get_object_and_pg(*shard_services.get_map(), cmdmap);
    } catch (const std::invalid_argument& e) {
      logger().info("error during metadata error injection: {}", e.what());
      co_return tell_result_t(-EINVAL, e.what());
    }
    const auto location = shard_services.find_pg_core_and_store(pgid);
    if (!location) {
      co_return pg_not_found(pgid);
    }
    const auto [core, store_index] = *location;
    co_await crimson::submit_to(core, [&shard_services=shard_services,
                                       obj, store_index] () mutable {
      auto store = shard_services.container().local().get_store(store_index);
      return crimson::os::with_store<
        &crimson::os::FuturizedStore::Shard::inject_mdata_error>(store, obj);
    });
    logger().info("successfully injected metadata error for obj={}", obj);
    ceph::bufferlist bl;
    bl.append("ok"sv);
    co_return tell_result_t(0,
                            std::string{}, // no err
                            std::move(bl));
  }

private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook> make_asok_hook<InjectMDataErrorHook>(
  crimson::osd::ShardServices&);


// Usage:
//   setomapval <pool> [namespace/]<obj-name> <key> <val>
class SetOmapValHook : public AdminSocketHook {
public:
  explicit SetOmapValHook(crimson::osd::ShardServices& shard_services)
    : AdminSocketHook("setomapval",
        "name=pool,type=CephString "
        "name=objname,type=CephObjectname "
        "name=key,type=CephString "
        "name=val,type=CephString",
        "set an omap key/value on an object"),
      shard_services(shard_services) {}

  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
                                      std::string_view,
                                      ceph::bufferlist&&) const final
  {
    LOG_PREFIX(SetOmapValHook::call);
    ghobject_t obj;
    spg_t pgid;
    try {
      std::tie(obj, pgid) =
        test_ops_get_object_and_pg(*shard_services.get_map(), cmdmap);
    } catch (const std::invalid_argument& e) {
      co_return tell_result_t(-EINVAL, e.what());
    }
    std::string key, val;
    cmd_getval(cmdmap, "key", key);
    cmd_getval(cmdmap, "val", val);

    const auto location = shard_services.find_pg_core_and_store(pgid);
    if (!location) {
      co_return pg_not_found(pgid);
    }
    const auto [core, store_index] = *location;
    co_await crimson::submit_to(core, [&shard_services=shard_services,
                                       pgid, obj, key, val=std::move(val),
                                       store_index] () mutable {
      auto store = shard_services.container().local().get_store(store_index);
      return crimson::os::with_store<
        &crimson::os::FuturizedStore::Shard::open_collection>(store, coll_t(pgid)
      ).then([store, obj, key, val=std::move(val), pgid](auto ch) mutable {
        if (!ch) {
          return seastar::make_exception_future<>(
            std::system_error(ENOENT, std::generic_category(),
              fmt::format("collection for pg {} not found", pgid)));
        }
        ceph::os::Transaction t;
        ceph::bufferlist valbl;
        valbl.append(val);
        t.omap_setkeys(ch->get_cid(), obj,
          std::map<std::string, ceph::bufferlist>{{key, valbl}});
        return crimson::os::with_store_do_transaction(store, ch, std::move(t));
      });
    });
    DEBUG("setomapval ok obj={} key={}", obj, key);
    ceph::bufferlist out;
    out.append("ok"sv);
    co_return tell_result_t(0, std::string{}, std::move(out));
  }

private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<SetOmapValHook>(crimson::osd::ShardServices&);


// Usage:
//   rmomapkey <pool> [namespace/]<obj-name> <key>
class RmOmapKeyHook : public AdminSocketHook {
public:
  explicit RmOmapKeyHook(crimson::osd::ShardServices& shard_services)
    : AdminSocketHook("rmomapkey",
        "name=pool,type=CephString "
        "name=objname,type=CephObjectname "
        "name=key,type=CephString",
        "remove an omap key from an object"),
      shard_services(shard_services) {}

  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
                                      std::string_view,
                                      ceph::bufferlist&&) const final
  {
    LOG_PREFIX(RmOmapKeyHook::call);
    ghobject_t obj;
    spg_t pgid;
    try {
      std::tie(obj, pgid) =
        test_ops_get_object_and_pg(*shard_services.get_map(), cmdmap);
    } catch (const std::invalid_argument& e) {
      co_return tell_result_t(-EINVAL, e.what());
    }
    std::string key;
    cmd_getval(cmdmap, "key", key);

    const auto location = shard_services.find_pg_core_and_store(pgid);
    if (!location) {
      co_return pg_not_found(pgid);
    }
    const auto [core, store_index] = *location;
    co_await crimson::submit_to(core, [&shard_services=shard_services,
                                       pgid, obj, key,
                                       store_index] () mutable {
      auto store = shard_services.container().local().get_store(store_index);
      return crimson::os::with_store<
        &crimson::os::FuturizedStore::Shard::open_collection>(store, coll_t(pgid)
      ).then([store, obj, key, pgid](auto ch) mutable {
        if (!ch) {
          return seastar::make_exception_future<>(
            std::system_error(ENOENT, std::generic_category(),
              fmt::format("collection for pg {} not found", pgid)));
        }
        ceph::os::Transaction t;
        t.omap_rmkey(ch->get_cid(), obj, key);
        return crimson::os::with_store_do_transaction(store, ch, std::move(t));
      });
    });
    DEBUG("rmomapkey ok obj={} key={}", obj, key);
    ceph::bufferlist out;
    out.append("ok"sv);
    co_return tell_result_t(0, std::string{}, std::move(out));
  }

private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<RmOmapKeyHook>(crimson::osd::ShardServices&);


// Usage:
//   setomapheader <pool> [namespace/]<obj-name> <header>
class SetOmapHeaderHook : public AdminSocketHook {
public:
  explicit SetOmapHeaderHook(crimson::osd::ShardServices& shard_services)
    : AdminSocketHook("setomapheader",
        "name=pool,type=CephString "
        "name=objname,type=CephObjectname "
        "name=header,type=CephString",
        "set the omap header on an object"),
      shard_services(shard_services) {}

  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
                                      std::string_view,
                                      ceph::bufferlist&&) const final
  {
    LOG_PREFIX(SetOmapHeaderHook::call);
    ghobject_t obj;
    spg_t pgid;
    try {
      std::tie(obj, pgid) =
        test_ops_get_object_and_pg(*shard_services.get_map(), cmdmap);
    } catch (const std::invalid_argument& e) {
      co_return tell_result_t(-EINVAL, e.what());
    }
    std::string headerstr;
    cmd_getval(cmdmap, "header", headerstr);

    const auto location = shard_services.find_pg_core_and_store(pgid);
    if (!location) {
      co_return pg_not_found(pgid);
    }
    const auto [core, store_index] = *location;
    co_await crimson::submit_to(core, [&shard_services=shard_services,
                                       pgid, obj, headerstr=std::move(headerstr),
                                       store_index] () mutable {
      auto store = shard_services.container().local().get_store(store_index);
      return crimson::os::with_store<
        &crimson::os::FuturizedStore::Shard::open_collection>(store, coll_t(pgid)
      ).then([store, obj, headerstr=std::move(headerstr), pgid](auto ch) mutable {
        if (!ch) {
          return seastar::make_exception_future<>(
            std::system_error(ENOENT, std::generic_category(),
              fmt::format("collection for pg {} not found", pgid)));
        }
        ceph::os::Transaction t;
        ceph::bufferlist hdrbl;
        hdrbl.append(headerstr);
        t.omap_setheader(ch->get_cid(), obj, hdrbl);
        return crimson::os::with_store_do_transaction(store, ch, std::move(t));
      });
    });
    DEBUG("setomapheader ok obj={}", obj);
    ceph::bufferlist out;
    out.append("ok"sv);
    co_return tell_result_t(0, std::string{}, std::move(out));
  }

private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<SetOmapHeaderHook>(crimson::osd::ShardServices&);


// Usage:
//   truncobj <pool> [namespace/]<obj-name> <len>
class TruncObjHook : public AdminSocketHook {
public:
  explicit TruncObjHook(crimson::osd::ShardServices& shard_services)
    : AdminSocketHook("truncobj",
        "name=pool,type=CephString "
        "name=objname,type=CephObjectname "
        "name=len,type=CephInt",
        "truncate an object to the given length"),
      shard_services(shard_services) {}

  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
                                      std::string_view,
                                      ceph::bufferlist&&) const final
  {
    LOG_PREFIX(TruncObjHook::call);
    ghobject_t obj;
    spg_t pgid;
    try {
      std::tie(obj, pgid) =
        test_ops_get_object_and_pg(*shard_services.get_map(), cmdmap);
    } catch (const std::invalid_argument& e) {
      co_return tell_result_t(-EINVAL, e.what());
    }
    int64_t trunclen = 0;
    cmd_getval(cmdmap, "len", trunclen);

    const auto location = shard_services.find_pg_core_and_store(pgid);
    if (!location) {
      co_return pg_not_found(pgid);
    }
    const auto [core, store_index] = *location;
    co_await crimson::submit_to(core, [&shard_services=shard_services,
                                       pgid, obj, trunclen,
                                       store_index] () mutable {
      auto store = shard_services.container().local().get_store(store_index);
      return crimson::os::with_store<
        &crimson::os::FuturizedStore::Shard::open_collection>(store, coll_t(pgid)
      ).then([store, obj, trunclen, pgid](auto ch) mutable {
        if (!ch) {
          return seastar::make_exception_future<>(
            std::system_error(ENOENT, std::generic_category(),
              fmt::format("collection for pg {} not found", pgid)));
        }
        ceph::os::Transaction t;
        t.truncate(ch->get_cid(), obj, static_cast<uint64_t>(trunclen));
        return crimson::os::with_store_do_transaction(store, ch, std::move(t));
      });
    });
    DEBUG("truncobj ok obj={} len={}", obj, trunclen);
    ceph::bufferlist out;
    out.append("ok"sv);
    co_return tell_result_t(0, std::string{}, std::move(out));
  }

private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<TruncObjHook>(crimson::osd::ShardServices&);


// Usage:
//   writeobj <pool> [namespace/]<obj-name> <offset> <len>
// Overwrites <len> zero bytes at <offset> inside the object on this OSD only.
// Use offset=0 to change data digest; use offset=size to append (size_mismatch).
class WriteObjHook : public AdminSocketHook {
public:
  explicit WriteObjHook(crimson::osd::ShardServices& shard_services)
    : AdminSocketHook("writeobj",
        "name=pool,type=CephString "
        "name=objname,type=CephObjectname "
        "name=offset,type=CephInt "
        "name=len,type=CephInt",
        "write zero bytes into an object at the given offset (single-OSD, no replication)"),
      shard_services(shard_services) {}

  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
                                      std::string_view,
                                      ceph::bufferlist&&) const final
  {
    LOG_PREFIX(WriteObjHook::call);
    ghobject_t obj;
    spg_t pgid;
    try {
      std::tie(obj, pgid) =
        test_ops_get_object_and_pg(*shard_services.get_map(), cmdmap);
    } catch (const std::invalid_argument& e) {
      co_return tell_result_t(-EINVAL, e.what());
    }
    int64_t offset = 0, len = 1;
    cmd_getval(cmdmap, "offset", offset);
    cmd_getval(cmdmap, "len", len);
    if (len <= 0) {
      co_return tell_result_t(-EINVAL, "len must be > 0");
    }

    const auto location = shard_services.find_pg_core_and_store(pgid);
    if (!location) {
      co_return pg_not_found(pgid);
    }
    const auto [core, store_index] = *location;
    co_await crimson::submit_to(core, [&shard_services=shard_services,
                                       pgid, obj, offset, len,
                                       store_index] () mutable {
      auto store = shard_services.container().local().get_store(store_index);
      return crimson::os::with_store<
        &crimson::os::FuturizedStore::Shard::open_collection>(store, coll_t(pgid)
      ).then([store, obj, offset, len, pgid](auto ch) mutable {
        if (!ch) {
          return seastar::make_exception_future<>(
            std::system_error(ENOENT, std::generic_category(),
              fmt::format("collection for pg {} not found", pgid)));
        }
        ceph::bufferlist zeros;
        zeros.append_zero(static_cast<unsigned>(len));
        ceph::os::Transaction t;
        t.write(ch->get_cid(), obj,
                static_cast<uint64_t>(offset), static_cast<uint64_t>(len), zeros);
        return crimson::os::with_store_do_transaction(store, ch, std::move(t));
      });
    });
    DEBUG("writeobj ok obj={} offset={} len={}", obj, offset, len);
    ceph::bufferlist out;
    out.append("ok"sv);
    co_return tell_result_t(0, std::string{}, std::move(out));
  }

private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<WriteObjHook>(crimson::osd::ShardServices&);


// Usage:
//   removeobj <pool> [namespace/]<obj-name>
// Removes the object from this OSD only (no replication).
class RemoveObjHook : public AdminSocketHook {
public:
  explicit RemoveObjHook(crimson::osd::ShardServices& shard_services)
    : AdminSocketHook("removeobj",
        "name=pool,type=CephString "
        "name=objname,type=CephObjectname",
        "remove an object from this OSD only (no replication)"),
      shard_services(shard_services) {}

  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
                                      std::string_view,
                                      ceph::bufferlist&&) const final
  {
    LOG_PREFIX(RemoveObjHook::call);
    ghobject_t obj;
    spg_t pgid;
    try {
      std::tie(obj, pgid) =
        test_ops_get_object_and_pg(*shard_services.get_map(), cmdmap);
    } catch (const std::invalid_argument& e) {
      co_return tell_result_t(-EINVAL, e.what());
    }
    const auto location = shard_services.find_pg_core_and_store(pgid);
    if (!location) {
      co_return pg_not_found(pgid);
    }
    const auto [core, store_index] = *location;
    co_await crimson::submit_to(core, [&shard_services=shard_services,
                                       pgid, obj,
                                       store_index] () mutable {
      auto store = shard_services.container().local().get_store(store_index);
      return crimson::os::with_store<
        &crimson::os::FuturizedStore::Shard::open_collection>(store, coll_t(pgid)
      ).then([store, obj, pgid](auto ch) mutable {
        if (!ch) {
          return seastar::make_exception_future<>(
            std::system_error(ENOENT, std::generic_category(),
              fmt::format("collection for pg {} not found", pgid)));
        }
        ceph::os::Transaction t;
        t.remove(ch->get_cid(), obj);
        return crimson::os::with_store_do_transaction(store, ch, std::move(t));
      });
    });
    DEBUG("removeobj ok obj={}", obj);
    ceph::bufferlist out;
    out.append("ok"sv);
    co_return tell_result_t(0, std::string{}, std::move(out));
  }

private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<RemoveObjHook>(crimson::osd::ShardServices&);


/**
 * An InFlightOps admin hook: dump current in-flight operations
 */
class DumpInFlightOpsHook : public AdminSocketHook {
public:
  explicit DumpInFlightOpsHook(const crimson::osd::PGShardManager &pg_shard_manager) :
    AdminSocketHook{"dump_ops_in_flight", "", "show the ops currently in flight"},
    pg_shard_manager(pg_shard_manager)
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::DumpInFlightOpsHook);
    DEBUG("");
    std::unique_ptr<Formatter> fref{Formatter::create(format, "json-pretty", "json-pretty")};
    fref->open_object_section("ops_in_flight");
    fref->open_array_section("ops_in_flight");
    co_await pg_shard_manager.when_active();
    co_await pg_shard_manager.invoke_on_each_shard_seq(
      [f = fref.get()](const auto &local_service) {
        return local_service.dump_ops_in_flight(f);
    });
    fref->close_section();
    fref->close_section();
    co_return std::move(fref);
  }
private:
  const crimson::osd::PGShardManager &pg_shard_manager;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<DumpInFlightOpsHook>(const crimson::osd::PGShardManager &);


class DumpHistoricOpsHook : public AdminSocketHook {
public:
  explicit DumpHistoricOpsHook(const crimson::osd::OSDOperationRegistry& op_registry) :
    AdminSocketHook{"dump_historic_ops", "", "show recent ops"},
    op_registry(op_registry)
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::DumpHistoricOpsHook);
    DEBUG("");
    unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
    f->open_object_section("historic_ops");
    op_registry.dump_historic_client_requests(f.get());
    f->close_section();
    f->dump_int("num_ops", 0);
    co_return std::move(f);
  }
private:
  const crimson::osd::OSDOperationRegistry& op_registry;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<DumpHistoricOpsHook>(const crimson::osd::OSDOperationRegistry& op_registry);


class DumpSlowestHistoricOpsHook : public AdminSocketHook {
public:
  explicit DumpSlowestHistoricOpsHook(const crimson::osd::OSDOperationRegistry& op_registry) :
    AdminSocketHook{"dump_historic_slow_ops", "", "show slowest recent ops"},
    op_registry(op_registry)
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::DumpSlowestHistoricOpsHook);
    DEBUG("");
    unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
    f->open_object_section("historic_slow_ops");
    op_registry.dump_slowest_historic_client_requests(f.get());
    f->close_section();
    f->dump_int("num_ops", 0);
    co_return std::move(f);
  }
private:
  const crimson::osd::OSDOperationRegistry& op_registry;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<DumpSlowestHistoricOpsHook>(const crimson::osd::OSDOperationRegistry& op_registry);

class DumpRecoveryReservationsHook : public AdminSocketHook {
public:
  explicit DumpRecoveryReservationsHook(crimson::osd::ShardServices& shard_services) :
    AdminSocketHook{"dump_recovery_reservations", "", "show recovery reservations"},
    shard_services(shard_services)
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
				      std::string_view format,
				      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::DumpRecoveryReservationsHook);
    DEBUG("");
    unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
    f->open_object_section("reservations");
    f->open_object_section("local_reservations");
    co_await shard_services.local_dump_reservations(f.get());
    f->close_section();
    f->open_object_section("remote_reservations");
    co_await shard_services.remote_dump_reservations(f.get());
    f->close_section();
    f->close_section();
    co_return std::move(f);
  }
private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<DumpRecoveryReservationsHook>(crimson::osd::ShardServices& shard_services);

class DumpReactorBackendHook final: public AdminSocketHook {
public:
  explicit DumpReactorBackendHook() :
    AdminSocketHook{"reactor_backend",
                    "",
                    "seastar reactor backend used"}
  {}
  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
                                      std::string_view format,
                                      ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::DumpReactorBackendHook);
    DEBUG("");

    std::string_view reactor_backend_name = seastar::engine().get_backend_name();
    std::unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
    f->dump_string("reactor_backend_name", reactor_backend_name);
    co_return std::move(f);
  }
};
template std::unique_ptr<AdminSocketHook> make_asok_hook<DumpReactorBackendHook>();

class StoreShardNumsHook : public AdminSocketHook {
public:
  explicit StoreShardNumsHook(crimson::osd::ShardServices& shard_services) :
    AdminSocketHook{"dump_store_shards", "", "show store shards on each osd shard"},
    shard_services(shard_services)
  {}
  seastar::future<tell_result_t> call(const cmdmap_t&,
                                     std::string_view format,
                                     ceph::bufferlist&& input) const final
  {
    LOG_PREFIX(AdminSocketHook::StoreShardNumsHook);
    DEBUG("");
    unique_ptr<Formatter> f{Formatter::create(format, "json-pretty", "json-pretty")};
    f->open_object_section("Store shards");
    co_await shard_services.dump_store_shards(f.get());
    f->close_section();
    co_return std::move(f);
  }
private:
  crimson::osd::ShardServices& shard_services;
};
template std::unique_ptr<AdminSocketHook>
make_asok_hook<StoreShardNumsHook>(crimson::osd::ShardServices& shard_services);

} // namespace crimson::admin
