// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/admin/pg_commands.h"

#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include <fmt/format.h>
#include <json_spirit/json_spirit.h>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>

#include "crimson/admin/admin_socket.h"
#include "crimson/common/log.h"
#include "crimson/osd/osd.h"
#include "crimson/osd/pg.h"

#include "json_spirit/json_spirit.h"

SET_SUBSYS(osd);

using crimson::osd::OSD;
using crimson::osd::PG;
using namespace crimson::common;
using ceph::common::cmd_getval;
using ceph::common::cmd_getval_or;

namespace crimson::admin::pg {

class PGCommand : public AdminSocketHook {
public:
  // TODO: const correctness of osd
  PGCommand(crimson::osd::OSD& osd,
            std::string_view prefix,
            std::string_view desc,
            std::string_view help)
      : AdminSocketHook{prefix, desc, help}, osd {osd}
  {}
  seastar::future<tell_result_t> call(const cmdmap_t& cmdmap,
                                      std::string_view format,
                                      ceph::bufferlist&& input) const final
  {
    // we have "ceph tell <pgid> <cmd>". and it is the ceph cli's responsibility
    // to add "pgid" to the cmd dict. as rados_pg_command() does not set it for
    // us. moreover, "pgid" is optional in the command descriptions, as in those
    // of the classic osd: the cli adds it only after it has checked what the
    // user typed. so we have to verify it on the server side.
    std::string pgid_str;
    pg_t pgid;
    if (!cmd_getval(cmdmap, "pgid", pgid_str)) {
      return seastar::make_ready_future<tell_result_t>(
        tell_result_t{-EINVAL, "no pgid specified"});
    } else if (!pgid.parse(pgid_str.c_str())) {
      return seastar::make_ready_future<tell_result_t>(
        tell_result_t{-EINVAL, fmt::format("couldn't parse pgid '{}'", pgid_str)});
    }
    // am i the primary for this pg?
    const auto osdmap = osd.get_shard_services().get_map();
    if (!osdmap || osdmap->get_epoch() == 0) {
      return seastar::make_ready_future<tell_result_t>(tell_result_t{
        -EAGAIN, "osdmap is not ready"});
    }
    spg_t spg_id;
    if (!osdmap->get_primary_shard(pgid, &spg_id)) {
      return seastar::make_ready_future<tell_result_t>(tell_result_t{
          -ENOENT, fmt::format("pgid '{}' does not exist", pgid_str)});
    }
    return osd.get_pg_shard_manager().with_pg(
      spg_id,
      [this, spg_id,
       cmdmap=std::move(cmdmap),
       format=std::move(format),
       input=std::move(input)
      ](auto &&pg) mutable {
	if (!pg) {
	  return seastar::make_ready_future<tell_result_t>(tell_result_t{
	      -ENOENT, fmt::format("don't have pgid '{}'", spg_id)});
	}
	return this->call_on_pg(
	  pg, spg_id, std::move(cmdmap), format, std::move(input));
      });
  }

private:
  // As under the PG lock of the classic OSD: a peering event can wait for a
  // read while it is handled, such as that of the snap mapper keys when logs
  // are merged. The PeeringState is not consistent then, and does not take
  // the event with which 'query' and 'list_unfound' ask it.
  seastar::future<tell_result_t> call_on_pg(
    Ref<PG> pg,
    spg_t spg_id,
    cmdmap_t cmdmap,
    std::string_view format,
    ceph::bufferlist input) const
  {
    // the next event can begin before this goes on
    while (pg->is_handling_peering_event() && !pg->is_stopping()) {
      co_await pg->wait_for_peering_event();
    }
    if (pg->is_stopping()) {
      co_return tell_result_t{
	-EAGAIN, fmt::format("pgid '{}' is stopping", spg_id)};
    }
    if (!pg->is_primary()) {
      co_return tell_result_t{
	-EAGAIN, fmt::format("not primary for pgid '{}'", spg_id)};
    }
    co_return co_await do_command(pg, cmdmap, format, std::move(input));
  }

  virtual seastar::future<tell_result_t>
  do_command(Ref<PG> pg,
             const cmdmap_t& cmdmap,
             std::string_view format,
             ceph::bufferlist&& input) const = 0;

  OSD& osd;
};

class LogCommand final : public PGCommand {
public:
  explicit LogCommand(crimson::osd::OSD& osd) :
    PGCommand{osd,
              "log",
              "name=pgid,type=CephPgid,req=false",
              "dump pg_log of a specific pg"}
  {}
private:
  seastar::future<tell_result_t>
  do_command(Ref<PG> pg,
             const cmdmap_t&,
             std::string_view format,
             ceph::bufferlist&&) const final
  {
    std::unique_ptr<Formatter> f{Formatter::create(format,
                                                   "json-pretty",
                                                   "json-pretty")};
    f->open_object_section("op_log");
    f->open_object_section("pg_log_t");
    pg->get_peering_state().get_pg_log().get_log().dump(f.get());
    f->close_section();
    f->close_section();
    return seastar::make_ready_future<tell_result_t>(std::move(f));
  }
};

class PGOldFormCommand final : public AdminSocketHook {
public:
  explicit PGOldFormCommand(crimson::osd::OSD&) :
    AdminSocketHook{"pg",
                    "name=pgid,type=CephPgid "
                    "name=cmd,type=CephChoices,strings=query|log|scrub|deep-scrub|schedule-scrub|schedule-deep-scrub|list_unfound|mark_unfound_lost|scrub_metrics|scrubdebug "
                    "name=arg,type=CephString,req=false",
                    "old-form wrapper for pg subcommands (query, log, scrub, deep-scrub, schedule-scrub, schedule-deep-scrub, list_unfound, mark_unfound_lost, scrub_metrics, scrubdebug)"}
  {}

  seastar::future<tell_result_t> call(const cmdmap_t&,
                                      std::string_view,
                                      ceph::bufferlist&&) const final
  {
    // This hook exists only for schema advertisement via get_command_descriptions.
    // parse_cmd() always rewrites prefix away from "pg" before dispatch.
    std::unreachable();
  }
};

class QueryCommand final : public PGCommand {
public:
  // TODO: const correctness of osd
  explicit QueryCommand(crimson::osd::OSD& osd) :
    PGCommand{osd,
              "query",
              "name=pgid,type=CephPgid,req=false",
              "show details of a specific pg"}
  {}
private:
  seastar::future<tell_result_t>
  do_command(Ref<PG> pg,
             const cmdmap_t&,
             std::string_view format,
             ceph::bufferlist&& input) const final
  {
    std::unique_ptr<Formatter> f{Formatter::create(format,
                                                   "json-pretty",
                                                   "json-pretty")};
    f->open_object_section("pg");
    pg->dump_primary(f.get());
    f->close_section();
    return seastar::make_ready_future<tell_result_t>(std::move(f));
  }
};

class ListUnfoundCommand final : public PGCommand {
public:
  explicit ListUnfoundCommand(crimson::osd::OSD& osd) :
    PGCommand{osd,
              "list_unfound",
              "name=pgid,type=CephPgid,req=false"
              " name=offset,type=CephString,req=false",
              "list unfound objects on this pg, perhaps starting at an offset given in JSON"}
  {}
private:
  seastar::future<tell_result_t>
  do_command(Ref<PG> pg,
             const cmdmap_t& cmdmap,
             std::string_view format,
             ceph::bufferlist&&) const final
  {
    std::unique_ptr<Formatter> f{
      Formatter::create(format, "json-pretty", "json-pretty")
    };

    hobject_t offset;
    std::string offset_json;
    bool show_offset = false;
    if (cmd_getval(cmdmap, "offset", offset_json)) {
      json_spirit::Value v;
      try {
        if (!json_spirit::read(offset_json, v)) {
          throw std::runtime_error("bad json");
        }
        offset.decode(v);
      } catch (std::runtime_error& e) {
        return seastar::make_ready_future<tell_result_t>(tell_result_t{
          -EINVAL, fmt::format("error parsing offset: {}", e.what())});
      }
      show_offset = true;
    }

    f->open_object_section("missing");
    if (show_offset) {
      f->open_object_section("offset");
      offset.dump(f.get());
      f->close_section();
    }

    const auto& missing_loc = pg->get_peering_state().get_missing_loc();
    const auto& needs_recovery_map = missing_loc.get_needs_recovery();

    f->dump_int("num_missing", needs_recovery_map.size());
    f->dump_int("num_unfound", missing_loc.num_unfound());

    auto it = needs_recovery_map.upper_bound(offset);
    f->open_array_section("objects");

    int32_t num = 0;
    const auto max_records = pg->get_cct()->_conf->osd_command_max_records;
    for (; it != needs_recovery_map.end() && num < max_records; ++it) {
      if (!missing_loc.is_unfound(it->first)) {
        continue;
      }
      f->open_object_section("object");
      f->open_object_section("oid");
      it->first.dump(f.get());
      f->close_section();
      it->second.dump(f.get());
      f->open_array_section("locations");
      for (auto&& r : missing_loc.get_locations(it->first)) {
        f->dump_stream("shard") << r;
      }
      f->close_section();
      f->close_section();
      ++num;
    }
    f->close_section();

    PeeringState::QueryUnfound q(f.get());
    pg->get_peering_state().handle_event(q, nullptr);

    f->dump_bool("more", it != needs_recovery_map.end());
    f->close_section();
    return seastar::make_ready_future<tell_result_t>(std::move(f));
  }
};

class MarkUnfoundLostCommand final : public PGCommand {
public:
  explicit MarkUnfoundLostCommand(crimson::osd::OSD& osd) :
    PGCommand{osd,
              "mark_unfound_lost",
              "name=pgid,type=CephPgid,req=false"
              " name=mulcmd,type=CephChoices,strings=revert|delete",
              "mark all unfound objects in this pg as lost, either"
              " removing or reverting to a prior version if one is"
              " available"}
  {}
  seastar::future<tell_result_t>
  do_command(Ref<PG> pg,
             const cmdmap_t& cmdmap,
             std::string_view,
             ceph::bufferlist&&) const final
  {
    // what to do with the unfound object specifically.
    std::string cmd;
    int op = -1;
    cmd_getval(cmdmap, "mulcmd", cmd);
    if (cmd == "revert") {
      op = pg_log_entry_t::LOST_REVERT;
    } else if (cmd == "delete") {
      op = pg_log_entry_t::LOST_DELETE;
    } else {
      return seastar::make_ready_future<tell_result_t>(tell_result_t{
        -EINVAL, "mode must be 'revert' or 'delete'; mark not yet implemented"});
    }
    return pg->mark_unfound_lost(op).then([](auto&& result) {
      auto& [r, msg] = result;
      return tell_result_t{r, std::move(msg)};
    });
  }
};

template <bool deep>
class ScrubCommand : public PGCommand {
public:
  explicit ScrubCommand(crimson::osd::OSD& osd,
                        std::string_view name) :
    PGCommand{
      osd,
      name,
      "name=pgid,type=CephPgid,req=false",
      deep ? "deep scrub pg" : "scrub pg"}
  {}

  seastar::future<tell_result_t>
  do_command(Ref<PG> pg,
	     const cmdmap_t& cmdmap,
	     std::string_view format,
	     ceph::bufferlist&&) const final
  {
    LOG_PREFIX(ScrubCommand::do_command);
    DEBUGDPP("deep: {}", *pg, deep);
    using result_t = crimson::osd::scrub::PGScrubber::request_result_t;
    return seastar::do_with(
      result_t{false, "the PG is peering"},
      [FNAME, pg, format](result_t &result) mutable {
      return PG::interruptor::with_interruption([pg, &result] {
        result = pg->scrubber.enqueue_scrub_requested(deep);
        return PG::interruptor::now();
      }, [FNAME, pg](std::exception_ptr ep) {
        DEBUGDPP("interrupted with {}", *pg, ep);
      }, pg, pg->get_osdmap_epoch()).then([pg, format, &result] {
        if (!result.accepted) {
          // not EAGAIN: clients send the command again until it succeeds
          return seastar::make_ready_future<tell_result_t>(tell_result_t{
            -EBUSY,
            fmt::format("can not scrub pg {}: {}",
                        pg->get_pgid(), result.reason)});
        }
        std::unique_ptr<Formatter> f{
          Formatter::create(format, "json-pretty", "json-pretty")
        };
        f->open_object_section("scrub");
        f->dump_bool("deep", deep);
        f->dump_stream("stamp") << ceph_clock_now();
        if (!result.reason.empty()) {
          f->dump_string("waiting_because", result.reason);
        }
        f->close_section();
        return seastar::make_ready_future<tell_result_t>(std::move(f));
      });
    });
  }
};

template <bool deep>
class ScheduleScrubCommand : public PGCommand {
public:
  explicit ScheduleScrubCommand(crimson::osd::OSD& osd,
                                std::string_view name) :
    PGCommand{
      osd,
      name,
      "name=pgid,type=CephPgid,req=false "
      "name=time,type=CephInt,req=false",
      deep ? "Schedule a deep scrub by faking the scrub timestamps"
           : "Schedule a scrub by faking the scrub timestamps"}
  {}

  seastar::future<tell_result_t>
  do_command(Ref<PG> pg,
	     const cmdmap_t& cmdmap,
	     std::string_view format,
	     ceph::bufferlist&&) const final
  {
    LOG_PREFIX(ScheduleScrubCommand::do_command);
    DEBUGDPP("schedule-scrub: deep: {}", *pg, deep);

    // Get the time offset parameter (optional)
    const int64_t offset = cmd_getval_or<int64_t>(cmdmap, "time", 0);

    return PG::interruptor::with_interruption([pg, offset] {
      pg->scrubber.handle_schedule_scrub(deep, offset);
      return PG::interruptor::now();
    }, [FNAME, pg](std::exception_ptr ep) {
      DEBUGDPP("interrupted with {}", *pg, ep);
    }, pg, pg->get_osdmap_epoch()).then([format, offset] {
      std::unique_ptr<Formatter> f{
 Formatter::create(format, "json-pretty", "json-pretty")
      };
      f->open_object_section("schedule_scrub");
      f->dump_bool("deep", deep);
      f->dump_bool("must", true);
      utime_t stamp = ceph_clock_now();
      if (offset != 0) {
        stamp -= offset;
      }
      f->dump_stream("stamp") << stamp;
      f->close_section();
      return seastar::make_ready_future<tell_result_t>(std::move(f));
    });
  }
};

class ScrubMetricsCommand final : public PGCommand {
public:
  explicit ScrubMetricsCommand(crimson::osd::OSD& osd) :
    PGCommand{osd,
              "scrub_metrics",
              "name=pgid,type=CephPgid,req=false",
              "dump scrub metrics for a specific pg"}
  {}
private:
  seastar::future<tell_result_t>
  do_command(Ref<PG> pg,
             const cmdmap_t&,
             std::string_view format,
             ceph::bufferlist&&) const final
  {
    LOG_PREFIX(ScrubMetricsCommand::do_command);
    DEBUGDPP("dumping scrub metrics for pg {}", *pg, pg->get_pgid());

    std::unique_ptr<Formatter> f{Formatter::create(format,
                                                   "json-pretty",
                                                   "json-pretty")};
    f->open_object_section("scrub_metrics");
    f->dump_stream("pgid") << pg->get_pgid();

    // Get scrub metrics from the PG's scrubber
    if (auto* metrics = pg->scrubber.get_scrub_metrics()) {
      DEBUGDPP("scrub metrics found, dumping data", *pg);
      metrics->dump(f.get());
    } else {
      DEBUGDPP("no scrub metrics available for pg {}", *pg, pg->get_pgid());
      f->dump_string("status", "no scrub metrics available");
    }

    f->close_section();
    DEBUGDPP("scrub metrics dump complete", *pg);
    return seastar::make_ready_future<tell_result_t>(std::move(f));
  }
};

class ScrubDebugCommand final : public PGCommand {
public:
  explicit ScrubDebugCommand(crimson::osd::OSD& osd) :
    PGCommand{osd,
              "scrubdebug",
              "name=pgid,type=CephPgid,req=false "
              "name=cmd,type=CephChoices,strings=block|unblock|set|unset "
              "name=value,type=CephString,req=false",
              "debug the scrubber"}
  {}
private:
  seastar::future<tell_result_t>
  do_command(Ref<PG> pg,
             const cmdmap_t& cmdmap,
             std::string_view format,
             ceph::bufferlist&&) const final
  {
    LOG_PREFIX(ScrubDebugCommand::do_command);
    std::string cmd;
    cmd_getval(cmdmap, "cmd", cmd);
    std::string value;
    cmd_getval(cmdmap, "value", value);

    DEBUGDPP("scrubdebug pg {}: cmd={}, value={}", *pg, pg->get_pgid(), cmd, value);

    std::stringstream ss;
    std::unique_ptr<Formatter> f{Formatter::create(format,
                                                   "json-pretty",
                                                   "json-pretty")};
    int ret = pg->scrubber.asok_debug(cmd, value, f.get(), ss);
    if (ret < 0) {
      return seastar::make_ready_future<tell_result_t>(
        tell_result_t{ret, ss.str()});
    }

    f->open_object_section("result");
    f->dump_bool("success", true);
    f->close_section();
    return seastar::make_ready_future<tell_result_t>(std::move(f));
  }
};

} // namespace crimson::admin::pg

namespace crimson::admin {

template <class Hook, class... Args>
std::unique_ptr<AdminSocketHook> make_asok_hook(Args&&... args)
{
  return std::make_unique<Hook>(std::forward<Args>(args)...);
}

template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::PGOldFormCommand>(crimson::osd::OSD& osd);

template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::QueryCommand>(crimson::osd::OSD& osd);

template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::LogCommand>(crimson::osd::OSD& osd);

template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::ListUnfoundCommand>(crimson::osd::OSD& osd);

template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::MarkUnfoundLostCommand>(crimson::osd::OSD& osd);

template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::ScrubCommand<true>,
               crimson::osd::OSD&, std::string_view>(crimson::osd::OSD& osd,
                                                    std::string_view&& name);
template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::ScrubCommand<false>,
               crimson::osd::OSD&, std::string_view>(crimson::osd::OSD& osd,
                                                    std::string_view&& name);

template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::ScheduleScrubCommand<true>,
               crimson::osd::OSD&, std::string_view>(crimson::osd::OSD& osd,
                                                    std::string_view&& name);
template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::ScheduleScrubCommand<false>,
               crimson::osd::OSD&, std::string_view>(crimson::osd::OSD& osd,
                                                    std::string_view&& name);

template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::ScrubMetricsCommand>(crimson::osd::OSD& osd);

template std::unique_ptr<AdminSocketHook>
make_asok_hook<crimson::admin::pg::ScrubDebugCommand>(crimson::osd::OSD& osd);

} // namespace crimson::admin
