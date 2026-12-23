// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <fmt/format.h>
#include <fmt/ostream.h>

#include "crimson/osd/osd_operations/recovery_subrequest.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/recovery_backend.h"
#include "crimson/osd/osd_connection_priv.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson {
  template <>
  struct EventBackendRegistry<osd::RecoverySubRequest> {
    static std::tuple<> get_backends() {
      return {};
    }
  };
}

SET_SUBSYS(osd);

namespace crimson::osd {

RecoverySubRequest::interruptible_future<>
RecoverySubRequest::with_pg_interruptible(
  ShardServices &shard_services, Ref<PG> pgref)
{
  LOG_PREFIX(RecoverySubRequest::with_pg_interruptible);
  DEBUGI("{}: {}", "RecoverySubRequest::with_pg", *this);

  // The primary relies on the order of what it sends to a replica. So these
  // take their place among the sub-ops of client writes: all that came before
  // is submitted to the store when they leave the stage process.
  //  - A removal does not get an answer, and the next message can be a write
  //    that creates the object again. So it keeps the stage until it is
  //    submitted. There can be one for each object of a scan at once, up to
  //    osd_backfill_scan_max, and a write behind them waits for all. The
  //    object infos that they read are cached: the scan has just read them.
  //  - A push must not overtake a removal. Clients cannot write to the object
  //    until the push is answered.
  //  - last_backfill must not get to the disk before the removals that it has
  //    passed: nobody would remove these objects after an interval change.
  // This is before the throttle, or RepRequest and others that need it could
  // wait in the stage for us.
  std::optional<RecoveryBackend::incoming_push_t> push;
  if (const auto type = m->get_type();
      !pgref->is_primary() &&
      (type == MSG_OSD_PG_PUSH ||
       type == MSG_OSD_PG_RECOVERY_DELETE ||
       type == MSG_OSD_PG_BACKFILL ||
       type == MSG_OSD_PG_BACKFILL_REMOVE)) {
    co_await this->template enter_stage<interruptor>(
      pgref->repop_pipeline.process);
    if (type == MSG_OSD_PG_BACKFILL_REMOVE) {
      if (pgref->can_discard_replica_op(*m)) {
        DEBUGI("{}: discarding", *this);
        co_return;
      }
      auto [committed] =
        co_await pgref->get_recovery_backend()->handle_backfill_remove(
          *boost::static_pointer_cast<MOSDPGBackfillRemove>(m));
      handle.exit();
      co_await interruptor::make_interruptible(std::move(committed));
      DEBUGI("{}: complete", *this);
      co_return;
    }
    if (type == MSG_OSD_PG_PUSH) {
      push.emplace(
        *pgref->get_recovery_backend(),
        *boost::static_pointer_cast<MOSDPGPush>(m));
    }
    handle.exit();
  }

  // skip throttle for backfill control messages to avoid deadlock:
  // OP_BACKFILL_FINISH/PROGRESS/ACK must not be throttled since
  // primary waits for finish_ack which can never arrive if stuck
  // in throttle queue when crimson_osd_scheduler_concurrency is set.
  // Only throttle actual data ops (push, pull, delete).
  const bool needs_throttle =
    m->get_type() != MSG_OSD_PG_BACKFILL &&
    m->get_type() != MSG_OSD_PG_SCAN &&
    m->get_type() != MSG_OSD_PG_PUSH_REPLY &&
    m->get_type() != MSG_OSD_PG_RECOVERY_DELETE_REPLY;

  std::optional<OperationThrottler::ThrottleReleaser> throttle;
  if (needs_throttle) {
    // use message priority matching classic OSD's PGRecoveryMsg::get_scheduler_class()
    // which calls priority_to_scheduler_class(op->get_req()->get_priority())
    auto recovery_prio = static_cast<int>(m->get_priority());
    auto kclass = (recovery_prio >= PeeringState::recovery_msg_priority_t::DEGRADED)
      ? SchedulerClass::background_recovery
      : SchedulerClass::background_best_effort;
    auto releaser = co_await interruptor::make_interruptible(
      shard_services.get_throttle(
        scheduler::params_t{
          std::max<int>(pgref->get_average_object_size(), 1),
          static_cast<unsigned>(recovery_prio),
          0,
          kclass},
        scheduler::throttle_level_t::leaf));
    throttle.emplace(std::move(releaser));
  }
  co_await pgref->get_recovery_backend()->handle_recovery_op(
    m, get_remote_connection());
  DEBUGI("{}: complete", *this);
  co_await interruptor::make_interruptible(handle.complete());
  // throttle destructs here -> release_throttle()
}

seastar::future<> RecoverySubRequest::with_pg(
  ShardServices &shard_services, Ref<PG> pgref)
{
  track_event<StartEvent>();
  IRef opref = this;
  return interruptor::with_interruption([this, pgref, &shard_services] {
    return with_pg_interruptible(shard_services, pgref);
  }, [](std::exception_ptr) {
    return seastar::now();
  }, pgref, pgref->get_osdmap_epoch()).finally([this, opref=std::move(opref), pgref] {
    logger().debug("{}: exit", *this);
    track_event<CompletionEvent>();
    handle.exit();
  });
}

ConnectionPipeline &RecoverySubRequest::get_connection_pipeline()
{
  return get_osd_priv(&get_local_connection()
         ).peering_request_conn_pipeline;
}

PerShardPipeline &RecoverySubRequest::get_pershard_pipeline(
    ShardServices &shard_services)
{
  return shard_services.get_peering_request_pipeline();
}

}
