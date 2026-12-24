// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "ecrep_request.h"

#include "common/Formatter.h"

#include "crimson/osd/osd.h"
#include "crimson/osd/osd_connection_priv.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/osd/pg.h"
#include "osd/PeeringState.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

void ECRepRequest::print(std::ostream& os) const
{
  os << "ECRepRequest("
     << ")";
}

void ECRepRequest::dump_detail(Formatter *f) const
{
#if 0
  f->open_object_section("ECRepRequest");
  f->dump_stream("req_tid") << req->get_tid();
  f->dump_stream("pgid") << get_pgid();
  f->dump_unsigned("map_epoch", req->get_map_epoch());
  f->dump_unsigned("min_epoch", req->get_min_epoch());
  f->close_section();
#endif
}

ConnectionPipeline &ECRepRequest::get_connection_pipeline()
{
  return get_osd_priv(&get_local_connection()
         ).replicated_request_conn_pipeline;
}

PerShardPipeline &ECRepRequest::get_pershard_pipeline(
  ShardServices &shard_services)
{
  return shard_services.get_replicated_request_pipeline();
}

// from https://en.cppreference.com/w/cpp/utility/variant/visit
// helper type for the visitor #4
template<class... Ts>
struct overloaded : Ts... { using Ts::operator()...; };
// explicit deduction guide (not needed as of C++20)
template<class... Ts>
overloaded(Ts...) -> overloaded<Ts...>;

ECRepRequest::interruptible_future<bool>
ECRepRequest::wait_and_check_stale(Ref<PG> pg)
{
  // with_interruption() already drops a message sent before the interval the
  // PG is in: to apply a sub-write then would add an entry to a log that
  // peering has settled. It does not know about messages from an osd that is
  // down, nor about a peering reset, so those are checked here.
  co_await interruptor::make_interruptible(this->template with_blocking_event<
    PG_OSDMapGate::OSDMapBlocker::BlockingEvent
    >([this, pg](auto &&trigger) {
      return pg->osdmap_gate.wait_for_map(std::move(trigger), get_epoch());
    }));
  const bool stale = std::visit([&pg](const auto& m) {
    return pg->can_discard_replica_op(*m);
  }, req);
  if (stale) {
    logger().debug("{}: dropping a message of epoch {}, from before the "
		   "last peering reset or from an osd that is down",
		   *this, get_epoch_sent_at());
  }
  co_return stale;
}

ECRepRequest::interruptible_future<>
ECRepRequest::with_pg_interruptible(
  ShardServices &shard_services, Ref<PG> pg,
  ECBackend *ec_backend)
{
  // only throttle write/read ops -- replies must never be throttled
  // to avoid deadlock with the ops waiting for those replies
  int cost = 1; // irrelevant for immediate class
  unsigned prio = 0;
  bool needs_throttle = false;
  SchedulerClass klass = SchedulerClass::immediate;

  if (auto* write = std::get_if<Ref<MOSDECSubOpWrite>>(&req)) {
    co_await with_write(shard_services, pg, ec_backend, *write);
    co_return;
  }
  auto earlier_writes = seastar::now();
  std::optional<ECBackend::pending_sub_op_t> unread_op;
  if (auto* read = std::get_if<Ref<MOSDECSubOpRead>>(&req)) {
    // Both now, in the order of arrival: no later sub-write counts, and those
    // wait for this sub-read.
    earlier_writes = ec_backend->wait_for_sub_writes((*read)->op);
    unread_op.emplace(*ec_backend, (*read)->op);
  }
  if (co_await wait_and_check_stale(pg)) {
    co_return;
  }
  if (auto* read = std::get_if<Ref<MOSDECSubOpRead>>(&req)) {
    // The primary waits until the shards of the acting set have activated, but
    // not for a stray that it recovers objects from. The message that makes
    // the stray undo its divergent writes is just ahead of this one, or still
    // behind it in the pipelines: until that is in the store, the objects have
    // what the PG has given up.
    if (!pg->is_peered()) {
      logger().debug("{}: waiting until this shard has activated", *this);
    }
    co_await interruptor::make_interruptible(this->template with_blocking_event<
      PGActivationBlocker::BlockingEvent
      >([pg](auto &&trigger) {
	return pg->wait_for_peered_blocker.wait(std::move(trigger));
      }));
    // Without the throttle: those writes need it too.
    co_await interruptor::make_interruptible(std::move(earlier_writes));
    // EC reads: distinguish client vs recovery generated via priority
    // matching classic: priority_to_scheduler_class for recovery EC reads
    cost = std::max<int>((*read)->get_cost(), 1);
    prio = static_cast<unsigned>((*read)->get_priority());
    if (static_cast<int>(prio) <=
         PeeringState::recovery_msg_priority_t::FORCED) {
      // recovery-generated EC read
      klass = (static_cast<int>(prio) >=
	        PeeringState::recovery_msg_priority_t::DEGRADED)
	      ? SchedulerClass::background_recovery
	      : SchedulerClass::background_best_effort;
    } else {
      // client-generated EC read → immediate
      klass = SchedulerClass::immediate;
    }
    needs_throttle = true;
  }

  std::optional<OperationThrottler::ThrottleReleaser> throttle;
  if (needs_throttle) {
    auto releaser = co_await interruptor::make_interruptible(
      shard_services.get_throttle(
        scheduler::params_t{
          cost,
          prio,
          0,
          klass},
        scheduler::throttle_level_t::leaf));
    throttle.emplace(std::move(releaser));
  }
  co_await std::visit(overloaded{
    [] (Ref<MOSDECSubOpWrite>) -> interruptible_future<> {
      ceph_abort_msg("handled by with_write()");
    },
    [pg] (Ref<MOSDECSubOpWriteReply> concrete_req) {
      return pg->handle_rep_write_reply(std::move(concrete_req));
    },
    [pg] (Ref<MOSDECSubOpRead> concrete_req) {
      return pg->handle_rep_read_op(std::move(concrete_req));
    },
    [ec_backend] (Ref<MOSDECSubOpReadReply> concrete_req) {
      return ec_backend->handle_rep_read_reply(
        std::move(concrete_req)
      ).handle_error_interruptible(
        crimson::ct_error::assert_all("unexpected error"));
    }}, req);
  // throttle destructs here if set
}

ECRepRequest::interruptible_future<>
ECRepRequest::with_write(
  ShardServices &shard_services, Ref<PG> pg,
  ECBackend *ec_backend,
  Ref<MOSDECSubOpWrite> m)
{
  auto earlier_reads = ec_backend->wait_for_sub_reads(m->op);
  // from here on, sub-reads of the object wait for this sub-write
  ECBackend::pending_sub_op_t uncommitted_write{*ec_backend, m->op};
  // handle_rep_write_op() can wait for the snap mapper. Hold the PG's
  // process stage until the sub-write is in the log, as RepRequest does,
  // so the sub-writes and MOSDPGUpdateLogMissing reach the log in the
  // order they arrive. Take the throttle after it, or it could reorder
  // them.
  co_await this->template enter_stage<interruptor>(pg->repop_pipeline.process);
  if (co_await wait_and_check_stale(pg)) {
    co_return;
  }
  // Without the throttle: those reads need it too.
  co_await interruptor::make_interruptible(std::move(earlier_reads));
  // classic OSD uses SchedulerClass::immediate for EC write sub-ops
  // immediate bypasses mClock and goes directly to high_priority queue
  auto throttle = co_await interruptor::make_interruptible(
    shard_services.get_throttle(
      scheduler::params_t{
        1, // irrelevant for immediate class
        static_cast<unsigned>(m->get_priority()),
        0,
        SchedulerClass::immediate},
      scheduler::throttle_level_t::leaf));
  auto [committed, reply] = co_await pg->handle_rep_write_op(std::move(m));
  // Transitions from OrderedExclusive->OrderedConcurrent cannot block
  this->enter_stage_sync(pg->repop_pipeline.wait_commit);
  co_await std::move(committed);
  uncommitted_write.release();
  // the replies leave in the order of the sub-writes, as RepRequest's do
  co_await this->template enter_stage<interruptor>(
    pg->repop_pipeline.send_reply);
  logger().debug("{}: sending reply", *this);
  co_await interruptor::make_interruptible(
    pg->get_shard_services().send_to_osd(
      pg->get_primary().osd, std::move(reply), pg->get_osdmap_epoch()));
  // throttle destructs here -> release_throttle()
}

seastar::future<> ECRepRequest::with_pg(
  ShardServices &shard_services, Ref<PG> pg)
{
  logger().debug("{}: ECRepRequest::with_pg", *this);

  IRef ref = this;
  // The epoch of the message, not that of the PG: when the PG still has to
  // enter the interval of the message, doing so must not interrupt the wait
  // for its map in wait_and_check_stale().
  return interruptor::with_interruption(
    [this, pg, ec_backend=dynamic_cast<ECBackend*>(&pg->get_backend()), &shard_services] {
    assert(ec_backend);
    return  with_pg_interruptible(shard_services, pg, ec_backend);
  }, [ref, this](std::exception_ptr) {
    logger().debug("{}: ECRepRequest::exception handling", *this);
    return seastar::now();
  }, pg, get_epoch_sent_at()
  ).finally([this, pg, ref]() mutable {
    // leave the PG's pipeline stages while the PG is still alive
    return handle.complete().finally([ref, pg=std::move(pg)] {});
  });
}

}

