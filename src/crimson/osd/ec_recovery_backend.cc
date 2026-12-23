// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 smarttab expandtab

#include <utility>

#include <fmt/format.h>
#include <fmt/ostream.h>
#include <seastar/core/future.hh>
#include <seastar/core/do_with.hh>
#include <seastar/util/later.hh>

#include "crimson/common/coroutine.h"
#include "crimson/osd/ec_backend.h"
#include "crimson/osd/ec_recovery_backend.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/pg_backend.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "msg/Message.h"
#include "osd/osd_types_fmt.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

ECRecoveryBackend::ECRecoveryBackend(
  crimson::osd::PG& pg,
  crimson::osd::ShardServices& shard_services,
  crimson::os::CollectionRef coll,
  ECBackend* backend)
: ::crimson::osd::RecoveryBackend(pg, shard_services, coll, pg.get_store_index(), backend),
  ::ECCommon::RecoveryBackend(
    shard_services.get_cct(),
    coll->get_cid(),
    backend->ec_impl,
    backend->sinfo,
    backend->read_pipeline,
    &pg)
{}

RecoveryBackend::interruptible_future<>
ECRecoveryBackend::recover_object(
  const hobject_t& soid,
  eversion_t need)
{
  logger().debug("{}: {}, {}", __func__, soid, need);
  // always add_recovering(soid) before recover_object(soid)
  assert(is_recovering(soid));
  return pg.obc_loader.with_obc<RWState::RWREAD>(soid,
    [this, soid, need](auto head, auto obc) -> interruptible_future<> {
    logger().debug("recover_object: loaded obc: {}", obc->obs.oi.soid);
    if (soid.is_snap() && pg.is_missing_object(soid.get_head())) {
      // The primary has lost the head since this recovery was started, so the
      // snap set we have is empty. The push would tell the target that the
      // clone belongs to no snap, and the clone would never be trimmed there.
      // All callers recover the head first when they try again.
      logger().debug("recover_object: the head of {} is missing", soid);
      pg.get_recovery_handler()->abandon_recovery(soid);
      return interruptor::now();
    }
    if (!obc->obs.exists && !pg.is_missing_object(soid)) {
      if (is_lost_on_primary(soid)) {
	logger().error("recover_object: the primary has no copy of {}", soid);
	on_load_failure(soid, need);
	return interruptor::now();
      }
      logger().debug("recover_object: {} has been deleted", soid);
      return recover_deleted_by_client(soid, need);
    }
    auto& recovery_waiter = get_recovering(soid);
    recovery_waiter.obc = obc;
    recovery_waiter.obc->wait_recovery_read();
    // An async recovery target may have missed another write while we waited
    // for the lock. What we push is the object as it is now.
    const eversion_t version = pg.is_missing_object(soid)
      ? need : std::max(need, obc->obs.oi.version);
    // The recovery only starts here. Its end, successful or not, is the end
    // of what we return, so that the lock keeps writes away until then: a
    // write between the reads and the push would be undone on the target.
    // The recovery may end before continue_recovery_op() returns, and
    // recovery_waiter and the recovery op are gone then.
    auto recovered = recovery_waiter.wait_for_recovered();
    assert(!recovery_ops.count(soid));
    auto& op = recovery_ops[soid];
    op = ECCommon::RecoveryBackend::recover_object(soid, version, head, obc);
    assert(soid == op.hoid);
    if (op.missing_on.empty()) {
      logger().debug("recover_object: no shard misses {} any more", soid);
      recovery_ops.erase(soid);
      pg.get_recovery_handler()->abandon_recovery(soid);
      return interruptor::now();
    }
    RecoveryMessages m;
    continue_recovery_op(op, &m);
    dispatch_recovery_messages(m, pg.get_recovery_op_priority());
    return interruptor::make_interruptible(std::move(recovered));
  }, /* resolve_clone = */ false).handle_error_interruptible(
    crimson::osd::PG::load_obc_ertr::all_same_way([this, soid, need](auto& code) {
    logger().error("recover_object saw error code {} for the primary's own "
                   "copy of {}", code, soid);
    on_load_failure(soid, need);
    return seastar::now();
  }));
}

void ECRecoveryBackend::on_load_failure(
  const hobject_t& soid,
  eversion_t need)
{
  hobject_t bad = soid;
  if (soid.is_snap()) {
    // The head is loaded before the clone, and only if that works the clone.
    // The recovery of another clone may have been here before us.
    const auto head = pg.obc_registry.maybe_get_cached_obc(soid.get_head());
    if (!head || !head->is_loaded() ||
	pg.is_missing_object(soid.get_head())) {
      bad = soid.get_head();
      // If neither the log nor a missing set knows it, the version of the
      // clone does: it is older, and any copy of the head will be accepted.
      need = get_known_version(bad).value_or(need);
    }
  }
  // From now on the primary has no copy of the object. Without this the obc
  // would fail for the rest of the interval. Client requests can wait for its
  // lock: they check for missing objects again when they have it.
  if (auto obc = pg.obc_registry.get_cached_obc(bad).first; !obc->is_loaded()) {
    obc->set_does_not_exist();
  }
  if (!pg.is_missing_object(bad)) {
    pg.get_peering_state().force_object_missing(
      pg.get_pg_whoami(), bad, need);
  }
  pg.get_recovery_handler()->abandon_recovery(soid);
}

void ECRecoveryBackend::check_recovery_sources(const OSDMapRef& newmap)
{
  // Recovery also reads from shards that are not in the acting set, and the
  // interval goes on when one of these goes down.
  read_pipeline.check_recovery_sources(
    newmap,
    [this](const hobject_t& soid) {
      // cancel_pull() has ended the attempt, and it is made again
      recovery_ops.erase(soid);
    },
    [this](const ECCommon::ReadOp& op) {
      finish_read_later(op.tid);
    });
}

void ECRecoveryBackend::finish_read_later(ceph_tid_t tid)
{
  const epoch_t epoch = pg.get_osdmap_epoch();
  gate.dispatch_in_background("finish_read_later", pg,
    [tid, epoch, pgref=Ref<PG>{&pg}, this]() mutable {
    // The caller goes through the reads, and handles a new osdmap.
    return seastar::yield().then(
      [tid, epoch, pgref=std::move(pgref), this]() mutable {
      return interruptor::with_interruption([tid, epoch, this]
        -> interruptible_future<> {
	auto& reads = read_pipeline.tid_to_read_map;
	if (auto it = reads.find(tid);
	    !pg.has_reset_since(epoch) && it != reads.end()) {
	  // the objects of this read that do not need the lost source
	  read_pipeline.complete_read_op(std::move(it->second));
	}
	return seastar::now();
      }, [](std::exception_ptr) {
	return seastar::now();
      }, pgref, epoch);
    });
  });
}

void ECRecoveryBackend::commit_txn_send_replies(
  ceph::os::Transaction&& txn,
  std::map<int, MOSDPGPushReply*> replies)
{
  // the replies come with one reference each, which is ours
  std::map<int, Ref<MOSDPGPushReply>> to_send;
  for (auto& [osd, msg] : replies) {
    to_send.emplace(osd, Ref<MOSDPGPushReply>{msg, false});
  }
  const epoch_t epoch = pg.get_osdmap_epoch();
  const auto recovered = std::exchange(recovered_version, std::nullopt);
  // what is durable once txn is
  const eversion_t last_complete = pg.get_info().last_complete;
  auto committed = crimson::os::with_store_do_transaction(
    shard_services.get_store(pg.get_store_index()),
    crimson::osd::RecoveryBackend::coll,
    std::move(txn));
  // this can write the PG info too, so only after txn
  if (recovered && pg.is_primary()) {
    pg.publish_stats_to_osd();
  }
  gate.dispatch_in_background("commit_txn_send_replies", pg,
    [committed=std::move(committed), to_send=std::move(to_send), epoch,
     recovered, last_complete, pgref=Ref<PG>{&pg}, this]() mutable {
    return std::move(committed).then([] {
      // Some stores commit at once, and we would still be in the interruption
      // context of our caller, which must not be nested with the one below.
      return seastar::yield();
    }).then([to_send=std::move(to_send), epoch, recovered, last_complete,
	     pgref=std::move(pgref), this]() mutable {
      return interruptor::with_interruption(
	[to_send=std::move(to_send), epoch, recovered, last_complete,
	 this]() mutable {
	return after_commit(
	  std::move(to_send), epoch, recovered, last_complete);
      }, [](std::exception_ptr) {
	return seastar::now();
      }, pgref, epoch).finally([pgref] {});
    });
  });
}

RecoveryBackend::interruptible_future<>
ECRecoveryBackend::after_commit(
  std::map<int, Ref<MOSDPGPushReply>> to_send,
  epoch_t epoch,
  std::optional<eversion_t> recovered,
  eversion_t last_complete)
{
  if (pg.has_reset_since(epoch)) {
    // The recovery these replies belong to ended with the interval.
    logger().debug("{}: dropping the replies of epoch {}", __func__, epoch);
    return seastar::now();
  }
  if (recovered) {
    // a scrub of this shard can wait for the object to be durable
    pg.scrubber.on_log_update(*recovered);
    pg.get_recovery_handler()->_committed_pushed_object(epoch, last_complete);
  }
  // All replies are for the primary. If that is not us, it can still be on
  // this OSD, with another shard of the PG.
  decltype(to_send)::node_type own;
  if (const auto whoami = get_parent()->whoami_shard();
      whoami == get_parent()->primary_shard()) {
    own = to_send.extract(whoami.osd);
  }
  // A plain loop: seastar::do_for_each() moves on in a later task when
  // the reactor needs to preempt, and would then go on with iterators
  // into to_send, which goes when we return.
  for (auto& [osd, msg] : to_send) {
    std::ignore = pg.get_shard_services().send_to_osd(
      osd,
      MessageURef{msg.detach()},
      pg.get_osdmap_epoch());
  }
  if (own) {
    return handle_push_reply(std::move(own.mapped()));
  }
  return seastar::now();
}

void ECRecoveryBackend::maybe_load_obc(
  const std::map<std::string, ceph::bufferlist, std::less<>>& raw_attrs,
  RecoveryOp &op)
{
  logger().debug("{}", __func__);
  ceph_assert(op.obc);
  // attrs only reference the origin bufferlist (decode from
  // ECSubReadReply message) whose size is much greater than attrs
  // in recovery. If obc cache it (get_obc maybe cache the attr),
  // this causes the whole origin bufferlist would not be free
  // until obc is evicted from obc cache. So rebuild the
  // bufferlist before cache it.
  for (std::map<std::string, ceph::bufferlist>::iterator it = op.xattrs.begin();
       it != op.xattrs.end();
       ++it) {
    it->second.rebuild();
  }
  // Need to remove ECUtil::get_hinfo_key() since it should not leak out
  // of the backend (see bug #12983)
  std::map<std::string, ceph::bufferlist, std::less<>> sanitized_attrs(op.xattrs);
  sanitized_attrs.erase(ECUtil::get_hinfo_key());
  if (auto maybe_decoded = backend->decode_metadata2(op.hoid, sanitized_attrs);
      maybe_decoded.has_value()) {
    pg.obc_loader.load_obc(op.obc, std::move(*maybe_decoded));
  } else {
    ceph_abort_msg("cannot decode obc from attrs");
  }
  op.obc->obs.oi.decode(op.xattrs.at(OI_ATTR));
  ceph_assert(op.obc->obs.oi.soid == op.hoid);

  auto ss_attr_iter = op.xattrs.find(SS_ATTR);
  if (ss_attr_iter != op.xattrs.end()) {
    if (!op.obc->ssc) {
      op.obc->ssc = new crimson::osd::SnapSetContext(
        op.hoid.get_snapdir());
    }
    try {
      op.obc->ssc->snapset = SnapSet(ss_attr_iter->second);
      op.obc->ssc->exists = true;
    } catch (const buffer::error&) {
      logger().warn("unable to decode SnapSet");
      ceph_abort_msg("undecodable SnapSet during recovery");
    }
  }
#if 0
  pull_info.recovery_info.oi = obc->obs.oi;
  if (pull_info.recovery_info.soid.snap &&
      pull_info.recovery_info.soid.snap < CEPH_NOSNAP) {
      recalc_subsets(pull_info.recovery_info,
                     pull_info.obc->ssc);
  }
  return crimson::osd::PG::load_obc_ertr::now();
#endif

  op.recovery_info.size = op.obc->obs.oi.size;
  op.recovery_info.oi = op.obc->obs.oi;
  ceph_assert(op.obc->is_valid());
  logger().debug("{}: filled obc. oi.size={}", __func__, op.obc->obs.oi.size);
}

void ECRecoveryBackend::on_local_recover(
  const hobject_t& soid,
  const ObjectRecoveryInfo& recovery_info,
  bool is_delete,
  ceph::os::Transaction& t)
{
  pg.get_recovery_handler()->on_local_recover(
    soid, recovery_info, is_delete, t);
  ceph_assert(!recovered_version);
  recovered_version = recovery_info.version;
}

RecoveryBackend::interruptible_future<>
ECRecoveryBackend::handle_push(
  Ref<MOSDPGPush> m)
{
  logger().debug("{}: {}", __func__, *m);
  for (const auto& push_op : m->pushes) {
    // Each push has its own transaction and reply. The transaction of the
    // push that completes an object has the PG info of that moment, see
    // PGRecovery::on_local_recover(): it is submitted, by
    // dispatch_recovery_messages(), before anything here can wait.
    RecoveryMessages rm;
    auto apply = [&] {
      handle_recovery_push(push_op, &rm, m->is_repair);
      dispatch_recovery_messages(rm, m->get_priority());
    };
    if (push_op.soid.is_snap() &&
	push_op.after_progress.data_complete &&
	push_op.after_progress.omap_complete) {
      co_await interruptor::async([&] {
	pg.get_recovery_handler()->update_snap_mapper(
	  push_op.soid, push_op.recovery_info, false, rm.t);
	apply();
      });
    } else {
      apply();
    }
  }
}

RecoveryBackend::interruptible_future<>
ECRecoveryBackend::handle_push_reply(
  Ref<MOSDPGPushReply> m)
{
  logger().debug("{}: {}", __func__, *m);
  RecoveryMessages rm;
  for (const auto& push_reply_op : m->replies) {
    handle_recovery_push_reply(push_reply_op, m->from, &rm);
  }
  dispatch_recovery_messages(rm, m->get_priority());
  return seastar::now();
}

RecoveryBackend::interruptible_future<>
ECRecoveryBackend::handle_recovery_op(
  Ref<MOSDFastDispatchOp> m,
  crimson::net::ConnectionXcoreRef conn)
{
  if (pg.can_discard_replica_op(*m)) {
    logger().debug("{}: discarding {}", __func__, *m);
    return seastar::now();
  }
  switch (m->get_header().type) {
  case MSG_OSD_PG_PUSH:
    return handle_push(boost::static_pointer_cast<MOSDPGPush>(m));
  case MSG_OSD_PG_PUSH_REPLY:
    return handle_push_reply(
      boost::static_pointer_cast<MOSDPGPushReply>(m));
  default:
    // delegate backfill messages to parent class
    return ::crimson::osd::RecoveryBackend::handle_recovery_op(std::move(m), conn);
  }
}

} // namespace crimson::osd
