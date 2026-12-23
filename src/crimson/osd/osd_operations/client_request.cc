// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include <algorithm>

#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"

#include "crimson/common/coroutine.h"
#include "crimson/common/exception.h"
#include "crimson/common/log.h"
#include "crimson/osd/exceptions.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/osd.h"
#include "common/Formatter.h"
#include "crimson/osd/osd_operation_external_tracking.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/osd_connection_priv.h"
#include "osd/object_state_fmt.h"
#include "osd/osd_perf_counters.h"

SET_SUBSYS(osd);

namespace crimson::osd {


void ClientRequest::Orderer::requeue(Ref<PG> pg)
{
  LOG_PREFIX(ClientRequest::Orderer::requeue);
  std::list<ClientRequest*> to_requeue;
  for (auto &req : list) {
    to_requeue.emplace_back(&req);
  }
  // Client requests might be destroyed in the following
  // iteration leading to short lived dangling pointers
  // to those requests, but this doesn't hurt as we won't
  // dereference those dangling pointers.
  for (auto req: to_requeue) {
    DEBUGDPP("requeueing {}", *pg, *req);
    req->get_instance_handle()->cancel_admission(
      std::make_exception_ptr(crimson::common::actingset_changed(true)));
    req->reset_instance_handle();
    std::ignore = req->with_pg_process(pg);
  }
}

void ClientRequest::Orderer::clear_and_cancel(PG &pg, std::exception_ptr error)
{
  LOG_PREFIX(ClientRequest::Orderer::clear_and_cancel);
  for (auto i = list.begin(); i != list.end(); ) {
    auto &req = *i;
    DEBUGDPP("{}", pg, req);
    ++i;
    req.get_instance_handle()->cancel_admission(error);
    req.complete_request(pg);
  }
}

void ClientRequest::complete_request(PG &pg)
{
  track_event<CompletionEvent>();
  pg.client_request_orderer.remove_request(*this);
  on_complete.set_value();
}

ClientRequest::ClientRequest(
  ShardServices &_shard_services, crimson::net::ConnectionRef conn,
  Ref<MOSDOp> &&m)
  : RemoteOperation(std::move(conn)),
    shard_services(&_shard_services),
    m(std::move(m)),
    begin_time(std::chrono::steady_clock::now()),
    instance_handle(new instance_handle_t)
{}

ClientRequest::~ClientRequest()
{
  LOG_PREFIX(~ClientRequest);
  DEBUG("{}: destroying", *this);
}

void ClientRequest::print(std::ostream &lhs) const
{
  lhs << "m=[" << *m << "]";
}

void ClientRequest::dump_detail(Formatter *f) const
{
  LOG_PREFIX(ClientRequest::dump_detail);
  TRACE("{}: dumping", *this);
  std::apply([f] (auto... event) {
    (..., event.dump(f));
  }, tracking_events);
  std::apply([f] (auto... event) {
    (..., event.dump(f));
  }, get_instance_handle()->pg_tracking_events);
}

ConnectionPipeline &ClientRequest::get_connection_pipeline()
{
  return get_osd_priv(&get_local_connection()
         ).client_request_conn_pipeline;
}

void ClientRequest::correct_shard(const OSDMap &osdmap)
{
  LOG_PREFIX(ClientRequest::correct_shard);
  const auto &conn = get_local_connection();
  auto pgid = m->get_spg();
  if (!osdmap.correct_shard_from_peer(
        conn.get_features(), conn.peer_is_client(), &pgid)) {
    // The pool is gone, or it no longer has this shard: there is nothing to
    // correct. Such a request finds no PG, or one that is being deleted.
    DEBUG("{}: {} is not in e{}", *this, pgid, osdmap.get_epoch());
  } else if (pgid != m->get_spg()) {
    DEBUG("{}: is for {}", *this, pgid);
    m->set_spg(pgid);
  }
}

PerShardPipeline &ClientRequest::get_pershard_pipeline(
    ShardServices &shard_services)
{
  return shard_services.get_client_request_pipeline();
}

CommonPGPipeline &ClientRequest::client_pp(PG &pg)
{
  return pg.request_pg_pipeline;
}

std::optional<snapid_t> ClientRequest::snap_of_target_to_copy(
  const OSDOp& op) const
{
  const auto source = OpsExecuter::decode_copy_source(op);
  if (!source) {
    return std::nullopt;
  }
  const hobject_t target = m->get_hobj().get_head();
  const hobject_t src{
    source->oid, source->oloc.key, source->snapid, target.get_hash(),
    source->oloc.pool, source->oloc.nspace};
  if (!src.is_snap() || src.get_head() != target) {
    return std::nullopt;
  }
  return source->snapid;
}

bool ClientRequest::is_from_copy_from() const
{
  return m->get_source().is_osd();
}

bool ClientRequest::is_pg_op() const
{
  return std::any_of(
    begin(m->ops), end(m->ops),
    [](auto& op) { return ceph_osd_op_type_pg(op.op.op); });
}

// A damaged object is object_corrupted inside the OSD, which is EILSEQ. That
// tells it from other errors, so keep it until the reply is made. Clients know
// EIO for it, as from the classic OSD.
static int to_client_result(int result)
{
  return result == -EILSEQ ? -EIO : result;
}

// For a replica that gets a balanced or localized read. Its copy is damaged, but
// that of the primary can be good, so the primary has to answer. The client
// then does not hear of the damage.
static void report_damaged_replica(PG& pg, const hobject_t& oid)
{
  pg.get_clog_error() << pg.get_pgid() << " cannot read " << oid
		      << " from this replica, leaving it to the primary";
}

// The primary has nobody to leave the request to: the client gets EIO. What is
// damaged can also be a clone that the request copies to the object.
static void report_damaged_primary(PG& pg, const hobject_t& oid)
{
  pg.get_clog_error() << pg.get_pgid() << " a request for " << oid
		      << " found damaged data or metadata on the primary";
}

ClientRequest::interruptible_future<>
ClientRequest::reply_op_error(const Ref<PG>& pg, int err)
{
  LOG_PREFIX(ClientRequest::reply_op_error);
  err = to_client_result(err);
  DEBUGDPP("{}: replying with error {}", *pg, *this, err);
  auto reply = crimson::make_message<MOSDOpReply>(
    m.get(), err, pg->get_osdmap_epoch(),
    m->get_flags() & (CEPH_OSD_FLAG_ACK|CEPH_OSD_FLAG_ONDISK),
    !m->has_flag(CEPH_OSD_FLAG_RETURNVEC));
  reply->set_reply_versions(eversion_t(), 0);
  reply->set_op_returns(std::vector<pg_log_op_return_item_t>{});

  // A client resends an op rejected with EAGAIN at once, based on its own
  // osdmap. If ours is newer, send it first: it may tell the client to hold
  // the op instead, e.g. once the pool is marked full because the store
  // here is (see OpsExecuter::do_execute_op()). Otherwise the client may
  // never learn of it, and resend the op for ever.
  auto share_map = seastar::now();
  if (err == -EAGAIN && m->get_map_epoch() < pg->get_osdmap_epoch()) {
    DEBUGDPP("{}: client osdmap e{} is older than e{}, sending it maps",
             *pg, *this, m->get_map_epoch(), pg->get_osdmap_epoch());
    share_map = shard_services->send_incremental_map(
      std::ref(get_foreign_connection()), m->get_map_epoch());
  }
  // TODO: gate the crosscore sending
  return interruptor::make_interruptible(
    std::move(share_map)
  ).then_interruptible([this, reply = std::move(reply)]() mutable {
    return interruptor::make_interruptible(
      get_foreign_connection().send_with_throttling(std::move(reply)));
  });
}

ClientRequest::interruptible_future<>
ClientRequest::wait_for_readable(instance_handle_t &ihref, PG &pg)
{
  LOG_PREFIX(ClientRequest::wait_for_readable);
  while (!pg.check_readable()) {
    DEBUGDPP("{}: waiting", pg, *this);
    co_await interruptor::make_interruptible(
      ihref.enter_blocker(
        *this,
        pg.wait_for_readable_blocker,
        &decltype(pg.wait_for_readable_blocker)::wait));
  }
}

ClientRequest::interruptible_future<> ClientRequest::with_pg_process_interruptible(
  Ref<PG> pgref, const unsigned this_instance_id, instance_handle_t &ihref)
{
  LOG_PREFIX(ClientRequest::with_pg_process);
  DEBUGDPP(
    "{}: same_interval_since: {}",
    *pgref, *this, pgref->get_interval_start_epoch());

  DEBUGDPP("{} start", *pgref, *this);
  PG &pg = *pgref;

  // The admission turn was registered before releasing the shard pipeline.
  // Do not hold that pipeline while waiting for PG readiness or a slot.
  co_await interruptor::make_interruptible(ihref.handle.complete());

  // wait until the pg can serve the op before taking a slot, so ops on a pg
  // that is still peering do not hold slots that other pgs need.  These
  // waits are repeated in wait_pg_ready, in case the pg changes again
  // before the op gets there.
  co_await interruptor::make_interruptible(
    ihref.enter_blocker(
      *this, pg.osdmap_gate, &decltype(pg.osdmap_gate)::wait_for_map,
      m->get_min_epoch(), nullptr));
  if (pg.can_discard_op(*m)) {
    co_await interruptor::make_interruptible(
      shard_services->send_incremental_map(
        std::ref(get_foreign_connection()), m->get_map_epoch()));
    co_return;
  }
  co_await interruptor::make_interruptible(
    ihref.enter_blocker(
      *this,
      pg.wait_for_active_blocker,
      &decltype(pg.wait_for_active_blocker)::wait));
  if (pg.is_primary()) {
    co_await wait_for_readable(ihref, pg);
  }

  int cost  = std::max<int>(m->get_cost(), 1);
  unsigned prio  = m->get_priority();
  uint64_t owner = m->get_source().num();

  // Same-object requests enter throttle admission in arrival order. A
  // successor must not take a slot and then wait for its predecessor.
  co_await interruptor::make_interruptible(ihref.admission_ready.get_future());
  ihref.admission_abort.check();

  // admit in QoS order, then HOLD the slot for the op's lifetime
  // (its destructor releases concurrency capacity). Take it before entering
  // wait_pg_ready: ops leave that phase in the order they entered it, so an
  // op admitted inside it could wait for an earlier op still waiting for
  // a slot.
  std::optional<OperationThrottler::ThrottleReleaser> throttle;
  if (!is_from_copy_from()) {
    auto slot = co_await interruptor::make_interruptible(
      shard_services->get_throttle(
	scheduler::params_t{cost, prio, owner, SchedulerClass::client},
	scheduler::throttle_level_t::foreground, &ihref.admission_abort));
    throttle.emplace(std::move(slot));
  }

  ihref.admission_abort.check();

  DEBUGDPP("{}.{}: entering wait_pg_ready stage",
	   *pgref, *this, this_instance_id);
  // The shard pipeline has been released, so there is no exit barrier
  // to drain and entering OrderedConcurrent wait_pg_ready cannot block.
  ihref.enter_stage_sync(client_pp(pg).wait_pg_ready, *this);

  if (pg.can_discard_op(*m)) {
    co_await interruptor::make_interruptible(
      shard_services->send_incremental_map(
	std::ref(get_foreign_connection()), m->get_map_epoch()
      ));
    DEBUGDPP("{}: discarding {}", *pgref, *this, this_instance_id);
    co_return;
  }

  auto map_epoch = co_await interruptor::make_interruptible(
    ihref.enter_blocker(
      *this, pg.osdmap_gate, &decltype(pg.osdmap_gate)::wait_for_map,
      m->get_min_epoch(), nullptr));

  DEBUGDPP("{}.{}: waited for epoch {}, waiting for active",
	   pg, *this, this_instance_id, map_epoch);
  co_await interruptor::make_interruptible(
    ihref.enter_blocker(
      *this,
      pg.wait_for_active_blocker,
      &decltype(pg.wait_for_active_blocker)::wait));

  DEBUGDPP("{}.{}: waited for active, entering get_obc stage ",
           pg, *this, this_instance_id);

  co_await ihref.enter_stage<interruptor>(client_pp(pg).get_obc, *this);

  DEBUGDPP("{}.{}: entered get_obc stage", pg, *this, this_instance_id);

  if (int res = op_info.set_from_op(&*m, *pg.get_osdmap());
      res != 0) {
    co_await reply_op_error(pgref, res);
    co_return;
  }

  // Only the primary can order a read with the writes, so a client must not
  // leave it open where the read goes. Refuse it wherever it went.
  if (m->has_flag(CEPH_OSD_FLAGS_DIRECT_READ) && op_info.rwordered()) {
    DEBUGDPP("{}.{}: balanced or localized read with rwordered",
	     pg, *this, this_instance_id);
    co_await reply_op_error(pgref, -EINVAL);
    co_return;
  }

  if (pg.is_primary()) {
    co_await wait_for_readable(ihref, pg);
  } else {
    // primary can handle both normal ops and balanced reads
    if (is_misdirected_replica_read(pg)) {
      DEBUGDPP("{}.{}: dropping misdirected op",
	       pg, *this, this_instance_id);
      co_return;
    }

    pg.get_perf_logger().inc(l_osd_replica_read);
    if (!pg.check_readable()) {
      DEBUGDPP("{}.{}: the read lease has run out, bouncing to primary",
	       pg, *this, this_instance_id);
      co_await reply_op_error(pgref, -EAGAIN);
      co_return;
    } else if (pg.is_missing_head_and_clones(m->get_hobj())) {
      DEBUGDPP("{}.{}: {} possibly missing head or clone object on replica,"
               " bouncing to primary",
               pg, *this, this_instance_id, m->get_hobj());
      pg.get_perf_logger().inc(l_osd_replica_read_redirect_missing);
      co_await reply_op_error(pgref, -EAGAIN);
      co_return;
    } else if (!pg.get_peering_state().can_serve_read(m->get_hobj())) {
      // Note: can_serve_read checks for writes on the head object
      //       as writes can only occur to head.
      DEBUGDPP("{}.{}: unstable write on replica, bouncing to primary",
	       pg, *this, this_instance_id);
      pg.get_perf_logger().inc(l_osd_replica_read_redirect_conflict);
      co_await reply_op_error(pgref, -EAGAIN);
      co_return;
    } else if (op_info.is_primary_only()) {
      // some requests such as watch/notify/notify_ack can only be handled by the primary,
      // fail these with EAGAIN to get the client to retry against the primary.
      DEBUGDPP("{}.{}: op must be processed by primary, bouncing to primary",
	       pg, *this, this_instance_id);
      co_await reply_op_error(pgref, -EAGAIN);
      co_return;
    } else {
      DEBUGDPP("{}.{}: serving replica read on oid {}",
	       pg, *this, this_instance_id, m->get_hobj());
      pg.get_perf_logger().inc(l_osd_replica_read_served);
    }
  }

  // A clone never changes, and of the snapdir one can only get the list of
  // the clones.
  const auto snapid = m->get_snapid();
  if (!is_pg_op() &&
      ((op_info.may_write() && snapid != CEPH_NOSNAP) ||
       (snapid == CEPH_SNAPDIR &&
	std::ranges::any_of(m->ops, [](const auto &osd_op) {
	  return osd_op.op.op != CEPH_OSD_OP_LIST_SNAPS;
	})))) {
    DEBUGDPP("{}.{}: not valid for snap {}",
	     pg, *this, this_instance_id, snapid);
    co_await reply_op_error(pgref, -EINVAL);
    co_return;
  }

  if (const uint64_t max_size =
	crimson::common::local_conf()->osd_max_write_size << 20;
      op_info.may_write() && max_size && m->get_data_len() > max_size) {
    ERRORDPP("{}.{}: {} bytes are more than osd_max_write_size {}",
	     pg, *this, this_instance_id, m->get_data_len(), max_size);
    co_await reply_op_error(pgref, -OSD_WRITETOOBIG);
    co_return;
  }

  DEBUGDPP("{}.{}: pg active, entering process[_pg]_op",
	   *pgref, *this, this_instance_id);

  co_await (is_pg_op() ? process_pg_op(pgref) :
	    process_op(ihref, pgref, this_instance_id, throttle));

  DEBUGDPP("{}.{}: process[_pg]_op complete, completing handle",
	   *pgref, *this, this_instance_id);
  co_await interruptor::make_interruptible(ihref.handle.complete());
  // `throttle` destructs here -> release_throttle()
}

seastar::future<> ClientRequest::with_pg_process(
  Ref<PG> pgref)
{
  ceph_assert_always(shard_services);
  LOG_PREFIX(ClientRequest::with_pg_process);

  epoch_t same_interval_since = pgref->get_interval_start_epoch();
  DEBUGDPP("{}: same_interval_since: {}", *pgref, *this, same_interval_since);
  const auto this_instance_id = instance_id++;
  OperationRef opref{this};
  auto instance_handle = get_instance_handle();
  auto &ihref = *instance_handle;
  shard_services->client_op_started();
  // Register before any map/activation wait, including when requeuing.
  // Keep the result shared until needed: an interruption in the map or
  // activation wait may leave this result unobserved.
  if (is_from_copy_from()) {
    ihref.admission_ready = seastar::now();
  } else {
    ihref.admission_ready = pgref->client_request_orderer.admission_orderer.get(
      m->get_hobj().get_head(), &ihref.admission_abort).then(
	[instance_handle](auto turn) {
	  // A granted turn may resume after its instance was cancelled.
	  // Never publish it into that instance again.
	  if (!instance_handle->admission_abort.abort_requested()) {
	    instance_handle->admission_turn.emplace(std::move(turn));
	  }
	});
  }
  return interruptor::with_interruption(
    [FNAME, this, pgref, this_instance_id, &ihref]() {
      return with_pg_process_interruptible(
	pgref, this_instance_id, ihref
      ).then_interruptible([FNAME, this, this_instance_id, pgref] {
	DEBUGDPP("{}.{}: with_pg_process_interruptible complete,"
		 " completing request",
		 *pgref, *this, this_instance_id);
	complete_request(*pgref);
      });
    }, [FNAME, this, this_instance_id, pgref, &ihref](std::exception_ptr eptr) {
      DEBUGDPP("{}.{}: interrupted due to {}",
	       *pgref, *this, this_instance_id, eptr);
      // A new interval starts the request again, or has completed it. At a
      // shutdown, the PG completes the requests that it has when it is
      // stopped, but this one can have come after that.
      if (*eptr.__cxa_exception_type() ==
	    typeid(crimson::common::system_shutdown_exception) &&
	  ordering_hook.is_linked() &&
	  get_instance_handle().get() == &ihref) {
	complete_request(*pgref);
      }
    }, pgref, pgref->get_osdmap_epoch()).finally(
      [this, FNAME, opref=std::move(opref), pgref,
       this_instance_id, instance_handle=std::move(instance_handle), &ihref]() mutable {
	DEBUGDPP("{}.{}: exit", *pgref, *this, this_instance_id);
	shard_services->client_op_finished();
	if (!ihref.admission_ready.available()) {
	  ihref.admission_abort.request_abort();
	}
	ihref.admission_turn.reset();
	// Cancellation wakes the semaphore waiter asynchronously. Drain its
	// continuation before releasing the PG that owns the orderer.
	return ihref.admission_ready.get_future().then_wrapped(
	  [&ihref](auto ready) {
	    ready.ignore_ready_future();
	    return ihref.handle.complete();
	  }).finally([instance_handle = std::move(instance_handle),
	              pgref = std::move(pgref), opref = std::move(opref)] {});
    });
}

seastar::future<> ClientRequest::with_pg(
  ShardServices &_shard_services, Ref<PG> pgref)
{
  shard_services = &_shard_services;
  pgref->client_request_orderer.add_request(*this);

  if (m->finish_decode()) {
    m->clear_payload();
  }

  auto ret = on_complete.get_future();
  std::ignore = with_pg_process(std::move(pgref));
  return ret;
}

ClientRequest::interruptible_future<>
ClientRequest::process_pg_op(
  Ref<PG> pg)
{
  auto reply = co_await pg->do_pg_ops(m);
  // TODO: gate the crosscore sending
  co_await interruptor::make_interruptible(
    get_foreign_connection().send_with_throttling(std::move(reply)));
}

ClientRequest::interruptible_future<>
ClientRequest::recover_missing_snaps(
  Ref<PG> pg,
  std::set<snapid_t> &snaps)
{
  LOG_PREFIX(ClientRequest::recover_missing_snaps);

  std::vector<hobject_t> ret;
  auto resolve_oids = pg->obc_loader.with_obc<RWState::RWREAD>(
    m->get_hobj().get_head(),
    [&snaps, &ret](auto head, auto) {
    for (auto &snap : snaps) {
      auto coid = head->obs.oi.soid;
      coid.snap = snap;
      auto oid = resolve_oid(head->get_head_ss(), coid);
      /* Rollback targets may legitimately not exist if, for instance,
       * the object is an rbd block which happened to be sparse and
       * therefore non-existent at the time of the specified snapshot.
       * In such a case, rollback will simply delete the object.  Here,
       * we skip the oid as there is no corresponding clone to recover.
       * See https://tracker.ceph.com/issues/63821 */
      if (oid) {
        ret.emplace_back(std::move(*oid));
      }
    }
    return seastar::now();
  }).handle_error_interruptible(
    PG::load_obc_ertr::all_same_way([FNAME, this, pg](const auto &code) {
      // process_op() is about to load the head as well, and handles this
      DEBUGDPP("{}: error {} for the head", *pg, *this, code.value());
      return seastar::now();
    })
  );
  co_await std::move(resolve_oids);

  for (auto &oid : ret) {
    auto unfound = co_await pg->do_recover_missing(
      oid, m->get_reqid(), op_info.may_write());
    if (unfound) {
      DEBUGDPP("{} unfound, hang it for now", *pg, oid);
      co_await interruptor::make_interruptible(
        pg->get_recovery_backend()->add_unfound(oid));
    }
  }
}

bool ClientRequest::needs_recovery(
  const PG &pg,
  const ObjectContextRef &head,
  const std::set<snapid_t> &snaps) const
{
  if (pg.waits_for_recovery(head->get_oid())) {
    return true;
  }
  return std::ranges::any_of(snaps, [this, &pg, &head](const auto &snap) {
    auto coid = head->get_oid();
    coid.snap = snap;
    const auto oid = resolve_oid(head->get_head_ss(), coid);
    return oid && pg.waits_for_recovery(*oid, op_info.may_write());
  });
}

ClientRequest::interruptible_future<>
ClientRequest::process_op(
  instance_handle_t &ihref, Ref<PG> pg, unsigned this_instance_id,
  std::optional<OperationThrottler::ThrottleReleaser> &throttle)
{
  LOG_PREFIX(ClientRequest::process_op);
  ihref.obc_orderer = pg->obc_loader.get_obc_orderer(m->get_hobj());
  auto obc_manager = pg->obc_loader.get_obc_manager(
    *(ihref.obc_orderer),
    m->get_hobj());

  // The process stage may be taken for long: by a request that waits for the
  // recovery of the object, or for a lock that a write holds until all shards
  // have it. All requests of the PG go through get_obc, which enter_stage()
  // leaves before it waits. The requests for one object stay in order, as they
  // come here one at a time: the next one gets its turn when this one leaves
  // the process stage.
  co_await ihref.enter_stage<interruptor>(
    ihref.obc_orderer->obc_pp().process, *this);

  std::set<snapid_t> snaps = snaps_need_to_recover();
  const bool is_copy_from = std::ranges::any_of(m->ops, [](const auto &op) {
    return op.op.op == CEPH_OSD_OP_COPY_FROM ||
      op.op.op == CEPH_OSD_OP_COPY_FROM2;
  });
  std::optional<scrub::PGScrubber::running_write_t> running_write;

  // An OSD can lose its copy of the object after the check for missing
  // objects: a scrub finds it damaged, or the recovery of another shard cannot
  // load it. So check again with the object locked, and if need be go back to
  // waiting for the recovery. The order of the requests for one object stays,
  // as this one does not leave the process stage.
  eversion_t read_version;
  while (true) {
    if (!pg->is_primary()) {
      DEBUGDPP(
	"Skipping recover_missings on non primary pg for soid {}",
	*pg, m->get_hobj());
      // Again, as this may have waited since: from here on no write may come
      // in, see overtaken_by_write().
      if (!pg->get_peering_state().can_serve_read(m->get_hobj())) {
	pg->get_perf_logger().inc(l_osd_replica_read_redirect_conflict);
	co_await reply_op_error(pg, -EAGAIN);
	co_return;
      }
      read_version = pg->get_info().last_update;
      // The one that was cached when this came in may be older than that: a
      // replica does not update it with a write, but drops it from the cache.
      obc_manager = pg->obc_loader.get_obc_manager(m->get_hobj());
    } else {
      co_await wait_for_readable(ihref, *pg);
      auto unfound = co_await pg->do_recover_missing(
	m->get_hobj().get_head(), m->get_reqid());
      if (unfound) {
	DEBUGDPP("{} unfound, hang it for now", *pg, m->get_hobj().get_head());
	co_await interruptor::make_interruptible(
	  pg->get_recovery_backend()->add_unfound(m->get_hobj().get_head()));
      }

      if (!snaps.empty()) {
	co_await recover_missing_snaps(pg, snaps);
      }
    }

    DEBUGDPP("{}.{}: checking already_complete",
	     *pg, *this, this_instance_id);
    auto completed = pg->already_complete(m->get_reqid());

    if (completed) {
      // The first try can still be in wait_repop, and so can other writes that
      // came before this request. Follow them there: the replies stay in
      // order, and neither the other requests for the object nor those that
      // wait for a slot have to wait for the commit.
      DEBUGDPP("{}.{}: waiting for the first try to commit",
	       *pg, *this, this_instance_id);
      co_await ihref.enter_stage<interruptor>(
	ihref.obc_orderer->obc_pp().wait_repop, *this);
      ihref.admission_turn.reset();
      throttle.reset();
      co_await interruptor::make_interruptible(
	std::move(completed->committed));
      co_await ihref.enter_stage<interruptor>(
	ihref.obc_orderer->obc_pp().send_reply, *this);
      DEBUGDPP("{}.{}: already completed, sending reply",
	       *pg, *this, this_instance_id);
      // an OSD that is not upgraded yet logs what we keep to ourselves
      for (auto &item : completed->op_returns) {
	item.rval = to_client_result(item.rval);
      }
      auto reply = crimson::make_message<MOSDOpReply>(
	m.get(), to_client_result(completed->err), pg->get_osdmap_epoch(),
	CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK,
	!m->has_flag(CEPH_OSD_FLAG_RETURNVEC));
      reply->set_reply_versions(completed->version, completed->user_version);
      reply->set_op_returns(completed->op_returns);
      // TODO: gate the crosscore sending
      co_await interruptor::make_interruptible(
	get_foreign_connection().send_with_throttling(std::move(reply))
      );
      co_return;
    }

    DEBUGDPP("{}.{}: not completed, about to wait_scrub",
	     *pg, *this, this_instance_id);
    do {
      co_await ihref.enter_blocker(
	*this, pg->scrubber, &decltype(pg->scrubber)::wait_scrub,
	m->get_hobj());
      // the scrub can have blocked the next range already
    } while (op_info.may_write() && pg->scrubber.is_blocked(m->get_hobj()));
    if (op_info.may_write()) {
      running_write.emplace(pg->scrubber, m->get_hobj(), is_copy_from);
    }

    DEBUGDPP("{}.{}: past scrub blocker, getting obc",
	     *pg, *this, this_instance_id);

    int load_err = co_await pg->obc_loader.load_and_lock(
      obc_manager, pg->get_lock_type(op_info)
    ).si_then([]() -> int {
      return 0;
    }).handle_error_interruptible(
      PG::load_obc_ertr::all_same_way(
	[](const auto &code) -> int {
	  return -code.value();
	})
    );
    if (load_err) {
      DEBUGDPP("{}.{}: saw error code loading obc {}",
	       *pg, *this, this_instance_id, load_err);
      const bool recovers = co_await pg->recovers_failed_load(
	obc_manager.get_target());
      if (!recovers) {
	if (load_err == -EILSEQ && !pg->is_primary()) {
	  report_damaged_replica(*pg, obc_manager.get_target());
	  load_err = -EAGAIN;
	} else if (load_err == -EILSEQ) {
	  report_damaged_primary(*pg, obc_manager.get_target());
	}
	co_await reply_op_error(pg, load_err);
	co_return;
      }
    } else if (!pg->check_readable()) {
      // The lease has run out while this waited for the lock
      if (!pg->is_primary()) {
	co_await reply_op_error(pg, -EAGAIN);
	co_return;
      }
    } else if (!pg->is_primary() ||
	       !needs_recovery(*pg, obc_manager.get_head_obc(), snaps)) {
      break;
    }

    DEBUGDPP("{}.{}: missing or not readable since the check, starting over",
	     *pg, *this, this_instance_id);
    running_write.reset();
    // this also releases the locks
    obc_manager = pg->obc_loader.get_obc_manager(
      *(ihref.obc_orderer),
      m->get_hobj());
  }

  DEBUGDPP("{}.{}: obc {} loaded and locked, calling do_process",
	   *pg, *this, this_instance_id, obc_manager.get_obc()->obs);
  co_await do_process(
    ihref, pg, obc_manager.get_obc(), this_instance_id, read_version
  );
}

ClientRequest::interruptible_future<>
ClientRequest::do_process(
  instance_handle_t &ihref,
  Ref<PG> pg, crimson::osd::ObjectContextRef obc,
  unsigned this_instance_id, eversion_t read_version)
{
  LOG_PREFIX(ClientRequest::do_process);
  if (m->has_flag(CEPH_OSD_FLAG_PARALLELEXEC)) {
    co_await reply_op_error(pg, -EINVAL);
    co_return;
  }
  const pg_pool_t pool = pg->get_pgpool().info;
  if (pool.has_flag(pg_pool_t::FLAG_EIO)) {
    // drop op on the floor; the client will handle returning EIO
    if (m->has_flag(CEPH_OSD_FLAG_SUPPORTSPOOLEIO)) {
      DEBUGDPP("{}.{}: discarding op due to pool EIO flag",
	       *pg, *this, this_instance_id);
      co_return;
    } else {
      DEBUGDPP("{}.{}: replying EIO due to pool EIO flag",
	       *pg, *this, this_instance_id);
      co_await reply_op_error(pg, -EIO);
      co_return;
    }
  }

  co_await maybe_inject_delay();

  if (m->get_oid().name.size()
    > crimson::common::local_conf()->osd_max_object_name_len) {
    co_await reply_op_error(pg, -ENAMETOOLONG);
    co_return;
  } else if (m->get_hobj().get_key().size()
    > crimson::common::local_conf()->osd_max_object_name_len) {
    co_await reply_op_error(pg, -ENAMETOOLONG);
    co_return;
  } else if (m->get_hobj().nspace.size()
    > crimson::common::local_conf()->osd_max_object_namespace_len) {
    co_await reply_op_error(pg, -ENAMETOOLONG);
    co_return;
  } else if (m->get_hobj().oid.name.empty()) {
    co_await reply_op_error(pg, -EINVAL);
    co_return;
  } else if (m->get_hobj().is_internal_pg_local()) {
    // clients are not allowed to write to hobject_t::INTERNAL_PG_LOCAL_NS
    co_await reply_op_error(pg, -EINVAL);
    co_return;
  } else if (pg->get_osdmap()->is_blocklisted(
        get_foreign_connection().get_peer_addr())) {
    DEBUGDPP("{}.{}: {} is blocklisted",
	     *pg, *this, this_instance_id, get_foreign_connection().get_peer_addr());
    co_await reply_op_error(pg, -EBLOCKLISTED);
    co_return;
  }

  // A removed object that still has clones leaves a whiteout.
  if (!op_info.may_write() &&
      (!obc->obs.exists ||
       (obc->obs.oi.is_whiteout() && m->get_snapid() != CEPH_SNAPDIR))) {
    co_await reply_op_error(
      pg, overtaken_by_write(*pg, read_version) ? -EAGAIN : -ENOENT);
    co_return;
  }

  SnapContext snapc = get_snapc(*pg,obc);

  if ((m->has_flag(CEPH_OSD_FLAG_ORDERSNAP)) &&
       snapc.seq < obc->ssc->snapset.seq) {
    DEBUGDPP("{}.{}: ORDERSNAP flag set "
	     "and snapc seq {} < snapset seq {} on {}",
	     *pg, *this, this_instance_id,
	     snapc.seq, obc->ssc->snapset.seq,
	     obc->obs.oi.soid);
    co_await reply_op_error(pg, -EOLDSNAPC);
    co_return;
  }

  m->begin_execution();
  OpsExecuter ox(pg, obc, op_info, *m, get_remote_connection(), snapc);
  std::optional<std::error_code> ret;
  try {
    ret = co_await pg->run_executer(
      ox, obc, op_info, m->ops
    ).si_then([]() -> std::optional<std::error_code> {
      return std::nullopt;
    }).handle_error_interruptible(crimson::ct_error::all_same_way(
      [](auto e) -> std::optional<std::error_code> {
	return e;
      })
    );
  } catch (const crimson::common::interruption&) {
    throw;
  } catch (const crimson::osd::error& e) {
    ret = e.code();
  } catch (const ceph::buffer::error& e) {
    ERRORDPP("{}.{}: cannot decode an op: {}",
	     *pg, *this, this_instance_id, e.what());
    ret = std::make_error_code(std::errc::invalid_argument);
  } catch (const std::exception& e) {
    // No op should throw. If one does, answer: the client has no timeout.
    ERRORDPP("{}.{}: failed to execute: {}",
	     *pg, *this, this_instance_id, e.what());
    ret = std::make_error_code(std::errc::io_error);
  }

  // Every reply below has the results of the ops, also one with an error.
  bool damaged = ret && ret->value() == EILSEQ;
  for (auto &osd_op : m->ops) {
    damaged = damaged || osd_op.rval.code == -EILSEQ;
    osd_op.rval = to_client_result(osd_op.rval);
  }

  if (overtaken_by_write(*pg, read_version)) {
    DEBUGDPP("{}.{}: write during the read, bouncing to primary",
	     *pg, *this, this_instance_id);
    pg->get_perf_logger().inc(l_osd_replica_read_redirect_conflict);
    co_await reply_op_error(pg, -EAGAIN);
    co_return;
  }

  if (damaged && !pg->is_primary()) {
    report_damaged_replica(*pg, obc->obs.oi.soid);
    co_await reply_op_error(pg, -EAGAIN);
    co_return;
  } else if (damaged) {
    report_damaged_primary(*pg, obc->obs.oi.soid);
  }

  auto should_log_error = [](std::error_code e) -> bool {
    switch (e.value()) {
    case EDQUOT:
    case ENOSPC:
    case EAGAIN:
      return false;
    default:
      return true;
    }
  };

  if (ret && !should_log_error(*ret)) {
    co_await reply_op_error(pg, -ret->value());
    co_return;
  }

  // From here on, the result is for the client. It also goes to the log, for
  // the reply to a resent request.
  if (ret) {
    ret->assign(-to_client_result(-ret->value()), ret->category());
  }

  size_t inb = 0, outb = 0;
  int result = 0;
  // the versions that the reply to a write tells
  std::optional<std::pair<eversion_t, version_t>> written;
  // As on the classic OSD: a request that has changed something only gets the
  // output of its ops, and a result > 0, with RETURNVEC. One that has not is
  // answered like a read.
  bool ignore_out_data = false;
  {
    auto all_completed = interruptor::now();
    // for a write that changes nothing: its log entry
    auto logged = interruptor::now();
    if (ret) {
      assert(should_log_error(*ret));
      // For all ops except for CMPEXT, the correct error value is encoded
      // in ret. For CMPEXT, osdop.rval has the actual error value. The log
      // needs it as well, for the reply to a resent request.
      if (ret->value() == ct_error::cmp_fail_error_value) {
	assert(!m->ops.empty());
	for (auto &osdop : m->ops) {
	  if (osdop.rval < 0 && !(osdop.op.flags & CEPH_OSD_OP_FLAG_FAILOK)) {
	    ret = std::error_code(-osdop.rval.code, std::generic_category());
	    break;
	  }
	  outb += osdop.outdata.length();
	}
      }
      if (op_info.may_write()) {
	auto rep_tid = pg->shard_services.get_tid();
	auto version = co_await pg->submit_error_log(
	  m, op_info, obc, -ret->value(), rep_tid);

	all_completed = pg->complete_error_log(
	  rep_tid, version);
      }
      // simply return the error below, leaving all_completed alone
    } else {
      result = m->ops.empty() ? 0 : m->ops.back().rval.code;
      if (op_info.may_read() && result >= 0) {
	for (auto &osdop : m->ops) {
	  if (osdop.rval < 0 && !(osdop.op.flags & CEPH_OSD_OP_FLAG_FAILOK)) {
	    result = osdop.rval.code;
	    break;
	  }
	}
      } else if (result < 0 &&
		 (m->ops.empty() ?
		  0 : m->ops.back().op.flags & CEPH_OSD_OP_FLAG_FAILOK)) {
	result = 0;
      }
      auto submitted = interruptor::now();
      inb = ox.get_bytes_written();
      const bool changed = ox.has_changes();
      ignore_out_data = changed && !op_info.allows_returnvec();
      if (result > 0 && ignore_out_data) {
	result = 0;
      }
      std::tie(submitted, all_completed) = co_await pg->submit_executer(
	std::move(ox), m->ops);
      co_await std::move(submitted);
      // Not later: once this leaves the process stage, another write can give
      // the object a newer version before this one is complete.
      if (op_info.may_write() && changed) {
	eversion_t version;
	version_t user_version;
	int return_code;
	std::vector<pg_log_op_return_item_t> op_returns;
	if (pg->check_in_progress_op(
	      m->get_reqid(), &version, &user_version, &return_code,
	      &op_returns)) {
	  written.emplace(version, user_version);
	}
      } else if (op_info.may_write()) {
	// It has to be in the log as well. If the client sends it again, it
	// must not run after a later write: it could change something then.
	auto rep_tid = pg->shard_services.get_tid();
	auto version = co_await pg->submit_error_log(
	  m, op_info, obc, result, rep_tid);
	logged = pg->complete_error_log(rep_tid, version);
	written.emplace(version, obc->obs.oi.user_version);
      }
    }
    co_await ihref.enter_stage<interruptor>(
      ihref.obc_orderer->obc_pp().wait_repop, *this);
    ihref.admission_turn.reset();

    co_await std::move(all_completed);
    co_await std::move(logged);
  }

  co_await ihref.enter_stage<interruptor>(
    ihref.obc_orderer->obc_pp().send_reply, *this);

  if (ret) {
    int err = -ret->value();
    DEBUGDPP("{}: replying with error {}", *pg, *this, err);

    auto reply = crimson::make_message<MOSDOpReply>(
      m.get(), err, pg->get_osdmap_epoch(), 0, false);

    pg->add_client_request_lat(
      *this,
      inb,
      outb,
      utime_t{std::chrono::steady_clock::now() - begin_time});
    reply->set_enoent_reply_versions(
      pg->peering_state.get_info().last_update,
      pg->peering_state.get_info().last_user_version);
    reply->add_flags(CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
    
    // TODO: gate the crosscore sending
    co_await interruptor::make_interruptible(
      get_foreign_connection().send_with_throttling(std::move(reply)));
  } else {
    auto reply = crimson::make_message<MOSDOpReply>(
      m.get(),
      result,
      pg->get_osdmap_epoch(),
      0,
      ignore_out_data);
    reply->add_flags(CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
    if (written) {
      reply->set_reply_versions(written->first, written->second);
    } else if (obc->obs.exists) {
      reply->set_reply_versions(pg->peering_state.get_info().last_update,
				obc->obs.oi.user_version);
    } else {
      reply->set_reply_versions(pg->peering_state.get_info().last_update,
				pg->peering_state.get_info().last_user_version);
    }
    
    DEBUGDPP("{}.{}: sending response {}",
	     *pg, *this, this_instance_id, *m);
    // TODO: gate the crosscore sending
    co_await interruptor::make_interruptible(
      get_foreign_connection().send_with_throttling(std::move(reply))
    );
  }
}

bool ClientRequest::overtaken_by_write(
  const PG &pg, eversion_t version) const
{
  if (pg.is_primary()) {
    return false;
  }
  const auto &log = pg.get_peering_state().get_pg_log().get_log();
  // if the log was trimmed beyond version, it does not tell
  return log.tail > version || log.has_write_since(m->get_hobj(), version);
}

bool ClientRequest::is_misdirected_replica_read(const PG& pg) const
{
  LOG_PREFIX(ClientRequest::is_misdirected_replica_read);
  // otherwise take a closer look
  if (const int flags = m->get_flags();
      flags & CEPH_OSD_FLAG_BALANCE_READS ||
      flags & CEPH_OSD_FLAG_LOCALIZE_READS) {
    if (!op_info.may_read()) {
      DEBUGDPP("{}: dropping - no read found with balanced/localize read", pg, *this);
      return true;
    }
    if (op_info.may_write() || op_info.may_cache()) {
      DEBUGDPP("{}: dropping - can't write to replica", pg, *this);
      return true;
    }
    return false;
  }
  DEBUGDPP("{}: dropping - not a balanced/localize read ", pg, *this);
  return true;
}

void ClientRequest::put_historic() const
{
  ceph_assert_always(shard_services);
  shard_services->get_registry().put_historic(*this);
}

const SnapContext ClientRequest::get_snapc(
  PG &pg,
  crimson::osd::ObjectContextRef obc) const
{
  LOG_PREFIX(ClientRequest::get_snapc);
  SnapContext snapc;
  if (op_info.may_write() || op_info.may_cache()) {
    // snap
    if (pg.get_pgpool().info.is_pool_snaps_mode()) {
      // use pool's snapc
      snapc = pg.get_pgpool().snapc;
      DEBUGDPP("{} using pool's snapc snaps={}",
	       pg, *this, snapc.snaps);
    } else {
      // client specified snapc
      snapc.seq = m->get_snap_seq();
      snapc.snaps = m->get_snaps();
      DEBUGDPP("{}: client specified snapc seq={} snaps={}",
	       pg, *this, snapc.seq, snapc.snaps);
    }
  }
  return snapc;
}

}
