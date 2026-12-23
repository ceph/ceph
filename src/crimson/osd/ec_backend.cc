#include <limits>
#include <vector>

#include <seastar/core/shared_ptr.hh>

#include "crimson/common/coroutine.h"
#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "crimson/osd/shard_services.h"
#include "ec_backend.h"
#include "include/Context.h"

#include "osd/PGTransaction.h"
#include "osd/ECTransaction.h"

SET_SUBSYS(osd);

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_osd);
  }
}

namespace crimson::osd {

ceph::ErasureCodeInterfaceRef ECBackend::create_ec_impl(
  const ec_profile_t& ec_profile)
{
  using crimson::common::local_conf;
  ceph::ErasureCodeInterfaceRef ec_impl;
  std::stringstream ss;
  ceph::ErasureCodePluginRegistry::instance().factory(
    ec_profile.find("plugin")->second,
    local_conf()->erasure_code_dir,
    const_cast<ec_profile_t&>(ec_profile),
    &ec_impl,
    &ss);
  return ec_impl;
}

ECBackend::ECBackend(pg_shard_t whoami,
                     crimson::osd::PG& pg,
                     ECBackend::CollectionRef coll,
                     crimson::osd::ShardServices& shard_services,
                     store_index_t store_index,
                     const ec_profile_t& ec_profile,
                     uint64_t stripe_width,
                     bool fast_read,
                     bool allows_ecoverwrites,
		     DoutPrefixProvider &dpp,
		     ECListener &eclistener)
  : PGBackend{whoami, coll, shard_services, store_index, dpp},
    ECCommon(dpp),
    pg{pg},
    ec_impl{create_ec_impl(ec_profile)},
    sinfo(ec_impl, &(eclistener.get_pool()), stripe_width),
    fast_read{fast_read},
    allows_ecoverwrites{allows_ecoverwrites},
    read_pipeline{shard_services.get_cct(), ec_impl, sinfo, &eclistener, this},
    rmw_pipeline{shard_services.get_cct(), ec_impl, sinfo, &eclistener, *this, shard_services.lookup_ec_extent_cache_lru()}
{
}

ECBackend::ll_read_ierrorator::future<ceph::bufferlist>
ECBackend::_read(const hobject_t& hoid,
                 const uint64_t object_size,
                 const uint64_t off,
                 const uint64_t req_len,
                 const uint32_t flags)
{
  LOG_PREFIX(ECBackend::_read);
  // As a store read: nothing past the end of the object.
  const uint64_t len =
    off < object_size ? std::min(req_len, object_size - off) : 0;
  if (len == 0) {
    return ll_read_ierrorator::make_ready_future<ceph::bufferlist>();
  }
  std::map<hobject_t, std::list<ec_align_t>> reads;
  reads[hoid].emplace_back(ec_align_t{off, len, flags});
  seastar::promise<ceph::bufferlist> promise;
  auto ret = promise.get_future();
  objects_read_and_reconstruct(
    reads,
    fast_read,
    object_size,
    make_gen_lambda_context<ec_extents_t &&>(
      [hoid, off, len, promise=std::move(promise), FNAME,
       &dpp=this->dpp](auto&& results) mutable {
        ceph_assert(results.size() == 1);
        ceph_assert(results.count(hoid) == 1);
        auto& got = results.at(hoid);
        if (got.err < 0) {
          // Too few shards could be read. Whatever they answered, the object
          // exists: do not let the client take this for an ENOENT.
          ERRORDPP("hoid={} {}~{} cannot be read, err={}",
                   dpp, hoid, off, len, got.err);
          promise.set_exception(
            crimson::ct_error::input_output_error::exception_ptr());
          return;
        }
	auto range = got.emap.get_containing_range(off, len);
	ceph_assert(range.first != range.second);
	ceph_assert(range.first.get_off() <= off);
        DEBUGDPP("hoid={} offset={}", dpp, hoid, off);
        DEBUGDPP("hoid={} range_offset={}", dpp, hoid, range.first.get_off());
        DEBUGDPP("hoid={} length={}", dpp, hoid, len);
        DEBUGDPP("hoid={} range_length={}", dpp, hoid, range.first.get_len());
	ceph_assert(
	  (off + len) <=
	  (range.first.get_off() + range.first.get_len()));
        ceph::bufferlist clients_bl;
	clients_bl.substr_of(
	  range.first.get_val(),
	  off - range.first.get_off(),
	  len);
        promise.set_value(std::move(clients_bl));
      }));
  return ret;
}

struct ECCrimsonOp : ECCommon::RMWPipeline::Op {
  PGTransactionUPtr t;
  const PGLog &pg_log;
  crimson::osd::PG &pg;
  // what this op rolls its object back to
  const std::optional<hobject_t> rollback_source;
  // The backfill targets that only get the log entries of this op, as they
  // still wait for the push of its object. Outlives the op.
  using peers_t = std::vector<pg_shard_t>;
  const seastar::lw_shared_ptr<peers_t> awaiting_push =
    seastar::make_lw_shared<peers_t>();
  // those of them that nobody else pushes the object to, see
  // PG::skip_rollback_on_backfill_targets()
  const seastar::lw_shared_ptr<peers_t> skipped_rollback =
    seastar::make_lw_shared<peers_t>();

  std::optional<hobject_t> consider_updating_migration_watermark(ECListener *parent) override {
    // TODO: Implement migration watermark logic
    return std::nullopt;  // For now, return empty (no migration)
  }

  static PGTransactionUPtr translate_transaction(
    ceph::os::Transaction&& t,
    crimson::osd::ObjectContextRef &&obc,
    crimson::osd::ObjectContextRef &&new_clone,
    crimson::osd::ObjectContextRef &&rollback_to,
    crimson::osd::ObjectContextRef &&head_obc)
  {
    auto t_pg = std::make_unique<PGTransaction>();
    t_pg->add_obc(std::move(obc));
    // as PrimaryLogPG::issue_repop() does, so that ECTransaction
    // updates the attr_cache of the clone too
    if (new_clone) {
      t_pg->add_obc(std::move(new_clone));
    }
    // as PrimaryLogPG::_rollback_to() does, so that ECTransaction
    // can read the OI and the xattrs of the source of the clone op
    if (rollback_to) {
      t_pg->add_obc(std::move(rollback_to));
    }
    // as PrimaryLogPG::issue_repop() does with ctx->head_obc, so that
    // ECTransaction finds the obc of the head and updates its attr_cache
    if (head_obc) {
      t_pg->add_obc(std::move(head_obc));
    }
    auto i = std::begin(t);
    while (i.have_op()) {
      auto* op = i.decode_op();
      logger().debug("ECBackend::{} decoded op={} ghobj={} dest_ghobj={}",
		     __func__,
		     static_cast<uint32_t>(op->op),
		     i.get_oid(op->oid),
		     i.get_oid(op->dest_oid));
      switch (op->op) {
      case ceph::os::Transaction::OP_NOP:
	// please notice PG::Transaction nop() takes hoid but
	// the os::Transaction::nop() is parameterless.
	continue;
      case ceph::os::Transaction::OP_CREATE:
	t_pg->create(i.get_oid(op->oid).hobj);
	break;
      case ceph::os::Transaction::OP_TOUCH:
	t_pg->create(i.get_oid(op->oid).hobj);
	break;
      case ceph::os::Transaction::OP_REMOVE:
	t_pg->remove(i.get_oid(op->oid).hobj);
	break;
      case ceph::os::Transaction::OP_SETATTR:
	{
	auto name = i.decode_string();
	ceph::bufferlist bl;
        i.decode_bl(bl);
	t_pg->setattr(i.get_oid(op->oid).hobj,
		      name,
		      bl);
	}
	break;
      case ceph::os::Transaction::OP_SETATTRS:
	{
	std::map<std::string, ceph::bufferlist, std::less<>> aset;
        i.decode_attrset(aset);
	t_pg->setattrs(i.get_oid(op->oid).hobj, aset);
	}
	break;
      case ceph::os::Transaction::OP_RMATTR:
	t_pg->rmattr(i.get_oid(op->oid).hobj, i.decode_string());
	break;
      case ceph::os::Transaction::OP_RMATTRS:
	ceph_abort_msg("Not present in PGTransaction");
	break;
      case ceph::os::Transaction::OP_OMAP_CLEAR:
	t_pg->omap_clear(i.get_oid(op->oid).hobj);
	break;
      case ceph::os::Transaction::OP_OMAP_SETKEYS:
	{
	std::map<std::string, ceph::bufferlist> aset;
	i.decode_attrset(aset);
	t_pg->omap_setkeys(i.get_oid(op->oid).hobj, aset);
	}
	break;
      case ceph::os::Transaction::OP_OMAP_RMKEYS:
	{
	bufferlist keys_bl;
        i.decode_keyset_bl(&keys_bl);
	t_pg->omap_rmkeys(i.get_oid(op->oid).hobj, keys_bl);
	}
	break;
      case ceph::os::Transaction::OP_OMAP_RMKEYRANGE:
	{
	std::string first = i.decode_string();
	std::string last = i.decode_string();
	t_pg->omap_rmkeyrange(i.get_oid(op->oid).hobj, first, last);
	}
	break;
      case ceph::os::Transaction::OP_OMAP_SETHEADER:
	{
	ceph::bufferlist bl;
	i.decode_bl(bl);
	t_pg->omap_setheader(i.get_oid(op->oid).hobj, bl);
	}
	break;
      case ceph::os::Transaction::OP_WRITE:
	{
	ceph::bufferlist bl;
	i.decode_bl(bl);
	t_pg->write(i.get_oid(op->oid).hobj,
		    op->off,
		    op->len,
		    bl,
		    i.get_fadvise_flags());
	}
	break;
      case ceph::os::Transaction::OP_ZERO:
	t_pg->zero(i.get_oid(op->oid).hobj, op->off, op->len);
	break;
      case ceph::os::Transaction::OP_TRUNCATE:
	t_pg->truncate(i.get_oid(op->oid).hobj, op->off);
	break;
      case ceph::os::Transaction::OP_SETALLOCHINT:
	t_pg->set_alloc_hint(i.get_oid(op->oid).hobj,
			     op->expected_object_size,
			     op->expected_write_size,
			     op->hint);
        break;
      case ceph::os::Transaction::OP_CLONERANGE2:
	t_pg->clone_range(i.get_oid(op->oid).hobj,
			  i.get_oid(op->dest_oid).hobj,
			  op->off,
			  op->len,
			  op->dest_off);
	break;
      case ceph::os::Transaction::OP_CLONE:
	t_pg->clone(i.get_oid(op->dest_oid).hobj, i.get_oid(op->oid).hobj);
        break;
      case ceph::os::Transaction::OP_COLL_MOVE_RENAME:
	// PG::submit_temp_transaction(): a temp object that is complete takes
	// the name of its target. Both are in the collection of the PG.
	t_pg->rename(i.get_oid(op->dest_oid).hobj, i.get_oid(op->oid).hobj);
	break;
      case ceph::os::Transaction::OP_MKCOLL:
      case ceph::os::Transaction::OP_RMCOLL:
      case ceph::os::Transaction::OP_COLL_REMOVE:
      case ceph::os::Transaction::OP_COLL_SETATTR:
      case ceph::os::Transaction::OP_COLL_RMATTR:
      case ceph::os::Transaction::OP_COLL_SETATTRS:
      case ceph::os::Transaction::OP_COLL_HINT:
      case ceph::os::Transaction::OP_COLL_SET_BITS:
      case ceph::os::Transaction::OP_COLL_ADD:
      case ceph::os::Transaction::OP_TRY_RENAME:
      case ceph::os::Transaction::OP_SPLIT_COLLECTION2:
      case ceph::os::Transaction::OP_MERGE_COLLECTION:
        ceph_abort_msg("Coll-related ops shouldn't be associated with PGTransaction");
      default:
        ceph_abort_msg("Unknown OP");
      }
    }
    return t_pg;
  }

  ECCrimsonOp(ceph::os::Transaction&& t,
              crimson::osd::ObjectContextRef &&obc,
              crimson::osd::ObjectContextRef &&new_clone,
              crimson::osd::ObjectContextRef &&rollback_to,
              crimson::osd::ObjectContextRef &&head_obc,
              const PGLog &pg_log,
              crimson::osd::PG &pg,
              std::optional<hobject_t> rollback_source,
       ECCommon::RMWPipeline& rmw_pipeline)
    : Op(rmw_pipeline),
      t(translate_transaction(std::move(t), std::move(obc),
                              std::move(new_clone),
                              std::move(rollback_to),
                              std::move(head_obc))),
      pg_log(pg_log),
      pg(pg),
      rollback_source(std::move(rollback_source)) {
  }

  void generate_transactions(
      ceph::ErasureCodeInterfaceRef &ec_impl,
      pg_t pgid,
      const ECUtil::stripe_info_t &sinfo,
      std::map<hobject_t, ECUtil::shard_extent_map_t> *written,
      shard_id_map<ceph::os::Transaction> *transactions,
      DoutPrefixProvider *dpp,
      const OSDMapRef &osdmap,
      bool &first_write_in_interval,
      ECOmapJournal &ec_omap_journal) final
  {
    assert(t);
    ECTransaction::generate_transactions(
      t.get(),
      plan,
      ec_impl,
      pgid,
      sinfo,
      remote_shard_extent_map,
      log_entries,
      written,
      transactions,
      &temp_added,
      &temp_cleared,
      dpp,
      osdmap,
      first_write_in_interval,
      ec_omap_journal,
      pg_log);
    // Our caller sends the op next, and decides then who gets the data. That
    // can be long after submit_transaction(), when the op had to read first.
    if (rollback_source) {
      *skipped_rollback = pg.skip_rollback_on_backfill_targets(
	hoid, version, *rollback_source);
    }
    for (const auto& peer : pg.get_backfill_shards()) {
      if (pg.get_shard_missing(peer).is_missing(hoid)) {
	awaiting_push->push_back(peer);
      }
    }
  }

  bool skip_transaction(
      std::set<shard_id_t> &pending_roll_forward,
      shard_id_t shard,
      ceph::os::Transaction &transaction) final {
    if (transaction.empty()) {
      return true;
    }
    pending_roll_forward.insert(shard);
    return false;
  }
};

class C_AllSubWritesCommited : public Context {
  crimson::osd::PG& pg;
  eversion_t at_version;
  eversion_t last_complete;
  // shared: a resent request waits for it too
  seastar::shared_promise<> on_complete;
public:
  C_AllSubWritesCommited(
    crimson::osd::PG& pg,
    eversion_t at_version,
    eversion_t last_complete)
    : pg{pg}, at_version{at_version}, last_complete{last_complete} {}

  void finish(int) override {
    if (at_version != eversion_t()) {
      pg.complete_write(at_version, last_complete);
    }
    on_complete.set_value();
  }

  template <typename Exception>
  void cancel(Exception&& e) {
    on_complete.set_exception(std::forward<Exception>(e));
  }

  seastar::future<> get_future() {
    return on_complete.get_shared_future();
  }
};

// As the classic log_operation() does for each transaction it applies:
// each shard's snap mapper must know the clones, or snap trim never
// removes them.
static bool updates_snap_map(const ECSubWrite &op)
{
  return !op.backfill_or_async_recovery &&
    crimson::osd::PG::has_clone_entries(op.log_entries);
}

static std::set<hobject_t> get_objects(const ECSubWrite& op)
{
  if (op.t.get_num_ops() == 0) {
    // only the log changes
    return {};
  }
  // a write can also make a clone, which has its own log entry
  std::set<hobject_t> objects{op.soid};
  for (const auto& e : op.log_entries) {
    objects.insert(e.soid);
  }
  return objects;
}

static std::set<hobject_t> get_objects(const ECSubRead& op)
{
  std::set<hobject_t> objects = op.attrs_to_read;
  for (const auto& [obj, extents] : op.to_read) {
    objects.insert(obj);
  }
  return objects;
}

ECBackend::pending_sub_op_t::pending_sub_op_t(
  ECBackend& backend,
  const ECSubWrite& op)
  : pending{backend.uncommitted}
{
  for (const auto& obj : get_objects(op)) {
    add(obj);
  }
}

ECBackend::pending_sub_op_t::pending_sub_op_t(
  ECBackend& backend,
  const ECSubRead& op)
  : pending{backend.unread}
{
  for (const auto& obj : get_objects(op)) {
    if (op.attrs_to_read.contains(obj)) {
      add(obj);
    } else {
      add(obj, op.to_read.at(obj));
    }
  }
}

void ECBackend::pending_sub_op_t::add(
  const hobject_t& obj,
  std::optional<extents_t> extents)
{
  entries.push_back(
    pending.emplace(
      obj, sub_op_t{seastar::shared_promise<>{}, std::move(extents)}));
}

void ECBackend::pending_sub_op_t::release()
{
  for (auto& entry : entries) {
    entry->second.done.set_value();
    pending.erase(entry);
  }
  entries.clear();
}

// Does txn change what a read of these extents of obj returns?
//
// Not if it only makes the object longer. A read that goes past the old end
// then gets zeros for what was missing before, and the primary takes missing
// data for zeros.
bool ECBackend::changes_data(
  ceph::os::Transaction& txn,
  const hobject_t& obj,
  const extents_t& extents)
{
  using ceph::os::Transaction;
  // Not the copies that are kept to undo a write: they have a generation.
  const auto is_obj = [&obj](const ghobject_t& oid) {
    return oid.hobj == obj && oid.is_no_gen();
  };
  const auto is_read = [&extents](uint64_t begin, uint64_t end) {
    for (const auto& [off, len, flags] : extents) {
      if (begin < off + len && off < end) {
        return true;
      }
    }
    return false;
  };
  auto i = txn.begin();
  while (i.have_op()) {
    const auto* op = i.decode_op();
    const uint64_t off = op->off;
    const uint64_t len = op->len;
    const uint64_t dest_off = op->dest_off;
    switch (op->op) {
    case Transaction::OP_NOP:
    case Transaction::OP_SETATTR:
    case Transaction::OP_SETATTRS:
    case Transaction::OP_RMATTR:
    case Transaction::OP_RMATTRS:
    case Transaction::OP_OMAP_CLEAR:
    case Transaction::OP_OMAP_SETKEYS:
    case Transaction::OP_OMAP_RMKEYS:
    case Transaction::OP_OMAP_RMKEYRANGE:
    case Transaction::OP_OMAP_SETHEADER:
    case Transaction::OP_SETALLOCHINT:
      break;
    case Transaction::OP_WRITE:
    case Transaction::OP_ZERO:
      if (is_obj(i.get_oid(op->oid)) && is_read(off, off + len)) {
        return true;
      }
      break;
    case Transaction::OP_TRUNCATE:
      if (is_obj(i.get_oid(op->oid)) &&
          is_read(off, std::numeric_limits<uint64_t>::max())) {
        return true;
      }
      break;
    case Transaction::OP_CLONERANGE2:
      if (is_obj(i.get_oid(op->dest_oid)) &&
          is_read(dest_off, dest_off + len)) {
        return true;
      }
      break;
    case Transaction::OP_CLONE:
      if (is_obj(i.get_oid(op->dest_oid))) {
        return true;
      }
      break;
    case Transaction::OP_COLL_MOVE_RENAME:
    case Transaction::OP_TRY_RENAME:
      if (is_obj(i.get_oid(op->oid)) || is_obj(i.get_oid(op->dest_oid))) {
        return true;
      }
      break;
    default:
      // it is removed or new, or this does not know what happens to it
      if (is_obj(i.get_oid(op->oid))) {
        return true;
      }
    }
  }
  return false;
}

seastar::future<>
ECBackend::wait_for_sub_ops(
  const sub_ops_t& pending,
  const std::set<hobject_t>& objects,
  ceph::os::Transaction* txn)
{
  std::vector<seastar::future<>> sub_ops;
  for (const auto& obj : objects) {
    auto [it, end] = pending.equal_range(obj);
    for (; it != end; ++it) {
      const auto& extents = it->second.extents;
      if (txn && extents && !changes_data(*txn, obj, *extents)) {
        continue;
      }
      sub_ops.push_back(it->second.done.get_shared_future());
    }
  }
  if (sub_ops.empty()) {
    return seastar::now();
  }
  return seastar::when_all_succeed(sub_ops.begin(), sub_ops.end());
}

seastar::future<>
ECBackend::wait_for_sub_writes(const ECSubRead& op) const
{
  LOG_PREFIX(ECBackend::wait_for_sub_writes);
  auto writes = wait_for_sub_ops(uncommitted, get_objects(op));
  if (!writes.available()) {
    DEBUGDPP("tid={} waiting for earlier sub-writes", dpp, op.tid);
  }
  return writes;
}

seastar::future<>
ECBackend::wait_for_sub_reads(ECSubWrite& op) const
{
  LOG_PREFIX(ECBackend::wait_for_sub_reads);
  auto reads = wait_for_sub_ops(unread, get_objects(op), &op.t);
  if (!reads.available()) {
    DEBUGDPP("tid={} waiting for earlier sub-reads", dpp, op.tid);
  }
  return reads;
}

void ECBackend::on_actingset_changed(bool same_primary)
{
  crimson::common::actingset_changed e_actingset_changed{same_primary};
  for (auto& [tid, op] : rmw_pipeline.tid_to_op_map) {
    if (auto* cb = dynamic_cast<C_AllSubWritesCommited*>(op->on_all_commit)) {
      cb->cancel(e_actingset_changed);
      op->on_all_commit = nullptr;
      delete cb;
    }
  }
  ec_omap_journal.clear_all();
  rmw_pipeline.on_change();
  rmw_pipeline.pending_roll_forward.clear();
  read_pipeline.on_change();
  rmw_pipeline.on_change2();
}

ECBackend::interruptible_future<int>
ECBackend::check_rmw_reads(crimson::osd::ObjectContextRef obc,
			   crimson::osd::ObjectContextRef rollback_to,
			   const ceph::os::Transaction& txn)
{
  auto t = ECCrimsonOp::translate_transaction(
    ceph::os::Transaction(txn), std::move(obc), nullptr,
    std::move(rollback_to), nullptr);
  // If the interval changes, the promise is dropped with the read, and the
  // interruption covers the broken promise.
  auto promise = seastar::make_lw_shared<seastar::promise<int>>();
  auto checked = promise->get_future();
  const bool reads = rmw_pipeline.check_reads(
    ECCommon::get_write_plan(sinfo, *t, read_pipeline, rmw_pipeline, &dpp),
    [promise](int r) { promise->set_value(r); });
  if (!reads) {
    promise->set_value(0);
  }
  return interruptor::make_interruptible(std::move(checked));
}

ECBackend::rep_op_fut_t
ECBackend::submit_transaction(const std::set<pg_shard_t> &pg_shards,
                              crimson::osd::ObjectContextRef&& obc,
			      crimson::osd::ObjectContextRef&& new_clone,
			      crimson::osd::ObjectContextRef&& rollback_to,
			      crimson::osd::ObjectContextRef&& head_obc,
                              ceph::os::Transaction&& txn,
                              osd_op_params_t&& osd_op_p,
                              epoch_t min_epoch, epoch_t max_epoch,
			      std::vector<pg_log_entry_t>&& log_entries,
                              const PGLog &pg_log)
{
  LOG_PREFIX(ECBackend::submit_transaction);
  const hobject_t& hoid = obc->obs.oi.soid;
  DEBUGDPP("hoid={} attr_cache={}", dpp, hoid, obc->attr_cache);
  crimson::osd::ObjectContextRef clone = new_clone;
  std::optional<hobject_t> rollback_source;
  if (rollback_to) {
    rollback_source = rollback_to->get_oid();
  }
  const hobject_t head = hoid;
  const eversion_t version = osd_op_p.at_version;
  auto op =
    std::make_unique<ECCrimsonOp>(
      std::move(txn), std::move(obc), std::move(new_clone),
      std::move(rollback_to), std::move(head_obc), pg_log, pg,
      std::move(rollback_source), rmw_pipeline);
  auto awaiting_push = op->awaiting_push;
  auto skipped_rollback = op->skipped_rollback;
  op->hoid = hoid;
  op->delta_stats = osd_op_p.delta_stats;
  op->version = osd_op_p.at_version;
  op->trim_to = osd_op_p.pg_trim_to;
  op->pg_committed_to = std::max(
    {osd_op_p.pg_committed_to,
     pg.get_pg_committed_to(),
     rmw_pipeline.committed_to});
  op->log_entries = std::move(log_entries);
  //std::swap(op->updated_hit_set_history, hset_history);
  auto on_all_commit = new C_AllSubWritesCommited(
    pg, op->version, pg.get_last_complete());
  op->on_all_commit = on_all_commit;
  op->tid = shard_services.get_tid();
  op->reqid = osd_op_p.req_id;
  op->client_op = nullptr; //client_op;
  //if (client_op) {
  //  op->trace = client_op->pg_trace;
  //}
  op->plan = ECCommon::get_write_plan(
    sinfo,
    *(op->t),
    read_pipeline,
    rmw_pipeline,
    &dpp);
  const auto tid = op->tid;
  INFODPP("tid={} hoid={} starting", dpp, tid, op->hoid);
  rmw_pipeline.start_rmw(std::move(op));
  DEBUGDPP("tid={} started ec op", dpp, tid);
  return make_ready_future<rep_op_ret_t>(
    seastar::now(),
    interruptor::make_interruptible(
      on_all_commit->get_future()
    ).then_interruptible([FNAME, tid, clone, awaiting_push, skipped_rollback,
			  head, version, this] {
      DEBUGDPP("tid={} finished completely", dpp, tid);
      if (clone && !awaiting_push->empty() && pg.has_backfill_state()) {
	// Backfill has passed the place of the clone, which sorts before the
	// head: nobody else pushes it. See ReplicatedBackend and
	// https://tracker.ceph.com/issues/68808. If the op deleted the head,
	// the push that is queued for the head removes it from the peers.
	pg.enqueue_push_for_backfill(
	  clone->obs.oi.soid, clone->obs.oi.version, *awaiting_push);
      }
      if (!skipped_rollback->empty() && pg.has_backfill_state()) {
	pg.enqueue_push_for_backfill(head, version, *skipped_rollback);
      }
      return seastar::now();
    })
  );
}

seastar::future<>
ECBackend::request_committed(const osd_reqid_t& reqid,
			     const eversion_t& version)
{
  LOG_PREFIX(ECBackend::request_committed);
  for (const auto& [tid, op] : rmw_pipeline.tid_to_op_map) {
    // a write that rolls the log forward has no callback
    auto* cb = dynamic_cast<C_AllSubWritesCommited*>(op->on_all_commit);
    if (cb && std::any_of(
	  op->log_entries.begin(), op->log_entries.end(),
	  [&version](const pg_log_entry_t& e) {
	    return e.version == version;
	  })) {
      DEBUGDPP("reqid={} version={} waiting for tid={}",
	       dpp, reqid, version, tid);
      return cb->get_future();
    }
  }
  // not in flight, so every shard has it, or peering has settled it
  return seastar::now();
}

ECBackend::write_iertr::future<>
ECBackend::handle_sub_write(
  pg_shard_t from,
  ECSubWrite &&op,
  ECListener& pg,
  std::optional<ceph::os::Transaction> &&snap_txn)
{
  LOG_PREFIX(ECBackend::handle_sub_write);
  INFODPP("tid={} hoid={} from={}", dpp, op.tid, op.soid, from);
  if (!op.temp_added.empty()) {
    add_temp_obj(std::begin(op.temp_added), std::end(op.temp_added));
  }
  // The operations on the object go first, and those of the log after them,
  // as in the classic OSD: a shard that is not in the acting set rolls the
  // new entry forward as soon as it is logged, and that removes the
  // rollback object that op.t makes.
  ceph::os::Transaction txn = std::move(op.t);
  if (snap_txn) {
    // append() requires matching data_features
    txn.append(*snap_txn);
  }
  if (op.backfill_or_async_recovery) {
    for (const auto& obj : op.temp_removed) {
      INFODPP("tid={} hoid={} removing object since we won't get the transaction",
	      dpp, op.tid, obj);
      txn.remove(coll->get_cid(),
		 ghobject_t{obj, ghobject_t::NO_GEN, get_shard()});
    }
  }
  clear_temp_objs(op.temp_removed);
  DEBUGDPP("tid={} hoid={} missing before", dpp, op.tid, op.soid);

  // flag set to true during async recovery
  bool async = false;
  if (pg.is_missing_object(op.soid)) {
    async = true;
    DEBUGDPP("tid={} hoid={} is missing", dpp, op.tid, op.soid);
    for (const auto& e: op.log_entries) {
      DEBUGDPP("tid={} add_next_event entry={} is_delete={}",
	       dpp, op.tid, e, e.is_delete());
      pg.add_local_next_event(e);
    }
  }
  pg.log_operation(
    std::move(op.log_entries),
    op.updated_hit_set_history,
    op.trim_to,
    op.pg_committed_to,
    op.pg_committed_to,
    !op.backfill_or_async_recovery,
    txn,
    async);
  if (op.at_version != eversion_t()) {
    // dummy rollforward transaction doesn't get at_version
    // (and doesn't advance it)
    pg.op_applied(op.at_version);
    // log_operation() has already moved last_complete past this write, so
    // without this a scrub would scan the object before the write commits.
    this->pg.scrubber.on_rep_op_submitted(op.at_version);
  }
  DEBUGDPP("line={}", dpp, __LINE__);
  // op is the caller's: copy what is needed after the commit
  const auto tid = op.tid;
  const auto at_version = op.at_version;
  // submitted before the first suspension, as the callers count on
  co_await interruptor::make_interruptible(
    crimson::os::with_store_do_transaction(store, coll, std::move(txn)));
  DEBUGDPP("tid={} transaction commited!", dpp, tid);
  // Only now is the write (including backfill/async-recovery sub-writes)
  // actually durable in the local object store; let a waiting scrub
  // chunk scan on this shard proceed against it.
  if (at_version != eversion_t()) {
    pg.on_sub_write_applied(at_version);
  }
}

ECBackend::ll_read_ierrorator::future<>
ECBackend::local_sub_read(ECSubRead op)
{
  const auto in_progress = local_ops.hold();
  auto earlier_writes = wait_for_sub_writes(op);
  pending_sub_op_t unread_op{*this, op};
  co_await interruptor::make_interruptible(std::move(earlier_writes));
  auto read = handle_rep_read_op(op);
  const bool ready = read.available();
  auto reply = co_await std::move(read);
  // the reply can start the next op, which may write what this one read
  unread_op.release();
  if (ready) {
    // Don't reply on the caller's stack: ECExtentCache may still be
    // iterating its ops.
    co_await interruptor::make_interruptible(seastar::yield());
  }
  co_await handle_rep_read_reply(reply);
}

void ECBackend::handle_sub_read_n_reply(
  pg_shard_t from,
  ECSubRead &op,
  const ZTracer::Trace &)
{
  std::ignore = local_sub_read(std::move(op));
}

void ECBackend::handle_sub_write(
  pg_shard_t from,
  OpRequestRef msg,
  ECSubWrite &op,
  const ZTracer::Trace &trace,
  ECListener& eclistener)
{
  LOG_PREFIX(ECBackend::handle_sub_write);
  const auto tid = op.tid;
  DEBUGDPP("tid={} hoid={}", dpp, tid, op.soid);
  // ECCommon's listener is the PG (PGBackend::create())
  std::ignore = handle_local_sub_write(
    from, op, static_cast<crimson::osd::PG&>(eclistener)
  ).handle_error_interruptible(
    crimson::ct_error::assert_all("unexpected error"));
}

ECBackend::write_iertr::future<>
ECBackend::handle_local_sub_write(
  pg_shard_t from,
  ECSubWrite &op,
  crimson::osd::PG& pg)
{
  LOG_PREFIX(ECBackend::handle_local_sub_write);
  const auto in_progress = local_ops.hold();
  const auto tid = op.tid;
  auto earlier_reads = wait_for_sub_reads(op);
  pending_sub_op_t uncommitted_write{*this, op};
  std::optional<seastar::semaphore_units<>> in_order;
  if (!updates_snap_map(op) && earlier_reads.available()) {
    in_order = seastar::try_get_units(local_log_order, 1);
  }
  if (in_order) {
    // none waits: apply it at once, as before
    auto committed = handle_sub_write(from, std::move(op), pg, std::nullopt);
    in_order->return_all();
    co_await std::move(committed);
  } else {
    // The snap mapper reads the store, so it can wait, and so can the earlier
    // reads. The sub-writes must reach the log in order. op is on the caller's
    // stack.
    ECSubWrite held;
    held.claim(op);
    in_order = co_await interruptor::make_interruptible(
      seastar::get_units(local_log_order, 1));
    co_await interruptor::make_interruptible(std::move(earlier_reads));
    auto [committed] = co_await submit_sub_write(
      from, std::move(held), pg);
    in_order->return_all();
    co_await std::move(committed);
  }
  // the reply can start the next op, which may read what this one wrote
  uncommitted_write.release();
  ECListener& listener = pg;
  assert(listener.pgb_is_primary());
  ECSubWriteReply reply;
  reply.tid = tid;
  //reply.last_complete = last_complete;
  reply.committed = true;
  reply.applied = true;
  reply.from = listener.whoami_shard();
  DEBUGDPP("tid={} reply_from={}", dpp, tid, reply.from);
  co_await handle_rep_write_reply(std::move(reply));
}

ECBackend::interruptible_future<ECBackend::rep_write_ret_t>
ECBackend::submit_sub_write(
  pg_shard_t from,
  ECSubWrite &&op,
  crimson::osd::PG& pg)
{
  std::optional<ceph::os::Transaction> snap_txn;
  auto submit = [&]() -> interruptible_future<> {
    return handle_sub_write(
      from, std::move(op), pg, std::move(snap_txn)
    ).handle_error_interruptible(
      crimson::ct_error::assert_all("unexpected error"));
  };
  if (!updates_snap_map(op)) {
    co_return rep_write_ret_t(submit());
  }
  snap_txn.emplace(op.t.get_data_features());
  auto [committed] = co_await pg.update_snap_map_and_submit(
    op.log_entries, *snap_txn, submit);
  co_return rep_write_ret_t(std::move(committed));
}

seastar::future<seastar::semaphore_units<>>
ECBackend::order_local_log()
{
  return seastar::get_units(local_log_order, 1);
}

ECBackend::interruptible_future<ECBackend::rep_write_ret_t>
ECBackend::handle_rep_write_op(
  Ref<MOSDECSubOpWrite> m,
  crimson::osd::PG& pg)
{
  LOG_PREFIX(ECBackend::handle_rep_write_op);
  const auto tid = m->op.tid;
  DEBUGDPP("tid={} hoid={} from={}", dpp, tid, m->op.soid, m->op.from);
  // The snap mapper reads the store, so this can wait. ECRepRequest holds
  // the PG's repop_pipeline process stage until this returns, so sub-writes
  // and log updates still reach the log in order.
  auto [committed] = co_await submit_sub_write(
    m->op.from, std::move(m->op), pg);
  co_return rep_write_ret_t(
    std::move(committed).then_interruptible([&pg] {
      std::ignore = pg;
      assert(!pg.pgb_is_primary());
    }));
}

ECBackend::write_iertr::future<>
ECBackend::handle_rep_write_reply(ECSubWriteReply&& op)
{
  LOG_PREFIX(ECBackend::handle_rep_write_reply);
  DEBUGDPP("tid={} handling reply from osd={}", dpp, op.tid, op.from.osd);
  auto it = rmw_pipeline.tid_to_op_map.find(op.tid);
  if (it == rmw_pipeline.tid_to_op_map.end()) {
    WARNDPP("tid={} not found in tid_to_op_map (cancelled by interval change)",
            dpp, op.tid);
    return write_iertr::now();
  }
  const auto& from = op.from;
  auto& wop = *it->second;
  if (op.committed) {
    // TODO: trace.event("sub write committed");
    DEBUGDPP("tid={} hoid={} from={} pending_commits={}",
	     dpp, op.tid, wop.hoid, from, wop.pending_commits);
    ceph_assert(wop.pending_commits > 0);
    --wop.pending_commits;
    // update_peer_last_complete_ondisk() is called by the higher
    // layer handler: PG::handle_rep_write_reply().
  }
  if (wop.pending_commits == 0) {
    rmw_pipeline.try_finish_rmw();
  }
  return write_iertr::now();
}

ECBackend::ll_read_errorator::future<ceph::bufferlist>
ECBackend::maybe_chunked_read(
  const hobject_t& obj,
  const ECSubRead& op,
  const uint64_t off,
  const uint64_t size,
  const uint32_t flags)
{
  LOG_PREFIX(ECBackend::maybe_chunked_read);
  DEBUGDPP("tid={} hoid={} off={} size={} flags={}", dpp, op.tid, obj, off, size, flags);
  DEBUGDPP("tid={} ghobj={}", dpp, op.tid, ghobject_t{obj, ghobject_t::NO_GEN, get_shard()});
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
    store,
    coll, ghobject_t{obj, ghobject_t::NO_GEN, get_shard()}, off, size, flags);
}

void ECBackend::objects_read_and_reconstruct(
  const std::map<hobject_t, std::list<ec_align_t>> &reads,
  bool fast_read,
  uint64_t object_size,
  GenContextURef<ec_extents_t &&> &&func)
{
  return read_pipeline.objects_read_and_reconstruct(
    reads, fast_read, object_size, std::move(func));
}

void ECBackend::objects_read_and_reconstruct_for_rmw(
  std::map<hobject_t, ECCommon::read_request_t> &&to_read,
  GenContextURef<ECCommon::ec_extents_t&&> &&func)
{
  return read_pipeline.objects_read_and_reconstruct_for_rmw(
    std::move(to_read), std::move(func));
}

ECBackend::ll_read_ierrorator::future<ECSubReadReply>
ECBackend::handle_rep_read_op(Ref<MOSDECSubOpRead> m)
{
  return handle_rep_read_op(m->op).finally([m=std::move(m)] {});
}

ECBackend::ll_read_ierrorator::future<ECSubReadReply>
ECBackend::handle_rep_read_op(ECSubRead& op)
{
  LOG_PREFIX(ECBackend::handle_rep_read_op);
  using read_ertr = crimson::os::FuturizedStore::Shard::read_errorator;
  ECSubReadReply reply;
  reply.from = whoami;
  reply.tid = op.tid;
  DEBUGDPP("tid={} to_read={}", dpp, op.tid, op.to_read);
  // The reads suspend (AlienStore completes them on its own threads), so
  // op, which holds the extent lists, must outlive the loops. It does: the
  // caller keeps it until the returned future resolves.
  for (const auto& [obj, op_list] : op.to_read) {
    for (const auto& [off, size, flags] : op_list) {
      // `obj=obj` is workaround for Clang's bug:
      // https://www.reddit.com/r/LLVM/comments/s0ykcj/why_does_clang_fail_with_error_reference_to_local/?rdt=36162
      co_await interruptor::make_interruptible(maybe_chunked_read(
        obj, op, off, size, flags
      ).safe_then([&reply, obj=obj, off=off, size=size, FNAME,
                   &dpp=this->dpp] (auto&& result_bl) {
        DEBUGDPP("tid={} hoid={} requested={} len={}", dpp, reply.tid, obj, size, result_bl.length());
        if (reply.errors.contains(obj)) {
          // another extent of the object failed: the reply carries the error
          // and no data for it, as classic handle_sub_read() does
          return read_ertr::now();
        }
        reply.buffers_read[obj].emplace_back(off, std::move(result_bl));
        return read_ertr::now();
      }).handle_error(read_ertr::all_same_way([&reply, obj=obj, FNAME, this] (const auto& e) {
        assert(e.value() > 0);
        if (e.value() == ENOENT && fast_read) {
          // a fast read asks every shard, and one being recovered may not
          // have the object yet
          INFODPP("tid={} hoid={} ENOENT reading, fast read, probably ok", dpp, reply.tid, obj);
        } else {
          ERRORDPP("tid={} hoid={} error={} reading", dpp, reply.tid, obj, e.value());
          pg.get_clog_error() << "Error " << -e.value()
                              << " reading object " << obj;
        }
        // either way the shard has no data for the object, as classic
        // handle_sub_read() reports it, with the first error
        reply.buffers_read.erase(obj);
        reply.errors.emplace(obj, -e.value());
        return read_ertr::now();
      })));
    }
  }
  DEBUGDPP("tid={} attrs_to_read={}", dpp, op.tid, op.attrs_to_read.size());
  for (const auto& obj_attr : op.attrs_to_read) {
    DEBUGDPP("tid={} hoid={} fulfilling attr request", dpp, reply.tid, obj_attr);
    if (reply.errors.count(obj_attr)) {
      continue;
    }
    co_await interruptor::make_interruptible(
      crimson::os::with_store<&crimson::os::FuturizedStore::Shard::get_attrs>(
        store, coll, ghobject_t{obj_attr, ghobject_t::NO_GEN, get_shard()}, 0
      ).safe_then([&reply, obj_attr] (auto&& attrs) {
        reply.attrs_read[obj_attr] = std::move(attrs);
        return read_ertr::now();
      }, read_ertr::all_same_way([&reply, obj_attr] (const auto& e) {
        assert(e.value() > 0);
        reply.attrs_read.erase(obj_attr);
        reply.buffers_read.erase(obj_attr);
        reply.errors[obj_attr] = -e.value();
        return read_ertr::now();
      })));
  }
  co_return std::move(reply);
}

ECBackend::ll_read_ierrorator::future<>
ECBackend::handle_rep_read_reply(Ref<MOSDECSubOpReadReply> m)
{
  return handle_rep_read_reply(m->op).finally([m=std::move(m)] {});
}

ECBackend::ll_read_ierrorator::future<>
ECBackend::handle_rep_read_reply(ECSubReadReply& mop)
{
  LOG_PREFIX(ECBackend::handle_rep_read_reply);
  const auto& from = mop.from;
  DEBUGDPP("from={} reply={}", dpp, from, mop);
  if (!read_pipeline.tid_to_read_map.contains(mop.tid)) {
    //canceled
    DEBUGDPP("tid={} canceled", dpp, mop.tid);
    return ll_read_ierrorator::now();
  }
  auto& rop = read_pipeline.tid_to_read_map.at(mop.tid);
  merge_sub_read_reply(
    sinfo, read_pipeline.get_parent()->get_pool().supports_omap(), mop,
    rop.to_read, rop.complete, rop.debug_log, &dpp);
  {
    auto it = read_pipeline.shard_to_read_map.find(from);
    assert(it != std::end(read_pipeline.shard_to_read_map));
    // second is a set of all ongoing requests
    auto& txc_registry = it->second;
    assert(txc_registry.contains(mop.tid));
    txc_registry.erase(mop.tid);
  }
  assert(rop.in_progress.contains(from));
  rop.in_progress.erase(from);
  // For redundant reads check for completion as each shard comes in,
  // or in a non-recovery read check for completion once all the shards read.
  unsigned is_complete = 0;
  bool need_resend = false;
  bool all_sub_reads_done = rop.in_progress.empty();
  if (rop.do_redundant_reads || all_sub_reads_done) {
    for (auto &&[oid, read_result]: rop.complete) {
      shard_id_set have;
      read_result.processed_read_requests.populate_shard_id_set(have);
      shard_id_set dummy_minimum;
      shard_id_set want_to_read;
      rop.to_read.at(oid).shard_want_to_read.
          populate_shard_id_set(want_to_read);

      // If all reads are done, we can safely assume that zero buffers can
      // be applied.
      if (all_sub_reads_done) {
        rop.to_read.at(oid).zeros_for_decode.populate_shard_id_set(have);
      }

      int err = -EIO; // If attributes needed but not read.
      if (!rop.to_read.at(oid).want_attrs || rop.complete.at(oid).attrs) {
        err = ec_impl->minimum_to_decode(want_to_read, have, dummy_minimum);
      }

      if (err) {
	DEBUGDPP("tid={} hoid={} minimum_to_decode failed err={}", dpp, mop.tid, oid, err);
        if (all_sub_reads_done) {
          // If we don't have enough copies, try other pg_shard_ts if available.
          // During recovery there may be multiple osds with copies of the same shard,
          // so getting EIO from one may result in multiple passes through this code path.
          int r = read_pipeline.send_all_remaining_reads(oid, rop);
          if (r == 0) {
            // We found that new reads are required to do a decode.
            need_resend = true;
            continue;
           }
          // else insufficient shards are available, keep the errors.

          // Couldn't read any additional shards so handle as completed with errors
          // We don't want to confuse clients / RBD with objectstore error
          // values in particular ENOENT.  We may have different error returns
          // from different shards, so we'll return minimum_to_decode() error
          // (usually EIO) to reader.  It is likely an error here is due to a
          // damaged pg.
          rop.complete.at(oid).r = err;
          ++is_complete;
        }
      }

      if (!err) {
        ceph_assert(rop.complete.at(oid).r == 0);
        if (!rop.complete.at(oid).errors.empty()) {
	  using crimson::common::local_conf;
	  if (local_conf()->osd_read_ec_check_for_errors) {
            err = rop.complete.at(oid).errors.begin()->second;
	    INFODPP("tid={} hoid={} not ignoring errors, use one shard err={}",
		    dpp, mop.tid, oid, err);
            rop.complete.at(oid).r = err;
	  } else {
	    INFODPP("tid={} hoid={} error(s) ignored, enough copies available",
		    dpp, mop.tid, oid);
            rop.complete.at(oid).errors.clear();
	  }
        }
        // avoid re-read for completed object as we may send remaining reads for uncopmpleted objects
        rop.to_read.at(oid).shard_reads.clear();
        rop.to_read.at(oid).want_attrs = false;
        ++is_complete;
      }
    }
  }
  if (need_resend) {
    read_pipeline.do_read_op(rop);
  } else if (rop.in_progress.empty() ||
             is_complete == rop.complete.size()) {
    DEBUGDPP("complete readop={}", dpp, rop);
    /* If do_redundant_reads is set then there might be some in progress
     * reads remaining.  We need to make sure that these non-read shards
     * do not get padded. If there was no in progress read, then the zero
     * padding is allowed to stay.
     */
    for (auto pg_shard : rop.in_progress) {
      for (auto &&[oid, read] : rop.to_read) {
        read.zeros_for_decode.erase(sinfo.get_rel_shard(pg_shard.shard));
      }
    }
    read_pipeline.complete_read_op(std::move(rop));
  } else {
    INFODPP("readop={} not completed yet", dpp, rop);
  }
  return ll_read_ierrorator::now();
}

PGBackend::get_attr_ierrorator::future<ceph::bufferlist>
ECBackend::getxattr(
  const hobject_t& soid,
  std::string&& key) const
{
  // every shard that can be the primary has all the xattrs of the object
  return seastar::do_with(std::move(key), [this, &soid](auto &key) {
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::get_attr>(
      store, coll,
      ghobject_t{soid, ghobject_t::NO_GEN, get_shard()}, key, 0);
  });
}

} // namespace crimson::osd
