#include <seastar/util/defer.hh>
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
    read_pipeline{shard_services.get_cct(), ec_impl, sinfo, &eclistener, *this},
    rmw_pipeline{shard_services.get_cct(), ec_impl, sinfo, &eclistener, *this, shard_services.lookup_ec_extent_cache_lru()},
    roll_forward_timer([this, &pg]() mutable {
      Ref<crimson::osd::PG> pgref(&pg);
      std::ignore = interruptor::with_interruption([this] {
        ceph_assert(!local_sub_write_collector);
        interruptible_future<> sub_write_fut = interruptor::now();
        local_sub_write_collector = &sub_write_fut;
        auto reset_collector = seastar::defer([this] {
          local_sub_write_collector = nullptr;
        });
        rmw_pipeline.flush_deferred_roll_forward();
        return sub_write_fut;
      }, [](std::exception_ptr) {
        // nothing to do, new interval
        return seastar::now();
      }, pgref, pgref->get_osdmap_epoch()
      ).finally([pgref=std::move(pgref)] {});
    })
{
  rmw_pipeline.set_roll_forward_scheduler(
    [this] {
      std::chrono::milliseconds delay = ROLL_FORWARD_DELAY;
      int64_t pct_delay = 0;
      if (this->pg.peering_state.get_pgpool().info.opts.get(
            pool_opts_t::PCT_UPDATE_DELAY, &pct_delay)) {
        delay = std::chrono::seconds(std::max<int64_t>(0, pct_delay));
      }
      roll_forward_timer.rearm(seastar::lowres_clock::now() + delay);
    },
    [this] {
      roll_forward_timer.cancel();
    });
}

class ECBackend::C_ECReadComplete final
  : public GenContext<ECCommon::ec_extents_t&&>,
    public ECBackend::PendingRead {
  hobject_t hoid;
  uint64_t off;
  uint64_t len;
  DoutPrefixProvider& dpp;
  seastar::promise<ceph::bufferlist> promise;
  bool resolved = false;
public:
  C_ECReadComplete(
    const hobject_t& hoid,
    uint64_t off,
    uint64_t len,
    DoutPrefixProvider& dpp)
    : hoid{hoid}, off{off}, len{len}, dpp{dpp} {}

  void finish(ECCommon::ec_extents_t&& results) override {
    unlink();
    if (resolved) {
      return;
    }
    resolved = true;
    LOG_PREFIX(ECBackend::_read);
    ceph_assert(results.size() == 1);
    ceph_assert(results.count(hoid) == 1);
    auto& got = results.at(hoid);
    if (got.err < 0) {
      ceph_abort_msg("implement error handling");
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
  }

  void cancel(const crimson::common::actingset_changed& e) override {
    unlink();
    if (!resolved) {
      resolved = true;
      promise.set_exception(e);
    }
  }

  seastar::future<ceph::bufferlist> get_future() {
    return promise.get_future();
  }
};

ECBackend::ll_read_ierrorator::future<ceph::bufferlist>
ECBackend::_read(const hobject_t& hoid,
                 const uint64_t object_size,
                 const uint64_t off,
                 const uint64_t req_len,
                 const uint32_t flags)
{
  // As a store read: nothing past the end of the object.
  const uint64_t len =
    off < object_size ? std::min(req_len, object_size - off) : 0;
  if (len == 0) {
    return ll_read_ierrorator::make_ready_future<ceph::bufferlist>();
  }
  std::map<hobject_t, std::list<ec_align_t>> reads;
  reads[hoid].emplace_back(ec_align_t{off, len, flags});
  auto on_complete = std::make_unique<C_ECReadComplete>(hoid, off, len, dpp);
  auto ret = on_complete->get_future();
  pending_reads.push_back(*on_complete);
  objects_read_and_reconstruct(
    reads,
    fast_read,
    object_size,
    std::move(on_complete));
  return ret;
}

// The shard's omap merged with its ECOmapJournal.

ECBackend::ll_read_ierrorator::future<ObjectStore::omap_iter_ret_t>
ECBackend::iterate_omap(
  const hobject_t& hoid,
  ObjectStore::omap_iter_seek_t start_from,
  omap_iterate_cb_t callback)
{
  ec_omap::IterateMerger merger(
    ec_omap_journal.get_value_updates(hoid),
    start_from,
    std::move(callback));
  const auto ret = co_await crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::omap_iterate>(
      store, coll, ghobject_t{hoid, ghobject_t::NO_GEN, get_shard()},
      start_from,
      [&merger](std::string_view key, std::string_view value) {
        return merger.on_store_entry(key, value);
      },
      0, nullptr);
  if (ret == ObjectStore::omap_iter_ret_t::STOP) {
    co_return ret;
  }
  co_return merger.finish();
}

ECBackend::omap_read_iertr::future<ObjectStore::omap_iter_ret_t>
ECBackend::omap_iterate(
  const object_info_t& oi,
  ObjectStore::omap_iter_seek_t start_from,
  omap_iterate_cb_t callback)
{
  if (!oi.is_omap()) {
    co_await omap_read_iertr::future<>(crimson::ct_error::enodata::make());
  }
  co_return co_await iterate_omap(oi.soid, start_from, std::move(callback));
}

ECBackend::omap_read_iertr::future<
  crimson::os::FuturizedStore::Shard::omap_values_t>
ECBackend::omap_get_values(
  const object_info_t& oi,
  const std::set<std::string>& keys)
{
  if (!oi.is_omap()) {
    co_await omap_read_iertr::future<>(crimson::ct_error::enodata::make());
  }
  // Updates in update_map take priority over removed_ranges
  auto [update_map, removed_ranges] =
    ec_omap_journal.get_value_updates(oi.soid);
  crimson::os::FuturizedStore::Shard::omap_values_t out;
  std::set<std::string> keys_still_to_get;
  for (const auto& key : keys) {
    if (auto it = update_map.find(key); it != update_map.end()) {
      if (it->second.value) {
        out.emplace(key, *it->second.value);
      }
    } else if (!ec_omap::should_be_removed(removed_ranges, key)) {
      keys_still_to_get.insert(key);
    }
  }
  if (!keys_still_to_get.empty()) {
    auto stored = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::omap_get_values>(
        store, coll, ghobject_t{oi.soid, ghobject_t::NO_GEN, get_shard()},
        keys_still_to_get, 0);
    out.merge(stored);
  }
  co_return out;
}

ECBackend::ll_read_ierrorator::future<ceph::bufferlist>
ECBackend::get_omap_header(
  const hobject_t& hoid,
  uint32_t op_flags)
{
  if (auto header = ec_omap_journal.get_updated_header(hoid)) {
    co_return std::move(*header);
  }
  co_return co_await PGBackend::omap_get_header(
    coll, ghobject_t{hoid, ghobject_t::NO_GEN, get_shard()}, op_flags);
}

ECBackend::ll_read_ierrorator::future<ceph::bufferlist>
ECBackend::omap_get_header(
  const object_info_t& oi,
  uint32_t op_flags)
{
  return get_omap_header(oi.soid, op_flags);
}

// The primary takes nothing else of an object that failed.
static void set_sub_read_error(
  ECSubReadReply& reply,
  const hobject_t& hoid,
  int err)
{
  reply.buffers_read.erase(hoid);
  reply.attrs_read.erase(hoid);
  reply.omap_headers_read.erase(hoid);
  reply.omap_entries_read.erase(hoid);
  reply.omaps_complete.erase(hoid);
  reply.errors[hoid] = err;
}

ECBackend::ll_read_ierrorator::future<>
ECBackend::sub_read_omaps(
  const ECSubRead& op,
  ECSubReadReply& reply)
{
  LOG_PREFIX(ECBackend::sub_read_omaps);
  if (!read_pipeline.get_parent()->get_pool().supports_omap()) {
    co_return;
  }
  // Recovery asks before it knows if the object has omap.
  for (const auto& hoid : op.omap_headers_to_read) {
    if (reply.errors.contains(hoid)) {
      continue;
    }
    auto attrs = reply.attrs_read.find(hoid);
    if (attrs == reply.attrs_read.end()) {
      continue;
    }
    auto oi_attr = attrs->second.find(OI_ATTR);
    if (oi_attr == attrs->second.end()) {
      continue;
    }
    try {
      object_info_t oi;
      auto p = oi_attr->second.cbegin();
      decode(oi, p);
      if (!oi.is_omap()) {
        DEBUGDPP("tid={} hoid={} has no omap", dpp, op.tid, hoid);
        reply.omaps_complete[hoid] = true;
      }
    } catch (ceph::buffer::error& e) {
      ERRORDPP("tid={} hoid={} cannot decode the object info: {}",
               dpp, op.tid, hoid, e.what());
      set_sub_read_error(reply, hoid, -EIO);
    }
  }

  for (const auto& hoid : op.omap_headers_to_read) {
    if (reply.errors.contains(hoid) ||
        reply.omaps_complete.contains(hoid)) {
      continue;
    }
    DEBUGDPP("tid={} hoid={} reading the omap header", dpp, op.tid, hoid);
    co_await get_omap_header(hoid, 0).safe_then_interruptible(
      [&reply, &hoid](ceph::bufferlist&& header) {
        reply.omap_headers_read[hoid] = std::move(header);
        return ll_read_errorator::now();
      }, ll_read_errorator::all_same_way([&reply, &hoid](const auto& e) {
        set_sub_read_error(reply, hoid, -e.value());
        return ll_read_errorator::now();
      }));
  }

  const uint64_t max_entries =
    crimson::common::local_conf()->osd_recovery_max_omap_entries_per_chunk;
  for (const auto& [hoid, read_from] : op.omap_read_from) {
    const auto& [start_key, max_bytes] = read_from;
    if (reply.errors.contains(hoid) ||
        reply.omaps_complete.contains(hoid)) {
      continue;
    }
    DEBUGDPP("tid={} hoid={} reading the omap after key {}",
             dpp, op.tid, hoid, start_key);
    std::map<std::string, ceph::buffer::list> batch;
    uint64_t available = max_bytes;
    co_await iterate_omap(
      hoid,
      ObjectStore::omap_iter_seek_t{
        .seek_position = start_key,
        .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND
      },
      // as classic handle_sub_read()
      [max_entries, &available, &batch]
      (std::string_view key, std::string_view value) {
        const auto num_new_bytes = key.size() + value.size();
        if (const auto num_entries = batch.size(); num_entries > 0) {
          if (max_entries > 0 && num_entries >= max_entries) {
            return ObjectStore::omap_iter_ret_t::STOP;
          }
          if (num_new_bytes >= available) {
            return ObjectStore::omap_iter_ret_t::STOP;
          }
        }
        ceph::buffer::list val_bl;
        val_bl.append(value);
        batch.emplace(key, std::move(val_bl));
        available -= std::min<uint64_t>(available, num_new_bytes);
        return ObjectStore::omap_iter_ret_t::NEXT;
      }
    ).safe_then_interruptible(
      [&reply, &hoid, &batch](ObjectStore::omap_iter_ret_t ret) {
        reply.omaps_complete[hoid] = (ret == ObjectStore::omap_iter_ret_t::NEXT);
        reply.omap_entries_read[hoid] = std::move(batch);
        return ll_read_errorator::now();
      }, ll_read_errorator::all_same_way([&reply, &hoid](const auto& e) {
        set_sub_read_error(reply, hoid, -e.value());
        return ll_read_errorator::now();
      }));
  }
}

struct ECCrimsonOp : ECCommon::RMWPipeline::Op {
  PGTransactionUPtr t;
  const PGLog &pg_log;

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
    // as classic issue_repop() does with ctx->head_obc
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
      case ceph::os::Transaction::OP_MKCOLL:
      case ceph::os::Transaction::OP_RMCOLL:
      case ceph::os::Transaction::OP_COLL_REMOVE:
      case ceph::os::Transaction::OP_COLL_SETATTR:
      case ceph::os::Transaction::OP_COLL_RMATTR:
      case ceph::os::Transaction::OP_COLL_SETATTRS:
      case ceph::os::Transaction::OP_COLL_HINT:
      case ceph::os::Transaction::OP_COLL_SET_BITS:
      case ceph::os::Transaction::OP_COLL_ADD:
      case ceph::os::Transaction::OP_COLL_MOVE_RENAME:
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
       ECCommon::RMWPipeline& rmw_pipeline)
    : Op(rmw_pipeline),
      t(translate_transaction(std::move(t), std::move(obc),
                              std::move(new_clone),
                              std::move(rollback_to),
                              std::move(head_obc))),
      pg_log(pg_log) {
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
  seastar::promise<> on_complete;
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

  PGBackend::interruptible_future<> get_future() {
    return on_complete.get_future();
  }
};

// Each shard's snap mapper must know the clones, as in classic
// log_operation(). See: https://tracker.ceph.com/issues/84624
static bool has_clone_entries(const std::vector<pg_log_entry_t> &log_entries)
{
  return std::any_of(
    log_entries.begin(), log_entries.end(),
    [](const pg_log_entry_t &e) { return e.soid.snap < CEPH_MAXSNAP; });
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
  while (!pending_reads.empty()) {
    pending_reads.front().cancel(e_actingset_changed);
  }
  // peering may drop journaled log entries
  ec_omap_journal.clear_all();
  rmw_pipeline.on_change();
  rmw_pipeline.pending_roll_forward.clear();
  read_pipeline.on_change();
  rmw_pipeline.on_change2();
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
  auto op =
    std::make_unique<ECCrimsonOp>(
      std::move(txn), std::move(obc), std::move(new_clone),
      std::move(rollback_to), std::move(head_obc), pg_log, rmw_pipeline);
  op->hoid = hoid;
  //op->delta_stats = delta_stats;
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
    on_all_commit->get_future().then_interruptible([FNAME, tid, &dpp=this->dpp] {
      DEBUGDPP("tid={} finished completely", dpp, tid);
      return seastar::now();
    })
  );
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
  // txn.append(op.t) requires matching data_features
  ceph::os::Transaction txn{op.t.get_data_features()};
  // As the classic ECBackend::handle_sub_write() does, apply the write
  // before the log update: rolling the log forward can apply the omap
  // updates of an older entry to the object that this write stashes
  // (see pg_log_trim::Trimmer::ec_omap()).
  txn.append(op.t);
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

  // Primary-capable shards journal the deletes too, as classic
  // handle_sub_write().
  if (pg.get_pool().supports_omap() &&
      !pg.pgb_is_primary() &&
      !sinfo.is_nonprimary_shard(pg.whoami_shard().shard)) {
    for (const auto& e : op.log_entries) {
      if (e.is_delete() || e.is_lost_delete() || e.is_replace() ||
          (e.is_clone() && !e.soid.is_snap())) {
        if (!op.backfill_or_async_recovery) {
          DEBUGDPP("tid={} appending delete to journal: {} version={}",
                   dpp, op.tid, e.soid, e.version.version);
          ec_omap_journal.append_delete(
            e.soid, e.version.version, e.is_lost_delete());
        }
      }
    }
  }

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
  // snap mapper keys are not log keys: their place after the log is fine
  if (snap_txn) {
    txn.append(*snap_txn);
  }
  DEBUGDPP("line={}", dpp, __LINE__);
  if (op.at_version != eversion_t()) {
    // dummy rollforward transaction doesn't get at_version
    // (and doesn't advance it)
    pg.op_applied(op.at_version);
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
  auto read = handle_rep_read_op(op);
  const bool ready = read.available();
  auto reply = co_await std::move(read);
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
  Ref<crimson::osd::PG> pgref(&pg);
  auto fut = handle_local_sub_write(
    from, op, static_cast<crimson::osd::PG&>(eclistener)
  ).handle_error_interruptible(
    crimson::ct_error::assert_all("unexpected error")
  ).finally([pgref=std::move(pgref)] {});
  if (local_sub_write_collector) {
    *local_sub_write_collector = std::move(fut);
  } else {
    std::ignore = std::move(fut);
  }
}

ECBackend::write_iertr::future<>
ECBackend::handle_local_sub_write(
  pg_shard_t from,
  ECSubWrite &op,
  crimson::osd::PG& pg)
{
  LOG_PREFIX(ECBackend::handle_local_sub_write);
  const auto tid = op.tid;
  const bool update_snaps = !op.backfill_or_async_recovery &&
    has_clone_entries(op.log_entries);
  std::optional<seastar::semaphore_units<>> in_order;
  if (!update_snaps) {
    in_order = seastar::try_get_units(local_log_order, 1);
  }
  if (in_order) {
    // none waits: apply it at once
    auto committed = handle_sub_write(from, std::move(op), pg, std::nullopt);
    in_order->return_all();
    co_await std::move(committed);
  } else {
    // update_snap_map() can wait; op is on the caller's stack, so take it
    ECSubWrite held;
    held.claim(op);
    auto units = co_await interruptor::make_interruptible(
      seastar::get_units(local_log_order, 1));
    std::optional<ceph::os::Transaction> snap_txn;
    if (update_snaps) {
      snap_txn.emplace(held.t.get_data_features());
      co_await pg.update_snap_map(held.log_entries, *snap_txn);
    }
    auto committed = handle_sub_write(
      from, std::move(held), pg, std::move(snap_txn));
    units.return_all();
    co_await std::move(committed);
  }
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

ECBackend::interruptible_future<seastar::semaphore_units<>>
ECBackend::order_local_log()
{
  return interruptor::make_interruptible(seastar::get_units(local_log_order, 1));
}

ECBackend::interruptible_future<ECBackend::rep_write_ret_t>
ECBackend::handle_rep_write_op(
  Ref<MOSDECSubOpWrite> m,
  crimson::osd::PG& pg)
{
  LOG_PREFIX(ECBackend::handle_rep_write_op);
  const auto tid = m->op.tid;
  DEBUGDPP("tid={} hoid={} from={}", dpp, tid, m->op.soid, m->op.from);
  std::optional<ceph::os::Transaction> snap_txn;
  if (!m->op.backfill_or_async_recovery &&
      has_clone_entries(m->op.log_entries)) {
    // update_snap_map() can wait; ECRepRequest holds the process stage, so
    // the log order is kept
    snap_txn.emplace(m->op.t.get_data_features());
    co_await pg.update_snap_map(m->op.log_entries, *snap_txn);
  }
  co_return rep_write_ret_t(
    handle_sub_write(
      m->op.from, std::move(m->op), pg, std::move(snap_txn)
    ).handle_error_interruptible(
      crimson::ct_error::assert_all("unexpected error")
    ).then_interruptible([&pg] {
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

// as the classic ECBackend::objects_read_local()
ECBackend::ll_read_ierrorator::future<ceph::bufferlist>
ECBackend::_read_local(
  const hobject_t& hoid,
  uint64_t off,
  uint64_t len,
  uint32_t flags)
{
  LOG_PREFIX(ECBackend::_read_local);
  const auto [shard_off, shard_len] = extent_to_shard_extent(off, len);
  DEBUGDPP("hoid={} {}~{} shard {}~{}",
           dpp, hoid, off, len, shard_off, shard_len);
  if (!shard_len) {
    // the store would read the whole object for 0~0
    co_return ceph::bufferlist{};
  }
  co_return co_await interruptor::make_interruptible(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
      store, coll, ghobject_t{hoid, ghobject_t::NO_GEN, get_shard()},
      shard_off, shard_len, flags));
}

// Reads the shard range dense, where the classic
// ECBackend::objects_readv_sync() reads only the extents of a fiemap.
ECBackend::ll_read_ierrorator::future<ECBackend::sparse_read_result_t>
ECBackend::_sparse_read_local(
  const hobject_t& hoid,
  uint64_t off,
  uint64_t len,
  uint32_t flags)
{
  const auto [shard_off, shard_len] = extent_to_shard_extent(off, len);
  sparse_read_result_t result;
  auto& [extents, bl] = result;
  bl = co_await _read_local(hoid, off, len, flags);
  if (bl.length()) {
    sinfo.shard_range_to_ro_extents(get_shard(), shard_off, bl.length(),
                                    extents);
  }
  co_return result;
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
  // op holds the extent lists across the reads; the caller keeps it alive.
  // See: https://tracker.ceph.com/issues/84439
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
          // another extent failed: send only the error, as classic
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
          // TODO: clog error logging
        }
        // send the first error and no data, as classic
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
  co_await sub_read_omaps(op, reply);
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

      int err = -EIO; // If attributes or the omap needed but not read.
      const auto& to_read = rop.to_read.at(oid);
      const auto& complete = rop.complete.at(oid);
      const bool attrs_satisfied = !to_read.want_attrs || complete.attrs;
      // the omap comes from one shard: it must not have failed
      bool omap_satisfied = true;
      if (read_pipeline.get_parent()->get_pool().supports_omap() &&
          (to_read.want_omap_header || to_read.want_omap_keys)) {
        for (const auto& [shard, shard_read] : to_read.shard_reads) {
          if (shard_read.omap_source) {
            if (complete.errors.contains(shard_read.pg_shard)) {
              omap_satisfied = false;
            }
            break;
          }
        }
      }
      if (attrs_satisfied && omap_satisfied) {
        err = ec_impl->minimum_to_decode(want_to_read, have, dummy_minimum);
      }

      if (err) {
	DEBUGDPP("tid={} hoid={} minimum_to_decode failed err={}", dpp, mop.tid, oid, err);
        if (all_sub_reads_done) {
          // If we don't have enough copies, try other pg_shard_ts if available.
          // During recovery there may be multiple osds with copies of the same shard,
          // so getting EIO from one may result in multiple passes through this code path.
          int r = read_pipeline.send_all_remaining_reads(oid, rop);
          if (r == 0 && !rop.do_redundant_reads) {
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
  // ENOSUPP! ECBackend reads xattr solely from the ObjectContext::attr_cache
  return crimson::ct_error::enodata::make();
}

} // namespace crimson::osd
