// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <chrono>
#include <boost/intrusive/list.hpp>
#include <boost/intrusive_ptr.hpp>
#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/timer.hh>
#include "crimson/common/exception.h"
#include "erasure-code/ErasureCodeInterface.h"
#include "erasure-code/ErasureCodePlugin.h"
#include "include/buffer_fwd.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "osd/ECCommon.h"
#include "osd/ECUtil.h"
#include "osd/osd_types.h"
#include "pg_backend.h"

namespace crimson::osd {

class PG;

class ECBackend : public PGBackend,
		  public ECCommon
{
  static ceph::ErasureCodeInterfaceRef create_ec_impl(
    const ec_profile_t& ec_profile);

public:
  ECBackend(pg_shard_t whoami,
	    crimson::osd::PG& pg,
	    CollectionRef coll,
	    crimson::osd::ShardServices& shard_services,
	    store_index_t store_index,
	    const ec_profile_t& ec_profile,
	    uint64_t stripe_width,
	    bool fast_read,
	    bool allows_ecoverwrites,
	    DoutPrefixProvider &dpp,
	    ECListener &eclistener);
  ~ECBackend() override {
    rmw_pipeline.cancel_deferred_roll_forward();
  }
  seastar::future<> stop() final {
    rmw_pipeline.cancel_deferred_roll_forward();
    return seastar::now();
  }
  void on_actingset_changed(bool same_primary) final;

  // the outer future resolves once the sub-write is in the log and
  // submitted to the store, the inner one once it is committed
  using rep_write_ret_t = std::tuple<interruptible_future<>>;
  interruptible_future<rep_write_ret_t> handle_rep_write_op(
    Ref<MOSDECSubOpWrite>,
    crimson::osd::PG& pg);
  write_iertr::future<> handle_rep_write_reply(ECSubWriteReply&& op);
  ll_read_ierrorator::future<ECSubReadReply> handle_rep_read_op(ECSubRead&);
  ll_read_ierrorator::future<ECSubReadReply> handle_rep_read_op(Ref<MOSDECSubOpRead>);
  ll_read_ierrorator::future<> handle_rep_read_reply(ECSubReadReply& mop);
  ll_read_ierrorator::future<> handle_rep_read_reply(Ref<MOSDECSubOpReadReply>);
  ll_read_ierrorator::future<> local_sub_read(ECSubRead op);
  // Resolves once every earlier local sub-write is in the log. Hold the
  // units while adding log entries another way.
  interruptible_future<seastar::semaphore_units<>> order_local_log();

  IsPGRecoverablePredicate *get_is_recoverable_predicate() const final {
    return new ECRecPred(&sinfo, ec_impl);
  }
  IsPGReadablePredicate *get_is_readable_predicate() const final {
    return new ECReadPred(whoami, &sinfo, ec_impl);
  }

  PGBackend::get_attr_ierrorator::future<ceph::bufferlist> getxattr(
    const hobject_t& soid,
    std::string&& key) const final;

  bool has_snapsets() const final {
    return !sinfo.is_nonprimary_shard(get_shard());
  }

  // used by PG::PGLogEntryHandler, see osd/PGLogTrimmer.h
  const ECUtil::stripe_info_t &ec_get_sinfo() const {
    return sinfo;
  }
  std::pair<gen_t, bool> omap_get_generation(const hobject_t &hoid) const {
    return ec_omap_journal.get_generation(hoid);
  }
  bool remove_ec_omap_journal_entry(
    const hobject_t &hoid,
    const ECOmapJournalEntry &entry) {
    return ec_omap_journal.remove_entry(hoid, entry);
  }
  void omap_trim_delete_from_journal(
    const hobject_t &hoid,
    const version_t version) {
    ec_omap_journal.trim_delete(hoid, version);
  }

  using PGBackend::omap_get_header;

protected:
  omap_read_iertr::future<ObjectStore::omap_iter_ret_t> omap_iterate(
    const object_info_t& oi,
    ObjectStore::omap_iter_seek_t start_from,
    omap_iterate_cb_t callback) final;
  omap_read_iertr::future<crimson::os::FuturizedStore::Shard::omap_values_t>
  omap_get_values(
    const object_info_t& oi,
    const std::set<std::string>& keys) final;
  ll_read_ierrorator::future<ceph::bufferlist> omap_get_header(
    const object_info_t& oi,
    uint32_t op_flags) final;

private:
  friend class ECRecoveryBackend;

  /// shard omap merged with the journal
  ll_read_ierrorator::future<ObjectStore::omap_iter_ret_t> iterate_omap(
    const hobject_t& hoid,
    ObjectStore::omap_iter_seek_t start_from,
    omap_iterate_cb_t callback);
  ll_read_ierrorator::future<ceph::bufferlist> get_omap_header(
    const hobject_t& hoid,
    uint32_t op_flags);
  /// omap part of a sub-read, for recovery
  ll_read_ierrorator::future<> sub_read_omaps(
    const ECSubRead& op,
    ECSubReadReply& reply);

  ll_read_ierrorator::future<ceph::bufferlist>
  _read(const hobject_t& hoid,
        uint64_t object_size,
        uint64_t off,
        uint64_t len,
        uint32_t flags) final;
  /// this shard's data within the extent
  std::pair<uint64_t, uint64_t> extent_to_shard_extent(
    uint64_t off, uint64_t len) const {
    return sinfo.ro_range_to_shard_range(
      off, len, sinfo.get_raw_shard(get_shard()));
  }
  bool is_direct_read_local(uint64_t off, uint64_t len) const final {
    return extent_to_shard_extent(off, len).second != 0;
  }
  ll_read_ierrorator::future<ceph::bufferlist> _read_local(
    const hobject_t& hoid,
    uint64_t off,
    uint64_t len,
    uint32_t flags) final;
  ll_read_ierrorator::future<sparse_read_result_t> _sparse_read_local(
    const hobject_t& hoid,
    uint64_t off,
    uint64_t len,
    uint32_t flags) final;
  rep_op_fut_t
  submit_transaction(const std::set<pg_shard_t> &pg_shards,
       crimson::osd::ObjectContextRef&& obc,
       crimson::osd::ObjectContextRef&& new_clone,
       crimson::osd::ObjectContextRef&& rollback_to,
       crimson::osd::ObjectContextRef&& head_obc,
       ceph::os::Transaction&& txn,
       osd_op_params_t&& req,
       epoch_t min_epoch, epoch_t max_epoch,
       std::vector<pg_log_entry_t>&& log_entries,
       const PGLog &pg_log) final;
  seastar::future<> request_committed(const osd_reqid_t& reqid,
				       const eversion_t& version) final {
    return seastar::now();
  }

  // snap_txn: the snap mapper keys to apply with the sub-write, if any
  write_iertr::future<> handle_sub_write(
    pg_shard_t from,
    ECSubWrite&& op,
    ECListener& pg,
    std::optional<ceph::os::Transaction> &&snap_txn);
  // the primary's own sub-write, and its reply to itself
  write_iertr::future<> handle_local_sub_write(
    pg_shard_t from,
    ECSubWrite &op,
    crimson::osd::PG& pg);
  // keeps the primary's own sub-writes in order in the log
  seastar::semaphore local_log_order{1};

  void handle_sub_write(
    pg_shard_t from,
    OpRequestRef msg,
    ECSubWrite &op,
    const ZTracer::Trace &trace,
    ECListener& eclistener) override;

  void handle_sub_read_n_reply(
    pg_shard_t from,
    ECSubRead &op,
    const ZTracer::Trace &trace) override;

  ll_read_errorator::future<ceph::bufferlist> maybe_chunked_read(
    const hobject_t& obj,
    const ECSubRead& op,
    std::uint64_t off,
    std::uint64_t size,
    std::uint32_t flags);

  void objects_read_and_reconstruct(
    const std::map<hobject_t, std::list<ec_align_t>> &reads,
    bool fast_read,
    uint64_t object_size,
    GenContextURef<ec_extents_t &&> &&func) override;

  void objects_read_and_reconstruct_for_rmw(
    std::map<hobject_t, read_request_t> &&to_read,
    GenContextURef<ec_extents_t&&> &&func) override;

  // A crimson store shows a transaction only once it commits
  bool reads_see_issued_writes() const final {
    return false;
  }

  crimson::osd::PG& pg;
  ceph::ErasureCodeInterfaceRef ec_impl;
  const ECUtil::stripe_info_t sinfo;

  const bool fast_read;
  const bool allows_ecoverwrites;

  class C_ECReadComplete;
  struct PendingRead : boost::intrusive::list_base_hook<
      boost::intrusive::link_mode<boost::intrusive::auto_unlink>> {
    virtual ~PendingRead() = default;
    virtual void cancel(const crimson::common::actingset_changed& e) = 0;
  };
  // Declared before read_pipeline so in-flight C_ECReadComplete objects
  // unlink safely if read_pipeline is destroyed while reads are pending.
  boost::intrusive::list<
    PendingRead,
    boost::intrusive::constant_time_size<false>> pending_reads;

  ECCommon::ReadPipeline read_pipeline;
  ECCommon::RMWPipeline rmw_pipeline;

  static constexpr std::chrono::milliseconds ROLL_FORWARD_DELAY{500};
  seastar::timer<seastar::lowres_clock> roll_forward_timer;
  // Temporarily set during roll_forward_timer's flush_deferred_roll_forward()
  // so handle_sub_write() hands its local-shard future back to
  // interruptor::with_interruption() instead of detaching it.
  interruptible_future<> *local_sub_write_collector = nullptr;

  bool is_erasure() const override { return true; }
};

}
