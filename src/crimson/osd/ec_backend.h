// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <optional>
#include <set>
#include <vector>

#include <boost/intrusive_ptr.hpp>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shared_future.hh>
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

  // the sub-ops that this shard has received and not yet done, by the objects
  // that they change or read
  using extents_t = decltype(ECSubRead::to_read)::mapped_type;
  struct sub_op_t {
    seastar::shared_promise<> done;
    // for a sub-read that only reads data: what it reads
    std::optional<extents_t> extents;
  };
  using sub_ops_t = std::multimap<hobject_t, sub_op_t>;
  sub_ops_t uncommitted; // the sub-writes
  sub_ops_t unread;      // the sub-reads
  // With txn, only for the sub-ops that read something which txn changes
  static seastar::future<> wait_for_sub_ops(
    const sub_ops_t& pending,
    const std::set<hobject_t>& objects,
    ceph::os::Transaction* txn = nullptr);
  static bool changes_data(
    ceph::os::Transaction& txn,
    const hobject_t& obj,
    const extents_t& extents);

public:
  // Keeps a sub-op in uncommitted or unread. Create it when the sub-op
  // arrives, before anything that waits.
  class pending_sub_op_t {
    sub_ops_t& pending;
    std::vector<sub_ops_t::iterator> entries;
    void add(const hobject_t& obj,
	     std::optional<extents_t> extents = std::nullopt);
  public:
    pending_sub_op_t(ECBackend& backend, const ECSubWrite& op);
    pending_sub_op_t(ECBackend& backend, const ECSubRead& op);
    pending_sub_op_t(const pending_sub_op_t&) = delete;
    pending_sub_op_t& operator=(const pending_sub_op_t&) = delete;
    ~pending_sub_op_t() {
      release();
    }
    // the sub-write is committed or the sub-read has its data, or it will not
    // be done
    void release();
  };
  // Every shard must do the sub-reads and sub-writes of an object in the order
  // in which they arrive. The primary can send a write to an object while it
  // still reads it for the next write. If a shard is down, it rebuilds the data
  // of that shard from what the others answer. It gets garbage if some of them
  // read before the write and others after it.
  //
  // Resolves once the sub-writes received so far that change an object of op
  // are committed. A store does not show a write to a read before that.
  seastar::future<> wait_for_sub_writes(const ECSubRead& op) const;
  // Resolves once the sub-reads received so far of what op changes have their
  // data. The other sub-reads of the object get the same data before and after
  // op. Usually these are all: unless it has to rebuild data, the primary does
  // not read what it writes at the time.
  seastar::future<> wait_for_sub_reads(ECSubWrite& op) const;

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
  seastar::future<> stop() final {
    return local_ops.close();
  }
  void on_actingset_changed(bool same_primary) final;
  bool auto_repair_supported() const final { return true; }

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
  void call_write_ordered(std::function<void()> &&cb) final {
    rmw_pipeline.call_write_ordered(std::move(cb));
  }
  bool rmw_reads_must_be_checked() const final {
    return rmw_pipeline.reads_must_be_checked();
  }
  interruptible_future<int> check_rmw_reads(
    crimson::osd::ObjectContextRef obc,
    crimson::osd::ObjectContextRef rollback_to,
    const ceph::os::Transaction& txn) final;
  // Resolves once every earlier local sub-write is in the log. Hold the
  // units while adding entries to the log another way, to keep the
  // entries in order.
  seastar::future<seastar::semaphore_units<>> order_local_log();

  uint64_t object_size_to_shard_size(
    uint64_t size, shard_id_t shard) const final {
    return sinfo.object_size_to_shard_size(size, shard);
  }
  const ECUtil::stripe_info_t *get_stripe_info() const final {
    return &sinfo;
  }

  IsPGRecoverablePredicate *get_is_recoverable_predicate() const final {
    return new ECRecPred(&sinfo, ec_impl);
  }
  IsPGReadablePredicate *get_is_readable_predicate() const final {
    return new ECReadPred(whoami, &sinfo, ec_impl);
  }

  PGBackend::get_attr_ierrorator::future<ceph::bufferlist> getxattr(
    const hobject_t& soid,
    std::string&& key) const final;

private:
  friend class ECRecoveryBackend;

  ll_read_ierrorator::future<ceph::bufferlist>
  _read(const hobject_t& hoid,
        uint64_t object_size,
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
				       const eversion_t& version) final;

  // snap_txn: the snap mapper keys to apply with the sub-write, if any
  write_iertr::future<> handle_sub_write(
    pg_shard_t from,
    ECSubWrite&& op,
    ECListener& pg,
    std::optional<ceph::os::Transaction> &&snap_txn);
  // handle_sub_write(), with the snap mapper keys for the clones of op. op
  // must stay valid until the outer future resolves.
  interruptible_future<rep_write_ret_t> submit_sub_write(
    pg_shard_t from,
    ECSubWrite &&op,
    crimson::osd::PG& pg);
  // the primary's own sub-write, and its reply to itself
  write_iertr::future<> handle_local_sub_write(
    pg_shard_t from,
    ECSubWrite &op,
    crimson::osd::PG& pg);
  // keeps the primary's own sub-writes, which can wait for the snap
  // mapper, in order in the log
  seastar::semaphore local_log_order{1};
  // The primary's own sub-reads and sub-writes. The request or the recovery
  // that they are for does not wait for them once it is interrupted, but they
  // use the store and the PG until they are done, so stop() has to wait.
  seastar::gate local_ops;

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

  crimson::osd::PG& pg;
  ceph::ErasureCodeInterfaceRef ec_impl;
  const ECUtil::stripe_info_t sinfo;

  const bool fast_read;
  const bool allows_ecoverwrites;

  ECCommon::ReadPipeline read_pipeline;
  ECCommon::RMWPipeline rmw_pipeline;

  bool is_erasure() const override { return true; }
};

}
