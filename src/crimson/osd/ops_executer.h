// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <fmt/os.h>
#include <seastar/core/chunked_fifo.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/shared_ptr.hh>

#include "common/dout.h"
#include "common/map_cacher.hpp"
#include "common/static_ptr.h"
#include "messages/MOSDOp.h"
#include "os/Transaction.h"
#include "osd/osd_types.h"

#include "crimson/common/coroutine.h"
#include "crimson/common/errorator.h"
#include "crimson/common/interruptible_future.h"
#include "crimson/common/type_helpers.h"
#include "crimson/osd/object_context_loader.h"
#include "crimson/osd/osd_operations/client_request.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/pg_backend.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
#include "crimson/osd/shard_services.h"

struct ObjectState;
struct OSDOp;
class OSDriver;
class SnapMapper;

namespace crimson::osd {
class PG;

// OpsExecuter -- a class for executing ops targeting a certain object.
class OpsExecuter {
  friend class SnapTrimObjSubEvent;

  using call_errorator = crimson::errorator<
    crimson::stateful_ec,
    crimson::ct_error::enoent,
    crimson::ct_error::eexist,
    crimson::ct_error::enospc,
    crimson::ct_error::edquot,
    crimson::ct_error::cmp_fail,
    crimson::ct_error::eagain,
    crimson::ct_error::invarg,
    crimson::ct_error::erange,
    crimson::ct_error::ecanceled,
    crimson::ct_error::enametoolong,
    crimson::ct_error::permission_denied,
    crimson::ct_error::operation_not_supported,
    crimson::ct_error::input_output_error,
    crimson::ct_error::value_too_large,
    crimson::ct_error::file_too_large>;
  using read_errorator = PGBackend::read_errorator;
  using write_ertr = PGBackend::write_ertr;
  using get_attr_errorator = PGBackend::get_attr_errorator;
  using watch_errorator = crimson::errorator<
    crimson::ct_error::enoent,
    crimson::ct_error::invarg,
    crimson::ct_error::not_connected,
    crimson::ct_error::timed_out>;

  using call_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, call_errorator>;
  using read_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, read_errorator>;
  using write_iertr =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, write_ertr>;
  using get_attr_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, get_attr_errorator>;
  using watch_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, watch_errorator>;

  template <typename Errorator, typename T = void>
  using interruptible_errorated_future =
    ::crimson::interruptible::interruptible_errorated_future<
      IOInterruptCondition, Errorator, T>;
  using interruptor =
    ::crimson::interruptible::interruptor<IOInterruptCondition>;
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      IOInterruptCondition, T>;

public:
  // ExecutableMessage -- an interface class to allow using OpsExecuter
  // with other message types than just the `MOSDOp`. The type erasure
  // happens in the ctor of `OpsExecuter`.
  struct ExecutableMessage {
    virtual osd_reqid_t get_reqid() const = 0;
    virtual utime_t get_mtime() const = 0;
    virtual epoch_t get_map_epoch() const = 0;
    virtual entity_inst_t get_orig_source_inst() const = 0;
    virtual uint64_t get_features() const = 0;
    virtual bool has_flag(uint32_t flag) const = 0;
    virtual entity_name_t get_source() const = 0;
    virtual snapid_t get_snapid() const = 0;
  };

  template <class ImplT>
  class ExecutableMessagePimpl final : ExecutableMessage {
    const ImplT* pimpl;
    // In crimson, conn is independently maintained outside Message.
    const crimson::net::ConnectionXcoreRef conn;
  public:
    ExecutableMessagePimpl(const ImplT* pimpl,
                           const crimson::net::ConnectionXcoreRef conn)
      : pimpl(pimpl), conn(conn) {
    }

    osd_reqid_t get_reqid() const final {
      return pimpl->get_reqid();
    }
    bool has_flag(uint32_t flag) const final {
      return pimpl->has_flag(flag);
    }
    utime_t get_mtime() const final {
      return pimpl->get_mtime();
    };
    epoch_t get_map_epoch() const final {
      return pimpl->get_map_epoch();
    }
    entity_inst_t get_orig_source_inst() const final {
      // We can't get the origin source address from the message
      // since (In Crimson) the connection is maintained
      // outside of the Message.
      return entity_inst_t(get_source(), conn->get_peer_addr());
    }
    entity_name_t get_source() const final {
      return pimpl->get_source();
    }
    uint64_t get_features() const final {
      return pimpl->get_features();
    }
    snapid_t get_snapid() const final {
      return pimpl->get_snapid();
    }
  };

  // because OpsExecuter is pretty heavy-weight object we want to ensure
  // it's not copied nor even moved by accident. Performance is the sole
  // reason for prohibiting that.
  OpsExecuter(OpsExecuter&&) = delete;
  OpsExecuter(const OpsExecuter&) = delete;

  using osd_op_errorator = crimson::compound_errorator_t<
    call_errorator,
    read_errorator,
    write_ertr,
    get_attr_errorator,
    watch_errorator,
    PGBackend::rollback_ertr,
    PGBackend::stat_errorator>;
  using osd_op_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      IOInterruptCondition, osd_op_errorator>;

  object_stat_sum_t delta_stats;

  size_t get_bytes_written() {
    return txn.get_num_bytes();
  }

  /// Is there anything to write? If not, submitting this logs nothing, and
  /// the caller has to do that with PG::submit_error_log().
  bool has_changes() {
    return !txn.empty();
  }

  /// The source of a COPY_FROM or COPY_FROM2, as the client names it
  struct copy_source_t {
    object_t oid;
    object_locator_t oloc;
    snapid_t snapid;
    /// truncate_seq and truncate_size for the target, if they are not to be
    /// taken from the source
    std::optional<std::pair<uint32_t, uint64_t>> truncate;
  };
  /// Returns std::nullopt if the op cannot be decoded
  static std::optional<copy_source_t> decode_copy_source(const OSDOp& osd_op);
private:
  // with_effect can be used to schedule operations to be performed
  // at commit time.  effects will be discarded if the operation does
  // not commit.
  struct effect_t {
    // an effect can affect PG, i.e. create a watch timeout
    virtual seastar::future<> execute(Ref<PG> pg) = 0;
    virtual ~effect_t() = default;
  };

  Ref<PG> pg; // for the sake of object class
  ObjectContextRef obc;
  const OpInfo& op_info;
  using abstracted_msg_t =
    ceph::static_ptr<ExecutableMessage,
                     sizeof(ExecutableMessagePimpl<void>)>;
  abstracted_msg_t msg;
  crimson::net::ConnectionXcoreRef conn;
  std::optional<osd_op_params_t> osd_op_params;
  ceph::os::Transaction txn;

  size_t num_read = 0;    ///< count read ops
  size_t num_write = 0;   ///< count update ops
  bool initial_obs_dirty = false; ///< FLAG_DIRTY on the object before this op

  /// obc->obs.exists as it was before the first op of this request.
  /// The ops of a request change obc->obs, but not obc->attr_cache:
  /// the backend updates attr_cache when the request is submitted. Xattr
  /// reads use this value with attr_cache, so they see the object as it
  /// was before the request, as on the classic OSD.
  const bool initial_obs_exists;

  /// The size of the object, 0 if it did not exist, and the digest of its
  /// data, as they were before the first op of this request. The writes of
  /// the request are only in txn, so this is what a read of the request finds
  /// in the store.
  const PGBackend::stored_object_t initial_obs_stored;

  SnapContext snapc; // writer snap context
  struct CloningContext {
    /// id of new clone, populated in prepare_cloning_ctx
    hobject_t coid;
    /// new snapset, populated in prepare_cloning_ctx
    SnapSet new_snapset;
    /// populated in complete_cloning_ctx
    ObjectContextRef clone_obc;
  };
  std::unique_ptr<CloningContext> cloning_ctx;

  /// obc->obs as it was before the first op of this request, if the request
  /// can write and the object existed. The clone is made of this state.
  std::optional<ObjectState> initial_obs;

  /// a request of the OSD itself, @see set_internal()
  bool internal = false;

  /// the clone that a ROLLBACK op copies to the head, populated in
  /// PGBackend::rollback()
  ObjectContextRef rollback_to;

  /**
   * update_snapc
   *
   * Snapshots can be made and removed while the ops run, above all while a
   * copy_from reads its source. Bring snapc up to date before the request is
   * submitted: a clone for a snapshot that has been trimmed would stay for
   * ever, and without one for a new snapshot of the pool, the snapshot would
   * change.
   */
  void update_snapc();

  /**
   * make_writeable
   *
   * If snapc contains a snap which occurred logically after the last write
   * seen by this object (see OpsExecuter::should_clone()), we first need
   * make a clone of the object as it was before this request.  As in
   * PrimaryLogPG::make_writeable(), this happens after the ops, and the
   * clone operation is put in front of theirs in txn.
   */
  void make_writeable();

  /**
   * prepare_cloning_ctx
   *
   * Adds the clone operation to txn and populates cloning_ctx with an obc for
   * the clone and a new snapset reflecting the clone.
   *
   * complete_cloning_ctx later uses the information from cloning_ctx to
   * generate a log entry and object_info versions for the clone.
   *
   * @param snapc [in] snapc for this operation (from the client if from the
   *                   client, from the pool otherwise)
   * @param initial_obs [in] objectstate for the object at operation start
   * @param initial_snapset [in] snapset for the object at operation start
   * @param backend [in,out] interface for generating mutations
   * @param txn [out] transaction for the operation
   */
  void prepare_cloning_ctx(
    const SnapContext& snapc,
    const ObjectState& initial_obs,
    const SnapSet& initial_snapset,
    PGBackend& backend,
    ceph::os::Transaction& txn);

  /// complete clone, populate clone_obc, return log entry
  pg_log_entry_t complete_cloning_ctx();

  /**
   * should_clone
   *
   * Predicate returning whether a user write with snap context snapc
   * contains a snap which occurred prior to the most recent write
   * on the object reflected in initial_obs and initial_snapset.
   *
   * @param initial_obs [in] objectstate for the object at operation start
   * @param initial_snapset [in] snapset for the object at operation start
   * @param snapc [in] snapc for this operation (from the client if from the
   *                   client, from the pool otherwise)
   */
  static bool should_clone(
    const ObjectState& initial_obs,
    const SnapSet& initial_snapset,
    const SnapContext& snapc) {
    // clone?
    return initial_obs.exists                    // both nominally and...
      && !initial_obs.oi.is_whiteout()           // ... logically exists
      && snapc.snaps.size()                      // there are snaps
      && snapc.snaps[0] > initial_snapset.seq;   // existing obj is old
  }

  /**
  * update_clone_overlap
  *
  * We need to update the most recent snapshot and the overlapping
  * part of the head object for each write operation.
  */
  void update_clone_overlap();

private:
  // this gizmo could be wrapped in std::optional for the sake of lazy
  // initialization. we don't need it for ops that doesn't have effect
  // TODO: verify the init overhead of chunked_fifo
  seastar::chunked_fifo<std::unique_ptr<effect_t>> op_effects;

  template <class Context, class MainFunc, class EffectFunc>
  auto with_effect_on_obc(
    Context&& ctx,
    MainFunc&& main_func,
    EffectFunc&& effect_func);

  call_ierrorator::future<> do_op_call(OSDOp& osd_op);
  watch_ierrorator::future<> do_op_watch(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  watch_ierrorator::future<> do_op_watch_subop_watch(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  watch_ierrorator::future<> do_op_watch_subop_reconnect(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  watch_ierrorator::future<> do_op_watch_subop_unwatch(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  watch_ierrorator::future<> do_op_watch_subop_ping(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  watch_ierrorator::future<> do_op_list_watchers(
    OSDOp& osd_op,
    const ObjectState& os);
  watch_ierrorator::future<> do_op_notify(
    OSDOp& osd_op,
    const ObjectState& os);
  watch_ierrorator::future<> do_op_notify_ack(
    OSDOp& osd_op,
    const ObjectState& os);
  call_errorator::future<> do_assert_ver(
    OSDOp& osd_op,
    const ObjectState& os);

  using list_snaps_ertr = read_errorator::extend<
    crimson::ct_error::invarg>;
  using list_snaps_iertr = ::crimson::interruptible::interruptible_errorator<
    ::crimson::osd::IOInterruptCondition,
    list_snaps_ertr>;
  list_snaps_iertr::future<> do_list_snaps(
    OSDOp& osd_op,
    const ObjectState& os,
    const SnapSet& ss);

  using copy_get_ertr = read_errorator::extend<
    crimson::ct_error::invarg>;
  using copy_get_iertr = ::crimson::interruptible::interruptible_errorator<
    ::crimson::osd::IOInterruptCondition,
    copy_get_ertr>;
  copy_get_iertr::future<> do_copy_get(
    OSDOp& osd_op);
  /// Read the chunk of src from reply.cursor on, as do_copy_get() returns
  /// it. src is loaded and locked.
  copy_get_iertr::future<> read_copy_chunk(
    ObjectContextRef src,
    uint64_t max_len,
    uint32_t flags,
    object_copy_data_t& reply);

  call_ierrorator::future<> do_copy_from(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  /**
   * copy_from
   *
   * Replace the object with a copy of another one, or of one of its own
   * clones. A source that takes more than one read is written to a temp
   * object, chunk by chunk, and txn renames that to the target.
   *
   * @return 0, or a negative errno. txn and os are unchanged then.
   */
  interruptible_future<int> copy_from(
    OSDOp& osd_op,
    ObjectState& os,
    ceph::os::Transaction& txn);
  /**
   * read_copy_source
   *
   * Read the next chunk of the source of a copy_from.
   *
   * @param hoid [in] the source, own_clone if it is the target itself, at
   *                  some snap
   * @param user_version [in,out] the one that the source must have, or 0.
   *                  Set to the one that it has.
   * @param chunk [in,out] with the cursor of the previous chunk
   * @return 0, or a negative errno
   */
  interruptible_future<int> read_copy_source(
    const copy_source_t& source,
    const hobject_t& hoid,
    bool own_clone,
    const ceph_osd_op& op,
    uint64_t max_len,
    version_t& user_version,
    object_copy_data_t& chunk);
  /// Of read_copy_source(), if the source is a clone of the target. src is
  /// the target itself if it has not changed since the snap.
  ObjectContextLoader::load_obc_iertr::future<> read_own_clone(
    ObjectContextRef src,
    uint64_t max_len,
    uint32_t flags,
    version_t& user_version,
    object_copy_data_t& chunk,
    int& result);

  /// The temp object of a COPY_FROM, which txn renames. If the copy fails,
  /// or txn is not submitted, drop_copy_temp() removes it.
  struct copy_temp_t {
    hobject_t oid;
    epoch_t epoch_created;
  };
  std::optional<copy_temp_t> copy_temp;
  void drop_copy_temp();

  /// The target gets its data from another object in the store: txn renames
  /// copy_temp to it, and has only the last chunk of the data, or clones what
  /// a ROLLBACK goes back to.
  bool data_not_in_txn = false;

  /// The requests that the source of a COPY_FROM has executed, for the log
  /// entry: the target must not execute them again.
  decltype(object_copy_data_t::reqids) extra_reqids;
  decltype(object_copy_data_t::reqid_return_codes) extra_reqid_return_codes;

  template <class Func>
  auto do_const_op(Func&& f);

  template <class Func>
  auto do_read_op(Func&& f) {
    ++num_read;
    // TODO: pass backend as read-only
    return do_const_op(std::forward<Func>(f));
  }

  template <class Func>
  auto do_read_attr_cache(Func&& f);

  template <class Func>
  auto do_snapset_op(Func&& f) {
    ++num_read;
    return std::invoke(
      std::forward<Func>(f),
      std::as_const(obc->obs),
      std::as_const(obc->ssc->snapset));
  }

  enum class modified_by {
    user,
    sys,
  };

  template <class Func>
  auto do_write_op(Func&& f, modified_by m = modified_by::user);

  /// An EC pool without allow_ec_overwrites takes data only at the end of an
  /// object, and only if this is also the end of a stripe.
  bool may_write_at(uint64_t offset) const;

  decltype(auto) dont_do_legacy_op() {
    return crimson::ct_error::operation_not_supported::make();
  }

  interruptible_errorated_future<osd_op_errorator>
  do_execute_op(OSDOp& osd_op);
  interruptible_errorated_future<osd_op_errorator>
  do_execute_op_body(OSDOp& osd_op);
  interruptible_errorated_future<osd_op_errorator>
  do_execute_op_remote_full_checked(OSDOp& osd_op);

  OpsExecuter(Ref<PG> pg,
              ObjectContextRef obc,
              const OpInfo& op_info,
              abstracted_msg_t&& msg,
              crimson::net::ConnectionXcoreRef conn,
              const SnapContext& snapc);

public:
  template <class MsgT>
  OpsExecuter(Ref<PG> pg,
              ObjectContextRef obc,
              const OpInfo& op_info,
              const MsgT& msg,
              crimson::net::ConnectionXcoreRef conn,
              const SnapContext& snapc)
    : OpsExecuter(
        std::move(pg),
        std::move(obc),
        op_info,
        abstracted_msg_t{
          std::in_place_type_t<ExecutableMessagePimpl<MsgT>>{},
          &msg,
          conn},
        conn,
        snapc) {
  }

  ~OpsExecuter();

  template <class Func>
  struct RollbackHelper;

  template <class Func>
  RollbackHelper<Func> create_rollbacker(Func&& func);

  interruptible_errorated_future<osd_op_errorator>
  execute_op(OSDOp& osd_op);

  using rep_op_fut_tuple =
    std::tuple<interruptible_future<>, interruptible_future<>>;
  using rep_op_fut_t =
    interruptible_future<rep_op_fut_tuple>;
  rep_op_fut_t flush_changes_and_submit(
    const std::vector<OSDOp>& ops,
    SnapMapper& snap_mapper,
    OSDriver& osdriver);
  pg_log_entry_t prepare_head_update(
    const std::vector<OSDOp>& ops,
    ceph::os::Transaction &txn);

  void check_init_op_params(OpsExecuter::modified_by m) {
    if (!osd_op_params) {
      osd_op_params.emplace();
      osd_op_params->req_id = msg->get_reqid();
      osd_op_params->mtime = msg->get_mtime();
    }
    if (m == modified_by::user) {
      osd_op_params->user_modify = true;
    }
  }

  ObjectContextRef get_obc() const {
    return obc;
  }

  const object_info_t &get_object_info() const {
    return obc->obs.oi;
  }
  const hobject_t &get_target() const {
    return get_object_info().soid;
  }

  const auto& get_message() const {
    return *msg;
  }

  size_t get_processed_rw_ops_num() const {
    return num_read + num_write;
  }

  uint32_t get_pool_stripe_width() const;

  // the properties of the cluster and of the store that the object
  // classes ask for
  uint64_t get_up_osd_features() const;
  ceph_release_t get_require_osd_release() const;
  ceph_release_t get_require_min_compat_client() const;
  seastar::future<uint64_t> get_store_min_alloc_size();

  bool has_seen_write() const {
    return num_write > 0;
  }

  object_stat_sum_t& get_stats(){
    return delta_stats;
  }

  version_t get_last_user_version() const;

  /// For a request of the OSD itself: it has no snap context and changes no
  /// data, so it makes no clone.
  void set_internal() {
    internal = true;
  }

  /// To call after all ops, @see PGBackend::check_rmw_reads()
  interruptible_future<int> check_rmw_reads();

  ObjectContextRef prepare_clone(
    const hobject_t& coid,
    const ObjectState& initial_obs);

  void apply_stats();
};

template <class Context, class MainFunc, class EffectFunc>
auto OpsExecuter::with_effect_on_obc(
  Context&& ctx,
  MainFunc&& main_func,
  EffectFunc&& effect_func)
{
  using context_t = std::decay_t<Context>;
  // the language offers implicit conversion to pointer-to-function for
  // lambda only when it's closureless. We enforce this restriction due
  // the fact that `flush_changes()` std::moves many executer's parts.
  using allowed_effect_func_t =
    seastar::future<> (*)(context_t&&, ObjectContextRef, Ref<PG>);
  static_assert(std::is_convertible_v<EffectFunc, allowed_effect_func_t>,
                "with_effect function is not allowed to capture");
  struct task_t final : effect_t {
    context_t ctx;
    EffectFunc effect_func;
    ObjectContextRef obc;

    task_t(Context&& ctx, EffectFunc&& effect_func, ObjectContextRef obc)
       : ctx(std::move(ctx)),
         effect_func(std::move(effect_func)),
         obc(std::move(obc)) {
    }
    seastar::future<> execute(Ref<PG> pg) final {
      return std::move(effect_func)(std::move(ctx),
                                    std::move(obc),
                                    std::move(pg));
    }
  };
  auto task =
    std::make_unique<task_t>(std::move(ctx), std::move(effect_func), obc);
  auto& ctx_ref = task->ctx;
  op_effects.emplace_back(std::move(task));
  return std::forward<MainFunc>(main_func)(ctx_ref);
}

template <class Func>
struct OpsExecuter::RollbackHelper {
  void rollback_obc_if_modified();
  OpsExecuter *ox;
  Func func;
};

template <class Func>
inline OpsExecuter::RollbackHelper<Func>
OpsExecuter::create_rollbacker(Func&& func) {
  return {this, std::forward<Func>(func)};
}

template <class Func>
void OpsExecuter::RollbackHelper<Func>::rollback_obc_if_modified()
{
  // Oops, an operation had failed. do_osd_ops() altogether with
  // OpsExecuter already dropped the ObjectStore::Transaction if
  // there was any. However, this is not enough to completely
  // rollback as we gave OpsExecuter the very single copy of `obc`
  // we maintain and we did it for both reading and writing.
  // Now all modifications must be reverted.
  //
  // The conditional's purpose is to efficiently handle hot errors
  // which may appear as a result of e.g. CEPH_OSD_OP_CMPXATTR or
  // CEPH_OSD_OP_OMAP_CMP. These are read-like ops and clients
  // typically append them before any write. If OpsExecuter hasn't
  // seen any modifying operation, `obc` is supposed to be kept
  // unchanged.
  assert(ox);
  const auto need_rollback = ox->has_seen_write();
  crimson::get_logger(ceph_subsys_osd).debug(
    "{}: object {} got error, need_rollback={}",
    __func__,
    ox->obc->get_oid(),
    need_rollback);
  if (need_rollback) {
    func(ox->obc);
  }
}

// PgOpsExecuter -- a class for executing ops targeting a certain PG.
class PgOpsExecuter {
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      IOInterruptCondition, T>;

public:
  PgOpsExecuter(const PG& pg, const MOSDOp& msg)
    : pg(pg), m(&msg), nspace(msg.get_hobj().nspace) {
  }

  interruptible_future<> execute_op(OSDOp& osd_op);

private:
  const PG& pg;
  const MOSDOp* m;
  const std::string& nspace;
};

} // namespace crimson::osd
