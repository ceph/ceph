// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <memory>
#include <string>
#include <boost/container/flat_set.hpp>

#include "include/expected.hpp"
#include "include/rados.h"

#include "crimson/os/futurized_store.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/osd/acked_peers.h"
#include "crimson/common/shared_lru.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "os/Transaction.h"
#include "osd/osd_types.h"
#include "crimson/os/futurized_store.h"
#include "crimson/osd/object_context.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/osd/osd_operations/osdop_params.h"

struct hobject_t;
struct ECListener;
class PGLog;

namespace ceph::os {
  class Transaction;
}

namespace crimson::osd {
class ShardServices;
class PG;
class ObjectContextLoader;

class PGBackend
{
protected:
  using CollectionRef = crimson::os::CollectionRef;
  using ec_profile_t = std::map<std::string, std::string>;
  // low-level read errorator
  using ll_read_errorator = crimson::os::FuturizedStore::Shard::read_errorator;
  using ll_read_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      ll_read_errorator>;

public:
  using load_metadata_ertr = crimson::errorator<
    crimson::ct_error::object_corrupted,
    crimson::ct_error::enoent>;
  using load_metadata_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      load_metadata_ertr>;
  using interruptor =
    ::crimson::interruptible::interruptor<
      ::crimson::osd::IOInterruptCondition>;
  template <typename T = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, T>;
  using rep_op_ret_t = 
    std::tuple<interruptible_future<>,
	       interruptible_future<>>;
  using rep_op_fut_t = interruptible_future<rep_op_ret_t>;
  PGBackend(pg_shard_t whoami, CollectionRef coll,
            crimson::osd::ShardServices &shard_services,
            store_index_t store_index,
            DoutPrefixProvider &dpp);
  virtual ~PGBackend() = default;
  static std::unique_ptr<PGBackend> create(pg_t pgid,
					   const pg_shard_t whoami,
					   const pg_pool_t& pool,
					   crimson::osd::PG &pg,
					   crimson::os::CollectionRef coll,
					   crimson::osd::ShardServices& shard_services,
					   const ec_profile_t& ec_profile,
					   DoutPrefixProvider &dpp,
					   ECListener &eclistener);
  // MissingLoc's recoverable and readable predicates; the caller owns them.
  virtual IsPGRecoverablePredicate *get_is_recoverable_predicate() const;
  virtual IsPGReadablePredicate *get_is_readable_predicate() const;
  using attrs_t =
    std::map<std::string, ceph::bufferptr, std::less<>>;
  using read_errorator = ll_read_errorator::extend<
    crimson::ct_error::object_corrupted>;
  using read_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      read_errorator>;
  read_ierrorator::future<> read(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  using direct_read_errorator = read_errorator::extend<
    crimson::ct_error::eagain>;
  using direct_read_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      direct_read_errorator>;
  /// an EC direct read: only the data of this shard within the extent
  direct_read_ierrorator::future<> direct_read(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  using sparse_read_result_t =
    std::pair<std::map<uint64_t, uint64_t>, ceph::bufferlist>;
  /// an EC direct sparse read: this shard's data within the extent, read
  /// dense, with its extents in the object
  direct_read_ierrorator::future<> direct_sparse_read(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  /// -EINVAL if a read of a direct read op holds none of this shard's data
  int check_direct_read(const std::vector<OSDOp>& ops) const;
  read_ierrorator::future<> sparse_read(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  using checksum_errorator = ll_read_errorator::extend<
    crimson::ct_error::object_corrupted,
    crimson::ct_error::invarg>;
  using checksum_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      checksum_errorator>;
  checksum_ierrorator::future<> checksum(
    const ObjectState& os,
    OSDOp& osd_op);
  using cmp_ext_errorator = ll_read_errorator::extend<
    crimson::ct_error::invarg,
    crimson::ct_error::cmp_fail>;
  using cmp_ext_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      cmp_ext_errorator>;
  cmp_ext_ierrorator::future<> cmp_ext(
    const ObjectState& os,
    OSDOp& osd_op);
  using stat_errorator = crimson::errorator<crimson::ct_error::enoent>;
  using stat_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      stat_errorator>;
  stat_ierrorator::future<> stat(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);

  // TODO: switch the entire write family to errorator.
  using write_ertr = crimson::errorator<
    crimson::ct_error::file_too_large,
    crimson::ct_error::invarg>;
  using write_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      write_ertr>;
  using create_ertr = crimson::errorator<
    crimson::ct_error::invarg,
    crimson::ct_error::eexist>;
  using create_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      create_ertr>;
  create_iertr::future<> create(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats);
  using remove_ertr = crimson::errorator<
    crimson::ct_error::enoent>;
  using remove_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      remove_ertr>;
  remove_iertr::future<> remove(
    ObjectState& os,
    ceph::os::Transaction& txn,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats,
    bool whiteout,
    int num_bytes);
  interruptible_future<> remove(
    ObjectState& os,
    ceph::os::Transaction& txn);
  interruptible_future<> set_allochint(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats);
  write_iertr::future<> write(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  interruptible_future<> write_same(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  write_iertr::future<> writefull(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  using append_errorator = crimson::errorator<
    crimson::ct_error::invarg>;
  using append_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      append_errorator>;
  append_ierrorator::future<> append(
    ObjectState& os,
    OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  using rollback_ertr = crimson::errorator<
    crimson::ct_error::enoent>;
  using rollback_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      rollback_ertr>;
  rollback_iertr::future<> rollback(
    ObjectState& os,
    const SnapSet &ss,
    const OSDOp& osd_op,
    ceph::os::Transaction& txn,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats,
    crimson::osd::ObjectContextRef head,
    crimson::osd::ObjectContextLoader& obc_loader,
    const SnapContext &snapc,
    crimson::osd::ObjectContextRef& rollback_to);
  write_iertr::future<> truncate(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  write_iertr::future<> zero(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);

  /**
   * list_objects
   *
   * List a prefix of length up to limit of the ordered set of logical
   * librados objects in [start, end) stored by the PG.
   *
   * Output excludes objects maintained locally on each pg instance such as:
   * - pg_meta object (see hobject_t::is_pgmeta, ghobject_t::make_pgmeta)
   * - snap mapper
   * as well as
   * - temp objects (see hobject_t::is_temp(), hobject_t::make_temp_hobject())
   * - ec rollback objects (see ghobject_t::is_no_gen)
   *
   * @param [in] start inclusive beginning of range
   * @param [in] end exclusive end of range
   * @param [in] limit upper bound on number of objects to return
   * @return pair<object_list, next> where object_list is the output list
   *         above and next is > the elements in object_list and <= the
   *         least eligible object in the pg > the elements in object_list
   */
  interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>> list_objects(
    const hobject_t& start,
    const hobject_t& end,
    uint64_t limit) const;
  interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>> list_objects(
    const hobject_t& start,
    uint64_t limit) const {
    return list_objects(start, hobject_t::get_max(), limit);
  }
  interruptible_future<std::tuple<std::vector<hobject_t>, hobject_t>> list_objects(
    const hobject_t& start,
    const hobject_t& end) {
    return list_objects(start, end, std::numeric_limits<uint64_t>::max());
  }

  using setxattr_errorator = crimson::errorator<
    crimson::ct_error::file_too_large,
    crimson::ct_error::enametoolong>;
  using setxattr_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      setxattr_errorator>;
  setxattr_ierrorator::future<> setxattr(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats);
  using get_attr_errorator = crimson::os::FuturizedStore::Shard::get_attr_errorator;
  using get_attr_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      get_attr_errorator>;
  /// xattr reads of an obc use its attr_cache, not the store. The ops of
  /// a request do not change attr_cache (it changes when the request is
  /// submitted), so these reads see the xattrs as they were before the
  /// request, as on the classic OSD. exists is also the value from before
  /// the request.
  get_attr_ierrorator::future<ceph::bufferlist> get_xattr_from_cache(
    const hobject_t& soid,
    bool exists,
    const ObjectContext::attr_cache_t& attr_cache,
    std::string&& name) const;
  get_attr_ierrorator::future<> getxattr(
    const hobject_t& soid,
    bool exists,
    const ObjectContext::attr_cache_t& attr_cache,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats) const;
  virtual get_attr_ierrorator::future<ceph::bufferlist> getxattr(
    const hobject_t& soid,
    std::string&& key) const = 0;
  get_attr_ierrorator::future<> get_xattrs(
    const hobject_t& soid,
    bool exists,
    const ObjectContext::attr_cache_t& attr_cache,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats) const;
  using cmp_xattr_errorator = get_attr_errorator::extend<
    crimson::ct_error::ecanceled,
    crimson::ct_error::invarg>;
  using cmp_xattr_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      cmp_xattr_errorator>;
  cmp_xattr_ierrorator::future<> cmp_xattr(
    const hobject_t& soid,
    bool exists,
    const ObjectContext::attr_cache_t& attr_cache,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats) const;
  using rm_xattr_ertr = crimson::errorator<crimson::ct_error::enoent>;
  using rm_xattr_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      rm_xattr_ertr>;
  rm_xattr_iertr::future<> rm_xattr(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans);
  using store_stat_ertr = crimson::os::FuturizedStore::Shard::stat_ertr;
  using store_stat_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      store_stat_ertr>;
  store_stat_iertr::future<struct stat> stat(
    CollectionRef c,
    const ghobject_t& oid) const;
  read_errorator::future<std::map<uint64_t, uint64_t>> fiemap(
    CollectionRef c,
    const ghobject_t& oid,
    uint64_t off,
    uint64_t len,
    uint32_t op_flags = 0);

  write_iertr::future<> tmapput(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats,
    osd_op_params_t& osd_op_params);

  using tmapup_ertr = write_ertr::extend<
    crimson::ct_error::enoent,
    crimson::ct_error::eexist>;
  using tmapup_iertr = ::crimson::interruptible::interruptible_errorator<
    ::crimson::osd::IOInterruptCondition,
    tmapup_ertr>;
  tmapup_iertr::future<> tmapup(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats,
    osd_op_params_t& osd_op_params);

  read_ierrorator::future<> tmapget(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);

  // OMAP
  ll_read_ierrorator::future<> omap_get_keys(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  using omap_cmp_ertr =
    crimson::os::FuturizedStore::Shard::read_errorator::extend<
      crimson::ct_error::ecanceled,
      crimson::ct_error::invarg>;
  using omap_cmp_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      omap_cmp_ertr>;
  omap_cmp_iertr::future<> omap_cmp(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  ll_read_ierrorator::future<> omap_get_vals(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  ll_read_ierrorator::future<> omap_get_vals_by_keys(
    const ObjectState& os,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats);
  using omap_set_errorator = crimson::errorator<
    crimson::ct_error::file_too_large,
    crimson::ct_error::enametoolong>;
  using omap_set_ierrorator =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      omap_set_errorator>;
  omap_set_ierrorator::future<> omap_set_vals(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  /// Always reads the store.
  ll_read_ierrorator::future<ceph::bufferlist> omap_get_header(
    const crimson::os::CollectionRef& c,
    const ghobject_t& oid,
    uint32_t op_flags = 0) const;
  /// Reads cached_header (the omap_header of the obc) if it is set, and
  /// the store if not.
  ll_read_ierrorator::future<> omap_get_header(
    const ObjectState& os,
    const std::optional<ceph::bufferlist>& cached_header,
    OSDOp& osd_op,
    object_stat_sum_t& delta_stats,
    uint32_t op_flags = 0);
  omap_set_ierrorator::future<> omap_set_header(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);
  using omap_remove_ertr = crimson::errorator<crimson::ct_error::enoent>;
  using omap_remove_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      omap_remove_ertr>;
  omap_remove_iertr::future<> omap_remove_range(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    object_stat_sum_t& delta_stats);
  omap_remove_iertr::future<> omap_remove_key(
    ObjectState& os,
    const OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t &osd_op_params,
    object_stat_sum_t &delta_stats);
  using omap_clear_ertr = crimson::errorator<crimson::ct_error::enoent>;
  using omap_clear_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      omap_clear_ertr>;
  omap_clear_iertr::future<> omap_clear(
    ObjectState& os,
    OSDOp& osd_op,
    ceph::os::Transaction& trans,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats);

  /// sets oi and (for head) ss attrs in trans
  void set_metadata(
    const hobject_t &obj,
    object_info_t &oi,
    const SnapSet *ss /* non-null iff head */,
    ceph::os::Transaction& trans,
    pending_meta_attrs_t* pending_attrs = nullptr);

  /// clone from->to and clear ss attribute on to
  void clone_for_write(
    const hobject_t &from,
    const hobject_t &to,
    ceph::os::Transaction& trans);

  /// Also applies the xattr changes of txn to the attr_cache of obc,
  /// new_clone, rollback_to and head_obc, before the first suspension
  /// point.
  /// head_obc: the head of clone obc, when txn also changes it (snap trim).
  virtual rep_op_fut_t
  submit_transaction(const std::set<pg_shard_t> &pg_shards,
       crimson::osd::ObjectContextRef&& obc,
       crimson::osd::ObjectContextRef&& new_clone,
       crimson::osd::ObjectContextRef&& rollback_to,
       crimson::osd::ObjectContextRef&& head_obc,
       ceph::os::Transaction&& txn,
       osd_op_params_t&& osd_op_p,
       epoch_t min_epoch, epoch_t max_epoch,
       std::vector<pg_log_entry_t>&& log_entries,
       const PGLog &pg_log) = 0;

  virtual void got_rep_op_reply(const MOSDRepOpReply&) {}
  virtual seastar::future<> stop() = 0;
  virtual void on_actingset_changed(bool same_primary) = 0;
  virtual bool auto_repair_supported() const { return false; }
  /// false on an EC shard that cannot be the primary: it keeps only the
  /// object info, so its heads have no snapset
  virtual bool has_snapsets() const { return true; }

  /// The allocation unit of the store. The store is asked only once.
  seastar::future<uint64_t> get_store_min_alloc_size();
protected:
  const pg_shard_t whoami;
  CollectionRef coll;
  crimson::osd::ShardServices &shard_services;
  DoutPrefixProvider &dpp; ///< provides log prefix context
  crimson::os::BackendStore store;

  /// Size limits of the store for one xattr or one omap entry. They do
  /// not change, so get_store_kv_limits() asks the store only once.
  using store_kv_limits_t = crimson::os::FuturizedStore::Shard::kv_limits_t;
  std::optional<store_kv_limits_t> store_kv_limits;
  seastar::future<store_kv_limits_t> get_store_kv_limits();
  std::optional<uint64_t> store_min_alloc_size;
  virtual seastar::future<> request_committed(
    const osd_reqid_t& reqid,
    const eversion_t& at_version) = 0;
  const shard_id_t& get_shard() const {
    return whoami.shard;
  }

  // The omap reads of client ops. An EC backend reads the object of its
  // shard and adds the updates of its ECOmapJournal.
  using omap_read_ertr = ll_read_errorator::extend<crimson::ct_error::enodata>;
  using omap_read_iertr =
    ::crimson::interruptible::interruptible_errorator<
      ::crimson::osd::IOInterruptCondition,
      omap_read_ertr>;
  using omap_iterate_cb_t =
    crimson::os::FuturizedStore::Shard::omap_iterate_cb_t;
  /// enodata if the object has no omap
  virtual omap_read_iertr::future<ObjectStore::omap_iter_ret_t>
  omap_iterate(
    const object_info_t& oi,
    ObjectStore::omap_iter_seek_t start_from,
    omap_iterate_cb_t callback);
  /// enodata if the object has no omap
  virtual omap_read_iertr::future<
    crimson::os::FuturizedStore::Shard::omap_values_t>
  omap_get_values(
    const object_info_t& oi,
    const std::set<std::string>& keys);
  virtual ll_read_ierrorator::future<ceph::bufferlist> omap_get_header(
    const object_info_t& oi,
    uint32_t op_flags);
public:
  struct loaded_object_md_t {
    ObjectState os;
    crimson::osd::SnapSetContextRef ssc;
    crimson::os::FuturizedStore::Shard::attrs_t attr_cache;
    /// see ObjectContext::omap_header
    std::optional<ceph::bufferlist> omap_header;
    using ref = std::unique_ptr<loaded_object_md_t>;
  };

  tl::expected<typename loaded_object_md_t::ref, std::error_code>
  decode_metadata2(
    const hobject_t& oid,
    crimson::os::FuturizedStore::Shard::attrs_t attrs);

  load_metadata_iertr::future<loaded_object_md_t::ref>
  load_metadata(
    const hobject_t &oid);

private:
  bool is_offset_and_length_valid(
    std::uint64_t offset, std::uint64_t length) const;

  virtual ll_read_ierrorator::future<ceph::bufferlist> _read(
    const hobject_t& hoid,
    size_t object_size,
    size_t offset,
    size_t length,
    uint32_t flags) = 0;
  virtual bool is_direct_read_local(uint64_t off, uint64_t len) const {
    return true;
  }
  virtual ll_read_ierrorator::future<ceph::bufferlist> _read_local(
    const hobject_t& hoid,
    uint64_t off,
    uint64_t len,
    uint32_t flags);
  virtual ll_read_ierrorator::future<sparse_read_result_t> _sparse_read_local(
    const hobject_t& hoid,
    uint64_t off,
    uint64_t len,
    uint32_t flags);
  write_iertr::future<> _writefull(
    ObjectState& os,
    const bufferlist& bl,
    ceph::os::Transaction& txn,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats,
    unsigned flags);
  write_iertr::future<> _truncate(
    ObjectState& os,
    ceph::os::Transaction& txn,
    osd_op_params_t& osd_op_params,
    object_stat_sum_t& delta_stats,
    size_t offset,
    size_t truncate_size,
    uint32_t truncate_seq);

  bool maybe_create_new_object(ObjectState& os,
    ceph::os::Transaction& txn,
    object_stat_sum_t& delta_stats);
  void update_size_and_usage(object_stat_sum_t& delta_stats,
    interval_set<uint64_t>& modified,
    object_info_t& oi, uint64_t offset,
    uint64_t length, bool write_full = false);
  void truncate_update_size_and_usage(
    object_stat_sum_t& delta_stats,
    object_info_t& oi,
    uint64_t truncate_size);
  friend class ReplicatedRecoveryBackend;
  friend class ::crimson::osd::PG;

protected:
  template <class... Args>
  void add_temp_obj(Args&&... args) {
    temp_contents.insert(std::forward<Args>(args)...);
  }
  void clear_temp_obj(const hobject_t &oid) {
    temp_contents.erase(oid);
  }
  template <class T>
  void clear_temp_objs(const T &cont) {
    for (const auto& oid : cont) {
      clear_temp_obj(oid);
    }
  }
  template <typename Func>
  void for_each_temp_obj(Func &&f) {
    std::for_each(temp_contents.begin(), temp_contents.end(), f);
  }
  void clear_temp_objs() {
    temp_contents.clear();
  }
private:
  boost::container::flat_set<hobject_t> temp_contents;

  friend class RecoveryBackend;

  virtual bool is_erasure() const { return false; }
};

}
