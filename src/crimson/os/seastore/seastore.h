// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <chrono>
#include <deque>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <typeinfo>
#include <unordered_map>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/metrics_types.hh>

#include "include/uuid.h"

#include "os/Transaction.h"
#include "crimson/common/throttle.h"
#include "crimson/common/smp_helpers.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"

#include "crimson/os/seastore/device.h"
#include "crimson/os/seastore/transaction.h"
#include "crimson/os/seastore/transaction_interruptor.h"
#include "crimson/os/seastore/onode_manager.h"
#include "crimson/os/seastore/omap_manager.h"
#include "crimson/os/seastore/collection_manager.h"
#include "crimson/os/seastore/collection_manager/flat_collection_manager.h"
#include "crimson/os/seastore/object_data_handler.h"

namespace crimson::os::seastore {

class Onode;
using OnodeRef = boost::intrusive_ptr<Onode>;
class TransactionManager;

enum class op_type_t : uint8_t {
    DO_TRANSACTION = 0,
    READ,
    GET_ATTR,
    GET_ATTRS,
    STAT,
    OMAP_GET_VALUES,
    OMAP_ITERATE,
    MAX
};

enum class txn_stage_t : uint8_t {
    THROTTLER_WAIT = 0, // waiting for a throttler slot
    BUILD,             // building the transaction (_do_transaction_step loop)
    BUILD_GET_ONODE,   // onode_manager get/get_or_create calls within BUILD
    SUBMIT_TOTAL,      // the whole submit_transaction (pipeline + journal write)
    // Sub-phases of submit_transaction:
    SUBMIT_RESERVE,        // enter(reserve_projected_usage) + epm reserve_projected_usage
    SUBMIT_OOL_WRITE,      // write_delayed + write_preallocated OOL extents (device I/O)
    SUBMIT_LBA_UPDATE,     // update_lba_mappings
    SUBMIT_PREPARE_ENTER,  // enter(prepare) pipeline stage (global OrderedExclusive wait)
    SUBMIT_PREPARE_RECORD, // prepare_record (record encoding)
    SUBMIT_JOURNAL,        // journal->submit_record -- POST-lock (not part of the hold)
    MAX
};

class SeastoreCollection final : public FuturizedCollection {
public:
  template <typename... T>
  SeastoreCollection(T&&... args) :
    FuturizedCollection(std::forward<T>(args)...) {}
};

/**
 * col_obj_ranges_t
 *
 * Represents the two ghobject_t ranges spanned by a PG collection.
 * Temp objects will be within [temp_begin, temp_end) and normal objects
 * will be in [obj_begin, obj_end).
 */
struct col_obj_ranges_t {
  ghobject_t temp_begin;
  ghobject_t temp_end;
  ghobject_t obj_begin;
  ghobject_t obj_end;
};

class SeaStore final : public FuturizedStore {
public:
  class MDStore {
  public:
    using write_meta_ertr = base_ertr;
    using write_meta_ret = write_meta_ertr::future<>;
    virtual write_meta_ret write_meta(
      const std::string &key,
      const std::string &val
    ) = 0;

    using read_meta_ertr = base_ertr;
    using read_meta_ret = write_meta_ertr::future<std::optional<std::string>>;
    virtual read_meta_ret read_meta(const std::string &key) = 0;

    virtual ~MDStore() {}
  };
  using MDStoreRef = std::unique_ptr<MDStore>;

  class Shard : public FuturizedStore::Shard {
  public:
    Shard(
      std::string root,
      Device* device,
      std::vector<Device*> &cache_devices,
      std::vector<Device*> &data_devices,
      bool is_test,
      uint32_t store_shard_nums,
      store_index_t store_index = 0);
    ~Shard() = default;

    stat_ertr::future<struct stat> stat(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    read_errorator::future<ceph::bufferlist> read(
      CollectionRef c,
      const ghobject_t& oid,
      uint64_t offset,
      size_t len,
      uint32_t op_flags = 0) override final;

    read_errorator::future<ceph::bufferlist> readv(
      CollectionRef c,
      const ghobject_t& oid,
      interval_set<uint64_t>& m,
      uint32_t op_flags = 0) override final;

    base_errorator::future<bool> exists(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    get_attr_errorator::future<ceph::bufferlist> get_attr(
      CollectionRef c,
      const ghobject_t& oid,
      std::string_view name,
      uint32_t op_flags = 0) const override final;

    get_attrs_ertr::future<attrs_t> get_attrs(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    read_errorator::future<omap_values_t> omap_get_values(
      CollectionRef c,
      const ghobject_t& oid,
      const omap_keys_t& keys,
      uint32_t op_flags = 0) override final;

    read_errorator::future<ObjectStore::omap_iter_ret_t> omap_iterate(
      CollectionRef c,
      const ghobject_t &oid,
      ObjectStore::omap_iter_seek_t start_from,
      omap_iterate_cb_t callback,
      uint32_t op_flags = 0,
      omap_iterate_conf_t on_conflict = nullptr) override final;

    get_attr_errorator::future<bufferlist> omap_get_header(
      CollectionRef c,
      const ghobject_t& oid,
      uint32_t op_flags = 0) override final;

    /// std::get<1>(ret) returns end if and only if the listing has listed all
    /// the items within the range, otherwise it returns the next key to be listed.
    seastar::future<std::tuple<std::vector<ghobject_t>, ghobject_t>> list_objects(
      CollectionRef c,
      const ghobject_t& start,
      const ghobject_t& end,
      uint64_t limit,
      uint32_t op_flags = 0) const override final;

    seastar::future<CollectionRef> create_new_collection(const coll_t& cid) override final;
    seastar::future<CollectionRef> open_collection(const coll_t& cid) override final;
    seastar::future<> set_collection_opts(CollectionRef c,
                                        const pool_opts_t& opts) override final;

    seastar::future<> do_transaction_no_callbacks(
      CollectionRef ch,
      ceph::os::Transaction&& txn) override final;

    /* Note, flush() machinery must go through the same pipeline
     * stages and locks as do_transaction. */
    seastar::future<> flush(CollectionRef ch) override final;

    read_errorator::future<fiemap_ret_t> fiemap(
      CollectionRef ch,
      const ghobject_t& oid,
      uint64_t off,
      uint64_t len,
      uint32_t op_flags = 0) override final;

    unsigned get_max_attr_name_length() const override final {
      return 256;
    }

    uint64_t get_min_alloc_size() const override final {
      return primary_device->get_block_size();
    }

    kv_limits_t get_kv_limits() const override final {
      const uint64_t max_kv_len = omap_manager::get_max_kv_length();
      return kv_limits_t{
        .max_attr_name_len = get_max_attr_name_length(),
        .max_kv_len = max_kv_len,
        .max_omap_key_len = omap_manager::get_max_key_length(),
        // The header is kept in the xattr tree with the key
        // OMAP_HEADER_XATTR_KEY (see _omap_set_header()).
        .max_omap_header_len = max_kv_len - OMAP_HEADER_XATTR_KEY.size(),
      };
    }

    bool is_storage_full() const override final {
      return transaction_manager ? transaction_manager->is_storage_full() : false;
    }

    omap_root_t select_log_omap_root(Onode& onode) const;

    // Error injection
    seastar::future<> inject_data_error(const ghobject_t& o) override final;
    seastar::future<> inject_mdata_error(const ghobject_t& o) override final;

  // only exposed to SeaStore
  public:
    base_ertr::future<> umount();
    seastar::future<> do_gc();
    // init managers and mount transaction_manager
    seastar::future<> mount_managers();

    seastar::future<std::vector<coll_core_t>> list_collections();

    seastar::future<> write_meta(const std::string& key,
                                 const std::string& value);

    seastar::future<std::string> get_default_device_class();

    seastar::future<store_statfs_t> stat() const;

    uuid_d get_fsid() const;

    TransactionManager::alloc_extent_ertr::future<> mkfs_managers();

    void init_managers();

    double reset_report_interval() const;

    device_stats_t get_device_stats(bool report_detail, double seconds) const;

    shard_stats_t get_io_stats(bool report_detail, double seconds) const;

    uint64_t get_num_batches() const {
      return stats.batch_txns.sample_count;
    }

    /// The largest number of objects that one transaction moves for a split
    /// or a merge. An object adds 1 to 2 KiB to the journal record, or up to
    /// 12 KiB if its name is as long as possible. The record has to fit in a
    /// segment.
    static constexpr std::size_t MAX_ONODES_TO_MOVE = 1024;

    /**
     * move_onodes_ahead
     *
     * If ext_t splits or merges collections and has to move many objects for
     * that, moves them in transactions of their own, so that ext_t does not
     * get too large.
     *
     * If the store stops before ext_t is committed, the objects stay where
     * they are by then. ext_t has to be submitted again before the collections
     * are used. Until then, the new collection of a split has no pgmeta object.
     * Only ext_t moves the metadata objects of the PGs, which are needed to
     * submit it again, and temporary objects, which are deleted before that.
     * Before the split or the merge, ext_t must not have an op on any other
     * object that moves: the op would look for it in the old collection.
     *
     * @param max_steps for tests: return after that many transactions
     */
    seastar::future<> move_onodes_ahead(
      ceph::os::Transaction &ext_t,
      std::size_t max_steps = std::numeric_limits<std::size_t>::max());

    void set_batch_limits(uint64_t max_txns, uint64_t max_bytes) {
      batch_max_txns = max_txns;
      batch_max_bytes = max_bytes;
    }

    cache_stats_t get_cache_stats(bool report_detail, double seconds) const;

#ifdef UNIT_TESTS_BUILT
    TransactionManager &get_transaction_manager() {
      return *transaction_manager;
    }
#endif

    unsigned int get_store_index() const {
      return store_index;
    }

    bool get_status() const {
      return store_active;
    }
  private:
    void validate_devices();
    struct internal_context_t {
      ceph::os::Transaction ext_transaction;

      internal_context_t(
        ceph::os::Transaction &&_ext_transaction,
        TransactionRef &&transaction)
        : ext_transaction(std::move(_ext_transaction)),
          transaction(std::move(transaction)),
          iter(ext_transaction.begin()) {}

      TransactionRef transaction;

      ceph::os::Transaction::iterator iter;
      seastar::lowres_clock::time_point begin_timestamp = seastar::lowres_clock::now();

      seastar::lowres_clock::duration build_time{0};
      seastar::lowres_clock::duration get_onode_time{0};
      seastar::lowres_clock::duration submit_time{0};

      void reset_preserve_handle(TransactionManager &tm) {
        tm.reset_transaction_preserve_handle(*transaction);
        iter = ext_transaction.begin();
      }
    };

    struct batch_entry_t {
      ceph::os::Transaction txn;
      seastar::promise<> pr;
      bool batchable = true;
      uint64_t bytes = 0;
      uint64_t journal_bytes = 0;
    };
    std::deque<batch_entry_t> pending_txns;
    bool batch_in_flight = false;

    uint64_t batch_max_txns = 0;
    uint64_t batch_max_bytes = 0;

    seastar::future<> dispatch_batches();
    ceph::os::Transaction build_next_batch(
      std::vector<seastar::promise<>>& pending_txns_promises);
    seastar::future<> run_one_batch(ceph::os::Transaction&& t);

    TransactionManager::read_extent_iertr::future<std::optional<unsigned>>
    get_coll_bits(CollectionRef ch, Transaction &t) const;

    static void transaction_dump(ceph::os::Transaction &t);

    template <typename Ret, typename F>
    auto repeat_with_onode(
      CollectionRef ch,
      const ghobject_t &oid,
      Transaction::src_t src,
      const char* tname,
      op_type_t op_type,
      cache_hint_t cache_hint_flags,
      F &&f) const {
      auto begin_time = seastar::lowres_clock::now();
      return seastar::do_with(
        oid, Ret{}, std::forward<F>(f),
        [this, ch, src, op_type, begin_time, tname, cache_hint_flags
        ](auto &oid, auto &ret, auto &f)
      {
        return repeat_eagain([&, this, ch, src, tname, cache_hint_flags] {
          assert(src == Transaction::src_t::READ);
          ++(shard_stats.repeat_read_num);

          return transaction_manager->with_transaction_intr(
            src,
            tname,
	    cache_hint_flags,
            [&, this, ch, tname](auto& t)
          {
            LOG_PREFIX(SeaStoreS::repeat_with_onode);
            SUBDEBUGT(seastore, "{} cid={} oid={} ...",
                      t, tname, ch->get_cid(), oid);
            return onode_manager->get_onode(t, ch->get_cid(), oid
            ).si_then([&](auto onode) {
              return seastar::do_with(std::move(onode), [&](auto& onode) {
                return f(t, *onode);
              });
            }).si_then([&ret](auto _ret) {
              ret = _ret;
            });
          });
        }).safe_then([&ret, op_type, begin_time, this] {
          const_cast<Shard*>(this)->add_latency_sample(op_type,
                     seastar::lowres_clock::now() - begin_time);
          return seastar::make_ready_future<Ret>(ret);
        });
      });
    }

    friend class SeaStoreOmapIterator;

    base_iertr::future<ceph::bufferlist> _read( 
      Transaction& t,
      Onode& onode,
      uint64_t offset,
      std::size_t len,
      uint32_t op_flags);

    using omaptree_get_value_iertr = base_iertr::extend<
      crimson::ct_error::enodata
      >;
    using omaptree_get_value_ret = omaptree_get_value_iertr::future<ceph::bufferlist>;
    omaptree_get_value_ret _get_attr(
      Transaction& t,
      Onode& onode,
      std::string_view name) const;

    base_iertr::future<attrs_t> _get_attrs(
      Transaction& t,
      Onode& onode);

    /// the name of a listed object, with its locator key if it has one
    base_iertr::future<ghobject_t> _get_listed_name(
      Transaction& t,
      const coll_t cid,
      ghobject_t listed) const;

    /**
     * _list_objects_by_name
     *
     * Lists the objects of a PG in [start, end) in the order of their names,
     * as OnodeManager::list_onodes() does it in the order of the onode tree.
     * The tree neither has the locator keys nor compares them.
     */
    OnodeManager::list_onodes_ret _list_objects_by_name(
      Transaction& t,
      const coll_t cid,
      const ghobject_t start,
      const ghobject_t end,
      const uint64_t limit) const;

    seastar::future<struct stat> _stat(
      Transaction& t,
      Onode& onode,
      const ghobject_t& oid);

    base_iertr::future<fiemap_ret_t> _fiemap(
      Transaction &t,
      Onode &onode,
      uint64_t off,
      uint64_t len) const;

    using tm_iertr = base_iertr::extend<
      crimson::ct_error::value_too_large>;
    using tm_ret = tm_iertr::future<>;
    // Node based: references to the onodes stay valid when more are added
    using onode_cache_t = std::unordered_map<uint64_t, OnodeRef>;
    tm_ret _do_transaction_step(
      internal_context_t &ctx,
      onode_cache_t &onodes,
      ceph::os::Transaction::iterator &i);

    tm_ret _remove(
      internal_context_t &ctx,
      const coll_t &cid,
      OnodeRef &onode,
      const ghobject_t &oid);
    tm_ret _touch(
      internal_context_t &ctx,
      Onode &onode);
    tm_ret _write(
      internal_context_t &ctx,
      Onode &onode,
      uint64_t offset, size_t len,
      ceph::bufferlist &&bl,
      uint32_t fadvise_flags);
    tm_ret _clone(
      internal_context_t &ctx,
      Onode &onode,
      Onode &d_onode);
    tm_ret _maybe_copy_on_write(
      internal_context_t &ctx,
      Onode &onode,
      ObjectDataHandler &handler);
    tm_ret _rename(
      internal_context_t &ctx,
      const coll_t &cid,
      OnodeRef &onode,
      OnodeRef &d_onode);
    tm_ret _migrate_onode(
      internal_context_t &ctx,
      coll_t src_cid,
      OnodeRef &onode,
      OnodeRef &d_onode);
    /// Moves an object to another collection, where it keeps its name
    tm_ret _move_onode(
      Transaction &t,
      coll_t src_cid,
      OnodeRef &onode,
      OnodeRef &d_onode);
    tm_ret _clone_range(
      internal_context_t &ctx,
      OnodeRef &src_onode,
      OnodeRef &dst_onode,
      extent_len_t srcoff,
      extent_len_t length,
      extent_len_t dstoff);
    tm_ret _zero(
      internal_context_t &ctx,
      Onode &onode,
      objaddr_t offset, extent_len_t len);
    tm_ret _omap_set_header(
      internal_context_t &ctx,
      Onode &onode,
      ceph::bufferlist &&header);
    tm_ret _omap_clear(
      internal_context_t &ctx,
      Onode &onode);
    tm_ret _truncate(
      internal_context_t &ctx,
      Onode &onode, uint64_t size);
    tm_ret _setattrs(
      internal_context_t &ctx,
      Onode &onode,
      std::map<std::string,bufferlist>&& aset);
    tm_ret _rmattr(
      internal_context_t &ctx,
      Onode &onode,
      std::string name);
    tm_ret _rmattrs(
      internal_context_t &ctx,
      Onode &onode);
    tm_ret _create_collection(
      internal_context_t &ctx,
      const coll_t& cid, int bits);
    tm_ret _create_or_reuse_collection(
      internal_context_t &ctx,
      coll_t cid,
      int bits);
    /// Objects that a split or a merge moves to another collection
    struct onode_move_t {
      coll_t cid;
      coll_t dest_cid;
      /// for the new collection of a split
      std::optional<int> dest_bits;
      /// they are in one of these: [first, second)
      std::vector<std::pair<ghobject_t, ghobject_t>> ranges;
    };
    static onode_move_t make_split_move(
      const coll_t &cid,
      int bits,
      int rem,
      const coll_t &dest_cid);
    static onode_move_t make_merge_move(
      const coll_t &cid,
      const coll_t &dest_cid);
    /// Whether move_onodes_ahead() leaves the object to ext_t
    static bool is_moved_last(const ghobject_t &oid) {
      return oid.is_pgmeta() || oid.is_internal_pg_local() ||
        oid.hobj.is_temp();
    }
    /// Whether ext_t has an op on an object that would have moved already, see
    /// move_onodes_ahead(). moves are those of ext_t, in its order.
    static bool uses_moved_objects(
      ceph::os::Transaction &ext_t,
      const std::vector<onode_move_t> &moves);
    /// Moves up to max objects, returns how many it has moved. Unless all is
    /// set, leaves the metadata objects of the PG and temporary objects.
    tm_iertr::future<std::size_t> _move_onodes(
      Transaction &t,
      const onode_move_t &move,
      std::size_t max,
      bool all);
    /// Counts the objects of all moves, but stops at max
    base_iertr::future<std::size_t> _count_onodes(
      Transaction &t,
      const std::vector<onode_move_t> &moves,
      std::size_t max);
    /// Does a part of a move in a transaction of its own, see
    /// move_onodes_ahead()
    seastar::future<std::size_t> move_some_onodes(const onode_move_t &move);
    tm_ret _split_collection(
      internal_context_t &ctx,
      const coll_t cid, int bits, int rem, const coll_t dest_cid);
    tm_ret _merge_collection(
      internal_context_t &ctx,
      coll_t cid,
      coll_t dest_cid,
      int bits);
    tm_ret _collection_set_bits(
      internal_context_t &ctx,
      const coll_t cid, int bits);
    tm_ret _remove_collection(
      internal_context_t &ctx,
      const coll_t& cid);

    std::map<coll_t, boost::intrusive_ptr<SeastoreCollection>> coll_map;
    boost::intrusive_ptr<SeastoreCollection> _get_collection(const coll_t& cid);

    static constexpr auto LAT_MAX = static_cast<std::size_t>(op_type_t::MAX);

    // Histogram bucket upper bounds in milliseconds (1ms–100ms).
    // Ops above 100ms land in the last bucket as overflow. The smallest
    // bucket is 1ms: sub-ms latencies are below lowres_clock resolution
    // (~task_quota) and cannot be resolved, so no finer buckets are kept.
    static constexpr std::array<double, 12> lat_hist_bounds_ms = {
      1,
      1.5, 2, 3,
      5,
      7.5, 10,
      15, 20,
      30, 50,
      100
    };

    // Buckets for the per-transaction conflict/replay distribution.
    static constexpr std::size_t REPLAY_BUCKETS = 16;

    static constexpr auto STAGE_MAX = static_cast<std::size_t>(txn_stage_t::MAX);
    // Upper bounds (milliseconds) for the per-stage do_transaction latency
    // histograms. Smallest bucket is 1ms; sub-ms is below lowres_clock
    // resolution (~task_quota) and cannot be resolved.
    static constexpr std::array<double, 12> STAGE_LAT_BUCKETS_MS = {
      1, 1.5, 2, 3, 5, 7.5,
      10, 15, 20, 30, 50, 100
    };

    // Upper bounds (bytes) for the size of one key + value written to
    // the xattr omap tree. 16384 is just above the largest entry that a
    // 64 KiB leaf accepts (16,382 B).
    static constexpr std::array<double, 10> XATTR_KV_SIZE_BUCKETS = {
      64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 65536
    };

    static constexpr std::array<double, 13> BATCH_TXNS_BUCKETS = {
      1, 2, 3, 4, 6, 8, 12, 16, 24, 32, 48, 64, 128
    };
    static constexpr std::array<double, 11> BATCH_BYTES_BUCKETS = {
      4096, 16384, 65536, 131072, 262144, 524288,
      1048576, 2097152, 4194304, 8388608, 16777216
    };

    // Clock for the xattr change time: the change of one attr takes
    // microseconds, below the lowres_clock resolution.
    using xattr_clock_t = std::chrono::steady_clock;

    static constexpr double TAIL_SLOW_MS = 5;        // 5 ms
    static constexpr double TAIL_VERY_SLOW_MS = 10;  // 10 ms

    struct {
      std::array<seastar::metrics::histogram, LAT_MAX> op_lat;
      seastar::metrics::histogram conflict_replays;
      std::array<seastar::metrics::histogram, STAGE_MAX> stage_lat;
      uint64_t onode_lookups = 0;      // tree lookups
      uint64_t onode_lookup_nodes = 0; // nodes searched (~depth/lookup)
      uint64_t onode_str_cmp_count = 0;// ns/oid memcmp calls
      uint64_t onode_inserts = 0;
      uint64_t onode_updates = 0;
      uint64_t onode_erases = 0;
      int64_t  onode_extents_delta = 0;
      uint64_t oi_inline = 0;          // OI stored in the onode's inline slot
      uint64_t oi_overflow = 0;        // OI too large, stored in the xattr omap tree
      uint64_t ss_inline = 0;          // SnapSet stored in the onode's inline slot
      uint64_t ss_overflow = 0;        // SnapSet too large, stored in the xattr omap tree

      // xattr ops, like the classic chgattr_lat (setattr/setattrs/rmattr/rmattrs).
      // Counted for each build of the transaction, so conflict replays
      // count again.
      uint64_t xattr_set_ops = 0;      // OP_SETATTR + OP_SETATTRS
      uint64_t xattr_rm_ops = 0;       // OP_RMATTR + OP_RMATTRS
      uint64_t xattr_change_count = 0; // all four ops
      uint64_t xattr_change_usec = 0;  // time to apply them, sum
      // Entries written to the xattr omap tree (not the inline OI/SnapSet)
      uint64_t xattr_tree_set_records = 0;
      uint64_t xattr_tree_set_bytes = 0;   // key + value
      seastar::metrics::histogram xattr_tree_kv_size;
      seastar::metrics::histogram batch_txns;
      seastar::metrics::histogram batch_bytes;

      // same metrics collected two more times for high tail txns.
      std::array<seastar::metrics::histogram, STAGE_MAX> stage_lat_slow;
      std::array<seastar::metrics::histogram, STAGE_MAX> stage_lat_very_slow;
    } stats;

    void add_onode_tree_sample(const Transaction::tree_stats_t& ts) {
      stats.onode_lookups        += ts.lookup_count;
      stats.onode_lookup_nodes   += ts.nodes_visited;
      stats.onode_str_cmp_count  += ts.string_cmp_count;
      stats.onode_inserts        += ts.num_inserts;
      stats.onode_updates        += ts.num_updates;
      stats.onode_erases         += ts.num_erases;
      stats.onode_extents_delta  += ts.extents_num_delta;
    }

    void add_xattr_change_sample(xattr_clock_t::time_point start) {
      ++stats.xattr_change_count;
      stats.xattr_change_usec += std::chrono::duration_cast<
        std::chrono::microseconds>(xattr_clock_t::now() - start).count();
    }

    // Record the entries that _setattrs() writes to the xattr omap tree.
    // Buckets are cumulative, as Prometheus expects: each bucket counts the
    // entries up to its upper_bound, and the +Inf bucket (sample_count)
    // counts all entries. So histogram_quantile() works on this metric.
    void add_xattr_tree_sample(
        const std::map<std::string, ceph::bufferlist>& aset) {
      auto& hist = stats.xattr_tree_kv_size;
      for (const auto& [key, val] : aset) {
        const uint64_t len = key.size() + val.length();
        ++stats.xattr_tree_set_records;
        stats.xattr_tree_set_bytes += len;
        if (hist.buckets.empty()) {
          // register_metrics() did not run (store inactive)
          continue;
        }
        for (auto& b : hist.buckets) {
          if (len <= b.upper_bound) {
            ++b.count;
          }
        }
        ++hist.sample_count;
        hist.sample_sum += len;
      }
    }

    static void add_batch_hist_sample(
        seastar::metrics::histogram& hist, uint64_t value) {
      if (hist.buckets.empty()) {
        return;
      }
      for (auto& b : hist.buckets) {
        if (value <= b.upper_bound) {
          ++b.count;
        }
      }
      ++hist.sample_count;
      hist.sample_sum += value;
    }

    void add_batch_sample(uint64_t num_txns, uint64_t num_bytes) {
      add_batch_hist_sample(stats.batch_txns, num_txns);
      add_batch_hist_sample(stats.batch_bytes, num_bytes);
    }

    seastar::metrics::histogram& get_latency(
      op_type_t op_type) {
      assert(static_cast<std::size_t>(op_type) < stats.op_lat.size());
      return stats.op_lat[static_cast<std::size_t>(op_type)];
    }

    void add_latency_sample(op_type_t op_type,
        seastar::lowres_clock::duration dur) {
      seastar::metrics::histogram& lat = get_latency(op_type);
      auto ms = std::chrono::duration_cast<
        std::chrono::duration<double, std::milli>>(dur).count();
      lat.sample_count++;
      lat.sample_sum += ms;
      bool found = false;
      for (auto& b : lat.buckets) {
        if (ms <= b.upper_bound) {
          ++b.count;
          found = true;
          break;
        }
      }
      if (!found && !lat.buckets.empty()) {
        ++lat.buckets.back().count;
      }
    }

    // Record how many times a just-completed transaction was conflicted/replayed.
    // Called only from the do_transaction_no_callbacks() completion path.
    void add_conflict_replay_sample(std::size_t num_replays) {
      auto& hist = stats.conflict_replays;
      if (hist.buckets.empty()) {
        // register_metrics() did not run (store inactive); nothing to record.
        return;
      }
      std::size_t idx = num_replays < REPLAY_BUCKETS ?
        num_replays : REPLAY_BUCKETS - 1;
      ++hist.buckets[idx].count;
      ++hist.sample_count;
      hist.sample_sum += num_replays;
    }

    // Record the latency of one do_transaction stage (milliseconds). Buckets are
    // non-cumulative (bucket = first upper_bound >= value); values above the top
    // bound aren't bucketed but still land in sample_count/sample_sum.
    void add_stage_latency_sample(
        std::array<seastar::metrics::histogram, STAGE_MAX>& arr,
        txn_stage_t stage,
        seastar::lowres_clock::duration dur) {
      auto& hist = arr[static_cast<std::size_t>(stage)];
      if (hist.buckets.empty()) {
        // register_metrics() did not run (store inactive); nothing to record.
        return;
      }
      auto ms = std::chrono::duration_cast<
        std::chrono::duration<double, std::milli>>(dur).count();
      for (auto& b : hist.buckets) {
        if (ms <= b.upper_bound) {
          ++b.count;
          break;
        }
      }
      ++hist.sample_count;
      hist.sample_sum += ms;
    }

    /*
     * omaptree interfaces
     */

    omap_root_t get_omap_root(omap_type_t type, Onode& onode) const {
      return onode.get_root(type).get(
        onode.get_metadata_hint(primary_device->get_block_size()));
    }

    omaptree_get_value_ret omaptree_get_value(
      Transaction& t,
      omap_root_t&& root,
      std::string_view key) const;

    using omaptree_list_bare_ret = OMapManager::omap_list_bare_ret;
    using omaptree_list_ret = OMapManager::omap_list_ret;
    omaptree_list_ret omaptree_list(
      Transaction& t,
      omap_root_t&& root,
      const std::optional<std::string>& start,
      OMapManager::omap_list_config_t config) const;

    using omaptree_iterate_ret = OMapManager::omap_iterate_ret;
    omaptree_iterate_ret omaptree_iterate(
      Transaction& t,
      omap_root_t&& root,
      ObjectStore::omap_iter_seek_t &start_from,
      omap_iterate_cb_t callback
      );

    base_iertr::future<omap_values_t> omaptree_get_values(
      Transaction& t,
      omap_root_t&& root,
      const omap_keys_t& keys) const;

    using omap_values_paged_t = std::tuple<bool, omap_values_t>;
    base_iertr::future<omap_values_paged_t> omaptree_get_values(
      Transaction& t,
      omap_root_t&& root,
      const std::optional<std::string>& start) const;

    using omaptree_set_keys_iertr = base_iertr::extend<
      crimson::ct_error::value_too_large>;
    omaptree_set_keys_iertr::future<> omaptree_set_keys(
      Transaction& t,
      omap_root_t&& root,
      Onode& onode,
      std::map<std::string, ceph::bufferlist>&& aset);

    base_iertr::future<> omaptree_rm_key(
      Transaction& t,
      omap_root_t&& root,
      Onode& onode,
      std::string&& name);

    base_iertr::future<> omaptree_rm_keys(
      Transaction& t,
      omap_root_t&& root,
      Onode& onode,
      omap_keys_t&& aset);

    base_iertr::future<> omaptree_rm_keyrange(
      Transaction& t,
      omap_root_t&& root,
      Onode& onode,
      std::string first,
      std::string last);

    base_iertr::future<> omaptree_clone(
      Transaction& t,
      omap_type_t type,
      Onode& onode,
      Onode& d_onode);

    base_iertr::future<omap_root_t> omaptree_do_clear(
      Transaction& t,
      omap_root_t&& root);

    base_iertr::future<> omaptree_clear_no_onode(
      Transaction& t,
      omap_root_t&& root);

    base_iertr::future<> omaptree_clear(
      Transaction& t,
      omap_root_t&& root,
      Onode& onode);

  private:
    std::string root;
    const uint32_t max_object_size;
    bool is_test;

    Device* primary_device = nullptr;
    std::vector<Device*> cache_devices;
    std::vector<Device*> data_devices;
    TransactionManagerRef transaction_manager;
    collection_manager::FlatCollectionManagerRef collection_manager;
    OnodeManagerRef onode_manager;

    common::Throttle throttler;
    store_index_t store_index;
    bool store_active = true;

    seastar::metrics::metric_group metrics;
    void register_metrics(store_index_t store_index);

    mutable shard_stats_t shard_stats;
    mutable seastar::lowres_clock::time_point last_tp =
      seastar::lowres_clock::time_point::min();
    mutable shard_stats_t last_shard_stats;

    // Error injection support (no locks needed - single reactor per shard)
    std::set<ghobject_t> debug_data_error_objects;
    std::set<ghobject_t> debug_mdata_error_objects;

    bool _debug_data_eio(const ghobject_t& o) const;
    bool _debug_mdata_eio(const ghobject_t& o) const;
    void _debug_obj_on_delete(const ghobject_t& o);
  };

public:
  SeaStore(
    const std::string& root,
    MDStoreRef mdstore);
  ~SeaStore();

  seastar::future<uint32_t> start() override;
  seastar::future<> stop() override;

  Device::access_ertr::future<> _mount();


  // FuturizedStore::mount_ertr/mkfs_ertr only supports a stateful_ec
  // to keep the interface intact, convert to stateful_ec.
  crimson::os::FuturizedStore::mount_ertr::future<> mount() override {
    return _mount().handle_error(
      Device::access_ertr::all_same_way([](auto& code) {
        return crimson::stateful_ec{code};
    }));
  }
  seastar::future<> umount() override;

  Device::access_ertr::future<> _mkfs(uuid_d new_osd_fsid);

  crimson::os::FuturizedStore::mkfs_ertr::future<> mkfs(uuid_d new_osd_fsid) override {
    return _mkfs(new_osd_fsid).handle_error(
      Device::access_ertr::all_same_way([](auto& code) {
        return crimson::stateful_ec{code};
    }));
  }

  seastar::future<store_statfs_t> stat() const override;
  seastar::future<store_statfs_t> pool_statfs(int64_t pool_id) const override;
  seastar::future<bool> is_any_shard_storage_full() const override;
  seastar::future<std::vector<store_statfs_t>> stat_by_shard() const override;

  seastar::future<> report_stats() override;

  uuid_d get_fsid() const override {
    ceph_assert(seastar::this_shard_id() == primary_core);
    return shard_stores.local().mshard_stores[0]->get_fsid();
  }

  uint64_t get_max_object_size() const override final {
    return std::min<uint64_t>(
      crimson::common::local_conf()->osd_max_object_size,
      crimson::common::get_conf<uint64_t>("seastore_default_max_object_size"));
  }

  std::optional<std::string_view> get_omap_header_attr_name() const override {
    // see Shard::_omap_set_header()
    return OMAP_HEADER_XATTR_KEY;
  }

  seastar::future<> write_meta(const std::string& key, const std::string& value) override;

  seastar::future<std::tuple<int, std::string>> read_meta(const std::string& key) override;

  seastar::future<std::vector<coll_core_t>> list_collections() override;

  seastar::future<std::string> get_default_device_class() final;

  seastar::future<std::string> get_data_backend_type_name() final;

  seastar::future<std::string> get_cache_backend_type_name() final;

  seastar::future<> do_gc() override;

  BackendStore get_backend_store(store_index_t store_index) override {
    assert(!shard_stores.local().mshard_stores.empty());
    if (store_index != NULL_STORE_INDEX) {
      assert(store_index < shard_stores.local().mshard_stores.size());
    }
    auto this_id = seastar::this_shard_id();
    if (this_id < store_shard_nums) {
      return BackendStore(*this, this_id, store_index);
    } else {
      auto shard_id = this_id % store_shard_nums;
      return BackendStore(*this, shard_id, store_index);
    }
  }

  FuturizedStore::Shard& get_sharded_store(store_index_t store_index = 0) override
  {
    assert(store_index < shard_stores.local().mshard_stores.size());
    auto &shard_store = *(shard_stores.local().mshard_stores[store_index]);
    assert(shard_store.get_status() == true);
    return shard_store;
  }

  static col_obj_ranges_t
  get_objs_range(const coll_t &cid, unsigned bits);

// for test
public:
  mount_ertr::future<> test_mount();
  mkfs_ertr::future<> test_mkfs(uuid_d new_osd_fsid);

  seastar::future<> test_start(
    Device* dev,
    std::vector<DeviceRef> &&cache_devices,
    std::vector<DeviceRef> &&data_devices);

  Device* get_primary_device() {
    return primary_device;
  }
  std::vector<DeviceRef> take_cache_devices() {
    return std::move(cache_devices);
  }
  std::vector<DeviceRef> take_data_devices() {
    return std::move(data_devices);
  }

private:
  seastar::future<> write_fsid(uuid_d new_osd_fsid);

  seastar::future<> prepare_meta(uuid_d new_osd_fsid);

  seastar::future<> get_shard_nums(Device&);
  seastar::future<> shard_stores_start(bool is_test);
  seastar::future<> shard_stores_stop();

  seastar::future<> start_data_devices();
  seastar::future<> create_data_device(device_type_t dtype, backend_type_t btype);
  seastar::future<> start_cache_devices();
  seastar::future<> create_cache_device(
    std::string &cache_dev_path,
    device_type_t dtype,
    backend_type_t btype);

private:
  class MultiShardStores {
  public:
    std::vector<std::unique_ptr<SeaStore::Shard>> mshard_stores;

  public:
    MultiShardStores(size_t count,
                     const std::string& root,
                     Device* device,
                     std::vector<Device*> &cache_devs,
                     std::vector<Device*> &data_devs,
                     bool is_test,
                     uint32_t store_shard_nums)
    : mshard_stores() {
      mshard_stores.reserve(count); // Reserve space for the shards
      for (size_t store_index = 0; store_index < count; ++store_index) {
        mshard_stores.emplace_back(std::make_unique<SeaStore::Shard>(
          root, device, cache_devs, data_devs, is_test,
          store_shard_nums, store_index));
      }
    }
    ~MultiShardStores() {
      mshard_stores.clear();
    }
  };
  std::string root;
  MDStoreRef mdstore;
  Device* primary_device = nullptr; // the lowest-id device in
                                    // cache_devices or data_devices
                                    // if cache_devices is empty.
  std::vector<DeviceRef> cache_devices;
  std::vector<DeviceRef> data_devices;
  seastar::sharded<SeaStore::MultiShardStores> shard_stores;
  uint32_t store_shard_nums = 0;

  mutable seastar::lowres_clock::time_point last_tp =
    seastar::lowres_clock::time_point::min();
  mutable std::vector<device_stats_t> shard_device_stats;
  mutable std::vector<shard_stats_t> shard_io_stats;
  mutable std::vector<cache_stats_t> shard_cache_stats;
};

std::unique_ptr<SeaStore> make_seastore(
  const std::string &device);

std::unique_ptr<SeaStore> make_test_seastore(
  SeaStore::MDStoreRef mdstore);
}
