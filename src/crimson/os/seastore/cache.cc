// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/cache.h"

#include <cstdint>
#include <sstream>
#include <string_view>

#include <seastar/core/metrics.hh>

#include "crimson/os/seastore/logging.h"
#include "crimson/common/config_proxy.h"
#include "crimson/os/seastore/async_cleaner.h"

// included for get_extent_by_type
#include "crimson/os/seastore/collection_manager/collection_flat_node.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.h"
#include "crimson/os/seastore/object_data_handler.h"
#include "crimson/os/seastore/collection_manager/collection_flat_node.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/node_extent_manager/seastore.h"
#include "crimson/os/seastore/backref/backref_tree_node.h"
#include "crimson/os/seastore/omap_manager/log/log_node.h"
#include "test/crimson/seastore/test_block.h"

using std::string_view;

SET_SUBSYS(seastore_cache);

namespace crimson::os::seastore {

Cache::Cache(
  ExtentPlacementManager &epm,
  store_index_t store_index)
  : epm(epm),
    delta_based_overwrite_enabled(
      crimson::common::get_conf<Option::size_t>(
        "seastore_data_delta_based_overwrite") > 0),
    delta_crc_check(
      crimson::common::get_conf<bool>("seastore_delta_crc_check")),
    force_backref(crimson::common::get_conf<bool>(
        "seastore_lbc_test_stress")),
    laddr_index(laddr_extent_index_t::bucket_traits(
        laddr_index_buckets, LADDR_INDEX_BUCKETS)),
    pinboard(create_extent_pinboard(
      crimson::common::get_conf<Option::size_t>(
       "seastore_cachepin_size_pershard"),
      &epm))
{
  register_metrics(store_index);
  segment_providers_by_device_id.resize(DEVICE_ID_MAX, nullptr);
}

Cache::~Cache()
{
  LOG_PREFIX(Cache::~Cache);
  for (auto &i: extents_index) {
    ERROR("extent is still alive -- {}", i);
  }
  ceph_assert(extents_index.empty());
}

CachedExtentRef Cache::retire_absent_extent_addr_by_type(
  Transaction &t,
  laddr_t laddr,
  paddr_t addr,
  extent_len_t length,
  extent_types_t type,
  extent_init_func_t &&extent_init_func)
{
  switch (type) {
  case extent_types_t::ROOT_META:
    return retire_absent_extent_addr<RootMetaBlock>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::ONODE_BLOCK_STAGED:
    return retire_absent_extent_addr<onode::SeastoreNodeExtent>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::OMAP_INNER:
    return retire_absent_extent_addr<omap_manager::OMapInnerNode>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::OMAP_LEAF:
    return retire_absent_extent_addr<omap_manager::OMapLeafNode>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::COLL_BLOCK:
    return retire_absent_extent_addr<collection_manager::FlatCollectionNode>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::TEST_BLOCK_PHYSICAL:
    return retire_absent_extent_addr<TestBlockPhysical>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::LOG_NODE:
    return retire_absent_extent_addr<log_manager::LogNode>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::OBJECT_DATA_BLOCK:
    return retire_absent_extent_addr<ObjectDataBlock>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::TEST_BLOCK:
    return retire_absent_extent_addr<TestBlock>(
      t, laddr, addr, length, std::move(extent_init_func));
  case extent_types_t::NONE: {
    ceph_assert(0 == "NONE is an invalid extent type");
    return CachedExtentRef();
  }
  default:
    ceph_assert(0 == "impossible");
    return CachedExtentRef();
  }
}

void Cache::dump_contents()
{
  LOG_PREFIX(Cache::dump_contents);
  DEBUG("enter");
  for (auto &&i: extents_index) {
    DEBUG("live {}", i);
  }
  DEBUG("exit");
}

void Cache::register_metrics(store_index_t store_index)
{
  LOG_PREFIX(Cache::register_metrics);
  DEBUG("");

  stats = {};
  last_dirty_io = {};
  last_dirty_io_by_src_ext = {};
  last_trim_rewrites = {};
  last_reclaim_rewrites = {};
  last_promote_rewrites = {};;
  last_demote_rewrites = {};
  last_access = {};
  last_cache_absent_by_src = {};
  last_access_by_src_ext = {};

  namespace sm = seastar::metrics;
  using src_t = Transaction::src_t;

  std::map<src_t, std::vector<sm::label_instance>> labels_by_src {
    {src_t::MUTATE, {sm::label_instance("src", "MUTATE")}},
    {src_t::READ, {sm::label_instance("src", "READ")}},
    {src_t::TRIM_DIRTY, {sm::label_instance("src", "TRIM_DIRTY")}},
    {src_t::TRIM_ALLOC, {sm::label_instance("src", "TRIM_ALLOC")}},
    {src_t::CLEANER_MAIN, {sm::label_instance("src", "CLEANER_MAIN")}},
    {src_t::CLEANER_COLD, {sm::label_instance("src", "CLEANER_COLD")}},
    {src_t::PROMOTE, {sm::label_instance("src", "PROMOTE")}},
    {src_t::DEMOTE, {sm::label_instance("src", "DEMOTE")}},
    {src_t::TRIM_LOG, {sm::label_instance("src", "TRIM_LOG")}},
  };
  assert(labels_by_src.size() == (std::size_t)src_t::MAX);

  std::map<extent_types_t, std::vector<sm::label_instance>> labels_by_ext {
    {extent_types_t::ROOT,                {sm::label_instance("ext", "ROOT")}},
    {extent_types_t::LADDR_INTERNAL,      {sm::label_instance("ext", "LADDR_INTERNAL")}},
    {extent_types_t::LADDR_LEAF,          {sm::label_instance("ext", "LADDR_LEAF")}},
    {extent_types_t::DINK_LADDR_LEAF,     {sm::label_instance("ext", "DINK_LADDR_LEAF")}},
    {extent_types_t::ROOT_META,           {sm::label_instance("ext", "ROOT_META")}},
    {extent_types_t::OMAP_INNER,          {sm::label_instance("ext", "OMAP_INNER")}},
    {extent_types_t::OMAP_LEAF,           {sm::label_instance("ext", "OMAP_LEAF")}},
    {extent_types_t::ONODE_BLOCK_STAGED,  {sm::label_instance("ext", "ONODE_BLOCK_STAGED")}},
    {extent_types_t::COLL_BLOCK,          {sm::label_instance("ext", "COLL_BLOCK")}},
    {extent_types_t::OBJECT_DATA_BLOCK,   {sm::label_instance("ext", "OBJECT_DATA_BLOCK")}},
    {extent_types_t::ALLOC_INFO,      	  {sm::label_instance("ext", "ALLOC_INFO")}},
    {extent_types_t::JOURNAL_TAIL,        {sm::label_instance("ext", "JOURNAL_TAIL")}},
    {extent_types_t::TEST_BLOCK,          {sm::label_instance("ext", "TEST_BLOCK")}},
    {extent_types_t::TEST_BLOCK_PHYSICAL, {sm::label_instance("ext", "TEST_BLOCK_PHYSICAL")}},
    {extent_types_t::BACKREF_INTERNAL,    {sm::label_instance("ext", "BACKREF_INTERNAL")}},
    {extent_types_t::BACKREF_LEAF,        {sm::label_instance("ext", "BACKREF_LEAF")}},
    {extent_types_t::LOG_NODE,            {sm::label_instance("ext", "LOG_NODE")}},
    {extent_types_t::LOG_NODE_INFO,            {sm::label_instance("ext", "LOG_NODE_INFO")}}
  };
  assert(labels_by_ext.size() == (std::size_t)extent_types_t::NONE);
  for (auto& [src, src_label] : labels_by_src) {
    src_label.push_back(sm::label_instance("shard_store_index", std::to_string(store_index)));
  }
  for (auto& [ext, ext_label] : labels_by_ext) {
    ext_label.push_back(sm::label_instance("shard_store_index", std::to_string(store_index)));
  }
  /*
   * trans_created
   */
  for (auto& [src, src_label] : labels_by_src) {
    metrics.add_group(
      "cache",
      {
        sm::make_counter(
          "trans_created",
          get_by_src(stats.trans_created_by_src, src),
          sm::description("total number of transaction created"),
          {src_label}
        ),
      }
    );
  }

  /*
   * laddr_lookups: logical extents read by laddr
   * laddr_index_hits: of those, found in the laddr index without an LBA walk
   * omap_root_txn_hits: omap roots found in the transaction's root table,
   *   with no read by laddr
   */
  for (auto& [src, src_label] : labels_by_src) {
    auto& lookups_by_ext = get_by_src(stats.laddr_lookups_by_src_ext, src);
    auto& hits_by_ext = get_by_src(stats.laddr_index_hits_by_src_ext, src);
    for (auto& [ext, ext_label] : labels_by_ext) {
      if (!is_logical_type(ext)) {
        continue;
      }
      std::vector<sm::label_instance> merged_labels = src_label;
      merged_labels.insert(merged_labels.end(), ext_label.begin(), ext_label.end());
      metrics.add_group(
        "cache",
        {
          sm::make_counter(
            "laddr_lookups",
            get_by_ext(lookups_by_ext, ext),
            sm::description("total number of logical extents read by laddr, "
                            "including retried attempts"),
            merged_labels
          ),
          sm::make_counter(
            "laddr_index_hits",
            get_by_ext(hits_by_ext, ext),
            sm::description("total number of laddr lookups served by the "
                            "laddr index without an lba walk"),
            merged_labels
          ),
        }
      );
      if (ext == extent_types_t::OMAP_INNER ||
          ext == extent_types_t::OMAP_LEAF) {
        metrics.add_group(
          "cache",
          {
            sm::make_counter(
              "omap_root_txn_hits",
              get_by_ext(
                get_by_src(stats.omap_root_txn_hits_by_src_ext, src), ext),
              sm::description("total number of omap tree root reads served "
                              "by the transaction's root table, not counted "
                              "in laddr_lookups"),
              merged_labels
            ),
          }
        );
      }
    }
  }

  /*
   * cache_query: cache_access and cache_hit
   */
  metrics.add_group(
    "cache",
    {
      sm::make_counter(
        "cache_access",
        [this] {
          return stats.access.get_cache_access();
        },
        sm::description("total number of cache accesses"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "cache_hit",
        [this] {
          return stats.access.get_cache_hit();
        },
        sm::description("total number of cache hits"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "refresh_parent_total",
        cursor_stats.num_refresh_parent_total,
        sm::description("total number of refreshed cursors"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "refresh_invalid_parent",
        cursor_stats.num_refresh_invalid_parent,
        sm::description("total number of refreshed cursors with invalid parents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "refresh_unviewable_parent",
        cursor_stats.num_refresh_unviewable_parent,
        sm::description("total number of refreshed cursors with unviewable parents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "refresh_modified_viewable_parent",
        cursor_stats.num_refresh_modified_viewable_parent,
        sm::description("total number of refreshed cursors with viewable but modified parents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );

  metrics.add_group("cache", {
    sm::make_counter(
      "write_hit_hot",
      stats.write_hit_hot,
      sm::description("the number of the lbc hits of data writes"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "write_hit_cold",
      stats.write_hit_cold,
      sm::description("the number of the lbc misses of data writes"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "read_hit_hot",
      stats.read_hit_hot,
      sm::description("the number of the lbc hits of data reads"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "read_hit_cold",
      stats.read_hit_cold,
      sm::description("the number of the lbc misses of data reads"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
  #ifdef CRIMSON_DETAILED_SAMPLING
    sm::make_counter(
      "remap_bptr_copy",
      stats.remap_bptr_copy,
      sm::description("remap leftover buffer deep-copied to page-aligned ptr"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "remap_bptr_skip",
      stats.remap_bptr_skip,
      sm::description("remap leftover buffer already page-aligned, copy skipped"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "exist_mutate_bptr_copy",
      stats.exist_mutate_bptr_copy,
      sm::description("EXIST_CLEAN mutate buffer deep-copied to page-aligned ptr"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
    sm::make_counter(
      "exist_mutate_bptr_skip",
      stats.exist_mutate_bptr_skip,
      sm::description("EXIST_CLEAN mutate buffer already unique+aligned, copy skipped"),
      {sm::label_instance("shard_store_index", std::to_string(store_index))}),
  #endif
  });

  {
    /*
     * efforts discarded/committed
     */
    auto effort_label = sm::label("effort");

    // invalidated efforts
    using namespace std::literals::string_view_literals;
    const string_view invalidated_effort_names[] = {
      "READ"sv,
      "MUTATE"sv,
      "RETIRE"sv,
      "FRESH"sv,
      "FRESH_OOL_WRITTEN"sv,
    };
    for (auto& [src, src_label] : labels_by_src) {
      auto& efforts = get_by_src(stats.invalidated_efforts_by_src, src);
      for (auto& [ext, ext_label] : labels_by_ext) {
        auto& counter = get_by_ext(efforts.num_trans_invalidated, ext);
        std::vector<sm::label_instance> merged_labels = src_label;
        merged_labels.insert(merged_labels.end(), ext_label.begin(), ext_label.end());
        metrics.add_group(
          "cache",
          {
            sm::make_counter(
              "trans_invalidated_by_extent",
              counter,
              sm::description("total number of transactions invalidated by extents"),
              merged_labels
            ),
          }
        );
      }

      if (src == src_t::READ) {
        // read transaction won't have non-read efforts
        auto read_effort_label = effort_label("READ");
        std::vector<sm::label_instance> merged_labels = src_label;
        merged_labels.push_back(read_effort_label);
        metrics.add_group(
          "cache",
          {
            sm::make_counter(
              "invalidated_extents",
              efforts.read.num,
              sm::description("extents of invalidated transactions"),
              merged_labels
            ),
            sm::make_counter(
              "invalidated_extent_bytes",
              efforts.read.bytes,
              sm::description("extent bytes of invalidated transactions"),
              merged_labels
            ),
          }
        );
        continue;
      }

      // non READ invalidated efforts
      for (auto& effort_name : invalidated_effort_names) {
        auto& effort = [&effort_name, &efforts]() -> io_stat_t& {
          if (effort_name == "READ") {
            return efforts.read;
          } else if (effort_name == "MUTATE") {
            return efforts.mutate;
          } else if (effort_name == "RETIRE") {
            return efforts.retire;
          } else if (effort_name == "FRESH") {
            return efforts.fresh;
          } else {
            assert(effort_name == "FRESH_OOL_WRITTEN");
            return efforts.fresh_ool_written;
          }
        }();
        std::vector<sm::label_instance> merged_labels = src_label;
        merged_labels.push_back(effort_label(effort_name));
        metrics.add_group(
          "cache",
          {
            sm::make_counter(
              "invalidated_extents",
              effort.num,
              sm::description("extents of invalidated transactions"),
              merged_labels
            ),
            sm::make_counter(
              "invalidated_extent_bytes",
              effort.bytes,
              sm::description("extent bytes of invalidated transactions"),
              merged_labels
            ),
          }
        );
      } // effort_name

      metrics.add_group(
        "cache",
        {
          sm::make_counter(
            "trans_invalidated",
            efforts.total_trans_invalidated,
            sm::description("total number of transactions invalidated"),
            {src_label}
          ),
          sm::make_counter(
            "invalidated_delta_bytes",
            efforts.mutate_delta_bytes,
            sm::description("delta bytes of invalidated transactions"),
            {src_label}
          ),
          sm::make_counter(
            "invalidated_ool_records",
            efforts.num_ool_records,
            sm::description("number of ool-records from invalidated transactions"),
            {src_label}
          ),
          sm::make_counter(
            "invalidated_ool_record_bytes",
            efforts.ool_record_bytes,
            sm::description("bytes of ool-record from invalidated transactions"),
            {src_label}
          ),
        }
      );
    } // src

    // committed efforts
    const string_view committed_effort_names[] = {
      "READ"sv,
      "MUTATE"sv,
      "RETIRE"sv,
      "FRESH_INVALID"sv,
      "FRESH_INLINE"sv,
      "FRESH_OOL"sv,
    };
    for (auto& [src, src_label] : labels_by_src) {
      if (src == src_t::READ) {
        // READ transaction won't commit
        continue;
      }
      auto& efforts = get_by_src(stats.committed_efforts_by_src, src);
      metrics.add_group(
        "cache",
        {
          sm::make_counter(
            "trans_committed",
            efforts.num_trans,
            sm::description("total number of transaction committed"),
            {src_label}
          ),
          sm::make_counter(
            "committed_ool_records",
            efforts.num_ool_records,
            sm::description("number of ool-records from committed transactions"),
            {src_label}
          ),
          sm::make_counter(
            "committed_ool_record_metadata_bytes",
            efforts.ool_record_metadata_bytes,
            sm::description("bytes of ool-record metadata from committed transactions"),
            {src_label}
          ),
          sm::make_counter(
            "committed_ool_record_data_bytes",
            efforts.ool_record_data_bytes,
            sm::description("bytes of ool-record data from committed transactions"),
            {src_label}
          ),
          sm::make_counter(
            "committed_inline_record_metadata_bytes",
            efforts.inline_record_metadata_bytes,
            sm::description("bytes of inline-record metadata from committed transactions"
                            "(excludes delta buffer)"),
            {src_label}
          ),
        }
      );
      for (auto& effort_name : committed_effort_names) {
        auto& effort_by_ext = [&efforts, &effort_name]()
            -> counter_by_extent_t<io_stat_t>& {
          if (effort_name == "READ") {
            return efforts.read_by_ext;
          } else if (effort_name == "MUTATE") {
            return efforts.mutate_by_ext;
          } else if (effort_name == "RETIRE") {
            return efforts.retire_by_ext;
          } else if (effort_name == "FRESH_INVALID") {
            return efforts.fresh_invalid_by_ext;
          } else if (effort_name == "FRESH_INLINE") {
            return efforts.fresh_inline_by_ext;
          } else {
            assert(effort_name == "FRESH_OOL");
            return efforts.fresh_ool_by_ext;
          }
        }();
        std::vector<sm::label_instance> merged_labels = src_label;
        merged_labels.push_back(effort_label(effort_name));
        for (auto& [ext, ext_label] : labels_by_ext) {
          merged_labels.insert(merged_labels.end(), ext_label.begin(), ext_label.end());
          auto& effort = get_by_ext(effort_by_ext, ext);
          metrics.add_group(
            "cache",
            {
              sm::make_counter(
                "committed_extents",
                effort.num,
                sm::description("extents of committed transactions"),
                merged_labels
              ),
              sm::make_counter(
                "committed_extent_bytes",
                effort.bytes,
                sm::description("extent bytes of committed transactions"),
                merged_labels
              ),
            }
          );
        } // ext
      } // effort_name

      auto& delta_by_ext = efforts.delta_bytes_by_ext;
      for (auto& [ext, ext_label] : labels_by_ext) {
        std::vector<sm::label_instance> merged_labels = src_label;
        merged_labels.insert(merged_labels.end(), ext_label.begin(), ext_label.end());
        auto& value = get_by_ext(delta_by_ext, ext);
        metrics.add_group(
          "cache",
          {
            sm::make_counter(
              "committed_delta_bytes",
              value,
              sm::description("delta bytes of committed transactions"),
              merged_labels
            ),
          }
        );
      } // ext
    } // src

    // successful read efforts
    metrics.add_group(
      "cache",
      {
        sm::make_counter(
          "trans_read_successful",
          stats.success_read_efforts.num_trans,
          sm::description("total number of successful read transactions"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
        sm::make_counter(
          "successful_read_extents",
          stats.success_read_efforts.read.num,
          sm::description("extents of successful read transactions"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
        sm::make_counter(
          "successful_read_extent_bytes",
          stats.success_read_efforts.read.bytes,
          sm::description("extent bytes of successful read transactions"),
          {sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
      }
    );
  }

  /**
   * Cached extents
   *
   * Dirty extents
   */
  metrics.add_group(
    "cache",
    {
      sm::make_counter(
        "cached_extents",
        [this] {
          return extents_index.size();
        },
        sm::description("total number of cached extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "cached_extent_bytes",
        [this] {
          return extents_index.get_bytes();
        },
        sm::description("total bytes of cached extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "dirty_extents",
        [this] {
          return dirty.size();
        },
        sm::description("total number of dirty extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "dirty_extent_bytes",
        stats.dirty_bytes,
        sm::description("total bytes of dirty extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );

  pinboard->register_metrics(store_index);

  /**
   * tree stats
   */
  auto tree_label = sm::label("tree");
  auto onode_label = tree_label("ONODE");
  auto omap_label = tree_label("OMAP");
  auto lba_label = tree_label("LBA");
  auto backref_label = tree_label("BACKREF");
  auto register_tree_metrics = [&labels_by_src, &onode_label, &omap_label, store_index, this](
      const sm::label_instance& tree_label,
      uint64_t& tree_depth,
      int64_t& tree_extents_num,
      counter_by_src_t<tree_efforts_t>& committed_tree_efforts,
      counter_by_src_t<tree_efforts_t>& invalidated_tree_efforts) {
    metrics.add_group(
      "cache",
      {
        sm::make_counter(
          "tree_depth",
          tree_depth,
          sm::description("the depth of tree"),
          {tree_label, sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
	sm::make_counter(
	  "tree_extents_num",
	  tree_extents_num,
	  sm::description("num of extents of the tree"),
	  {tree_label, sm::label_instance("shard_store_index", std::to_string(store_index))}
	)
      }
    );
    for (auto& [src, src_label] : labels_by_src) {
      if (src == src_t::READ) {
        // READ transaction won't contain any tree inserts and erases
        continue;
      }
      if (is_background_transaction(src) &&
	  src != src_t::TRIM_LOG &&
          (tree_label == onode_label ||
           tree_label == omap_label)) {
        // CLEANER transaction won't contain any onode/omap tree operations
        continue;
      }
      auto& committed_efforts = get_by_src(committed_tree_efforts, src);
      auto& invalidated_efforts = get_by_src(invalidated_tree_efforts, src);
      std::vector<sm::label_instance> merged_labels = {tree_label}; // Copy src_label
      merged_labels.insert(merged_labels.end(), src_label.begin(), src_label.end());
      metrics.add_group(
        "cache",
        {
          sm::make_counter(
            "tree_inserts_committed",
            committed_efforts.num_inserts,
            sm::description("total number of committed insert operations"),
            merged_labels
          ),
          sm::make_counter(
            "tree_erases_committed",
            committed_efforts.num_erases,
            sm::description("total number of committed erase operations"),
            merged_labels
          ),
          sm::make_counter(
            "tree_updates_committed",
            committed_efforts.num_updates,
            sm::description("total number of committed update operations"),
            merged_labels
          ),
          sm::make_counter(
            "tree_inserts_invalidated",
            invalidated_efforts.num_inserts,
            sm::description("total number of invalidated insert operations"),
            merged_labels
          ),
          sm::make_counter(
            "tree_erases_invalidated",
            invalidated_efforts.num_erases,
            sm::description("total number of invalidated erase operations"),
            merged_labels
          ),
          sm::make_counter(
            "tree_updates_invalidated",
            invalidated_efforts.num_updates,
            sm::description("total number of invalidated update operations"),
            merged_labels
          ),
        }
      );
    }
  };
  register_tree_metrics(
      onode_label,
      stats.onode_tree_depth,
      stats.onode_tree_extents_num,
      stats.committed_onode_tree_efforts,
      stats.invalidated_onode_tree_efforts);
  register_tree_metrics(
      omap_label,
      stats.omap_tree_depth,
      stats.omap_tree_extents_num,
      stats.committed_omap_tree_efforts,
      stats.invalidated_omap_tree_efforts);
  register_tree_metrics(
      lba_label,
      stats.lba_tree_depth,
      stats.lba_tree_extents_num,
      stats.committed_lba_tree_efforts,
      stats.invalidated_lba_tree_efforts);
  register_tree_metrics(
      backref_label,
      stats.backref_tree_depth,
      stats.backref_tree_extents_num,
      stats.committed_backref_tree_efforts,
      stats.invalidated_backref_tree_efforts);

  /**
   * conflict combinations
   */
  auto srcs_label = sm::label("srcs");
  auto num_srcs = static_cast<std::size_t>(Transaction::src_t::MAX);
  std::size_t srcs_index = 0;
  for (uint8_t src2_int = 0; src2_int < num_srcs; ++src2_int) {
    auto src2 = static_cast<Transaction::src_t>(src2_int);
    for (uint8_t src1_int = src2_int; src1_int < num_srcs; ++src1_int) {
      ++srcs_index;
      auto src1 = static_cast<Transaction::src_t>(src1_int);
      // impossible combinations
      // should be consistent with checks in account_conflict()
      if ((src1 == Transaction::src_t::READ &&
           src2 == Transaction::src_t::READ) ||
          (src1 == Transaction::src_t::TRIM_DIRTY &&
           src2 == Transaction::src_t::TRIM_DIRTY) ||
          (src1 == Transaction::src_t::CLEANER_MAIN &&
           src2 == Transaction::src_t::CLEANER_MAIN) ||
          (src1 == Transaction::src_t::CLEANER_COLD &&
           src2 == Transaction::src_t::CLEANER_COLD) ||
          (src1 == Transaction::src_t::PROMOTE &&
           src2 == Transaction::src_t::PROMOTE) ||
          (src1 == Transaction::src_t::DEMOTE &&
           src2 == Transaction::src_t::DEMOTE) ||
          (src1 == Transaction::src_t::TRIM_ALLOC &&
           src2 == Transaction::src_t::TRIM_ALLOC)) {
        continue;
      }
      std::ostringstream oss;
      oss << src1 << "," << src2;
      metrics.add_group(
        "cache",
        {
          sm::make_counter(
            "trans_srcs_invalidated",
            stats.trans_conflicts_by_srcs[srcs_index - 1],
            sm::description("total number conflicted transactions by src pair"),
            {srcs_label(oss.str()),
             sm::label_instance("shard_store_index", std::to_string(store_index))}
          ),
        }
      );
    }
  }
  assert(srcs_index == NUM_SRC_COMB);
  srcs_index = 0;
  for (uint8_t src_int = 0; src_int < num_srcs; ++src_int) {
    ++srcs_index;
    auto src = static_cast<Transaction::src_t>(src_int);
    std::ostringstream oss;
    oss << "UNKNOWN," << src;
    metrics.add_group(
      "cache",
      {
        sm::make_counter(
          "trans_srcs_invalidated",
          stats.trans_conflicts_by_unknown[srcs_index - 1],
          sm::description("total number conflicted transactions by src pair"),
          {srcs_label(oss.str()),
           sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
      }
    );
  }

  /**
   * rewrite version
   */
  metrics.add_group(
    "cache",
    {
      sm::make_counter(
        "version_count_dirty",
        [this] {
          return stats.trim_rewrites.get_num_rewrites();
        },
        sm::description("total number of rewrite-dirty extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_sum_dirty",
        stats.trim_rewrites.dirty_version,
        sm::description("sum of the version from rewrite-dirty extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_count_reclaim",
        [this] {
          return stats.reclaim_rewrites.get_num_rewrites();
        },
        sm::description("total number of rewrite-reclaim extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_sum_reclaim",
        stats.reclaim_rewrites.dirty_version,
        sm::description("sum of the version from rewrite-reclaim extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_count_promote",
        [this] {
          return stats.promote_rewrites.get_num_rewrites();
        },
        sm::description("total number of rewrite-promote extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_sum_promote",
        stats.promote_rewrites.dirty_version,
        sm::description("sum of the version from rewrite-promote extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_count_demote",
        [this] {
          return stats.demote_rewrites.get_num_rewrites();
        },
        sm::description("total number of rewrite-demote extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "version_sum_demote",
        stats.demote_rewrites.dirty_version,
        sm::description("sum of the version from rewrite-demote extents"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );
}

void Cache::add_extent(CachedExtentRef ref)
{
  assert(ref->is_valid());
  assert(ref->user_hint == PLACEMENT_HINT_NULL);
  assert(ref->rewrite_generation == NULL_GENERATION);
  assert(ref->get_paddr().is_absolute() ||
         ref->get_paddr().is_root());
  if (booting) {
    extents_index.insert(*ref);
  }
}

void Cache::mark_dirty(CachedExtentRef ref)
{
  assert(ref->get_paddr().is_absolute());
  if (ref->is_stable_dirty()) {
    assert(ref->is_linked_to_list());
    return;
  }

  pinboard->remove(*ref);
  ref->state = CachedExtent::extent_state_t::DIRTY;
  add_to_dirty(ref, nullptr);
}

void Cache::add_to_dirty(
    CachedExtentRef ref,
    const Transaction::src_t* p_src)
{
  assert(ref->is_stable_dirty());
  assert(!ref->is_linked_to_list());
  ceph_assert(ref->get_modify_time() != NULL_TIME);
  assert(ref->is_fully_loaded());
  assert(ref->get_paddr().is_absolute() ||
         ref->get_paddr().is_root());

  intrusive_ptr_add_ref(&*ref);
  dirty.push_back(*ref);

  auto extent_length = ref->get_length();
  stats.dirty_bytes += extent_length;
  get_by_ext(
    stats.dirty_sizes_by_ext,
    ref->get_type()
  ).account_in(extent_length);
  if (p_src != nullptr) {
    assert(!is_root_type(ref->get_type()));
    stats.dirty_io.in_sizes.account_in(extent_length);
    get_by_ext(
      get_by_src(stats.dirty_io_by_src_ext, *p_src),
      ref->get_type()
    ).in_sizes.account_in(extent_length);
  }
}

void Cache::remove_from_dirty(
    CachedExtentRef ref,
    const Transaction::src_t* p_src)
{
  assert(ref->is_stable_dirty());
  ceph_assert(ref->is_linked_to_list());
  assert(ref->is_fully_loaded());
  assert(ref->get_paddr().is_absolute() ||
         ref->get_paddr().is_root());

  auto extent_length = ref->get_length();
  stats.dirty_bytes -= extent_length;
  get_by_ext(
    stats.dirty_sizes_by_ext,
    ref->get_type()
  ).account_out(extent_length);
  if (p_src != nullptr) {
    assert(!is_root_type(ref->get_type()));
    stats.dirty_io.out_sizes.account_in(extent_length);
    stats.dirty_io.out_versions += ref->get_version();
    auto& dirty_stats = get_by_ext(
      get_by_src(stats.dirty_io_by_src_ext, *p_src),
      ref->get_type());
    dirty_stats.out_sizes.account_in(extent_length);
    dirty_stats.out_versions += ref->get_version();
  }

  dirty.erase(dirty.s_iterator_to(*ref));
  intrusive_ptr_release(&*ref);
}

void Cache::replace_dirty(
    CachedExtentRef next,
    CachedExtentRef prev,
    const Transaction::src_t& src)
{
  assert(prev->is_stable_dirty());
  ceph_assert(prev->is_linked_to_list());
  assert(prev->is_fully_loaded());

  assert(next->is_stable_dirty());
  assert(!next->is_linked_to_list());
  ceph_assert(next->get_modify_time() != NULL_TIME);
  assert(next->is_fully_loaded());

  assert(prev->get_dirty_from() == next->get_dirty_from());
  assert(prev->get_length() == next->get_length());
  assert(!is_root_type(next->get_type()));
  assert(prev->get_type() == next->get_type());

  stats.dirty_io.num_replace += 1;
  get_by_ext(
    get_by_src(stats.dirty_io_by_src_ext, src),
    next->get_type()).num_replace += 1;

  auto prev_it = dirty.iterator_to(*prev);
  dirty.insert(prev_it, *next);
  dirty.erase(prev_it);
  intrusive_ptr_release(&*prev);
  intrusive_ptr_add_ref(&*next);
}

void Cache::clear_dirty()
{
  for (auto i = dirty.begin(); i != dirty.end(); ) {
    auto ptr = &*i;
    assert(ptr->is_stable_dirty());
    ceph_assert(ptr->is_linked_to_list());
    assert(ptr->is_fully_loaded());

    auto extent_length = ptr->get_length();
    stats.dirty_bytes -= extent_length;
    get_by_ext(
      stats.dirty_sizes_by_ext,
      ptr->get_type()
    ).account_out(extent_length);

    dirty.erase(i++);
    intrusive_ptr_release(ptr);
  }
  assert(stats.dirty_bytes == 0);
}

void Cache::remove_extent(
    CachedExtentRef ref,
    const Transaction::src_t* p_src)
{
  assert(ref->is_valid());
  assert(ref->get_paddr().is_absolute() ||
         ref->get_paddr().is_root());
  if (ref->is_stable_dirty()) {
    remove_from_dirty(ref, p_src);
  } else {
    assert(ref->get_paddr().is_absolute());
    pinboard->remove(*ref);
  }
  if (ref->is_linked_to_index()) {
    extents_index.erase(*ref);
  }
}

void Cache::commit_retire_extent(
    Transaction& t,
    CachedExtentRef ref)
{
  const auto t_src = t.get_src();
  remove_extent(ref, &t_src);

  ref->dirty_from = JOURNAL_SEQ_NULL;
  laddr_index_erase(ref);
  invalidate_extent(t, *ref);
}

void Cache::stage_visibility_handoff(
    Transaction& t,
    CachedExtentRef next,
    CachedExtentRef prev)
{
  LOG_PREFIX(Cache::stage_visibility_handoff);
  SUBDEBUGT(seastore_t, "", t);
  assert(next->get_paddr() == prev->get_paddr() ||
         // prev is being rewritten by a trim_dirty
         // or cleaner transaction
         prev->get_paddr().is_record_relative());
  assert(next->get_paddr().is_absolute() || next->get_paddr().is_root());
  assert(next->version == prev->version + 1);
  const auto t_src = t.get_src();
  ceph_assert(should_use_no_conflict_publish(t, next->get_type()));

  bool was_stable_dirty = prev->is_stable_dirty();
  if (!was_stable_dirty) {
    pinboard->remove(*prev);
  }

  // Block prev/prior into an io-wait state so anyone waiting on
  // it will not proceed while we are preparing/publishing the new view.
  prev->set_io_wait(CachedExtent::extent_state_t::DIRTY, true);
  ceph_assert(next->committer);
  ceph_assert(prev->committer);
  ceph_assert(next->committer == prev->committer);

  // commit_state() is called afer commit, a CLEAN prior may still have NULL_TIME.
  prev->set_modify_time(next->get_modify_time());

  if (!was_stable_dirty) {
    add_to_dirty(prev, &t_src);
  }
}

void Cache::commit_replace_extent(
    Transaction& t,
    CachedExtentRef next,
    CachedExtentRef prev)
{
  assert(next->get_paddr() == prev->get_paddr());
  assert(next->get_paddr().is_absolute() || next->get_paddr().is_root());
  assert(next->version == prev->version + 1);
  const auto t_src = t.get_src();

  if (booting) {
    extents_index.replace(*next, *prev);
  }

  if (is_root_type(prev->get_type())) {
    assert(prev->is_stable_dirty());
    assert(prev->is_linked_to_list());
    // add the new dirty root to front
    remove_from_dirty(prev, nullptr/* exclude root */);
    add_to_dirty(next, nullptr/* exclude root */);
  } else if (prev->is_stable_dirty()) {
    replace_dirty(next, prev, t_src);
  } else {
    pinboard->remove(*prev);
    add_to_dirty(next, &t_src);
  }

  laddr_index_replace(next, prev);
  invalidate_extent(t, *prev);

}

void Cache::invalidate_extent(
    Transaction& t,
    CachedExtent& extent)
{
  if (!extent.may_conflict()) {
    assert(extent.read_transactions.empty());
    extent.set_invalid(t);
    return;
  }

  LOG_PREFIX(Cache::invalidate_extent);
  bool do_conflict_log = true;
  std::vector<Transaction*> invalidated_trans;
  for (auto &&i: extent.read_transactions) {
    if (!i.t->conflicted) {
      if (do_conflict_log) {
        SUBDEBUGT(seastore_t, "conflict begin -- {}", t, extent);
        do_conflict_log = false;
      }
      assert(!i.t->is_weak());
      account_conflict(t.get_src(), i.t->get_src());
      mark_transaction_conflicted(*i.t, extent);
      invalidated_trans.emplace_back(i.t);
    }
  }
  for (auto trans : invalidated_trans) {
    trans->clear_read_set();
    trans->invalidate_clear_write_set();
    trans->retired_set.clear();
    trans->views.clear();
  }
  extent.set_invalid(t);
}

void Cache::mark_transaction_conflicted(
  Transaction& t, CachedExtent& conflicting_extent)
{
  LOG_PREFIX(Cache::mark_transaction_conflicted);
  SUBTRACET(seastore_t, "", t);
  assert(!t.conflicted);
  t.conflicted = true;
  // count is only *sampled* for the user-MUTATE do_transaction path,
  // where the transaction is reused across retries
  ++t.num_replays;

  auto& efforts = get_by_src(stats.invalidated_efforts_by_src,
                             t.get_src());
  ++efforts.total_trans_invalidated;

  auto& counter = get_by_ext(efforts.num_trans_invalidated,
                             conflicting_extent.get_type());
  ++counter;

  io_stat_t read_stat;
  for (auto &i: t.read_set) {
    read_stat.increment(i.ref->get_length());
  }
  efforts.read.increment_stat(read_stat);

  if (t.get_src() != Transaction::src_t::READ) {
    io_stat_t retire_stat;
    for (auto &i: t.retired_set) {
      retire_stat.increment(i.extent->get_length());
    }
    efforts.retire.increment_stat(retire_stat);

    auto& fresh_stat = t.get_fresh_block_stats();
    efforts.fresh.increment_stat(fresh_stat);

    io_stat_t delta_stat;
    for (auto &i: t.mutated_block_list) {
      if (!i->is_valid()) {
        continue;
      }
      efforts.mutate.increment(i->get_length());
      delta_stat.increment(i->get_delta().length());
      i->trans_view_hook.unlink();
    }
    efforts.mutate_delta_bytes += delta_stat.bytes;

    if (auto pending = t.get_pending_ool(); pending) {
      // Extents of the in-flight write are freed in do_write().finally() on
      // completion; the rest (other tiers, or already written) are not under
      // I/O and are freed now.
      pending->is_conflicted = true;
      for (auto &e : t.pre_alloc_list) {
        if (std::find(pending->pending_extents.begin(),
                      pending->pending_extents.end(),
                      e) != pending->pending_extents.end()) {
          pending->deferred_frees.push_back(e);
          epm.account_conflict_pending_free(e->get_paddr(), e->get_length());
        } else {
          epm.mark_space_free(e->get_paddr(), e->get_length());
        }
      }
    } else {
      for (auto &i: t.pre_alloc_list) {
	epm.mark_space_free(i->get_paddr(), i->get_length());
      }
    }

    auto& ool_stats = t.get_ool_write_stats();
    efforts.fresh_ool_written.increment_stat(ool_stats.extents);
    efforts.num_ool_records += ool_stats.num_records;
    auto ool_record_bytes = (ool_stats.md_bytes + ool_stats.get_data_bytes());
    efforts.ool_record_bytes += ool_record_bytes;

    if (is_background_transaction(t.get_src()) &&
	t.get_src() != Transaction::src_t::TRIM_LOG) {
      // CLEANER transaction won't contain any onode/omap tree operations
      assert(t.onode_tree_stats.is_clear());
      assert(t.omap_tree_stats.is_clear());
    } else {
      get_by_src(stats.invalidated_onode_tree_efforts, t.get_src()
          ).increment(t.onode_tree_stats);
      get_by_src(stats.invalidated_omap_tree_efforts, t.get_src()
          ).increment(t.omap_tree_stats);
    }

    get_by_src(stats.invalidated_lba_tree_efforts, t.get_src()
        ).increment(t.lba_tree_stats);
    get_by_src(stats.invalidated_backref_tree_efforts, t.get_src()
        ).increment(t.backref_tree_stats);

    SUBDEBUGT(seastore_t,
        "discard {} read, {} fresh, {} delta, {} retire, {}({}B) ool-records",
        t,
        read_stat,
        fresh_stat,
        delta_stat,
        retire_stat,
        ool_stats.num_records,
        ool_record_bytes);
  } else {
    // read transaction won't have non-read efforts
    assert(t.retired_set.empty());
    assert(t.get_fresh_block_stats().is_clear());
    assert(t.mutated_block_list.empty());
    assert(t.get_ool_write_stats().is_clear());
    assert(t.onode_tree_stats.is_clear());
    assert(t.omap_tree_stats.is_clear());
    assert(t.lba_tree_stats.is_clear());
    assert(t.backref_tree_stats.is_clear());
    SUBDEBUGT(seastore_t, "discard {} read", t, read_stat);
  }
}

void Cache::on_transaction_destruct(Transaction& t)
{
  LOG_PREFIX(Cache::on_transaction_destruct);
  SUBTRACET(seastore_t, "", t);
  if (t.get_src() == Transaction::src_t::READ &&
      t.conflicted == false) {
    io_stat_t read_stat;
    for (auto &i: t.read_set) {
      read_stat.increment(i.ref->get_length());
    }
    SUBDEBUGT(seastore_t, "done {} read", t, read_stat);

    if (!t.is_weak()) {
      // exclude weak transaction as it is impossible to conflict
      ++stats.success_read_efforts.num_trans;
      stats.success_read_efforts.read.increment_stat(read_stat);
    }

    // read transaction won't have non-read efforts
    assert(t.retired_set.empty());
    assert(t.get_fresh_block_stats().is_clear());
    assert(t.mutated_block_list.empty());
    assert(t.onode_tree_stats.is_clear());
    assert(t.omap_tree_stats.is_clear());
    assert(t.lba_tree_stats.is_clear());
    assert(t.backref_tree_stats.is_clear());
  }
  if (pending_lognode_deltas_by_oid_reserved.empty()) {
    return;
  }
  release_lognode_reservations(t.get_trans_id());
}

void Cache::check_full_extent_integrity(
  uint32_t ref_crc, uint32_t pin_crc)
{
  LOG_PREFIX(Cache::check_full_extent_integrity);;
  DEBUG("checksum in the lba tree: 0x{:x}, actual checksum: 0x{:x}",
    pin_crc,
    ref_crc);
  if (unlikely(pin_crc != ref_crc)) {
    ERROR("extent checksum inconsistent, recorded: 0x{:x}, actual: 0x{:x}",
      pin_crc,
      ref_crc);
      ceph_abort_msg("extent checksum inconsistent");
  }
}

CachedExtentRef Cache::alloc_remapped_extent_by_type(
  Transaction &t,
  extent_types_t type,
  laddr_t remap_laddr,
  paddr_t remap_paddr,
  extent_len_t remap_offset,
  extent_len_t remap_length,
  const std::optional<ceph::bufferptr> &original_bptr)
{
  ceph_assert(is_logical_type(type));
  switch (type) {
  case extent_types_t::ROOT_META:
    return alloc_remapped_extent<RootMetaBlock>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::OMAP_INNER:
    return alloc_remapped_extent<omap_manager::OMapInnerNode>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::OMAP_LEAF:
    return alloc_remapped_extent<omap_manager::OMapLeafNode>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::ONODE_BLOCK_STAGED:
    return alloc_remapped_extent<onode::SeastoreNodeExtent>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::COLL_BLOCK:
    return alloc_remapped_extent<collection_manager::FlatCollectionNode>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::OBJECT_DATA_BLOCK:
    return alloc_remapped_extent<ObjectDataBlock>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::TEST_BLOCK:
    return alloc_remapped_extent<TestBlock>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  case extent_types_t::LOG_NODE:
    return alloc_remapped_extent<log_manager::LogNode>(
      t, remap_laddr, remap_paddr, remap_offset, remap_length, original_bptr);
  default:
    ceph_abort("invalid extent type");
    return CachedExtentRef();
  }
}

CachedExtentRef Cache::alloc_new_non_data_extent_by_type(
  Transaction &t,        ///< [in, out] current transaction
  extent_types_t type,   ///< [in] type tag
  extent_len_t length,   ///< [in] length
  placement_hint_t hint, ///< [in] user hint
  rewrite_gen_t gen,     ///< [in] rewrite generation
  paddr_t paddr_hint,
  bool is_tracked
)
{
  LOG_PREFIX(Cache::alloc_new_non_data_extent_by_type);
  SUBDEBUGT(seastore_cache, "allocate {} 0x{:x}B, hint={}, gen={}",
            t, type, length, hint, rewrite_gen_printer_t{gen});
  ceph_assert(get_extent_category(type) == data_category_t::METADATA);
  auto opt = alloc_option_t{hint, gen, is_tracked, paddr_hint};
  switch (type) {
  case extent_types_t::ROOT:
    ceph_assert(0 == "ROOT is never directly alloc'd");
    return CachedExtentRef();
  case extent_types_t::LADDR_INTERNAL:
    return alloc_new_non_data_extent<lba::LBAInternalNode>(t, length, opt);
  case extent_types_t::LADDR_LEAF:
    return alloc_new_non_data_extent<lba::LBALeafNode>(
      t, length, opt);
  case extent_types_t::ROOT_META:
    return alloc_new_non_data_extent<RootMetaBlock>(
      t, length, opt);
  case extent_types_t::ONODE_BLOCK_STAGED:
    return alloc_new_non_data_extent<onode::SeastoreNodeExtent>(
      t, length, opt);
  case extent_types_t::OMAP_INNER:
    return alloc_new_non_data_extent<omap_manager::OMapInnerNode>(
      t, length, opt);
  case extent_types_t::OMAP_LEAF:
    return alloc_new_non_data_extent<omap_manager::OMapLeafNode>(
      t, length, opt);
  case extent_types_t::COLL_BLOCK:
    return alloc_new_non_data_extent<collection_manager::FlatCollectionNode>(
      t, length, opt);
  case extent_types_t::TEST_BLOCK_PHYSICAL:
    return alloc_new_non_data_extent<TestBlockPhysical>(t, length, opt);
  case extent_types_t::LOG_NODE:
     return alloc_new_non_data_extent<log_manager::LogNode>(
       t, length, opt);
  case extent_types_t::NONE: {
    ceph_assert(0 == "NONE is an invalid extent type");
    return CachedExtentRef();
  }
  default:
    ceph_assert(0 == "impossible");
    return CachedExtentRef();
  }
}

std::vector<CachedExtentRef> Cache::alloc_new_data_extents_by_type(
  Transaction &t,        ///< [in, out] current transaction
  extent_types_t type,   ///< [in] type tag
  extent_len_t length,   ///< [in] length
  alloc_option_t opt     ///< [in] allocation options
)
{
  LOG_PREFIX(Cache::alloc_new_data_extents_by_type);
  SUBDEBUGT(seastore_cache, "allocate {} 0x{:x}B, hint={}, gen={}",
            t, type, length, opt.hint, rewrite_gen_printer_t{opt.gen});
  ceph_assert(get_extent_category(type) == data_category_t::DATA);
  std::vector<CachedExtentRef> res;
  switch (type) {
  case extent_types_t::OBJECT_DATA_BLOCK:
    {
      auto extents = alloc_new_data_extents<
	ObjectDataBlock>(t, length, std::move(opt));
      res.insert(res.begin(), extents.begin(), extents.end());
    }
    return res;
  case extent_types_t::TEST_BLOCK:
    {
      auto extents = alloc_new_data_extents<
	TestBlock>(t, length, std::move(opt));
      res.insert(res.begin(), extents.begin(), extents.end());
    }
    return res;
  default:
    ceph_assert(0 == "impossible");
    return res;
  }
}

ceph::bufferptr Cache::maybe_page_aligned_bptr(
  const ceph::bufferptr &src,
  extent_len_t offset,
  extent_len_t length,
  bool share_ok
#ifdef CRIMSON_DETAILED_SAMPLING
  , uint64_t &copy_counter
  , uint64_t &skip_counter
#endif
  )
{
  LOG_PREFIX(Cache::maybe_page_aligned_bptr);
  ceph_assert(offset + length <= src.length());

  const auto block_size = get_block_size();
  const auto page_size = CEPH_PAGE_SIZE;
  auto *ptr = src.c_str() + offset;
  const auto ptr_addr = reinterpret_cast<uintptr_t>(ptr);

  // Sample nref before the slice: ptr(src, offset, length) shares the same
  // raw and bumps the ref
  const unsigned nref = src.raw_nref();
  const bool unique = nref == 1;
  ceph::bufferptr slice(src, offset, length);
  const bool page_aligned =
    slice.is_page_aligned() && slice.is_n_page_sized();
  const bool skip = page_aligned && (share_ok || unique);

  DEBUG("block_size=0x{:x} page_size=0x{:x} "
        "src_ptr=0x{:x} ptr%block=0x{:x} ptr%page=0x{:x} "
        "offset=0x{:x} len=0x{:x} nref={} share_ok={} "
        "page_aligned={} skip={}",
        block_size, page_size,
        ptr_addr,
        ptr_addr % block_size,
        ptr_addr % page_size,
        offset, length, nref, share_ok,
        page_aligned, skip);

  if (skip) {
  #ifdef CRIMSON_DETAILED_SAMPLING
    ++skip_counter;
  #endif
    return slice;
  }
#ifdef CRIMSON_DETAILED_SAMPLING
  ++copy_counter;
#endif
  auto nbp = create_extent_ptr_rand(length);
  src.copy_out(offset, length, nbp.c_str());
  return nbp;
}

CachedExtentRef Cache::duplicate_for_write(
  Transaction &t,
  CachedExtentRef i) {
  LOG_PREFIX(Cache::duplicate_for_write);
  ceph_assert(i->is_valid());
  assert(i->is_fully_loaded());

#ifndef NDEBUG
  if (i->is_logical()) {
    assert(static_cast<LogicalCachedExtent&>(*i).has_laddr());
    assert(static_cast<LogicalCachedExtent&>(*i).is_seen_by_users());
  }
#endif

  if (i->is_mutable()) {
    return i;
  }

  if (i->is_exist_clean()) {
    assert(i->is_logical());
    i->version++;
    i->state = CachedExtent::extent_state_t::EXIST_MUTATION_PENDING;
    i->last_committed_crc = i->calc_crc32c();
    // EXIST_CLEAN extents may share a parent raw (e.g. remapped leftovers).
    // Copy before mutating unless this ptr is already unique and page-aligned.
    auto &bp = i->get_bptr();
    auto nbp = maybe_page_aligned_bptr(
      bp,
      0,
      bp.length(),
      false /* share_ok: must not mutate a shared raw */
#ifdef CRIMSON_DETAILED_SAMPLING
      , stats.exist_mutate_bptr_copy
      , stats.exist_mutate_bptr_skip
#endif
      );
    i->set_bptr(std::move(nbp));

    t.add_mutated_extent(i);
    DEBUGT("duplicate existing extent {}", t, *i);
    assert(!i->prior_instance);
    return i;
  }

  auto ret = i->duplicate_for_write(t);
  ret->t = &t;
  ret->set_prior_instance(i);
  if (!is_root_type(ret->get_type())) {
    assert(ret->get_paddr().is_absolute());
  }
  auto [iter, inserted] = i->mutation_pending_extents.insert(*ret);
  ceph_assert(inserted);
  if (is_root_type(ret->get_type())) {
    t.root = ret->cast<RootBlock>();
  } else {
    ret->last_committed_crc = i->last_committed_crc;
  }

  ret->version++;
  ret->state = CachedExtent::extent_state_t::MUTATION_PENDING;
  if (i->is_logical()) {
    auto& stable_extent = static_cast<LogicalCachedExtent&>(*i);
    assert(ret->is_logical());
    auto& mutate_extent = static_cast<LogicalCachedExtent&>(*ret);
    mutate_extent.set_laddr(stable_extent.get_laddr());
    assert(mutate_extent.is_seen_by_users());
  }

  t.add_mutated_extent(ret);
  DEBUGT("{} -> {}", t, *i, *ret);
  return ret;
}

record_t Cache::prepare_record(
  Transaction &t,
  const journal_seq_t &journal_head,
  const journal_seq_t &journal_dirty_tail)
{
  LOG_PREFIX(Cache::prepare_record);
  SUBTRACET(seastore_t, "enter, journal_head={}, dirty_tail={}",
            t, journal_head, journal_dirty_tail);

  auto trans_src = t.get_src();
  assert(!t.is_weak());
  assert(trans_src != Transaction::src_t::READ);

  auto& efforts = get_by_src(stats.committed_efforts_by_src,
                             trans_src);

  // Should be valid due to interruptible future
  io_stat_t read_stat;
  for (auto &i: t.read_set) {
    if (!i.ref->is_valid()) {
      SUBERRORT(seastore_t,
          "read_set got invalid extent, aborting -- {}", t, *i.ref);
      ceph_abort_msg("no invalid extent allowed in transactions' read_set");
    }
    get_by_ext(efforts.read_by_ext,
               i.ref->get_type()).increment(i.ref->get_length());
    read_stat.increment(i.ref->get_length());
  }
  t.clear_read_set();
  t.write_set.clear();

  record_t record(record_type_t::JOURNAL, trans_src);
  auto commit_time = seastar::lowres_system_clock::now();

  // Add new copy of mutated blocks, set_io_wait to block until written
  record.deltas.reserve(t.mutated_block_list.size());
  io_stat_t delta_stat;
  for (auto &i: t.mutated_block_list) {
    if (!i->is_valid()) {
      DEBUGT("invalid mutated extent -- {}", t, *i);
      continue;
    }
    if (should_use_no_conflict_publish(t, i->get_type())) {
      i->new_committer(t);
    }
    assert(i->is_exist_mutation_pending() ||
	   i->prior_instance);
    get_by_ext(efforts.mutate_by_ext,
               i->get_type()).increment(i->get_length());

    auto delta_bl = i->get_delta();
    auto delta_length = delta_bl.length();
    i->set_modify_time(commit_time);
    DEBUGT("mutated extent with {}B delta -- {}",
	   t, delta_length, *i);
    assert(delta_length);

   if (i->is_mutation_pending()) {
      DEBUGT("commit replace extent ... -- {}, prior={}",
        t, *i, *i->prior_instance);
      // Rewrite transactions will be change stable extents' versions implicitly,
      // and i->prior_instance->version will become different than i->version + 1.
      // This won't cause conflicts intentionally because rewrite transactions
      // only modifies lba/backref addresses.
      //
      // However, this leads to version mismatch below, thus we reset the
      // version to i->prior_instance->1 in this case.
      if (i->version != i->prior_instance->version + 1) {
        assert(i->prior_instance->is_stable());
        i->version = i->prior_instance->version + 1;
      }
    } else {
      assert(i->is_exist_mutation_pending());
    }

    i->prepare_write();
    i->prepare_commit(t);

    if (i->is_mutation_pending()) {
      i->on_replace_prior(t);
    } // else, is_exist_mutation_pending():
      // - it doesn't have prior_instance to replace

    assert(i->get_version() > 0);
    if (is_root_type(i->get_type())) {
      SUBTRACET(seastore_t, "writing out root delta {}B -- {}",
                t, delta_length, *i);
      assert(t.root == i);
      root = t.root;
      assert(root->get_paddr().is_root());
      record.push_back(
	delta_info_t{
	  extent_types_t::ROOT,
	  P_ADDR_ROOT,
	  L_ADDR_NULL,
	  0,
	  0,
	  0,
	  t.root->get_version() - 1,
	  MAX_SEG_SEQ,
	  segment_type_t::NULL_SEG,
	  std::move(delta_bl)
	});
    } else {
      auto sseq = NULL_SEG_SEQ;
      auto stype = segment_type_t::NULL_SEG;

      // FIXME: This is specific to the segmented implementation
      if (i->get_paddr().is_absolute_segmented()) {
        auto sid = i->get_paddr().as_seg_paddr().get_segment_id();
        auto sinfo = get_segment_info(sid);
        if (sinfo) {
          sseq = sinfo->seq;
          stype = sinfo->type;
        }
      }

      // Defer full-block CRC32C for metadata extents until full-extent
      // writeout (TRIM_DIRTY / cleaner rewrite), unless QA delta CRC checking
      // is enabled. Always compute CRC for inplace-rewritable data extents
      // because cold reads of RBM delta-overwritten data blocks rely on
      // replay_delta() CRC verification (see Cache::_read_extent()).
      const bool compute_delta_crc =
        delta_crc_check || can_inplace_rewrite(i->get_type());
      const checksum_t prev_crc =
        compute_delta_crc ? i->last_committed_crc : CRC_NULL;
      const checksum_t final_crc =
        compute_delta_crc ? i->calc_crc32c() : CRC_NULL;
      record.push_back(
	delta_info_t{
	  i->get_type(),
	  i->get_paddr(),
	  (i->is_logical()
	   ? i->cast<LogicalCachedExtent>()->get_laddr()
	   : L_ADDR_NULL),
	  prev_crc,
	  final_crc,
	  i->get_length(),
	  i->get_version() - 1,
	  sseq,
	  stype,
	  std::move(delta_bl)
	});
      i->last_committed_crc = final_crc;
    }

    get_by_ext(efforts.delta_bytes_by_ext,
               i->get_type()) += delta_length;
    delta_stat.increment(delta_length);
    i->trans_view_hook.unlink();
  }

  t.for_each_finalized_fresh_block([&t](auto &e) {
    // fresh blocks' `prepare_commit` must be invoked before
    // retiering extents, this is because logical linked tree
    // nodes needs to access their prior instances in this
    // phase if they are rewritten.
    e->prepare_commit(t);
  });

  /*
   * We can only update extent states after the logical linked tree is
   * resolved:
   * - on_replace_prior()
   * - prepare_commit()
   */
  for (auto &i: t.mutated_block_list) {
    if (!i->is_valid()) {
      continue;
    }

    if (i->is_mutation_pending()) {
      const bool use_no_conflict =
        should_use_no_conflict_publish(t, i->get_type());
      // Block the new extent readers until the journal commit completes.
      i->set_io_wait(CachedExtent::extent_state_t::DIRTY, use_no_conflict);

      if (use_no_conflict) {
        stage_visibility_handoff(t, i, i->prior_instance);
      } else {
        commit_replace_extent(t, i, i->prior_instance);
      }
      // else, is_exist_mutation_pending():
      // - it doesn't have prior_instance to replace
      // - handled by add_extent() atomically below
      }
    }

  // Transaction is now a go, set up in-memory cache state
  // invalidate now invalid blocks
  io_stat_t retire_stat;
  std::vector<alloc_delta_t> alloc_deltas;
  alloc_delta_t rel_delta;
  backref_entry_refs_t backref_entries;
  rel_delta.op = alloc_delta_t::op_types_t::CLEAR;
  for (auto &i: t.retired_set) {
    auto &extent = i.extent;
    get_by_ext(efforts.retire_by_ext,
               extent->get_type()).increment(extent->get_length());
    retire_stat.increment(extent->get_length());
    DEBUGT("retired and remove extent {}~0x{:x} -- {}",
	   t, extent->get_paddr(), extent->get_length(), *extent);
    if (should_use_no_conflict_publish(t, extent->get_type())) {
      // avoid extent invalidation on retirement
      // only adjust dirty bookkeeping
      // we would invalidate them in complete_commit final stage
      assert(extent->is_stable());
      if (extent->is_stable_dirty()) {
        remove_from_dirty(extent, &trans_src);
        // set the version to zero because the extent state is now clean
        // in order to handle this transparently
        extent->version = 0;
      }
    } else {
      commit_retire_extent(t, extent);
    }

    // Note: commit extents and backref allocations in the same place
    if (is_backref_mapped_type(extent->get_type())) {
      DEBUGT("backref_entry free {}~0x{:x}",
	     t,
	     extent->get_paddr(),
	     extent->get_length());
      rel_delta.alloc_blk_ranges.emplace_back(
	alloc_blk_t::create_retire(
	  extent->get_paddr(),
	  extent->get_length(),
	  extent->get_type()));
      if (!can_drop_backref()) {
        backref_entries.emplace_back(
          backref_entry_t::create_retire(
            extent->get_paddr(),
            extent->get_length(),
            extent->get_type()));
      }
    } else if (is_backref_node(extent->get_type())) {
      // The retire alloc deltas are used to identify the invalid backref extent
      // deltas during replay when using CircularBoundedJournal, see
      // build_paddr_seq_map in CBJournal::replay().
      rel_delta.alloc_blk_ranges.emplace_back(
	alloc_blk_t::create_retire(
	  extent->get_paddr(),
	  extent->get_length(),
	  extent->get_type()));
      if (!can_drop_backref()) {
        remove_backref_extent(extent->get_paddr());
      }
    } else {
      ERRORT("Got unexpected extent type: {}", t, *extent);
      ceph_abort_msg("imposible");
    }
  }
  alloc_deltas.emplace_back(std::move(rel_delta));

  record.extents.reserve(t.inline_block_list.size());
  io_stat_t fresh_stat;
  io_stat_t fresh_invalid_stat;
  alloc_delta_t alloc_delta;
  alloc_delta.op = alloc_delta_t::op_types_t::SET;
  for (auto &i: t.inline_block_list) {
    if (!i->is_valid()) {
      DEBUGT("invalid fresh inline extent -- {}", t, *i);
      fresh_invalid_stat.increment(i->get_length());
      get_by_ext(efforts.fresh_invalid_by_ext,
                 i->get_type()).increment(i->get_length());
    } else {
      TRACET("fresh inline extent -- {}", t, *i);
    }
    fresh_stat.increment(i->get_length());
    get_by_ext(efforts.fresh_inline_by_ext,
               i->get_type()).increment(i->get_length());
#ifdef UNIT_TESTS_BUILT
    assert(i->is_inline() || i->get_paddr().is_fake());
#else
    assert(i->is_inline());
#endif

    bufferlist bl;
    i->prepare_write();
    bl.append(i->get_bptr());
    if (is_root_type(i->get_type())) {
      ceph_assert(0 == "ROOT never gets written as a fresh block");
    }

    assert(bl.length() == i->get_length());
    auto modify_time = i->get_modify_time();
    if (modify_time == NULL_TIME) {
      modify_time = commit_time;
    }
    laddr_t fresh_laddr;
    if (i->is_logical()) {
      fresh_laddr = i->cast<LogicalCachedExtent>()->get_laddr();
    } else if (is_lba_node(i->get_type())) {
      fresh_laddr = i->cast<lba::LBANode>()->get_node_meta().begin;
    } else {
      fresh_laddr = L_ADDR_NULL;
    }
    record.push_back(extent_t{
	i->get_type(),
	fresh_laddr,
	std::move(bl)
      },
      modify_time);

    if (!i->is_valid()) {
      continue;
    }
    if (is_backref_mapped_type(i->get_type())) {
      laddr_t alloc_laddr;
      if (i->is_logical()) {
	alloc_laddr = i->cast<LogicalCachedExtent>()->get_laddr();
      } else if (is_lba_node(i->get_type())) {
	alloc_laddr = i->cast<lba::LBANode>()->get_node_meta().begin;
      } else {
	assert(i->get_type() == extent_types_t::TEST_BLOCK_PHYSICAL);
	alloc_laddr = L_ADDR_MIN;
      }
      alloc_delta.alloc_blk_ranges.emplace_back(
	alloc_blk_t::create_alloc(
	  i->get_paddr(),
	  alloc_laddr,
	  i->get_length(),
	  i->get_type()));
    }
    i->set_io_wait(CachedExtent::extent_state_t::CLEAN,
                   should_use_no_conflict_publish(t, i->get_type()));
    // Note, paddr is known until complete_commit(),
    // so add_extent() later.
    if (should_use_no_conflict_publish(t, i->get_type())) {
      assert(i->get_prior_instance());
      assert(!i->committer);
      assert(!i->get_prior_instance()->committer);
      i->new_committer(t);
      assert(i->committer);
      i->get_prior_instance()->set_io_wait(
        CachedExtent::extent_state_t::CLEAN,
        should_use_no_conflict_publish(t, i->get_type()));
    }
  }

  for (auto &i: t.ool_block_list) {
    TRACET("fresh ool extent -- {}", t, *i);
    ceph_assert(i->is_valid());
    assert(i->get_paddr().is_absolute());
    get_by_ext(efforts.fresh_ool_by_ext,
               i->get_type()).increment(i->get_length());
    if (is_backref_mapped_type(i->get_type())) {
      laddr_t alloc_laddr;
      if (i->is_logical()) {
        alloc_laddr = i->cast<LogicalCachedExtent>()->get_laddr();
      } else {
        assert(is_lba_node(i->get_type()));
        alloc_laddr = i->cast<lba::LBANode>()->get_node_meta().begin;
      }
      alloc_delta.alloc_blk_ranges.emplace_back(
	alloc_blk_t::create_alloc(
	  i->get_paddr(),
	  alloc_laddr,
	  i->get_length(),
	  i->get_type()));
    }
    if (should_use_no_conflict_publish(t, i->get_type())) {
      assert(i->get_prior_instance());
      assert(!i->committer);
      assert(!i->get_prior_instance()->committer);
      i->new_committer(t);
      assert(i->committer);
      i->get_prior_instance()->committer = i->committer;
      i->get_prior_instance()->set_io_wait(
        CachedExtent::extent_state_t::CLEAN, true);
    }
    i->set_io_wait(CachedExtent::extent_state_t::CLEAN,
                   should_use_no_conflict_publish(t, i->get_type()));
    // Note, paddr is (can be) known until complete_commit(),
    // so add_extent() later.
  }

  for (auto &i: t.inplace_ool_block_list) {
    if (!i->is_valid()) {
      continue;
    }
    assert(i->state == CachedExtent::extent_state_t::DIRTY);
    assert(i->version > 0);
    assert(i->t == nullptr);
    assert(!i->prior_instance);
    remove_from_dirty(i, &trans_src);
    // set the version to zero because the extent state is now clean
    // in order to handle this transparently
    i->version = 0;
    // no set_io_wait(), skip complete_commit()
    assert(!i->is_pending_io());
    i->state = CachedExtent::extent_state_t::CLEAN;
    assert(i->is_logical());
    i->clear_modified_region();
    touch_extent_fully(*i, &trans_src, t.get_cache_hint());
    DEBUGT("inplace rewrite ool block is commmitted -- {}", t, *i);
  }

  auto existing_stats = t.get_existing_block_stats();
  DEBUGT("total existing blocks num: {}, exist clean num: {}, "
	 "exist mutation pending num: {}",
	 t,
	 existing_stats.valid_num,
	 existing_stats.clean_num,
	 existing_stats.mutated_num);
  for (auto &i: t.existing_block_list) {
    assert(is_logical_type(i->get_type()));
    if (!i->is_valid()) {
      continue;
    }

    if (i->is_exist_clean()) {
      assert(i->version == 0);
      assert(!i->prior_instance || t.get_src() == transaction_type_t::DEMOTE);
      // no set_io_wait(), skip complete_commit()
      assert(!i->is_pending_io());
      i->t = nullptr;
      i->state = CachedExtent::extent_state_t::CLEAN;
    } else {
      assert(i->is_exist_mutation_pending());
      i->set_io_wait(CachedExtent::extent_state_t::DIRTY,
                     should_use_no_conflict_publish(t, i->get_type()));
    }

    assert(i->is_logical());
    if (t.get_src() == transaction_type_t::DEMOTE) {
      assert(!i->committer);
      assert(!i->get_prior_instance()->committer);
      i->new_committer(t);
      assert(i->committer);
      i->get_prior_instance()->committer = i->committer;
    } else {
      // exist mutation pending extents must be in t.mutated_block_list
      add_extent(i);
      const auto t_src = t.get_src();
      if (i->is_stable_dirty()) {
        add_to_dirty(i, &t_src);
      } else {
        touch_extent_fully(*i, &t_src, t.get_cache_hint());
      }
    }

    alloc_delta.alloc_blk_ranges.emplace_back(
      alloc_blk_t::create_alloc(
	i->get_paddr(),
	i->cast<LogicalCachedExtent>()->get_laddr(),
	i->get_length(),
	i->get_type()));

    if (can_drop_backref()) {
      continue;
    }

    // Note: commit extents and backref allocations in the same place
    // Note: remapping is split into 2 steps, retire and alloc, they must be
    //       committed atomically together
    backref_entries.emplace_back(
      backref_entry_t::create_alloc(
	i->get_paddr(),
	i->cast<LogicalCachedExtent>()->get_laddr(),
	i->get_length(),
	i->get_type()));
  }

  alloc_deltas.emplace_back(std::move(alloc_delta));

  for (auto b : alloc_deltas) {
    bufferlist bl;
    encode(b, bl);
    delta_info_t delta;
    delta.type = extent_types_t::ALLOC_INFO;
    delta.bl = bl;
    record.push_back(std::move(delta));
  }

  // Add the transaction's LogNode deltas to the journal record.
  for (auto &b : t.lognode_deltas) {
    bufferlist bl;
    encode(b, bl);
    delta_info_t delta;
    delta.type = extent_types_t::LOG_NODE_INFO;
    delta.bl = std::move(bl);
    record.push_back(std::move(delta));

    auto oid = b.oid;
    if (b.last_idx_to_delete > 0) {
      ++num_prepared_lognode_merges;
      // Remove pending deltas already applied to the LogNode list
      // by merge_deltas().
      auto &seqs_by_oid = pending_lognode_deltas_by_oid[oid];
      ceph_assert(b.last_idx_to_delete <= seqs_by_oid.size());
      DEBUGT("oid={}, pending deltas={}, removed={}, remaining={}", t,
        oid,
        seqs_by_oid.size(),
        b.last_idx_to_delete,
        seqs_by_oid.size() - b.last_idx_to_delete);
      // Remove old_seq and its condition.
      for (auto it = seqs_by_oid.begin();
	   it != seqs_by_oid.begin() + b.last_idx_to_delete;
	   ++it) {
	auto map_it = pending_lognode_deltas_by_seq.find(
	  it->committed_seq);
	ceph_assert(map_it != pending_lognode_deltas_by_seq.end());

	auto& oids = map_it->second;
	auto found = std::find(oids.begin(), oids.end(), b.oid);
	ceph_assert(found != oids.end());

	oids.erase(found);
	if (oids.empty()) {
	  pending_lognode_deltas_by_seq.erase(map_it);
	}
      }
      seqs_by_oid.erase(seqs_by_oid.begin(), seqs_by_oid.begin() + b.last_idx_to_delete);
      if (seqs_by_oid.empty()) {
	pending_lognode_deltas_by_oid.erase(oid);
      }
    }
  }

  if (is_background_transaction(trans_src)) {
    assert(journal_head != JOURNAL_SEQ_NULL);
    assert(journal_dirty_tail != JOURNAL_SEQ_NULL);
    journal_seq_t dirty_tail;
    auto maybe_dirty_tail = get_oldest_dirty_from();
    if (!maybe_dirty_tail.has_value()) {
      dirty_tail = journal_head;
      SUBINFOT(seastore_t, "dirty_tail all trimmed, set to head {}, src={}",
               t, dirty_tail, trans_src);
    } else if (*maybe_dirty_tail == JOURNAL_SEQ_NULL) {
      dirty_tail = journal_dirty_tail;
      SUBINFOT(seastore_t, "dirty_tail is pending, set to {}, src={}",
               t, dirty_tail, trans_src);
    } else {
      dirty_tail = *maybe_dirty_tail;
    }
    ceph_assert(dirty_tail != JOURNAL_SEQ_NULL);
    journal_seq_t alloc_tail;
    auto maybe_alloc_tail = get_oldest_backref_dirty_from();
    if (!maybe_alloc_tail.has_value()) {
      // FIXME: the replay point of the allocations requires to be accurate.
      // Setting the alloc_tail to get_journal_head() cannot skip replaying the
      // last unnecessary record.
      alloc_tail = journal_head;
      SUBINFOT(seastore_t, "alloc_tail all trimmed, set to head {}, src={}",
               t, alloc_tail, trans_src);
    } else if (*maybe_alloc_tail == JOURNAL_SEQ_NULL) {
      ceph_abort_msg("impossible");
    } else {
      alloc_tail = *maybe_alloc_tail;
    }
    ceph_assert(alloc_tail != JOURNAL_SEQ_NULL);
    auto maybe_log_tail = get_oldest_log_dirty_from();
    journal_seq_t log_tail;
    if (!maybe_log_tail.has_value()) {
      log_tail = journal_head;
    } else {
      log_tail = *maybe_log_tail;
    }

    auto tails = journal_tail_delta_t{alloc_tail, dirty_tail, log_tail};
    SUBDEBUGT(seastore_t, "update tails as delta {}", t, tails);
    bufferlist bl;
    encode(tails, bl);
    delta_info_t delta;
    delta.type = extent_types_t::JOURNAL_TAIL;
    delta.bl = bl;
    record.push_back(std::move(delta));
  }

  if (!can_drop_backref()) {
    apply_backref_mset(backref_entries);
    t.set_backref_entries(std::move(backref_entries));
  }

  ceph_assert(t.get_fresh_block_stats().num ==
              t.inline_block_list.size() +
              t.ool_block_list.size() +
              t.num_delayed_invalid_extents +
	      t.num_allocated_invalid_extents);

  auto& ool_stats = t.get_ool_write_stats();
  ceph_assert(ool_stats.extents.num == t.ool_block_list.size() +
    t.inplace_ool_block_list.size());

  if (record.is_empty()) {
    SUBINFOT(seastore_t,
        "record to submit is empty, src={}", t, trans_src);
    assert(t.onode_tree_stats.is_clear());
    assert(t.omap_tree_stats.is_clear());
    assert(t.lba_tree_stats.is_clear());
    assert(t.backref_tree_stats.is_clear());
    assert(ool_stats.is_clear());
  }

  if (record.modify_time == NULL_TIME) {
    record.modify_time = commit_time;
  }

  SUBDEBUGT(seastore_t,
      "commit H{} dirty_from={}, alloc_from={}, "
      "{} read, {} fresh with {} invalid, "
      "{} delta, {} retire, {}(md={}B, data={}B) ool-records, "
      "{}B md, {}B data, modify_time={}",
      t, (void*)&t.get_handle(),
      get_oldest_dirty_from().value_or(JOURNAL_SEQ_NULL),
      get_oldest_backref_dirty_from().value_or(JOURNAL_SEQ_NULL),
      read_stat,
      fresh_stat,
      fresh_invalid_stat,
      delta_stat,
      retire_stat,
      ool_stats.num_records,
      ool_stats.md_bytes,
      ool_stats.get_data_bytes(),
      record.size.get_raw_mdlength(),
      record.size.dlength,
      sea_time_point_printer_t{record.modify_time});
  if (is_background_transaction(trans_src) &&
      trans_src != Transaction::src_t::TRIM_LOG) {
    // background transaction won't contain any onode tree operations
    assert(t.onode_tree_stats.is_clear());
    assert(t.omap_tree_stats.is_clear());
  } else {
    if (t.onode_tree_stats.depth) {
      stats.onode_tree_depth = t.onode_tree_stats.depth;
    }
    if (t.omap_tree_stats.depth) {
      stats.omap_tree_depth = t.omap_tree_stats.depth;
    }
    stats.onode_tree_extents_num += t.onode_tree_stats.extents_num_delta;
    ceph_assert(stats.onode_tree_extents_num >= 0);
    get_by_src(stats.committed_onode_tree_efforts, trans_src
        ).increment(t.onode_tree_stats);
    stats.omap_tree_extents_num += t.omap_tree_stats.extents_num_delta;
    ceph_assert(stats.omap_tree_extents_num >= 0);
    get_by_src(stats.committed_omap_tree_efforts, trans_src
        ).increment(t.omap_tree_stats);
  }

  if (t.lba_tree_stats.depth) {
    stats.lba_tree_depth = t.lba_tree_stats.depth;
  }
  stats.lba_tree_extents_num += t.lba_tree_stats.extents_num_delta;
  ceph_assert(stats.lba_tree_extents_num >= 0);
  get_by_src(stats.committed_lba_tree_efforts, trans_src
      ).increment(t.lba_tree_stats);
  if (t.backref_tree_stats.depth) {
    stats.backref_tree_depth = t.backref_tree_stats.depth;
  }
  stats.backref_tree_extents_num += t.backref_tree_stats.extents_num_delta;
  ceph_assert(stats.backref_tree_extents_num >= 0);
  get_by_src(stats.committed_backref_tree_efforts, trans_src
      ).increment(t.backref_tree_stats);

  ++(efforts.num_trans);
  efforts.num_ool_records += ool_stats.num_records;
  efforts.ool_record_metadata_bytes += ool_stats.md_bytes;
  efforts.ool_record_data_bytes += ool_stats.get_data_bytes();
  efforts.inline_record_metadata_bytes +=
    (record.size.get_raw_mdlength() - record.get_delta_size());

  auto &rewrite_stats = t.get_rewrite_stats();
  if (trans_src == Transaction::src_t::TRIM_DIRTY) {
    stats.trim_rewrites.add(rewrite_stats);
  } else if (trans_src == Transaction::src_t::CLEANER_MAIN ||
             trans_src == Transaction::src_t::CLEANER_COLD) {
    stats.reclaim_rewrites.add(rewrite_stats);
  } else if (trans_src == Transaction::src_t::PROMOTE) {
    stats.promote_rewrites.add(rewrite_stats);
  } else if (trans_src == Transaction::src_t::DEMOTE) {
    stats.demote_rewrites.add(rewrite_stats);
  } else {
    assert(rewrite_stats.is_clear());
  }

  cursor_stats.apply(t.cursor_stats);
  return record;
}

void Cache::apply_backref_byseq(
  backref_entry_refs_t&& backref_entries,
  const journal_seq_t& seq)
{
  LOG_PREFIX(Cache::apply_backref_byseq);
  DEBUG("backref_entry apply {} entries at {}",
	backref_entries.size(), seq);
  assert(seq != JOURNAL_SEQ_NULL);
  if (backref_entries.empty()) {
    return;
  }
  if (backref_entryrefs_by_seq.empty()) {
    backref_entryrefs_by_seq.insert(
      backref_entryrefs_by_seq.end(),
      {seq, std::move(backref_entries)});
    return;
  }
  auto last = backref_entryrefs_by_seq.rbegin();
  assert(last->first <= seq);
  if (last->first == seq) {
    last->second.insert(
      last->second.end(),
      std::make_move_iterator(backref_entries.begin()),
      std::make_move_iterator(backref_entries.end()));
  } else {
    assert(last->first < seq);
    backref_entryrefs_by_seq.insert(
      backref_entryrefs_by_seq.end(),
      {seq, std::move(backref_entries)});
  }
}

void Cache::complete_commit(
  Transaction &t,
  paddr_t final_block_start,
  journal_seq_t start_seq)
{
  LOG_PREFIX(Cache::complete_commit);
  SUBTRACET(seastore_t, "final_block_start={}, start_seq={}",
            t, final_block_start, start_seq);
  for (auto &i: t.retired_set) {
    auto &extent = i.extent;
    if (should_use_no_conflict_publish(t, extent->get_type())) {
     // retired extents should remain valid through complete_commit().
     // We only free space post-commit *AFTER* handoff.
      assert(extent->is_valid());
    }
    epm.mark_space_free(extent->get_paddr(), extent->get_length());
  }

  backref_entry_refs_t backref_entries;
  t.for_each_finalized_fresh_block([&](const CachedExtentRef &i) {
    if (!i->is_valid()) {
      return;
    }

    assert(i->is_stable_clean_pending());
    bool is_inline = false;
    if (i->is_inline()) {
      is_inline = true;
      i->set_paddr(final_block_start.add_relative(i->get_paddr()));
    }
#ifndef NDEBUG
    if (i->get_paddr().is_root() || epm.get_checksum_needed(i->get_paddr())) {
      assert(i->get_last_committed_crc() == i->calc_crc32c());
    } else {
      assert(i->get_last_committed_crc() == CRC_NULL);
    }
#endif
    i->t = nullptr;
    i->on_initial_write();
    const auto t_src = t.get_src();
    if (should_use_no_conflict_publish(t, i->get_type())) {
      ceph_assert(i->committer);
      auto &committer = *i->committer;
      auto &prior = *i->get_prior_instance();
      ceph_assert(prior.is_valid());
      TRACET("committing rewritten extent into "
             "existing, inline={} -- {}, prior={}",
             t, is_inline, *i, prior);
      prior.t = nullptr;
      committer.commit_state();
      committer.sync_checksum();
      committer.commit_and_share_paddr();
      if (is_lba_backref_node(i->get_type())) {
        committer.commit_data();
      }
      if (i->is_logical()) {
        committer.maybe_sync_copied_lba_key();
        if (t.get_src() == transaction_type_t::PROMOTE) {
          committer.commit_shadow_promote(t);
        }
      }
      touch_extent_fully(prior, &t_src, t.get_cache_hint());
      committer.sync_version();
      prior.complete_io();
      i->committer.reset();
      prior.committer.reset();
    } else {
      TRACET("add extent as fresh, inline={} -- {}",
             t, is_inline, *i);
      i->invalidate_hints();
      add_extent(i);
      touch_extent_fully(*i, &t_src, t.get_cache_hint());
      // index newly created onode/coll/log nodes and omap roots so the
      // first read by laddr can skip the LBA walk
      if (LogicalCachedExtent::can_be_laddr_indexed(i->get_type())) {
        laddr_index_insert(
          i->cast<LogicalCachedExtent>()->get_laddr(), i);
      }
    }
    i->reset_prior_instance();
    i->complete_io();
    epm.commit_space_used(i->get_paddr(), i->get_length());

    if (can_drop_backref()) {
      return;
    }
    // Note: commit extents and backref allocations in the same place
    if (is_backref_mapped_type(i->get_type())) {
      DEBUGT("backref_entry alloc {}~0x{:x}",
	     t,
	     i->get_paddr(),
	     i->get_length());
      laddr_t alloc_laddr;
      if (i->is_logical()) {
	alloc_laddr = i->cast<LogicalCachedExtent>()->get_laddr();
      } else if (is_lba_node(i->get_type())) {
	alloc_laddr = i->cast<lba::LBANode>()->get_node_meta().begin;
      } else {
	assert(i->get_type() == extent_types_t::TEST_BLOCK_PHYSICAL);
	alloc_laddr = L_ADDR_MIN;
      }
      backref_entries.emplace_back(
	backref_entry_t::create_alloc(
	  i->get_paddr(),
	  alloc_laddr,
	  i->get_length(),
	  i->get_type()));
    } else if (is_backref_node(i->get_type())) {
	add_backref_extent(
	  i->get_paddr(),
	  i->cast<backref::BackrefNode>()->get_node_meta().begin,
	  i->get_type());
    } else {
      ERRORT("{}", t, *i);
      ceph_abort_msg("not possible");
    }
  });

  // Add new copy of mutated blocks, set_io_wait to block until written
  for (auto &i: t.mutated_block_list) {
    if (!i->is_valid()) {
      continue;
    }
    assert(i->is_stable_dirty());
    assert(i->is_pending_io());
    assert(i->io_wait->from_state == CachedExtent::extent_state_t::EXIST_MUTATION_PENDING
           || (i->io_wait->from_state == CachedExtent::extent_state_t::MUTATION_PENDING
               && i->prior_instance));
    if (i->version == 1 || is_root_type(i->get_type())) {
      i->dirty_from = start_seq;
      DEBUGT("commit extent done, become dirty -- {}", t, *i);
      if (should_use_no_conflict_publish(t, i->get_type())) {
        auto &prior = *i->get_prior_instance();
        prior.dirty_from = start_seq;
        ceph_assert(i->committer);
        auto &committer = *i->committer;
        committer.sync_dirty_from();
      }
    } else {
      DEBUGT("commit extent done -- {}", t, *i);
    }
    i->on_delta_write(final_block_start);
    if (should_use_no_conflict_publish(t, i->get_type())) {
      TRACET("committing paddr to prior for {}, prior={}",
        t, *i, *i->prior_instance);
      assert(i->committer);
      auto &committer = *i->committer;
      committer.commit_state();
      committer.sync_checksum();
      auto &prior = *i->prior_instance;
      prior.t = nullptr;
      ceph_assert(prior.is_valid());
      if (is_lba_backref_node(i->get_type())) {
        committer.commit_data();
      }
      committer.sync_version();
      prior.complete_io();
      prior.clear_delta();
      i->committer.reset();
      prior.committer.reset();
    }

    i->t = nullptr;
    i->reset_prior_instance();
    assert(i->version > 0);
    i->complete_io();
    i->clear_delta();
  }

  for (auto &i: t.existing_block_list) {
    if (!i->is_valid()) {
      continue;
    }
    epm.mark_space_used(i->get_paddr(), i->get_length());
    assert(i->is_logical());
    auto t_src = t.get_src();
    if (t.get_src() == transaction_type_t::DEMOTE) {
      assert(i->committer);
      auto &committer = *i->committer;
      auto &prior = static_cast<LogicalChildNode&>(
        *i->get_prior_instance());
      ceph_assert(prior.is_valid());
      TRACET("committing rewritten extent into "
             "existing -- {}, prior={}",
             t, *i, prior);
      prior.t = nullptr;
      if (auto shadow = prior.get_shadow(); shadow) {
        committer.commit_shadow_demote(t);
        prior.reset_shadow();
      }
      committer.commit_state();
      committer.sync_checksum();
      committer.commit_and_share_paddr();
      touch_extent_fully(prior, &t_src, t.get_cache_hint());
      committer.sync_version();
      i->committer.reset();
      prior.committer.reset();
    } else if (LogicalCachedExtent::can_be_laddr_indexed(i->get_type())) {
      // An existing extent is new to the cache at a new laddr (for example,
      // move_region() relocates an omap root or a log node), so it must be
      // indexed like a fresh extent. Otherwise a later mutation or retire
      // of it finds it unlinked.
      laddr_index_insert(
        i->cast<LogicalCachedExtent>()->get_laddr(), i);
    }
  }
  for (auto &i: t.pre_alloc_list) {
    if (!i->is_valid()) {
      epm.mark_space_free(i->get_paddr(), i->get_length());
    }
  }

  auto clear_lognode_reservation = [&](const lognode_delta_t& delta) {
    if (delta.last_idx_to_delete > 0) {
      ceph_assert(num_prepared_lognode_merges > 0);
      --num_prepared_lognode_merges;
    }

    const auto& oid = delta.oid;
    if (auto it = pending_lognode_deltas_by_oid_reserved.find(oid);
      it != pending_lognode_deltas_by_oid_reserved.end() &&
      it->second == t.get_trans_id()) {
	pending_lognode_deltas_by_oid_reserved.erase(it);
    }
  };
  if (t.lognode_deltas.size() && t.get_src() != Transaction::src_t::TRIM_LOG) {
    for (auto &p : t.lognode_deltas) {
      p.committed_seq = start_seq;
      if (p.op == lognode_delta_t::op_t::CLEAR) {
        delete_lognode_delta(p.oid);
        continue;
      }
      pending_lognode_deltas_by_seq[start_seq].push_back(p.oid);
      // clear reserved
      clear_lognode_reservation(p);
      auto& seqs_by_oid = pending_lognode_deltas_by_oid[p.oid];
      seqs_by_oid.push_back(p);
      DEBUGT("lognode deltas start_seq:{}, oid:{}, oid queue length:{}, \
	seq queue length {}", t, start_seq, p.oid, 
	seqs_by_oid.size(),
	pending_lognode_deltas_by_seq.size());
    }
  } else if (t.get_src() == Transaction::src_t::TRIM_LOG) {
    assert(t.lognode_deltas.size() > 0);
    for (const auto& p : t.lognode_deltas) {
      // clear reserved
      clear_lognode_reservation(p);
    }
  }

  if (!can_drop_backref()) {
    apply_backref_byseq(t.move_backref_entries(), start_seq);
    commit_backref_entries(std::move(backref_entries), start_seq);
  }

  t.for_each_finalized_fresh_block([&t](const CachedExtentRef &i) {
    if (should_use_no_conflict_publish(t, i->get_type())) {
      i->set_invalid(t);
    }
  });

  for (auto &i: t.mutated_block_list) {
    if (should_use_no_conflict_publish(t, i->get_type())) {
        i->set_invalid(t);
    }
  }

  stats.write_hit_hot += t.write_hit_hot;
  stats.write_hit_cold += t.write_hit_cold;
}

void Cache::init()
{
  LOG_PREFIX(Cache::init);
  if (root) {
    // initial creation will do mkfs followed by mount each of which calls init
    DEBUG("remove extent -- prv_root={}", *root);
    remove_extent(root, nullptr);
    root = nullptr;
  }
  laddr_index_clear();
  root = CachedExtent::make_cached_extent_ref<RootBlock>();
  // Make it simpler to keep root dirty
  root->init(CachedExtent::extent_state_t::DIRTY,
             P_ADDR_ROOT,
             PLACEMENT_HINT_NULL,
             NULL_GENERATION,
             nullptr,
	     write_policy_t::WRITE_BACK);
  root->set_modify_time(seastar::lowres_system_clock::now());
  INFO("init root -- {}", *root);
  add_extent(root);
  add_to_dirty(root, nullptr);
}

Cache::mkfs_iertr::future<> Cache::mkfs(Transaction &t)
{
  LOG_PREFIX(Cache::mkfs);
  INFOT("create root", t);
  return get_root(t).si_then([this, &t](auto croot) {
    duplicate_for_write(t, croot);
    return mkfs_iertr::now();
  }).handle_error_interruptible(
    mkfs_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in Cache::mkfs"
    )
  );
}

Cache::close_ertr::future<> Cache::close()
{
  LOG_PREFIX(Cache::close);
  INFO("close with {}({}B) dirty, dirty_from={}, alloc_from={}, "
       "{}({}B) pinned extents, totally {}({}B) indexed extents",
       dirty.size(),
       stats.dirty_bytes,
       get_oldest_dirty_from().value_or(JOURNAL_SEQ_NULL),
       get_oldest_backref_dirty_from().value_or(JOURNAL_SEQ_NULL),
       pinboard->get_current_num_extents(),
       pinboard->get_current_size_bytes(),
       extents_index.size(),
       extents_index.get_bytes());
  root.reset();
  laddr_index_clear();
  clear_dirty();
  backref_extents.clear();
  backref_entryrefs_by_seq.clear();
  pinboard->clear();
  return close_ertr::now();
}

Cache::replay_delta_ret
Cache::replay_delta(
  journal_seq_t journal_seq,
  paddr_t record_base,
  const delta_info_t &delta,
  const journal_seq_t &dirty_tail,
  const journal_seq_t &alloc_tail,
  const journal_seq_t &log_tail,
  sea_time_point modify_time)
{
  LOG_PREFIX(Cache::replay_delta);
  assert(dirty_tail != JOURNAL_SEQ_NULL);
  if (!can_drop_backref()) {
    assert(alloc_tail != JOURNAL_SEQ_NULL);
  }
  ceph_assert(modify_time != NULL_TIME);

  // FIXME: This is specific to the segmented implementation
  /* The journal may validly contain deltas for extents in
   * since released segments.  We can detect those cases by
   * checking whether the segment in question currently has a
   * sequence number > the current journal segment seq. We can
   * safetly skip these deltas because the extent must already
   * have been rewritten.
   */
  if (delta.paddr.is_absolute_segmented()) {
    auto& seg_addr = delta.paddr.as_seg_paddr();
    auto seg_info = get_segment_info(seg_addr.get_segment_id());
    if (seg_info) {
      auto delta_paddr_segment_seq = seg_info->seq;
      auto delta_paddr_segment_type = seg_info->type;
      if (delta_paddr_segment_seq != delta.ext_seq ||
          delta_paddr_segment_type != delta.seg_type) {
        DEBUG("delta is obsolete, delta_paddr_segment_seq={},"
              " delta_paddr_segment_type={} -- {}",
              segment_seq_printer_t{delta_paddr_segment_seq},
              delta_paddr_segment_type,
              delta);
        return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
	  std::make_pair(false, nullptr));
      }
    }
  }

  if (delta.type == extent_types_t::JOURNAL_TAIL) {
    // this delta should have been dealt with during segment cleaner mounting
    return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
      std::make_pair(false, nullptr));
  }
  
  // replay log
  if (delta.type == extent_types_t::LOG_NODE_INFO) {
    // Skip LogNode deltas that were already flushed before log_tail.
    // Restore the remaining deltas to the pending queues during replay.
    if (journal_seq < log_tail) {
      DEBUG("journal_seq {} < log_tail {}, don't replay {}",
	journal_seq, log_tail, delta);
      return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
	std::make_pair(false, nullptr));
    }
    lognode_delta_t d;
    auto iter = delta.bl.cbegin();
    decode(d, iter);
    if (d.op == lognode_delta_t::op_t::CLEAR) {
      pending_lognode_deltas_by_oid.erase(d.oid);
      for (auto it = pending_lognode_deltas_by_seq.begin();
	it != pending_lognode_deltas_by_seq.end();) {
	  auto& oids = it->second;
	  std::erase(oids, d.oid);
	  if (oids.empty()) {
	    it = pending_lognode_deltas_by_seq.erase(it);
	  } else {
	    ++it;
	  }
      }
      return replay_delta_ertr::make_ready_future<
	std::pair<bool, CachedExtentRef>>(
	  std::make_pair(false, nullptr));
    }
    // Flushing one OID does not necessarily advance the log tail,
    // as other OIDs may still have older pending deltas.
    // Therefore, FLUSH op is introduced to prevent re-replay.
    if (d.flushed_through != JOURNAL_SEQ_NULL) {
      auto oid_it = pending_lognode_deltas_by_oid.find(d.oid);
      if (oid_it != pending_lognode_deltas_by_oid.end()) {
	auto& deltas = oid_it->second;
	// Find the last delta of the flushed transaction.
	auto boundary = std::find_if(
	  deltas.rbegin(), deltas.rend(),
	  [&d](const auto& p) {
	    return p.committed_seq == d.flushed_through &&
		   p.trans_id == d.flushed_through_trans_id;
	  });
        if (boundary != deltas.rend()) {
	  auto end = boundary.base();
	  for (auto it = deltas.begin(); it != end; ++it) {
	    auto seq_it = pending_lognode_deltas_by_seq.find(
	      it->committed_seq);
	    ceph_assert(
	      seq_it != pending_lognode_deltas_by_seq.end());

	    auto& oids = seq_it->second;
	    auto found = std::find(
	      oids.begin(), oids.end(), d.oid);
	    ceph_assert(found != oids.end());
	    oids.erase(found);
	    if (oids.empty()) {
	      pending_lognode_deltas_by_seq.erase(seq_it);
	    }
	  }
	  deltas.erase(deltas.begin(), end);
	  if (deltas.empty()) {
	    pending_lognode_deltas_by_oid.erase(oid_it);
	  }
	}
      }
    }
    if (d.op == lognode_delta_t::op_t::FLUSH) {
      assert(d.flushed_through != JOURNAL_SEQ_NULL);
      // FLUSH marker itself is not a pending operation.
      return replay_delta_ertr::make_ready_future<
	std::pair<bool, CachedExtentRef>>(
	  std::make_pair(true, nullptr));
    }
    d.committed_seq = journal_seq;
    pending_lognode_deltas_by_seq[journal_seq].push_back(d.oid);
    pending_lognode_deltas_by_oid[d.oid].emplace_back(std::move(d));

    return replay_delta_ertr::make_ready_future<
      std::pair<bool, CachedExtentRef>>(
      std::make_pair(true, nullptr));
  }

  // replay alloc
  if (delta.type == extent_types_t::ALLOC_INFO) {
    if (can_drop_backref()) {
      return replay_delta_ertr::make_ready_future<
        std::pair<bool, CachedExtentRef>>(std::make_pair(false, nullptr));
    }

    if (journal_seq < alloc_tail) {
      DEBUG("journal_seq {} < alloc_tail {}, don't replay {}",
	journal_seq, alloc_tail, delta);
      return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
	std::make_pair(false, nullptr));
    }

    alloc_delta_t alloc_delta;
    decode(alloc_delta, delta.bl);
    backref_entry_refs_t backref_entries;
    for (auto &alloc_blk : alloc_delta.alloc_blk_ranges) {
      if (is_backref_node(alloc_blk.type)) {
	// On startup, BackrefManager::scan_mapped_space() will scan all
	// mappings and internal entries to rebuild the space management.
	// It's unnecessary to apply the alloc deltas of backref extents
	// to the cached backref entries and these deltas are only used
	// to skip invalid deltas for RBM backends.
	continue;
      }
      if (alloc_blk.paddr.is_record_relative()) {
	alloc_blk.paddr = record_base.add_relative(alloc_blk.paddr);
      } else {
        ceph_assert(alloc_blk.paddr.is_absolute());
      }
      DEBUG("replay alloc_blk {}~0x{:x} {}, journal_seq: {}",
	alloc_blk.paddr, alloc_blk.len, alloc_blk.laddr, journal_seq);
      backref_entries.emplace_back(
	backref_entry_t::create(alloc_blk));
    }
    commit_backref_entries(std::move(backref_entries), journal_seq);
    return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
      std::make_pair(true, nullptr));
  }

  // replay dirty
  if (journal_seq < dirty_tail) {
    DEBUG("journal_seq {} < dirty_tail {}, don't replay {}",
      journal_seq, dirty_tail, delta);
    return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
      std::make_pair(false, nullptr));
  }

  if (is_root_type(delta.type)) {
    TRACE("replay root delta at {} {}, remove extent ... -- {}, prv_root={}",
          journal_seq, record_base, delta, *root);
    ceph_assert(delta.paddr.is_root());
    remove_extent(root, nullptr);
    root->apply_delta_and_adjust_crc(record_base, delta.bl);
    root->dirty_from = journal_seq;
    root->state = CachedExtent::extent_state_t::DIRTY;
    root->version = 1; // shouldn't be 0 as a dirty extent
    DEBUG("replayed root delta at {} {}, add extent -- {}, root={}",
          journal_seq, record_base, delta, *root);
    root->set_modify_time(modify_time);
    add_extent(root);
    add_to_dirty(root, nullptr);
    return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
      std::make_pair(true, root));
  } else {
    ceph_assert(delta.paddr.is_absolute());
    auto _get_extent_if_cached = [this](paddr_t addr)
      -> get_extent_ertr::future<CachedExtentRef> {
      // replay is not included by the cache hit metrics
      auto ret = query_cache(addr);
      if (ret) {
        return ret->wait_io().then([ret] {
          return ret;
        });
      } else {
        return seastar::make_ready_future<CachedExtentRef>();
      }
    };
    auto extent_fut = (delta.pversion == 0 ?
      do_get_caching_extent_by_type(
        delta.type,
        delta.paddr,
        delta.laddr,
        delta.length,
        [](CachedExtent &) {},
        [this, laddr=delta.laddr](CachedExtent &ext) {
          assert(ext.is_logical() == (laddr != L_ADDR_NULL));
          if (ext.is_logical()) {
            // ExtentPinboardTwoQ requires the laddr is set for warm out queue.
            ext.cast<LogicalCachedExtent>()->set_laddr(laddr);
          }
          // replay is not included by the cache hit metrics
          touch_extent_fully(ext, nullptr, CACHE_HINT_TOUCH);
        },
        nullptr) :
      _get_extent_if_cached(
	delta.paddr)
    ).handle_error(
      replay_delta_ertr::pass_further{},
      crimson::ct_error::assert_all(
	"Invalid error in Cache::replay_delta"
      )
    );
    return extent_fut.safe_then([=, this, &delta](auto extent) {
      if (!extent) {
	DEBUG("replay extent is not present, so delta is obsolete at {} {} -- {}",
	      journal_seq, record_base, delta);
	assert(delta.pversion > 0);
	return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
	  std::make_pair(false, nullptr));
      }

      DEBUG("replay extent delta at {} {} ... -- {}, prv_extent={}",
            journal_seq, record_base, delta, *extent);

      if (delta.paddr.is_absolute_segmented() ||
	  !can_inplace_rewrite(delta.type)) {
	if (delta.prev_crc != CRC_NULL) {
	  ceph_assert_always(extent->last_committed_crc == delta.prev_crc);
	}
	assert(extent->version == delta.pversion);
	extent->apply_delta_and_adjust_crc(record_base, delta.bl);
	extent->set_modify_time(modify_time);
	if (delta.final_crc != CRC_NULL) {
	  ceph_assert_always(extent->last_committed_crc == delta.final_crc);
	}
      } else {
	assert(delta.paddr.is_absolute_random_block());
	// see prepare_record(), inplace rewrite might cause version mismatch
	extent->apply_delta_and_adjust_crc(record_base, delta.bl);
	extent->set_modify_time(modify_time);
	// crc will be checked after journal replay is done
      }

      extent->version++;
      if (extent->version == 1) {
	extent->dirty_from = journal_seq;
        DEBUG("replayed extent delta at {} {}, become dirty -- {}, extent={}" ,
              journal_seq, record_base, delta, *extent);
      } else {
        DEBUG("replayed extent delta at {} {} -- {}, extent={}" ,
              journal_seq, record_base, delta, *extent);
      }
      mark_dirty(extent);
      return replay_delta_ertr::make_ready_future<std::pair<bool, CachedExtentRef>>(
	std::make_pair(true, extent));
    });
  }
}

std::vector<ghobject_t>
Cache::get_next_dirty_log_node_by_oid(
  journal_seq_t seq)
{
  LOG_PREFIX(Cache::get_next_dirty_log_node_by_oid);
  std::vector<ghobject_t> cand;
  for (auto& [entry_seq, oids] : pending_lognode_deltas_by_seq) {
    if (entry_seq > seq) {
      break;
    }
    DEBUG(
      "entry_seq={}, target_seq={}, oids={}, first oid={}",
      entry_seq,
      seq,
      oids.size(),
      *oids.begin()
    );
    // Skip PGs reserved by transactions that may be blocked
    // waiting for journal space.
    for (const auto& oid : oids) {
      if (!pending_lognode_deltas_by_oid_reserved.contains(oid)) {
        cand.push_back(oid);
      }
    }
  }
  return cand;
}

Cache::get_next_dirty_extents_ret Cache::get_next_dirty_extents(
  Transaction &t,
  journal_seq_t seq,
  size_t max_bytes)
{
  LOG_PREFIX(Cache::get_next_dirty_extents);
  if (dirty.empty()) {
    DEBUGT("max_bytes={}B, seq={}, dirty is empty",
           t, max_bytes, seq);
  } else {
    DEBUGT("max_bytes={}B, seq={}, dirty_from={}",
           t, max_bytes, seq, dirty.begin()->get_dirty_from());
  }
  std::vector<CachedExtentRef> cand;
  size_t bytes_so_far = 0;
  for (auto i = dirty.begin();
       i != dirty.end() && bytes_so_far < max_bytes;
       ++i) {
    auto dirty_from = i->get_dirty_from();
    //dirty extents must be fully loaded
    assert(i->is_fully_loaded());
    if (unlikely(dirty_from == JOURNAL_SEQ_NULL)) {
      ERRORT("got dirty extent with JOURNAL_SEQ_NULL -- {}", t, *i);
      ceph_abort();
    }
    if (dirty_from < seq) {
      TRACET("next extent -- {}", t, *i);
      if (!cand.empty() && cand.back()->get_dirty_from() > dirty_from) {
	ERRORT("dirty extents are not ordered by dirty_from -- last={}, next={}",
               t, *cand.back(), *i);
        ceph_abort();
      }
      bytes_so_far += i->get_length();
      cand.push_back(&*i);
    } else {
      break;
    }
  }
  return seastar::do_with(
    std::move(cand),
    decltype(cand)(),
    [FNAME, this, &t](auto &cand, auto &ret) {
      return trans_intr::do_for_each(
	cand,
	[FNAME, this, &t, &ret](auto &ext) {
	  TRACET("waiting on extent -- {}", t, *ext);
	  return trans_intr::make_interruptible(
	    ext->wait_io()
	  ).then_interruptible([FNAME, this, ext, &t, &ret] {
	    if (!ext->is_valid()) {
	      ++(get_by_src(stats.trans_conflicts_by_unknown, t.get_src()));
	      mark_transaction_conflicted(t, *ext);
	      return;
	    }

	    DEBUGT("adding dirty extent {}", t, *ext);
	    t.add_to_read_set(ext);
	    if (is_root_type(ext->get_type())) {
	      if (t.root) {
		assert(&*t.root == &*ext);
		ceph_assert(0 == "t.root would have to already be in the read set");
	      } else {
		assert(&*ext == &*root);
		t.root = root;
	      }
	    }
	    ret.push_back(ext);
	  });
	}).then_interruptible([&ret] {
	  return std::move(ret);
	});
    });
}

Cache::get_root_ret Cache::get_root(Transaction &t)
{
  LOG_PREFIX(Cache::get_root);
  if (t.root) {
    TRACET("root already on t -- {}", t, *t.root);
    return t.root->wait_io().then([&t] {
      return get_root_iertr::make_ready_future<RootBlockRef>(
	t.root);
    });
  } else {
    DEBUGT("root not on t -- {}", t, *root);
    t.root = root;
    t.add_to_read_set(root);
    return root->wait_io().then([root=root] {
      return get_root_iertr::make_ready_future<RootBlockRef>(
	root);
    });
  }
}

Cache::get_extent_by_type_ret
Cache::_get_absent_extent_by_type(
  Transaction &t,
  extent_types_t type,
  paddr_t offset,
  laddr_t laddr,
  extent_len_t length,
  extent_init_func_t &&extent_init_func,
  uint32_t pin_crc)
{
  LOG_PREFIX(Cache::_get_absent_extent_by_type);

#ifndef NDEBUG
  {
    CachedExtentRef ret;
    auto r = t.get_extent(offset, &ret);
    if (r != Transaction::get_extent_ret::ABSENT) {
      SUBERRORT(seastore_cache, "unexpected non-absent extent {}", t, *ret);
      ceph_abort();
    }
    assert(!query_cache(offset));
  }
#endif

  const auto t_src = t.get_src();

  // partial read
  CachedExtentRef ret;
  switch (type) {
  case extent_types_t::ROOT:
    ceph_assert(0 == "ROOT is never directly read");
    break;
  case extent_types_t::BACKREF_INTERNAL:
    ret = CachedExtent::make_cached_extent_ref<
      backref::BackrefInternalNode>(length);
    break;
  case extent_types_t::BACKREF_LEAF:
    ret = CachedExtent::make_cached_extent_ref<
      backref::BackrefLeafNode>(length);
    break;
  case extent_types_t::LADDR_INTERNAL:
    ret = CachedExtent::make_cached_extent_ref<
      lba::LBAInternalNode>(length);
    break;
  case extent_types_t::LADDR_LEAF:
    ret = CachedExtent::make_cached_extent_ref<
      lba::LBALeafNode>(length);
    break;
  case extent_types_t::ROOT_META:
    ret = CachedExtent::make_cached_extent_ref<
      RootMetaBlock>(length);
    break;
  case extent_types_t::OMAP_INNER:
    ret = CachedExtent::make_cached_extent_ref<
      omap_manager::OMapInnerNode>(length);
    break;
  case extent_types_t::OMAP_LEAF:
    ret = CachedExtent::make_cached_extent_ref<
      omap_manager::OMapLeafNode>(length);
    break;
  case extent_types_t::COLL_BLOCK:
    ret = CachedExtent::make_cached_extent_ref<
      collection_manager::FlatCollectionNode>(length);
    break;
  case extent_types_t::ONODE_BLOCK_STAGED:
    ret = CachedExtent::make_cached_extent_ref<
      onode::SeastoreNodeExtent>(length);
    break;
  case extent_types_t::OBJECT_DATA_BLOCK:
    ret = CachedExtent::make_cached_extent_ref<ObjectDataBlock>(length);
    break;
  case extent_types_t::TEST_BLOCK:
    ret = CachedExtent::make_cached_extent_ref<TestBlock>(length);
    break;
  case extent_types_t::TEST_BLOCK_PHYSICAL:
    ret = CachedExtent::make_cached_extent_ref<TestBlockPhysical>(length);
    break;
  case extent_types_t::LOG_NODE:
    ret = CachedExtent::make_cached_extent_ref<
      log_manager::LogNode>(length);
    break;
  case extent_types_t::NONE:
    ceph_assert(0 == "NONE is an invalid extent type");
    break;
  default:
    ceph_assert(0 == "impossible");
  }
  ret->init(CachedExtent::extent_state_t::CLEAN,
	    offset,
	    PLACEMENT_HINT_NULL,
	    NULL_GENERATION,
	    nullptr,
	    write_policy_t::WRITE_BACK);
  DEBUGT("{} length=0x{:x} is absent, add extent ... -- {}",
    t, type, length, *ret);
  add_extent(ret);
  extent_init_func(*ret);
  cache_access_stats_t& access_stats = get_by_ext(
    get_by_src(stats.access_by_src_ext, t_src),
    type);
  ++access_stats.load_absent;
  ++stats.access.load_absent;
  t.add_to_read_set(CachedExtentRef(ret));
  touch_extent_fully(*ret, &t_src, t.get_cache_hint());
  return trans_intr::make_interruptible(
    read_extent(std::move(ret), 0, length, &t_src, pin_crc
    ).safe_then([laddr](auto extent) {
      if (extent->is_logical()) {
	extent->template cast<LogicalCachedExtent>()->set_laddr(laddr);
      }
      return extent;
    })
  );
}

Cache::get_extent_ertr::future<CachedExtentRef>
Cache::do_get_caching_extent_by_type(
  extent_types_t type,
  paddr_t offset,
  laddr_t laddr,
  extent_len_t length,
  extent_init_func_t &&extent_init_func,
  extent_init_func_t &&on_cache,
  const Transaction::src_t* p_src)
{
  switch (type) {
  case extent_types_t::ROOT:
    ceph_assert(0 == "ROOT is never directly read");
    return get_extent_ertr::make_ready_future<CachedExtentRef>();
  case extent_types_t::BACKREF_INTERNAL:
    return do_get_caching_extent<backref::BackrefInternalNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::BACKREF_LEAF:
    return do_get_caching_extent<backref::BackrefLeafNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::LADDR_INTERNAL:
    return do_get_caching_extent<lba::LBAInternalNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::LADDR_LEAF:
    return do_get_caching_extent<lba::LBALeafNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::ROOT_META:
    return do_get_caching_extent<RootMetaBlock>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::OMAP_INNER:
    return do_get_caching_extent<omap_manager::OMapInnerNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::OMAP_LEAF:
    return do_get_caching_extent<omap_manager::OMapLeafNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::COLL_BLOCK:
    return do_get_caching_extent<collection_manager::FlatCollectionNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::ONODE_BLOCK_STAGED:
    return do_get_caching_extent<onode::SeastoreNodeExtent>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::OBJECT_DATA_BLOCK:
    return do_get_caching_extent<ObjectDataBlock>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::TEST_BLOCK:
    return do_get_caching_extent<TestBlock>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::TEST_BLOCK_PHYSICAL:
    return do_get_caching_extent<TestBlockPhysical>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::LOG_NODE:
    return do_get_caching_extent<log_manager::LogNode>(
      offset, length, std::move(extent_init_func), std::move(on_cache), p_src
    ).safe_then([](auto extent) {
      return CachedExtentRef(extent.detach(), false /* add_ref */);
    });
  case extent_types_t::NONE: {
    ceph_assert(0 == "NONE is an invalid extent type");
    return get_extent_ertr::make_ready_future<CachedExtentRef>();
  }
  default:
    ceph_assert(0 == "impossible");
    return get_extent_ertr::make_ready_future<CachedExtentRef>();
  }
}

cache_stats_t Cache::get_stats(
  bool report_detail, double seconds) const
{
  LOG_PREFIX(Cache::get_stats);

  cache_stats_t ret;
  pinboard->get_stats(ret, report_detail, seconds);

  /*
   * dirty stats
   * rewrite stats
   * index stats
   * access stats
   */

  ret.dirty_sizes = cache_size_stats_t{stats.dirty_bytes, dirty.size()};
  ret.dirty_io = stats.dirty_io;
  ret.dirty_io.minus(last_dirty_io);
  ret.access = stats.access;
  ret.access.minus(last_access);

  if (report_detail && seconds != 0) {
    counter_by_src_t<counter_by_extent_t<dirty_io_stats_t> >
      _trans_io_by_src_ext = stats.dirty_io_by_src_ext;
    counter_by_src_t<dirty_io_stats_t> trans_io_by_src;
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      auto& io_by_ext = get_by_src(_trans_io_by_src_ext, src);
      const auto& last_io_by_ext = get_by_src(last_dirty_io_by_src_ext, src);
      auto& trans_io_per_src = get_by_src(trans_io_by_src, src);
      for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
        auto ext = static_cast<extent_types_t>(_ext);
        auto& extent_io = get_by_ext(io_by_ext, ext);
        const auto& last_extent_io = get_by_ext(last_io_by_ext, ext);
        extent_io.minus(last_extent_io);
        trans_io_per_src.add(extent_io);
      }
    }

    std::ostringstream oss;
    oss << "\ndirty total" << ret.dirty_sizes;
    cache_size_stats_t data_sizes;
    cache_size_stats_t mdat_sizes;
    cache_size_stats_t phys_sizes;
    for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
      auto ext = static_cast<extent_types_t>(_ext);
      const auto& extent_sizes = get_by_ext(stats.dirty_sizes_by_ext, ext);

      if (is_data_type(ext)) {
        data_sizes.add(extent_sizes);
      } else if (is_logical_metadata_type(ext)) {
        mdat_sizes.add(extent_sizes);
      } else if (is_physical_type(ext)) {
        phys_sizes.add(extent_sizes);
      }
    }
    oss << "\n  data" << data_sizes
        << "\n  mdat" << mdat_sizes
        << "\n  phys" << phys_sizes;

    oss << "\ndirty io: "
        << dirty_io_stats_printer_t{seconds, ret.dirty_io};
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      const auto& trans_io_per_src = get_by_src(trans_io_by_src, src);
      if (trans_io_per_src.is_empty()) {
        continue;
      }
      dirty_io_stats_t data_io;
      dirty_io_stats_t mdat_io;
      dirty_io_stats_t phys_io;
      const auto& io_by_ext = get_by_src(_trans_io_by_src_ext, src);
      for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
        auto ext = static_cast<extent_types_t>(_ext);
        const auto& extent_io = get_by_ext(io_by_ext, ext);
        if (is_data_type(ext)) {
          data_io.add(extent_io);
        } else if (is_logical_metadata_type(ext)) {
          mdat_io.add(extent_io);
        } else if (is_physical_type(ext)) {
          phys_io.add(extent_io);
        }
      }
      oss << "\n  " << src << ": "
          << dirty_io_stats_printer_t{seconds, trans_io_per_src}
          << "\n    data: "
          << dirty_io_stats_printer_t{seconds, data_io}
          << "\n    mdat: "
          << dirty_io_stats_printer_t{seconds, mdat_io}
          << "\n    phys: "
          << dirty_io_stats_printer_t{seconds, phys_io};
    }

    constexpr const char* dfmt = "{:.2f}";
    rewrite_stats_t _trim_rewrites = stats.trim_rewrites;
    _trim_rewrites.minus(last_trim_rewrites);
    rewrite_stats_t _reclaim_rewrites = stats.reclaim_rewrites;
    _reclaim_rewrites.minus(last_reclaim_rewrites);
    rewrite_stats_t _promote_rewrites = stats.promote_rewrites;
    _promote_rewrites.minus(last_promote_rewrites);
    rewrite_stats_t _demote_rewrites = stats.demote_rewrites;
    _demote_rewrites.minus(last_demote_rewrites);
    oss << "\nrewrite trim ndirty="
        << fmt::format(dfmt, _trim_rewrites.num_n_dirty/seconds)
        << "ps, dirty="
        << fmt::format(dfmt, _trim_rewrites.num_dirty/seconds)
        << "ps, dversion="
        << fmt::format(dfmt, _trim_rewrites.get_avg_version())
        << "; reclaim ndirty="
        << fmt::format(dfmt, _reclaim_rewrites.num_n_dirty/seconds)
        << "ps, dirty="
        << fmt::format(dfmt, _reclaim_rewrites.num_dirty/seconds)
        << "ps, dversion="
        << fmt::format(dfmt, _reclaim_rewrites.get_avg_version())
        << "; promote ndirty="
        << fmt::format(dfmt, _promote_rewrites.num_n_dirty/seconds)
        << "ps, dirty="
        << fmt::format(dfmt, _promote_rewrites.num_dirty/seconds)
        << "ps, dversion="
        << fmt::format(dfmt, _promote_rewrites.get_avg_version())
        << "; demote ndirty="
        << fmt::format(dfmt, _demote_rewrites.num_n_dirty/seconds)
        << "ps, dirty="
        << fmt::format(dfmt, _demote_rewrites.num_dirty/seconds)
        << "ps, dversion="
        << fmt::format(dfmt, _demote_rewrites.get_avg_version());

    oss << "\ncache total"
        << cache_size_stats_t{extents_index.get_bytes(), extents_index.size()};

    counter_by_src_t<counter_by_extent_t<cache_access_stats_t> >
      _access_by_src_ext = stats.access_by_src_ext;
    counter_by_src_t<cache_access_stats_t> access_by_src;
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      cache_access_stats_t& trans_access = get_by_src(access_by_src, src);
      auto& access_by_ext = get_by_src(_access_by_src_ext, src);
      const auto& last_access_by_ext = get_by_src(last_access_by_src_ext, src);
      for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
        auto ext = static_cast<extent_types_t>(_ext);
        cache_access_stats_t& extent_access = get_by_ext(access_by_ext, ext);
        const auto& last_extent_access = get_by_ext(last_access_by_ext, ext);
        extent_access.minus(last_extent_access);
        trans_access.add(extent_access);
      }
    }
    oss << "\naccess: total"
        << cache_access_stats_printer_t{seconds, ret.access};
    for (uint8_t _src=0; _src<TRANSACTION_TYPE_MAX; ++_src) {
      auto src = static_cast<transaction_type_t>(_src);
      const auto& trans_access = get_by_src(access_by_src, src);
      if (trans_access.is_empty()) {
        continue;
      }
      cache_access_stats_t data_access;
      cache_access_stats_t mdat_access;
      cache_access_stats_t phys_access;
      const auto& access_by_ext = get_by_src(_access_by_src_ext, src);
      for (uint8_t _ext=0; _ext<EXTENT_TYPES_MAX; ++_ext) {
        auto ext = static_cast<extent_types_t>(_ext);
        const auto& extent_access = get_by_ext(access_by_ext, ext);
        if (is_data_type(ext)) {
          data_access.add(extent_access);
        } else if (is_logical_metadata_type(ext)) {
          mdat_access.add(extent_access);
        } else if (is_physical_type(ext)) {
          phys_access.add(extent_access);
        }
      }
      oss << "\n  " << src << ": "
          << cache_access_stats_printer_t{seconds, trans_access}
          << "\n    data"
          << cache_access_stats_printer_t{seconds, data_access}
          << "\n    mdat"
          << cache_access_stats_printer_t{seconds, mdat_access}
          << "\n    phys"
          << cache_access_stats_printer_t{seconds, phys_access};
    }

    INFO("{}", oss.str());

    last_dirty_io_by_src_ext = stats.dirty_io_by_src_ext;
    last_trim_rewrites = stats.trim_rewrites;
    last_reclaim_rewrites = stats.reclaim_rewrites;
    last_promote_rewrites = stats.promote_rewrites;
    last_demote_rewrites = stats.demote_rewrites;
    last_cache_absent_by_src = stats.cache_absent_by_src;
    last_access_by_src_ext = stats.access_by_src_ext;
  }

  last_dirty_io = stats.dirty_io;
  last_access = stats.access;

  return ret;
}

}
