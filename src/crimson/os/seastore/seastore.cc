// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "seastore.h"

#include <algorithm>
#include <functional>
#include <string_view>

#include <boost/algorithm/string/trim.hpp>
#include <fmt/format.h>
#include <fmt/ostream.h>

#include <seastar/core/file.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/shared_mutex.hh>
#include <seastar/core/sleep.hh>

#include "common/JSONFormatter.h"
#include "common/safe_io.h"
#include "include/ceph_hash.h"
#include "include/stringify.h"
#include "include/uuid_fmt.h"
#include "os/Transaction.h"
#include "osd/osd_types_fmt.h"

#include "crimson/common/buffer_io.h"

#include "crimson/os/futurized_collection.h"

#include "crimson/os/seastore/backref_manager.h"
#include "crimson/os/seastore/async_cleaner.h"
#include "crimson/os/seastore/collection_manager/flat_collection_manager.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/fltree_onode_manager.h"
#include "crimson/os/seastore/omap_manager/btree/btree_omap_manager.h"
#include "crimson/os/seastore/onode_manager.h"
#include "crimson/os/seastore/object_data_handler.h"
#include "crimson/os/seastore/omap_manager/log/log_manager.h"

using crimson::common::local_conf;

template <> struct fmt::formatter<crimson::os::seastore::op_type_t>
  : fmt::formatter<std::string_view> {
  using op_type_t =  crimson::os::seastore::op_type_t;
  // parse is inherited from formatter<string_view>.
  template <typename FormatContext>
  auto format(op_type_t op, FormatContext& ctx) const {
    std::string_view name = "unknown";
    switch (op) {
      case op_type_t::DO_TRANSACTION:
      name = "do_transaction";
      break;
    case op_type_t::READ:
      name = "read";
      break;
    case op_type_t::GET_ATTR:
      name = "get_attr";
      break;
    case op_type_t::GET_ATTRS:
      name = "get_attrs";
      break;
    case op_type_t::STAT:
      name = "stat";
      break;
    case op_type_t::OMAP_GET_VALUES:
      name = "omap_get_values";
      break;
    case op_type_t::OMAP_ITERATE:
      name = "omap_iterate";
      break;
    case op_type_t::MAX:
      name = "unknown";
      break;
    }
    return formatter<string_view>::format(name, ctx);
  }
};

SET_SUBSYS(seastore);

namespace crimson::os::seastore {

using crimson::os::seastore::omap_manager::BtreeOMapManager;
using crimson::os::seastore::log_manager::LogManager;

class FileMDStore final : public SeaStore::MDStore {
  std::string root;
public:
  FileMDStore(const std::string& root) : root(root) {}

  write_meta_ret write_meta(
    const std::string& key, const std::string& value) final {
    std::string path = fmt::format("{}/{}", root, key);
    ceph::bufferlist bl;
    bl.append(value + "\n");
    return crimson::write_file(std::move(bl), path);
  }

  read_meta_ret read_meta(const std::string& key) final {
    std::string path = fmt::format("{}/{}", root, key);
    return seastar::file_exists(
      path
    ).then([path] (bool exist) {
      if (exist) {
	return crimson::read_file(path)
	  .then([] (auto tmp_buf) {
	    std::string v = {tmp_buf.get(), tmp_buf.size()};
	    std::size_t pos = v.find("\n");
	    std::string str = v.substr(0, pos);
	    return seastar::make_ready_future<std::optional<std::string>>(str);
	  });
      } else {
	return seastar::make_ready_future<std::optional<std::string>>(std::nullopt);
      }
    });
  }
};

using crimson::common::get_conf;

SeaStore::Shard::Shard(
  std::string root,
  Device* device,
  std::vector<Device*> &cache_devs,
  std::vector<Device*> &data_devs,
  bool is_test,
  uint32_t store_shard_nums,
  store_index_t store_index)
  :root(root),
   max_object_size(
     get_conf<uint64_t>("seastore_default_max_object_size")),
   is_test(is_test),
   throttler(
      get_conf<uint64_t>("seastore_max_concurrent_transactions")),
   store_index(store_index)
{
  batch_max_txns = get_conf<uint64_t>("seastore_batch_max_txns");
  batch_max_bytes = get_conf<Option::size_t>("seastore_batch_max_bytes");
  if (store_active = is_shard_store_active(store_index, store_shard_nums); !store_active) {
    LOG_PREFIX(SeaStore::Shard::Shard);
    INFO("store_index {} is out of range - inactivating this store shard, store_shard_nums {}", store_index, store_shard_nums);
  }

  ceph_assert(device);
  primary_device = &(device->get_sharded_device(store_index));
  for (auto &dev : cache_devs) {
    cache_devices.emplace_back(&(dev->get_sharded_device(store_index)));
  }
  for (auto &dev : data_devs) {
    data_devices.emplace_back(&(dev->get_sharded_device(store_index)));
  }

  register_metrics(store_index);
}

SeaStore::SeaStore(
  const std::string& root,
  MDStoreRef mdstore)
  : root(root),
    mdstore(std::move(mdstore))
{
  store_shard_nums = seastar::this_smp_shard_count();
}

SeaStore::~SeaStore() = default;

void SeaStore::Shard::register_metrics(store_index_t store_index)
{
  if(!store_active) {
    return;
  }
  namespace sm = seastar::metrics;
  using op_type_t = crimson::os::seastore::op_type_t;
  std::pair<op_type_t, sm::label_instance> labels_by_op_type[] = {
    {op_type_t::DO_TRANSACTION,   sm::label_instance("latency", "DO_TRANSACTION")},
    {op_type_t::READ,             sm::label_instance("latency", "READ")},
    {op_type_t::GET_ATTR,         sm::label_instance("latency", "GET_ATTR")},
    {op_type_t::GET_ATTRS,        sm::label_instance("latency", "GET_ATTRS")},
    {op_type_t::STAT,             sm::label_instance("latency", "STAT")},
    {op_type_t::OMAP_GET_VALUES,  sm::label_instance("latency", "OMAP_GET_VALUES")},
    {op_type_t::OMAP_ITERATE,     sm::label_instance("latency", "OMAP_ITERATE")},
  };

  for (auto& hist : stats.op_lat) {
    hist.buckets.resize(lat_hist_bounds_ms.size());
    for (std::size_t i = 0; i < lat_hist_bounds_ms.size(); ++i) {
      hist.buckets[i].upper_bound = lat_hist_bounds_ms[i];
      hist.buckets[i].count = 0;
    }
  }

  for (auto& [op_type, label] : labels_by_op_type) {
    auto desc = fmt::format("latency of seastore operation (optype={})",
                            op_type);
    metrics.add_group(
      "seastore",
      {
        sm::make_histogram(
          "op_lat", [this, op_type=op_type] {
            return get_latency(op_type);
          },
          sm::description(desc),
          {label, sm::label_instance("shard_store_index", std::to_string(store_index))}
        ),
      }
    );
  }

  stats.conflict_replays.buckets.resize(REPLAY_BUCKETS);
  for (std::size_t i = 0; i < REPLAY_BUCKETS; ++i) {
    stats.conflict_replays.buckets[i].upper_bound = i;
    stats.conflict_replays.buckets[i].count = 0;
  }
  metrics.add_group(
    "seastore",
    {
      sm::make_histogram(
        "conflict_replay_distribution",
        [this]() -> seastar::metrics::histogram& {
          return stats.conflict_replays;
        },
        sm::description("distribution of per-transaction conflict/replay counts "
                        "before commit, for user transactions submitted via "
                        "do_transaction (the reused-transaction / "
                        "with_repeat_trans_intr path); not all MUTATE transactions"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      )
    }
  );

  std::pair<txn_stage_t, sm::label_instance> labels_by_stage[] = {
    {txn_stage_t::THROTTLER_WAIT,        sm::label_instance("stage", "throttler_wait")},
    {txn_stage_t::BUILD,                 sm::label_instance("stage", "build")},
    {txn_stage_t::BUILD_GET_ONODE,       sm::label_instance("stage", "build_get_onode")},
    {txn_stage_t::SUBMIT_TOTAL,          sm::label_instance("stage", "submit_total")},
    {txn_stage_t::SUBMIT_RESERVE,        sm::label_instance("stage", "submit_reserve")},
    {txn_stage_t::SUBMIT_OOL_WRITE,      sm::label_instance("stage", "submit_ool_write")},
    {txn_stage_t::SUBMIT_LBA_UPDATE,     sm::label_instance("stage", "submit_lba_update")},
    {txn_stage_t::SUBMIT_PREPARE_ENTER,  sm::label_instance("stage", "submit_prepare_enter")},
    {txn_stage_t::SUBMIT_PREPARE_RECORD, sm::label_instance("stage", "submit_prepare_record")},
    {txn_stage_t::SUBMIT_JOURNAL,        sm::label_instance("stage", "submit_journal")},
  };
  // Three tiers of the same per-stage histograms
  std::pair<std::array<seastar::metrics::histogram, STAGE_MAX>*, const char*>
    tail_tiers[] = {
      {&stats.stage_lat,           "all"},
      {&stats.stage_lat_slow,      "slow"},
      {&stats.stage_lat_very_slow, "very_slow"},
    };
  for (auto& [arr_ptr, tail] : tail_tiers) {
    for (auto& [stage, label] : labels_by_stage) {
      auto idx = static_cast<std::size_t>(stage);
      auto& hist = (*arr_ptr)[idx];
      hist.buckets.resize(STAGE_LAT_BUCKETS_MS.size());
      for (std::size_t i = 0; i < STAGE_LAT_BUCKETS_MS.size(); ++i) {
        hist.buckets[i].upper_bound = STAGE_LAT_BUCKETS_MS[i];
        hist.buckets[i].count = 0;
      }
      metrics.add_group(
        "seastore",
        {
          sm::make_histogram(
            "do_transaction_stage_lat",
            [arr_ptr, idx]() -> seastar::metrics::histogram& {
              return (*arr_ptr)[idx];
            },
            sm::description("per-stage latency (milliseconds) of do_transaction"),
            {label,
             sm::label_instance("tail", tail),
             sm::label_instance("shard_store_index", std::to_string(store_index))}
          )
        }
      );
    }
  }

  metrics.add_group(
    "onode_tree",
    {
      sm::make_counter(
        "onode_lookups",
        [this] { return stats.onode_lookups; },
        sm::description("onode-tree find + insert search"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "onode_lookup_nodes",
        [this] { return stats.onode_lookup_nodes; },
        sm::description("nodes searched across onode-tree"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "onode_lookup_str_cmp_count",
        [this] { return stats.onode_str_cmp_count; },
        sm::description("ns/oid key comparisons during onode-tree ops"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "onode_inserts",
        [this] { return stats.onode_inserts; },
        sm::description("onode-tree key inserts"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "onode_updates",
        [this] { return stats.onode_updates; },
        sm::description("onode-tree value updates"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "onode_erases",
        [this] { return stats.onode_erases; },
        sm::description("onode-tree key erases"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_gauge(
        "onode_extents_delta",
        [this] { return stats.onode_extents_delta; },
        sm::description("net onode-tree extents added(+)/removed(-)"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );

  metrics.add_group(
    "seastore",
    {
      sm::make_gauge(
	"concurrent_transactions",
	[this] {
	  return throttler.get_current();
	},
  sm::description("transactions that are running inside seastore"),
  {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_gauge(
	"pending_transactions",
	[this] {
	  return throttler.get_pending();
	},
  sm::description("transactions waiting to get "
		        "through seastore's throttler"),
  {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "attr_inline",
        [this] { return stats.oi_inline; },
        sm::description("attributes stored in the onode's inline slot"),
        {sm::label_instance("shard_store_index", std::to_string(store_index)),
         sm::label_instance("attr", "oi")}
      ),
      sm::make_counter(
        "attr_overflow",
        [this] { return stats.oi_overflow; },
        sm::description("attributes too large for the inline slot, "
                        "stored in the xattr omap tree"),
        {sm::label_instance("shard_store_index", std::to_string(store_index)),
         sm::label_instance("attr", "oi")}
      ),
      sm::make_counter(
        "attr_inline",
        [this] { return stats.ss_inline; },
        sm::description("attributes stored in the onode's inline slot"),
        {sm::label_instance("shard_store_index", std::to_string(store_index)),
         sm::label_instance("attr", "ss")}
      ),
      sm::make_counter(
        "attr_overflow",
        [this] { return stats.ss_overflow; },
        sm::description("attributes too large for the inline slot, "
                        "stored in the xattr omap tree"),
        {sm::label_instance("shard_store_index", std::to_string(store_index)),
         sm::label_instance("attr", "ss")}
      )
    }
  );

  stats.xattr_tree_kv_size.buckets.resize(XATTR_KV_SIZE_BUCKETS.size());
  for (std::size_t i = 0; i < XATTR_KV_SIZE_BUCKETS.size(); ++i) {
    stats.xattr_tree_kv_size.buckets[i].upper_bound = XATTR_KV_SIZE_BUCKETS[i];
    stats.xattr_tree_kv_size.buckets[i].count = 0;
  }
  metrics.add_group(
    "seastore",
    {
      sm::make_counter(
        "xattr_set_ops",
        [this] { return stats.xattr_set_ops; },
        sm::description("setattr and setattrs transaction ops, "
                        "counted again on a conflict replay"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "xattr_rm_ops",
        [this] { return stats.xattr_rm_ops; },
        sm::description("rmattr and rmattrs transaction ops, "
                        "counted again on a conflict replay"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "xattr_change_count",
        [this] { return stats.xattr_change_count; },
        sm::description("setattr, setattrs, rmattr and rmattrs ops that "
                        "completed; the count of xattr_change_usec "
                        "(like the classic chgattr_lat)"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "xattr_change_usec",
        [this] { return stats.xattr_change_usec; },
        sm::description("total time (microseconds) to apply setattr, "
                        "setattrs, rmattr and rmattrs ops in the transaction "
                        "build, including waits for extent reads"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "xattr_tree_set_records",
        [this] { return stats.xattr_tree_set_records; },
        sm::description("attributes written to the xattr omap tree "
                        "(not the inline OI and SnapSet)"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_counter(
        "xattr_tree_set_bytes",
        [this] { return stats.xattr_tree_set_bytes; },
        sm::description("key + value bytes written to the xattr omap tree"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_histogram(
        "xattr_tree_kv_size",
        [this]() -> seastar::metrics::histogram& {
          return stats.xattr_tree_kv_size;
        },
        sm::description("size (bytes) of key + value of each attribute "
                        "written to the xattr omap tree"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );

  stats.batch_txns.buckets.resize(BATCH_TXNS_BUCKETS.size());
  for (std::size_t i = 0; i < BATCH_TXNS_BUCKETS.size(); ++i) {
    stats.batch_txns.buckets[i].upper_bound = BATCH_TXNS_BUCKETS[i];
    stats.batch_txns.buckets[i].count = 0;
  }
  stats.batch_bytes.buckets.resize(BATCH_BYTES_BUCKETS.size());
  for (std::size_t i = 0; i < BATCH_BYTES_BUCKETS.size(); ++i) {
    stats.batch_bytes.buckets[i].upper_bound = BATCH_BYTES_BUCKETS[i];
    stats.batch_bytes.buckets[i].count = 0;
  }
  metrics.add_group(
    "seastore",
    {
      sm::make_histogram(
        "batch_txns",
        [this]() -> seastar::metrics::histogram& {
          return stats.batch_txns;
        },
        sm::description("number of client transactions merged into each "
                        "batch committed by the shard (sample_count is the "
                        "number of batches, sample_sum the transactions)"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
      sm::make_histogram(
        "batch_bytes",
        [this]() -> seastar::metrics::histogram& {
          return stats.batch_bytes;
        },
        sm::description("encoded size (bytes) of each batch committed by "
                        "the shard"),
        {sm::label_instance("shard_store_index", std::to_string(store_index))}
      ),
    }
  );
}

seastar::future<> SeaStore::get_shard_nums(Device &device)
{
  LOG_PREFIX(SeaStore::get_shard_nums);
  auto tuple = co_await read_meta("mkfs_done");
  auto [done, value] = tuple;
  if (done == -1) {
    INFO("seastore not mkfs yet");
    store_shard_nums = seastar::this_smp_shard_count();
    co_return;
  } else {
    INFO("seastore mkfs done");
    auto shard_nums = co_await device.get_shard_nums(
      ).handle_error(
        crimson::ct_error::assert_all(
          "Invalid error in device.get_shard_nums"
      ));
    INFO("seastore shard nums {}", shard_nums);
    store_shard_nums = shard_nums;
    if (crimson::common::get_conf<bool>(
      "seastore_require_partition_count_match_reactor_count")) {
      INFO("seastore doesn't allow shard change");
      if (store_shard_nums != seastar::this_smp_shard_count()) {
        INFO("seastore shards {} do not match seastar::smp {}",
          store_shard_nums, seastar::this_smp_shard_count());
        ceph_abort_msg("seastore_require_partition_count_match_reactor_count"
                       " is true, seastore shards do not match seastar::smp");
      }
    }
    co_return;
  }
}

seastar::future<> SeaStore::shard_stores_start(bool is_test)
{
  LOG_PREFIX(SeaStore::shard_stores_start);
  auto num_shard_services =
    (store_shard_nums + seastar::this_smp_shard_count() - 1 ) /
      seastar::this_smp_shard_count();
  INFO("store_shard_nums={} seastar::smp={}, num_shard_services={}, "
    "cache_devices: {}, data_devices: {}",
    store_shard_nums, seastar::this_smp_shard_count(), num_shard_services,
    cache_devices.size(), data_devices.size());

  std::vector<Device*> cache_devs;
  for (auto &dev : cache_devices) {
    cache_devs.emplace_back(dev.get());
  }
  std::vector<Device*> data_devs;
  for (auto &dev : data_devices) {
    data_devs.emplace_back(dev.get());
  }
  return shard_stores.start(
    num_shard_services,
    root,
    primary_device,
    cache_devs,
    data_devs,
    is_test,
    store_shard_nums);
}

seastar::future<> SeaStore::shard_stores_stop()
{
  LOG_PREFIX(SeaStore::shard_stores_stop);
  INFO("stopping shard stores");
  return shard_stores.stop();
}

// seastore_spdk_transport_id names a single NVMe namespace and the device
// factories ignore the device path while it is set, so every device would be
// opened on that same namespace. Refuse a second device rather than let it
// alias, and overwrite, the first one.
static void check_spdk_single_device(std::size_t existing_devices)
{
  if (existing_devices > 0 &&
      !get_conf<std::string>("seastore_spdk_transport_id").empty()) {
    throw std::invalid_argument(
      "seastore_spdk_transport_id is set: SPDK supports a single device, "
      "secondary devices are not supported");
  }
}

seastar::future<> SeaStore::create_cache_device(
  std::string &cache_dev_path,
  device_type_t dtype,
  backend_type_t btype)
{
  check_spdk_single_device(cache_devices.size() + data_devices.size());
  co_await seastar::make_directory(cache_dev_path);
  std::string path = fmt::format("{}/block", cache_dev_path);
  DeviceRef cache_dev = co_await Device::make_device(path, dtype, btype, 0);
  ceph_assert(cache_dev);
  auto *p_cache_dev = cache_dev.get();
  cache_devices.emplace_back(std::move(cache_dev));
  co_await get_shard_nums(*p_cache_dev);
  co_await p_cache_dev->start(store_shard_nums);
  primary_device = p_cache_dev;
}

seastar::future<> SeaStore::start_cache_devices()
{
  LOG_PREFIX(SeaStore::start_cache_devices);
  std::string type = get_conf<std::string>("seastore_cache_device_type");
  device_type_t dtype = string_to_device_type(type);
  assert(dtype == device_type_t::SSD);
  type = get_conf<std::string>("seastore_cache_backend_type");
  auto btype = string_to_backend_type(type);
  INFO("cache device type: {}, cache backend type: {}", dtype, btype);

  using crimson::common::get_conf;
  auto cache_dev_path = fmt::format("{}/{}", root, CACHE_DEV_PREFIX);
  bool cache_exists = co_await seastar::file_exists(cache_dev_path);
  if (cache_exists) {
    // initialize cache devices
    seastar::file rdir = co_await seastar::open_directory(cache_dev_path);
    auto lister = rdir.experimental_list_directory();
    while (auto de = co_await lister()) {
      auto& entry = *de;
      DEBUG("found for cache devices: {}", entry.name);
      auto p = parse_device_id(entry.name, 0);
      if (!p) {
        continue;
      }
      device_id_t id = *p;
      std::string path = fmt::format("{}/{}", cache_dev_path, entry.name);
      check_spdk_single_device(cache_devices.size() + data_devices.size());
      DeviceRef cache_dev = co_await Device::make_device(
        path, dtype, btype, id);
      ceph_assert(cache_dev);
      auto *p_cache_dev = cache_dev.get();
      cache_devices.emplace_back(std::move(cache_dev));
      co_await get_shard_nums(*p_cache_dev);
      co_await p_cache_dev->start(store_shard_nums);
      if (id == 0) {
        ceph_assert(!primary_device);
        primary_device = p_cache_dev;
      }
    }
  }
  if (!cache_exists && crimson::common::get_conf<bool>(
        "seastore_lbc_test_stress")) {
    // lbc test workload enabled while no secondary devices indicated, create one
    co_await create_cache_device(cache_dev_path, dtype, btype);
  }
}

seastar::future<> SeaStore::create_data_device(
  device_type_t dtype,
  backend_type_t btype)
{
  std::string path = fmt::format("{}/block", root);
  check_spdk_single_device(cache_devices.size() + data_devices.size());
  DeviceRef data_dev = co_await Device::make_device(
    path, dtype, btype, cache_devices.size());
  ceph_assert(data_dev);
  auto *p_data_dev = data_dev.get();
  data_devices.emplace_back(std::move(data_dev));
  co_await get_shard_nums(*p_data_dev);
  co_await p_data_dev->start(store_shard_nums);
  if (cache_devices.empty()) {
    ceph_assert(!primary_device);
    primary_device = p_data_dev;
  }
}

seastar::future<> SeaStore::start_data_devices()
{
  LOG_PREFIX(SeaStore::start_data_devices);
  auto type = get_conf<std::string>("seastore_data_device_type");
  auto dtype = string_to_device_type(type);
  type = get_conf<std::string>("seastore_data_backend_type");
  auto btype = string_to_backend_type(type);
  INFO("data device type: {}, data backend type: {}", dtype, btype);
  seastar::file rdir = co_await seastar::open_directory(root);
  auto lister = rdir.experimental_list_directory();
  while (auto de = co_await lister()) {
    auto& entry = *de;
    DEBUG("found for data devices: {}", entry.name);
    std::string path = fmt::format("{}/{}", root, entry.name);
    auto type = co_await seastar::file_type(path);
    if (!type ||
        (type != seastar::directory_entry_type::link &&
         type != seastar::directory_entry_type::regular)) {
      continue;
    }
    auto p = parse_device_id(entry.name, cache_devices.size());
    if (!p) {
      continue;
    }
    device_id_t id = *p;
    check_spdk_single_device(cache_devices.size() + data_devices.size());
    DeviceRef data_dev = co_await Device::make_device(
      path, dtype, btype, id);
    ceph_assert(data_dev);
    auto *p_data_dev = data_dev.get();
    data_devices.emplace_back(std::move(data_dev));
    co_await get_shard_nums(*p_data_dev);
    co_await p_data_dev->start(store_shard_nums);
    if (id == 0) {
      ceph_assert(!primary_device);
      primary_device = p_data_dev;
    }
  }
  co_await rdir.close();

  if (data_devices.empty()) {
    WARN("Can't find any data devices, creating one");
    // no data device is pointed before the OSD boots, create one
    co_await create_data_device(dtype, btype);
  }
}

seastar::future<uint32_t> SeaStore::start()
{
  LOG_PREFIX(SeaStore::start);
  INFO("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
#ifndef NDEBUG
  bool is_test = true;
#else
  bool is_test = false;
#endif
  ceph_assert(root != "");
  co_await start_cache_devices();
  // initialize data devices
  co_await start_data_devices();

  co_await shard_stores_start(is_test);
  INFO("done");
  co_return store_shard_nums;
}

seastar::future<> SeaStore::test_start(
  Device* device,
  std::vector<DeviceRef> &&cdevs,
  std::vector<DeviceRef> &&ddevs)
{
  LOG_PREFIX(SeaStore::test_start);
  INFO("...");

  ceph_assert(device);
  ceph_assert(root == "");
  primary_device = device;
  cache_devices = std::move(cdevs);
  data_devices = std::move(ddevs);

  std::vector<Device*> cache_devs;
  for (auto &dev : cache_devices) {
    cache_devs.emplace_back(dev.get());
  }
  std::vector<Device*> data_devs;
  for (auto &dev : data_devices) {
    data_devs.emplace_back(dev.get());
  }
  co_await shard_stores.start_single(
    1,
    root,
    primary_device,
    cache_devs,
    data_devs,
    true,
    seastar::this_smp_shard_count());
  INFO("done");
}

seastar::future<> SeaStore::stop()
{
  LOG_PREFIX(SeaStore::stop);
  INFO("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  for (auto& cache_dev : cache_devices) {
    co_await cache_dev->stop();
  }
  for (auto& data_dev : data_devices) {
    co_await data_dev->stop();
  }
  co_await shard_stores_stop();
  INFO("done");
}

SeaStore::mount_ertr::future<> SeaStore::test_mount()
{
  LOG_PREFIX(SeaStore::test_mount);
  INFO("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  co_await seastar::do_for_each(shard_stores.local().mshard_stores, [](auto& mshard_store) {
    return mshard_store->mount_managers();
  });
  INFO("done");
}

void SeaStore::Shard::validate_devices() {
  magic_t magic = primary_device->get_magic();
  auto &cache_dev_specs = data_devices.front()->get_cache_devices();
  ceph_assert(cache_devices.size() == cache_dev_specs.size());
  std::set<device_id_t> cid_set;
  for (auto &dev : cache_devices) {
    ceph_assert(magic == dev->get_magic());
    ceph_assert(cache_dev_specs.count(dev->get_device_id()) > 0);
    cid_set.emplace(dev->get_device_id());
  }
  ceph_assert(cid_set.size() == cache_devices.size());
  std::set<device_id_t> id_set;
  for (auto &dev : data_devices) {
    ceph_assert(magic == dev->get_magic());
    auto &dev_specs = dev->get_data_devices();
    ceph_assert(data_devices.size() == dev_specs.size());
    ceph_assert(dev_specs.count(dev->get_device_id()) > 0);
    id_set.emplace(dev->get_device_id());
  }
  ceph_assert(id_set.size() == data_devices.size());
}

Device::access_ertr::future<> SeaStore::_mount()
{
  LOG_PREFIX(SeaStore::mount);
  INFO("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  for (auto &device : data_devices) {
    co_await device->mount();
    {
      auto block_size = device->get_sharded_device(0).get_block_size();
      ceph_assertf(block_size >= laddr_t::UNIT_SIZE,
                   "seastore requires a device block size of at least %u bytes, "
                   "but the primary device at '%s/block' reports block_size=%u; "
                   "use a device whose logical block size is >= %u bytes",
                   laddr_t::UNIT_SIZE, root.c_str(), block_size,
                   laddr_t::UNIT_SIZE);
    }
  }

  for (auto& device : cache_devices) {
    co_await device->mount();
    auto block_size = device->get_sharded_device(0).get_block_size();
    ceph_assertf(block_size >= laddr_t::UNIT_SIZE,
                 "seastore requires a device block size of at least %u bytes, "
                 "but the secondary device at '%s' reports block_size=%u; "
                 "use a device whose logical block size is >= %u bytes",
                 laddr_t::UNIT_SIZE, device->get_device_path().c_str(),
                 block_size, laddr_t::UNIT_SIZE);
  }
  co_await shard_stores.invoke_on_all([](auto &local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
      return mshard_store->mount_managers();
    });
  });
  INFO("done");
}

seastar::future<> SeaStore::Shard::mount_managers()
{
  LOG_PREFIX(SeaStore::mount_managers);
  if(!store_active) {
    co_return;
  }
  INFO("start");
  validate_devices();
  init_managers();
  co_await transaction_manager->mount(
  ).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error in mount_managers"
  ));
}

seastar::future<> SeaStore::umount()
{
  LOG_PREFIX(SeaStore::umount);
  INFO("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  co_await shard_stores.invoke_on_all([](auto &local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
      return mshard_store->umount().handle_error(
        crimson::ct_error::assert_all(
          "Invalid error in shard_store->umount"
      ));
    });
  });
  INFO("done");
}

base_ertr::future<> SeaStore::Shard::umount()
{
  LOG_PREFIX(SeaStoreS::umount);
  if(!store_active) {
    co_return;
  }
  if (batch_in_flight) {
    // Wait for the submitted transactions to commit: batch_in_flight is
    // set as long as any are queued or being committed.
    // This must precede TransactionManager::close(): it first stops the
    // background processes, which a pending transaction might wait on
    // (e.g. for space reservation), and closing the journal with a record
    // write outstanding asserts in RecordSubmitter::close().
    INFO("waiting for the in-flight transactions ({} still queued)",
         pending_txns.size());
    while (batch_in_flight) {
      co_await seastar::sleep(std::chrono::milliseconds(10));
    }
    INFO("in-flight transactions committed");
  }
  if (transaction_manager) {
    co_await transaction_manager->close();
  }
  for (auto& cache_dev : cache_devices) {
    co_await cache_dev->close();
  }
  for (auto &data_dev : data_devices) {
    co_await data_dev->close();
  }
  transaction_manager.reset();
  collection_manager.reset();
  onode_manager.reset();
}

seastar::future<> SeaStore::Shard::do_gc()
{
  LOG_PREFIX(SeaStore::Shard::do_gc);
  if (!store_active || !transaction_manager) {
    co_return;
  }
  auto *epm = transaction_manager->get_epm();
  INFO("stopping background and running cleaner...");
  co_await epm->stop_background();
  co_await epm->run_cleaner_until_done();
  INFO("done");
}

seastar::future<> SeaStore::do_gc()
{
  LOG_PREFIX(SeaStore::do_gc);
  INFO("...");
  co_await shard_stores.invoke_on_all([](auto &local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
      return mshard_store->do_gc();
    });
  });
  INFO("done");
}

seastar::future<> SeaStore::write_fsid(uuid_d new_osd_fsid)
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  LOG_PREFIX(SeaStore::write_fsid);
  auto [ret, fsid] = co_await read_meta("fsid");
  std::string str_fsid = stringify(new_osd_fsid);
  if (ret == -1) {
    co_return co_await write_meta("fsid", stringify(new_osd_fsid));
  } else if (ret == 0 && fsid != str_fsid) {
    ERROR("on-disk fsid {} != provided {}",
          fsid, stringify(new_osd_fsid));
    throw std::runtime_error("store fsid error");
  };
}

TransactionManager::alloc_extent_ertr::future<>
SeaStore::Shard::mkfs_managers()
{
  LOG_PREFIX(SeaStoreS::mkfs_managers);
  INFO("...");
  if(!store_active) {
    co_return;
  }
  init_managers();
  co_await transaction_manager->mkfs();
  init_managers();
  co_await transaction_manager->mount();
  ++(shard_stats.io_num);
  ++(shard_stats.pending_io_num);
  // For TM::submit_transaction()
  ++(shard_stats.processing_inlock_io_num);
  TransactionRef t = transaction_manager->create_transaction(
    Transaction::src_t::MUTATE, "mkfs_seastore", CACHE_HINT_TOUCH);
   co_await with_repeat_trans_intr(*t,
    seastar::coroutine::lambda([&](auto &tr) -> TransactionManager::alloc_extent_iertr::future<> {
    ++(shard_stats.repeat_io_num);
    DEBUGT("...", tr);
    co_await onode_manager->mkfs(tr);
    auto coll_root = co_await collection_manager->mkfs(tr);
    transaction_manager->write_collection_root(tr, coll_root);
    co_await transaction_manager->submit_transaction(tr);
  }));
  assert(shard_stats.pending_io_num);
  --(shard_stats.pending_io_num);
   // XXX: it's wrong to assume no failure
  --(shard_stats.processing_postlock_io_num);
}

SeaStore::mkfs_ertr::future<> SeaStore::test_mkfs(uuid_d new_osd_fsid)
{
  LOG_PREFIX(SeaStore::test_mkfs);
  INFO("uuid={} ...", new_osd_fsid);

  ceph_assert(seastar::this_shard_id() == primary_core);
  // todo: read_meta to return errorator
  auto [done, value] = co_await read_meta("mkfs_done");
  if (done == 0) {
    ERROR("failed");
    co_return;
  }
  co_await shard_stores.local().mshard_stores[0]->mkfs_managers().handle_error(
    crimson::ct_error::assert_all("Invalid error in SeaStore::mkfs"));
  co_await prepare_meta(new_osd_fsid);
  INFO("done");
}

seastar::future<> SeaStore::prepare_meta(uuid_d new_osd_fsid)
{
  LOG_PREFIX(SeaStore::prepare_meta);
  ceph_assert(seastar::this_shard_id() == primary_core);
  co_await write_fsid(new_osd_fsid);
  // todo: read_meta to return errorator
  auto [ret, type] = co_await read_meta("type");
  if (ret == 0 && type == "seastore") {
    co_return;
  } else if (ret == 0 && type != "seastore") {
    ERROR("expected seastore, but type is {}", type);
    throw std::runtime_error("store type error");
  } else {
    co_await write_meta("type", "seastore");
  }
  co_await write_meta("mkfs_done", "yes");
}

Device::access_ertr::future<> SeaStore::_mkfs(uuid_d new_osd_fsid)
{
  LOG_PREFIX(SeaStore::_mkfs);
  DEBUG("uuid={}, root={} ...", new_osd_fsid, root);
  ceph_assert(seastar::this_shard_id() == primary_core);
  // todo: read_meta to return errorator
  auto [done, value] = co_await read_meta("mkfs_done");
  if (done == 0) {
    DEBUG("mkfs_done exists, Skipping mkfs");
    co_return;
  }
  DEBUG("mkfs_done does not exist, starting mkfs");
  ceph_assert(!root.empty());

  device_set_t cds;
  magic_t magic = (magic_t)std::rand();
  for (auto &dev : cache_devices) {
    auto dtype = dev->get_device_type();
    auto btype = dev->get_backend_type();
    assert(dtype == device_type_t::SSD);
    auto id = dev->get_device_id();
    cds.emplace((device_id_t)id,
                device_spec_t{magic, dtype, btype, (device_id_t)id});
    co_await dev->mkfs(
      device_config_t::create_cache(new_osd_fsid, id, dtype, btype, magic));
  }

  device_set_t dds;
  for (auto &dev : data_devices) {
    device_id_t id = dev->get_device_id();
    device_type_t dtype = dev->get_device_type();
    backend_type_t btype = dev->get_backend_type();
    dds.emplace(id, device_spec_t{magic, dtype, btype, id});
  }
  for (auto &dev : data_devices) {
    device_id_t id = dev->get_device_id();
    device_type_t d_type = dev->get_device_type();
    backend_type_t b_type = dev->get_backend_type();
    assert(b_type != backend_type_t::NONE);
    DEBUG("creating primary device");
    co_await dev->mkfs(
      device_config_t::create_data(
        new_osd_fsid, id, d_type, b_type, cds, dds, magic));
  }

  DEBUG("mounting {} cache_devices", cache_devices.size());
  for (auto& dev : cache_devices) {
      co_await dev->mount();
  }
  DEBUG("mounting {} data_devices", data_devices.size());
  for (auto &dev : data_devices) {
    co_await dev->mount();
  }
  DEBUG("mkfs managers");
  co_await shard_stores.invoke_on_all([] (auto &local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
      return mshard_store->mkfs_managers().handle_error(
        crimson::ct_error::assert_all("Invalid error in SeaStoreS::mkfs_managers"));
    });
  });
  co_await prepare_meta(new_osd_fsid);
  co_await umount();
  INFO("done");
}

using coll_core_t = SeaStore::coll_core_t;
seastar::future<std::vector<coll_core_t>>
SeaStore::list_collections()
{
  LOG_PREFIX(SeaStore::list_collections);
  DEBUG("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  return shard_stores.map_reduce0(
    [](auto& local_store) {
    // For each local store, collect all collections from its mshard_stores
    return seastar::map_reduce(
      local_store.mshard_stores.begin(),
      local_store.mshard_stores.end(),
      [](auto& mshard_store) {
        return mshard_store->list_collections();
      },
      std::vector<coll_core_t>(),
      [](auto&& merged, auto&& result) {
        merged.insert(merged.end(), result.begin(), result.end());
        return std::move(merged);
      }
    );
    },
    std::vector<coll_core_t>(),
    [](auto&& total, auto&& shard_result) {
      total.insert(total.end(), shard_result.begin(), shard_result.end());
      return std::move(total);
    }
  ).then([FNAME](auto all_collections) {
    DEBUG("got {} collections", all_collections.size());
    return seastar::make_ready_future<std::vector<coll_core_t>>(std::move(all_collections));
  });
}

seastar::future<store_statfs_t> SeaStore::Shard::stat() const
{
  if(!store_active) {
    return seastar::make_ready_future<store_statfs_t>(store_statfs_t());
  }
  LOG_PREFIX(SeaStoreS::stat);
  auto ss = transaction_manager->store_stat();
  DEBUG("stat={}", ss);
  return seastar::make_ready_future<store_statfs_t>(ss);
}

seastar::future<store_statfs_t> SeaStore::stat() const
{
  LOG_PREFIX(SeaStore::stat);
  DEBUG("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  return shard_stores.map_reduce0(
    [](auto& local_store) {
        return seastar::map_reduce(
            local_store.mshard_stores.begin(),
            local_store.mshard_stores.end(),
            [](auto& mshard_store) { return mshard_store->stat(); },
            store_statfs_t(),
            [](auto&& ss, auto&& ret) {
                ss.add(ret);
                return std::move(ss);
            }
        );
    },
    store_statfs_t(),
    [](auto&& total_stats, auto&& shard_stats) {
        total_stats.add(shard_stats);
        return std::move(total_stats);
    }
  ).then([FNAME](auto final_stats) {
    DEBUG("done, stat={}", final_stats);
    return seastar::make_ready_future<store_statfs_t>(std::move(final_stats));
  });
}

seastar::future<bool> SeaStore::is_any_shard_storage_full() const
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  return shard_stores.map_reduce0(
    [](auto& local_store) {
      return std::ranges::any_of(
        local_store.mshard_stores,
        [](auto& mshard_store) { return mshard_store->is_storage_full(); });
    },
    false,
    std::logical_or<bool>());
}

seastar::future<std::vector<store_statfs_t>> SeaStore::stat_by_shard() const
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  std::vector<store_statfs_t> ret;
  for (uint32_t i = 0; i < store_shard_nums; ++i) {
    const auto store_index = i / seastar::this_smp_shard_count();
    auto st = co_await seastar::smp::submit_to(
      i % seastar::this_smp_shard_count(),
      [this, store_index] {
        return shard_stores.local().mshard_stores.at(store_index)->stat();
      });
    ret.push_back(st);
  }
  co_return ret;
}

seastar::future<store_statfs_t> SeaStore::pool_statfs(int64_t pool_id) const
{
  LOG_PREFIX(SeaStore::pool_statfs);
  DEBUG("pool_id={} ...", pool_id);
  ceph_assert(seastar::this_shard_id() == primary_core);
  //TODO
  return SeaStore::stat(
  ).then([FNAME, pool_id](store_statfs_t ss) {
    DEBUG("done, pool_id={}, ret={}", pool_id, ss);
    return seastar::make_ready_future<store_statfs_t>(std::move(ss));
  });
}

seastar::future<> SeaStore::report_stats()
{
  LOG_PREFIX(SeaStore::report_stats);
  DEBUG("...");

  ceph_assert(seastar::this_shard_id() == primary_core);
  shard_device_stats.resize(store_shard_nums);
  shard_io_stats.resize(store_shard_nums);
  shard_cache_stats.resize(store_shard_nums);
  return shard_stores.invoke_on_all([this](auto& local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [this](auto& mshard_store) {
      bool report_detail = false;
      double seconds = 0;
      if (seastar::this_shard_id() == 0 && mshard_store->get_store_index() == 0) {
        // avoid too verbose logs, only report detail in a particular shard
        report_detail = true;
        seconds = mshard_store->reset_report_interval();
      }
      shard_device_stats[seastar::this_shard_id() + seastar::this_smp_shard_count() * mshard_store->get_store_index()] =
        mshard_store->get_device_stats(report_detail, seconds);
      shard_io_stats[seastar::this_shard_id() + seastar::this_smp_shard_count() * mshard_store->get_store_index()] =
        mshard_store->get_io_stats(report_detail, seconds);
      shard_cache_stats[seastar::this_shard_id() + seastar::this_smp_shard_count() * mshard_store->get_store_index()] =
        mshard_store->get_cache_stats(report_detail, seconds);
    });
  }).then([this, FNAME] {
    auto now = seastar::lowres_clock::now();
    if (last_tp == seastar::lowres_clock::time_point::min()) {
      last_tp = now;
      return seastar::now();
    }
    std::chrono::duration<double> duration_d = now - last_tp;
    double seconds = duration_d.count();
    last_tp = now;

    device_stats_t device_total = {};
    for (const auto &s : shard_device_stats) {
      device_total.add(s);
    }
    constexpr const char* dfmt = "{:.2f}";
    auto device_total_num_io = static_cast<double>(device_total.num_io);

    std::ostringstream oss_iops;
    auto iops = device_total.num_io/seconds;
    oss_iops << "device IOPS: "
             << fmt::format(dfmt, iops)
             << " "
             << fmt::format(dfmt, iops/seastar::this_smp_shard_count())
             << "(";

    std::ostringstream oss_bd;
    auto bd_mb = device_total.total_bytes/seconds/(1<<20);
    oss_bd << "device bandwidth(MiB): "
           << fmt::format(dfmt, bd_mb)
           << " "
           << fmt::format(dfmt, bd_mb/seastar::this_smp_shard_count())
           << "(";

    for (const auto &s : shard_device_stats) {
      oss_iops << fmt::format(dfmt, s.num_io/seconds) << ",";
      oss_bd << fmt::format(dfmt, s.total_bytes/seconds/(1<<20)) << ",";
    }
    oss_iops << ")";
    oss_bd << ")";

    INFO("{}", oss_iops.str());
    INFO("{}", oss_bd.str());
    INFO("device IO depth per writer: {:.2f}",
         device_total.total_depth/device_total_num_io);
    INFO("device bytes per write: {:.2f}",
         device_total.total_bytes/device_total_num_io);

    shard_stats_t io_total = {};
    for (const auto &s : shard_io_stats) {
      io_total.add(s);
    }
    INFO("trans IOPS: {:.2f},{:.2f},{:.2f},{:.2f} per-shard: {:.2f},{:.2f},{:.2f},{:.2f}",
         io_total.io_num/seconds,
         io_total.read_num/seconds,
         io_total.get_bg_num()/seconds,
         io_total.flush_num/seconds,
         io_total.io_num/seconds/seastar::this_smp_shard_count(),
         io_total.read_num/seconds/seastar::this_smp_shard_count(),
         io_total.get_bg_num()/seconds/seastar::this_smp_shard_count(),
         io_total.flush_num/seconds/seastar::this_smp_shard_count());
    auto calc_conflicts = [](uint64_t ios, uint64_t repeats) {
      return (double)(repeats-ios)/ios;
    };
    INFO("trans conflicts: {:.2f},{:.2f},{:.2f}",
         calc_conflicts(io_total.io_num, io_total.repeat_io_num),
         calc_conflicts(io_total.read_num, io_total.repeat_read_num),
         calc_conflicts(io_total.get_bg_num(), io_total.get_repeat_bg_num()));
    INFO("trans outstanding: {},{},{},{} "
         "per-shard: {:.2f}({:.2f},{:.2f},{:.2f},{:.2f}),{:.2f},{:.2f},{:.2f}",
         io_total.pending_io_num,
         io_total.pending_read_num,
         io_total.pending_bg_num,
         io_total.pending_flush_num,
         (double)io_total.pending_io_num/seastar::this_smp_shard_count(),
         (double)io_total.starting_io_num/seastar::this_smp_shard_count(),
         (double)io_total.waiting_throttler_io_num/seastar::this_smp_shard_count(),
         (double)io_total.processing_inlock_io_num/seastar::this_smp_shard_count(),
         (double)io_total.processing_postlock_io_num/seastar::this_smp_shard_count(),
         (double)io_total.pending_read_num/seastar::this_smp_shard_count(),
         (double)io_total.pending_bg_num/seastar::this_smp_shard_count(),
         (double)io_total.pending_flush_num/seastar::this_smp_shard_count());

    std::ostringstream oss_pending;
    for (const auto &s : shard_io_stats) {
      oss_pending << s.pending_io_num
                 << "(" << s.starting_io_num
                 << "," << s.waiting_throttler_io_num
                 << "," << s.processing_inlock_io_num
                 << "," << s.processing_postlock_io_num
                 << ") ";
    }
    INFO("details: {}", oss_pending.str());

    cache_stats_t cache_total = {};
    for (const auto& s : shard_cache_stats) {
      cache_total.add(s);
    }

    cache_size_stats_t queue_sizes_ps = cache_total.pinboard_sizes;
    queue_sizes_ps.divide_by(seastar::this_smp_shard_count());
    cache_io_stats_t queue_io_ps = cache_total.pinboard_io;
    queue_io_ps.divide_by(seastar::this_smp_shard_count());
    INFO("cache pinboard: total{} {}; per-shard: total{} {}",
         cache_total.pinboard_sizes,
         cache_io_stats_printer_t{seconds, cache_total.pinboard_io},
         queue_sizes_ps,
         cache_io_stats_printer_t{seconds, queue_io_ps});

    cache_size_stats_t dirty_sizes_ps = cache_total.dirty_sizes;
    dirty_sizes_ps.divide_by(seastar::this_smp_shard_count());
    dirty_io_stats_t dirty_io_ps = cache_total.dirty_io;
    dirty_io_ps.divide_by(seastar::this_smp_shard_count());
    INFO("cache dirty: total{} {}; per-shard: total{} {}",
         cache_total.dirty_sizes,
         dirty_io_stats_printer_t{seconds, cache_total.dirty_io},
         dirty_sizes_ps,
         dirty_io_stats_printer_t{seconds, dirty_io_ps});

    cache_access_stats_t access_ps = cache_total.access;
    access_ps.divide_by(seastar::this_smp_shard_count());
    INFO("cache_access: total{}; per-shard{}",
         cache_access_stats_printer_t{seconds, cache_total.access},
         cache_access_stats_printer_t{seconds, access_ps});

    return seastar::now();
  });
}

TransactionManager::read_extent_iertr::future<std::optional<unsigned>>
SeaStore::Shard::get_coll_bits(CollectionRef ch, Transaction &t) const
{
  auto coll_root = co_await transaction_manager->read_collection_root(t);
  auto colls = co_await collection_manager->list(coll_root, t);

  auto it = std::find_if(colls.begin(), colls.end(),
    [ch](const std::pair<coll_t, coll_info_t>& element) {
      return element.first == ch->get_cid();
  });

  if (it != colls.end()) {
    co_return it->second.split_bits;
  } else {
    co_return std::nullopt;
  }
}

col_obj_ranges_t
SeaStore::get_objs_range(const coll_t &cid, unsigned bits)
{
  col_obj_ranges_t obj_ranges;
  spg_t pgid;
  constexpr uint32_t MAX_HASH = std::numeric_limits<uint32_t>::max();
  const std::string_view MAX_NSPACE = "\xff";
  if (cid.is_pg(&pgid)) {
    obj_ranges.obj_begin.shard_id = pgid.shard;
    obj_ranges.temp_begin = obj_ranges.obj_begin;

    obj_ranges.obj_begin.hobj.pool = pgid.pool();
    obj_ranges.temp_begin.hobj.pool = -2ll - pgid.pool();

    obj_ranges.obj_end = obj_ranges.obj_begin;
    obj_ranges.temp_end = obj_ranges.temp_begin;

    uint32_t reverse_hash = hobject_t::_reverse_bits(pgid.ps());
    obj_ranges.obj_begin.hobj.set_bitwise_key_u32(reverse_hash);
    obj_ranges.temp_begin.hobj.set_bitwise_key_u32(reverse_hash);

    uint64_t end_hash = reverse_hash  + (1ull << (32 - bits));
    if (end_hash > MAX_HASH) {
      // make sure end hobj is even greater than the maximum possible hobj
      obj_ranges.obj_end.hobj.set_bitwise_key_u32(MAX_HASH);
      obj_ranges.temp_end.hobj.set_bitwise_key_u32(MAX_HASH);
      obj_ranges.obj_end.hobj.nspace = MAX_NSPACE;
    } else {
      obj_ranges.obj_end.hobj.set_bitwise_key_u32(end_hash);
      obj_ranges.temp_end.hobj.set_bitwise_key_u32(end_hash);
    }
  } else {
    obj_ranges.obj_begin.shard_id = shard_id_t::NO_SHARD;
    obj_ranges.obj_begin.hobj.pool = -1ull;

    obj_ranges.obj_end = obj_ranges.obj_begin;
    obj_ranges.obj_begin.hobj.set_bitwise_key_u32(0);
    obj_ranges.obj_end.hobj.set_bitwise_key_u32(MAX_HASH);
    obj_ranges.obj_end.hobj.nspace = MAX_NSPACE;
    // no separate temp section
    obj_ranges.temp_begin = obj_ranges.obj_end;
    obj_ranges.temp_end = obj_ranges.obj_end;
  }

  obj_ranges.obj_begin.generation = ghobject_t::NO_GEN;
  obj_ranges.obj_end.generation = ghobject_t::NO_GEN;
  obj_ranges.temp_begin.generation = ghobject_t::NO_GEN;
  obj_ranges.temp_end.generation = ghobject_t::NO_GEN;
  return obj_ranges;
}

static std::list<std::pair<ghobject_t, ghobject_t>>
get_ranges(CollectionRef ch,
           ghobject_t start,
           ghobject_t end,
           col_obj_ranges_t obj_ranges)
{
  ceph_assert(start <= end);
  std::list<std::pair<ghobject_t, ghobject_t>> ranges;
  if (start < obj_ranges.temp_end) {
    ranges.emplace_back(
      std::max(obj_ranges.temp_begin, start),
      std::min(obj_ranges.temp_end, end));
  }
  if (end > obj_ranges.obj_begin) {
    ranges.emplace_back(
      std::max(obj_ranges.obj_begin, start),
      std::min(obj_ranges.obj_end, end));
  }
  return ranges;
}

base_iertr::future<ghobject_t>
SeaStore::Shard::_get_listed_name(
  Transaction &t,
  const coll_t cid,
  ghobject_t listed) const
{
  LOG_PREFIX(SeaStoreS::_get_listed_name);
  // Without a locator key, the hash of an object is that of its name. Read
  // nothing for these, they are nearly all. This fails to see a key only if
  // the 32 bit hashes of the key and of the name are the same by chance.
  std::string hashed = listed.hobj.nspace;
  if (!hashed.empty()) {
    hashed += '\037';
  }
  hashed += listed.hobj.oid.name;
  if (listed.hobj.is_temp() ||
      ceph_str_hash_rjenkins(hashed.data(), hashed.length()) ==
        listed.hobj.get_hash()) {
    co_return listed;
  }
  auto onode = co_await onode_manager->get_onode(t, cid, listed
  ).handle_error_interruptible(
    base_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_get_listed_name: onode listed but "
      "not found"));
  auto bl = co_await _get_attr(t, *onode, OI_ATTR
  ).handle_error_interruptible(
    crimson::ct_error::enodata::handle([](auto) {
      return seastar::make_ready_future<ceph::bufferlist>();
    }),
    base_iertr::pass_further{});
  if (bl.length() == 0) {
    co_return listed;
  }
  try {
    const object_info_t oi(bl);
    auto named = listed;
    named.hobj.set_key(oi.soid.get_key());
    // or it is not the info of this object
    if (named.hobj == oi.soid) {
      listed = std::move(named);
    }
  } catch (const ceph::buffer::error &e) {
    WARNT("cannot decode the object info of {}: {}", t, listed, e.what());
  }
  co_return listed;
}

/*
 * A locator key takes the place of the name in the hash and in the order of
 * the objects. So the order of the onode tree is wrong only among objects that
 * have the same hash and namespace. These two are where they begin and end.
 */
static ghobject_t get_hash_begin(const ghobject_t &oid)
{
  return ghobject_t(
    oid.shard_id, oid.hobj.pool, oid.hobj.get_bitwise_key_u32(),
    oid.hobj.nspace, std::string(), snapid_t(0), 0);
}

static ghobject_t get_hash_end(const ghobject_t &oid)
{
  auto ret = get_hash_begin(oid);
  // there is no namespace between the two
  ret.hobj.nspace.push_back('\0');
  return ret;
}

OnodeManager::list_onodes_ret
SeaStore::Shard::_list_objects_by_name(
  Transaction &t,
  const coll_t cid,
  const ghobject_t start,
  const ghobject_t end,
  const uint64_t limit) const
{
  // So many objects have the same hash only if they have the same locator key.
  // Then the order of the tree is right, and to read them all for each call
  // would take too long.
  constexpr uint64_t max_same_hash = 1024;
  assert(!end.is_max());
  // the caller continues from the first object that it does not get
  const uint64_t wanted = std::max(limit, limit + 1);
  const auto end_hash = get_hash_begin(end);
  std::vector<ghobject_t> objects;
  auto pos = start;
  while (pos < end && objects.size() < wanted) {
    if (pos < end_hash && pos == get_hash_begin(pos)) {
      auto [listed, next] = co_await onode_manager->list_onodes(
        t, cid, pos, end_hash, wanted - objects.size());
      if (next.is_max()) {
        // this is the end of the tree
        pos = end;
      } else {
        // leave the objects of a hash that is not complete to the code below
        pos = get_hash_begin(next);
        std::erase_if(listed, [&pos](const auto &o) { return o >= pos; });
      }
      const auto num_sorted = objects.size();
      for (const auto &o : listed) {
        auto named = co_await _get_listed_name(t, cid, o);
        objects.push_back(std::move(named));
      }
      std::sort(objects.begin() + num_sorted, objects.end());
      if (pos >= end || objects.size() >= wanted) {
        break;
      }
    }

    // The objects of a single hash, of which some may be before start or
    // after end. The tree cannot tell which.
    const auto hash_end = get_hash_end(pos);
    auto [listed, next] = co_await onode_manager->list_onodes(
      t, cid, get_hash_begin(pos), hash_end, max_same_hash + 1);
    if (listed.size() <= max_same_hash) {
      const auto num_sorted = objects.size();
      for (const auto &o : listed) {
        auto named = co_await _get_listed_name(t, cid, o);
        if (named >= pos && named < end) {
          objects.push_back(std::move(named));
        }
      }
      std::sort(objects.begin() + num_sorted, objects.end());
      pos = hash_end;
      continue;
    }
    std::tie(listed, next) = co_await onode_manager->list_onodes(
      t, cid, pos, std::min(end, hash_end), wanted - objects.size());
    for (const auto &o : listed) {
      auto named = co_await _get_listed_name(t, cid, o);
      objects.push_back(std::move(named));
    }
    pos = next.is_max() ? end : next;
  }

  auto next = end;
  if (objects.size() > limit) {
    next = objects[limit];
    objects.resize(limit);
  }
  co_return OnodeManager::list_onodes_bare_ret{
    std::move(objects), std::move(next)};
}

seastar::future<std::tuple<std::vector<ghobject_t>, ghobject_t>>
SeaStore::Shard::list_objects(CollectionRef ch,
			      const ghobject_t& start,
			      const ghobject_t& end,
			      uint64_t limit,
			      uint32_t op_flags) const
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  ceph_assert(start <= end);
  using list_iertr = OnodeManager::list_onodes_iertr;
  using RetType = typename OnodeManager::list_onodes_bare_ret;
  return seastar::do_with(
    RetType(std::vector<ghobject_t>(), start),
    std::move(limit),
    [this, ch, start, end, op_flags](auto& ret, auto& limit) {
    return repeat_eagain([this, ch, start, end, max=limit, &limit, &ret,
			  op_flags] {
      ++(shard_stats.repeat_read_num);
      // drop what an attempt that hit a conflict has collected
      ret = RetType(std::vector<ghobject_t>(), start);
      limit = max;

      return transaction_manager->with_transaction_intr(
        Transaction::src_t::READ,
        "list_objects",
	op_flags,
        [this, ch, start, end, &limit, &ret](auto &t)
      {
        LOG_PREFIX(SeaStoreS::list_objects);
        DEBUGT("cid={} start={} end={} limit={} ...",
               t, ch->get_cid(), start, end, limit);
        return get_coll_bits(
          ch, t
	).si_then([FNAME, this, ch, &t, start, end, &limit, &ret](auto bits) {
          if (!bits) {
            DEBUGT("no bits, return none", t);
            return list_iertr::make_ready_future<
              OnodeManager::list_onodes_bare_ret
	      >(std::make_tuple(
		  std::vector<ghobject_t>(),
		  ghobject_t::get_max()));
          } else {
	    DEBUGT("bits={} ...", t, *bits);
            auto filter = SeaStore::get_objs_range(ch->get_cid(), *bits);
	    using list_iertr = OnodeManager::list_onodes_iertr;
	    using repeat_ret = list_iertr::future<seastar::stop_iteration>;
            return trans_intr::repeat(
              [this, FNAME, &t, &ret, &limit, end, ch,
	       filter, ranges = get_ranges(ch, start, end, filter)
	      ]() mutable -> repeat_ret {
		if (limit == 0 || ranges.empty()) {
		  return list_iertr::make_ready_future<
		    seastar::stop_iteration
		    >(seastar::stop_iteration::yes);
		}
		auto ite = ranges.begin();
		auto pstart = ite->first;
		auto pend = ite->second;
		ranges.pop_front();
		DEBUGT("pstart {}, pend {}, limit {} ...", t, pstart, pend, limit);
		auto listing = ch->get_cid().is_pg() ?
		  _list_objects_by_name(
		    t, ch->get_cid(), pstart, pend, limit) :
		  onode_manager->list_onodes(
		    t, ch->get_cid(), pstart, pend, limit);
		return std::move(listing).si_then([&limit, &ret, pend, &t, last=ranges.empty(), end, FNAME]
			  (auto &&_ret) mutable {
		  auto &next_objects = std::get<0>(_ret);
		  auto &ret_objects = std::get<0>(ret);
		  ret_objects.insert(
		    ret_objects.end(),
		    next_objects.begin(),
		    next_objects.end());
		  std::get<1>(ret) = std::get<1>(_ret);
		  assert(limit >= next_objects.size());
		  limit -= next_objects.size();
		  DEBUGT("got {} objects, left limit {}",
		    t, next_objects.size(), limit);
		  assert(limit == 0 ||
			 std::get<1>(ret) == pend ||
			 std::get<1>(ret) == ghobject_t::get_max());
		  if (last && std::get<1>(ret) == pend) {
		    std::get<1>(ret) = end;
		  }
		  return list_iertr::make_ready_future<
		    seastar::stop_iteration
		    >(seastar::stop_iteration::no);
		});
	      }
            ).si_then([&ret, FNAME] {
              DEBUG("got {} objects, next={}",
                    std::get<0>(ret).size(), std::get<1>(ret));
              return list_iertr::make_ready_future<
                OnodeManager::list_onodes_bare_ret>(std::move(ret));
            });
          }
        });
      }).safe_then([&ret](auto&& _ret) {
        ret = std::move(_ret);
      });
    }).safe_then([&ret] {
      return std::move(ret);
    }).handle_error(
      crimson::ct_error::assert_all(
        "Invalid error in SeaStoreS::list_objects"
      )
    );
  }).finally([this] {
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

seastar::future<CollectionRef>
SeaStore::Shard::create_new_collection(const coll_t& cid)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::create_new_collection);
  DEBUG("cid={}", cid);
  return seastar::make_ready_future<CollectionRef>(_get_collection(cid));
}

seastar::future<CollectionRef>
SeaStore::Shard::open_collection(const coll_t& cid)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::open_collection);
  DEBUG("cid={} ...", cid);
  return list_collections(
  ).then([cid, this, FNAME] (auto colls_cores) {
    if (auto found = std::find(colls_cores.begin(),
                               colls_cores.end(),
                               std::make_pair(cid, std::make_pair(seastar::this_shard_id(), store_index)));
      found != colls_cores.end()) {
      DEBUG("cid={} exists", cid);
      return seastar::make_ready_future<CollectionRef>(_get_collection(cid));
    } else {
      DEBUG("cid={} not exists", cid);
      return seastar::make_ready_future<CollectionRef>();
    }
  });
}

seastar::future<>
SeaStore::Shard::set_collection_opts(CollectionRef c,
                                        const pool_opts_t& opts)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::set_collection_opts);
  DEBUG("cid={}, opts={} not implemented", c->get_cid(), opts);
  //TODO
  return seastar::now();
}

seastar::future<std::vector<coll_core_t>>
SeaStore::Shard::list_collections()
{
  if(!store_active) {
    return seastar::make_ready_future<std::vector<coll_core_t>>();
  }
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  return seastar::do_with(
    std::vector<coll_core_t>(),
    [this](auto &ret) {
      return repeat_eagain([this, &ret] {
        ++(shard_stats.repeat_read_num);

        return transaction_manager->with_transaction_intr(
          Transaction::src_t::READ,
          "list_collections",
	  CACHE_HINT_TOUCH,
          [this, &ret](auto& t)
        {
          LOG_PREFIX(SeaStoreS::list_collections);
          DEBUGT("...", t);
          return transaction_manager->read_collection_root(t
          ).si_then([this, &t](auto coll_root) {
            return collection_manager->list(coll_root, t);
          }).si_then([this, &ret](auto colls) {
            ret.resize(colls.size());
            std::transform(
              colls.begin(), colls.end(), ret.begin(),
              [this](auto p) {
              return std::make_pair(p.first, std::make_pair(seastar::this_shard_id(), store_index));
            });
          });
        });
      }).safe_then([&ret] {
        return seastar::make_ready_future<std::vector<coll_core_t>>(ret);
      });
    }
  ).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::list_collections"
    )
  ).finally([this] {
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

base_iertr::future<ceph::bufferlist>
SeaStore::Shard::_read(
  Transaction& t,
  Onode& onode,
  uint64_t offset,
  std::size_t len,
  uint32_t op_flags)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::_read);
  size_t size = onode.get_layout().size;
  if (offset >= size) {
    DEBUGT("0x{:x}~0x{:x} onode-size=0x{:x} flags=0x{:x}, got none",
           t, offset, len, size, op_flags);
    return seastar::make_ready_future<ceph::bufferlist>();
  }

  DEBUGT("0x{:x}~0x{:x} onode-size=0x{:x} flags=0x{:x} ...",
         t, offset, len, size, op_flags);
  size_t corrected_len = (len == 0) ?
    size - offset :
    std::min(size - offset, len);

  return ObjectDataHandler(max_object_size).read(
    ObjectDataHandler::context_t{
      *transaction_manager,
      t,
      onode,
    },
    offset,
    corrected_len
  ).si_then([FNAME, &t](auto bl) {
    DEBUGT("got bl length=0x{:x}", t, bl.length());
    return bl;
  });
}

SeaStore::Shard::read_errorator::future<ceph::bufferlist>
SeaStore::Shard::read(
  CollectionRef ch,
  const ghobject_t& oid,
  uint64_t offset,
  size_t len,
  uint32_t op_flags)
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // Check for injected data error
  if (_debug_data_eio(oid)) {
    LOG_PREFIX(SeaStoreS::read);
    ERROR("injected data error for oid={}", oid);
    --(shard_stats.pending_read_num);
    return crimson::ct_error::input_output_error::make();
  }

  return repeat_with_onode<ceph::bufferlist>(
    ch,
    oid,
    Transaction::src_t::READ,
    "read",
    op_type_t::READ,
    op_flags,
    [this, offset, len, op_flags](auto &t, auto &onode) {
    return _read(t, onode, offset, len, op_flags);
  }).finally([this] {
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

SeaStore::Shard::base_errorator::future<bool>
SeaStore::Shard::exists(
  CollectionRef c,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::exists);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  return repeat_with_onode<bool>(
    c,
    oid,
    Transaction::src_t::READ,
    "exists",
    op_type_t::READ,
    op_flags,
    [FNAME](auto& t, auto&) {
    DEBUGT("exists", t);
    return seastar::make_ready_future<bool>(true);
  }).handle_error(
    crimson::ct_error::enoent::handle([FNAME] {
      DEBUG("not exists");
      return seastar::make_ready_future<bool>(false);
    }),
    crimson::ct_error::assert_all("unexpected error")
  ).finally([this] {
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

SeaStore::Shard::read_errorator::future<ceph::bufferlist>
SeaStore::Shard::readv(
  CollectionRef ch,
  const ghobject_t& _oid,
  interval_set<uint64_t>& m,
  uint32_t op_flags)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::readv);
  DEBUG("cid={} oid={} op_flags=0x{:x} {} intervals",
        ch->get_cid(), _oid, op_flags, m.num_intervals());

  return seastar::do_with(
    _oid,
    ceph::bufferlist{},
    [ch, op_flags, this, FNAME, &m](auto &oid, auto &ret) {
    return crimson::do_for_each(
      m,
      [ch, op_flags, this, &oid, &ret](auto &p) {
      return read(
	ch, oid, p.first, p.second, op_flags
	).safe_then([&ret](auto bl) {
        ret.claim_append(bl);
      });
    }).safe_then([&ret, FNAME] {
      DEBUG("got bl length=0x{:x}", ret.length());
      return read_errorator::make_ready_future<ceph::bufferlist>
        (std::move(ret));
    });
  });
}

SeaStore::Shard::omaptree_get_value_ret
SeaStore::Shard::_get_attr(
  Transaction& t,
  Onode& onode,
  std::string_view name) const
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::_get_attr);
  auto& layout = onode.get_layout();
  if (name == OI_ATTR && layout.oi_size) {
    ceph::bufferlist bl;
    bl.append(ceph::bufferptr(&layout.oi[0], layout.oi_size));
    DEBUGT("got OI_ATTR, value length=0x{:x}", t, bl.length());
    return seastar::make_ready_future<ceph::bufferlist>(std::move(bl));
  }
  if (name == SS_ATTR && layout.ss_size) {
    ceph::bufferlist bl;
    bl.append(ceph::bufferptr(&layout.ss[0], layout.ss_size));
    DEBUGT("got SS_ATTR, value length=0x{:x}", t, bl.length());
    return seastar::make_ready_future<ceph::bufferlist>(std::move(bl));
  }
  return omaptree_get_value(t, get_omap_root(omap_type_t::XATTR, onode), name);
}

SeaStore::Shard::get_attr_errorator::future<ceph::bufferlist>
SeaStore::Shard::get_attr(
  CollectionRef ch,
  const ghobject_t& oid,
  std::string_view name,
  uint32_t op_flags) const
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // Check for injected metadata error
  // Use enodata error since get_attr_errorator doesn't include input_output_error
  if (_debug_mdata_eio(oid)) {
    LOG_PREFIX(SeaStoreS::get_attr);
    ERROR("injected metadata error for oid={}", oid);
    --(shard_stats.pending_read_num);
    return crimson::ct_error::enodata::make();
  }

  return repeat_with_onode<ceph::bufferlist>(
    ch,
    oid,
    Transaction::src_t::READ,
    "get_attr",
    op_type_t::GET_ATTR,
    op_flags,
    [this, name](auto &t, auto& onode) {
    return _get_attr(t, onode, name);
  }).handle_error(
    crimson::ct_error::input_output_error::assert_failure(
      "EIO when getting attrs"),
    crimson::ct_error::pass_further_all{}
  ).finally([this] {
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

base_iertr::future<SeaStore::Shard::attrs_t>
SeaStore::Shard::_get_attrs(
  Transaction& t,
  Onode& onode)
{
  assert(store_active);
  auto& layout = onode.get_layout();
  return omaptree_get_values(
    t, get_omap_root(omap_type_t::XATTR, onode), std::nullopt
  ).si_then([&layout, &t](auto p) {
    LOG_PREFIX(SeaStoreS::_get_attrs);
    auto& attrs = std::get<1>(p);
    DEBUGT("got OI length=0x{:x}, SS length=0x{:x}",
           t, (uint32_t)layout.oi_size, (uint32_t)layout.ss_size);
    ceph::bufferlist bl;
    if (layout.oi_size) {
      bl.append(ceph::bufferptr(&layout.oi[0], layout.oi_size));
      attrs.emplace(OI_ATTR, std::move(bl));
    }
    if (layout.ss_size) {
      bl.clear();
      bl.append(ceph::bufferptr(&layout.ss[0], layout.ss_size));
      attrs.emplace(SS_ATTR, std::move(bl));
    }
    return seastar::make_ready_future<attrs_t>(std::move(attrs));
  });
}

SeaStore::Shard::get_attrs_ertr::future<SeaStore::Shard::attrs_t>
SeaStore::Shard::get_attrs(
  CollectionRef ch,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // Check for injected metadata error (matches get_attr behavior)
  if (_debug_mdata_eio(oid)) {
    LOG_PREFIX(SeaStoreS::get_attrs);
    ERROR("injected metadata error for oid={}", oid);
    --(shard_stats.pending_read_num);
    return crimson::ct_error::enoent::make();
  }

  return repeat_with_onode<attrs_t>(
    ch,
    oid,
    Transaction::src_t::READ,
    "get_attrs",
    op_type_t::GET_ATTRS,
    op_flags,
    [this](auto &t, auto& onode) {
    return _get_attrs(t, onode);
  }).handle_error(
    crimson::ct_error::input_output_error::assert_failure(
      "EIO when getting attrs"),
    crimson::ct_error::pass_further_all{}
  ).finally([this] {
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

seastar::future<struct stat> SeaStore::Shard::_stat(
  Transaction& t,
  Onode& onode,
  const ghobject_t& oid)
{
  LOG_PREFIX(SeaStoreS::_stat);
  struct stat st;
  auto &olayout = onode.get_layout();
  st.st_size = olayout.size;
  st.st_blksize = primary_device->get_block_size();
  st.st_blocks = (st.st_size + st.st_blksize - 1) / st.st_blksize;
  st.st_nlink = 1;
  DEBUGT("oid={}, size=0x{:x}, blksize=0x{:x}",
         t, oid, st.st_size, st.st_blksize);
  return seastar::make_ready_future<struct stat>(st);
}

SeaStore::Shard::stat_ertr::future<struct stat> SeaStore::Shard::stat(
  CollectionRef c,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  if(!store_active) {
    return stat_ertr::make_ready_future<struct stat>();
  }
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // Check for injected metadata error (matches BlueStore::stat -EIO behavior)
  if (_debug_mdata_eio(oid)) {
    LOG_PREFIX(SeaStoreS::stat);
    ERROR("injected metadata error for oid={}", oid);
    --(shard_stats.pending_read_num);
    return crimson::ct_error::input_output_error::make();
  }

  return repeat_with_onode<struct stat>(
    c,
    oid,
    Transaction::src_t::READ,
    "stat",
    op_type_t::STAT,
    op_flags,
    [this, oid](auto &t, auto &onode) {
    return _stat(t, onode, oid);
  }).handle_error(
    crimson::ct_error::enoent::pass_further{},
    crimson::ct_error::input_output_error::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::stat"
    )
  ).finally([this] {
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

SeaStore::Shard::get_attr_errorator::future<ceph::bufferlist>
SeaStore::Shard::omap_get_header(
  CollectionRef ch,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  assert(store_active);
  return get_attr(ch, oid, OMAP_HEADER_XATTR_KEY, op_flags);
}

omap_root_t SeaStore::Shard::select_log_omap_root(Onode& onode) const
{
  assert(store_active);
  // OMAP and LOG exclusively share the same omap_root
  return get_omap_root(omap_type_t::OMAP, onode);
}

SeaStore::Shard::read_errorator::future<SeaStore::Shard::omap_values_t>
SeaStore::Shard::omap_get_values(
  CollectionRef ch,
  const ghobject_t &oid,
  const omap_keys_t &keys,
  uint32_t op_flags)
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  // Check for injected metadata error
  if (_debug_mdata_eio(oid)) {
    LOG_PREFIX(SeaStoreS::omap_get_values);
    ERROR("injected metadata error for oid={}", oid);
    --(shard_stats.pending_read_num);
    return crimson::ct_error::input_output_error::make();
  }

  return repeat_with_onode<omap_values_t>(
    ch,
    oid,
    Transaction::src_t::READ,
    "omap_get_values",
    op_type_t::OMAP_GET_VALUES,
    op_flags,
    [this, keys](auto &t, auto &onode)
  {
    auto root = select_log_omap_root(onode);
    return omaptree_get_values(
      t, std::move(root), keys);
  }).finally([this] {
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

SeaStore::Shard::read_errorator::future<ObjectStore::omap_iter_ret_t>
SeaStore::Shard::omap_iterate(
  CollectionRef ch,
  const ghobject_t &oid,
  ObjectStore::omap_iter_seek_t start_from,
  omap_iterate_cb_t callback,
  uint32_t op_flags,
  omap_iterate_conf_t on_conflict)
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);
  // Each leaf that was visited moves start_from, so that a retry goes on after
  // it. If the caller drops what it has got on a conflict, it needs all of the
  // entries again.
  auto first = start_from;
  return seastar::do_with(
    std::move(start_from),
    uint32_t(0),
    [this, ch, &oid, callback, op_flags, on_conflict,
     first=std::move(first)] (
    auto &start_from, auto &conflict_counter)
  {
    return repeat_with_onode<ObjectStore::omap_iter_ret_t>(
      ch,
      oid,
      Transaction::src_t::READ,
      "omap_iterate",
      op_type_t::OMAP_ITERATE,
      op_flags,
      [this, &start_from, callback, on_conflict, first,
       &conflict_counter](auto &t, auto &onode)
    {
      ceph_assert(conflict_counter < std::numeric_limits<uint32_t>::max());
      conflict_counter++;
      if (conflict_counter > 1 && on_conflict) {
	// This means conflict occurs
	auto ret = on_conflict();
	if (ret == ObjectStore::omap_iter_ret_t::STOP) {
	  return base_iertr::make_ready_future<ObjectStore::omap_iter_ret_t>(ret);
	}
	start_from = first;
      }
      auto root = select_log_omap_root(onode);
      return omaptree_iterate(
        t, std::move(root), start_from, callback);
    }).finally([this] {
      assert(shard_stats.pending_read_num);
      --(shard_stats.pending_read_num);
    });
  });
}

base_iertr::future<SeaStore::Shard::fiemap_ret_t>
SeaStore::Shard::_fiemap(
  Transaction &t,
  Onode &onode,
  uint64_t off,
  uint64_t len) const
{
  LOG_PREFIX(SeaStoreS::_fiemap);
  size_t size = onode.get_layout().size;
  if (off >= size) {
    DEBUGT("0x{:x}~0x{:x} onode-size=0x{:x}, got none",
           t, off, len, size);
    return seastar::make_ready_future<std::map<uint64_t, uint64_t>>();
  }
  DEBUGT("0x{:x}~0x{:x} onode-size=0x{:x} ...",
         t, off, len, size);
  size_t adjust_len = (len == 0) ?
    size - off:
    std::min(size - off, len);
  return seastar::do_with(
    ObjectDataHandler(max_object_size),
    [this, off, adjust_len, &t, &onode](auto &objhandler) {
    return objhandler.fiemap(
      ObjectDataHandler::context_t{
        *transaction_manager,
        t,
        onode,
      },
      off,
      adjust_len);
  }).si_then([FNAME, &t](auto ret) {
    DEBUGT("got {} intervals", t, ret.size());
    return ret;
  });
}

SeaStore::Shard::read_errorator::future<SeaStore::Shard::fiemap_ret_t>
SeaStore::Shard::fiemap(
  CollectionRef ch,
  const ghobject_t& oid,
  uint64_t off,
  uint64_t len,
  uint32_t op_flags)
{
  assert(store_active);
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);

  return repeat_with_onode<fiemap_ret_t>(
    ch,
    oid,
    Transaction::src_t::READ,
    "fiemap",
    op_type_t::READ,
    op_flags,
    [this, off, len](auto &t, auto &onode) {
    return _fiemap(t, onode, off, len);
  }).finally([this] {
    assert(shard_stats.pending_read_num);
    --(shard_stats.pending_read_num);
  });
}

void SeaStore::Shard::transaction_dump(ceph::os::Transaction &t) {
  LOG_PREFIX(SeaStoreS::transaction_dump);
  ERROR("");
  JSONFormatter f(true);
  f.open_object_section("transaction");
  t.dump(&f);
  f.close_section();
  std::stringstream str;
  f.flush(str);
  ERROR("{}", str.str());
}

// Whether a client txn may be merged with others into one seastore batch
// (build_next_batch). Default is yes, specific op patterns opt out and run solo.
//
// OMAP removals (OP_OMAP_RMKEYS / OP_OMAP_RMKEYRANGE) run solo only on a
// pgmeta object, i.e. a pg log trim: the pgmeta omap is kept by LogManager,
// whose removals do not see the entries that earlier transactions of the
// same batch appended. Other objects keep their omap in the omap btree, so
// their removals, such as RGW bucket index updates, are batched.
static bool txn_is_batchable(ceph::os::Transaction& t)
{
  using ceph::os::Transaction;
  auto i = t.begin();
  while (i.have_op()) {
    auto op = i.decode_op();
    switch (op->op) {
    case Transaction::OP_OMAP_RMKEYS:
    case Transaction::OP_OMAP_RMKEYRANGE:
      if (i.get_oid(op->oid).is_pgmeta()) {
        return false;
      }
      break;
    case Transaction::OP_CLONE:
    case Transaction::OP_CLONERANGE:
    case Transaction::OP_CLONERANGE2:
    case Transaction::OP_MKCOLL:
    case Transaction::OP_RMCOLL:
    case Transaction::OP_SPLIT_COLLECTION2:
    case Transaction::OP_MERGE_COLLECTION:
    case Transaction::OP_COLL_SET_BITS:
      return false;
    default:
      break;
    }
  }
  return true;
}

seastar::future<> SeaStore::Shard::do_transaction_no_callbacks(
  CollectionRef _ch,
  ceph::os::Transaction&& _t)
{
  LOG_PREFIX(SeaStoreS::do_transaction_no_callbacks);
  assert(store_active);
  ++(shard_stats.io_num);

  auto& entry = pending_txns.emplace_back();
  entry.txn = std::move(_t);
  entry.batchable = txn_is_batchable(entry.txn);
  entry.bytes = entry.txn.get_num_bytes();
  // payload plus, per op, a block of alignment and a block of metadata
  entry.journal_bytes = entry.bytes +
    entry.txn.get_num_ops() * 2 * primary_device->get_block_size();
  auto fut = entry.pr.get_future();
  DEBUG("enqueue cid={} queue_depth={} in_flight={}",
        _ch->get_cid(), pending_txns.size(), batch_in_flight);
  if (!batch_in_flight) {
    batch_in_flight = true;
    DEBUG("gate closed, starting dispatch");
    std::ignore = dispatch_batches();
  }
  return fut;
}

ceph::os::Transaction SeaStore::Shard::build_next_batch(
  std::vector<seastar::promise<>>& pending_txns_promises)
{
  ceph::os::Transaction merged;
  bool first = true;
  uint64_t batch_features = 0;
  uint64_t batch_bytes = 0;
  uint64_t batch_journal_bytes = 0;
  const uint64_t journal_max =
    transaction_manager->get_journal()->get_max_write_length();
  while (!pending_txns.empty()) {
    const bool no_batch = !pending_txns.front().batchable;
    if (!first &&
        (no_batch || pending_txns.front().txn.get_data_features() != batch_features)) {
      // Batch boundary: seal what we have so far in the batch
      break;
    }
    if (!first &&
        ((batch_max_txns && pending_txns_promises.size() >= batch_max_txns) ||
         (batch_max_bytes &&
          batch_bytes + pending_txns.front().bytes > batch_max_bytes) ||
         batch_journal_bytes + pending_txns.front().journal_bytes > journal_max)) {
      break;
    }
    batch_bytes += pending_txns.front().bytes;
    batch_journal_bytes += pending_txns.front().journal_bytes;
    auto e = std::move(pending_txns.front());
    pending_txns.pop_front();
    if (first) {
      batch_features = e.txn.get_data_features();
      merged = std::move(e.txn);
      first = false;
    } else {
      merged.append(e.txn);
    }
    pending_txns_promises.push_back(std::move(e.pr));
    if (no_batch) {
      // no_batch runs solo (never is appended)
      break;
    }
  }
  return merged;
}

seastar::future<> SeaStore::Shard::dispatch_batches()
{
  LOG_PREFIX(SeaStoreS::dispatch_batches);
  while (!pending_txns.empty()) {
    std::vector<seastar::promise<>> pending_txns_promises;
    const bool batchable = pending_txns.front().batchable;
    auto merged = build_next_batch(pending_txns_promises);
    DEBUG("draining {} txns, committing batch ({} ops)",
          pending_txns_promises.size(), merged.get_num_ops());
    add_batch_sample(pending_txns_promises.size(), merged.get_num_bytes());
    if (!batchable) {
      co_await move_onodes_ahead(merged);
    }
    co_await run_one_batch(std::move(merged));
    DEBUG("committed batch of {} txns", pending_txns_promises.size());
    for (auto& p : pending_txns_promises) {
      p.set_value();
    }
  }
  DEBUG("drained, gate open");
  batch_in_flight = false;
}

seastar::future<> SeaStore::Shard::move_onodes_ahead(
  ceph::os::Transaction &ext_t,
  std::size_t max_steps)
{
  LOG_PREFIX(SeaStoreS::move_onodes_ahead);
  std::vector<onode_move_t> moves;
  for (auto i = ext_t.begin(); i.have_op();) {
    auto op = i.decode_op();
    if (op->op == ceph::os::Transaction::OP_SPLIT_COLLECTION2) {
      moves.push_back(make_split_move(
        i.get_cid(op->cid), op->split_bits, op->split_rem,
        i.get_cid(op->dest_cid)));
    } else if (op->op == ceph::os::Transaction::OP_MERGE_COLLECTION) {
      moves.push_back(make_merge_move(
        i.get_cid(op->cid), i.get_cid(op->dest_cid)));
    }
  }
  if (moves.empty()) {
    co_return;
  }
  // it is wrong with a few objects as well, but does no harm then
  assert(!uses_moved_objects(ext_t, moves));

  std::size_t count = 0;
  ++(shard_stats.read_num);
  ++(shard_stats.pending_read_num);
  co_await repeat_eagain([this, &moves, &count] {
    ++(shard_stats.repeat_read_num);
    return transaction_manager->with_transaction_intr(
      Transaction::src_t::READ,
      "count_onodes",
      CACHE_HINT_TOUCH,
      [this, &moves, &count](auto &t) {
        return _count_onodes(t, moves, MAX_ONODES_TO_MOVE + 1
        ).si_then([&count](auto counted) {
          count = counted;
        });
      });
  }).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::move_onodes_ahead"));
  assert(shard_stats.pending_read_num);
  --(shard_stats.pending_read_num);
  if (count <= MAX_ONODES_TO_MOVE) {
    // ext_t itself can do it
    co_return;
  }
  ceph_assert(!uses_moved_objects(ext_t, moves));

  std::size_t total = 0;
  for (const auto &move : moves) {
    std::size_t moved = MAX_ONODES_TO_MOVE;
    while (moved == MAX_ONODES_TO_MOVE) {
      if (max_steps == 0) {
        co_return;
      }
      --max_steps;
      moved = co_await move_some_onodes(move);
      total += moved;
      DEBUG("moved {} onodes from {} to {}", moved, move.cid, move.dest_cid);
    }
  }
  INFO("moved {} onodes ahead of a split or merge", total);
}

seastar::future<std::size_t> SeaStore::Shard::move_some_onodes(
  const onode_move_t &move)
{
  ++(shard_stats.io_num);
  ++(shard_stats.pending_io_num);
  // For TM::submit_transaction()
  ++(shard_stats.processing_inlock_io_num);

  std::size_t moved = 0;
  internal_context_t ctx{
    ceph::os::Transaction{},
    transaction_manager->create_transaction(
      Transaction::src_t::MUTATE,
      "move_onodes",
      CACHE_HINT_TOUCH)
  };
  co_await with_repeat_trans_intr(
    [&, this] {
      ctx.reset_preserve_handle(*transaction_manager);
    },
    *ctx.transaction,
    seastar::coroutine::lambda([&ctx, &move, &moved, this](auto &t) -> tm_ret {
      ++(shard_stats.repeat_io_num);
      auto cmroot = co_await transaction_manager->read_collection_root(t);
      auto coll_node = co_await collection_manager->get_coll_node(
        cmroot, t
      ).handle_error_interruptible(
        tm_iertr::pass_further{},
        crimson::ct_error::assert_all(
          "Invalid error in SeaStoreS::move_some_onodes reading collection "
          "node"));
      if (!coll_node->contains(move.dest_cid)) {
        ceph_assert(move.dest_bits);
        co_await _create_collection(ctx, move.dest_cid, *move.dest_bits);
      }
      moved = co_await _move_onodes(t, move, MAX_ONODES_TO_MOVE, false);
      co_await transaction_manager->submit_transaction(t);
    })
  ).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::move_some_onodes"));

  assert(shard_stats.pending_io_num);
  --(shard_stats.pending_io_num);
  // XXX: it's wrong to assume no failure
  --(shard_stats.processing_postlock_io_num);
  co_return moved;
}

seastar::future<> SeaStore::Shard::run_one_batch(
  ceph::os::Transaction&& _t)
{
  LOG_PREFIX(SeaStoreS::run_one_batch);
  ++(shard_stats.pending_io_num);
  ++(shard_stats.starting_io_num);

  auto flags = _t.get_fadvise_flags();
  internal_context_t ctx{
    std::move(_t),
    transaction_manager->create_transaction(
      Transaction::src_t::MUTATE,
      "do_transaction",
      flags)
  };

  assert(shard_stats.starting_io_num);
  --(shard_stats.starting_io_num);
  ++(shard_stats.waiting_throttler_io_num);

  auto t_pre_throttler = seastar::lowres_clock::now();
  co_await throttler.get(1);
  auto throttler_wait = seastar::lowres_clock::now() - t_pre_throttler;

  assert(shard_stats.waiting_throttler_io_num);
  --(shard_stats.waiting_throttler_io_num);
  ++(shard_stats.processing_inlock_io_num);

  co_await with_repeat_trans_intr(
    [&, this] {
      // Preserve handle and rewind the external iterator before each attempt.
      ctx.reset_preserve_handle(*transaction_manager);
    },
    *ctx.transaction,
    seastar::coroutine::lambda([&ctx, this, FNAME](auto &t)
			       -> tm_ret {
      ++(shard_stats.repeat_io_num);
#ifndef NDEBUG
      TRACET(" transaction dump:\n", t);
      JSONFormatter f(true);
      f.open_object_section("transaction");
      ctx.ext_transaction.dump(&f);
      f.close_section();
      std::stringstream str;
      f.flush(str);
      TRACET("{}", t, str.str());
#endif

      DEBUGT("{} operations, 0x{:x} bytes, {} colls, {} objects ...",
	     t,
	     ctx.ext_transaction.get_num_ops(),
	     ctx.ext_transaction.get_num_bytes(),
	     ctx.iter.colls.size(),
	     ctx.iter.objects.size());

      onode_cache_t onodes;

      // Get the total number of operations from the transaction
      const size_t total_ops = ctx.ext_transaction.get_num_ops();
      size_t current_op = 0;

      auto build_start = seastar::lowres_clock::now();
      while (ctx.iter.have_op()) {
        current_op++;

        DEBUGT("processing op {} of {}", t, current_op, total_ops);
	co_await _do_transaction_step(
	  ctx, onodes, ctx.iter);
      }
      ctx.build_time += seastar::lowres_clock::now() - build_start;

      DEBUGT("completed all {} ops", t, total_ops);
      auto submit_start = seastar::lowres_clock::now();
      co_await transaction_manager->submit_transaction(*ctx.transaction);
      ctx.submit_time += seastar::lowres_clock::now() - submit_start;
    })
  ).handle_error(
    crimson::ct_error::all_same_way([FNAME, &ctx](auto e) {
      transaction_dump(ctx.ext_transaction);
      ceph_abort_msg(fmt::format("{} unexpected error: {}", FNAME, e));
      return seastar::now();
    })
  );

  DEBUGT("done", *ctx.transaction);
  add_conflict_replay_sample(ctx.transaction->get_num_replays());
  {
    auto& pd = ctx.transaction->get_phase_durations();
    auto total = seastar::lowres_clock::now() - ctx.begin_timestamp;
    auto total_ms = std::chrono::duration_cast<
      std::chrono::duration<double, std::milli>>(total).count();

    const std::array<
      std::pair<txn_stage_t, seastar::lowres_clock::duration>, STAGE_MAX>
      stage_samples = {{
        {txn_stage_t::THROTTLER_WAIT,        throttler_wait},
        {txn_stage_t::BUILD,                 ctx.build_time},
        {txn_stage_t::BUILD_GET_ONODE,       ctx.get_onode_time},
        {txn_stage_t::SUBMIT_TOTAL,          ctx.submit_time},
        {txn_stage_t::SUBMIT_RESERVE,        pd.reserve},
        {txn_stage_t::SUBMIT_OOL_WRITE,      pd.ool_write},
        {txn_stage_t::SUBMIT_LBA_UPDATE,     pd.lba_update},
        {txn_stage_t::SUBMIT_PREPARE_ENTER,  pd.prepare_enter},
        {txn_stage_t::SUBMIT_PREPARE_RECORD, pd.prepare_record},
        {txn_stage_t::SUBMIT_JOURNAL,        pd.journal},
      }};

    for (auto& [stage, dur] : stage_samples) {
      add_stage_latency_sample(stats.stage_lat, stage, dur);
      if (total_ms > TAIL_SLOW_MS) {
        add_stage_latency_sample(stats.stage_lat_slow, stage, dur);
      }
      if (total_ms > TAIL_VERY_SLOW_MS) {
        add_stage_latency_sample(stats.stage_lat_very_slow, stage, dur);
      }
    }
    add_latency_sample(op_type_t::DO_TRANSACTION, total);
  }

  add_onode_tree_sample(ctx.transaction->get_onode_tree_stats());

  throttler.put();

  assert(shard_stats.pending_io_num);
  --(shard_stats.pending_io_num);
  // XXX: it's wrong to assume no failure
  --(shard_stats.processing_postlock_io_num);
}


seastar::future<> SeaStore::Shard::flush(CollectionRef ch)
{
  assert(store_active);
  ++(shard_stats.flush_num);
  ++(shard_stats.pending_flush_num);

  return do_transaction_no_callbacks(
    ch, ceph::os::Transaction{}
  ).then([this] {
    return seastar::do_with(
      get_dummy_ordering_handle(),
      [this](auto &handle) {
	return transaction_manager->flush(handle);
      });
  }).finally([this] {
    assert(shard_stats.pending_flush_num);
    --(shard_stats.pending_flush_num);
  });
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_do_transaction_step(
  internal_context_t &ctx,
  onode_cache_t &onodes,
  ceph::os::Transaction::iterator &i)
{
  LOG_PREFIX(SeaStoreS::_do_transaction_step);
  auto op = i.decode_op();

  using ceph::os::Transaction;
  if (op->op == Transaction::OP_NOP) {
    DEBUGT("op NOP", *ctx.transaction);
    return tm_iertr::now();
  }

  switch (op->op) {
    case Transaction::OP_RMCOLL:
    {
      coll_t cid = i.get_cid(op->cid);
      DEBUGT("op RMCOLL, cid={} ...", *ctx.transaction, cid);
      return _remove_collection(ctx, cid);
    }
    case Transaction::OP_MKCOLL:
    {
      coll_t cid = i.get_cid(op->cid);
      DEBUGT("op MKCOLL, cid={} ...", *ctx.transaction, cid);
      return _create_or_reuse_collection(ctx, cid, op->split_bits);
    }
    case Transaction::OP_COLL_HINT:
    {
      DEBUGT("op COLL_HINT", *ctx.transaction);
      ceph::bufferlist hint;
      i.decode_bl(hint);
      return tm_iertr::now();
    }
    case Transaction::OP_SPLIT_COLLECTION2:
    {
      uint32_t bits = op->split_bits;
      uint32_t rem = op->split_rem;
      coll_t cid = i.get_cid(op->cid);
      coll_t dest_cid = i.get_cid(op->dest_cid);
      DEBUGT("op OP_SPLIT_COLLECTION2, cid={}, dest_cid={}, bits={}, rem={}",
	*ctx.transaction, cid, dest_cid, bits, rem);
      return _split_collection(ctx, cid, bits, rem, dest_cid);
    }
    case Transaction::OP_MERGE_COLLECTION:
    {
      uint32_t bits = op->split_bits;
      coll_t cid = i.get_cid(op->cid);
      coll_t dest_cid = i.get_cid(op->dest_cid);
      DEBUGT("op OP_MERGE_COLLECTION, cid={}, dest_cid={}, bits={}",
	*ctx.transaction, cid, dest_cid, bits);
      return _merge_collection(ctx, cid, dest_cid, bits);
    }
    case Transaction::OP_COLL_SET_BITS:
    {
      uint32_t bits = op->split_bits;
      coll_t cid = i.get_cid(op->cid);
      DEBUGT("op OP_COLL_SET_BITS, cid={}, bits={}",
	*ctx.transaction, cid, bits);
      return _collection_set_bits(ctx, cid, bits);
    }
  }

  using onode_iertr = OnodeManager::get_onode_iertr::extend<
    crimson::ct_error::value_too_large>;
  // cid must stay a reference into the iterator: the async lookups outlive a local copy
  const coll_t &cid = i.get_cid(op->cid);
  const uint64_t cid_key = uint64_t(op->cid) << 32;
  const uint64_t oid_idx = cid_key | op->oid;
  const uint64_t dest_oid_idx = cid_key | op->dest_oid;
  auto fut = onode_iertr::make_ready_future<OnodeRef>(OnodeRef());
  bool create = false;
  if (op->op == Transaction::OP_TOUCH ||
      op->op == Transaction::OP_TOUCH_TEMP ||
      op->op == Transaction::OP_CREATE ||
      op->op == Transaction::OP_WRITE ||
      op->op == Transaction::OP_ZERO) {
    create = true;
  }
  if (!onodes[oid_idx]) {
    const ghobject_t& oid = i.get_oid(op->oid);
    auto t0 = seastar::lowres_clock::now();
    if (!create) {
      DEBUGT("op {}, get oid={} ...",
             *ctx.transaction, (uint32_t)op->op, oid);
      fut = onode_manager->get_onode(*ctx.transaction, cid, oid);
    } else {
      DEBUGT("op {}, get_or_create oid={} ...",
             *ctx.transaction, (uint32_t)op->op, oid);
      fut = onode_manager->get_or_create_onode(
        *ctx.transaction, cid, oid);
    }
    fut = std::move(fut).si_then([&ctx, t0](auto onode) {
      ctx.get_onode_time += seastar::lowres_clock::now() - t0;
      return onode_iertr::make_ready_future<OnodeRef>(std::move(onode));
    });
  }
  return fut.si_then([&, op, oid_idx, dest_oid_idx, this, FNAME](auto get_onode)
                      -> OnodeManager::get_or_create_onode_iertr::future<> {
    OnodeRef& onode = onodes[oid_idx];
    if (!onode) {
      assert(get_onode);
      onode = get_onode;
    }
    OnodeRef& d_onode = onodes[dest_oid_idx];
    if ((op->op == Transaction::OP_CLONE
	  || op->op == Transaction::OP_COLL_MOVE_RENAME
	  || op->op == Transaction::OP_TRY_RENAME
	  || op->op == Transaction::OP_CLONERANGE2)
	&& !d_onode) {
      const ghobject_t& dest_oid = i.get_oid(op->dest_oid);
      DEBUGT("op {}, get_or_create dest oid={} ...",
             *ctx.transaction, (uint32_t)op->op, dest_oid);
      //TODO: use when_all_succeed after making onode tree
      //      support parallel extents loading
      return onode_manager->get_or_create_onode(
        *ctx.transaction, cid, dest_oid
      ).si_then([&d_onode](auto dest_onode) {
	assert(dest_onode);
	assert(!d_onode);
	d_onode = dest_onode;
	return seastar::now();
      });
    } else if (op->op == Transaction::OP_TOUCH_TEMP && !d_onode) {
      const ghobject_t& dest_oid = i.get_oid(op->dest_oid);
      DEBUGT("op {}, get_onode dest oid={} ...",
             *ctx.transaction, (uint32_t)op->op, dest_oid);
      return onode_manager->get_or_create_onode(
        *ctx.transaction, cid, dest_oid
      ).si_then([&d_onode](auto target_onode) {
        d_onode = target_onode;
      });
    } else {
      return OnodeManager::get_or_create_onode_iertr::now();
    }
  }).si_then([&ctx, &i, &onodes, op, &cid, oid_idx, dest_oid_idx, this, FNAME]() -> tm_ret {
    const ghobject_t& oid = i.get_oid(op->oid);
    OnodeRef& onode = onodes[oid_idx];
    assert(onode);
    try {
      switch (op->op) {
      case Transaction::OP_REMOVE:
      {
        DEBUGT("op REMOVE, oid={} ...", *ctx.transaction, oid);
        return _remove(ctx, cid, onode, oid
 ).si_then([&onode] {
   onode.reset();
 });
      }
      case Transaction::OP_CREATE:
      case Transaction::OP_TOUCH:
      {
        DEBUGT("op {}, oid={} ...",
               *ctx.transaction,
               op->op == Transaction::OP_CREATE ? "CREATE" : "TOUCH",
               oid);
        return _touch(ctx, *onode);
      }
      case Transaction::OP_TOUCH_TEMP:
      {
        const auto &dest_oid = i.get_oid(op->dest_oid);
        DEBUGT("op {}, temp oid={}, oid={} ...",
               *ctx.transaction,
               "TOUCH_TEMP",
               oid,
               dest_oid);
        OnodeRef& d_onode = onodes[dest_oid_idx];
        assert(d_onode);
        assert(d_onode->get_hobj() == dest_oid.hobj);
        assert(!dest_oid.hobj.is_temp());
        assert(oid.hobj.is_temp());
        return _touch(ctx, *d_onode
        ).si_then([&onode, this, &ctx, &d_onode] {
          assert(d_onode);
          auto prefix = d_onode->get_clone_prefix();
          assert(prefix);
          prefix->set_pool(onode->get_hobj().pool);
          auto object_id = prefix->get_local_object_id();
          onode->set_sibling_object_id(object_id);
          return _touch(ctx, *onode);
        });
      }
      case Transaction::OP_WRITE:
      {
        uint64_t off = op->off;
        uint64_t len = op->len;
        uint32_t fadvise_flags = i.get_fadvise_flags();
        ceph::bufferlist bl;
        i.decode_bl(bl);
        DEBUGT("op WRITE, oid={}, 0x{:x}~0x{:x}, flags=0x{:x} ...",
               *ctx.transaction, oid, off, len, fadvise_flags);
        return _write(
	  ctx, *onode, off, len, std::move(bl),
	  fadvise_flags);
      }
      case Transaction::OP_TRUNCATE:
      {
        uint64_t off = op->off;
        DEBUGT("op TRUNCATE, oid={}, 0x{:x} ...", *ctx.transaction, oid, off);
        return _truncate(ctx, *onode, off);
      }
      case Transaction::OP_SETATTR:
      {
        std::string name = i.decode_string();
        std::map<std::string, bufferlist> to_set;
        ceph::bufferlist& bl = to_set[name];
        i.decode_bl(bl);
        DEBUGT("op SETATTR, oid={}, attr name={}, value length=0x{:x} ...",
               *ctx.transaction, oid, name, bl.length());
        ++stats.xattr_set_ops;
        auto start = xattr_clock_t::now();
        return _setattrs(ctx, *onode, std::move(to_set)
        ).si_then([this, start] {
          add_xattr_change_sample(start);
        });
      }
      case Transaction::OP_SETATTRS:
      {
        std::map<std::string, bufferlist> to_set;
        i.decode_attrset(to_set);
        DEBUGT("op SETATTRS, oid={}, attrs size={} ...",
               *ctx.transaction, oid, to_set.size());
        ++stats.xattr_set_ops;
        auto start = xattr_clock_t::now();
        return _setattrs(ctx, *onode, std::move(to_set)
        ).si_then([this, start] {
          add_xattr_change_sample(start);
        });
      }
      case Transaction::OP_RMATTR:
      {
        std::string name = i.decode_string();
        DEBUGT("op RMATTR, oid={}, attr name={} ...",
               *ctx.transaction, oid, name);
        ++stats.xattr_rm_ops;
        auto start = xattr_clock_t::now();
        return _rmattr(ctx, *onode, name
        ).si_then([this, start] {
          add_xattr_change_sample(start);
        });
      }
      case Transaction::OP_RMATTRS:
      {
        DEBUGT("op RMATTRS, oid={} ...", *ctx.transaction, oid);
        ++stats.xattr_rm_ops;
        auto start = xattr_clock_t::now();
        return _rmattrs(ctx, *onode
        ).si_then([this, start] {
          add_xattr_change_sample(start);
        });
      }
      case Transaction::OP_OMAP_SETKEYS:
      {
        std::map<std::string, ceph::bufferlist> aset;
        i.decode_attrset(aset);
	auto root = select_log_omap_root(*onode);
        DEBUGT("op OMAP_SETKEYS, oid={}, omap size={}, type={} ...",
               *ctx.transaction, oid, aset.size(), root.get_type());
        return omaptree_set_keys(
          *ctx.transaction,
          std::move(root),
          *onode,
          std::move(aset));
      }
      case Transaction::OP_OMAP_SETHEADER:
      {
        ceph::bufferlist bl;
        i.decode_bl(bl);
        DEBUGT("op OMAP_SETHEADER, oid={}, length=0x{:x} ...",
               *ctx.transaction, oid, bl.length());
        return _omap_set_header(ctx, *onode, std::move(bl));
      }
      case Transaction::OP_OMAP_RMKEYS:
      {
        omap_keys_t keys;
        i.decode_keyset(keys);
	auto root = select_log_omap_root(*onode);
        DEBUGT("op OMAP_RMKEYS, oid={}, omap size={}, type={} ...",
               *ctx.transaction, oid, keys.size(), root.get_type());
        return omaptree_rm_keys(
          *ctx.transaction,
          std::move(root),
          *onode,
          std::move(keys));
      }
      case Transaction::OP_OMAP_RMKEYRANGE:
      {
        std::string first, last;
        first = i.decode_string();
        last = i.decode_string();
	auto root = select_log_omap_root(*onode);
        DEBUGT("op OMAP_RMKEYRANGE, oid={}, first={}, last={}, type={}...",
               *ctx.transaction, oid, first, last, root.get_type());
        return omaptree_rm_keyrange(
          *ctx.transaction,
          std::move(root),
          *onode,
          std::move(first), std::move(last));
      }
      case Transaction::OP_OMAP_CLEAR:
      {
        DEBUGT("op OMAP_CLEAR, oid={} ...", *ctx.transaction, oid);
        return _omap_clear(ctx, *onode);
      }
      case Transaction::OP_ZERO:
      {
        objaddr_t off = op->off;
        extent_len_t len = op->len;
        DEBUGT("op ZERO, oid={}, 0x{:x}~0x{:x} ...",
               *ctx.transaction, oid, off, len);
        return _zero(ctx, *onode, off, len);
      }
      case Transaction::OP_SETALLOCHINT:
      {
        DEBUGT("op SETALLOCHINT, oid={}, hint=0x{:x}",
               *ctx.transaction, oid, (uint32_t)op->hint);
 if (op->hint & CEPH_OSD_ALLOC_HINT_FLAG_LOG) {
   auto log_root = get_omap_root(omap_type_t::LOG, *onode);
   auto omap_root = get_omap_root(omap_type_t::OMAP, *onode);
   if (log_root.is_null() && omap_root.is_null()) {
     return seastar::do_with(
       crimson::os::seastore::log_manager::LogManager(*transaction_manager),
       [&onode, &ctx, this](auto& mgr) {
       return mgr.initialize_omap(
         *ctx.transaction,
         onode->get_metadata_hint(primary_device->get_block_size()),
         omap_type_t::LOG
       ).si_then([&onode, &ctx](auto new_root) {
         onode->update_omap_root(*ctx.transaction, new_root);
       });
     });
   }
 }
        return tm_iertr::now();
      }
      case Transaction::OP_CLONE:
      {
        DEBUGT("op CLONE, oid={}, dest oid={} ...",
               *ctx.transaction, oid, i.get_oid(op->dest_oid));
	return _clone(ctx, *onode, *onodes[dest_oid_idx]);
      }
      case Transaction::OP_CLONERANGE2:
      {
        assert(op->off <= std::numeric_limits<extent_len_t>::max());
        assert(op->len <= std::numeric_limits<extent_len_t>::max());
        assert(op->dest_off <= std::numeric_limits<extent_len_t>::max());
        extent_len_t srcoff = (extent_len_t)op->off;
        extent_len_t len = (extent_len_t)op->len;
        extent_len_t dstoff = (extent_len_t)op->dest_off;
        return _clone_range(
          ctx,
          onode,
          onodes[dest_oid_idx],
          srcoff,
          len,
          dstoff);
      }
      case Transaction::OP_COLL_MOVE_RENAME:
      case Transaction::OP_TRY_RENAME:
      {
        // Neither fails if there is no source object: its get_onode()
        // returns enoent before the destination is created, see below.
        DEBUGT("op {}, oid={}, dest oid={} ...",
               *ctx.transaction,
               op->op == Transaction::OP_TRY_RENAME ?
                 "TRY_RENAME" : "COLL_MOVE_RENAME",
               oid, i.get_oid(op->dest_oid));
	ceph_assert(op->cid == op->dest_cid);
        auto &target_onode = onodes[dest_oid_idx];
	return _rename(
	  ctx, cid, onode, target_onode
	).si_then([&onode] {
	  onode.reset();
	});
      }
      default:
        ERROR("bad op {}", static_cast<unsigned>(op->op));
        return crimson::ct_error::input_output_error::make();
      }
    } catch (std::exception &e) {
      ERROR("got exception {}", e);
      return crimson::ct_error::input_output_error::make();
    }
  }).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::enoent::handle([&ctx, FNAME, op, &i] {
      using ceph::os::Transaction;
      //OMAP_CLEAR, TRUNCATE, REMOVE etc ops will tolerate absent onode.
      if (op->op == Transaction::OP_CLONERANGE ||
          op->op == Transaction::OP_CLONE ||
          op->op == Transaction::OP_CLONERANGE2 ||
          op->op == Transaction::OP_COLL_ADD ||
          op->op == Transaction::OP_OMAP_SETKEYS ||
          op->op == Transaction::OP_OMAP_RMKEYS ||
          op->op == Transaction::OP_OMAP_RMKEYRANGE ||
          op->op == Transaction::OP_OMAP_SETHEADER) {
        ERRORT("op {} on missing object, cid={}, oid={}",
               *ctx.transaction, (uint32_t)op->op,
               i.get_cid(op->cid), i.get_oid(op->oid));
        ceph_abort_msg("unexpected enoent error");
      }
      // For SETATTR, SETATTRS, RMATTR operations, log error but don't abort
      // This can happen during snapshot trimming when objects are in corrupted state
      // We must decode and skip the operation parameters to keep the iterator in sync
      if (op->op == Transaction::OP_SETATTR ||
          op->op == Transaction::OP_SETATTRS ||
          op->op == Transaction::OP_RMATTR) {
        ERRORT("skipping op {} on missing object, cid={}, oid={} - "
               "object may be in corrupted state",
               *ctx.transaction, (uint32_t)op->op,
               i.get_cid(op->cid), i.get_oid(op->oid));
      } else {
        DEBUGT("skipping op {} on missing object, cid={}, oid={}",
               *ctx.transaction, (uint32_t)op->op,
               i.get_cid(op->cid), i.get_oid(op->oid));
      }
      if (op->op == Transaction::OP_SETATTR) {
        std::string name = i.decode_string();
        ceph::bufferlist bl;
        i.decode_bl(bl);
      } else if (op->op == Transaction::OP_SETATTRS) {
        std::map<std::string, bufferlist> to_set;
        i.decode_attrset(to_set);
      } else if (op->op == Transaction::OP_RMATTR) {
        std::string name = i.decode_string();
      }
      return seastar::now();
    }),
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::do_transaction_step"
    )
  );
}

namespace {
void rename_onode_omap_metadata(
  Transaction &t, Onode &src, Onode &dst)
{
  auto src_prefix = *src.get_clone_prefix();
  auto dst_prefix = src_prefix;
  if (auto prefix = dst.get_clone_prefix(); prefix) {
    dst_prefix = *prefix;
  }
  auto rename_root = [&src, &dst, src_prefix, dst_prefix](omap_type_t type) {
    auto root = src.get_root(type).get(dst.get_metadata_hint());
    if (root.is_null()) {
      return root;
    }
    auto offset = root.addr.get_byte_distance<loffset_t>(src_prefix);
    root.update(
      (dst_prefix + offset).checked_to_laddr(),
      root.depth, dst.get_metadata_hint(), type);
    return root;
  };

  auto omap_root = rename_root(omap_type_t::OMAP);
  auto xattr_root = rename_root(omap_type_t::XATTR);

  dst.update_omap_root(t, omap_root);
  dst.update_xattr_root(t, xattr_root);
}
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_rename(
  internal_context_t &ctx,
  const coll_t &cid,
  OnodeRef &onode,
  OnodeRef &d_onode)
{
  return _migrate_onode(ctx, cid, onode, d_onode);
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_migrate_onode(
  internal_context_t &ctx,
  coll_t src_cid,
  OnodeRef &onode,
  OnodeRef &d_onode)
{
  LOG_PREFIX(SeaStoreS::_migrate_onode);
  DEBUGT("src_cid={} onode hobj={} need_cow={} data_base={} d_onode hobj={}",
    *ctx.transaction, src_cid, onode->get_hobj(), onode->need_cow(),
    onode->get_layout().object_data.get().is_null()
      ? L_ADDR_NULL
      : onode->get_layout().object_data.get().get_reserved_data_base(),
    d_onode->get_hobj());
  ObjectDataHandler objHandler(max_object_size);
  co_await _maybe_copy_on_write(ctx, *onode, objHandler);

  if (auto prefix = onode->get_clone_prefix(); prefix) {
    prefix->set_pool(onode->get_hobj().get_logical_pool());
    auto object_id = prefix->get_local_object_id();
    std::ignore = d_onode->maybe_set_sibling_object_id(object_id);
  }
  auto olayout = onode->get_layout();
  if (!olayout.object_data.get().is_null()) {
    co_await objHandler.rename(ObjectDataHandler::context_t{
      *transaction_manager, *ctx.transaction, *onode, d_onode.get()
    });
  }

  uint32_t size = olayout.size;
  auto oi_bl = ceph::bufferlist::static_from_mem(
    &olayout.oi[0],
    (uint32_t)olayout.oi_size);
  auto ss_bl = ceph::bufferlist::static_from_mem(
    &olayout.ss[0],
    (uint32_t)olayout.ss_size);

  d_onode->update_onode_size(*ctx.transaction, size);
  d_onode->update_object_info(*ctx.transaction, oi_bl);
  d_onode->update_snapset(*ctx.transaction, ss_bl);
  rename_onode_omap_metadata(*ctx.transaction, *onode, *d_onode);
  co_await onode_manager->erase_onode(
    *ctx.transaction, src_cid, onode
  ).handle_error_interruptible(
    crimson::ct_error::input_output_error::pass_further(),
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_migrate_onode"));
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_move_onode(
  Transaction &t,
  coll_t src_cid,
  OnodeRef &onode,
  OnodeRef &d_onode)
{
  LOG_PREFIX(SeaStoreS::_move_onode);
  // The logical addresses of an object do not depend on its collection, so its
  // data and omap can stay where they are, unlike in a rename.
  onode_layout_t layout = onode->get_layout();
  DEBUGT("src_cid={} onode hobj={} need_cow={}",
         t, src_cid, onode->get_hobj(), layout.need_cow);
  ceph_assert(d_onode->get_layout().object_data.get().is_null());

  auto object_data = layout.object_data.get();
  auto omap_root = layout.omap_root.get(LADDR_HINT_NULL);
  auto xattr_root = layout.xattr_root.get(LADDR_HINT_NULL);
  d_onode->update_onode_size(t, layout.size);
  d_onode->update_object_data(t, object_data);
  d_onode->update_omap_root(t, omap_root);
  d_onode->update_xattr_root(t, xattr_root);
  if (layout.oi_size > 0) {
    auto oi_bl = ceph::bufferlist::static_from_mem(
      &layout.oi[0], (uint32_t)layout.oi_size);
    d_onode->update_object_info(t, oi_bl);
  }
  if (layout.ss_size > 0) {
    auto ss_bl = ceph::bufferlist::static_from_mem(
      &layout.ss[0], (uint32_t)layout.ss_size);
    d_onode->update_snapset(t, ss_bl);
  }
  if (layout.need_cow) {
    d_onode->set_need_cow(t);
  }
  co_await onode_manager->erase_onode(t, src_cid, onode);
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_remove(
  internal_context_t &ctx,
  const coll_t &cid,
  OnodeRef &onode,
  const ghobject_t &oid)
{
  // Clean up any injected errors for this object
  _debug_obj_on_delete(oid);

  return omaptree_clear_no_onode(
    *ctx.transaction,
    get_omap_root(omap_type_t::OMAP, *onode)
  ).si_then([this, &ctx, &onode] {
    return omaptree_clear_no_onode(
      *ctx.transaction,
      get_omap_root(omap_type_t::XATTR, *onode));
  }).si_then([this, &ctx, &onode] {
    return seastar::do_with(
      ObjectDataHandler(max_object_size),
      [&onode, this, &ctx](auto &objhandler)
    {
      return _maybe_copy_on_write(ctx, *onode, objhandler
      ).si_then([&onode, this, &ctx, &objhandler] {
	return objhandler.clear(
	  ObjectDataHandler::context_t{
	    *transaction_manager,
	    *ctx.transaction,
	    *onode,
	  });
      });
    });
  }).si_then([this, &ctx, &cid, &onode] {
    return onode_manager->erase_onode(
      *ctx.transaction, cid, onode);
  }).handle_error_interruptible(
    crimson::ct_error::input_output_error::pass_further(),
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_remove"
    )
  );
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_touch(
  internal_context_t &ctx,
  Onode &onode)
{
  auto objhandler = ObjectDataHandler(max_object_size);
  co_await objhandler.touch(ObjectDataHandler::context_t{
    *transaction_manager,
    *ctx.transaction,
    onode
  });
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_write(
  internal_context_t &ctx,
  Onode &onode,
  uint64_t offset, size_t len,
  ceph::bufferlist &&_bl,
  uint32_t fadvise_flags)
{
  // SeaStore reserves max_object_size of laddr space per object;
  // ObjectDataHandler::prepare_data_reservation() ceph_assert()s that
  // the requested size fits.  Reject oversized writes here -- mirrors
  // the corresponding check in _zero() -- so the OSD returns EIO to the
  // client instead of aborting (and taking peer replicas with it).
  if (offset + len > max_object_size) {
    LOG_PREFIX(SeaStoreS::_write);
    ERRORT("0x{:x}~0x{:x} > 0x{:x}",
           *ctx.transaction, offset, len, max_object_size);
    return crimson::ct_error::input_output_error::make();
  }
  const auto &object_size = onode.get_layout().size;
  if (offset + len > object_size) {
    onode.update_onode_size(
      *ctx.transaction,
      std::max<uint64_t>(offset + len, object_size));
  }
  return seastar::do_with(
    std::move(_bl),
    ObjectDataHandler(max_object_size),
    [=, this, &ctx, &onode](auto &bl, auto &objhandler)
  {
    return _maybe_copy_on_write(ctx, onode, objhandler
    ).si_then([&ctx, &onode, &objhandler, offset, &bl, this] {
      return objhandler.write(
	ObjectDataHandler::context_t{
	  *transaction_manager,
	  *ctx.transaction,
	  onode,
	},
	offset,
	bl);
    });
  });
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_clone(
  internal_context_t &ctx,
  Onode &onode,
  Onode &d_onode)
{
  return seastar::do_with(
    ObjectDataHandler(max_object_size),
    [this, &ctx, &onode, &d_onode](auto &objHandler)
  {
    auto &object_size = onode.get_layout().size;
    d_onode.update_onode_size(*ctx.transaction, object_size);
    if (onode.is_head()) { // OP_CLONE
      assert(onode.is_head());
      assert(d_onode.is_snap());
      /* The most common usage of OP_CLONE is during a write operation.
       * The osd will submit a transaction cloning HEAD to clone and
       * then mutating HEAD.  ObjectDataHandler::do_clone optimizes for
       * the case where the *source* is not further mutated, so here we
       * reverse the two onodes so that HEAD will be the target.
       */
      auto id = onode.get_layout()
	  .object_data
	  .get()
	  .get_reserved_data_base()
	  .get_local_object_id();
      onode.swap_layout(*ctx.transaction, d_onode);
      onode.set_sibling_object_id(id);
      return objHandler.clone(
	ObjectDataHandler::context_t{
	  *transaction_manager,
	  *ctx.transaction,
	  d_onode,
	  &onode});
    } else { // OP_ROLLBACK
      assert(d_onode.is_head());
      return objHandler.clone(
	ObjectDataHandler::context_t{
	  *transaction_manager,
	  *ctx.transaction,
	  onode,
	  &d_onode});
    }
  }).si_then([&ctx, &onode, &d_onode, this] {
    return omaptree_clone(
      *ctx.transaction,
      omap_type_t::XATTR,
      onode.is_head() ? d_onode : onode,
      onode.is_head() ? onode : d_onode);
  }).si_then([&ctx, &onode, &d_onode, this] {
    return omaptree_clone(
      *ctx.transaction,
      omap_type_t::OMAP,
      onode.is_head() ? d_onode : onode,
      onode.is_head() ? onode : d_onode);
  });
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_maybe_copy_on_write(
  internal_context_t &ctx,
  Onode &onode,
  ObjectDataHandler &handler)
{
  if (!onode.need_cow()) {
    co_return;
  }
  auto fake_onode = onode.offload_data_and_md(*ctx.transaction);
  onode.set_sibling_object_id(fake_onode->get_clone_prefix()->get_local_object_id());
  co_await handler.copy_on_write(
    ObjectDataHandler::context_t{
      *transaction_manager,
      *ctx.transaction,
      *fake_onode,
      &onode
    });
  rename_onode_omap_metadata(*ctx.transaction, *fake_onode, onode);
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_clone_range(
  internal_context_t &ctx,
  OnodeRef &src_onode,
  OnodeRef &dst_onode,
  extent_len_t srcoff,
  extent_len_t length,
  extent_len_t dstoff)
{
  LOG_PREFIX(SeaStore::_clone_range);
  DEBUGT("src_onode={}, dst_onode={}, src {}~{}, dst {}",
    *ctx.transaction, *src_onode, *dst_onode, srcoff, length, dstoff);
  if (length == 0) {
    // nothing to clone, but the destination has to exist afterwards
    co_await _touch(ctx, *dst_onode);
    co_return;
  }
  const uint64_t src_object_size = src_onode->get_layout().size;
  if (uint64_t(srcoff) + length > src_object_size) {
    ERRORT("0x{:x}~0x{:x} is past the end of the source, size 0x{:x}, "
           "src_onode={}, dst_onode={}",
           *ctx.transaction, srcoff, length, src_object_size,
           *src_onode, *dst_onode);
  }
  const auto &d_object_size = dst_onode->get_layout().size;
  if (srcoff + length > d_object_size) {
    dst_onode->update_onode_size(
      *ctx.transaction,
      std::max<uint64_t>(srcoff + length, d_object_size));
  }
  ObjectDataHandler objHandler(max_object_size);
  co_await _maybe_copy_on_write(ctx, *dst_onode, objHandler);
  co_await objHandler.clone_range(
    ObjectDataHandler::context_t{
      *transaction_manager,
      *ctx.transaction,
      *src_onode,
      dst_onode.get()},
    srcoff,
    length,
    dstoff);
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_zero(
  internal_context_t &ctx,
  Onode &onode,
  objaddr_t offset,
  extent_len_t len)
{
  if (offset + len > max_object_size) {
    LOG_PREFIX(SeaStoreS::_zero);
    ERRORT("0x{:x}~0x{:x} > 0x{:x}",
           *ctx.transaction, offset, len, max_object_size);
    return crimson::ct_error::input_output_error::make();
  }
  const auto &object_size = onode.get_layout().size;
  onode.update_onode_size(
    *ctx.transaction,
    std::max<uint64_t>(offset + len, object_size));
  return seastar::do_with(
    ObjectDataHandler(max_object_size),
    [=, this, &ctx, &onode](auto &objhandler)
  {
    return _maybe_copy_on_write(ctx, onode, objhandler
    ).si_then([this, &ctx, &onode, &objhandler, offset, len] {
      return objhandler.zero(
	ObjectDataHandler::context_t{
	  *transaction_manager,
	  *ctx.transaction,
	  onode,
	},
	offset,
	len);
    });
  });
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_omap_set_header(
  internal_context_t &ctx,
  Onode &onode,
  ceph::bufferlist &&header)
{
  std::map<std::string, bufferlist> to_set;
  to_set[OMAP_HEADER_XATTR_KEY] = header;
  return _setattrs(ctx, onode, std::move(to_set));
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_omap_clear(
  internal_context_t &ctx,
  Onode &onode)
{
  return omaptree_rm_key(
    *ctx.transaction,
    get_omap_root(omap_type_t::XATTR, onode),
    onode,
    std::string(OMAP_HEADER_XATTR_KEY)
  ).si_then([this, &ctx, &onode] {
    return omaptree_clear(
      *ctx.transaction,
      get_omap_root(omap_type_t::OMAP, onode),
      onode
    );
  });
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_truncate(
  internal_context_t &ctx,
  Onode &onode,
  uint64_t size)
{
  onode.update_onode_size(*ctx.transaction, size);
  return seastar::do_with(
    ObjectDataHandler(max_object_size),
    [=, this, &ctx, &onode](auto &objhandler)
  {
    return _maybe_copy_on_write(ctx, onode, objhandler
    ).si_then([this, &ctx, &onode, &objhandler, size] {
      return objhandler.truncate(
	ObjectDataHandler::context_t{
	  *transaction_manager,
	  *ctx.transaction,
	  onode,
	},
	size);
    });
  });
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_setattrs(
  internal_context_t &ctx,
  Onode &onode,
  std::map<std::string, bufferlist>&& aset)
{
  LOG_PREFIX(SeaStoreS::_setattrs);
  auto fut = tm_iertr::now();
  auto& layout = onode.get_layout();
  if (auto it = aset.find(OI_ATTR); it != aset.end()) {
    auto& val = it->second;
    if (likely(val.length() <= onode_layout_t::MAX_OI_LENGTH)) {
      ++stats.oi_inline;
      if (!layout.oi_size) {
	// if oi was not in the layout, it probably exists in the omap,
	// need to remove it first
	fut = omaptree_rm_key(
          *ctx.transaction,
          get_omap_root(omap_type_t::XATTR, onode),
          onode,
          OI_ATTR);
      }
      onode.update_object_info(*ctx.transaction, val);
      aset.erase(it);
      DEBUGT("set oi in onode layout", *ctx.transaction);
    } else {
      ++stats.oi_overflow;
      onode.clear_object_info(*ctx.transaction);
    }
  }

  if (auto it = aset.find(SS_ATTR); it != aset.end()) {
    auto& val = it->second;
    if (likely(val.length() <= onode_layout_t::MAX_SS_LENGTH)) {

      if (!layout.ss_size) {
        fut = std::move(fut).si_then([this, &ctx, &onode] {
          return omaptree_rm_key(
            *ctx.transaction,
            get_omap_root(omap_type_t::XATTR, onode),
            onode,
            SS_ATTR);
        });
      }
      ++stats.ss_inline;
      onode.update_snapset(*ctx.transaction, val);
      aset.erase(it);
      DEBUGT("set ss in onode layout", *ctx.transaction);
    } else {
      ++stats.ss_overflow;
      onode.clear_snapset(*ctx.transaction);
    }
  }

  if (aset.empty()) {
    DEBUGT("all attrs set in onode layout", *ctx.transaction);
    return fut;
  }

  DEBUGT("set {} attrs in omap ...", *ctx.transaction, aset.size());
  add_xattr_tree_sample(aset);
  return std::move(fut
  ).si_then([this, &onode, &ctx, aset=std::move(aset)]() mutable {
    return omaptree_set_keys(
      *ctx.transaction,
      get_omap_root(omap_type_t::XATTR, onode),
      onode,
      std::move(aset));
  });
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_rmattr(
  internal_context_t &ctx,
  Onode &onode,
  std::string name)
{
  auto& layout = onode.get_layout();
  if ((name == OI_ATTR) && (layout.oi_size > 0)) {
    onode.clear_object_info(*ctx.transaction);
    return tm_iertr::now();
  } else if ((name == SS_ATTR) && (layout.ss_size > 0)) {
    onode.clear_snapset(*ctx.transaction);
    return tm_iertr::now();
  } else {
    return omaptree_rm_key(
      *ctx.transaction,
      get_omap_root(omap_type_t::XATTR, onode),
      onode,
      std::move(name));
  }
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_rmattrs(
  internal_context_t &ctx,
  Onode &onode)
{
  onode.clear_object_info(*ctx.transaction);
  onode.clear_snapset(*ctx.transaction);
  return omaptree_clear(
    *ctx.transaction,
    get_omap_root(omap_type_t::XATTR, onode),
    onode);
}

SeaStore::Shard::onode_move_t
SeaStore::Shard::make_split_move(
  const coll_t &cid,
  int bits,
  int rem,
  const coll_t &dest_cid)
{
  // The new PG has a part of the hash range of the one that splits, so its
  // objects are next to each other in the onode tree.
  spg_t pgid;
  const bool is_pg = dest_cid.is_pg(&pgid);
  ceph_assert(is_pg);
  pgid.pgid.set_ps(rem);
  const auto ranges = SeaStore::get_objs_range(coll_t{pgid}, bits);
  return onode_move_t{
    cid, dest_cid, bits,
    {{ranges.temp_begin, ranges.temp_end}, {ranges.obj_begin, ranges.obj_end}}};
}

SeaStore::Shard::onode_move_t
SeaStore::Shard::make_merge_move(
  const coll_t &cid,
  const coll_t &dest_cid)
{
  return onode_move_t{
    cid, dest_cid, std::nullopt, {{ghobject_t(), ghobject_t::get_max()}}};
}

bool SeaStore::Shard::uses_moved_objects(
  ceph::os::Transaction &ext_t,
  const std::vector<onode_move_t> &moves)
{
  using ceph::os::Transaction;
  // the objects of the ops so far, each with its collection
  std::vector<std::pair<coll_t, ghobject_t>> used;
  auto move = moves.begin();
  for (auto i = ext_t.begin(); i.have_op();) {
    auto op = i.decode_op();
    switch (op->op) {
    case Transaction::OP_SPLIT_COLLECTION2:
    case Transaction::OP_MERGE_COLLECTION:
      ceph_assert(move != moves.end());
      for (const auto &[cid, oid] : used) {
        if (cid != move->cid || is_moved_last(oid)) {
          continue;
        }
        for (const auto &[begin, end] : move->ranges) {
          if (begin <= oid && oid < end) {
            return true;
          }
        }
      }
      ++move;
      break;
    case Transaction::OP_NOP:
    case Transaction::OP_MKCOLL:
    case Transaction::OP_RMCOLL:
    case Transaction::OP_COLL_HINT:
    case Transaction::OP_COLL_SET_BITS:
      // these have no object
      break;
    case Transaction::OP_CLONE:
    case Transaction::OP_CLONERANGE2:
    case Transaction::OP_COLL_MOVE_RENAME:
    case Transaction::OP_TRY_RENAME:
      // both objects are in the same collection
      used.emplace_back(i.get_cid(op->cid), i.get_oid(op->dest_oid));
      [[fallthrough]];
    default:
      used.emplace_back(i.get_cid(op->cid), i.get_oid(op->oid));
      break;
    }
  }
  return false;
}

SeaStore::Shard::tm_iertr::future<std::size_t>
SeaStore::Shard::_move_onodes(
  Transaction &t,
  const onode_move_t &move,
  std::size_t max,
  bool all)
{
  std::size_t moved = 0;
  for (const auto &[begin, end] : move.ranges) {
    auto next = begin;
    while (next < end && moved < max) {
      auto [objects, cursor] = co_await onode_manager->list_onodes(
        t, move.cid, next, end, std::min<std::size_t>(max - moved, 4096));
      for (auto &oid : objects) {
        if (!all && is_moved_last(oid)) {
          continue;
        }
        auto onode = co_await onode_manager->get_onode(t, move.cid, oid
        ).handle_error_interruptible(
          tm_iertr::pass_further{},
          crimson::ct_error::assert_all(
            "Invalid error in SeaStoreS::_move_onodes: onode listed but "
            "not found"));
        auto d_onode = co_await onode_manager->get_or_create_onode(
          t, move.dest_cid, oid
        ).handle_error_interruptible(
          tm_iertr::pass_further{},
          crimson::ct_error::assert_all(
            "Invalid error in SeaStoreS::_move_onodes: create dest onode"));
        co_await _move_onode(t, move.cid, onode, d_onode);
        ++moved;
      }
      next = cursor;
    }
  }
  co_return moved;
}

base_iertr::future<std::size_t>
SeaStore::Shard::_count_onodes(
  Transaction &t,
  const std::vector<onode_move_t> &moves,
  std::size_t max)
{
  std::size_t count = 0;
  for (const auto &move : moves) {
    for (const auto &[begin, end] : move.ranges) {
      auto next = begin;
      while (next < end && count < max) {
        auto [objects, cursor] = co_await onode_manager->list_onodes(
          t, move.cid, next, end, max - count);
        count += objects.size();
        next = cursor;
      }
    }
  }
  co_return count;
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_split_collection(
  internal_context_t &ctx,
  const coll_t cid,
  int bits,
  int rem,
  const coll_t dest_cid)
{
  LOG_PREFIX(SeaStoreS::_split_collection);
  auto cmroot = co_await transaction_manager->read_collection_root(
    *ctx.transaction);
  auto coll_node = co_await collection_manager->get_coll_node(
    cmroot, *ctx.transaction
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_split_collection reading collection node"));
  ceph_assert(coll_node->contains(dest_cid));

  const auto move = make_split_move(cid, bits, rem, dest_cid);
  const auto moved = co_await _move_onodes(
    *ctx.transaction, move, std::numeric_limits<std::size_t>::max(), true);
  DEBUGT("split {} -> {} bits={} rem={} moved {} onodes",
         *ctx.transaction, cid, dest_cid, bits, rem, moved);

  //Re-fetch rather than reuse coll_node from above, since it may have gone through
  // copy-on-write during the migration loop.
  coll_node = co_await collection_manager->get_coll_node(
    cmroot, *ctx.transaction
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_split_collection re-reading collection "
      "node"));
  auto cid_info = coll_node->get_value(cid);
  co_await collection_manager->update(
    cmroot, *ctx.transaction, cid,
    coll_info_t{static_cast<unsigned>(bits), cid_info.onode_root}
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_split_collection updating cid bits"));
  if (cmroot.must_update()) {
    transaction_manager->write_collection_root(*ctx.transaction, cmroot);
  }
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_merge_collection(
  internal_context_t &ctx,
  coll_t cid,
  coll_t dest_cid,
  int bits)
{
  LOG_PREFIX(SeaStoreS::_merge_collection);
  auto cmroot = co_await transaction_manager->read_collection_root(
    *ctx.transaction);
  auto coll_node = co_await collection_manager->get_coll_node(
    cmroot, *ctx.transaction
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_merge_collection reading collection node"));
  ceph_assert(coll_node->contains(cid));
  ceph_assert(coll_node->contains(dest_cid));

  const auto move = make_merge_move(cid, dest_cid);
  const auto moved = co_await _move_onodes(
    *ctx.transaction, move, std::numeric_limits<std::size_t>::max(), true);
  DEBUGT("merge {} -> {} bits={} moved {} onodes",
         *ctx.transaction, cid, dest_cid, bits, moved);

  // Re-fetch for the same reason as split: the migration
  // above may have moved dest_cid's onode_root via ordinary
  // insert-driven root updates.
  coll_node = co_await collection_manager->get_coll_node(
    cmroot, *ctx.transaction
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_merge_collection re-reading collection "
      "node"));
  auto dest_info = coll_node->get_value(dest_cid);
  co_await collection_manager->update(
    cmroot, *ctx.transaction, dest_cid,
    coll_info_t{static_cast<unsigned>(bits), dest_info.onode_root}
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_merge_collection updating dest_cid bits"));
  co_await collection_manager->remove(
    cmroot, *ctx.transaction, cid
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_merge_collection removing cid"));
  onode_manager->remove_tree(cid);
  if (cmroot.must_update()) {
    transaction_manager->write_collection_root(*ctx.transaction, cmroot);
  }
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_collection_set_bits(
  internal_context_t &ctx,
  const coll_t cid,
  int bits)
{
  LOG_PREFIX(SeaStoreS::_collection_set_bits);
  auto cmroot = co_await transaction_manager->read_collection_root(
    *ctx.transaction);
  auto coll_node = co_await collection_manager->get_coll_node(
    cmroot, *ctx.transaction
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_collection_set_bits reading collection "
      "node"));
  auto cid_info = coll_node->get_value(cid);
  DEBUGT("cid={} bits={} (was {})",
         *ctx.transaction, cid, bits, cid_info.bits);
  co_await collection_manager->update(
    cmroot, *ctx.transaction, cid,
    coll_info_t{static_cast<unsigned>(bits), cid_info.onode_root}
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_collection_set_bits updating cid bits"));
  if (cmroot.must_update()) {
    transaction_manager->write_collection_root(*ctx.transaction, cmroot);
  }
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_create_collection(
  internal_context_t &ctx,
  const coll_t& cid, int bits)
{
  return transaction_manager->read_collection_root(
    *ctx.transaction
  ).si_then([=, this, &ctx](auto _cmroot) {
    return seastar::do_with(
      _cmroot,
      [=, this, &ctx](auto &cmroot) {
        return collection_manager->create(
          cmroot,
          *ctx.transaction,
          cid,
          coll_info_t{static_cast<unsigned>(bits), L_ADDR_NULL}
        ).si_then([this, &ctx, &cmroot, cid] {
          if (cmroot.must_update()) {
            transaction_manager->write_collection_root(
              *ctx.transaction,
              cmroot);
          }
          if (cid == coll_t::meta()) {
            // meta's tree is already created during mkfs_managers()
            return base_iertr::now();
          }
          return onode_manager->create_tree(*ctx.transaction, cid);
        });
      }
    );
  }).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_create_collection"
    )
  );
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_create_or_reuse_collection(
  internal_context_t &ctx,
  coll_t cid,
  int bits)
{
  LOG_PREFIX(SeaStoreS::_create_or_reuse_collection);
  auto &t = *ctx.transaction;
  auto cmroot = co_await transaction_manager->read_collection_root(t);
  auto coll_node = co_await collection_manager->get_coll_node(
    cmroot, t
  ).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_create_or_reuse_collection reading "
      "collection node"));
  if (!coll_node->contains(cid)) {
    co_await _create_collection(ctx, cid, bits);
    co_return;
  }
  // move_onodes_ahead() has created it for a split, maybe before the OSD was
  // restarted. A PG that exists has its metadata, too.
  spg_t pgid;
  const bool is_pg = cid.is_pg(&pgid);
  ceph_assert(is_pg);
  const auto pgmeta_oid = pgid.make_pgmeta_oid();
  const bool pg_exists = co_await onode_manager->contains_onode(
    t, cid, pgmeta_oid);
  ceph_assert(!pg_exists);
  DEBUGT("cid={} is there for a split", t, cid);
  co_await _collection_set_bits(ctx, cid, bits);
}

SeaStore::Shard::tm_ret
SeaStore::Shard::_remove_collection(
  internal_context_t &ctx,
  const coll_t& cid)
{
  return transaction_manager->read_collection_root(
    *ctx.transaction
  ).si_then([=, this, &ctx](auto _cmroot) {
    return seastar::do_with(
      _cmroot,
      [=, this, &ctx](auto &cmroot) {
        return collection_manager->remove(
          cmroot,
          *ctx.transaction,
          cid
        ).si_then([this, &ctx, &cmroot, cid] {
          onode_manager->remove_tree(cid);
          coll_map.erase(cid);
          // param here denotes whether it already existed, probably error
          if (cmroot.must_update()) {
            transaction_manager->write_collection_root(
              *ctx.transaction,
              cmroot);
          }
        });
      });
  }).handle_error_interruptible(
    tm_iertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SeaStoreS::_create_collection"
    )
  );
}

boost::intrusive_ptr<SeastoreCollection>
SeaStore::Shard::_get_collection(const coll_t& cid)
{
  auto [it, inserted] = coll_map.try_emplace(cid, nullptr);
  if (inserted || !it->second) {
    it->second = new SeastoreCollection{cid};
  }
  return it->second;
}

seastar::future<> SeaStore::write_meta(
  const std::string& key,
  const std::string& value) {
  LOG_PREFIX(SeaStore::write_meta);
  DEBUG("key={} value={} ...", key, value);

  ceph_assert(seastar::this_shard_id() == primary_core);
  return seastar::do_with(key, value,
    [this, FNAME](auto& key, auto& value) {
    return shard_stores.local().mshard_stores[0]->write_meta(key, value
    ).then([this, &key, &value] {
      return mdstore->write_meta(key, value);
    }).safe_then([FNAME, &key, &value] {
      DEBUG("key={} value={} done", key, value);
    }).handle_error(
      crimson::ct_error::assert_all("Invalid error in SeaStore::write_meta")
    );
  });
}

seastar::future<> SeaStore::Shard::write_meta(
  const std::string& key,
  const std::string& value)
{
  assert(store_active);
  ++(shard_stats.io_num);
  ++(shard_stats.pending_io_num);
  // For TM::submit_transaction()
  ++(shard_stats.processing_inlock_io_num);

  return repeat_eagain([this, &key, &value] {
    ++(shard_stats.repeat_io_num);

    return transaction_manager->with_transaction_intr(
      Transaction::src_t::MUTATE,
      "write_meta",
      CACHE_HINT_NOCACHE,
      [this, &key, &value](auto& t)
    {
      LOG_PREFIX(SeaStoreS::write_meta);
      DEBUGT("key={} value={} ...", t, key, value);
      return transaction_manager->update_root_meta(
        t, key, value
      ).si_then([this, &t] {
        return transaction_manager->submit_transaction(t);
      });
    });
  }).handle_error(
    crimson::ct_error::assert_all("Invalid error in SeaStoreS::write_meta")
  ).finally([this] {
    assert(shard_stats.pending_io_num);
    --(shard_stats.pending_io_num);
    // XXX: it's wrong to assume no failure,
    // but failure leads to fatal error
    --(shard_stats.processing_postlock_io_num);
  });
}

seastar::future<std::tuple<int, std::string>>
SeaStore::read_meta(const std::string& key)
{
  LOG_PREFIX(SeaStore::read_meta);
  DEBUG("key={} ...", key);

  ceph_assert(seastar::this_shard_id() == primary_core);
  return mdstore->read_meta(key
  ).safe_then([key, FNAME](auto v) {
    if (v) {
      DEBUG("key={}, value={}", key, *v);
      return std::make_tuple(0, std::move(*v));
    } else {
      DEBUG("key={} coudln't find key:", key);
      return std::make_tuple(-1, std::string(""));
    }
  }).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error in SeaStore::read_meta"
    )
  );
}

seastar::future<std::string> SeaStore::get_default_device_class()
{
  using crimson::common::get_conf;
  std::string type = get_conf<std::string>("seastore_data_device_type");
  return seastar::make_ready_future<std::string>(type);
}

seastar::future<std::string> SeaStore::get_data_backend_type_name()
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  return seastar::make_ready_future<std::string>(
    fmt::format("{}", data_devices.front()->get_backend_type()));
}

seastar::future<std::string> SeaStore::get_cache_backend_type_name()
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  if (cache_devices.empty()) {
    return seastar::make_ready_future<std::string>();
  }
  return seastar::make_ready_future<std::string>(
    fmt::format("{}", cache_devices.front()->get_backend_type()));
}

uuid_d SeaStore::Shard::get_fsid() const
{
  return primary_device->get_meta().seastore_id;
}

void SeaStore::Shard::init_managers()
{
  assert(store_active);
  LOG_PREFIX(SeaStore::init_managers);
  DEBUG("start");
  transaction_manager.reset();
  collection_manager.reset();
  onode_manager.reset();
  shard_stats = {};

  transaction_manager = make_transaction_manager(
      primary_device,
      cache_devices,
      data_devices,
      shard_stats,
      store_index,
      is_test);
  collection_manager = std::make_unique<collection_manager::FlatCollectionManager>(
      *transaction_manager);
  onode_manager = std::make_unique<crimson::os::seastore::onode::FLTreeOnodeManager>(
      *transaction_manager, *collection_manager);
}

double SeaStore::Shard::reset_report_interval() const
{
  if(!store_active) {
    return 0;
  }
  double seconds;
  auto now = seastar::lowres_clock::now();
  if (last_tp == seastar::lowres_clock::time_point::min()) {
    seconds = 0;
  } else {
    std::chrono::duration<double> duration_d = now - last_tp;
    seconds = duration_d.count();
  }
  last_tp = now;
  return seconds;
}

device_stats_t SeaStore::Shard::get_device_stats(
    bool report_detail, double seconds) const
{
  if (!store_active) {
    return device_stats_t();
  }
  return transaction_manager->get_device_stats(report_detail, seconds);
}

shard_stats_t SeaStore::Shard::get_io_stats(
    bool report_detail, double seconds) const
{
  if (!store_active) {
    return shard_stats_t();
  }
  shard_stats_t ret = shard_stats;
  ret.minus(last_shard_stats);

  if (report_detail && seconds != 0) {
    LOG_PREFIX(SeaStoreS::get_io_stats);
    auto calc_conflicts = [](uint64_t ios, uint64_t repeats) {
      return (double)(repeats-ios)/ios;
    };
    INFO("iops={:.2f},{:.2f},{:.2f}({:.2f},{:.2f},{:.2f},{:.2f}),{:.2f} "
         "conflicts={:.2f},{:.2f},{:.2f}({:.2f},{:.2f},{:.2f},{:.2f}) "
         "outstanding={}({},{},{},{}),{},{},{}",
         // iops
         ret.io_num/seconds,
         ret.read_num/seconds,
         ret.get_bg_num()/seconds,
         ret.trim_alloc_num/seconds,
         ret.trim_dirty_num/seconds,
         ret.cleaner_main_num/seconds,
         ret.cleaner_cold_num/seconds,
         ret.flush_num/seconds,
         // conflicts
         calc_conflicts(ret.io_num, ret.repeat_io_num),
         calc_conflicts(ret.read_num, ret.repeat_read_num),
         calc_conflicts(ret.get_bg_num(), ret.get_repeat_bg_num()),
         calc_conflicts(ret.trim_alloc_num, ret.repeat_trim_alloc_num),
         calc_conflicts(ret.trim_dirty_num, ret.repeat_trim_dirty_num),
         calc_conflicts(ret.cleaner_main_num, ret.repeat_cleaner_main_num),
         calc_conflicts(ret.cleaner_cold_num, ret.repeat_cleaner_cold_num),
         // outstanding
         ret.pending_io_num,
         ret.starting_io_num,
         ret.waiting_throttler_io_num,
         ret.processing_inlock_io_num,
         ret.processing_postlock_io_num,
         ret.pending_read_num,
         ret.pending_bg_num,
         ret.pending_flush_num);
  }

  last_shard_stats = shard_stats;
  return ret;
}

cache_stats_t SeaStore::Shard::get_cache_stats(
    bool report_detail, double seconds) const
{
  if (!store_active) {
    return cache_stats_t();
  }
  return transaction_manager->get_cache_stats(
      report_detail, seconds);
}

std::unique_ptr<SeaStore> make_seastore(
  const std::string &device)
{
  auto mdstore = std::make_unique<FileMDStore>(device);
  return std::make_unique<SeaStore>(
    device,
    std::move(mdstore));
}

std::unique_ptr<SeaStore> make_test_seastore(
  SeaStore::MDStoreRef mdstore)
{
  return std::make_unique<SeaStore>(
    "",
    std::move(mdstore));
}

/*
 * omaptree interfaces
 */

SeaStore::Shard::omaptree_get_value_ret
SeaStore::Shard::omaptree_get_value(
  Transaction& t,
  omap_root_t&& root,
  std::string_view key) const
{
  assert(store_active);
  auto run = [&](auto manager) -> omaptree_get_value_ret {
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      std::string(key),
      [&t](auto& manager, auto& root, auto& key) -> omaptree_get_value_ret
    {
      LOG_PREFIX(SeaStoreS::omaptree_get_value);
      auto type = root.get_type();
      if (root.is_null()) {
	DEBUGT("{} key={} is absent because of null root", t, type, key);
	return crimson::ct_error::enodata::make();
      }
      DEBUGT("{} key={} ...", t, type, key);

      return manager.omap_get_value(root, t, key
      ).si_then([&key, &t, FNAME, type](auto opt) -> omaptree_get_value_ret {
	if (!opt) {
	  DEBUGT("{} key={} is absent", t, type, key);
	  return crimson::ct_error::enodata::make();
	}
	DEBUGT("{} key={}, value length=0x{:x}", t, type, key, opt->length());
	return seastar::make_ready_future<ceph::bufferlist>(std::move(*opt));
      });
    });
  };

  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

base_iertr::future<SeaStore::Shard::omap_values_t>
SeaStore::Shard::omaptree_get_values(
  Transaction& t,
  omap_root_t&& root,
  const omap_keys_t& keys) const
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_get_values);
  auto type = root.get_type();
  if (root.is_null()) {
    DEBUGT("{} {} keys are absent because of null root", t, type, keys.size());
    return seastar::make_ready_future<omap_values_t>();
  }
  DEBUGT("{} {} keys ...", t, type, keys.size());
  auto run = [&](auto manager) {
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      omap_values_t(),
      [&t, &keys, type, FNAME](auto &manager, auto &root, auto &ret)
    {
      return trans_intr::do_for_each(
	keys.begin(),
	keys.end(),
	[&t, &manager, &root, &ret] (auto &key)
      {
	return manager.omap_get_value(
	  root,
	  t,
	  key
	).si_then([&ret, &key](auto &&p) {
	  if (p) {
	    bufferlist bl;
	    bl.append(*p);
	    ret.emplace(
	      std::move(key),
	      std::move(bl));
	  }
	  return seastar::now();
	});
      }).si_then([&t, &ret, &keys, type, FNAME] {
	DEBUGT("{} {} keys got {} values", t, type, keys.size(), ret.size());
	return std::move(ret);
      });
    });
  };
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

SeaStore::Shard::omaptree_iterate_ret
SeaStore::Shard::omaptree_iterate(
  Transaction& t,
  omap_root_t&& root,
  ObjectStore::omap_iter_seek_t &start_from,
  omap_iterate_cb_t callback)
{
  LOG_PREFIX(SeaStoreS::omaptree_iterate);
  auto type = root.get_type();
  DEBUGT("{}, {} ", t, type, start_from);
  if (root.is_null()) {
    DEBUGT("{} root is null", t, type);
    return seastar::make_ready_future<ObjectStore::omap_iter_ret_t>(ObjectStore::omap_iter_ret_t::NEXT);
  }
  auto run = [&](auto manager) {
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      [&t, &start_from, callback](auto &manager, auto &root)
    {
      return manager.omap_iterate(root, t, start_from, callback);
    });
  };
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

SeaStore::Shard::omaptree_list_ret
SeaStore::Shard::omaptree_list(
  Transaction& t,
  omap_root_t&& root,
  const std::optional<std::string>& start,
  OMapManager::omap_list_config_t config) const
{
  assert(store_active);
  if (root.is_null()) {
    return seastar::make_ready_future<omaptree_list_bare_ret>(
      true, omap_values_t{}
    );
  }
  auto run = [&](auto manager) {
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      start,
      std::optional<std::string>(std::nullopt),
      [&t, config](auto &manager, auto &root, auto &start, auto &end)
    {
      return manager.omap_list(root, t, start, end, config);
    });
  };
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

base_iertr::future<SeaStore::Shard::omap_values_paged_t>
SeaStore::Shard::omaptree_get_values(
  Transaction& t,
  omap_root_t&& root,
  const std::optional<std::string>& start) const
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_get_values);
  auto type = root.get_type();
  DEBUGT("{} start={} ...", t, type, start.has_value() ? *start : "");
  auto config = OMapManager::omap_list_config_t()
    .with_inclusive(false, false)
    .without_max();
  return omaptree_list(t, std::move(root), start, config
  ).si_then([FNAME, type, &t](omap_values_paged_t ret) {
    DEBUGT("{} got {} values, complete={}",
           t, type, std::get<1>(ret).size(), std::get<0>(ret));
    return ret;
  });
}

base_iertr::future<omap_root_t>
SeaStore::Shard::omaptree_do_clear(
  Transaction& t,
  omap_root_t&& root)
{
  assert(store_active);
  assert(!root.is_null());
  auto run = [&](auto manager) {
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      [&t](auto &manager, auto &root)
    {
      return manager.omap_clear(root, t
      ).si_then([&root] {
	assert(root.is_null());
	return root;
      });
    });
  };
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

base_iertr::future<>
SeaStore::Shard::omaptree_clear_no_onode(
  Transaction& t,
  omap_root_t&& root)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_clear_no_onode);
  if (root.is_null()) {
    DEBUGT("{}, null root", t, root.get_type());
    return base_iertr::now();
  }
  DEBUGT("{} ...", t, root.get_type());
  return omaptree_do_clear(t, std::move(root)
  ).si_then([FNAME, &t](auto root) {
    DEBUGT("{} done", t, root.get_type());
    return base_iertr::now();
  });
}

void omaptree_update_root(
  Transaction& t,
  omap_root_t& root,
  Onode& onode)
{
  assert(root.must_update());
  if (root.get_type() == omap_type_t::OMAP) {
    onode.update_omap_root(t, root);
  } else if (root.get_type() == omap_type_t::XATTR) {
    onode.update_xattr_root(t, root);
  } else {
    assert(root.get_type() == omap_type_t::LOG);
    onode.update_omap_root(t, root);
  }
}

base_iertr::future<>
SeaStore::Shard::omaptree_clear(
  Transaction& t,
  omap_root_t&& root,
  Onode& onode)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_clear);
  if (root.is_null()) {
    DEBUGT("{}, null root", t, root.get_type());
    return base_iertr::now();
  }
  DEBUGT("{} ...", t, root.get_type());
  return omaptree_do_clear(t, std::move(root)
  ).si_then([&t, &onode, FNAME](auto root) {
    assert(root.is_null());
    assert(root.must_update());
    omaptree_update_root(t, root, onode);
    DEBUGT("{} done", t, root.get_type());
  });
}

base_iertr::future<>
SeaStore::Shard::omaptree_clone(
  Transaction& t,
  omap_type_t type,
  Onode& onode,
  Onode& d_onode)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_clone);
  DEBUGT("{} start, list ...", t, type);
  // start lives as long as the loop: a listing is limited in size, and the
  // next one goes on after the last key of the one before.
  return seastar::do_with(
    std::optional<std::string>(std::nullopt),
    [&t, &onode, &d_onode, this, type, FNAME](auto &start)
  {
    return trans_intr::repeat(
      [&t, &onode, &d_onode, this, type, FNAME, &start]
    {
      auto config = OMapManager::omap_list_config_t()
        .with_inclusive(false, false);
      return omaptree_list(t, get_omap_root(type, onode), start, config
      ).si_then([&t, &d_onode, this, type, FNAME, &start](auto p) {
	auto complete = std::get<0>(p);
	auto &attrs = std::get<1>(p);
	if (attrs.empty()) {
	  DEBUGT("{} list got 0 values, all complete", t, type);
	  assert(complete);
	  return base_iertr::make_ready_future<
	    seastar::stop_iteration>(
	      seastar::stop_iteration::yes);
	}
	DEBUGT("{} list got {} values, set ...", t, type, attrs.size());
	std::string nstart = attrs.rbegin()->first;
	return omaptree_set_keys(
	  t,
	  get_omap_root(type, d_onode),
	  d_onode,
	  std::map<std::string, ceph::bufferlist>(attrs.begin(), attrs.end())
	).si_then([complete, nstart=std::move(nstart), &start, FNAME, type, &t]() mutable {
	  if (complete) {
	    DEBUGT("{} set done, all complete", t, type);
	    return seastar::make_ready_future<
	      seastar::stop_iteration>(
		seastar::stop_iteration::yes);
	  } else {
	    DEBUGT("{} set done, list from {} ...", t, type, nstart);
	    start = std::move(nstart);
	    return seastar::make_ready_future<
	      seastar::stop_iteration>(
		seastar::stop_iteration::no);
	  }
	}).handle_error_interruptible(
	  base_iertr::pass_further{},
	  crimson::ct_error::assert_all("unexpected value_too_large")
	);
      });
    });
  });
}

SeaStore::Shard::omaptree_set_keys_iertr::future<>
SeaStore::Shard::omaptree_set_keys(
  Transaction& t,
  omap_root_t&& root,
  Onode& onode,
  std::map<std::string, ceph::bufferlist>&& kvs)
{
  assert(store_active);
  auto run = [&](auto manager) {
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      [this, &t, &onode, kvs=std::move(kvs)]
      (auto &manager, auto &root) mutable
    {
      assert(root.get_type() < omap_type_t::NONE);
      base_iertr::future<> maybe_create_root = base_iertr::now();
      if (root.is_null()) {
	maybe_create_root = manager.initialize_omap(t,
	  onode.get_metadata_hint(primary_device->get_block_size()),
	  root.get_type()
	).si_then([&root](auto new_root) {
	  root = new_root;
	});
      }
      return std::move(maybe_create_root
      ).si_then([&t, &root, &manager, kvs=std::move(kvs)]() mutable {
	return manager.omap_set_keys(root, t, std::move(kvs));
      }).si_then([&root] {
	return base_iertr::make_ready_future<omap_root_t>(std::move(root));
      });
    }).si_then([&onode, &t](auto root) {
      if (root.must_update()) {
	omaptree_update_root(t, root, onode);
      }
    });
  };
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

base_iertr::future<>
SeaStore::Shard::omaptree_rm_keys(
  Transaction& t,
  omap_root_t&& root,
  Onode& onode,
  omap_keys_t&& keys)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_rm_keys);
  auto type = root.get_type();
  if (root.is_null()) {
    DEBUGT("{} {} keys, null root", t, type, keys.size());
    return seastar::now();
  }
  DEBUGT("{} {} keys ...", t, type, keys.size());
  auto run = [&](auto manager) {
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      std::move(keys),
      [&t, &onode]
      (auto &manager, auto &root, auto &keys)
    {
      return manager.omap_rm_keys(root, t, keys
      ).si_then([&t, &root, &onode] {
	if (root.must_update()) {
	  omaptree_update_root(t, root, onode);
	}
      });
    });
  };

  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

base_iertr::future<>
SeaStore::Shard::omaptree_rm_keyrange(
  Transaction& t,
  omap_root_t&& root,
  Onode& onode,
  std::string first,
  std::string last)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_rm_keyrange);
  auto type = root.get_type();
  if (last.empty() || first > last) {
    // No key is in such a range. An empty last does not mean "no end".
    DEBUGT("{} {} ~ {}, empty range", t, type, first, last);
    return seastar::now();
  }
  if (root.is_null()) {
    DEBUGT("{} {} ~ {}, null root", t, type, first, last);
    return seastar::now();
  }
  DEBUGT("{} {} ~ {} ...", t, type, first, last);
  auto run = [&](auto manager) {
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      std::move(first),
      std::move(last),
      [&t, &onode, FNAME]
      (auto &manager, auto &root, auto &first, auto &last)
    {
      return manager.omap_rm_key_range(
	root, t, first, last 
      ).si_then([&t, &root, &onode, FNAME] {
	if (root.must_update()) {
	  omaptree_update_root(t, root, onode);
	}
	DEBUGT("done", t);
      });
    });
  };
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}

base_iertr::future<>
SeaStore::Shard::omaptree_rm_key(
  Transaction& t,
  omap_root_t&& root,
  Onode& onode,
  std::string&& name)
{
  assert(store_active);
  LOG_PREFIX(SeaStoreS::omaptree_rm_key);
  if (root.is_null()) {
    DEBUGT("{} key={}, null root", t, root.get_type(), name);
    return base_iertr::now();
  }
  DEBUGT("{} key={} ...", t, root.get_type(), name);
  auto run = [&](auto manager) {
    return seastar::do_with(
      std::move(manager),
      std::move(root),
      std::move(name),
      [&t, &onode, FNAME](auto &manager, auto &root, auto &name)
    {
      return manager.omap_rm_key(root, t, name
      ).si_then([&t, &root, &onode, &name, FNAME] {
	if (root.must_update()) {
	  omaptree_update_root(t, root, onode);
	}
	DEBUGT("{} key={} removed", t, root.get_type(), name);
      });
    });
  };
  if (root.get_type() == omap_type_t::LOG) {
    return run(LogManager(*transaction_manager));
  } else {
    return run(BtreeOMapManager(*transaction_manager));
  }
}
// Error injection implementation
bool SeaStore::Shard::_debug_data_eio(const ghobject_t& o) const
{
  if (!crimson::common::local_conf().get_val<bool>("seastore_debug_inject_read_err")) {
    return false;
  }
  return debug_data_error_objects.count(o) > 0;
}

bool SeaStore::Shard::_debug_mdata_eio(const ghobject_t& o) const
{
  if (!crimson::common::local_conf().get_val<bool>("seastore_debug_inject_read_err")) {
    return false;
  }
  return debug_mdata_error_objects.count(o) > 0;
}

void SeaStore::Shard::_debug_obj_on_delete(const ghobject_t& o)
{
  if (crimson::common::local_conf().get_val<bool>("seastore_debug_inject_read_err")) {
    debug_data_error_objects.erase(o);
    debug_mdata_error_objects.erase(o);
  }
}

seastar::future<> SeaStore::Shard::inject_data_error(const ghobject_t& o)
{
  debug_data_error_objects.insert(o);
  return seastar::now();
}

seastar::future<> SeaStore::Shard::inject_mdata_error(const ghobject_t& o)
{
  debug_mdata_error_objects.insert(o);
  return seastar::now();
}


}
