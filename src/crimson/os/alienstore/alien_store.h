// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/shared_mutex.hh>

#include "common/ceph_context.h"
#include "os/ObjectStore.h"
#include "osd/osd_types.h"

#include "crimson/common/gated.h"
#include "crimson/os/alienstore/thread_pool.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"

namespace ceph::os {
class Transaction;
}

namespace crimson::os {
using coll_core_t = FuturizedStore::coll_core_t;
class AlienStore final : public FuturizedStore,
                         public FuturizedStore::Shard {
public:
  AlienStore(const std::string& type,
             const std::string& path,
             const ConfigValues& values);
  ~AlienStore() override;

  seastar::future<uint32_t> start() override;
  seastar::future<> stop() override;
  mount_ertr::future<> mount() override;
  seastar::future<> umount() override;

  base_errorator::future<bool> exists(
    CollectionRef c,
    const ghobject_t& oid,
    uint32_t op_flags = 0) override;
  mkfs_ertr::future<> mkfs(uuid_d new_osd_fsid) override;
  read_errorator::future<ceph::bufferlist> read(CollectionRef c,
                                   const ghobject_t& oid,
                                   uint64_t offset,
                                   size_t len,
                                   uint32_t op_flags = 0) override;
  read_errorator::future<ceph::bufferlist> readv(CollectionRef c,
						 const ghobject_t& oid,
						 interval_set<uint64_t>& m,
						 uint32_t op_flags = 0) override;

  get_attr_errorator::future<ceph::bufferlist> get_attr(
    CollectionRef c,
    const ghobject_t& oid,
    std::string_view name,
    uint32_t op_flags = 0) const override;
  get_attrs_ertr::future<attrs_t> get_attrs(
    CollectionRef c,
    const ghobject_t& oid,
    uint32_t op_flags = 0) override;

  read_errorator::future<omap_values_t> omap_get_values(
    CollectionRef c,
    const ghobject_t& oid,
    const omap_keys_t& keys,
    uint32_t op_flags = 0) override;

  seastar::future<std::tuple<std::vector<ghobject_t>, ghobject_t>> list_objects(
    CollectionRef c,
    const ghobject_t& start,
    const ghobject_t& end,
    uint64_t limit,
    uint32_t op_flags = 0) const override;

  read_errorator::future<ObjectStore::omap_iter_ret_t> omap_iterate(
    CollectionRef c,
    const ghobject_t &oid,
    ObjectStore::omap_iter_seek_t start_from,
    omap_iterate_cb_t callback,
    uint32_t op_flags = 0,
    omap_iterate_conf_t on_conflict = nullptr) override;

  seastar::future<CollectionRef> create_new_collection(const coll_t& cid) override;
  seastar::future<CollectionRef> open_collection(const coll_t& cid) override;
  seastar::future<std::vector<coll_core_t>> list_collections() override;
  seastar::future<> set_collection_opts(CollectionRef c,
                                        const pool_opts_t& opts) override;

  seastar::future<> do_transaction_no_callbacks(
    CollectionRef c,
    ceph::os::Transaction&& txn) override;

  // error injection
  seastar::future<> inject_data_error(const ghobject_t& o) override;
  seastar::future<> inject_mdata_error(const ghobject_t& o) override;

  seastar::future<> write_meta(const std::string& key,
                  const std::string& value) override;
  seastar::future<std::tuple<int, std::string>> read_meta(
    const std::string& key) override;
  uuid_d get_fsid() const override;
  seastar::future<store_statfs_t> stat() const override;
  seastar::future<store_statfs_t> pool_statfs(int64_t pool_id) const override;
  unsigned get_max_attr_name_length() const override;
  uint64_t get_min_alloc_size() const override;
  std::optional<std::string_view> get_omap_header_attr_name() const override {
    return FuturizedStore::get_omap_header_attr_name();
  }
  uint64_t get_max_object_size() const override {
    return FuturizedStore::get_max_object_size();
  }
  stat_ertr::future<struct stat> stat(
    CollectionRef,
    const ghobject_t&,
    uint32_t op_flags = 0) override;
  seastar::future<std::string> get_default_device_class() final;
  get_attr_errorator::future<ceph::bufferlist> omap_get_header(
    CollectionRef,
    const ghobject_t&,
    uint32_t) override;
  read_errorator::future<std::map<uint64_t, uint64_t>> fiemap(
    CollectionRef,
    const ghobject_t&,
    uint64_t off,
    uint64_t len,
    uint32_t op_flags) override;

  FuturizedStore::Shard& get_sharded_store(store_index_t store_index = 0) override {
    return *this;
  }

  uint32_t get_storage_shard_count() const override {
    return seastar::this_smp_shard_count();
  }

private:

  template <class... Args>
  auto do_with_op_gate(Args&&... args) const {
    return op_gates.simple_dispatch("AlienStore::do_with_op_gate",
      // perfect forwarding in lambda's closure isn't available in C++17
      // using tuple as workaround; see: https://stackoverflow.com/a/49902823
      [args = std::make_tuple(std::forward<Args>(args)...)] () mutable {
      return std::apply([] (auto&&... args) {
        return seastar::do_with(std::forward<decltype(args)>(args)...);
      }, std::move(args));
    });
  }

  mutable std::unique_ptr<crimson::os::ThreadPool> tp;
  const std::string type;
  const std::string path;
  const ConfigValues values;
  uint64_t used_bytes = 0;
  std::unique_ptr<ObjectStore> store;
  std::unique_ptr<CephContext> cct;
  mutable crimson::common::gate_per_shard op_gates;

  /**
   * coll_map
   *
   * Contains a reference to every CollectionRef returned to the upper layer.
   * It's important that ObjectStore::CollectionHandle instances (in particular,
   * those from BlueStore) not be released from seastar reactor threads.
   * Keeping a reference here and breaking the
   * CollectionRef->ObjectStore::CollectionHandle links in AlienStore::stop()
   * ensures that all CollectionHandle's are released in the alien thread pool.
   *
   * Long term, we probably want to drop this map.  To do that two things need
   * to happen:
   * 1. ~AlienCollection() needs to submit the ObjectStore::CollectionHandle
   *    instance to the alien thread pool to be released.
   * 2. OSD shutdown needs to *guarantee* that all outstanding CollectionRefs
   *    are released before unmounting and stopping the store.
   *
   * coll_map is accessed exclusively from alien threadpool threads under the
   * coll_map_lock.
   */
  std::mutex coll_map_lock;
  std::unordered_map<coll_t, CollectionRef> coll_map;
  CollectionRef get_alien_coll_ref(ObjectStore::CollectionHandle c);
};
}
