// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/range/combine.hpp>

#include "test/crimson/gtest_seastar.h"

#include "test/crimson/seastore/transaction_manager_test_state.h"

#include "crimson/os/seastore/onode_manager/staged-fltree/fltree_onode_manager.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/tree_utils.h"

using namespace crimson;
using namespace crimson::os;
using namespace crimson::os::seastore;
using namespace crimson::os::seastore::onode;
using CTransaction = ceph::os::Transaction;
using namespace std;

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_test);
  }
}

struct onode_item_t {
  uint32_t size;
  uint64_t id;
  uint64_t block_size;
  uint32_t cnt_modify = 0;

  void initialize(Transaction& t, Onode& value) const {
    auto &ftvalue = static_cast<FLTreeOnode&>(value);
    ftvalue.update_onode_size(t, size);
    auto laddr = laddr_t::from_byte_offset(id << laddr_t::UNIT_SHIFT);
    auto oroot = omap_root_t(laddr, cnt_modify,
      value.get_metadata_hint(block_size), omap_type_t::OMAP);
    ftvalue.update_omap_root(t, oroot);
    validate(value);
  }

  void validate(Onode& value) const {
    auto& layout = value.get_layout();
    ceph_assert(uint64_t(layout.size) == uint64_t{size});
    auto laddr = laddr_t::from_byte_offset(id << laddr_t::UNIT_SHIFT);
    ceph_assert(layout.omap_root.get(value.get_metadata_hint(block_size)).addr == laddr);
    ceph_assert(layout.omap_root.get(value.get_metadata_hint(block_size)).depth == cnt_modify);
  }

  void modify(Transaction& t, Onode& value) {
    validate(value);
    ++cnt_modify;
    initialize(t, value);
  }

  static onode_item_t create(std::size_t size, std::size_t id, uint64_t block_size) {
    ceph_assert(size <= std::numeric_limits<uint32_t>::max());
    return {(uint32_t)size, id, block_size};
  }
};

// Passes each call to the real collection manager, and counts the
// collection node reads.
struct counting_coll_manager_t final : CollectionManager {
  CollectionManager &inner;
  std::size_t coll_node_reads = 0;

  explicit counting_coll_manager_t(CollectionManager &inner) : inner(inner) {}

  mkfs_ret mkfs(Transaction &t) final {
    return inner.mkfs(t);
  }
  get_coll_node_ret get_coll_node(
    const coll_root_t &coll_root, Transaction &t) final {
    ++coll_node_reads;
    return inner.get_coll_node(coll_root, t);
  }
  create_ret create(
    coll_root_t &root, Transaction &t, coll_t cid, coll_info_t info) final {
    return inner.create(root, t, cid, info);
  }
  list_ret list(const coll_root_t &root, Transaction &t) final {
    return inner.list(root, t);
  }
  remove_ret remove(
    const coll_root_t &coll_root, Transaction &t, coll_t cid) final {
    return inner.remove(coll_root, t, cid);
  }
  update_ret update(
    const coll_root_t &coll_root, Transaction &t,
    coll_t cid, coll_info_t info) final {
    return inner.update(coll_root, t, cid, info);
  }
};

struct fltree_onode_manager_test_t
    : public seastar_test_suite_t, TMTestState {
  using iterator_t = typename KVPool<onode_item_t>::iterator_t;

  collection_manager::FlatCollectionManagerRef collection_manager;
  std::unique_ptr<counting_coll_manager_t> counting_coll_manager;
  FLTreeOnodeManagerRef manager;
  // the manager keys its trees by collection; this test uses a single one
  const coll_t cid{spg_t{pg_t{0, 0}}};

  seastar::future<> set_up_fut() final {
    return tm_setup();
  }

  seastar::future<> tear_down_fut() final {
    return tm_teardown();
  }

  virtual seastar::future<> _init() final {
    return TMTestState::_init().then([this] {
      collection_manager.reset(
        new collection_manager::FlatCollectionManager(*tm));
      counting_coll_manager.reset(
        new counting_coll_manager_t(*collection_manager));
      manager.reset(new FLTreeOnodeManager(*tm, *counting_coll_manager));
    });
  }

  virtual seastar::future<> _destroy() final {
    manager.reset();
    counting_coll_manager.reset();
    collection_manager.reset();
    return TMTestState::_destroy();
  }

  virtual FuturizedStore::mkfs_ertr::future<> _mkfs() final {
    return TMTestState::_mkfs(
    ).safe_then([this] {
      return restart_fut();
    }).safe_then([this] {
      return repeat_eagain([this] {
        return seastar::do_with(
          create_mutate_transaction(),
          coll_root_t(),
          [this](auto &ref_t, auto &coll_root)
        {
          return with_trans_intr(*ref_t, [this, &coll_root](auto &t) {
            // mirrors SeaStore::Shard::mkfs_managers() + _create_collection():
            // meta's tree first, then the collection map, then register cid
            // and mkfs its tree.
            return manager->mkfs(t
            ).si_then([this, &t] {
              return collection_manager->mkfs(t);
            }).si_then([this, &t, &coll_root](auto cr) {
              coll_root = cr;
              tm->write_collection_root(t, coll_root);
              return collection_manager->create(
                coll_root, t, cid, coll_info_t(0, L_ADDR_NULL));
            }).si_then([this, &t, &coll_root] {
              if (coll_root.must_update()) {
                tm->write_collection_root(t, coll_root);
              }
              return manager->create_tree(t, cid);
            }).si_then([this, &t] {
              return submit_transaction_fut2(t);
            });
          });
        });
      });
    }).handle_error(
      crimson::ct_error::assert_all("Invalid error in _mkfs")
    );
  }

  template <typename F>
  void with_transaction(F&& f) {
    auto t = create_mutate_transaction();
    std::invoke(f, *t);
    submit_transaction(std::move(t));
  }

  template <typename F>
  void with_onode_write(iterator_t& it, F&& f) {
    with_transaction([this, &it, f=std::move(f)] (auto& t) {
      auto p_kv = *it;
      auto onode = with_trans_intr(t, [&](auto &t) {
        return manager->get_or_create_onode(t, cid, p_kv->key);
      }).unsafe_get();
      std::invoke(f, t, *onode, p_kv->value);
    });
  }

  void validate_onode(iterator_t& it) {
    with_transaction([this, &it] (auto& t) {
      auto p_kv = *it;
      auto onode = with_trans_intr(t, [&](auto &t) {
        return manager->get_onode(t, cid, p_kv->key);
      }).unsafe_get();
      p_kv->value.validate(*onode);
    });
  }

  void validate_erased(iterator_t& it) {
    with_transaction([this, &it] (auto& t) {
      auto p_kv = *it;
      auto exist = with_trans_intr(t, [&](auto &t) {
        return manager->contains_onode(t, cid, p_kv->key);
      }).unsafe_get();
      ceph_assert(exist == false);
    });
  }

  template <typename F>
  void with_onodes_process(
      const iterator_t& start, const iterator_t& end, F&& f) {
    std::vector<ghobject_t> oids;
    std::vector<onode_item_t*> items;
    auto it = start;
    while(it != end) {
      auto p_kv = *it;
      oids.emplace_back(p_kv->key);
      items.emplace_back(&p_kv->value);
      ++it;
    }
    with_transaction([&oids, &items, f=std::move(f)] (auto& t) mutable {
      std::invoke(f, t, oids, items);
    });
  }

  template <typename F>
  void with_onodes_write(
      const iterator_t& start, const iterator_t& end, F&& f) {
    with_onodes_process(start, end,
        [this, f=std::move(f)] (auto& t, auto& oids, auto& items) {
      auto onodes = with_trans_intr(t, [&](auto &t) {
        return manager->get_or_create_onodes(t, cid, oids);
      }).unsafe_get();
      for (auto tup : boost::combine(onodes, items)) {
        OnodeRef onode;
        onode_item_t* p_item;
        boost::tie(onode, p_item) = tup;
        std::invoke(f, t, *onode, *p_item);
      }
    });
  }

  void validate_onodes(
      const iterator_t& start, const iterator_t& end) {
    with_onodes_process(start, end,
        [this] (auto& t, auto& oids, auto& items) {
      for (auto tup : boost::combine(oids, items)) {
        ghobject_t oid;
        onode_item_t* p_item;
        boost::tie(oid, p_item) = tup;
        auto onode = with_trans_intr(t, [&](auto &t) {
          return manager->get_onode(t, cid, oid);
        }).unsafe_get();
        p_item->validate(*onode);
      }
    });
  }

  void validate_erased(
      const iterator_t& start, const iterator_t& end) {
    with_onodes_process(start, end,
        [this] (auto& t, auto& oids, auto& items) {
      for (auto& oid : oids) {
        auto exist = with_trans_intr(t, [&](auto &t) {
          return manager->contains_onode(t, cid, oid);
        }).unsafe_get();
        ceph_assert(exist == false);
      }
    });
  }

  static constexpr uint64_t LIST_LIMIT = 10;
  void validate_list_onodes(KVPool<onode_item_t>& pool) {
    with_onodes_process(pool.begin(), pool.end(),
        [this] (auto& t, auto& oids, auto& items) {
      std::vector<ghobject_t> listed_oids;
      auto start = ghobject_t();
      auto end = ghobject_t::get_max();
      assert(start < end);
      assert(start < oids[0]);
      assert(oids[0] < end);
      while (start != end) {
        auto [list_ret, list_end] = with_trans_intr(t, [&](auto &t) {
          return manager->list_onodes(t, cid, start, end, LIST_LIMIT);
        }).unsafe_get();
        listed_oids.insert(listed_oids.end(), list_ret.begin(), list_ret.end());
        start = list_end;
      }
      ceph_assert(oids.size() == listed_oids.size());
    });
  }

  // the same steps as SeaStore::Shard::_create_collection()
  void create_collection(Transaction &t, const coll_t &c) {
    auto coll_root = with_trans_intr(t, [&](auto &t) {
      return tm->read_collection_root(t);
    }).unsafe_get();
    with_trans_intr(t, [&](auto &t) {
      return collection_manager->create(
        coll_root, t, c, coll_info_t(0, L_ADDR_NULL));
    }).unsafe_get();
    if (coll_root.must_update()) {
      tm->write_collection_root(t, coll_root);
    }
    with_trans_intr(t, [&](auto &t) {
      return manager->create_tree(t, c);
    }).unsafe_get();
  }

  // the same steps as SeaStore::Shard::_remove_collection()
  void remove_collection(Transaction &t, const coll_t &c) {
    auto coll_root = with_trans_intr(t, [&](auto &t) {
      return tm->read_collection_root(t);
    }).unsafe_get();
    with_trans_intr(t, [&](auto &t) {
      return collection_manager->remove(coll_root, t, c);
    }).unsafe_get();
    manager->remove_tree(c);
    if (coll_root.must_update()) {
      tm->write_collection_root(t, coll_root);
    }
  }

  // get_onode(): true if found, false on enoent
  bool get_onode(Transaction &t, const coll_t &c, const ghobject_t &oid) {
    return with_trans_intr(t, [&](auto &t) {
      return manager->get_onode(t, c, oid);
    }).safe_then([](auto) {
      return seastar::make_ready_future<bool>(true);
    }).handle_error(
      crimson::ct_error::enoent::handle([] {
        return seastar::make_ready_future<bool>(false);
      }),
      crimson::ct_error::assert_all("unexpected error in get_onode")
    ).get();
  }

  bool contains_onode(Transaction &t, const coll_t &c, const ghobject_t &oid) {
    return with_trans_intr(t, [&](auto &t) {
      return manager->contains_onode(t, c, oid);
    }).unsafe_get();
  }

  std::size_t count_onodes(Transaction &t, const coll_t &c) {
    auto [objects, next] = with_trans_intr(t, [&](auto &t) {
      return manager->list_onodes(
        t, c, ghobject_t(), ghobject_t::get_max(), LIST_LIMIT);
    }).unsafe_get();
    return objects.size();
  }

  fltree_onode_manager_test_t() {}
};

TEST_P(fltree_onode_manager_test_t, 1_single)
{
  run_async([this] {
    uint64_t block_size = tm->get_block_size();
    auto pool = KVPool<onode_item_t>::create_range({0, 1}, {128, 256}, block_size);
    auto iter = pool.begin();
    with_onode_write(iter, [](auto& t, auto& onode, auto& item) {
      item.initialize(t, onode);
    });
    validate_onode(iter);

    with_onode_write(iter, [](auto& t, auto& onode, auto& item) {
      item.modify(t, onode);
    });
    validate_onode(iter);

    validate_list_onodes(pool);

    with_onode_write(iter, [this](auto& t, auto& onode, auto& item) {
      OnodeRef onode_ref = &onode;
      with_trans_intr(t, [&](auto &t) {
        return manager->erase_onode(t, cid, onode_ref);
      }).unsafe_get();
    });
    validate_erased(iter);
  });
}

TEST_P(fltree_onode_manager_test_t, 2_synthetic)
{
  run_async([this] {
    uint64_t block_size = tm->get_block_size();
    auto pool = KVPool<onode_item_t>::create_range(
        {0, 10000}, {32, 64, 128, 256, 512}, block_size);
    auto start = pool.begin();
    auto end = pool.end();
    with_onodes_write(start, end,
        [](auto& t, auto& onode, auto& item) {
      item.initialize(t, onode);
    });
    restart();
    validate_onodes(start, end);

    validate_list_onodes(pool);

    auto rd_start = pool.random_begin();
    auto rd_end = rd_start + 50;
    with_onodes_write(rd_start, rd_end,
        [](auto& t, auto& onode, auto& item) {
      item.modify(t, onode);
    });
    restart();
    validate_onodes(start, end);

    pool.shuffle();
    rd_start = pool.random_begin();
    rd_end = rd_start + 50;
    with_onodes_write(rd_start, rd_end,
        [](auto& t, auto& onode, auto& item) {
      item.modify(t, onode);
    });
    restart();
    validate_onodes(start, end);

    pool.shuffle();
    rd_start = pool.random_begin();
    rd_end = rd_start + 50;
    with_onodes_write(rd_start, rd_end,
        [this](auto& t, auto& onode, auto& item) {
      OnodeRef onode_ref = &onode;
      with_trans_intr(t, [&](auto &t) {
        return manager->erase_onode(t, cid, onode_ref);
      }).unsafe_get();
    });
    restart();
    validate_erased(rd_start, rd_end);
    pool.erase_from_random(rd_start, rd_end);
    start = pool.begin();
    end = pool.end();
    validate_onodes(start, end);

    validate_list_onodes(pool);
  });
}

TEST_P(fltree_onode_manager_test_t, 3_collection_node_reads)
{
  run_async([this] {
    uint64_t block_size = tm->get_block_size();
    auto pool = KVPool<onode_item_t>::create_range(
        {0, 10}, {128, 256}, block_size);
    with_onodes_write(pool.begin(), pool.end(),
        [](auto& t, auto& onode, auto& item) {
      item.initialize(t, onode);
    });
    restart();
    // The transaction holds the onodes it found, like SeaStore does, so the
    // onode tree root stays loaded: the first lookup reads the collection
    // node, and the next lookups do not.
    for (int round = 0; round < 2; ++round) {
      with_onodes_process(pool.begin(), pool.end(),
          [this](auto& t, auto& oids, auto& items) {
        counting_coll_manager->coll_node_reads = 0;
        std::vector<OnodeRef> held;
        for (auto tup : boost::combine(oids, items)) {
          ghobject_t oid;
          onode_item_t* p_item;
          boost::tie(oid, p_item) = tup;
          auto onode = with_trans_intr(t, [&](auto &t) {
            return manager->get_onode(t, cid, oid);
          }).unsafe_get();
          p_item->validate(*onode);
          held.push_back(onode);
          EXPECT_TRUE(contains_onode(t, cid, oid));
        }
        EXPECT_EQ(count_onodes(t, cid), LIST_LIMIT);
        EXPECT_EQ(counting_coll_manager->coll_node_reads, 1u);
      });
    }
    // Nothing holds the root between the lookups, so each lookup loads it
    // again: one collection node read for each lookup, not two.
    with_onodes_process(pool.begin(), pool.end(),
        [this](auto& t, auto& oids, auto& items) {
      for (auto& oid : oids) {
        counting_coll_manager->coll_node_reads = 0;
        EXPECT_TRUE(get_onode(t, cid, oid));
        EXPECT_EQ(counting_coll_manager->coll_node_reads, 1u);
        counting_coll_manager->coll_node_reads = 0;
        EXPECT_TRUE(contains_onode(t, cid, oid));
        EXPECT_EQ(counting_coll_manager->coll_node_reads, 1u);
      }
    });
  });
}

TEST_P(fltree_onode_manager_test_t, 4_collection_lifecycle)
{
  run_async([this] {
    const coll_t other{spg_t{pg_t{1, 0}}};
    uint64_t block_size = tm->get_block_size();
    auto pool = KVPool<onode_item_t>::create_range(
        {0, 1}, {128, 256}, block_size);
    auto p_kv = *pool.begin();
    const auto oid = p_kv->key;

    // an onode in the first collection, to check at the end that it is
    // not affected
    with_transaction([&](auto& t) {
      auto onode = with_trans_intr(t, [&](auto &t) {
        return manager->get_or_create_onode(t, cid, oid);
      }).unsafe_get();
      p_kv->value.initialize(t, *onode);
    });

    with_transaction([&](auto& t) {
      // the collection does not exist yet: not found, and no assert
      EXPECT_FALSE(get_onode(t, other, oid));
      EXPECT_FALSE(contains_onode(t, other, oid));
      EXPECT_EQ(count_onodes(t, other), 0u);

      // made in this transaction: mkfs loads the new root, so the
      // lookups do not read the collection node
      create_collection(t, other);
      auto onode = with_trans_intr(t, [&](auto &t) {
        return manager->get_or_create_onode(t, other, oid);
      }).unsafe_get();
      p_kv->value.initialize(t, *onode);
      counting_coll_manager->coll_node_reads = 0;
      EXPECT_TRUE(get_onode(t, other, oid));
      EXPECT_TRUE(contains_onode(t, other, oid));
      EXPECT_EQ(counting_coll_manager->coll_node_reads, 0u);
    });

    restart();
    with_transaction([&](auto& t) {
      counting_coll_manager->coll_node_reads = 0;
      OnodeRef onode = with_trans_intr(t, [&](auto &t) {
        return manager->get_onode(t, other, oid);
      }).unsafe_get();
      p_kv->value.validate(*onode);
      EXPECT_TRUE(contains_onode(t, other, oid));
      EXPECT_EQ(counting_coll_manager->coll_node_reads, 1u);
    });

    with_transaction([&](auto& t) {
      // the root is loaded in this transaction; after the removal the
      // collection is not found
      OnodeRef onode = with_trans_intr(t, [&](auto &t) {
        return manager->get_onode(t, other, oid);
      }).unsafe_get();
      with_trans_intr(t, [&](auto &t) {
        return manager->erase_onode(t, other, onode);
      }).unsafe_get();
      remove_collection(t, other);
      EXPECT_FALSE(get_onode(t, other, oid));
      EXPECT_FALSE(contains_onode(t, other, oid));
      EXPECT_EQ(count_onodes(t, other), 0u);
    });

    // after the commit, the removed collection is still not found, and
    // the onode in the first collection is still there
    with_transaction([&](auto& t) {
      EXPECT_FALSE(get_onode(t, other, oid));
      OnodeRef onode = with_trans_intr(t, [&](auto &t) {
        return manager->get_onode(t, cid, oid);
      }).unsafe_get();
      p_kv->value.validate(*onode);
      EXPECT_EQ(count_onodes(t, cid), 1u);
    });
  });
}

TEST_P(fltree_onode_manager_test_t, zero_cow_update_abort_concurrent_read_and_crc_replay)
{
  run_async([this] {
    auto restore = seastar::defer([] {
      crimson::common::local_conf().set_val(
        "seastore_delta_crc_check", "false").get();
    });
    crimson::common::local_conf().set_val(
      "seastore_delta_crc_check", "true").get();
    restart();

    uint64_t block_size = tm->get_block_size();
    auto pool = KVPool<onode_item_t>::create_range(
      {0, 4}, {128, 256}, block_size);
    std::vector<std::decay_t<decltype(*pool.begin())>> items;
    with_transaction([&](auto& t) {
      for (auto it = pool.begin(); it != pool.end(); ++it) {
        auto p_kv = *it;
        auto onode = with_trans_intr(t, [&](auto &t) {
          return manager->get_or_create_onode(t, cid, p_kv->key);
        }).unsafe_get();
        p_kv->value.initialize(t, *onode);
        items.push_back(p_kv);
      }
    });
    ASSERT_GE(items.size(), 4u);

    // 1. Solo MUTATE updates via FLTreeOnode (exercises tree_cursor_t::Cache::maybe_duplicate
    //    with borrowed buffer) then abort without committing.
    {
      auto tw = create_mutate_transaction();
      auto onode0 = with_trans_intr(*tw, [&](auto &t) {
        return manager->get_onode(t, cid, items[0]->key);
      }).unsafe_get();
      auto tmp_item = items[0]->value;
      tmp_item.modify(*tw, *onode0);
      auto onode1 = with_trans_intr(*tw, [&](auto &t) {
        return manager->get_onode(t, cid, items[1]->key);
      }).unsafe_get();
      auto tmp_item1 = items[1]->value;
      tmp_item1.modify(*tw, *onode1);
      // Drop tw without committing -> undo replays onto prior
    }
    // Verify pre-mutation values intact after abort
    {
      auto tr = create_read_transaction();
      for (size_t i = 0; i < 4; ++i) {
        auto onode = with_trans_intr(*tr, [&](auto &t) {
          return manager->get_onode(t, cid, items[i]->key);
        }).unsafe_get();
        items[i]->value.validate(*onode);
      }
    }

    // 2. Solo MUTATE update + concurrent validated READ mid-flight + commit + replay
    {
      auto tw = create_mutate_transaction();
      auto onode2 = with_trans_intr(*tw, [&](auto &t) {
        return manager->get_onode(t, cid, items[2]->key);
      }).unsafe_get();
      auto orig_item2 = items[2]->value;
      items[2]->value.modify(*tw, *onode2);

      // Concurrent READ must lazily materialize prior and see pre-mutation state
      auto tr = create_read_transaction();
      auto r_onode2 = with_trans_intr(*tr, [&](auto &t) {
        return manager->get_onode(t, cid, items[2]->key);
      }).unsafe_get();
      orig_item2.validate(*r_onode2);
      tr.reset();

      submit_transaction(std::move(tw));
    }

    // Replay with seastore_delta_crc_check=true and verify all onodes
    restart();
    {
      auto tr = create_read_transaction();
      for (auto &it : items) {
        auto onode = with_trans_intr(*tr, [&](auto &t) {
          return manager->get_onode(t, cid, it->key);
        }).unsafe_get();
        it->value.validate(*onode);
      }
    }
  });
}

INSTANTIATE_TEST_SUITE_P(
  fltree_onode__manager_test,
  fltree_onode_manager_test_t,
  ::testing::Combine(
    ::testing::Values (
      "segmented",
      "circularbounded"
    ),
    ::testing::Values(
      integrity_check_t::FULL_CHECK)
  )
);
