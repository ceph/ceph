// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/crimson/gtest_seastar.h"

#include "test/crimson/seastore/transaction_manager_test_state.h"

#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/segment_manager.h"
#include "crimson/os/seastore/object_data_handler.h"
#include "crimson/os/seastore/omap_manager.h"
#include "crimson/os/seastore/omap_manager/btree/omap_btree_node_impl.h"
#include "crimson/os/seastore/omap_manager/log/log_manager.h"

#include "test/crimson/seastore/test_block.h"

using namespace crimson;
using namespace crimson::os;
using namespace crimson::os::seastore;
using namespace std;

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_test);
  }
}

const int STR_LEN = 50;

// Depth-driven tests: under ASan a larger value lowers leaf fanout, reaching
// the same tree depth (same split/merge paths) with far fewer keys. Keep it
// < leaf capacity()/4 (16KB) to avoid value_too_large (exceeds_max_kv_limit).
#ifndef __has_feature
#define __has_feature(x) 0
#endif
#if __has_feature(address_sanitizer) || defined(__SANITIZE_ADDRESS__)
static constexpr bool omap_under_asan = true;
#else
static constexpr bool omap_under_asan = false;
#endif
static constexpr int tree_growth_value_size = omap_under_asan ? 8192 : 512;

std::string rand_name(const int len)
{
  std::string ret;
  ret.reserve(len);
  for (int i = 0; i < len; ++i) {
    ret.append(1, (char)(rand() % ('z' - '0')) + '0');
  }
  return ret;
}

bufferlist rand_buffer(const int len) {
  bufferptr ptr(len);
  for (auto i = ptr.c_str(); i < ptr.c_str() + len; ++i) {
    *i = (char)rand();
  }
  bufferlist bl;
  bl.append(ptr);
  return bl;
}

struct omap_manager_test_t :
  public seastar_test_suite_t,
  TMTestState {

  OMapManagerRef omap_manager;

  omap_manager_test_t() {}

  seastar::future<> set_up_fut() final {
    return tm_setup().then([this] {
      omap_manager = omap_manager::create_omap_manager(*tm);
      return seastar::now();
    });
  }

  seastar::future<> tear_down_fut() final {
    return tm_teardown().then([this] {
      omap_manager.reset();
      return seastar::now();
    });
  }

  using test_omap_t = std::map<std::string, ceph::bufferlist>;
  test_omap_t test_omap_mappings;

  void set_key(
    omap_root_t &omap_root,
    Transaction &t,
    const string &key,
    const bufferlist &val) {
    with_trans_intr(
      t,
      [&, this](auto &t) {
	return omap_manager->omap_set_key(omap_root, t, key, val);
      }).unsafe_get();
    test_omap_mappings[key] = val;
  }

  void set_key(
    omap_root_t &omap_root,
    Transaction &t,
    const string &key,
    const string &val) {
    bufferlist bl;
    bl.append(val);
    set_key(omap_root, t, key, bl);
  }

  // Returns true if the insert fails with value_too_large. The test
  // mappings do not change.
  bool set_key_too_large(
    omap_root_t &omap_root,
    Transaction &t,
    const string &key,
    const bufferlist &val) {
    bool too_large = false;
    with_trans_intr(t, [&, this](auto &t) {
      return omap_manager->omap_set_key(omap_root, t, key, val);
    }).handle_error(
      crimson::ct_error::value_too_large::handle([&too_large] {
        too_large = true;
        return seastar::now();
      }),
      crimson::ct_error::assert_all("unexpected error")
    ).get();
    return too_large;
  }

  std::string set_random_key(
    omap_root_t &omap_root,
    Transaction &t,
    bool variable_length = false) {
    // Generates a random number in the range [4, 128].
    auto randu = []() -> int { return 4 + (std::rand() % 125); };
    auto key = rand_name(variable_length ? randu() : STR_LEN);
    set_key(omap_root, t, key,
	    rand_buffer(variable_length ? randu() : STR_LEN));

    return key;
  }

  std::vector<std::string> set_random_keys(
    omap_root_t &omap_root,
    Transaction &t,
    size_t count) {
    std::map<std::string, ceph::bufferlist> kvs;
    std::vector<std::string> keys;
    keys.reserve(count);

    while (kvs.size() < count) {
      auto k = rand_name(STR_LEN);
      auto v = rand_buffer(STR_LEN);
      // 'inserted' will be true only if the key did not already exist.
      if (auto [_, inserted] = kvs.emplace(k, v); inserted) {
        test_omap_mappings[k] = v;
        keys.push_back(k);
      }
    }

    with_trans_intr(
      t,
      [&, this](auto &t) {
        return omap_manager->omap_set_keys(omap_root, t, std::move(kvs));
      }).unsafe_get();

    return keys;
  }

  void get_value(
    omap_root_t &omap_root,
    Transaction &t,
    const string &key) {
    auto ret = with_trans_intr(
      t,
      [&, this](auto &t) {
	return omap_manager->omap_get_value(omap_root, t, key);
      }).unsafe_get();
    auto iter = test_omap_mappings.find(key);
    if (iter == test_omap_mappings.end()) {
      EXPECT_FALSE(ret);
    } else {
      EXPECT_TRUE(ret);
      if (ret) {
	EXPECT_TRUE(*ret == iter->second);
      }
    }
  }

  void rm_key(
    omap_root_t &omap_root,
    Transaction &t,
    const string &key) {
    with_trans_intr(
      t,
      [&, this](auto &t) {
	return omap_manager->omap_rm_key(omap_root, t, key);
      }).unsafe_get();
    test_omap_mappings.erase(test_omap_mappings.find(key));
  }

  std::vector<std::string> rm_key_range(
    omap_root_t &omap_root,
    Transaction &t,
    const std::string &first,
    const std::string &last) {
    logger().debug("rm keys in range {} ~ {}", first, last);

    with_trans_intr(
      t,
      [&, this](auto &t) {
      return omap_manager->omap_rm_key_range(
        omap_root, t, first, last);
    }).unsafe_get();

    std::vector<std::string> keys;
    for (auto iter = test_omap_mappings.begin();
      iter != test_omap_mappings.end(); ) {
      if (iter->first >= first && iter->first < last) {
        keys.push_back(iter->first);
        iter = test_omap_mappings.erase(iter);
      } else {
        iter++;
      }
      if (iter->first >= last) {
        break;
      }
    }
    return keys;
  }

  unsigned count_live_omap_extents() {
    auto t = create_read_transaction();
    unsigned count = 0;
    with_trans_intr(*t, [this, &count](auto &t) {
      return tm->get_lba_manager()->scan_mapped_space(
        t,
        [&count](paddr_t paddr, extent_len_t len, extent_types_t type, laddr_t laddr) {
          if (type == extent_types_t::OMAP_INNER ||
              type == extent_types_t::OMAP_LEAF) {
            count++;
          }
        });
    }).unsafe_get();
    return count;
  }

  template <typename T>
  CachedExtentRef load_extent(Transaction &t, laddr_t laddr, extent_len_t len) {
    return with_trans_intr(t, [&, this](auto &t) {
      return tm->read_extent<T>(t, laddr, len);
    }).unsafe_get().extent;
  }

  // All inner nodes of the omap trees, and some of the leaves. They must have
  // been used before, a lookup sets their key range.
  std::vector<CachedExtentRef> get_omap_nodes(
    Transaction &t, unsigned max_leaves) {
    std::vector<std::pair<laddr_t, extent_len_t>> inners, leaves;
    with_trans_intr(t, [&, this](auto &t) {
      return tm->get_lba_manager()->scan_mapped_space(
        t,
        [&](paddr_t, extent_len_t len, extent_types_t type, laddr_t laddr) {
          if (type == extent_types_t::OMAP_INNER) {
            inners.emplace_back(laddr, len);
          } else if (type == extent_types_t::OMAP_LEAF &&
                     leaves.size() < max_leaves) {
            leaves.emplace_back(laddr, len);
          }
        });
    }).unsafe_get();
    std::vector<CachedExtentRef> nodes;
    for (auto &i : inners) {
      nodes.push_back(
        load_extent<omap_manager::OMapInnerNode>(t, i.first, i.second));
    }
    for (auto &i : leaves) {
      nodes.push_back(
        load_extent<omap_manager::OMapLeafNode>(t, i.first, i.second));
    }
    return nodes;
  }

  // The root extent that the laddr index holds for omap_root, or null.
  CachedExtentRef get_indexed_root(const omap_root_t &omap_root) {
    auto t = create_read_transaction();
    auto type = omap_root.get_depth() > 1
      ? extent_types_t::OMAP_INNER
      : extent_types_t::OMAP_LEAF;
    return with_trans_intr(*t, [&, this](auto &t) {
      return cache->laddr_index_lookup(t, type, omap_root.get_location());
    }).unsafe_get();
  }

  void list(
    const omap_root_t &omap_root,
    Transaction &t,
    const std::optional<std::string> &first,
    const std::optional<std::string> &last,
    size_t max = 128,
    bool first_inclusive = false,
    bool last_inclusive = false) {

    if (first && last) {
      logger().debug("list on {} ~ {}", *first, *last);
    } else if (first) {
      logger().debug("list on {} ~ end", *first);
    } else if (last) {
      logger().debug("list on start ~ {}", *last);
    } else {
      logger().debug("list on start ~ end");
    }

    auto config = OMapManager::omap_list_config_t()
      .with_max(max)
      .with_inclusive(first_inclusive, last_inclusive);

    auto [complete, results] = with_trans_intr(
      t,
      [&, this](auto &t) {
	return omap_manager->omap_list(omap_root, t, first, last, config);
      }).unsafe_get();

    test_omap_t::iterator it, lit;
    if (first) {
      it = config.first_inclusive ?
	test_omap_mappings.lower_bound(*first) :
	test_omap_mappings.upper_bound(*first);
    } else {
      it = test_omap_mappings.begin();
    }
    if (last) {
      lit = config.last_inclusive ?
	test_omap_mappings.upper_bound(*last) :
	test_omap_mappings.lower_bound(*last);
    } else {
      lit = test_omap_mappings.end();
    }

    for (auto &&[k, v]: results) {
      EXPECT_NE(it, test_omap_mappings.end());
      if (it == test_omap_mappings.end()) {
	return;
      }
      EXPECT_EQ(k, it->first);
      EXPECT_EQ(v, it->second);
      it++;
    }
    if (it == lit) {
      EXPECT_TRUE(complete);
    } else {
      EXPECT_EQ(results.size(), max);
    }
  }

  ObjectStore::omap_iter_ret_t  check_iterate(std::string_view key,
                                              std::string_view val,
                                              ObjectStore::omap_iter_seek_t &start_from)
  {
    static uint32_t current_index = 0;
    static uint32_t last_index = 0;
    static bool check_start = true;

    if (check_start && start_from.seek_position != "") {
      if (start_from.seek_type == ObjectStore::omap_iter_seek_t::LOWER_BOUND) {
        EXPECT_TRUE(start_from.seek_position == key);
      } else {
        EXPECT_TRUE(start_from.seek_position < key);
      }
      check_start = false;
    }

    auto iter = test_omap_mappings.find(std::string(key));
    EXPECT_TRUE(iter != test_omap_mappings.end());
    ceph::bufferlist bl = iter->second;
    std::string result(bl.c_str(), bl.length());
    EXPECT_TRUE(result == val);
    current_index = std::distance(test_omap_mappings.begin(), iter);
    if (last_index != 0) {
      EXPECT_EQ(last_index + 1, current_index);
    }
    last_index = current_index;

    if (current_index > test_omap_mappings.size() - 10) {
      current_index = 0;
      last_index = 0;
      check_start = true;
      return ObjectStore::omap_iter_ret_t::STOP;
    } else {
      return ObjectStore::omap_iter_ret_t::NEXT;
    }
 }

  void iterate(
    const omap_root_t &omap_root,
    Transaction &t,
    ObjectStore::omap_iter_seek_t &start_from,
    OMapManager::omap_iterate_cb_t callback) {

    if (start_from.seek_type == ObjectStore::omap_iter_seek_t::LOWER_BOUND) {
      logger().debug("iterate lower bound on {}", start_from.seek_position);
    } else {
      logger().debug("iterate upper bound on {}", start_from.seek_position);
    }

    auto ret = with_trans_intr(
      t,
      [&, this](auto &t) {
        return omap_manager->omap_iterate(omap_root, t, start_from, callback);
      }).unsafe_get();

    EXPECT_EQ(ret, ObjectStore::omap_iter_ret_t::STOP);
  }

  void clear(
    omap_root_t &omap_root,
    Transaction &t) {
    with_trans_intr(
      t,
      [&, this](auto &t) {
	return omap_manager->omap_clear(omap_root, t);
      }).unsafe_get();
    EXPECT_EQ(omap_root.get_location(), L_ADDR_NULL);
  }

  bool check_mappings_fastpath(omap_root_t &omap_root, Transaction &t) {
    auto config = OMapManager::omap_list_config_t()
      .without_max()
      .with_inclusive(true, true);

    std::optional<std::string> null_key = std::nullopt;
    auto [complete, omap_list] = with_trans_intr(t, [&, this](auto &t) {
      return omap_manager->omap_list(
        omap_root, t, null_key, null_key, config); /* from start to end */
    }).unsafe_get();

    if (omap_list.size() != test_omap_mappings.size()) { return false; }
    return std::equal(test_omap_mappings.begin(),
                      test_omap_mappings.end(),
                      omap_list.begin(),
                      [](const auto &a, const auto &b) {
                        return a.first == b.first && a.second == b.second;
    });
  }

  void check_mappings_slowpath(omap_root_t &omap_root, Transaction &t) {
    for (const auto &i: test_omap_mappings){
      get_value(omap_root, t, i.first);
    }
  }

  void check_mappings(omap_root_t &omap_root, Transaction &t) {
    if (!check_mappings_fastpath(omap_root, t)) {
      check_mappings_slowpath(omap_root, t);
    }
  }

  void check_mappings(omap_root_t &omap_root) {
    auto t = create_read_transaction();
    check_mappings(omap_root, *t);
  }

  std::vector<std::string> get_mapped_keys() {
    std::vector<std::string> mkeys;
    mkeys.reserve(test_omap_mappings.size());
    for (auto &k: test_omap_mappings) {
      mkeys.push_back(k.first);
    }
    return mkeys;
  }

  void replay() {
    restart();
    omap_manager = omap_manager::create_omap_manager(*tm);
  }

  auto initialize() {
    auto t = create_mutate_transaction();
    omap_root_t omap_root = with_trans_intr(
      *t,
      [this](auto &t) {
	auto hint = laddr_hint_t::create_global_md_hint();
	return omap_manager->initialize_omap(t, hint,
	  omap_type_t::OMAP);
      }).unsafe_get();
    submit_transaction(std::move(t));
    return omap_root;
  }
};

TEST_P(omap_manager_test_t, set_key)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    for (int i = 0; i < 8; ++i) {
      auto t = create_mutate_transaction();
      set_random_key(omap_root, *t);
      check_mappings(omap_root, *t);
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }
  });
}

// SeaStore gives omap_manager::get_max_kv_length() to the OSD, which
// rejects larger entries before it builds a transaction. The value must
// match the leaf rule: the largest entry fits, one more byte returns
// value_too_large.
TEST_P(omap_manager_test_t, max_kv_length)
{
  run_async([this] {
    const uint64_t max_kv = omap_manager::get_max_kv_length();
    EXPECT_EQ(max_kv, 16382u);

    omap_root_t omap_root = initialize();
    {
      auto t = create_mutate_transaction();
      const std::string key(16, 'k');
      set_key(omap_root, *t, key, std::string(max_kv - key.size(), 'v'));
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }
    {
      // Same key length, one more byte of value
      auto t = create_mutate_transaction();
      const std::string key(16, 'j');
      bufferlist val;
      val.append(std::string(max_kv - key.size() + 1, 'v'));
      EXPECT_TRUE(set_key_too_large(omap_root, *t, key, val));
    }
    check_mappings(omap_root);
  });
}

// SeaStore gives omap_manager::get_max_key_length() to the OSD, which
// rejects longer omap keys. The value must match the inner node rule,
// which applies once the tree has inner nodes: the longest key fits, one
// more byte returns value_too_large.
TEST_P(omap_manager_test_t, max_key_length)
{
  run_async([this] {
    const uint64_t max_key = omap_manager::get_max_key_length();
    EXPECT_EQ(max_key, 2030u);
    EXPECT_LT(max_key, omap_manager::get_max_kv_length());

    omap_root_t omap_root = initialize();
    while (omap_root.get_depth() < 2) {
      auto t = create_mutate_transaction();
      for (int i = 0; i < 64; i++) {
        set_key(omap_root, *t, rand_name(STR_LEN),
                rand_buffer(tree_growth_value_size));
      }
      submit_transaction(std::move(t));
    }
    {
      auto t = create_mutate_transaction();
      set_key(omap_root, *t, std::string(max_key, 'k'), std::string("v"));
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }
    {
      auto t = create_mutate_transaction();
      bufferlist val;
      val.append("v");
      EXPECT_TRUE(set_key_too_large(
        omap_root, *t, std::string(max_key + 1, 'j'), val));
    }
    check_mappings(omap_root);
  });
}

TEST_P(omap_manager_test_t, set_keys)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    for (int i = 0; i < 8; ++i) {
      auto t = create_mutate_transaction();
      set_random_keys(omap_root, *t, std::pow(2, i));
      check_mappings(omap_root, *t);
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }
  });
}

TEST_P(omap_manager_test_t, rm_key)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    auto t = create_mutate_transaction();
    set_random_keys(omap_root, *t, 8);
    submit_transaction(std::move(t));
    check_mappings(omap_root);

    while (test_omap_mappings.size() > 0) {
      auto t = create_mutate_transaction();
      rm_key(omap_root, *t, test_omap_mappings.begin()->first);
      check_mappings(omap_root, *t);
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }
  });
}

TEST_P(omap_manager_test_t, rm_key_range)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    auto t = create_mutate_transaction();
    set_random_keys(omap_root, *t, 1200);
    submit_transaction(std::move(t));
    check_mappings(omap_root);

    std::vector<std::string> keys;
    for (const auto& [k, _] : test_omap_mappings) {
      keys.push_back(k);
    }

    logger().debug("== delete the middle 400 keys");
    {
      auto t = create_mutate_transaction();
      rm_key_range(omap_root, *t, keys[400], keys[799]);
      check_mappings(omap_root, *t);
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }

    logger().debug("== delete the first 400 keys");
    {
      auto t = create_mutate_transaction();
      rm_key_range(omap_root, *t, keys[0], keys[399]);
      check_mappings(omap_root, *t);
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }

    logger().debug("== delete the last 400 keys");
    {
      auto t = create_mutate_transaction();
      rm_key_range(omap_root, *t, keys[800], keys[1199]);
      check_mappings(omap_root, *t);
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }
  });
}

TEST_P(omap_manager_test_t, leafnode_split_merge_balancing)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    // Insert enough keys to grow tree depth to 2, ensuring the first
    // internal node is created via leaf node split.
    logger().debug("== first leaf node split");
    while (omap_root.get_depth() < 2) {
      auto t = create_mutate_transaction();
      for (int i = 0; i < 64; i++) {
        set_random_key(omap_root, *t);
      }
      check_mappings(omap_root, *t);
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }

    // Insert the same total number of keys again to force additional
    // leaf node splits under the same internal node.
    logger().debug("== second leaf node split");
    auto keys_for_leaf_split = test_omap_mappings.size();
    auto t = create_mutate_transaction();
    for (unsigned i = 0; i < keys_for_leaf_split; ++i) {
      set_random_key(omap_root, *t);
    }
    check_mappings(omap_root, *t);
    submit_transaction(std::move(t));
    check_mappings(omap_root);

    // Remove keys to trigger leaf node merges and balancing,
    // eventually contracting the tree back to depth 1.
    logger().debug("== merges and balancing");
    while (omap_root.get_depth() > 1) {
      auto it = std::next(test_omap_mappings.begin(), test_omap_mappings.size()/2);
      std::string first = it->first;
      std::string last = std::next(it, 64)->first;

      auto t = create_mutate_transaction();
      rm_key_range(omap_root, *t, first, last);
      check_mappings(omap_root, *t);
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }
    auto final_count = count_live_omap_extents();
    logger().debug("leafnode_split_merge_balancing final live omap extents: {}",
                   final_count);
    // After contracting back to depth 1, the tree consists of exactly the root leaf node.
    EXPECT_EQ(final_count, 1U);

    logger().debug("== clearing entire tree and verifying no leaks");
    auto t_clear = create_mutate_transaction();
    clear(omap_root, *t_clear);
    submit_transaction(std::move(t_clear));
    EXPECT_EQ(count_live_omap_extents(), 0U);
  });
}

TEST_P(omap_manager_test_t, innernode_split_merge_balancing)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    // Grow tree depth to 3 so that inner nodes are created
    // at depth 2 via inner node splits.
    logger().debug("== first inner node split");
    while (omap_root.get_depth() < 3) {
      auto t = create_mutate_transaction();
      for (int i = 0; i < 64; i++) {
        // Use large value size to accelerate tree growth.
        auto key = rand_name(STR_LEN);
        set_key(omap_root, *t, key, rand_buffer(tree_growth_value_size));
      }
      submit_transaction(std::move(t));
    }
    check_mappings(omap_root);

    // Insert the same total number of keys again to force additional
    // inner node splits under the same internal node.
    logger().debug("== second inner node split");
    auto keys_for_leaf_split = test_omap_mappings.size();
    auto t = create_mutate_transaction();
    for (unsigned i = 0; i < keys_for_leaf_split; ++i) {
      // Use large value size to accelerate tree growth.
      auto key = rand_name(STR_LEN);
      set_key(omap_root, *t, key, rand_buffer(tree_growth_value_size));
      if (i % 64 == 0) {
        submit_transaction(std::move(t));
        t = create_mutate_transaction();
      }
    }
    submit_transaction(std::move(t));
    check_mappings(omap_root);

    // Remove keys to trigger leaf node merges and balancing,
    // eventually contracting the tree back to depth 2.
    logger().debug("== merges and balancing");
    while (omap_root.get_depth() > 2) {
      auto it = std::next(test_omap_mappings.begin(), test_omap_mappings.size()/2);
      std::string first = it->first;
      std::string last = std::next(it, 64)->first;

      auto t = create_mutate_transaction();
      rm_key_range(omap_root, *t, first, last);
      submit_transaction(std::move(t));
    }
    check_mappings(omap_root);
    auto final_count = count_live_omap_extents();
    logger().debug("innernode_split_merge_balancing final live omap extents: {}",
                   final_count);
    // Bound derivation: 64 KiB OMAP_LEAF_BLOCK_SIZE / ~580 B entry size (50 B key + 512 B value
    // + overhead) => healthy post-merge leaves hold >=55 entries, so count is <= size / 55 + C.
    // Scale with the value size; at 512 B this is the original size / 40.
    const unsigned entries_per_leaf = std::max(40 * 512 / tree_growth_value_size, 1);
    EXPECT_LE(final_count, test_omap_mappings.size() / entries_per_leaf + 20U);

    logger().debug("== clearing entire tree and verifying no leaks");
    auto t_clear = create_mutate_transaction();
    clear(omap_root, *t_clear);
    submit_transaction(std::move(t_clear));
    EXPECT_EQ(count_live_omap_extents(), 0U);
  });
}

// The trimmer rewrites nodes of the tree in a transaction that also splits a
// data extent.
TEST_P(omap_manager_test_t, rewrite_with_split_data_extent)
{
  run_async([this] {
    constexpr extent_len_t DATA_SIZE = 64 << 10;
    omap_root_t omap_root = initialize();
    while (omap_root.get_depth() < 3) {
      auto t = create_mutate_transaction();
      for (int i = 0; i < 64; i++) {
        set_key(omap_root, *t, rand_name(STR_LEN),
                rand_buffer(tree_growth_value_size));
      }
      submit_transaction(std::move(t));
    }

    laddr_t data_addr = L_ADDR_NULL;
    {
      auto t = create_mutate_transaction();
      auto extents = with_trans_intr(*t, [this](auto &t) {
        return tm->alloc_data_extents<ObjectDataBlock>(
          t,
          laddr_hint_t::create_fresh_object_data_hint(
            0, 1, 0, laddr_t::UNIT_SIZE),
          DATA_SIZE);
      }).unsafe_get();
      ASSERT_EQ(extents.size(), 1U);
      data_addr = extents.front()->get_laddr();
      submit_transaction(std::move(t));
    }

    std::vector<CachedExtentRef> to_rewrite;
    {
      auto t = create_read_transaction();
      check_mappings(omap_root, *t);
      to_rewrite = get_omap_nodes(*t, 8);
      to_rewrite.push_back(
        load_extent<ObjectDataBlock>(*t, data_addr, DATA_SIZE));
    }
    epm->set_max_extent_size(DATA_SIZE / 8);
    {
      auto t = tm->create_transaction(
        Transaction::src_t::TRIM_DIRTY, "test_rewrite", CACHE_HINT_NOCACHE);
      with_trans_intr(*t, [this, &to_rewrite](auto &t) {
        return tm->rewrite_extents(
          t,
          to_rewrite,
          MIN_REWRITE_GENERATION,
          PLACEMENT_HINT_NULL,
          seastar::lowres_system_clock::now()
        ).si_then([this, &t] {
          return tm->submit_transaction_direct(t);
        });
      }).unsafe_get();
    }
    epm->set_max_extent_size(0);
    for (auto &extent : to_rewrite) {
      EXPECT_FALSE(extent->is_valid());
    }
    to_rewrite.clear();
    check_mappings(omap_root);

    {
      auto t = create_mutate_transaction();
      for (int i = 0; i < 64; i++) {
        set_random_key(omap_root, *t);
        rm_key(omap_root, *t, test_omap_mappings.begin()->first);
      }
      submit_transaction(std::move(t));
    }
    check_mappings(omap_root);
    replay();
    check_mappings(omap_root);
  });
}

TEST_P(omap_manager_test_t, clear)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    logger().debug("== filling tree to depth 2");
    while (omap_root.get_depth() < 2) {
      auto t = create_mutate_transaction();
      for (int i = 0; i < 64; i++) {
        set_random_key(omap_root, *t);
      }
      submit_transaction(std::move(t));
    }
    check_mappings(omap_root);

    logger().debug("== clearing entire tree");
    auto t = create_mutate_transaction();
    clear(omap_root, *t);
    submit_transaction(std::move(t));
    EXPECT_EQ(count_live_omap_extents(), 0U);
  });
}



// The OSD sends one store op for each xattr, so one transaction looks up
// the same omap root many times. The transaction keeps each root it loads or
// makes in a root table. Grow the tree to depth 2 and shrink it back, one key
// for each call, in one transaction: every root change happens while the
// table holds an older root. Debug builds also walk the LBA tree on each
// table hit and assert that it reaches the same extent.
TEST_P(omap_manager_test_t, txn_root_table_split_merge)
{
  run_async([this] {
    auto t = create_mutate_transaction();
    omap_root_t omap_root = with_trans_intr(*t, [this](auto &t) {
      return omap_manager->initialize_omap(
        t, laddr_hint_t::create_global_md_hint(), omap_type_t::OMAP);
    }).unsafe_get();
    // the new root is in the table before any key is set
    EXPECT_EQ(t->get_num_omap_roots(), 1U);

    logger().debug("== grow to depth 2 in one transaction");
    while (omap_root.get_depth() < 2) {
      auto key = rand_name(STR_LEN);
      set_key(omap_root, *t, key, rand_buffer(tree_growth_value_size));
    }
    check_mappings(omap_root, *t);

    logger().debug("== shrink to depth 1 in the same transaction");
    while (omap_root.get_depth() > 1 && !test_omap_mappings.empty()) {
      rm_key(omap_root, *t, test_omap_mappings.begin()->first);
    }
    EXPECT_EQ(omap_root.get_depth(), 1U);
    check_mappings(omap_root, *t);
    // more keys on the root that a merge made
    for (int i = 0; i < 16; ++i) {
      set_random_key(omap_root, *t);
    }
    check_mappings(omap_root, *t);
    submit_transaction(std::move(t));
    check_mappings(omap_root);

    logger().debug("== same again on the committed (stable) root");
    t = create_mutate_transaction();
    while (omap_root.get_depth() < 2) {
      set_random_key(omap_root, *t);
    }
    check_mappings(omap_root, *t);
    while (omap_root.get_depth() > 1 && !test_omap_mappings.empty()) {
      rm_key(omap_root, *t, test_omap_mappings.begin()->first);
    }
    check_mappings(omap_root, *t);
    submit_transaction(std::move(t));
    check_mappings(omap_root);
  });
}

// An RGW overwrite clears the xattr tree and makes a new one in the same
// transaction. The new root can get the laddr of the old one; the table
// must not return the retired root.
TEST_P(omap_manager_test_t, txn_root_table_clear_and_recreate)
{
  run_async([this] {
    omap_root_t omap_root = initialize();
    {
      auto t = create_mutate_transaction();
      for (int i = 0; i < 8; ++i) {
        set_random_key(omap_root, *t);
      }
      submit_transaction(std::move(t));
    }

    auto t = create_mutate_transaction();
    // the stable root gets a private copy in this transaction
    set_random_key(omap_root, *t);
    clear(omap_root, *t);
    test_omap_mappings.clear();
    omap_root = with_trans_intr(*t, [this](auto &t) {
      return omap_manager->initialize_omap(
        t, laddr_hint_t::create_global_md_hint(), omap_type_t::OMAP);
    }).unsafe_get();
    for (int i = 0; i < 8; ++i) {
      set_random_key(omap_root, *t);
    }
    check_mappings(omap_root, *t);
    submit_transaction(std::move(t));
    check_mappings(omap_root);
    EXPECT_EQ(count_live_omap_extents(), 1U);
  });
}

// Only omap roots are in the laddr index: the onode refers to the root by
// laddr, and child nodes are reached through the parent's pointer. A root
// is linked when it commits as a fresh extent or when a transaction loads it
// by laddr. Each change of the root must keep the index entry correct. Debug
// builds also walk the LBA tree on each index hit and assert that it reaches
// the same extent.
TEST_P(omap_manager_test_t, laddr_index_omap_root)
{
  run_async([this] {
    logger().debug("== a new root is indexed when it commits");
    omap_root_t omap_root = initialize();
    EXPECT_TRUE(get_indexed_root(omap_root));
    EXPECT_EQ(cache->get_laddr_index_size(), 1);

    logger().debug("== a mutation moves the entry to the new version");
    {
      auto t = create_mutate_transaction();
      for (int i = 0; i < 8; ++i) {
        set_random_key(omap_root, *t);
      }
      submit_transaction(std::move(t));
    }
    auto root = get_indexed_root(omap_root);
    ASSERT_TRUE(root);
    EXPECT_TRUE(root->is_stable());
    check_mappings(omap_root);

    logger().debug("== a root split retires the old root");
    {
      auto old_root = omap_root;
      auto t = create_mutate_transaction();
      while (omap_root.get_depth() < 2) {
        set_key(omap_root, *t, rand_name(STR_LEN),
                rand_buffer(tree_growth_value_size));
      }
      submit_transaction(std::move(t));
      EXPECT_FALSE(get_indexed_root(old_root));
    }
    // the new root is fresh, the new children are not indexed
    EXPECT_TRUE(get_indexed_root(omap_root));
    EXPECT_EQ(cache->get_laddr_index_size(), 1);
    check_mappings(omap_root);

    logger().debug("== after replay, only the root is indexed");
    replay();
    EXPECT_EQ(cache->get_laddr_index_size(), 0);
    // reads the root by laddr and the leaves by laddr from their parent
    check_mappings(omap_root);
    EXPECT_TRUE(get_indexed_root(omap_root));
    EXPECT_EQ(cache->get_laddr_index_size(), 1);

    logger().debug("== a mutation of a child that is not indexed");
    {
      auto t = create_mutate_transaction();
      set_random_key(omap_root, *t);
      submit_transaction(std::move(t));
    }
    EXPECT_EQ(cache->get_laddr_index_size(), 1);
    check_mappings(omap_root);

    logger().debug("== a root merge makes a child the root");
    {
      auto old_root = omap_root;
      auto t = create_mutate_transaction();
      while (omap_root.get_depth() > 1 && !test_omap_mappings.empty()) {
        rm_key(omap_root, *t, test_omap_mappings.begin()->first);
      }
      submit_transaction(std::move(t));
      EXPECT_EQ(omap_root.get_depth(), 1U);
      EXPECT_FALSE(get_indexed_root(old_root));
    }
    // The root has one child left only after its last two children merge.
    // The merge makes a fresh node with the full key range, which is marked
    // as the root, so it is indexed when it commits.
    EXPECT_TRUE(get_indexed_root(omap_root));
    EXPECT_EQ(cache->get_laddr_index_size(), 1);
    check_mappings(omap_root);

    logger().debug("== a clear removes the entry");
    {
      auto old_root = omap_root;
      auto t = create_mutate_transaction();
      clear(omap_root, *t);
      submit_transaction(std::move(t));
      test_omap_mappings.clear();
      EXPECT_FALSE(get_indexed_root(old_root));
    }
    EXPECT_EQ(cache->get_laddr_index_size(), 0);
  });
}

TEST_P(omap_manager_test_t, replay)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    // Repeatedly apply set/rm operations until the omap tree reaches
    // depth 2. This simulates real-world scenarios where data is
    // inserted and deleted over time, and ensures that replay after
    // structural transitions does not corrupt tree state.
    //
    // Each iteration inserts 256 keys and removes 128, driving split
    // pressure with a controlled amount of churn.
    while (omap_root.get_depth() < 2) {
      auto t = create_mutate_transaction();
      logger().debug("== begin split-churn cycle (num_keys = {})",
	             test_omap_mappings.size());

      for (int i = 0; i < 128; i++) {
        set_random_key(omap_root, *t);
        set_random_key(omap_root, *t);
        rm_key(omap_root, *t, test_omap_mappings.begin()->first);
      }
      submit_transaction(std::move(t));

      replay();
      check_mappings(omap_root);
    }

    // Gradually remove 128 keys at a time — matching the number
    // inserted per iteration earlier. This triggers a merge that
    // shrinks the tree back to depth 1, allowing us to verify that
    // replay remains correct after structural contraction.
    while (omap_root.get_depth() > 1) {
      auto t = create_mutate_transaction();
      logger().debug("== begin full deletion to trigger merge");

      auto first = test_omap_mappings.begin()->first;
      auto last = std::next(test_omap_mappings.begin(), 128)->first;
      rm_key_range(omap_root, *t, first, last);
      submit_transaction(std::move(t));

      replay();
      check_mappings(omap_root);
    }
  });
}

TEST_P(omap_manager_test_t, variable_key_value_sizes)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    while (omap_root.get_depth() < 2) {
      auto t = create_mutate_transaction();
      for (unsigned i = 0; i < 128; ++i) {
        set_random_key(omap_root, *t, true /* variable sizes */);
      }
      check_mappings(omap_root, *t);
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }
  });
}

TEST_P(omap_manager_test_t, omap_iterate)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    std::string lower_key;
    std::string upper_key;
    ObjectStore::omap_iter_seek_t start_from;

    auto insert_batches = [&](unsigned num_batches) {
      for (unsigned i = 0; i < num_batches; ++i) {
        auto t = create_mutate_transaction();
        logger().debug("opened transaction");
        for (unsigned j = 0; j < 64; ++j) {
	  // Use large value size to accelerate tree growth.
          auto key = rand_name(STR_LEN);
          set_key(omap_root, *t, key, rand_buffer(tree_growth_value_size));
          if (i == 3) {
            lower_key = key;
          }
	  if (i == 5) {
	    upper_key = key;
	  }
	}
        submit_transaction(std::move(t));
      }
    };

    while (omap_root.get_depth() < 3) {
      insert_batches(10);
    }
    // Insert the same number of random key-value pairs again
    // to ensure that depth 2 contains more than two inner nodes.
    // This is necessary to evaluate iteration that spans across
    // multiple inner nodes.
    auto target_size = test_omap_mappings.size() * 2;
    while (test_omap_mappings.size() < target_size) {
      insert_batches(10);
    }

    std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
      [this, &start_from](std::string_view key, std::string_view val) {
        return this->check_iterate(key, val, start_from);
    };
    {
      start_from.seek_position = lower_key;
      start_from.seek_type = ObjectStore::omap_iter_seek_t::LOWER_BOUND;
      auto t = create_read_transaction();
      iterate(omap_root, *t, start_from, callback);
    }

    {
      start_from.seek_position = upper_key;
      start_from.seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND;
      auto t = create_read_transaction();
      iterate(omap_root, *t, start_from, callback);
    }

    {
      start_from = ObjectStore::omap_iter_seek_t::min_lower_bound();
      auto t = create_read_transaction();
      iterate(omap_root, *t, start_from, callback);
    }
  });
}

TEST_P(omap_manager_test_t, list)
{
  run_async([this] {
    omap_root_t omap_root = initialize();
    std::optional<std::string> first;
    std::optional<std::string> last;
    std::vector<std::string> generated_keys;

    auto list_and_log = [&](unsigned target_depth, std::string_view label) {
      do {
        auto t = create_mutate_transaction();
        for (unsigned i = 0; i < 20; ++i) {
          // Use large value size to accelerate tree growth.
          auto key = rand_name(STR_LEN);
          generated_keys.push_back(key);
          set_key(omap_root, *t, key, rand_buffer(tree_growth_value_size));
        }
        submit_transaction(std::move(t));
      } while (omap_root.depth < target_depth);

      std::sort(generated_keys.begin(), generated_keys.end());
      logger().debug("[depth={}] {}", target_depth, label);
      check_mappings(omap_root);

      // full range list
      auto t = create_read_transaction();
      first = last = std::nullopt;
      list(omap_root, *t, first, last, test_omap_mappings.size(), true, true);
      list(omap_root, *t, first, last, test_omap_mappings.size(), false, false);

      // 1/3 ~ 2/3 list.
      t = create_read_transaction();
      auto i1 = generated_keys.size() / 3;
      auto i2 = generated_keys.size() / 3 * 2;
      first = generated_keys[i1];
      last = generated_keys[i2];
      list(omap_root, *t, first, last, i2-i1, true, true);
      list(omap_root, *t, first, last, i2-i1, false, false);
    };

    list_and_log(1, "list single leaf node");
    list_and_log(2, "list single inner node with multiple leaf nodes");
    list_and_log(3, "list multiple inner and leaf nodes");
  });
}

TEST_P(omap_manager_test_t, long_key_stress_test)
{
  // reproduces https://tracker.ceph.com/issues/72270
  run_async([this] {
    omap_root_t omap_root = initialize();

    size_t target_size = 10 * 1000; // 10MB
    while (test_omap_mappings.size() < target_size) {
      auto t = create_mutate_transaction();
      for (unsigned i = 0; i < 64; i++) {
        auto key = rand_name(1000);
        set_key(omap_root, *t, key, rand_buffer(1));
        key = rand_name(1000);
        set_key(omap_root, *t, key, rand_buffer(1));
        rm_key(omap_root, *t, test_omap_mappings.begin()->first);
      }
      submit_transaction(std::move(t));
    }
    check_mappings(omap_root);
  });
}

TEST_P(omap_manager_test_t, increasing_key_size)
{
  // reproduces https://tracker.ceph.com/issues/72303
  run_async([this] {
    omap_root_t omap_root = initialize();

    for (int i = 0; i < 1000; i++) {
      auto t = create_mutate_transaction();
      std::string key(i, 'A');
      set_key(omap_root, *t, key, rand_buffer(1024));
      submit_transaction(std::move(t));
    }
    check_mappings(omap_root);

    while (test_omap_mappings.size() > 0) {
      auto t = create_mutate_transaction();
      rm_key(omap_root, *t, test_omap_mappings.begin()->first);
      submit_transaction(std::move(t));
    }
  });
}

TEST_P(omap_manager_test_t, heavy_update)
{
  run_async([this] {
    omap_root_t omap_root = initialize();

    std::vector<std::string> inserted_keys;
    while (omap_root.get_depth() < 2) {
      auto t = create_mutate_transaction();
      for (unsigned i = 0; i < 64; ++i) {
        auto key = set_random_key(omap_root, *t);
        inserted_keys.push_back(key);
      }
      submit_transaction(std::move(t));
    }
    check_mappings(omap_root);

    for (unsigned round = 0; round < 10; ++round) {
      // For each round, select 1024 random keys (including possible
      // duplicates) and update their values with data of size
      // pow(2, round) bytes. This covers a wide range of update
      // scenarios with varying value sizes.
      auto t = create_mutate_transaction();
      for (unsigned batch = 0; batch < 1024; ++batch) {
        auto key = inserted_keys[rand() % inserted_keys.size()];
        auto val = rand_buffer(std::pow(2, round));
        set_key(omap_root, *t, key, val);
      }
      check_mappings(omap_root, *t);
      submit_transaction(std::move(t));
      check_mappings(omap_root);
    }
  });
}

TEST_P(omap_manager_test_t, monotonic_inc)
{
  // This test simulate a real-world common pattern of inserting
  // monotonically increasing new keys and sequentially deleting
  // the oldest keys. The goal is to detect any abnormal splits
  // (imbalances) that may occur during right-skewed growth, and
  // then repeatedly delete the oldest keys to trigger left-skewed
  // deletions, checking for bugs in repeated left-side rebalancing.
  run_async([this] {
    omap_root_t omap_root = initialize();

    auto monotonic_inc = []() {
      static uint64_t counter = 0;
      char buf[32];
      snprintf(buf, sizeof(buf), "%16lu", counter++);
      return std::string(buf);
    };

    while (omap_root.get_depth() < 3) {
      auto t = create_mutate_transaction();
      for (int i = 0; i < 128; i++) {
        auto key = monotonic_inc();
        auto val = rand_buffer(tree_growth_value_size);
        set_key(omap_root, *t, key, val);
      }
      submit_transaction(std::move(t));
    }
    check_mappings(omap_root);

    while (test_omap_mappings.size() > 128) {
      auto t = create_mutate_transaction();
      auto first = test_omap_mappings.begin()->first;
      auto last = std::next(test_omap_mappings.begin(), 128)->first;
      rm_key_range(omap_root, *t, first, last);
      submit_transaction(std::move(t));
    }
    check_mappings(omap_root);
  });
}

// A LogNode is freed only when all its entries are removed, and only the next
// pg log write removes the old _fastinfo. If an older _fastinfo is left live
// anywhere in the log chain, its node is never freed and the chain keeps
// growing. Each test below takes one path that can leave it live, then checks
// that the log chain has exactly one live _fastinfo.
struct log_manager_fastinfo_test_t : omap_manager_test_t {
  static constexpr epoch_t epoch = 11;
  // about the sizes of the pg_log_entry_t of a 4 KiB write and of a
  // pg_fast_info_t
  static constexpr size_t LOG_VAL = 240;
  static constexpr size_t FASTINFO_VAL = 160;

  std::optional<log_manager::LogManager> lm;
  uint64_t head = 0;

  log_manager::LogManager &get_lm() {
    if (!lm) {
      lm.emplace(*tm);
    }
    return *lm;
  }

  std::string log_key(uint64_t v) const {
    return fmt::format("{:010}.{:020}", epoch, v);
  }

  log_manager::LogNodeRef read_node(Transaction &t, laddr_t addr) {
    return with_trans_intr(t, [&](auto &t) {
      return tm->read_extent<log_manager::LogNode>(
	t, addr, log_manager::LOG_NODE_BLOCK_SIZE);
    }).unsafe_get().extent;
  }

  omap_root_t init_root() {
    auto t = create_mutate_transaction();
    auto root = with_trans_intr(*t, [&](auto &t) {
      return get_lm().initialize_omap(
	t, laddr_hint_t::create_global_md_hint(), omap_type_t::LOG);
    }).unsafe_get();
    submit_transaction(std::move(t));
    return root;
  }

  // one pg log write: a new log entry and a new _fastinfo
  void write(Transaction &t, omap_root_t &root, size_t log_len) {
    std::map<std::string, bufferlist> kvs;
    kvs[log_key(++head)] = rand_buffer(log_len);
    kvs[log_manager::get_ow_key()] = rand_buffer(FASTINFO_VAL);
    with_trans_intr(t, [&](auto &t) {
      return get_lm().omap_set_keys(root, t, kvs);
    }).unsafe_get();
  }

  void write_one(omap_root_t &root, size_t log_len) {
    auto t = create_mutate_transaction();
    write(*t, root, log_len);
    submit_transaction(std::move(t));
  }

  // SeaStore merges queued transactions of a collection into one
  // (SeaStore::Shard::build_next_batch). Return a transaction whose first
  // write moved the head to a new node, so that the head is initial_pending
  // for the rest of the transaction.
  TransactionRef txn_with_new_head(omap_root_t &root) {
    for (int i = 0; i < 1000; ++i) {
      auto t = create_mutate_transaction();
      auto old_head_addr = root.addr;
      write(*t, root, LOG_VAL);
      if (root.addr != old_head_addr) {
	return t;
      }
      submit_transaction(std::move(t));
    }
    ceph_abort_msg("the log head never moved to a new node");
  }

  void check_live_fastinfo_count(omap_root_t &root, size_t expected = 1) {
    auto t = create_read_transaction();
    size_t live_fastinfo = 0;
    std::ostringstream out;
    size_t n = 0;
    for (auto addr = root.addr; addr != L_ADDR_NULL; ++n) {
      auto node = read_node(*t, addr);
      auto bitmap = node->get_d_bitmap();
      size_t live = 0;
      uint32_t index = 0;
      out << "  node " << n << ":";
      for (auto it = node->iter_begin(); it != node->iter_end();
	   ++it, ++index) {
	if (bitmap.is_set(index)) {
	  continue;
	}
	live++;
	if (it->get_key() == log_manager::get_ow_key()) {
	  live_fastinfo++;
	  out << " _fastinfo@" << index;
	}
      }
      out << " (" << live << " of " << index << " entries live)\n";
      addr = node->get_prev_addr();
    }
    EXPECT_EQ(live_fastinfo, expected) << "log chain, newest node first:\n"
				 << out.str();
  }

  // nothing is trimmed in these tests, so a removed entry is an old
  // _fastinfo that still takes space in its node
  void check_no_removed_entries(omap_root_t &root) {
    auto t = create_read_transaction();
    size_t n = 0;
    for (auto addr = root.addr; addr != L_ADDR_NULL; ++n) {
      auto node = read_node(*t, addr);
      auto bitmap = node->get_d_bitmap();
      for (uint32_t index = 0; index < node->get_size(); ++index) {
	EXPECT_FALSE(bitmap.is_set(index))
	  << "node " << n << ": entry " << index << " is removed";
      }
      addr = node->get_prev_addr();
    }
  }

  size_t chain_length(omap_root_t &root) {
    auto t = create_read_transaction();
    size_t n = 0;
    for (auto addr = root.addr; addr != L_ADDR_NULL; ++n) {
      addr = read_node(*t, addr)->get_prev_addr();
    }
    return n;
  }

  // A node whose entries are all removed is freed, unless it is the head of
  // its chain: a node left without live entries stays for good.
  void check_no_empty_nodes(omap_root_t &root) {
    auto t = create_read_transaction();
    auto check_chain = [&](laddr_t addr, const char *name) {
      for (size_t n = 0; addr != L_ADDR_NULL; ++n) {
        auto node = read_node(*t, addr);
        size_t live = 0;
        node->for_each_live_entry([&live](const auto &, uint32_t) {
          ++live;
          return false;
        });
        EXPECT_TRUE(n == 0 || live > 0)
          << name << " chain node " << n << " has no live entries";
        addr = node->get_prev_addr();
      }
    };
    check_chain(root.addr, "log");
    check_chain(read_node(*t, root.addr)->get_dup_head_addr(), "dup");
  }

  bool has_key(omap_root_t &root, const std::string &key) {
    auto t = create_read_transaction();
    return with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_get_value(root, t, key);
    }).unsafe_get().has_value();
  }

  // a log value that is too large to go over the _fastinfo at the end of
  // the head, but small enough for one node
  size_t too_large_for_fastinfo_slot(log_manager::LogNode &node) {
    return node.free_space() +
      node.get_entry_size(log_manager::get_ow_key().size(), FASTINFO_VAL);
  }

  // the pg log trim removes a continuous range of log keys
  void trim(omap_root_t &root, uint64_t first, uint64_t last) {
    std::set<std::string> keys;
    for (auto v = first; v <= last; ++v) {
      keys.insert(log_key(v));
    }
    auto t = create_mutate_transaction();
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_rm_keys(root, t, keys);
    }).unsafe_get();
    submit_transaction(std::move(t));
  }

  void replay_log() {
    replay();
    // the LogManager refers to the TransactionManager that replay() replaced
    lm.reset();
  }
};

// merged writes, the first one moves the head to a new node
TEST_P(log_manager_fastinfo_test_t, merged_writes_new_head)
{
  run_async([this] {
    auto root = init_root();
    auto t = txn_with_new_head(root);
    write(*t, root, LOG_VAL);
    submit_transaction(std::move(t));
    check_live_fastinfo_count(root);
    // the log entry goes over the old _fastinfo, so it leaves no removed
    // entry behind
    check_no_removed_entries(root);
  });
}

// many merged writes in the new node
TEST_P(log_manager_fastinfo_test_t, many_merged_writes_new_head)
{
  run_async([this] {
    auto root = init_root();
    auto t = txn_with_new_head(root);
    for (int i = 0; i < 32; ++i) {
      write(*t, root, LOG_VAL);
    }
    submit_transaction(std::move(t));
    check_live_fastinfo_count(root);
    check_no_removed_entries(root);
  });
}

// merged writes, a log entry does not fit over the _fastinfo of the new node
TEST_P(log_manager_fastinfo_test_t, merged_writes_new_head_overflow)
{
  run_async([this] {
    auto root = init_root();
    auto t = txn_with_new_head(root);
    const auto new_head_addr = root.addr;
    for (;;) {
      auto node = read_node(*t, root.addr);
      ASSERT_TRUE(node->is_initial_pending());
      if (node->free_space() < 1024) {
	break;
      }
      write(*t, root, LOG_VAL);
      ASSERT_EQ(root.addr, new_head_addr);
    }
    auto node = read_node(*t, root.addr);
    ASSERT_TRUE(node->can_ow());
    const size_t len = too_large_for_fastinfo_slot(*node);
    ASSERT_LT(len, node->get_max_val_length(log_key(0).size()));
    write(*t, root, len);
    ASSERT_NE(root.addr, new_head_addr);
    submit_transaction(std::move(t));
    check_live_fastinfo_count(root);
  });
}

// a large log entry overflows a committed head
TEST_P(log_manager_fastinfo_test_t, large_entry_overflows_head)
{
  run_async([this] {
    auto root = init_root();
    write_one(root, LOG_VAL);
    auto t = create_mutate_transaction();
    auto node = read_node(*t, root.addr);
    ASSERT_TRUE(node->can_ow());
    const size_t len = too_large_for_fastinfo_slot(*node);
    ASSERT_LT(len, node->get_max_val_length(log_key(0).size()));
    auto old_head_addr = root.addr;
    write(*t, root, len);
    ASSERT_NE(root.addr, old_head_addr);
    submit_transaction(std::move(t));
    check_live_fastinfo_count(root);
  });
}

// merged writes go over the _fastinfo of a committed head, then a large log
// entry overflows it. The earlier writes are still deltas of the head, not
// applied to it, when the large entry comes.
TEST_P(log_manager_fastinfo_test_t, large_entry_after_merged_writes)
{
  run_async([this] {
    auto root = init_root();
    write_one(root, LOG_VAL);
    auto t = create_mutate_transaction();
    const auto old_head_addr = root.addr;
    for (int i = 0; i < 3; ++i) {
      write(*t, root, LOG_VAL);
    }
    ASSERT_EQ(root.addr, old_head_addr);
    auto node = read_node(*t, root.addr);
    ASSERT_TRUE(node->can_ow());
    const size_t len = too_large_for_fastinfo_slot(*node);
    ASSERT_LT(len, node->get_max_val_length(log_key(0).size()));
    write(*t, root, len);
    ASSERT_NE(root.addr, old_head_addr);
    submit_transaction(std::move(t));
    check_live_fastinfo_count(root);
    replay_log();
    check_live_fastinfo_count(root);
  });
}

// a log entry larger than a node
TEST_P(log_manager_fastinfo_test_t, entry_larger_than_node)
{
  run_async([this] {
    auto root = init_root();
    write_one(root, LOG_VAL);
    auto t = create_mutate_transaction();
    auto node = read_node(*t, root.addr);
    ASSERT_TRUE(node->can_ow());
    write(*t, root, node->get_max_val_length(log_key(0).size()) + 1);
    submit_transaction(std::move(t));
    check_live_fastinfo_count(root);
  });
}

// a log entry larger than a node, then the trim removes both log entries:
// only the node with the newest _fastinfo is left
TEST_P(log_manager_fastinfo_test_t, entry_larger_than_node_trim)
{
  run_async([this] {
    auto root = init_root();
    write_one(root, LOG_VAL);
    auto t = create_mutate_transaction();
    auto node = read_node(*t, root.addr);
    write(*t, root, node->get_max_val_length(log_key(0).size()) + 1);
    submit_transaction(std::move(t));
    trim(root, 1, head);
    check_live_fastinfo_count(root);
    EXPECT_EQ(chain_length(root), 1u);
  });
}

// can_ow() needs the newest entry to be a live _fastinfo: once the
// _fastinfo is removed, the next write appends instead of going over the
// removed slot, which would leave its new _fastinfo removed too.
TEST_P(log_manager_fastinfo_test_t, write_after_fastinfo_removed)
{
  run_async([this] {
    auto root = init_root();
    write_one(root, LOG_VAL);
    {
      auto t = create_mutate_transaction();
      with_trans_intr(*t, [&](auto &t) {
        return get_lm().omap_rm_key(root, t, log_manager::get_ow_key());
      }).unsafe_get();
      submit_transaction(std::move(t));
    }
    {
      auto t = create_read_transaction();
      EXPECT_FALSE(read_node(*t, root.addr)->can_ow());
    }
    write_one(root, LOG_VAL);
    replay_log();
    check_live_fastinfo_count(root);
  });
}

// A node can hold a non-log key twice: merged transactions appended it
// again before LogNode showed them its pending entries. Rewriting the key
// removes both copies.
TEST_P(log_manager_fastinfo_test_t, rewrite_key_held_twice_in_node)
{
  run_async([this] {
    const std::string key = "_info";
    auto root = init_root();
    {
      auto t = create_mutate_transaction();
      auto node = read_node(*t, root.addr);
      auto mut = tm->get_mutable_extent(*t, node
        )->template cast<log_manager::LogNode>();
      mut->append_kv(*t, key, rand_buffer(FASTINFO_VAL));
      mut->append_kv(*t, key, rand_buffer(FASTINFO_VAL));
      submit_transaction(std::move(t));
    }
    auto live_copies = [&] {
      auto t = create_read_transaction();
      size_t n = 0;
      for (auto addr = root.addr; addr != L_ADDR_NULL;) {
        auto node = read_node(*t, addr);
        node->for_each_live_entry([&](const auto &ent, uint32_t) {
          n += ent.get_key_view() == key;
          return false;
        });
        addr = node->get_prev_addr();
      }
      return n;
    };
    ASSERT_EQ(live_copies(), 2u);

    const auto val = rand_buffer(FASTINFO_VAL);
    {
      auto t = create_mutate_transaction();
      std::map<std::string, bufferlist> kvs{{key, val}};
      with_trans_intr(*t, [&](auto &t) {
        return get_lm().omap_set_keys(root, t, kvs);
      }).unsafe_get();
      submit_transaction(std::move(t));
    }
    replay_log();
    EXPECT_EQ(live_copies(), 1u);
    auto t = create_read_transaction();
    auto got = with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_get_value(root, t, key);
    }).unsafe_get();
    ASSERT_TRUE(got.has_value());
    EXPECT_TRUE(*got == val);
  });
}

// A log entry larger than a node goes to a run of chunk nodes, and the
// _fastinfo of the same write is appended to the node of the last chunk. A
// later write with more keys than the log entry and _fastinfo (a trim adds
// dup entries) must still find that _fastinfo and remove it.
TEST_P(log_manager_fastinfo_test_t, fastinfo_after_multi_block_entry)
{
  run_async([this] {
    auto root = init_root();
    write_one(root, LOG_VAL);
    {
      auto t = create_mutate_transaction();
      auto node = read_node(*t, root.addr);
      // two chunks, the second one small, so the _fastinfo fits after it
      write(*t, root, node->get_max_val_length(log_key(0).size()) + 100);
      submit_transaction(std::move(t));
    }
    {
      auto t = create_read_transaction();
      auto node = read_node(*t, root.addr);
      ASSERT_TRUE(node->get_live_chunk().has_value());
      ASSERT_TRUE(node->can_ow());
    }
    std::map<std::string, bufferlist> kvs;
    kvs[log_key(++head)] = rand_buffer(LOG_VAL);
    kvs[log_manager::get_ow_key()] = rand_buffer(FASTINFO_VAL);
    kvs["dup_" + log_key(1)] = rand_buffer(60);
    auto t = create_mutate_transaction();
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_set_keys(root, t, kvs);
    }).unsafe_get();
    submit_transaction(std::move(t));
    check_live_fastinfo_count(root);
    replay_log();
    check_live_fastinfo_count(root);
  });
}

// A removal that is not a range goes key by key; a log entry larger than a
// node is unlinked chunk by chunk, also when newer entries follow its last
// chunk in the same node.
TEST_P(log_manager_fastinfo_test_t, rm_multi_block_entry_before_newer_entries)
{
  run_async([this] {
    auto root = init_root();
    write_one(root, LOG_VAL);
    const auto large = head + 1;
    {
      auto t = create_mutate_transaction();
      auto node = read_node(*t, root.addr);
      write(*t, root, node->get_max_val_length(log_key(0).size()) + 100);
      submit_transaction(std::move(t));
    }
    // goes over the _fastinfo after the last chunk
    write_one(root, LOG_VAL);
    const auto newer = head;
    {
      auto t = create_read_transaction();
      ASSERT_TRUE(read_node(*t, root.addr)->get_live_chunk().has_value());
    }
    // with a key that does not exist, the set is not a range
    const std::set<std::string> keys = {log_key(large), log_key(large + 10)};
    auto t = create_mutate_transaction();
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_rm_keys(root, t, keys);
    }).unsafe_get();
    submit_transaction(std::move(t));
    replay_log();
    auto rt = create_read_transaction();
    auto get = [&](uint64_t v) {
      return with_trans_intr(*rt, [&](auto &t) {
        return get_lm().omap_get_value(root, t, log_key(v));
      }).unsafe_get();
    };
    EXPECT_TRUE(get(1).has_value());
    EXPECT_FALSE(get(large).has_value());
    EXPECT_TRUE(get(newer).has_value());
    check_live_fastinfo_count(root);
  });
}

// A pg log write with more than BATCH_CREATE_SIZE keys (every trim: it
// removes at least osd_pg_log_trim_min entries and adds their dup entries)
// puts its dup entries into a new dup node. The empty dup node of a new pg
// log, or a dup head that a trim emptied, must not stay below it.
TEST_P(log_manager_fastinfo_test_t, bulk_write_leaves_no_empty_dup_node)
{
  run_async([this] {
    auto root = init_root();
    auto dup_key = [this](uint64_t v) {
      return "dup_" + log_key(v);
    };
    auto bulk_write = [&](uint64_t first_dup) {
      std::map<std::string, bufferlist> kvs;
      for (auto v = first_dup; v < first_dup + 60; ++v) {
        kvs[dup_key(v)] = rand_buffer(60);
      }
      kvs[log_key(++head)] = rand_buffer(LOG_VAL);
      kvs[log_manager::get_ow_key()] = rand_buffer(FASTINFO_VAL);
      auto t = create_mutate_transaction();
      with_trans_intr(*t, [&](auto &t) {
        return get_lm().omap_set_keys(root, t, kvs);
      }).unsafe_get();
      submit_transaction(std::move(t));
    };

    // the first trim of a new pg log
    bulk_write(1000);
    check_no_empty_nodes(root);

    // a trim removes every dup entry, then the next one adds new ones
    std::set<std::string> rm;
    for (uint64_t v = 1000; v < 1060; ++v) {
      rm.insert(dup_key(v));
    }
    {
      auto t = create_mutate_transaction();
      with_trans_intr(*t, [&](auto &t) {
        return get_lm().omap_rm_keys(root, t, rm);
      }).unsafe_get();
      submit_transaction(std::move(t));
    }
    bulk_write(2000);
    check_no_empty_nodes(root);

    replay_log();
    check_no_empty_nodes(root);
    EXPECT_FALSE(has_key(root, dup_key(1000)));
    EXPECT_TRUE(has_key(root, dup_key(2000)));
    EXPECT_TRUE(has_key(root, dup_key(2059)));
  });
}

// A log entry whose chunks fill their nodes leaves the _fastinfo of its
// write alone in a new node. The next large entry takes that _fastinfo out
// and goes to new nodes: the emptied node must not stay in the log chain.
TEST_P(log_manager_fastinfo_test_t, large_entries_leave_no_empty_node)
{
  run_async([this] {
    auto root = init_root();
    write_one(root, LOG_VAL);
    size_t max_val = 0;
    {
      auto t = create_read_transaction();
      max_val = read_node(*t, root.addr)->get_max_val_length(
        log_key(0).size());
    }
    for (int i = 0; i < 3; ++i) {
      write_one(root, 2 * max_val);
    }
    check_no_empty_nodes(root);
    check_live_fastinfo_count(root);
    replay_log();
    check_no_empty_nodes(root);
    for (uint64_t v = 1; v <= head; ++v) {
      EXPECT_TRUE(has_key(root, log_key(v))) << log_key(v);
    }
  });
}

// One OSD write trims every log entry of the head, then its setkeys takes
// the _fastinfo out, which leaves the head empty, and appends the new
// entries. They must not go to a new node in front of the empty head.
TEST_P(log_manager_fastinfo_test_t, trim_all_then_write_leaves_no_empty_node)
{
  run_async([this] {
    auto root = init_root();
    // fill the head, so that a new entry only fits once the removed ones
    // are gone
    const auto head_addr = root.addr;
    for (;;) {
      write_one(root, LOG_VAL);
      auto rt = create_read_transaction();
      if (read_node(*rt, root.addr)->free_space() < 1024) {
        break;
      }
    }
    ASSERT_EQ(root.addr, head_addr);
    auto t = create_mutate_transaction();
    std::set<std::string> rm;
    for (uint64_t v = 1; v <= head; ++v) {
      rm.insert(log_key(v));
    }
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_rm_keys(root, t, rm);
    }).unsafe_get();
    // more than the free space the head had before the removals
    std::map<std::string, bufferlist> kvs;
    kvs[log_key(++head)] = rand_buffer(1100);
    kvs[log_manager::get_ow_key()] = rand_buffer(FASTINFO_VAL);
    kvs["dup_" + log_key(1)] = rand_buffer(60);
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_set_keys(root, t, kvs);
    }).unsafe_get();
    submit_transaction(std::move(t));
    check_no_empty_nodes(root);
    check_live_fastinfo_count(root);
    replay_log();
    check_no_empty_nodes(root);
    EXPECT_TRUE(has_key(root, log_key(head)));
    EXPECT_FALSE(has_key(root, log_key(1)));
  });
}

// On crimson, PGLog::merge_log rewrites the whole pg log: it removes all log
// keys and writes the log entries again in the same transaction. The removed
// copies stay in their nodes, so a node can start with removed log keys that
// are newer than its live ones. The trim must still remove the live ones.
struct log_manager_trim_test_t : log_manager_fastinfo_test_t {
  // PGLog::_write_log_and_missing with dirty_to = max, for the log
  // (tail, head], with tail and head as in pg_log_t
  void rewrite_log(omap_root_t &root, uint64_t tail) {
    std::map<std::string, bufferlist> kvs;
    for (auto v = tail + 1; v <= head; ++v) {
      kvs[log_key(v)] = rand_buffer(LOG_VAL);
    }
    // omap_rm_key_range() keeps references to the keys across suspension
    // points, so the keys must outlive the call
    const auto first = log_key(0);
    const auto last = log_key(std::numeric_limits<uint64_t>::max());
    auto t = create_mutate_transaction();
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_rm_key_range(root, t, first, last);
    }).unsafe_get();
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_set_keys(root, t, kvs);
    }).unsafe_get();
    submit_transaction(std::move(t));
  }

  bool has_key(omap_root_t &root, uint64_t v) {
    auto t = create_read_transaction();
    return with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_get_value(root, t, log_key(v));
    }).unsafe_get().has_value();
  }
};

// the log is (first - 3, first + 1], where first is the oldest log entry of
// the head LogNode, then the log is rewritten into the head LogNode and the
// trim removes first - 2 and first - 1
TEST_P(log_manager_trim_test_t, trim_after_log_rewrite)
{
  run_async([this] {
    auto root = init_root();
    for (auto old_head_addr = root.addr; root.addr == old_head_addr; ) {
      write_one(root, LOG_VAL);
    }
    const uint64_t first = head;
    write_one(root, LOG_VAL);
    trim(root, 1, first - 3);
    const auto head_addr = root.addr;
    rewrite_log(root, first - 3);
    // the test reads this LogNode, so the rewrite must not leave it
    ASSERT_EQ(root.addr, head_addr);
    trim(root, first - 2, first - 1);
    // the trimmed keys came back when the OSD read the log again
    replay_log();
    EXPECT_FALSE(has_key(root, first - 2));
    EXPECT_FALSE(has_key(root, first - 1));
    EXPECT_TRUE(has_key(root, first));
    EXPECT_TRUE(has_key(root, first + 1));
  });
}

// after the rewrite, remove the newest log entries first and first + 1, so
// that the head LogNode starts and ends with removed log keys around the live
// first - 2 and first - 1
TEST_P(log_manager_trim_test_t, live_checks_after_log_rewrite)
{
  run_async([this] {
    auto root = init_root();
    for (auto old_head_addr = root.addr; root.addr == old_head_addr; ) {
      write_one(root, LOG_VAL);
    }
    const uint64_t first = head;
    write_one(root, LOG_VAL);
    trim(root, 1, first - 3);
    const auto head_addr = root.addr;
    rewrite_log(root, first - 3);
    // the test reads this LogNode, so the rewrite must not leave it
    ASSERT_EQ(root.addr, head_addr);
    trim(root, first, first + 1);
    auto t = create_read_transaction();
    auto node = read_node(*t, root.addr);
    EXPECT_FALSE(node->log_has_larger_than(log_key(first - 1)));
    EXPECT_TRUE(node->log_has_larger_than(log_key(first - 3)));
    EXPECT_TRUE(node->log_less_than(log_key(first)));
    EXPECT_FALSE(node->log_less_than(log_key(first - 1)));
  });
}

// SeaStore merges queued transactions, so the trim can find the newest
// LogNode already changed by a log write in its transaction, with no removal
// in that transaction yet
TEST_P(log_manager_trim_test_t, trim_after_log_rewrite_in_merged_txn)
{
  run_async([this] {
    auto root = init_root();
    for (auto old_head_addr = root.addr; root.addr == old_head_addr; ) {
      write_one(root, LOG_VAL);
    }
    const uint64_t first = head;
    write_one(root, LOG_VAL);
    trim(root, 1, first - 3);
    const auto head_addr = root.addr;
    rewrite_log(root, first - 3);
    ASSERT_EQ(root.addr, head_addr);
    auto t = create_mutate_transaction();
    std::map<std::string, bufferlist> kvs;
    kvs[log_key(++head)] = rand_buffer(LOG_VAL);
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_set_keys(root, t, kvs);
    }).unsafe_get();
    ASSERT_EQ(root.addr, head_addr);
    const std::set<std::string> keys = {log_key(first - 2), log_key(first - 1)};
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_rm_keys(root, t, keys);
    }).unsafe_get();
    submit_transaction(std::move(t));
    replay_log();
    EXPECT_FALSE(has_key(root, first - 2));
    EXPECT_FALSE(has_key(root, first - 1));
    EXPECT_TRUE(has_key(root, first));
    EXPECT_TRUE(has_key(root, first + 2));
  });
}

// SeaStore merges queued client transactions into one transaction, so one
// transaction can hold the pg log writes of several OSD ops of a PG. Each OSD
// write sets a pg log entry and _fastinfo, or _info when the fast info cannot
// be used (prepare_info_keymap()). Some writes first trim the log
// (OP_OMAP_RMKEYS of trimmed log and dup keys, before the setkeys, as
// PGLog::_write_log_and_missing() orders them); such a write runs alone,
// as SeaStore does not merge pgmeta OMAP removals. This test runs random
// sequences of such writes, merges a random number of them into each
// transaction, and checks the log against a model after every commit.
struct log_manager_pg_log_test_t : log_manager_fastinfo_test_t {
  static constexpr size_t DUP_VAL = 60;

  struct params_t {
    unsigned ops = 3000;
    unsigned max_ops_per_txn = 16;
    unsigned trim_every = 4;        // a trim in 1 of trim_every ops, on average
    unsigned max_trim = 40;         // log entries removed by one trim
    size_t log_target = 200;        // trim only when the log is longer
    size_t max_dups = 300;
    unsigned info_every = 0;        // _info, not _fastinfo, in 1 of
                                    // info_every writes; 0 = never
  };

  std::map<std::string, bufferlist> model;
  std::deque<uint64_t> log_versions;
  std::deque<uint64_t> dup_versions;
  // the OSD writes of the last transaction, for failure messages
  std::string txn_trace;

  std::string dup_key(uint64_t v) const {
    // pg_log_dup_t::get_key_name()
    return "dup_" + log_key(v);
  }

  bool next_trims(const params_t &p) {
    return log_versions.size() > p.log_target && rand() % p.trim_every == 0;
  }

  // the omap ops of one OSD write, in the order PGLog uses
  void osd_write(Transaction &t, omap_root_t &root, const params_t &p,
                 bool trim) {
    std::set<std::string> rm;
    std::map<std::string, bufferlist> km;
    if (trim) {
      const unsigned n = 1 + rand() % p.max_trim;
      // old dups first, so that the dups this trim adds stay
      const size_t new_dups = std::min<size_t>(n, log_versions.size());
      while (!dup_versions.empty() &&
             dup_versions.size() + new_dups > p.max_dups) {
        rm.insert(dup_key(dup_versions.front()));
        model.erase(dup_key(dup_versions.front()));
        dup_versions.pop_front();
      }
      for (unsigned i = 0; i < n && !log_versions.empty(); ++i) {
        const auto v = log_versions.front();
        log_versions.pop_front();
        rm.insert(log_key(v));
        model.erase(log_key(v));
        dup_versions.push_back(v);
        km[dup_key(v)] = rand_buffer(DUP_VAL);
      }
    }
    log_versions.push_back(++head);
    km[log_key(head)] = rand_buffer(LOG_VAL);
    if (p.info_every && rand() % p.info_every == 0) {
      // the full pg info instead of the fast info, as prepare_info_keymap()
      // writes it when the fast info cannot be used
      km["_info"] = rand_buffer(FASTINFO_VAL);
    } else {
      km[log_manager::get_ow_key()] = rand_buffer(FASTINFO_VAL);
    }
    txn_trace += fmt::format(" [write {}: rm {}, set {}]", head, rm.size(),
                             km.size());
    if (!rm.empty()) {
      with_trans_intr(t, [&](auto &t) {
        return get_lm().omap_rm_keys(root, t, rm);
      }).unsafe_get();
    }
    with_trans_intr(t, [&](auto &t) {
      return get_lm().omap_set_keys(root, t, km);
    }).unsafe_get();
    for (auto &[k, v] : km) {
      model[k] = v;
    }
  }

  void check_model(omap_root_t &root) {
    auto t = create_read_transaction();
    auto config = OMapManager::omap_list_config_t()
      .without_max()
      .with_inclusive(true, true);
    // omap_list() keeps references to the bounds across suspension points
    const std::optional<std::string> first, last;
    auto [complete, kvs] = with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_list(root, t, first, last, config);
    }).unsafe_get();
    std::ostringstream diff;
    for (auto &[k, v] : kvs) {
      auto it = model.find(k);
      if (it == model.end()) {
        diff << " extra " << k;
      } else if (!(v == it->second)) {
        diff << " value of " << k;
      }
    }
    for (auto &[k, v] : model) {
      if (!kvs.contains(k)) {
        diff << " missing " << k;
      }
    }
    ASSERT_TRUE(diff.str().empty()) << "omap differs from the model:"
                                    << diff.str();
  }

  // A log chain node whose entries are all removed is freed, unless it is
  // the head: a node left without live entries is leaked.
  void check_no_dead_nodes(omap_root_t &root) {
    auto t = create_read_transaction();
    auto addr = root.addr;
    for (size_t n = 0; addr != L_ADDR_NULL; ++n) {
      auto node = read_node(*t, addr);
      size_t live = 0;
      node->for_each_live_entry([&live](const auto &, uint32_t) {
        ++live;
        return false;
      });
      EXPECT_TRUE(n == 0 || live > 0)
        << "log chain node " << n << " has no live entries";
      addr = node->get_prev_addr();
    }
  }

  bool pending_trim = false;

  void run(const params_t &p) {
    auto root = init_root();
    unsigned done = 0;
    while (done < p.ops) {
      auto t = create_mutate_transaction();
      txn_trace.clear();
      unsigned n = std::min(1 + rand() % p.max_ops_per_txn, p.ops - done);
      for (unsigned i = 0; i < n; ++i) {
        const bool trim = pending_trim || next_trims(p);
        if (trim && i > 0) {
          // a write that trims runs alone, in the next transaction
          n = i;
          pending_trim = true;
          break;
        }
        osd_write(*t, root, p, trim);
        pending_trim = false;
        if (trim) {
          n = i + 1;
          break;
        }
      }
      submit_transaction(std::move(t));
      done += n;
      {
        SCOPED_TRACE("after " + std::to_string(head) +
                     " writes, last transaction:" + txn_trace);
        check_model(root);
        check_live_fastinfo_count(root, fastinfo_count());
        check_no_dead_nodes(root);
      }
      if (::testing::Test::HasFatalFailure() ||
          ::testing::Test::HasNonfatalFailure()) {
        return;
      }
    }
    replay_log();
    check_model(root);
    check_live_fastinfo_count(root, fastinfo_count());
    check_no_dead_nodes(root);
  }

  // no _fastinfo before the first write that sets it
  size_t fastinfo_count() const {
    return model.contains(log_manager::get_ow_key()) ? 1 : 0;
  }
};

TEST_P(log_manager_pg_log_test_t, merged_writes)
{
  run_async([this] {
    run(params_t{});
  });
}

// some writes set _info instead of _fastinfo
TEST_P(log_manager_pg_log_test_t, merged_writes_info)
{
  run_async([this] {
    params_t p;
    p.info_every = 3;
    run(p);
  });
}

// trims that remove more than a node of log entries
TEST_P(log_manager_pg_log_test_t, merged_writes_long_trims)
{
  run_async([this] {
    params_t p;
    p.max_trim = 150;
    p.trim_every = 8;
    run(p);
  });
}

// the same with one OSD write per transaction, as without merging
TEST_P(log_manager_pg_log_test_t, single_writes)
{
  run_async([this] {
    params_t p;
    p.max_ops_per_txn = 1;
    run(p);
  });
}

TEST_P(log_manager_pg_log_test_t, single_writes_info)
{
  run_async([this] {
    params_t p;
    p.max_ops_per_txn = 1;
    p.info_every = 3;
    run(p);
  });
}

TEST_P(log_manager_pg_log_test_t, single_writes_long_trims)
{
  run_async([this] {
    params_t p;
    p.max_ops_per_txn = 1;
    p.max_trim = 150;
    p.trim_every = 8;
    run(p);
  });
}

// Values that do not fit in one LogNode. Such a value has one chunk in each of
// several new LogNodes, and the entries that follow go into the LogNode with
// its last chunk.
struct log_manager_large_value_test_t : log_manager_fastinfo_test_t {
  using kvs_t = std::map<std::string, bufferlist>;

  // what the omap must hold
  kvs_t model;

  // the longest value that fits in one LogNode
  size_t max_val_length(omap_root_t &root, const std::string &key) {
    auto t = create_read_transaction();
    return read_node(*t, root.addr)->get_max_val_length(key.size());
  }

  void set(Transaction &t, omap_root_t &root, const kvs_t &kvs) {
    with_trans_intr(t, [&](auto &t) {
      return get_lm().omap_set_keys(root, t, kvs);
    }).unsafe_get();
    for (auto &[k, v] : kvs) {
      model[k] = v;
    }
  }

  void set(omap_root_t &root, const kvs_t &kvs) {
    auto t = create_mutate_transaction();
    set(*t, root, kvs);
    submit_transaction(std::move(t));
  }

  // a new log entry and a new _fastinfo, as for most writes, and @others
  kvs_t log_write(size_t log_len, const std::vector<std::string> &others = {}) {
    kvs_t kvs;
    kvs[log_key(++head)] = rand_buffer(log_len);
    kvs[log_manager::get_ow_key()] = rand_buffer(FASTINFO_VAL);
    for (auto &key : others) {
      kvs[key] = rand_buffer(FASTINFO_VAL);
    }
    return kvs;
  }

  void rm_key(omap_root_t &root, const std::string &key) {
    auto t = create_mutate_transaction();
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_rm_key(root, t, key);
    }).unsafe_get();
    submit_transaction(std::move(t));
    model.erase(key);
  }

  void rm_keys(Transaction &t, omap_root_t &root,
               const std::set<std::string> &keys) {
    with_trans_intr(t, [&](auto &t) {
      return get_lm().omap_rm_keys(root, t, keys);
    }).unsafe_get();
    for (auto &key : keys) {
      model.erase(key);
    }
  }

  void rm_keys(omap_root_t &root, const std::set<std::string> &keys) {
    auto t = create_mutate_transaction();
    rm_keys(*t, root, keys);
    submit_transaction(std::move(t));
  }

  // LogManager removes @last, too
  void rm_range(Transaction &t, omap_root_t &root, const std::string &first,
                const std::string &last) {
    with_trans_intr(t, [&](auto &t) {
      return get_lm().omap_rm_key_range(root, t, first, last);
    }).unsafe_get();
    std::erase_if(model, [&](const auto &kv) {
      return kv.first >= first && kv.first <= last;
    });
  }

  void rm_range(omap_root_t &root, const std::string &first,
                const std::string &last) {
    auto t = create_mutate_transaction();
    rm_range(*t, root, first, last);
    submit_transaction(std::move(t));
  }

  void trim_log(omap_root_t &root, uint64_t first, uint64_t last) {
    std::set<std::string> keys;
    for (auto v = first; v <= last; ++v) {
      keys.insert(log_key(v));
    }
    rm_keys(root, keys);
  }

  // Put a new LogNode on top of the log list, as LogManager does it.
  log_manager::LogNodeRef push_node(Transaction &t, omap_root_t &root) {
    auto dup_head = read_node(t, root.addr)->get_dup_head_addr();
    log_manager::LogNodeRef node = with_trans_intr(t, [&](auto &t) {
      return tm->alloc_non_data_extent<log_manager::LogNode>(
        t, root.hint, log_manager::LOG_NODE_BLOCK_SIZE);
    }).unsafe_get();
    node->set_prev_addr(root.addr);
    node->set_dup_head_addr(dup_head);
    root.update(node->get_laddr(), root.depth, root.hint, root.type);
    return node;
  }

  // The LogNodes that older versions left behind for a log entry of two
  // chunks and @writes writes after it: the writes did not remove the old
  // values of _fastinfo and can_rollback_to from the LogNode with the last
  // chunk.
  void old_large_entry(omap_root_t &root, unsigned writes) {
    auto t = create_mutate_transaction();
    const auto key = log_key(++head);
    auto first = push_node(*t, root);
    const size_t max = first->get_max_val_length(key.size());
    const auto val = rand_buffer(max + 1);
    bufferlist chunk1, chunk2;
    chunk1.substr_of(val, 0, max);
    chunk2.substr_of(val, max, 1);
    first->append_multi_block_kv(*t, key, chunk1, 1);
    auto last = push_node(*t, root);
    last->append_multi_block_kv(*t, key, chunk2, 2);
    model[key] = val;
    for (unsigned i = 0; i < writes; ++i) {
      for (const std::string k : {"_fastinfo", "can_rollback_to"}) {
        const auto v = rand_buffer(FASTINFO_VAL);
        last->append_kv(*t, k, v);
        model[k] = v;
      }
    }
    submit_transaction(std::move(t));
  }

  // A value of @chunks chunks for @key. If the key has a value already, both
  // are live now.
  void old_large_value(omap_root_t &root, const std::string &key,
                       unsigned chunks) {
    auto t = create_mutate_transaction();
    bufferlist val;
    for (unsigned idx = 1; idx <= chunks; ++idx) {
      auto node = push_node(*t, root);
      const auto chunk = rand_buffer(
        idx < chunks ? node->get_max_val_length(key.size()) : 100);
      node->append_multi_block_kv(*t, key, chunk, idx);
      val.append(chunk);
    }
    submit_transaction(std::move(t));
    model[key] = val;
  }

  // A LogNode without live entries that older versions did not free.
  void old_dead_node(omap_root_t &root) {
    auto t = create_mutate_transaction();
    auto node = push_node(*t, root);
    node->append_kv(*t, "_epoch", rand_buffer(4));
    node->remove_entry("_epoch");
    submit_transaction(std::move(t));
  }

  void expect_model(const auto &kvs, const char *what) {
    EXPECT_EQ(kvs.size(), model.size()) << what;
    for (auto &[k, v] : model) {
      auto it = kvs.find(k);
      if (it == kvs.end()) {
        ADD_FAILURE() << what << ": " << k << " is missing";
      } else {
        EXPECT_TRUE(it->second == v) << what << ": wrong value of " << k;
      }
    }
  }

  // read everything in each way there is
  void check_reads(omap_root_t &root) {
    auto t = create_read_transaction();
    auto config = OMapManager::omap_list_config_t()
      .without_max()
      .with_inclusive(true, true);
    // omap_list() keeps references to the bounds across suspension points
    const std::optional<std::string> first, last;
    auto listed = with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_list(root, t, first, last, config);
    }).unsafe_get();
    expect_model(std::get<1>(listed), "omap_list");

    kvs_t iterated;
    ObjectStore::omap_iter_seek_t start;
    OMapManager::omap_iterate_cb_t callback =
      [&](std::string_view key, std::string_view val) {
        iterated[std::string(key)].append(val.data(), val.size());
        return ObjectStore::omap_iter_ret_t::NEXT;
      };
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_iterate(root, t, start, callback);
    }).unsafe_get();
    expect_model(iterated, "omap_iterate");

    kvs_t got;
    for (auto &kv : model) {
      auto val = with_trans_intr(*t, [&](auto &t) {
        return get_lm().omap_get_value(root, t, kv.first);
      }).unsafe_get();
      if (val) {
        got[kv.first] = *val;
      }
    }
    expect_model(got, "omap_get_value");
  }

  // the LogNodes that take space, in a list or not
  unsigned count_log_nodes() {
    auto t = create_read_transaction();
    unsigned count = 0;
    with_trans_intr(*t, [this, &count](auto &t) {
      return tm->get_lba_manager()->scan_mapped_space(
        t,
        [&count](paddr_t paddr, extent_len_t len, extent_types_t type, laddr_t laddr) {
          if (type == extent_types_t::LOG_NODE) {
            count++;
          }
        });
    }).unsafe_get();
    return count;
  }

  // Every key has one live value, no LogNode but the two heads is without a
  // live entry, and there is no LogNode outside the two lists.
  void check_nodes(omap_root_t &root) {
    auto t = create_read_transaction();
    const laddr_t log_head = root.addr;
    const laddr_t dup_head = read_node(*t, log_head)->get_dup_head_addr();
    std::map<std::string, unsigned> values;
    unsigned nodes = 0;
    for (const laddr_t list_head : {log_head, dup_head}) {
      for (laddr_t addr = list_head; addr != L_ADDR_NULL; ++nodes) {
        auto node = read_node(*t, addr);
        unsigned live = 0;
        node->for_each_live_entry([&](const auto &ent, uint32_t) {
          ++live;
          // count a value of several chunks once
          if (ent.get_chunk_idx() <= 1) {
            ++values[ent.get_key()];
          }
          return false;
        });
        EXPECT_TRUE(live > 0 || addr == list_head)
          << "LogNode " << addr << " has no live entry";
        addr = node->get_prev_addr();
      }
    }
    for (auto &[key, n] : values) {
      EXPECT_EQ(n, 1u) << "live values of " << key;
    }
    EXPECT_EQ(values.size(), model.size());
    EXPECT_EQ(count_log_nodes(), nodes) << "LogNodes on disk and in the lists";
  }

  void check(omap_root_t &root) {
    check_reads(root);
    check_nodes(root);
  }

  // remove all log entries but the newest one, with or without gaps between
  // them
  void trim_all_but_newest(omap_root_t &root, bool gaps) {
    std::set<std::string> keys;
    for (auto &[k, v] : model) {
      if (log_manager::is_log_key(k) && k < log_key(head)) {
        keys.insert(k);
      }
    }
    ASSERT_FALSE(keys.empty());
    ASSERT_EQ(log_manager::is_continuous_fixed_width(keys), !gaps);
    rm_keys(root, keys);
  }

  void trim_old_nodes(bool gaps) {
    auto root = init_root();
    set(root, log_write(LOG_VAL, {"can_rollback_to", "_info"}));
    for (int i = 0; i < 100; ++i) {
      old_large_entry(root, 3);
      if (i % 10 == 0) {
        old_dead_node(root);
      }
      if (gaps && i == 50) {
        ++head;
      }
    }
    replay_log();
    check_reads(root);

    set(root, log_write(LOG_VAL, {"can_rollback_to"}));
    trim_all_but_newest(root, gaps);
    check_reads(root);
    // there is more than one trim cleans
    EXPECT_GT(count_log_nodes(), 10u);
    for (int i = 0; i < 2; ++i) {
      if (gaps) {
        ++head;
        set(root, log_write(LOG_VAL));
      }
      set(root, log_write(LOG_VAL));
      trim_all_but_newest(root, gaps);
      check_reads(root);
    }
    check(root);
    // the oldest LogNode, with _info, the head and the dup head
    EXPECT_LE(count_log_nodes(), 3u);
    replay_log();
    check(root);
  }
};

// A list that an older version wrote has several live values of a non-log key.
// The newest one counts.
TEST_P(log_manager_large_value_test_t, read_newest_value)
{
  run_async([this] {
    auto root = init_root();
    set(root, log_write(LOG_VAL, {"can_rollback_to", "_info"}));
    for (int i = 0; i < 3; ++i) {
      old_large_entry(root, 3);
      check_reads(root);
    }
    replay_log();
    check_reads(root);
  });
}

// The head keeps the bytes of its last value when it becomes empty. They must
// not be taken for a value.
TEST_P(log_manager_large_value_test_t, read_after_large_value_removed)
{
  run_async([this] {
    auto root = init_root();
    const std::string key = "_biginfo";
    set(root, {{key, rand_buffer(max_val_length(root, key) + 1)}});
    check_reads(root);
    rm_key(root, key);
    EXPECT_FALSE(has_key(root, key));
    check_reads(root);
    replay_log();
    EXPECT_FALSE(has_key(root, key));
    check_reads(root);
  });
}

// The head stays when all its entries are removed. When a new LogNode becomes
// the head, the old one must not stay in the list without a live entry.
TEST_P(log_manager_large_value_test_t, empty_head_is_replaced)
{
  run_async([this] {
    auto root = init_root();
    // a value of several chunks never goes into the head
    const size_t biginfo_len = max_val_length(root, "_biginfo") + 1;
    for (int i = 0; i < 3; ++i) {
      set(root, {{"_biginfo", rand_buffer(biginfo_len)}});
      check(root);
    }
    rm_key(root, "_biginfo");
    check(root);

    // only a removed _fastinfo is left in the head when the log entry comes
    const size_t max = max_val_length(root, log_key(0));
    for (const size_t len : {max, max + 1}) {
      set(root, log_write(LOG_VAL));
      trim_log(root, head, head);
      set(root, log_write(len));
      check(root);
      trim_log(root, head, head);
      check(root);
    }

    // PGLog removes and writes the whole log after a merge, and more than
    // BATCH_CREATE_SIZE keys always start a new dup LogNode
    for (int i = 0; i < 3; ++i) {
      kvs_t kvs;
      std::set<std::string> keys;
      for (uint64_t v = 1; v <= 60; ++v) {
        for (const auto &key : {log_key(v), "dup_" + log_key(v)}) {
          kvs[key] = rand_buffer(LOG_VAL);
          keys.insert(key);
        }
      }
      auto t = create_mutate_transaction();
      rm_keys(*t, root, keys);
      set(*t, root, kvs);
      submit_transaction(std::move(t));
      check(root);
    }
    replay_log();
    check(root);
  });
}

// The LogNodes of a large value replace an empty head. None of them may get its
// address: the next key of the same write would go into the freed LogNode.
TEST_P(log_manager_large_value_test_t, new_head_and_address_of_old_head)
{
  run_async([this] {
    auto root = init_root();
    auto new_head_node = [&] {
      const auto addr = root.addr;
      while (root.addr == addr) {
        set(root, log_write(LOG_VAL));
      }
      return head;
    };
    // Free the LogNode in the middle. The newest one has only a _fastinfo
    // then, which the write replaces.
    const auto first = new_head_node();
    new_head_node();
    trim_log(root, first, head);
    // Two chunks: one fits into the gap, the next free address is that of the
    // old head. More keys than the log entry and _fastinfo, because a write of
    // these two does not compare the addresses.
    set(root, log_write(max_val_length(root, log_key(0)) + 1,
                        {"can_rollback_to"}));
    check(root);
    replay_log();
    check(root);
  });
}

// Log entries of about one and two LogNodes, each followed by small writes. The
// trim must bring the log back to the size of an empty one.
TEST_P(log_manager_large_value_test_t, large_log_entries)
{
  run_async([this] {
    auto root = init_root();
    const auto empty_log = count_log_nodes();
    const std::vector<std::string> others = {
      "can_rollback_to", "rollback_info_trimmed_to"};
    set(root, log_write(LOG_VAL, others));
    const size_t max = max_val_length(root, log_key(0));
    for (const size_t len : {max - 1, max, max + 1, 2 * max, 2 * max + 1}) {
      SCOPED_TRACE("log entry of " + std::to_string(len) + " bytes");
      set(root, log_write(len));
      check(root);
      for (int i = 0; i < 10; ++i) {
        set(root, log_write(LOG_VAL, others));
        set(root, log_write(LOG_VAL));
      }
      check(root);
      replay_log();
      check(root);
    }
    trim_log(root, 1, head - 1);
    check(root);
    // what is left is one log entry and the three other keys
    EXPECT_LE(count_log_nodes(), empty_log + 1);
    rm_keys(root, {log_key(head), log_manager::get_ow_key(),
                   "can_rollback_to", "rollback_info_trimmed_to"});
    EXPECT_TRUE(model.empty());
    EXPECT_EQ(count_log_nodes(), empty_log);
    replay_log();
    check(root);
  });
}

// _biginfo gets large when a PG has a long history of intervals or many
// removed snapshots. _epoch and _info come after its last chunk.
TEST_P(log_manager_large_value_test_t, rewrite_large_biginfo)
{
  run_async([this] {
    auto root = init_root();
    set(root, log_write(LOG_VAL));
    const size_t max = max_val_length(root, "_biginfo");
    for (const size_t len : {max + 1, 2 * max + 1, max + 1, size_t(100),
                             max + 1, max, size_t(100)}) {
      SCOPED_TRACE("_biginfo of " + std::to_string(len) + " bytes");
      set(root, {{"_biginfo", rand_buffer(len)},
                 {"_epoch", rand_buffer(4)},
                 {"_info", rand_buffer(FASTINFO_VAL)}});
      check(root);
      replay_log();
      check(root);
    }
    rm_key(root, "_biginfo");
    EXPECT_FALSE(has_key(root, "_biginfo"));
    check(root);
  });
}

// When a key is removed, its older values must not take the place of the
// removed one.
TEST_P(log_manager_large_value_test_t, remove_key_with_old_values)
{
  run_async([this] {
    auto root = init_root();
    for (int i = 0; i < 3; ++i) {
      old_large_entry(root, 2);
    }
    rm_key(root, "can_rollback_to");
    EXPECT_FALSE(has_key(root, "can_rollback_to"));
    check_reads(root);
    rm_keys(root, {"_epoch", "_fastinfo"});
    EXPECT_FALSE(has_key(root, "_fastinfo"));
    check_reads(root);
    replay_log();
    check_reads(root);
  });
}

// omap_clear() is what removes the log when a PG is removed
TEST_P(log_manager_large_value_test_t, clear_frees_all_nodes)
{
  run_async([this] {
    ASSERT_EQ(count_log_nodes(), 0u);
    auto root = init_root();
    for (int i = 0; i < 20; ++i) {
      kvs_t kvs;
      for (int j = 0; j < 100; ++j) {
        const auto key = log_key(++head);
        kvs[key] = rand_buffer(LOG_VAL);
        kvs["dup_" + key] = rand_buffer(LOG_VAL);
      }
      set(root, kvs);
    }
    set(root, log_write(max_val_length(root, log_key(0)) + 1));
    check_reads(root);
    ASSERT_GT(count_log_nodes(), 20u);
    replay_log();
    auto t = create_mutate_transaction();
    with_trans_intr(*t, [&](auto &t) {
      return get_lm().omap_clear(root, t);
    }).unsafe_get();
    EXPECT_TRUE(root.is_null());
    submit_transaction(std::move(t));
    EXPECT_EQ(count_log_nodes(), 0u);
    replay_log();
    EXPECT_EQ(count_log_nodes(), 0u);
  });
}

// More than BATCH_CREATE_SIZE keys in one call. The dup entry of several chunks
// changes the log head, and the missing/ keys after it go into the log head.
TEST_P(log_manager_large_value_test_t, large_dup_in_many_keys)
{
  run_async([this] {
    auto root = init_root();
    set(root, log_write(LOG_VAL));
    replay_log();
    kvs_t kvs;
    const auto dup_key = "dup_" + log_key(head);
    kvs[dup_key] = rand_buffer(max_val_length(root, dup_key) + 1);
    for (int i = 0; i < 60; ++i) {
      kvs[fmt::format("missing/{:02}", i)] = rand_buffer(100);
    }
    set(root, kvs);
    check(root);
    replay_log();
    check(root);
  });
}

// The next log entry goes over a _fastinfo at the end of the head, but not if
// that is only the last chunk of it.
TEST_P(log_manager_large_value_test_t, large_fastinfo)
{
  run_async([this] {
    auto root = init_root();
    set(root, log_write(LOG_VAL));
    auto kvs = log_write(LOG_VAL);
    const auto key = log_manager::get_ow_key();
    kvs[key] = rand_buffer(max_val_length(root, key) + 1);
    set(root, kvs);
    check(root);
    set(root, log_write(LOG_VAL));
    check(root);
    replay_log();
    check(root);
  });
}

// The trim cleans what older versions left behind, a part of it each time.
TEST_P(log_manager_large_value_test_t, trim_cleans_old_nodes)
{
  run_async([this] {
    trim_old_nodes(false);
  });
}

// The same if the log has gaps, as on an EC shard that some writes did not
// change: the trimmed keys are not a range then.
TEST_P(log_manager_large_value_test_t, trim_with_gaps_cleans_old_nodes)
{
  run_async([this] {
    trim_old_nodes(true);
  });
}

// The limit on what one trim cleans can be reached at any chunk of an old
// value. The value must not lose only some of its chunks.
TEST_P(log_manager_large_value_test_t, trim_limit_in_old_large_value)
{
  run_async([this] {
    const std::string key = "_biginfo";
    // The next write goes into the newest empty LogNode, so one of them less
    // comes before the old values: 0, 1 or 2.
    for (const unsigned empty_nodes : {0u, 2u, 3u}) {
      SCOPED_TRACE(std::to_string(empty_nodes) + " empty LogNodes");
      model.clear();
      auto root = init_root();
      set(root, log_write(LOG_VAL));
      for (int i = 0; i < 30; ++i) {
        old_large_value(root, key, 3);
      }
      for (unsigned i = 0; i < empty_nodes; ++i) {
        old_dead_node(root);
      }
      check_reads(root);
      set(root, log_write(LOG_VAL, {key}));
      trim_all_but_newest(root, false);
      check_reads(root);

      std::map<uint64_t, unsigned> chunks;
      {
        auto t = create_read_transaction();
        for (auto addr = root.addr; addr != L_ADDR_NULL;) {
          auto node = read_node(*t, addr);
          node->for_each_live_entry([&](const auto &ent, uint32_t) {
            if (ent.get_key_view() == key) {
              ++chunks[ent.get_chunk_idx()];
            }
            return false;
          });
          addr = node->get_prev_addr();
        }
      }
      EXPECT_EQ(chunks[0], 1u);
      EXPECT_GT(chunks[3], 0u);
      EXPECT_EQ(chunks[1], chunks[3]);
      EXPECT_EQ(chunks[2], chunks[3]);

      replay_log();
      check_reads(root);
      rm_key(root, key);
      EXPECT_FALSE(has_key(root, key));
      check(root);

      auto t = create_mutate_transaction();
      with_trans_intr(*t, [&](auto &t) {
        return get_lm().omap_clear(root, t);
      }).unsafe_get();
      submit_transaction(std::move(t));
    }
  });
}

// The numbers in the missing items of clones 4 and 5 of an object look like
// the ends of a range of log keys. The one of clone 45 sorts between them.
TEST_P(log_manager_large_value_test_t, remove_missing_items_of_clones)
{
  run_async([this] {
    auto root = init_root();
    const std::string prefix = "missing/0000000000000003.E915304E.";
    const std::set<std::string> removed = {prefix + "4.obj", prefix + "5.obj"};
    const std::string kept = prefix + "45.obj";
    EXPECT_FALSE(log_manager::is_continuous_fixed_width(removed));
    ASSERT_LT(*removed.begin(), kept);
    ASSERT_LT(kept, *removed.rbegin());
    kvs_t kvs = log_write(LOG_VAL);
    for (auto &key : removed) {
      kvs[key] = rand_buffer(100);
    }
    kvs[kept] = rand_buffer(100);
    set(root, kvs);
    rm_keys(root, removed);
    EXPECT_TRUE(has_key(root, kept));
    check(root);
  });
}

// Both bounds are inclusive. A range that ends before it begins is empty, and
// so is one with an empty string as its end.
TEST_P(log_manager_large_value_test_t, remove_range_bounds)
{
  run_async([this] {
    auto root = init_root();
    for (int i = 0; i < 100; ++i) {
      set(root, log_write(LOG_VAL, {"_info"}));
    }
    rm_range(root, log_key(1), "");
    rm_range(root, "_info", "");
    rm_range(root, log_key(20), log_key(10));
    EXPECT_EQ(model.size(), 102u);
    check(root);
    rm_range(root, "", log_key(1));
    rm_range(root, log_key(2), log_key(50));
    rm_range(root, "_info", "_info");
    EXPECT_EQ(model.size(), 51u);
    check(root);
    replay_log();
    check(root);
  });
}

// omap_list() on a log object keeps to the limit and the bounds it is given and
// tells whether there is more
TEST_P(log_manager_large_value_test_t, list_in_parts)
{
  run_async([this] {
    auto root = init_root();
    for (int i = 0; i < 100; ++i) {
      set(root, log_write(LOG_VAL));
    }
    auto t = create_read_transaction();
    auto list = [&](const std::optional<std::string> &first,
                    const std::optional<std::string> &last,
                    OMapManager::omap_list_config_t config) {
      return with_trans_intr(*t, [&](auto &t) {
        return get_lm().omap_list(root, t, first, last, config);
      }).unsafe_get();
    };
    const auto config = OMapManager::omap_list_config_t(
      30, false, false);
    kvs_t listed;
    std::optional<std::string> start;
    unsigned calls = 0;
    for (bool done = false; !done; ++calls) {
      ASSERT_LT(calls, 10u);
      auto [complete, kvs] = list(start, std::nullopt, config);
      ASSERT_FALSE(kvs.empty());
      EXPECT_LE(kvs.size(), 30u);
      start = kvs.rbegin()->first;
      for (auto &[k, v] : kvs) {
        EXPECT_TRUE(listed.emplace(k, v).second) << k << " twice";
      }
      done = complete;
    }
    // 100 log entries and _fastinfo
    EXPECT_EQ(calls, 4u);
    expect_model(listed, "omap_list in parts");

    auto count = [&](bool first_inclusive, bool last_inclusive) {
      auto [complete, kvs] = list(log_key(10), log_key(20),
        OMapManager::omap_list_config_t(
          128, first_inclusive, last_inclusive));
      EXPECT_TRUE(complete);
      return kvs.size();
    };
    EXPECT_EQ(count(true, true), 11u);
    EXPECT_EQ(count(false, true), 10u);
    EXPECT_EQ(count(true, false), 10u);
    EXPECT_EQ(count(false, false), 9u);
  });
}

// Random writes with values of all sizes: log writes with and without other
// keys, some of them with a gap in the log, trims that turn log entries into
// dups, rewrites of the whole log, missing items, and restarts. Keys are
// removed one by one or as a range. After each transaction the omap must hold
// what was written, in no more LogNodes than needed.
TEST_P(log_manager_large_value_test_t, random_sizes)
{
  run_async([this] {
    auto root = init_root();
    const size_t max = max_val_length(root, log_key(0));
    auto value = [&] {
      switch (rand() % 12) {
      case 0:
        return rand_buffer(1 + rand() % (5 * max / 2));
      case 1:
        // around the limit, which depends on the length of the key
        return rand_buffer(max - 40 + rand() % 80);
      case 2:
        return rand_buffer(1 + rand() % max);
      default:
        return rand_buffer(1 + rand() % 300);
      }
    };
    const std::vector<std::string> infos = {
      "_biginfo", "_epoch", "_info", "can_rollback_to",
      "rollback_info_trimmed_to"};
    // most dups and rewritten entries are small, to keep a transaction small
    auto small_value = [&] {
      return rand() % 4 ? rand_buffer(60) : value();
    };
    uint64_t tail = 0;      // the log is (tail, head]
    uint64_t dup_tail = 0;  // the dups are (dup_tail, tail]
    for (int i = 0; i < 250; ++i) {
      auto t = create_mutate_transaction();
      std::ostringstream trace;
      trace << "transaction " << i << ":";
      kvs_t kvs;
      // SeaStore does not merge other writes with a removal in the log object
      unsigned writes = 1;
      switch (rand() % 8) {
      case 0:
        // trim
        if (tail < head) {
          const uint64_t to = tail + 1 + rand() % (head - tail);
          std::set<std::string> keys;
          for (; tail < to; ++tail) {
            if (const auto key = log_key(tail + 1); model.contains(key)) {
              keys.insert(key);
              kvs["dup_" + key] = small_value();
            }
          }
          for (; tail - dup_tail > 70; ++dup_tail) {
            const auto key = "dup_" + log_key(dup_tail + 1);
            kvs.erase(key);
            if (model.contains(key)) {
              keys.insert(key);
            }
          }
          if (rand() % 4 == 0) {
            keys.insert(fmt::format("missing/{:02}", rand() % 80));
          }
          trace << " trim to " << to;
          rm_keys(*t, root, keys);
        }
        break;
      case 1:
        // rewrite the log
        {
          std::set<std::string> keys;
          for (auto &[k, v] : model) {
            if (log_manager::is_log_key(k)) {
              keys.insert(k);
              kvs[k] = small_value();
            }
          }
          trace << " rewrite " << keys.size() << " entries";
          if (rand() % 2) {
            rm_keys(*t, root, keys);
          } else {
            // as PGLog::_write_log_and_missing() does it
            trace << " (range)";
            const auto first = log_key(0);
            const auto last = log_key(std::numeric_limits<uint64_t>::max());
            rm_range(*t, root, first, last);
            rm_range(*t, root, "dup_" + first, "dup_" + last);
          }
        }
        break;
      case 2:
        // recovered objects
        {
          std::set<std::string> keys;
          for (int j = 0; j < 5; ++j) {
            keys.insert(fmt::format("missing/{:02}", rand() % 80));
          }
          keys.insert(infos[rand() % infos.size()]);
          trace << " remove missing items";
          rm_keys(*t, root, keys);
          if (rand() % 2) {
            const auto first = rand() % 80;
            trace << " (range from " << first << ")";
            rm_range(*t, root, fmt::format("missing/{:02}", first),
                     fmt::format("missing/{:02}", first + 10));
          }
        }
        break;
      case 3:
        for (int j = rand() % 80; j > 0; --j) {
          kvs[fmt::format("missing/{:02}", rand() % 80)] = rand_buffer(100);
        }
        trace << " add missing items";
        break;
      default:
        writes = 1 + rand() % 4;
      }
      for (unsigned w = 0; w < writes; ++w) {
        if (rand() % 8 == 0) {
          // an EC shard does not get all log entries
          ++head;
        }
        kvs[log_key(++head)] = value();
        kvs[log_manager::get_ow_key()] = rand_buffer(FASTINFO_VAL);
        if (rand() % 3 == 0) {
          kvs[infos[rand() % infos.size()]] = value();
        }
        trace << " write";
        for (auto &[k, v] : kvs) {
          if (v.length() > 300) {
            trace << " " << k << "=" << v.length();
          }
        }
        set(*t, root, kvs);
        kvs.clear();
      }
      submit_transaction(std::move(t));
      if (i % 20 == 0) {
        trace << " restart";
        replay_log();
      }
      SCOPED_TRACE(trace.str());
      check(root);
      if (::testing::Test::HasFailure()) {
        return;
      }
    }
    replay_log();
    check(root);
  });
}

INSTANTIATE_TEST_SUITE_P(
  omap_manager_test,
  omap_manager_test_t,
  ::testing::Combine(
    ::testing::Values (
      "segmented",
      "circularbounded"
    ),
    ::testing::Values(
      integrity_check_t::FULL_CHECK)
  )
);

INSTANTIATE_TEST_SUITE_P(
  log_manager_fastinfo_test,
  log_manager_fastinfo_test_t,
  ::testing::Combine(
    ::testing::Values (
      "segmented",
      "circularbounded"
    ),
    ::testing::Values(
      integrity_check_t::FULL_CHECK)
  )
);

INSTANTIATE_TEST_SUITE_P(
  log_manager_trim_test,
  log_manager_trim_test_t,
  ::testing::Combine(
    ::testing::Values (
      "segmented",
      "circularbounded"
    ),
    ::testing::Values(
      integrity_check_t::FULL_CHECK)
  )
);

INSTANTIATE_TEST_SUITE_P(
  log_manager_pg_log_test,
  log_manager_pg_log_test_t,
  ::testing::Combine(
    ::testing::Values (
      "segmented",
      "circularbounded"
    ),
    ::testing::Values(
      integrity_check_t::FULL_CHECK)
  )
);

INSTANTIATE_TEST_SUITE_P(
  log_manager_large_value_test,
  log_manager_large_value_test_t,
  ::testing::Combine(
    ::testing::Values (
      "segmented",
      "circularbounded"
    ),
    ::testing::Values(
      integrity_check_t::FULL_CHECK)
  )
);
