// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/crimson/gtest_seastar.h"

#include <set>
#include <utility>
#include <vector>

#include "crimson/common/config_proxy.h"
#include "crimson/osd/pg_map.h"

using crimson::core_id_t;
using crimson::NULL_CORE;
using crimson::NULL_STORE_INDEX;
using crimson::store_index_t;
using crimson::osd::PGShardMapping;

namespace {

constexpr unsigned NUM_CORES = 4;
constexpr const char *REQUIRE_MATCH_OPT =
  "seastore_require_partition_count_match_reactor_count";

spg_t make_pgid(uint32_t seed)
{
  return spg_t(pg_t(seed, 1));
}

// Lets a test have another number of store shards than of cores. Must run
// inside a seastar thread, on shard 0.
struct allow_mismatch_t {
  allow_mismatch_t() {
    // the test main() only starts the sharded conf; make its config
    // visible on the other shards so that set_val() can propagate
    crimson::common::sharded_conf().invoke_on(
      0, &crimson::common::ConfigProxy::start).get();
    crimson::common::local_conf().set_val(REQUIRE_MATCH_OPT, "false").get();
  }
  ~allow_mismatch_t() {
    crimson::common::local_conf().set_val(REQUIRE_MATCH_OPT, "true").get();
  }
};

// Must run inside a seastar thread, on shard 0.
struct mapping_t {
  seastar::sharded<PGShardMapping> sharded;

  explicit mapping_t(uint32_t store_shard_nums) {
    sharded.start(core_id_t{0}, core_id_t{NUM_CORES}, store_shard_nums).get();
  }
  ~mapping_t() {
    sharded.stop().get();
  }

  core_id_t add(uint32_t seed, bool is_primary) {
    return sharded.local().get_or_create_pg_mapping(
      make_pgid(seed), NULL_CORE, NULL_STORE_INDEX, is_primary).get().first;
  }
  // the pool is about to shrink to merge_pg_num
  std::pair<core_id_t, store_index_t> add_for_merge(
    uint32_t seed, bool is_primary, unsigned merge_pg_num) {
    return sharded.local().get_or_create_pg_mapping(
      make_pgid(seed), NULL_CORE, NULL_STORE_INDEX, is_primary, nullptr,
      merge_pg_num).get();
  }
  bool can_merge(uint32_t a, uint32_t b) {
    return !sharded.local().in_different_stores(make_pgid(a), make_pgid(b));
  }
  // pin a pg to core, as load_pgs() does
  void add_on(uint32_t seed, core_id_t core, bool is_primary) {
    sharded.local().get_or_create_pg_mapping(
      make_pgid(seed), core, 0, is_primary).get();
  }
  void set_primary(uint32_t seed, bool is_primary) {
    sharded.local().set_pg_primary(make_pgid(seed), is_primary).get();
  }
  void remove(uint32_t seed) {
    sharded.local().remove_pg_mapping(make_pgid(seed)).get();
  }
  // map a pg to core even if it is mapped, returns the core it was on
  core_id_t replace(uint32_t seed, core_id_t core, bool is_primary) {
    core_id_t replaced = NULL_CORE;
    auto mapping = sharded.local().get_or_create_pg_mapping(
      make_pgid(seed), core, 0, is_primary, &replaced).get();
    EXPECT_EQ(mapping.first, core);
    sharded.invoke_on_all([seed, core](auto &local) {
      EXPECT_EQ(local.get_pg_mapping(make_pgid(seed)), core);
    }).get();
    return replaced;
  }
};

} // anonymous namespace

struct pg_shard_mapping_test_t : public seastar_test_suite_t {};

// Replicas are piled on cores 1-3 so a placement by total pg count would
// put every primary on core 0. Primaries must spread out instead.
TEST_F(pg_shard_mapping_test_t, primaries_spread_across_cores)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    mapping_t m(NUM_CORES);
    uint32_t seed = 0;
    for (core_id_t core = 1; core < NUM_CORES; ++core) {
      for (int i = 0; i < 6; ++i) {
        m.add_on(seed++, core, false);
      }
    }
    std::vector<unsigned> primaries(NUM_CORES, 0);
    for (unsigned i = 0; i < 2 * NUM_CORES; ++i) {
      ++primaries[m.add(seed++, true)];
    }
    for (auto count : primaries) {
      EXPECT_EQ(count, 2u);
    }
  });
}

// A lookup must not map a pg that the OSD does not have.
TEST_F(pg_shard_mapping_test_t, lookup_does_not_map)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    mapping_t m(NUM_CORES);
    const auto &mapping = m.sharded.local();
    EXPECT_FALSE(mapping.find_pg_mapping(make_pgid(0)));
    EXPECT_EQ(mapping.get_num_pgs(), 0u);

    m.add_on(0, 2, false);
    const auto found = mapping.find_pg_mapping(make_pgid(0));
    ASSERT_TRUE(found);
    EXPECT_EQ(found->first, 2u);
    EXPECT_EQ(found->second, 0u);
    EXPECT_FALSE(mapping.find_pg_mapping(make_pgid(1)));
  });
}

// A pg promoted after it was mapped counts, so new primaries avoid its core.
TEST_F(pg_shard_mapping_test_t, promoted_pg_is_counted)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    mapping_t m(NUM_CORES);
    core_id_t promoted_core = NULL_CORE;
    for (uint32_t seed = 0; seed < NUM_CORES; ++seed) {
      auto core = m.add(seed, false);
      if (seed == 2) {
        promoted_core = core;
      }
    }
    m.set_primary(2, true);
    std::set<core_id_t> cores;
    for (uint32_t seed = 10; seed < 10 + NUM_CORES - 1; ++seed) {
      cores.insert(m.add(seed, true));
    }
    EXPECT_EQ(cores.size(), NUM_CORES - 1);
    EXPECT_EQ(cores.count(promoted_core), 0u);
  });
}

// A pg demoted, or removed, stops counting, so its core is used again.
TEST_F(pg_shard_mapping_test_t, demoted_and_removed_pg_are_not_counted)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    mapping_t m(NUM_CORES);
    std::vector<core_id_t> cores;
    for (uint32_t seed = 0; seed < NUM_CORES; ++seed) {
      cores.push_back(m.add(seed, true));
    }
    m.set_primary(1, false);
    EXPECT_EQ(m.add(10, true), cores[1]);
    m.remove(3);
    EXPECT_EQ(m.add(11, true), cores[3]);
  });
}

// All cores see the new mapping, and the pg counts for its new core only.
TEST_F(pg_shard_mapping_test_t, replaced_mapping_moves_the_count)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    mapping_t m(NUM_CORES);
    std::vector<core_id_t> cores;
    for (uint32_t seed = 0; seed < NUM_CORES; ++seed) {
      cores.push_back(m.add(seed, true));
    }
    EXPECT_EQ(m.replace(1, cores[1], true), NULL_CORE);
    EXPECT_EQ(m.replace(1, cores[2], true), cores[1]);
    EXPECT_EQ(m.add(10, true), cores[1]);
    // not mapped before
    EXPECT_EQ(m.replace(11, cores[3], false), NULL_CORE);
  });
}

// With more cores than store shards, a pg is remapped to an alien core, which
// is counted under the core it came from. Demoting such a pg must lower
// that core's count: after demoting pg 3, its core is the least loaded.
TEST_F(pg_shard_mapping_test_t, alien_core_primaries_are_counted)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    constexpr uint32_t store_shard_nums = NUM_CORES / 2;
    // the test main() only starts the sharded conf; make its config
    // visible on the other shards so that set_val() can propagate
    crimson::common::sharded_conf().invoke_on(
      0, &crimson::common::ConfigProxy::start).get();
    crimson::common::local_conf().set_val(REQUIRE_MATCH_OPT, "false").get();
    {
      mapping_t m(store_shard_nums);
      std::vector<core_id_t> cores;
      for (uint32_t seed = 0; seed < NUM_CORES; ++seed) {
        cores.push_back(m.add(seed, true));
      }
      // 2 pgs per store shard, the second one of each on an alien core
      ASSERT_GE(cores[2], store_shard_nums);
      ASSERT_GE(cores[3], store_shard_nums);
      m.set_primary(3, false);
      EXPECT_EQ(m.add(10, true) % store_shard_nums,
                cores[3] % store_shard_nums);
    }
    crimson::common::local_conf().set_val(REQUIRE_MATCH_OPT, "true").get();
  });
}

// A split creates the child on the core of its parent, which can be an alien
// core. The child must be mapped to that core, even if another one that shares
// the store shard has fewer pgs, and must count for it and for the store shard.
TEST_F(pg_shard_mapping_test_t, pg_is_mapped_to_the_given_alien_core)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    // cores 0 and 2 share a store shard, and so do 1 and 3
    static_assert(NUM_CORES == 4);
    constexpr uint32_t store_shard_nums = NUM_CORES / 2;
    crimson::common::sharded_conf().invoke_on(
      0, &crimson::common::ConfigProxy::start).get();
    crimson::common::local_conf().set_val(REQUIRE_MATCH_OPT, "false").get();
    {
      mapping_t m(store_shard_nums);
      EXPECT_EQ(m.replace(0, 0, false), NULL_CORE);
      EXPECT_EQ(m.replace(1, 0, false), NULL_CORE);
      EXPECT_EQ(m.replace(2, 3, false), NULL_CORE);
      // the pgs per core are now 2, 0, 0, 1
      EXPECT_EQ(m.add(10, false), 1u);
      EXPECT_EQ(m.add(11, false), 2u);
      EXPECT_EQ(m.replace(2, 0, false), 3u);
      // 3, 1, 1, 0
      EXPECT_EQ(m.add(12, false), 3u);
    }
    crimson::common::local_conf().set_val(REQUIRE_MATCH_OPT, "true").get();
  });
}

// When the pool is about to shrink, a new pg goes to the core of a pg that it
// will be merged with, whatever the load of that core is.
TEST_F(pg_shard_mapping_test_t, pgs_that_will_merge_meet)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    mapping_t m(NUM_CORES);
    // the pgs that stay when pg_num drops to 8
    std::vector<core_id_t> cores;
    for (uint32_t seed = 0; seed < 8; ++seed) {
      cores.push_back(m.add(seed, seed % 3 == 0));
    }
    for (uint32_t seed : {8, 24, 16, 15, 13}) {
      EXPECT_EQ(m.add_for_merge(seed, seed % 2, 8).first, cores[seed % 8]);
    }
    // cores[0] has the most pgs
    EXPECT_NE(m.add(32, false), cores[0]);
  });
}

// The first of the pgs that will merge is placed by load, and the others
// follow it. The one that stays may be the last that comes.
TEST_F(pg_shard_mapping_test_t, merge_target_follows_its_sources)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    mapping_t m(NUM_CORES);
    const auto core = m.add_for_merge(9, false, 8).first;
    EXPECT_EQ(m.add_for_merge(17, true, 8).first, core);
    EXPECT_EQ(m.add_for_merge(1, true, 8).first, core);
    std::set<core_id_t> others;
    for (uint32_t seed = 2; seed < 2 + NUM_CORES - 1; ++seed) {
      others.insert(m.add_for_merge(seed, false, 8).first);
    }
    EXPECT_EQ(others.size(), NUM_CORES - 1);
    EXPECT_FALSE(others.contains(core));
  });
}

// With more cores than store shards, pgs that will merge only have to share the
// store shard, and use all of its cores.
TEST_F(pg_shard_mapping_test_t, merge_with_several_cores_per_store_shard)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    constexpr uint32_t store_shard_nums = NUM_CORES / 2;
    allow_mismatch_t allow_mismatch;
    mapping_t m(store_shard_nums);
    const auto core = m.add(0, false);
    m.add(1, false);
    EXPECT_FALSE(m.can_merge(0, 1));
    const auto sibling = m.add_for_merge(8, false, 8).first;
    EXPECT_EQ(sibling % store_shard_nums, core % store_shard_nums);
    EXPECT_NE(sibling, core);
    EXPECT_TRUE(m.can_merge(0, 8));
  });
}

// With fewer cores than store shards, a core has several of them, and pgs of
// one core may be in different shards.
TEST_F(pg_shard_mapping_test_t, merge_with_several_store_shards_per_core)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    constexpr uint32_t store_shard_nums = NUM_CORES * 2;
    allow_mismatch_t allow_mismatch;
    mapping_t m(store_shard_nums);
    std::vector<std::pair<core_id_t, store_index_t>> locations;
    for (uint32_t seed = 0; seed < store_shard_nums; ++seed) {
      locations.push_back(m.add_for_merge(seed, false, 0));
    }
    for (uint32_t a = 0; a < store_shard_nums; ++a) {
      for (uint32_t b = 0; b < a; ++b) {
        EXPECT_FALSE(m.can_merge(a, b));
      }
    }
    for (uint32_t seed = 0; seed < store_shard_nums; ++seed) {
      const auto sibling = seed + store_shard_nums;
      EXPECT_EQ(m.add_for_merge(sibling, false, store_shard_nums),
                locations[seed]);
      EXPECT_TRUE(m.can_merge(seed, sibling));
    }
    // a split maps the child to the store shard of its parent
    for (uint32_t seed = 0; seed < store_shard_nums; ++seed) {
      const auto child = seed + 2 * store_shard_nums;
      const auto [core, store_index] = locations[seed];
      core_id_t replaced = NULL_CORE;
      m.sharded.local().get_or_create_pg_mapping(
        make_pgid(child), core, store_index, false, &replaced).get();
      EXPECT_EQ(replaced, NULL_CORE);
      EXPECT_TRUE(m.can_merge(seed, child));
    }
  });
}
