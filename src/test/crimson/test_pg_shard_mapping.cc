// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/crimson/gtest_seastar.h"

#include <vector>

#include "crimson/osd/pg_map.h"

using crimson::core_id_t;
using crimson::NULL_CORE;
using crimson::osd::PGShardMapping;

namespace {

constexpr unsigned NUM_CORES = 4;

spg_t make_pgid(uint32_t seed)
{
  return spg_t(pg_t(seed, 1));
}

// Must run inside a seastar thread, on shard 0.
struct mapping_t {
  seastar::sharded<PGShardMapping> sharded;

  mapping_t() {
    sharded.start(core_id_t{0}, core_id_t{NUM_CORES}).get();
  }
  ~mapping_t() {
    sharded.stop().get();
  }

  core_id_t add(uint32_t seed, bool is_primary) {
    return sharded.local().get_or_create_pg_mapping(
      make_pgid(seed), NULL_CORE, is_primary).get();
  }
  // pin a pg to core, as load_pgs() does
  void add_on(uint32_t seed, core_id_t core, bool is_primary) {
    sharded.local().get_or_create_pg_mapping(
      make_pgid(seed), core, is_primary).get();
  }
  void set_primary(uint32_t seed, bool is_primary) {
    sharded.local().set_pg_primary(make_pgid(seed), is_primary).get();
  }
  void remove(uint32_t seed) {
    sharded.local().remove_pg_mapping(make_pgid(seed)).get();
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
    mapping_t m;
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

// A pg promoted after it was mapped counts, so new primaries avoid its core.
TEST_F(pg_shard_mapping_test_t, promoted_pg_is_counted)
{
  run_async([] {
    if (seastar::this_smp_shard_count() != NUM_CORES) {
      GTEST_SKIP() << "needs --smp " << NUM_CORES;
    }
    mapping_t m;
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
    mapping_t m;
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
