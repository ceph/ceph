// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Unit tests for the probation segment of the binned LRU block cache:
 * admission on the second later use, the bound on probation, which entry
 * eviction takes, and the list pointers after removals.
 */

#include <random>
#include <vector>
#include <memory>
#include <string>

#include "gtest/gtest.h"
#include "global/global_context.h"
#include "kv/rocksdb_cache/Binned2QCache.h"

using rocksdb_cache::Binned2QCacheShard;
using rocksdb_cache::l_probation;
using rocksdb_cache::l_elems;
using rocksdb_cache::l_usage;
using rocksdb_cache::l_pinned;

namespace {

/// One shard driven directly, so the test does not depend on the Cache API
/// of the RocksDB version in use. Values are never dereferenced.
struct Shard {
  std::unique_ptr<Binned2QCacheShard> s;

  Shard(size_t capacity, double probation_ratio) {
    s = std::make_unique<Binned2QCacheShard>(g_ceph_context, capacity,
                                              false, 0.0);
    s->SetProbationRatio(probation_ratio);
  }
  static uint32_t hash(const std::string& key) {
    return (uint32_t)std::hash<std::string>{}(key);
  }
  void insert(const std::string& key, size_t charge,
              rocksdb::Cache::Priority pri = rocksdb::Cache::Priority::LOW,
              const rocksdb::Cache::CacheItemHelper* helper = nullptr) {
    rocksdb::Status st = s->Insert(key, hash(key), nullptr, helper, charge,
                                   nullptr, pri);
    ASSERT_TRUE(st.ok()) << st.ToString();
  }
  /// look the entry up and release it: one use
  bool hit(const std::string& key) {
    rocksdb::Cache::Handle* h = s->Lookup(key, hash(key));
    if (!h) {
      return false;
    }
    s->Release(h);
    return true;
  }
  void erase(const std::string& key) {
    s->Erase(key, hash(key));
  }
  size_t probation() {
    return s->GetStats()[l_probation];
  }
  size_t usage() {
    return s->GetUsage();
  }
  /// a use in each of two later bins: the admission rule
  void promote(const std::string& key) {
    for (int b = 0; b < 2; b++) {
      s->shift_bins();
      ASSERT_TRUE(hit(key)) << key;
    }
  }
  /// insert into the main pool: through probation, promoted at once, since
  /// probation holds only its share and would evict earlier newcomers
  void insert_main(const std::string& key, size_t charge) {
    insert(key, charge);
    promote(key);
  }
};

} // anonymous namespace

TEST(Binned2QCache, promoted_after_uses_in_two_later_bins) {
  Shard c(1000, 0.5);
  c.insert("a", 100);
  EXPECT_EQ(100u, c.probation()) << "a new block is on probation";
  EXPECT_EQ(100u, c.usage());

  EXPECT_TRUE(c.hit("a"));
  EXPECT_EQ(100u, c.probation()) << "a use in the same bin does not count";

  c.s->shift_bins();
  EXPECT_TRUE(c.hit("a"));
  EXPECT_EQ(100u, c.probation()) << "one later use is not enough";
  EXPECT_TRUE(c.hit("a"));
  EXPECT_EQ(100u, c.probation()) << "nor a second use in that same bin";

  c.s->shift_bins();
  EXPECT_TRUE(c.hit("a"));
  EXPECT_EQ(0u, c.probation()) << "a use in a second later bin promotes";
  EXPECT_EQ(100u, c.usage());
}

// RocksDB inserts a block with a handle and reads it before releasing; a
// second reader may look the block up meanwhile. The block is still new to
// the cache and must start on probation.
TEST(Binned2QCache, block_shared_before_first_release_starts_on_probation) {
  Shard c(1000, 0.5);
  rocksdb::Cache::Handle* inserter = nullptr;
  ASSERT_TRUE(c.s->Insert("a", Shard::hash("a"), nullptr, nullptr, 100, &inserter,
                          rocksdb::Cache::Priority::LOW).ok());
  rocksdb::Cache::Handle* reader = c.s->Lookup("a", Shard::hash("a"));
  ASSERT_TRUE(reader);
  c.s->Release(reader);
  c.s->Release(inserter);  // the last reference: the block enters the list
  EXPECT_EQ(100u, c.probation());
  EXPECT_EQ(100u, c.usage());
}

TEST(Binned2QCache, ratio_zero_admits_at_once) {
  Shard c(1000, 0);
  c.insert("a", 100);
  EXPECT_EQ(0u, c.probation());
  EXPECT_EQ(100u, c.usage());
}

TEST(Binned2QCache, trimmed_to_its_share_under_capacity) {
  Shard c(1000, 0.1);  // probation may hold 100 of a cache that holds 1000
  c.insert("p1", 50);
  c.insert("p2", 50);
  EXPECT_EQ(100u, c.probation());
  c.insert("p3", 50);
  EXPECT_EQ(100u, c.probation()) << "beyond its share the oldest goes";
  EXPECT_EQ(100u, c.usage()) << "although the cache is far from full";
  EXPECT_FALSE(c.hit("p1"));
  EXPECT_TRUE(c.hit("p2"));
  EXPECT_TRUE(c.hit("p3"));
}

// With the main pool filling the cache, eviction takes the main pool's
// oldest entry while probation is below half its share, so that new blocks
// keep getting their chance; at or above half, probation's oldest goes.
TEST(Binned2QCache, eviction_spares_probation_below_half_its_share) {
  Shard c(1000, 0.2);  // probation share 200, half of it 100
  for (int i = 1; i <= 9; i++) {
    c.insert_main("m" + std::to_string(i), 100);
  }
  ASSERT_EQ(0u, c.probation());
  ASSERT_EQ(900u, c.usage());

  c.insert("p1", 90);  // probation 90: below half its share
  ASSERT_EQ(90u, c.probation());
  c.insert("p2", 100); // 1090 > 1000: something must go
  EXPECT_EQ(190u, c.probation());
  EXPECT_EQ(990u, c.usage());
  EXPECT_FALSE(c.hit("m1")) << "the main pool's oldest entry went";
  for (int i = 2; i <= 9; i++) {
    EXPECT_TRUE(c.hit("m" + std::to_string(i))) << "m" << i;
  }
  EXPECT_TRUE(c.hit("p1"));
  EXPECT_TRUE(c.hit("p2"));
}

TEST(Binned2QCache, eviction_takes_probation_at_or_above_half) {
  Shard c(1000, 0.2);
  for (int i = 1; i <= 8; i++) {
    c.insert_main("m" + std::to_string(i), 100);
  }
  c.insert("p1", 100);
  c.insert("p2", 100);  // probation 200: at its share, usage 1000
  ASSERT_EQ(200u, c.probation());
  ASSERT_EQ(1000u, c.usage());

  c.insert("p3", 100);  // 1100 > 1000: probation's oldest goes
  EXPECT_FALSE(c.hit("p1"));
  EXPECT_TRUE(c.hit("m1")) << "the main pool is untouched";
  EXPECT_TRUE(c.hit("p2"));
  EXPECT_TRUE(c.hit("p3"));
  EXPECT_EQ(200u, c.probation());
  EXPECT_EQ(1000u, c.usage());
}

// The two list pointers, newest probation entry and newest low-priority
// entry, after removing exactly those entries: later inserts and evictions
// must still land in the right place.
TEST(Binned2QCache, list_pointers_after_removing_the_newest_entries) {
  Shard c(1000, 0.2);
  c.insert_main("m1", 100);
  c.insert_main("m2", 100);
  c.insert("p1", 100);
  c.insert("p2", 100);
  ASSERT_EQ(200u, c.probation());
  ASSERT_EQ(400u, c.usage());

  c.erase("p2");  // the newest probation entry
  EXPECT_EQ(100u, c.probation());
  c.insert("p3", 100);  // goes above p1, below the main pool
  EXPECT_EQ(200u, c.probation());
  c.erase("m2");  // the newest low-priority entry
  EXPECT_EQ(300u, c.usage());

  // p3 is promoted: it must be inserted above m1, the newest main entry now
  c.promote("p3");
  EXPECT_EQ(100u, c.probation());

  // oldest first: p1 (probation), m1, p3
  c.s->SetCapacity(250);
  EXPECT_FALSE(c.hit("p1"));
  EXPECT_TRUE(c.hit("m1"));
  EXPECT_TRUE(c.hit("p3"));
  EXPECT_EQ(0u, c.probation());
  c.s->SetCapacity(150);
  EXPECT_FALSE(c.hit("m1"));
  EXPECT_TRUE(c.hit("p3"));
  EXPECT_EQ(100u, c.usage());
}

TEST(Binned2QCache, erase_unref_entries_keeps_the_element_count) {
  Shard c(1000, 0.5);
  c.insert("a", 100);
  c.insert("b", 100);
  EXPECT_EQ(2u, c.s->GetStats()[l_elems]);
  c.s->EraseUnRefEntries();
  EXPECT_EQ(0u, c.s->GetStats()[l_elems]);
  EXPECT_EQ(0u, c.usage());
  EXPECT_EQ(0u, c.probation());
}

// A block inserted with high priority is admitted at once, whether or not
// a high-priority pool is set.
TEST(Binned2QCache, high_priority_block_is_admitted_at_once) {
  Shard c(1000, 0.5);  // high_pri_pool_ratio 0
  c.insert("filter", 100, rocksdb::Cache::Priority::HIGH);
  EXPECT_EQ(0u, c.probation());
  EXPECT_EQ(100u, c.usage());
  EXPECT_TRUE(c.hit("filter"));
}

// Index and filter blocks are used by every read of their SST file. RocksDB
// inserts them with low priority unless told otherwise (Ceph's default), so
// they are told by their role, and admitted at once.
TEST(Binned2QCache, index_and_filter_blocks_are_admitted_at_once) {
  using rocksdb::CacheEntryRole;
  Shard c(1000, 0.5);
  static const rocksdb::Cache::CacheItemHelper
    filter(CacheEntryRole::kFilterBlock, nullptr),
    index(CacheEntryRole::kIndexBlock, nullptr),
    data(CacheEntryRole::kDataBlock, nullptr);
  c.insert("filter", 100, rocksdb::Cache::Priority::LOW, &filter);
  c.insert("index", 100, rocksdb::Cache::Priority::LOW, &index);
  EXPECT_EQ(0u, c.probation());
  c.insert("data", 100, rocksdb::Cache::Priority::LOW, &data);
  EXPECT_EQ(100u, c.probation());
  EXPECT_EQ(300u, c.usage());
}

// Room for a block that skips probation is not room for a newcomer to
// prove itself in: the oldest block goes, probation's first.
TEST(Binned2QCache, index_block_takes_the_oldest_block) {
  using rocksdb::CacheEntryRole;
  Shard c(1000, 0.5);  // probation's share 500; main yields below 250
  static const rocksdb::Cache::CacheItemHelper
    index(CacheEntryRole::kIndexBlock, nullptr);
  for (int i = 0; i < 8; i++) {
    c.insert_main("m" + std::to_string(i), 100);
  }
  c.insert("p0", 100);
  c.insert("p1", 100);
  ASSERT_EQ(1000u, c.usage());
  ASSERT_EQ(200u, c.probation());
  c.insert("index", 100, rocksdb::Cache::Priority::LOW, &index);
  EXPECT_EQ(100u, c.probation());
  EXPECT_FALSE(c.hit("p0")) << "the oldest block, on probation, made room";
  EXPECT_TRUE(c.hit("m0")) << "the main pool's oldest is kept";
}

// A block larger than probation's share could never prove itself there: it
// would be trimmed on the insert that brought it in. It goes to the main pool.
TEST(Binned2QCache, block_larger_than_the_share_is_admitted_at_once) {
  Shard c(1000, 0.5);  // probation share 500
  c.insert("big", 600);
  EXPECT_EQ(0u, c.probation());
  EXPECT_EQ(600u, c.usage());
  EXPECT_TRUE(c.hit("big"));
}

// A cache starts with probation off and turns it on at the first rotation of
// its age bins: a cache nobody rotates behaves as binned_lru.
TEST(Binned2QCache, off_until_the_bins_rotate) {
  ASSERT_LT(0.0, g_ceph_context->_conf.get_val<double>(
                   "rocksdb_cache_probation_ratio"));
  rocksdb_cache::Binned2QCache cache(g_ceph_context, "t", 1000, 0, false, 0.0);
  auto* sh = static_cast<Binned2QCacheShard*>(cache.GetShard(0));
  rocksdb::Status st = sh->Insert("a", Shard::hash("a"), nullptr, nullptr, 100,
                                  nullptr, rocksdb::Cache::Priority::LOW);
  ASSERT_TRUE(st.ok());
  EXPECT_EQ(0u, sh->GetStats()[l_probation]) << "no rotation yet";
  cache.shift_bins();
  st = sh->Insert("b", Shard::hash("b"), nullptr, nullptr, 100, nullptr,
                  rocksdb::Cache::Priority::LOW);
  ASSERT_TRUE(st.ok());
  EXPECT_EQ(100u, sh->GetStats()[l_probation]);
}

// When the age bins stop rotating (the owner set the interval to 0) probation
// goes off: no block on it could be promoted any more. The blocks already on
// probation are kept, and the next rotation turns it on again.
TEST(Binned2QCache, off_again_when_the_bins_stop_rotating) {
  rocksdb_cache::Binned2QCache cache(g_ceph_context, "t", 1000, 0, false, 0.0);
  auto* sh = static_cast<Binned2QCacheShard*>(cache.GetShard(0));
  auto ins = [&](const std::string& k) {
    ASSERT_TRUE(sh->Insert(k, Shard::hash(k), nullptr, nullptr, 10, nullptr,
                           rocksdb::Cache::Priority::LOW).ok());
  };
  auto t0 = ceph::mono_clock::now();
  auto sec = [&](int n) { return t0 + std::chrono::seconds(n); };
  cache.shift_bins_at(sec(0));
  cache.shift_bins_at(sec(1));  // one second per bin
  ins("a");
  EXPECT_EQ(10u, sh->GetStats()[l_probation]);
  cache.check_rotation(sec(5));  // late, but not by several periods
  ins("b");
  EXPECT_EQ(20u, sh->GetStats()[l_probation]);
  cache.check_rotation(sec(20));  // stopped
  EXPECT_EQ(0u, sh->GetStats()[l_probation]);
  EXPECT_EQ(20u, sh->GetUsage()) << "nothing is thrown away";
  ins("c");
  EXPECT_EQ(0u, sh->GetStats()[l_probation]) << "admitted at once";
  cache.shift_bins_at(sec(30));  // rotating again
  ins("d");
  EXPECT_EQ(10u, sh->GetStats()[l_probation]);
}

// Lowering the share at run time (or turning probation off) must not throw
// away the blocks on probation: they join the main pool as its oldest.
TEST(Binned2QCache, lowering_the_ratio_keeps_probation_blocks) {
  Shard c(1000, 0.5);
  for (int i = 1; i <= 4; i++) {
    c.insert("p" + std::to_string(i), 100);
  }
  ASSERT_EQ(400u, c.probation());
  c.s->SetProbationRatio(0.1);  // share 100
  EXPECT_EQ(400u, c.usage());
  EXPECT_LE(c.probation(), 100u);
  for (int i = 1; i <= 4; i++) {
    EXPECT_TRUE(c.hit("p" + std::to_string(i))) << "p" << i;
  }
  c.s->SetProbationRatio(0);
  EXPECT_EQ(0u, c.probation());
  EXPECT_EQ(400u, c.usage());
}

// A block on probation that is held while the cache shrinks under its size
// cannot go back on probation: it would be trimmed by the release that
// brought it back. It joins the main pool instead.
TEST(Binned2QCache, held_block_returns_to_the_main_pool_when_too_big) {
  Shard c(1000, 0.5);  // probation share 500
  c.insert("b", 400);
  ASSERT_EQ(400u, c.probation());
  rocksdb::Cache::Handle* h = c.s->Lookup("b", Shard::hash("b"));
  ASSERT_TRUE(h);
  c.s->SetCapacity(700);  // the block still fits the cache (400 of 700),
                          // not probation's share (350)
  c.s->Release(h);
  EXPECT_TRUE(c.hit("b")) << "still cached";
  EXPECT_EQ(0u, c.probation());
  EXPECT_EQ(400u, c.usage());
}

// The below-half rule spares probation only when the new block will fit its
// share; otherwise the oldest probation block goes, not a main-pool one, and
// the insert does not evict twice.
TEST(Binned2QCache, no_double_eviction_when_the_new_block_overflows_the_share) {
  Shard c(1000, 0.1);  // share 100, half of it 50
  for (int i = 1; i <= 9; i++) {
    c.insert_main("m" + std::to_string(i), 100);
  }
  c.insert("p1", 40);   // probation 40: below half
  ASSERT_EQ(940u, c.usage());
  c.insert("p2", 90);   // 40 + 90 > 100: p1 goes, not m1
  EXPECT_TRUE(c.hit("m1"));
  EXPECT_FALSE(c.hit("p1"));
  EXPECT_TRUE(c.hit("p2"));
  EXPECT_EQ(990u, c.usage());
  EXPECT_EQ(90u, c.probation());
}

// A capacity cut evicts the oldest blocks, probation's first: the rule that
// spares a nearly empty probation applies to inserts, not to shrinking.
TEST(Binned2QCache, capacity_cut_takes_probation_first) {
  Shard c(1000, 0.2);  // share 200, half 100
  for (int i = 1; i <= 9; i++) {
    c.insert_main("m" + std::to_string(i), 100);
  }
  c.insert("p1", 40);  // below half the share
  ASSERT_EQ(940u, c.usage());
  c.s->SetCapacity(900);
  EXPECT_FALSE(c.hit("p1")) << "the once-used block went";
  EXPECT_TRUE(c.hit("m1")) << "the proven one stayed";
  EXPECT_EQ(900u, c.usage());
}

// The below-half rule spares probation for a block that will go there; a
// high-priority or oversized block goes to the main pool, so making room for
// it must take probation's oldest, not a proven block.
TEST(Binned2QCache, no_main_pool_eviction_for_a_block_that_skips_probation) {
  Shard c(1000, 0.2);  // share 200, half 100
  for (int i = 1; i <= 9; i++) {
    c.insert_main("m" + std::to_string(i), 100);
  }
  c.insert("p1", 40);  // below half the share
  ASSERT_EQ(940u, c.usage());
  c.insert("filter", 100, rocksdb::Cache::Priority::HIGH);  // 1040 > 1000
  EXPECT_FALSE(c.hit("p1")) << "probation's oldest went";
  EXPECT_TRUE(c.hit("m1")) << "the proven block stayed";
  EXPECT_TRUE(c.hit("filter"));
  EXPECT_EQ(1000u, c.usage());
}

// Random inserts, uses, pins, erases, bin rotations and resizes: after every
// step the bytes in the list must be exactly the binned, the high priority
// and the probation bytes, and probation must fit its share.
TEST(Binned2QCache, random_ops_keep_the_accounting) {
  for (unsigned seed = 1; seed <= 20; seed++) {
    std::mt19937 rng(seed);
    auto rnd = [&](unsigned n) { return (unsigned)(rng() % n); };
    size_t capacity = 4000;
    double ratio = 0.1;
    Binned2QCacheShard s(g_ceph_context, capacity, false, 0.3);
    s.set_bin_count(100000);  // no bin is dropped during the test
    s.SetProbationRatio(ratio);
    std::vector<rocksdb::Cache::Handle*> pinned;
    auto key = [&]() { return "k" + std::to_string(rnd(300)); };
    auto check = [&](int step, int op) {
      auto st = s.GetStats();
      uint64_t listed = st[l_usage] - st[l_pinned];
      ASSERT_EQ(listed, s.sum_bins(0, 100000) + s.GetHighPriPoolUsage() +
                          st[l_probation])
        << "seed " << seed << " step " << step << " op " << op;
      ASSERT_LE(st[l_probation], (uint64_t)(capacity * ratio))
        << "seed " << seed << " step " << step << " op " << op;
      ASSERT_TRUE(st[l_usage] <= capacity || listed == 0)
        << "seed " << seed << " step " << step << " op " << op
        << " usage " << st[l_usage] << " capacity " << capacity;
    };
    for (int step = 0; step < 20000; step++) {
      int op = rnd(100);
      std::string k = key();
      if (op < 40) {
        rocksdb::Cache::Handle* h = nullptr;
        bool keep = rnd(8) == 0;
        rocksdb::Status st = s.Insert(
          k, Shard::hash(k), nullptr, nullptr, 1 + rnd(rnd(20) ? 60 : 600),
          keep ? &h : nullptr,
          rnd(10) ? rocksdb::Cache::Priority::LOW
                  : rocksdb::Cache::Priority::HIGH);
        ASSERT_TRUE(st.ok());
        if (h) {
          pinned.push_back(h);
        }
      } else if (op < 75) {
        rocksdb::Cache::Handle* h = s.Lookup(k, Shard::hash(k));
        if (h && rnd(6) == 0) {
          pinned.push_back(h);
        } else if (h) {
          s.Release(h);
        }
      } else if (op < 85) {
        if (!pinned.empty()) {
          unsigned i = rnd(pinned.size());
          s.Release(pinned[i], rnd(10) == 0);
          pinned[i] = pinned.back();
          pinned.pop_back();
        }
      } else if (op < 90) {
        s.Erase(k, Shard::hash(k));
      } else if (op < 96) {
        s.shift_bins();
      } else if (op < 98) {
        capacity = 500 + rnd(6000);
        s.SetCapacity(capacity);
      } else {
        static const double ratios[] = {0, 0.05, 0.1, 0.5, 1.0};
        ratio = ratios[rnd(5)];
        s.SetProbationRatio(ratio);
      }
      check(step, op);
    }
    for (auto h : pinned) {
      s.Release(h);
    }
    s.EraseUnRefEntries();
    auto st = s.GetStats();
    EXPECT_EQ(0u, st[l_usage]) << "seed " << seed;
    EXPECT_EQ(0u, st[l_probation]) << "seed " << seed;
    EXPECT_EQ(0u, s.GetHighPriPoolUsage()) << "seed " << seed;
    EXPECT_EQ(0u, s.sum_bins(0, 100000)) << "seed " << seed;
  }
}
