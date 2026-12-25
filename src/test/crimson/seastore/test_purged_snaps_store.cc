// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/**
 * \file
 * Crimson's purged_snaps scrub (the counterpart of Classic's
 * SnapMapper::Scrubber, see OSD::scrub_purged_snaps()), against a real
 * (ephemeral) SeaStore:
 *  - the purged_snaps rows of the OSD's meta collection (OSDMeta), and
 *  - the scan of a PG's snap-mapper for the purged snaps that still have
 *    clones: find_purged_strays() below is the body of
 *    crimson::osd::PG::find_purged_strays() (src/crimson/osd/pg.cc), with
 *    the PG's members passed as arguments. Keep the two in step.
 *
 * The store-independent helpers (osd/purged_snaps.h) are tested by
 * src/test/osd/test_purged_snaps.cc.
 */

#include <algorithm>
#include <functional>
#include <iterator>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include <fmt/format.h>

#include "test/crimson/gtest_seastar.h"
#include "test/crimson/seastore/transaction_manager_test_state.h"

#include "common/hobject.h"
#include "crimson/common/coroutine.h"
#include "crimson/common/log.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/seastore/seastore.h"
#include "crimson/osd/osd_meta.h"
#include "os/Transaction.h"
#include "osd/purged_snaps.h"

SET_SUBSYS(osd);

namespace purged_snaps = ceph::osd::purged_snaps;
using purged_snaps::interval_t;
using CTransaction = ceph::os::Transaction;

namespace {

constexpr int64_t POOL = 3;

interval_t iv(int64_t pool, uint64_t begin, uint64_t end)
{
  return {pool, snapid_t{begin}, snapid_t{end}};
}

/// an object of the pool whose (low) hash bits are 'hash'
hobject_t make_hoid(std::string name, uint32_t hash, int64_t pool = POOL)
{
  return hobject_t(object_t(name), "", CEPH_NOSNAP, hash, pool, "");
}

/// the key of the snap-mapper's mapping of the clone 'hoid' of 'snap'
std::string mapping_key(snapid_t snap, const hobject_t& hoid)
{
  return purged_snaps::make_mapping_prefix(hoid.pool, snap) + hoid.to_str();
}

/// the object prefixes of a PG that holds the objects whose hash has the
/// low 'bits' bits equal to 'mask' (see SnapMapper::get_object_prefixes())
std::vector<std::string> prefixes_of(uint32_t bits, uint32_t mask)
{
  const auto s = hobject_t::get_prefixes(bits, mask, POOL);
  return {s.begin(), s.end()};
}


/// the number of snap-mapper keys read by one store transaction
constexpr std::size_t keys_per_chunk_default = 1024;

/**
 * find the purged snaps that still have clones mapped to them, in the
 * snap-mapper object of a PG (the PG's members are the arguments)
 *
 * \param prefixes     the PG's object prefixes, as of
 *                     SnapMapper::get_object_prefixes()
 * \param should_stop  checked between chunks: if true, stop and return
 *                     what was found so far
 */
seastar::future<std::vector<snapid_t>> find_purged_strays(
  std::string name,
  crimson::os::BackendStore store,
  crimson::os::FuturizedStore::Shard::CollectionRef coll,
  ghobject_t snapmapper,
  int64_t pool,
  const purged_snaps::index_t& purged,
  const std::vector<std::string>& prefixes,
  std::function<bool()> should_stop,
  std::size_t keys_per_chunk)
{
  using omap_iter_ret_t = ObjectStore::omap_iter_ret_t;
  LOG_PREFIX(find_purged_strays);

  std::vector<snapid_t> strays;
  if (purged.pool_view(pool).empty()) {
    DEBUG("{}: no purged snaps in pool {}", name, pool);
    co_return strays;
  }

  // The mapping keys are sorted by snap, and each snap is looked up once.
  // The keys are read in chunks, to keep each of the store's read
  // transactions short.
  // The snap-mapper object may hold keys of clones that are not in the PG:
  // a PG split leaves the keys of the clones that moved to the child in the
  // parent's object. Snap trimming never sees such keys, so they must not
  // be reported. Hence, a snap is a stray only if one of its keys is under
  // one of the PG's prefixes.
  struct snap_state_t {
    std::optional<snapid_t> snap;  ///< the snap of the last key seen
    bool purged{false};            ///< is that snap a purged one?
    bool recorded{false};          ///< was it already added to 'strays'?
  };
  snap_state_t prev;
  std::string last_key{purged_snaps::mapping_prefix};
  std::size_t total_keys = 0;
  for (bool more = true; more && !should_stop();) {
    // the state at the start of the chunk, for restarting it on a conflict
    const auto strays_at_start = strays.size();
    const auto prev_at_start = prev;
    std::string chunk_last_key = last_key;
    std::size_t keys = 0;
    // the callbacks may run on the store's core or thread: they only
    // collect the malformed keys, which are logged once the chunk is done
    std::size_t malformed = 0;
    std::string first_malformed;

    auto check = [&](std::string_view key, std::string_view) {
      if (!key.starts_with(purged_snaps::mapping_prefix)) {
        more = false;
        return omap_iter_ret_t::STOP;
      }
      chunk_last_key = key;
      if (const auto mapping = purged_snaps::parse_mapping_key(key); !mapping) {
        if (malformed++ == 0) {
          first_malformed = key;
        }
      } else {
        if (mapping->snap != prev.snap) {
          prev = snap_state_t{
            mapping->snap,
            purged.find(mapping->pool, mapping->snap).has_value()};
        }
        if (prev.purged && !prev.recorded) {
          const auto object = purged_snaps::mapping_key_object(key);
          if (std::ranges::any_of(prefixes, [object](const auto& prefix) {
                return object.starts_with(prefix);
              })) {
            strays.push_back(mapping->snap);
            prev.recorded = true;
          }
        }
      }
      return ++keys < keys_per_chunk ? omap_iter_ret_t::NEXT
                                     : omap_iter_ret_t::STOP;
    };
    auto restart = [&] {
      strays.resize(strays_at_start);
      prev = prev_at_start;
      chunk_last_key = last_key;
      keys = 0;
      malformed = 0;
      first_malformed.clear();
      more = true;
      return omap_iter_ret_t::NEXT;
    };

    const auto ret = co_await crimson::os::with_store<
      &crimson::os::FuturizedStore::Shard::omap_iterate>(
        store,
        coll,
        snapmapper,
        ObjectStore::omap_iter_seek_t{
          last_key,
          ObjectStore::omap_iter_seek_t::UPPER_BOUND},
        std::move(check), 0, std::move(restart)
    ).handle_error(
      crimson::ct_error::enoent::handle([] {
        // no snap-mapper object (yet, or anymore)
        return omap_iter_ret_t::NEXT;
      }),
      crimson::ct_error::assert_all("snap-mapper omap_iterate error"));
    if (ret == omap_iter_ret_t::NEXT) {
      more = false;  // reached the end of the omap
    }
    if (malformed > 0) {
      WARN("{}: ignoring {} malformed mapping key(s), the first: '{}'",
           name, malformed, first_malformed);
    }
    total_keys += keys;
    last_key = std::move(chunk_last_key);
  }

  DEBUG("{}: {} mapping keys checked, {} purged snaps with clones: {}",
        name, total_keys, strays.size(), strays);
  co_return strays;
}
}  // namespace

struct purged_snaps_store_test_t :
  public seastar_test_suite_t,
  SeaStoreTestState {

  // the PG's collection, and its snap-mapper object
  spg_t pgid{pg_t{0, static_cast<uint64_t>(POOL)}};
  coll_t pg_coll{pgid};
  ghobject_t snapmapper = pgid.make_snapmapper_oid();
  CollectionRef pg_ref;

  std::optional<OSDMeta> meta;

  seastar::future<> set_up_fut() final {
    co_await tm_setup();
    // the OSD's metadata collection (as OSD::open_or_create_meta_coll())
    auto meta_ref = co_await sharded_seastore->create_new_collection(
      coll_t::meta());
    meta.emplace(meta_ref, seastore->get_backend_store(META_STORE_INDEX));
    {
      CTransaction t;
      meta->create(t);
      co_await sharded_seastore->do_transaction(meta_ref, std::move(t));
    }
    pg_ref = co_await sharded_seastore->create_new_collection(pg_coll);
    CTransaction t;
    t.create_collection(pg_coll, 0);
    co_await sharded_seastore->do_transaction(pg_ref, std::move(t));
  }

  seastar::future<> tear_down_fut() final {
    meta.reset();
    pg_ref.reset();
    return tm_teardown();
  }

  // --- the purged_snaps object

  /// merge 'added' into the rows on disk, as OSD::record_purged_snaps() does
  seastar::future<> record(std::vector<interval_t> added) {
    std::vector<interval_t> existing;
    added = purged_snaps::normalize(std::move(added));
    for (const auto& interval : added) {
      auto touching = co_await meta->load_purged_snaps_touching(interval);
      std::ranges::copy(touching, std::back_inserter(existing));
    }
    std::ranges::sort(existing);
    const auto [dups_begin, dups_end] = std::ranges::unique(existing);
    existing.erase(dups_begin, dups_end);

    CTransaction t;
    meta->update_purged_snaps(t, purged_snaps::merge_rows(existing, added));
    co_await sharded_seastore->do_transaction(
      meta->collection(), std::move(t));
  }

  // --- the PG's snap-mapper object

  void add_keys(const std::map<std::string, ceph::buffer::list>& keys) {
    CTransaction t;
    t.touch(pg_coll, snapmapper);
    t.omap_setkeys(pg_coll, snapmapper, keys);
    sharded_seastore->do_transaction(pg_ref, std::move(t)).get();
  }

  /// add mapping keys. 'clones': (snap, the clone's object)
  void map_clones(
    const std::vector<std::pair<snapid_t, hobject_t>>& clones) {
    std::map<std::string, ceph::buffer::list> keys;
    for (const auto& [snap, hoid] : clones) {
      ceph::buffer::list value;
      value.append("m");
      keys[mapping_key(snap, hoid)] = value;
    }
    add_keys(keys);
  }

  void add_raw_key(const std::string& key) {
    ceph::buffer::list value;
    value.append("x");
    add_keys({{key, value}});
  }

  /// the prefixes of a PG that holds all the objects of the pool
  static std::vector<std::string> all_prefixes() {
    return prefixes_of(0, 0);
  }

  /// the strays of the PG, for the purged snaps 'purged'
  std::vector<snapid_t> find(
    const purged_snaps::index_t& purged,
    std::vector<std::string> prefixes = all_prefixes(),
    std::size_t keys_per_chunk = keys_per_chunk_default,
    std::function<bool()> should_stop = [] { return false; }) {
    return find_purged_strays(
      "pg", seastore->get_backend_store(META_STORE_INDEX), pg_ref, snapmapper,
      POOL, purged, prefixes, std::move(should_stop), keys_per_chunk).get();
  }
};

// ---------------------------------------------------------------------
// the purged_snaps rows of the OSD's meta collection

TEST_P(purged_snaps_store_test_t, no_purged_snaps_object)
{
  run_async([this] {
    EXPECT_TRUE(meta->load_purged_snaps().get().empty());
    EXPECT_TRUE(
      meta->load_purged_snaps_touching(iv(POOL, 1, 5)).get().empty());
  });
}

TEST_P(purged_snaps_store_test_t, rows_roundtrip)
{
  run_async([this] {
    record({iv(POOL, 5, 10), iv(POOL, 20, 21), iv(12, 1, 3)}).get();
    // rows are in key order: the pool is formatted in decimal
    const auto rows = meta->load_purged_snaps().get();
    EXPECT_EQ(
      rows,
      (std::vector<interval_t>{iv(12, 1, 3), iv(POOL, 5, 10),
                               iv(POOL, 20, 21)}));
    const purged_snaps::index_t index{rows};
    EXPECT_TRUE(index.find(POOL, 7));
    EXPECT_FALSE(index.find(POOL, 10));
    EXPECT_TRUE(index.find(POOL, 20));
    EXPECT_FALSE(index.find(POOL, 21));
    EXPECT_TRUE(index.find(12, 2));
  });
}

// intervals of consecutive epochs join the rows that they touch
TEST_P(purged_snaps_store_test_t, rows_are_merged)
{
  run_async([this] {
    record({iv(POOL, 5, 10)}).get();
    record({iv(POOL, 20, 25)}).get();
    EXPECT_EQ(meta->load_purged_snaps().get().size(), 2u);

    // adjacent to the first
    record({iv(POOL, 10, 12)}).get();
    EXPECT_EQ(
      meta->load_purged_snaps().get(),
      (std::vector<interval_t>{iv(POOL, 5, 12), iv(POOL, 20, 25)}));

    // bridges both
    record({iv(POOL, 12, 20)}).get();
    EXPECT_EQ(
      meta->load_purged_snaps().get(),
      (std::vector<interval_t>{iv(POOL, 5, 25)}));

    // already covered: nothing changes
    record({iv(POOL, 6, 8)}).get();
    EXPECT_EQ(
      meta->load_purged_snaps().get(),
      (std::vector<interval_t>{iv(POOL, 5, 25)}));
  });
}

TEST_P(purged_snaps_store_test_t, rows_touching)
{
  run_async([this] {
    // pool 30 shares the key prefix "PSN__3" with pool 3
    record({iv(POOL, 5, 10), iv(POOL, 20, 21), iv(POOL, 40, 50),
            iv(30, 1, 100), iv(2, 1, 100)}).get();

    EXPECT_EQ(
      meta->load_purged_snaps_touching(iv(POOL, 10, 20)).get(),
      (std::vector<interval_t>{iv(POOL, 5, 10), iv(POOL, 20, 21)}));
    EXPECT_EQ(
      meta->load_purged_snaps_touching(iv(POOL, 11, 19)).get(),
      (std::vector<interval_t>{}));
    EXPECT_EQ(
      meta->load_purged_snaps_touching(iv(POOL, 1, 100)).get(),
      (std::vector<interval_t>{iv(POOL, 5, 10), iv(POOL, 20, 21),
                               iv(POOL, 40, 50)}));
    // the rows of other pools are never returned
    EXPECT_EQ(
      meta->load_purged_snaps_touching(iv(30, 50, 60)).get(),
      (std::vector<interval_t>{iv(30, 1, 100)}));
    // at the start of the snap id space
    EXPECT_EQ(
      meta->load_purged_snaps_touching(iv(POOL, 0, 1)).get(),
      (std::vector<interval_t>{}));
  });
}

// a row that cannot be decoded is ignored (and logged)
TEST_P(purged_snaps_store_test_t, malformed_rows_are_ignored)
{
  run_async([this] {
    record({iv(POOL, 5, 10)}).get();
    ceph::buffer::list garbage;
    garbage.append("not a row");
    CTransaction t;
    t.omap_setkeys(
      coll_t::meta(), OSDMeta::purged_snaps_oid(),
      std::map<std::string, ceph::buffer::list>{
        {"PSN__3_00000000000000ff", garbage}});
    sharded_seastore->do_transaction(meta->collection(), std::move(t)).get();

    EXPECT_EQ(
      meta->load_purged_snaps().get(),
      (std::vector<interval_t>{iv(POOL, 5, 10)}));
  });
}

// ---------------------------------------------------------------------
// find_purged_strays(): the purged snaps that still have clones

TEST_P(purged_snaps_store_test_t, strays_none_without_snapmapper_object)
{
  run_async([this] {
    EXPECT_TRUE(find(purged_snaps::index_t{{iv(POOL, 5, 10)}}).empty());
  });
}

TEST_P(purged_snaps_store_test_t, strays_none_without_purged_snaps)
{
  run_async([this] {
    map_clones({{7, make_hoid("a", 0x10)}});
    EXPECT_TRUE(find(purged_snaps::index_t{}).empty());
    // purged snaps of another pool
    EXPECT_TRUE(find(purged_snaps::index_t{{iv(99, 1, 100)}}).empty());
  });
}

// snaps 7 and 20 are purged, and still mapped
TEST_P(purged_snaps_store_test_t, strays_found)
{
  run_async([this] {
    map_clones({
      {4,  make_hoid("a", 0x10)},
      {7,  make_hoid("b", 0x20)},
      {20, make_hoid("c", 0x30)},
      {25, make_hoid("d", 0x40)}});
    const purged_snaps::index_t purged{{iv(POOL, 5, 10), iv(POOL, 20, 21)}};
    EXPECT_EQ(find(purged), (std::vector<snapid_t>{7, 20}));
  });
}

// an interval is [begin, end): 'begin' is purged, 'end' is not
TEST_P(purged_snaps_store_test_t, strays_boundaries)
{
  run_async([this] {
    map_clones({
      {4,  make_hoid("a", 0x10)},
      {5,  make_hoid("b", 0x20)},
      {9,  make_hoid("c", 0x30)},
      {10, make_hoid("d", 0x40)}});
    EXPECT_EQ(
      find(purged_snaps::index_t{{iv(POOL, 5, 10)}}),
      (std::vector<snapid_t>{5, 9}));
  });
}

// a snap is reported once, however many clones are mapped to it
TEST_P(purged_snaps_store_test_t, strays_unique)
{
  run_async([this] {
    map_clones({
      {7, make_hoid("a", 0x10)},
      {7, make_hoid("b", 0x20)},
      {7, make_hoid("c", 0x30)},
      {8, make_hoid("a", 0x10)},
      {8, make_hoid("b", 0x20)}});
    EXPECT_EQ(
      find(purged_snaps::index_t{{iv(POOL, 5, 10)}}),
      (std::vector<snapid_t>{7, 8}));
  });
}

// the clones of other pools are not matched against this pool's purged
// snaps, and the keys that follow the mapping keys end the scan
TEST_P(purged_snaps_store_test_t, strays_other_pools_and_keys)
{
  run_async([this] {
    map_clones({
      {7, make_hoid("a", 0x10, 4)},  // pool 4: its snap 7 is not purged
      {20, make_hoid("b", 0x20)}});
    add_raw_key("ZZZ_after_the_mappings");
    EXPECT_EQ(
      find(purged_snaps::index_t{{iv(POOL, 5, 25)}}),
      (std::vector<snapid_t>{20}));
  });
}

// A PG split leaves, in the parent's snap-mapper, the keys of the clones
// that moved to the child. Snap trimming never sees them: not strays.
TEST_P(purged_snaps_store_test_t, strays_ignore_keys_of_other_pgs)
{
  run_async([this] {
    // hash 0x10 and 0x11 differ in the lowest bit
    map_clones({
      {7, make_hoid("kept", 0x10)},
      {8, make_hoid("moved", 0x11)},
      {9, make_hoid("kept", 0x10)},
      {9, make_hoid("moved", 0x11)}});
    const purged_snaps::index_t purged{{iv(POOL, 5, 20)}};

    // after a split by 1 bit, the parent keeps the even hashes ...
    EXPECT_EQ(find(purged, prefixes_of(1, 0)), (std::vector<snapid_t>{7, 9}));
    // ... and the child gets the odd ones
    EXPECT_EQ(find(purged, prefixes_of(1, 1)), (std::vector<snapid_t>{8, 9}));
    // no prefixes: no object is the PG's
    EXPECT_TRUE(find(purged, {}).empty());
  });
}

// The keys are read in chunks. The result does not depend on the size of the
// chunks, including snaps whose keys span two chunks.
TEST_P(purged_snaps_store_test_t, strays_chunks)
{
  run_async([this] {
    std::vector<std::pair<snapid_t, hobject_t>> clones;
    std::vector<snapid_t> expected;
    for (uint64_t snap = 1; snap <= 40; ++snap) {
      for (uint32_t i = 0; i < 3; ++i) {
        clones.emplace_back(
          snap, make_hoid(fmt::format("obj_{}", i), 0x10 * (i + 1)));
      }
      // purged: 11 - 20, and 31 - 34
      if ((snap >= 11 && snap <= 20) || (snap >= 31 && snap <= 34)) {
        expected.emplace_back(snap);
      }
    }
    map_clones(clones);
    const purged_snaps::index_t purged{{iv(POOL, 11, 21), iv(POOL, 31, 35)}};

    for (const std::size_t chunk : {1, 2, 3, 7, 119, 120, 121, 1024}) {
      SCOPED_TRACE(chunk);
      EXPECT_EQ(find(purged, all_prefixes(), chunk), expected);
    }
  });
}

TEST_P(purged_snaps_store_test_t, strays_malformed_keys_are_ignored)
{
  run_async([this] {
    map_clones({{7, make_hoid("a", 0x10)}});
    // they sort among the mapping keys, but are not mapping keys
    add_raw_key("SNA_");
    add_raw_key("SNA_x");
    add_raw_key("SNA_3_7_short");
    add_raw_key("SNA_3_ZZZZZZZZZZZZZZZZ_obj");
    const purged_snaps::index_t purged{{iv(POOL, 5, 10)}};
    EXPECT_EQ(find(purged), (std::vector<snapid_t>{7}));
    // the same, in small chunks
    EXPECT_EQ(find(purged, all_prefixes(), 2), (std::vector<snapid_t>{7}));
  });
}

// the scan stops between the chunks when asked to (e.g. the OSD is stopping)
TEST_P(purged_snaps_store_test_t, strays_stop)
{
  run_async([this] {
    map_clones({
      {7, make_hoid("a", 0x10)},
      {8, make_hoid("a", 0x10)},
      {9, make_hoid("a", 0x10)}});
    const purged_snaps::index_t purged{{iv(POOL, 5, 10)}};

    EXPECT_TRUE(
      find(purged, all_prefixes(), 1024, [] { return true; }).empty());

    // stopped after the first chunk (of one key)
    int checks = 0;
    EXPECT_EQ(
      find(purged, all_prefixes(), 1, [&checks] { return checks++ >= 1; }),
      (std::vector<snapid_t>{7}));
  });
}

INSTANTIATE_TEST_SUITE_P(
  purged_snaps_store_test,
  purged_snaps_store_test_t,
  ::testing::Combine(
    ::testing::Values(
      "segmented",
      "circularbounded"
    ),
    ::testing::Values(integrity_check_t::NONFULL_CHECK)
  )
);
