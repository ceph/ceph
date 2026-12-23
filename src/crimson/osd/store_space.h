// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "include/ceph_assert.h"
#include "osd/osd_types.h"

namespace crimson::osd {

/**
 * StoreSpace
 *
 * How full a store, or one shard of SeaStore, is, and how much more the
 * backfills that this OSD has accepted will write to it. With the latter an
 * OSD does not accept more of them than it has space for, see
 * PG::try_reserve_recovery_space().
 *
 * PGs of several cores can be in the same store, and a decision cannot wait,
 * so all cores use the same object.
 */
class StoreSpace {
  std::atomic<uint64_t> total = 0;
  std::atomic<uint64_t> used = 0;
  std::atomic<int64_t> reserved = 0;

public:
  void update(const store_statfs_t& st) {
    total.store(st.total, std::memory_order_relaxed);
    used.store(st.get_used_raw(), std::memory_order_relaxed);
  }

  /// Reserve this many bytes, unless more than max_ratio of the space is in
  /// use when they, and all that is reserved already, have arrived
  bool try_reserve(int64_t bytes, double max_ratio) {
    const auto all = static_cast<double>(total.load(std::memory_order_relaxed));
    const auto now = static_cast<double>(used.load(std::memory_order_relaxed));
    auto before = reserved.load(std::memory_order_relaxed);
    do {
      // all is 0 if the store has not been asked yet
      if (all > 0 &&
          (now + static_cast<double>(before + bytes)) / all > max_ratio) {
        return false;
      }
    } while (!reserved.compare_exchange_weak(
               before, before + bytes, std::memory_order_relaxed));
    return true;
  }

  /// Change what is reserved without a check
  void adjust(int64_t bytes) {
    reserved.fetch_add(bytes, std::memory_order_relaxed);
  }

  int64_t get_reserved() const {
    return reserved.load(std::memory_order_relaxed);
  }

  /// The part of the space that was in use at the last update(), without what
  /// is reserved. 0 if the store has not been asked yet.
  double get_used_ratio() const {
    const auto all = static_cast<double>(total.load(std::memory_order_relaxed));
    const auto now = static_cast<double>(used.load(std::memory_order_relaxed));
    return all > 0 ? now / all : 0;
  }
};

/// The StoreSpace of each part of the store that fills up on its own, see
/// FuturizedStore::stat_by_shard()
class StoreSpaces {
  std::vector<StoreSpace> spaces;

public:
  /// The first call decides how many there are: it comes before the PGs
  void update(const std::vector<store_statfs_t>& stats) {
    if (spaces.empty()) {
      spaces = std::vector<StoreSpace>(stats.size());
    }
    ceph_assert(spaces.size() == stats.size());
    for (std::size_t i = 0; i < stats.size(); ++i) {
      spaces[i].update(stats[i]);
    }
  }

  /// \param store_shard which shard of the store, of all cores
  StoreSpace& get(std::size_t store_shard) {
    return spaces.size() == 1 ? spaces.front() : spaces.at(store_shard);
  }
};

/**
 * BackfillReservation
 *
 * The space that a PG has reserved because another OSD backfills it: what it
 * will need in the end, less what it has. It gets smaller as the data
 * arrives.
 */
class BackfillReservation {
  StoreSpace* space = nullptr;
  int64_t expected = 0;
  int64_t present = 0;

  int64_t pending() const {
    return std::max<int64_t>(0, expected - present);
  }

public:
  BackfillReservation() = default;
  BackfillReservation(const BackfillReservation&) = delete;
  BackfillReservation& operator=(const BackfillReservation&) = delete;
  ~BackfillReservation() {
    release();
  }

  bool try_reserve(
    StoreSpace& in, int64_t expected_bytes, int64_t present_bytes,
    double max_ratio) {
    release();
    const auto bytes = std::max<int64_t>(0, expected_bytes - present_bytes);
    if (!in.try_reserve(bytes, max_ratio)) {
      return false;
    }
    space = &in;
    expected = expected_bytes;
    present = present_bytes;
    return true;
  }

  void release() {
    if (space) {
      space->adjust(-pending());
      space = nullptr;
    }
  }

  bool is_active() const {
    return space != nullptr;
  }

  /// The PG has this much more data now, or less if bytes is negative
  void add_present(int64_t bytes) {
    if (space) {
      const auto before = pending();
      present = std::max<int64_t>(0, present + bytes);
      space->adjust(pending() - before);
    }
  }
};

}
