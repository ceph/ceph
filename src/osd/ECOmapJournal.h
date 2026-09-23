// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

/*
 * ECOmapJournal
 *
 * An in-memory journal to maintain OMAP consistency for Erasure Coded pools.
 *
 * Background:
 * Unlike Replicated pools which use a "roll-forward" recovery model, EC pools rely on a
 * "roll-back" mechanism for interrupted updates. To support efficient rollback without
 * incurring expensive read-before-write operations to generate rollback info, EC OMAP
 * updates are initially recorded only in the PG Log. They are applied to the underlying
 * ObjectStore only after the transaction is fully committed on all shards.
 *
 * The Problem:
 * This deferred application creates a latency window where the authoritative state exists
 * in the PG Log but the ObjectStore contains stale data. Reads served during this window
 * would return incorrect results.
 *
 * The Solution:
 * An ECOmapJournal tracks these "log-only" updates in memory. When an OMAP read occurs,
 * the backend fetches the base state from the ObjectStore and supplements it with the
 * updates stored in this journal. This ensures clients always receive the most up-to-date
 * result, merging the persistent state with the in-flight log state.
 *
 * IDLE-STATE CONTRACT (see ECCommon.h):
 * Every container that grows with I/O must be released when that I/O completes, and must
 * be covered by assert_idle(). object_state_map is exempt: it is released by pg log trimming.
 */

#pragma once

#include <map>
#include <optional>
#include <utility>
#include <vector>

#include "include/buffer.h"
#include "os/ObjectStore.h"

#include "osd_types.h"

struct eversion_t;

class ECOmapJournalEntry {
 public:
  eversion_t version;
  bool clear_omap;
  std::optional<ceph::buffer::list> omap_header;
  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> omap_updates;

  ECOmapJournalEntry(
    eversion_t version, 
    bool clear_omap, 
    std::optional<ceph::buffer::list> omap_header,
    std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> omap_updates);
};

class ECOmapValue {
 public:
  eversion_t version;
  std::optional<ceph::buffer::list> value;

  ECOmapValue(
    const eversion_t version,
    const std::optional<ceph::buffer::list> &value)
    : version(version), value(value) {}

  void update_value(eversion_t new_version, std::optional<ceph::buffer::list> new_value);
};

class ECOmapRemovedRanges {
 public:
  eversion_t version;
  std::list<std::pair<std::string, std::optional<std::string>>> ranges;

  explicit ECOmapRemovedRanges(const eversion_t version) : version(version) {}
  ECOmapRemovedRanges(
    const eversion_t version, std::list<std::pair<std::string,
    std::optional<std::string>>> ranges)
    : version(version), ranges(std::move(ranges)) {}

  void add_range(const std::string& start, const std::optional<std::string>& end);
  void clear_omap();
};

class ECOmapHeader {
 public:
  eversion_t version = eversion_t();
  std::optional<ceph::buffer::list> header = std::nullopt;

  ECOmapHeader(const eversion_t version, std::optional<ceph::buffer::list> header)
    : version(version), header(std::move(header)) {}
  ECOmapHeader() = default;

  void update_header(eversion_t new_version, std::optional<ceph::buffer::list> new_header);
};

class ECOmapJournal {
 public:
  using UpdateMapType = std::map<std::string, ECOmapValue>;
  using RangeMapType = std::map<std::string, std::optional<std::string>>;
 private:
  // Unprocessed journal entries 
  std::map<hobject_t, std::list<ECOmapJournalEntry>> entries;

  // Processed journal entries
  std::map<hobject_t, std::map<std::string, ECOmapValue>> key_map;
  std::map<hobject_t, std::list<ECOmapRemovedRanges>> removed_ranges_map;
  std::map<hobject_t, ECOmapHeader> header_map;

  // Contains the set of versions and lost object booleans corresponding to
  // outstanding deletes for that ob
  std::map<hobject_t, std::map<version_t, bool>> object_state_map;

  const DoutPrefixProvider& dpp;

  void process_entries(const hobject_t &hoid);
  bool remove_processed_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry);
  bool remove_processed_entry_by_version(const hobject_t &hoid, const eversion_t version);
  UpdateMapType get_key_map(const hobject_t &hoid) const;
  RangeMapType get_removed_ranges(const hobject_t &hoid) const;

 public:
  explicit ECOmapJournal(const DoutPrefixProvider& dpp_) : dpp(dpp_) {}

  void add_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry);
  bool remove_entry(const hobject_t &hoid, const ECOmapJournalEntry &entry);
  bool remove_entry_by_version(const hobject_t &hoid, const eversion_t version);
  void clear(const hobject_t &hoid);
  void clear_all();
  void assert_idle() const;
  [[nodiscard]] std::size_t entries_size(const hobject_t &hoid) const;
  [[nodiscard]] std::list<ECOmapJournalEntry> snapshot_entries(const hobject_t &hoid) const;
  [[nodiscard]] bool has_unprocessed_entries(const hobject_t &hoid) const;
  [[nodiscard]] bool has_omap_updates(const hobject_t &hoid) const;
  std::tuple<UpdateMapType, RangeMapType> get_value_updates(const hobject_t &hoid);
  std::optional<ceph::buffer::list> get_updated_header(const hobject_t &hoid);
  void append_delete(const hobject_t &hoid, const version_t version, const bool lost_delete);
  void append_create(const hobject_t &hoid);
  void append_whiteout(const hobject_t &hoid);
  void trim_delete(const hobject_t &hoid, const version_t version);
  std::pair<gen_t, bool> get_generation(const hobject_t &hoid) const;
};

namespace ec_omap {

/// Whether key is in one of the ranges that the journal removed
bool should_be_removed(
  const ECOmapJournal::RangeMapType &removed_ranges,
  std::string_view key);

/// Erase from out the keys in the ranges that the journal removed
void remove_keys_in_ranges(
  const ECOmapJournal::RangeMapType &removed_ranges,
  std::map<std::string, ceph::buffer::list> *out);

/**
 * One iteration over the omap of an object, as the client must see it:
 * the keys in the store, with the updates of the journal that the store
 * does not have yet.
 *
 * Give each key and value of the store, in order, to on_store_entry(),
 * and call finish() once the store has no more keys. f is called for
 * each key and value of the result, in order, until it returns STOP.
 */
template <typename F>
class IterateMerger {
  ECOmapJournal::UpdateMapType update_map;
  ECOmapJournal::RangeMapType removed_ranges;
  // non-const: bufferlist::c_str() may rebuild the buffer
  ECOmapJournal::UpdateMapType::iterator journal_it;
  F f;
  bool stopped = false;

  ObjectStore::omap_iter_ret_t call(
    const std::string &key,
    ceph::buffer::list &value) {
    const auto r = f(key, std::string_view(value.c_str(), value.length()));
    if (r == ObjectStore::omap_iter_ret_t::STOP) {
      stopped = true;
    }
    return r;
  }

public:
  IterateMerger(
    std::tuple<ECOmapJournal::UpdateMapType,
               ECOmapJournal::RangeMapType> &&updates,
    const ObjectStore::omap_iter_seek_t &start_from,
    F f)
    : update_map(std::move(std::get<0>(updates))),
      removed_ranges(std::move(std::get<1>(updates))),
      f(std::move(f)) {
    // as the store does: UPPER_BOUND skips seek_position itself
    journal_it =
      start_from.seek_type == ObjectStore::omap_iter_seek_t::UPPER_BOUND ?
      update_map.upper_bound(start_from.seek_position) :
      update_map.lower_bound(start_from.seek_position);
  }

  // Updates in update_map take priority over removed_ranges
  ObjectStore::omap_iter_ret_t on_store_entry(
    std::string_view store_key,
    std::string_view store_value) {
    bool found_store_key_in_journal = false;
    while (journal_it != update_map.end() && journal_it->first <= store_key) {
      if (journal_it->first == store_key) {
        found_store_key_in_journal = true;
      }
      if (journal_it->second.value.has_value()) {
        if (call(journal_it->first, *journal_it->second.value) ==
            ObjectStore::omap_iter_ret_t::STOP) {
          return ObjectStore::omap_iter_ret_t::STOP;
        }
      }
      ++journal_it;
    }
    if (found_store_key_in_journal) {
      return ObjectStore::omap_iter_ret_t::NEXT;
    }
    if (should_be_removed(removed_ranges, store_key)) {
      return ObjectStore::omap_iter_ret_t::NEXT;
    }
    const auto r = f(store_key, store_value);
    if (r == ObjectStore::omap_iter_ret_t::STOP) {
      stopped = true;
    }
    return r;
  }

  /// The keys of the journal after the last key of the store.
  /// Returns STOP if f stopped the iteration.
  ObjectStore::omap_iter_ret_t finish() {
    while (!stopped && journal_it != update_map.end()) {
      if (journal_it->second.value.has_value()) {
        call(journal_it->first, *journal_it->second.value);
      }
      ++journal_it;
    }
    return stopped ? ObjectStore::omap_iter_ret_t::STOP
                   : ObjectStore::omap_iter_ret_t::NEXT;
  }
};

} // namespace ec_omap
