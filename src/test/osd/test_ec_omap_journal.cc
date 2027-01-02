// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <iomanip>  // for std::setfill, std::setw
#include <fmt/format.h>
#include <gtest/gtest.h>
#include "test/unit.cc"

#include "osd/ECOmapJournal.h"
#include "osd/ECBackend.h"
#include "common/dout.h"

class MockDoutPrefixProvider : public DoutPrefixProvider {
public:
  std::ostream& gen_prefix(std::ostream& out) const override {
    return out << "test: ";
  }
  CephContext *get_cct() const override {
    return g_ceph_context;
  }
  unsigned get_subsys() const override {
    return ceph_subsys_osd;
  }
};

TEST(ecomapjournalentry, attributes_retained)
{
  eversion_t version(1, 1);
  bool clear_omap = true;
  ceph::buffer::list omap_val_bl, omap_header_bl, omap_map_bl, keys_to_remove_bl;
  const std::string omap_header = "this is the header";
  encode(omap_header, omap_header_bl);
  const std::string omap_key_1 = "omap_key_1_palomino";
  const std::string omap_key_2 = "omap_key_2_chestnut";
  const std::string omap_key_3 = "omap_key_3_bay";
  const std::string omap_value = "omap_value_1_horse";
  encode(omap_value, omap_val_bl);
  std::map<std::string, bufferlist> omap_map = {
    {omap_key_1.c_str(), omap_val_bl},
    {omap_key_2.c_str(), omap_val_bl},
    {omap_key_3.c_str(), omap_val_bl}
  };
  encode(omap_map, omap_map_bl);
  std::set<std::string> keys_to_remove = {omap_key_2};
  encode(keys_to_remove, keys_to_remove_bl);
  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> omap_updates = {
    {OmapUpdateType::Insert, omap_map_bl},
    {OmapUpdateType::Remove, keys_to_remove_bl}
  };

  ECOmapJournalEntry entry(version, clear_omap, omap_header_bl, omap_updates);

  // Attributes should be retained correctly
  ASSERT_TRUE(entry.version == version);
  ASSERT_TRUE(entry.clear_omap == clear_omap);
  ASSERT_TRUE(*entry.omap_header == omap_header_bl);
  ASSERT_TRUE(entry.omap_updates == omap_updates);
}

TEST(ecomapjournal, new_journal_starts_empty)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key", CEPH_NOSNAP, 1, 0, "test_namespace");

  // A new journal should start empty
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
}

TEST(ecomapjournal, add_entry)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key2", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);

  // The journal should contain the added entry
  ASSERT_EQ(1u, journal.entries_size(test_hoid));
  ASSERT_TRUE(journal.snapshot_entries(test_hoid).front().version == entry1.version);
}

TEST(ecomapjournal, remove_entry)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key3", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  ECOmapJournalEntry entry3(eversion_t(1, 3), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);
  journal.add_entry(test_hoid, entry2);
  journal.add_entry(test_hoid, entry3);
  bool res = journal.remove_entry(test_hoid, entry1);
  ASSERT_TRUE(res);

  // The journal should have 2 entries in it after removal
  ASSERT_EQ(2u, journal.entries_size(test_hoid));
  const auto snapped = journal.snapshot_entries(test_hoid);
  ASSERT_TRUE(snapped.front().version == entry2.version);
  ASSERT_TRUE(snapped.back().version == entry3.version);
}

TEST(ecomapjournal, remove_entry_by_version)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key4", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  ECOmapJournalEntry entry3(eversion_t(1, 3), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);
  journal.add_entry(test_hoid, entry2);
  journal.add_entry(test_hoid, entry3);
  bool res = journal.remove_entry_by_version(test_hoid, entry2.version);
  ASSERT_TRUE(res);

  // The journal should have 2 entries in it after removal
  ASSERT_EQ(2u, journal.entries_size(test_hoid));
  const auto snapped = journal.snapshot_entries(test_hoid);
  ASSERT_TRUE(snapped.front().version == entry1.version);
  ASSERT_TRUE(snapped.back().version == entry3.version);
}

TEST(ecomapjournal, clear_one_journal)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key5", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);
  journal.add_entry(test_hoid, entry2);
  journal.clear(test_hoid);

  // The journal should be empty after clearing
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
}

TEST(ecomapjournal, clear_all_journals)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid1("test_key6", CEPH_NOSNAP, 1, 0, "test_namespace");
  const hobject_t test_hoid2("test_key7", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  journal.add_entry(test_hoid1, entry1);
  journal.add_entry(test_hoid2, entry2);
  journal.clear_all();

  // Both journals should be empty after clearing all
  ASSERT_EQ(0u, journal.entries_size(test_hoid1));
  ASSERT_EQ(0u, journal.entries_size(test_hoid2));
}

TEST(ecomapjournal, remove_bad_entry)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key6", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);

  // Attempting to remove an entry not in the journal should fail
  bool res = journal.remove_entry(test_hoid, entry2);
  ASSERT_FALSE(res);

  // The journal should still have 1 entry in it after failed removal
  ASSERT_EQ(1u, journal.entries_size(test_hoid));
  ASSERT_TRUE(journal.snapshot_entries(test_hoid).front().version == entry1.version);
}

TEST(ecomapjournal, remove_bad_entry_by_version)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key7", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);

  // Attempting to remove an entry not in the journal should fail
  bool res = journal.remove_entry_by_version(test_hoid, entry2.version);
  ASSERT_FALSE(res);

  // The journal should still have 1 entry in it after failed removal
  ASSERT_EQ(1u, journal.entries_size(test_hoid));
  ASSERT_TRUE(journal.snapshot_entries(test_hoid).front().version == entry1.version);
}

TEST(ecomapjournal, get_value_updates_no_updates)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key7", CEPH_NOSNAP, 1, 0, "test_namespace");

  // The journal should return empty updates for an object with no entries
  auto [update_map, removed_ranges] = journal.get_value_updates(test_hoid);
  ASSERT_TRUE(update_map.empty());
  ASSERT_TRUE(removed_ranges.empty());
}

TEST(ecomapjournal, get_value_updates_multiple_updates)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key7", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  std::map<std::string, ceph::buffer::list> key_value;
  ceph::buffer::list val_bl;
  encode("my_value", val_bl);
  key_value["key_1"] = val_bl;
  ceph::buffer::list map_bl;
  encode(key_value, map_bl);

  std::string range_begin = "key_1";
  std::string range_end = "key_2";
  
  ceph::buffer::list range_bl;
  encode(range_begin, range_bl);
  encode(range_end, range_bl);
  
  ECOmapJournalEntry entry1(
    eversion_t(1, 1), false, std::nullopt,
    {std::pair(OmapUpdateType::RemoveRange, range_bl)}
  );
  ECOmapJournalEntry entry2(
    eversion_t(1, 2), true, std::nullopt, 
    {std::pair(OmapUpdateType::Insert, map_bl)}
  );
  journal.add_entry(test_hoid, entry1);
  journal.add_entry(test_hoid, entry2);

  // The journal should return the combined updates for the object
  auto [update_map, removed_ranges] = journal.get_value_updates(test_hoid);

  ASSERT_TRUE(!update_map.empty());
  ASSERT_TRUE(!removed_ranges.empty());

  // Removed ranges should contain the clear from entry2
  ASSERT_TRUE(removed_ranges.contains(""));
  ASSERT_TRUE(!removed_ranges[""].has_value());

  // Update map should contain key1 inserted in entry2
  auto it = update_map.find("key_1");
  ASSERT_TRUE(it != update_map.end());
  ASSERT_TRUE(it->second.value.has_value());
}

TEST(ecomapjournal, get_updated_header_no_entries)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key7", CEPH_NOSNAP, 1, 0, "test_namespace");

  // The journal should return no updated header for an object with no entries
  std::optional<ceph::buffer::list> header = journal.get_updated_header(test_hoid);
  ASSERT_TRUE(!header.has_value());
}

TEST(ecomapjournal, get_updated_header_single_entry)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key7", CEPH_NOSNAP, 1, 0, "test_namespace");
  const std::string omap_header_str = "this is the header";
  ceph::buffer::list omap_header_bl;
  encode(omap_header_str, omap_header_bl);

  ECOmapJournalEntry entry1(eversion_t(1, 1), false, omap_header_bl, {});
  journal.add_entry(test_hoid, entry1);

  // The journal should return the updated header for the object
  std::optional<ceph::buffer::list> header = journal.get_updated_header(test_hoid);
  ASSERT_TRUE(header.has_value());
  ASSERT_TRUE(*header == omap_header_bl);
}

TEST(ecomapjournal, get_updated_header_multiple_entries)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_key7", CEPH_NOSNAP, 1, 0, "test_namespace");
  const std::string omap_header_str_1 = "this is the header";
  const std::string omap_header_str_2 = "this is the new header";
  ceph::buffer::list omap_header_bl_1, omap_header_bl_2;
  encode(omap_header_str_1, omap_header_bl_1);
  encode(omap_header_str_2, omap_header_bl_2);

  ECOmapJournalEntry entry1(eversion_t(1, 1), false, omap_header_bl_1, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, omap_header_bl_2, {});
  journal.add_entry(test_hoid, entry1);
  journal.add_entry(test_hoid, entry2);

  // The journal should return the second updated header for the object
  std::optional<ceph::buffer::list> header = journal.get_updated_header(test_hoid);
  ASSERT_TRUE(header.has_value());
  ASSERT_TRUE(*header == omap_header_bl_2);
}

std::string make_key(int i) {
  std::stringstream ss;
  ss << "key_" << std::setw(3) << std::setfill('0') << i;
  return ss.str();
}

// Encodes a map of keys for OmapUpdateType::Insert
ceph::buffer::list encode_map(const std::map<std::string, ceph::buffer::list>& keys) {
  ceph::buffer::list bl;
  encode(keys, bl);
  return bl;
}

// Encodes start/end strings for OmapUpdateType::RemoveRange
ceph::buffer::list encode_range(const std::string& start, const std::string& end) {
  ceph::buffer::list bl;
  encode(start, bl);
  encode(end, bl);
  return bl;
}

// Create an insert entry
ECOmapJournalEntry create_insert_entry(const eversion_t v, const int start_key, const int end_key) {
  std::map<std::string, ceph::buffer::list> key_map;
  for (int i = start_key; i <= end_key; ++i) {
    ceph::buffer::list val_bl;
    val_bl.append("val");
    key_map[make_key(i)] = val_bl;
  }

  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> updates;
  updates.push_back({OmapUpdateType::Insert, encode_map(key_map)});

  return ECOmapJournalEntry(v, false, std::nullopt, updates);
}

TEST(ecomapjournal, RemoveOneRange) {
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("obj_rm_range", CEPH_NOSNAP, 1, 0, "nspace");

  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 1), 1, 100));

  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> rm_updates;
  rm_updates.push_back({
    OmapUpdateType::RemoveRange,
    encode_range(make_key(20), make_key(41))
  });
  journal.add_entry(hoid, ECOmapJournalEntry(eversion_t(1, 2), false, std::nullopt, rm_updates));

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_EQ(1u, ranges.size());
  auto it = ranges.begin();
  EXPECT_EQ(make_key(20), it->first);
  ASSERT_TRUE(it->second.has_value());
  EXPECT_EQ(make_key(41), *it->second);
}

TEST(ecomapjournal, RemoveTwoRanges) {
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("obj_rm_two_ranges", CEPH_NOSNAP, 1, 0, "nspace");

  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 1), 1, 100));

  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> rm_updates;
  rm_updates.push_back({OmapUpdateType::RemoveRange, encode_range(make_key(20), make_key(41))});
  rm_updates.push_back({OmapUpdateType::RemoveRange, encode_range(make_key(60), make_key(81))});
  journal.add_entry(hoid, ECOmapJournalEntry(eversion_t(1, 2), false, std::nullopt, rm_updates));

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_EQ(2u, ranges.size());
  auto it = ranges.begin();
  EXPECT_EQ(make_key(20), it->first);
  EXPECT_EQ(make_key(41), *it->second);
  ++it;
  EXPECT_EQ(make_key(60), it->first);
  EXPECT_EQ(make_key(81), *it->second);
}

TEST(ecomapjournal, OverlappingRanges) {
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("obj_overlap", CEPH_NOSNAP, 1, 0, "nspace");

  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 1), 1, 100));

  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> rm_updates;
  rm_updates.push_back({OmapUpdateType::RemoveRange, encode_range(make_key(10), make_key(21))});
  rm_updates.push_back({OmapUpdateType::RemoveRange, encode_range(make_key(15), make_key(31))});
  journal.add_entry(hoid, ECOmapJournalEntry(eversion_t(1, 2), false, std::nullopt, rm_updates));

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_EQ(1u, ranges.size());
  EXPECT_EQ(make_key(10), ranges.begin()->first);
  EXPECT_EQ(make_key(31), *ranges.begin()->second);
}

TEST(ecomapjournal, RemoveWithNullStart) {
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("obj_null_start", CEPH_NOSNAP, 1, 0, "nspace");

  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 1), 1, 100));

  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> rm_updates;
  rm_updates.push_back({OmapUpdateType::RemoveRange, encode_range("", make_key(21))});
  journal.add_entry(hoid, ECOmapJournalEntry(eversion_t(1, 2), false, std::nullopt, rm_updates));

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_EQ(1u, ranges.size());
  EXPECT_EQ("", ranges.begin()->first);
  EXPECT_EQ(make_key(21), *ranges.begin()->second);
}

TEST(ecomapjournal, RemoveRangeThenInsert) {
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("obj_rm_ins", CEPH_NOSNAP, 1, 0, "nspace");

  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 1), 1, 100));

  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> ops;
  ops.push_back({OmapUpdateType::RemoveRange, encode_range(make_key(30), make_key(61))});
  journal.add_entry(hoid, ECOmapJournalEntry(eversion_t(1, 2), false, std::nullopt, ops));

  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 3), 45, 45));

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_EQ(1u, ranges.size());
  EXPECT_EQ(make_key(30), ranges.begin()->first);
  EXPECT_EQ(make_key(61), *ranges.begin()->second);
  ASSERT_TRUE(updates.count(make_key(45)));
  EXPECT_TRUE(updates.at(make_key(45)).value.has_value());
}

TEST(ecomapjournal, RemoveInsertRemove) {
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("obj_rm_ins_rm", CEPH_NOSNAP, 1, 0, "nspace");

  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 1), 1, 100));

  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> ops1;
  ops1.push_back({OmapUpdateType::RemoveRange, encode_range(make_key(30), make_key(61))});
  journal.add_entry(hoid, ECOmapJournalEntry(eversion_t(1, 2), false, std::nullopt, ops1));

  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 3), 45, 45));

  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> ops2;
  ops2.push_back({OmapUpdateType::RemoveRange, encode_range(make_key(30), make_key(61))});
  journal.add_entry(hoid, ECOmapJournalEntry(eversion_t(1, 4), false, std::nullopt, ops2));

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_EQ(1u, ranges.size());
  EXPECT_EQ(make_key(30), ranges.begin()->first);
  EXPECT_EQ(make_key(61), *ranges.begin()->second);
  ASSERT_TRUE(updates.count(make_key(45)));
  EXPECT_FALSE(updates.at(make_key(45)).value.has_value());
}

TEST(ecomapjournal, AdjacentRanges) {
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("obj_adjacent", CEPH_NOSNAP, 1, 0, "nspace");

  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 1), 1, 100));

  std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> rm_updates;
  rm_updates.push_back({OmapUpdateType::RemoveRange, encode_range(make_key(10), make_key(20))});
  rm_updates.push_back({OmapUpdateType::RemoveRange, encode_range(make_key(20), make_key(30))});
  journal.add_entry(hoid, ECOmapJournalEntry(eversion_t(1, 2), false, std::nullopt, rm_updates));

  auto [updates, ranges] = journal.get_value_updates(hoid);
  EXPECT_EQ(make_key(10), ranges.begin()->first);
  EXPECT_EQ(make_key(30), *ranges.begin()->second);
}

TEST(ecomapjournal, ClearOmap) {
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("obj_clear", CEPH_NOSNAP, 1, 0, "nspace");

  ceph::buffer::list header_bl;
  header_bl.append("header_v1");
  auto entry_ins = create_insert_entry(eversion_t(1, 1), 1, 100);
  entry_ins.omap_header = header_bl;
  journal.add_entry(hoid, entry_ins);

  ECOmapJournalEntry entry_clear(eversion_t(1, 2), true, std::nullopt, {});
  journal.add_entry(hoid, entry_clear);

  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 3), 50, 50));

  auto [updates, ranges] = journal.get_value_updates(hoid);
  auto header = journal.get_updated_header(hoid);
  ASSERT_TRUE(updates.contains(make_key(50)));
  EXPECT_TRUE(updates.at(make_key(50)).value.has_value());
  ASSERT_TRUE(header.has_value());
  EXPECT_EQ(0u, header->length());
  ASSERT_EQ(1u, ranges.size());
  EXPECT_TRUE(ranges.contains(""));
  EXPECT_TRUE(ranges.at("") == std::nullopt);
}

TEST(ecomapjournal, ClearOmapTombstonesCachedKeys) {
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("obj_clear_cached", CEPH_NOSNAP, 1, 0, "nspace");

  // Process an insert first so the keys land in the cached key_map.
  journal.add_entry(hoid, create_insert_entry(eversion_t(1, 1), 1, 3));
  {
    auto [updates, ranges] = journal.get_value_updates(hoid);
    ASSERT_TRUE(updates.at(make_key(1)).value.has_value());
    ASSERT_TRUE(updates.at(make_key(2)).value.has_value());
    ASSERT_TRUE(updates.at(make_key(3)).value.has_value());
  }

  // A later clear_omap must mark the already-cached keys as tombstones.
  journal.add_entry(hoid, ECOmapJournalEntry(eversion_t(1, 2), true, std::nullopt, {}));

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_TRUE(updates.contains(make_key(1)));
  ASSERT_TRUE(updates.contains(make_key(2)));
  ASSERT_TRUE(updates.contains(make_key(3)));
  EXPECT_FALSE(updates.at(make_key(1)).value.has_value());
  EXPECT_FALSE(updates.at(make_key(2)).value.has_value());
  EXPECT_FALSE(updates.at(make_key(3)).value.has_value());
}

TEST(ecomapjournal, append_delete_clears_maps)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_delete", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Add some journal entries
  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);
  journal.add_entry(test_hoid, entry2);
  
  ASSERT_EQ(2u, journal.entries_size(test_hoid));
  
  // Delete the object
  journal.append_delete(test_hoid, 5, false);
  
  // All entries should be cleared
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
}

TEST(ecomapjournal, append_delete_adds_to_object_state_map)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_delete2", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Delete the object at version 5
  journal.append_delete(test_hoid, 5, false);
  
  // Generation should be the delete version
  auto [gen, lost] = journal.get_generation(test_hoid);
  ASSERT_EQ(5u, gen);
  ASSERT_FALSE(lost);
}

TEST(ecomapjournal, append_delete_multiple_versions)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_delete3", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Delete the object at multiple versions
  journal.append_delete(test_hoid, 5, false);
  journal.append_delete(test_hoid, 8, false);
  journal.append_delete(test_hoid, 3, false);
  
  // Generation should be the lowest delete version
  auto [gen, lost] = journal.get_generation(test_hoid);
  ASSERT_EQ(3u, gen);
  ASSERT_FALSE(lost);
}

TEST(ecomapjournal, append_create_clears_entries)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_create", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Add some journal entries
  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);
  journal.add_entry(test_hoid, entry2);
  
  ASSERT_EQ(2u, journal.entries_size(test_hoid));
  
  // Create the object
  journal.append_create(test_hoid);
  
  // All entries should be cleared
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
}

TEST(ecomapjournal, trim_delete_removes_version)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_trim_delete", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Delete the object at multiple versions
  journal.append_delete(test_hoid, 5, false);
  journal.append_delete(test_hoid, 8, false);
  journal.append_delete(test_hoid, 3, false);
  
  auto [gen1, lost1] = journal.get_generation(test_hoid);
  ASSERT_EQ(3u, gen1);
  ASSERT_FALSE(lost1);
  
  // Trim the lowest version
  journal.trim_delete(test_hoid, 3);
  
  // Generation should now be the next lowest version
  auto [gen2, lost2] = journal.get_generation(test_hoid);
  ASSERT_EQ(5u, gen2);
  ASSERT_FALSE(lost2);
}

TEST(ecomapjournal, trim_delete_last_version)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_trim_last", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Delete the object at one version
  journal.append_delete(test_hoid, 5, false);
  
  // Trim the only version
  journal.trim_delete(test_hoid, 5);
  
  // Generation should be NO_GEN
  auto [gen, lost] = journal.get_generation(test_hoid);
  ASSERT_EQ(UINT64_MAX, gen);
  ASSERT_FALSE(lost);
}

TEST(ecomapjournal, get_generation_no_deletes)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_no_delete", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Generation should be NO_GEN
  auto [gen, lost] = journal.get_generation(test_hoid);
  ASSERT_EQ(UINT64_MAX, gen);
  ASSERT_FALSE(lost);
}

TEST(ecomapjournal, append_delete_with_lost_flag)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_lost", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Delete with lost_delete = true
  journal.append_delete(test_hoid, 5, true);
  auto [gen1, lost1] = journal.get_generation(test_hoid);
  ASSERT_EQ(5u, gen1);
  ASSERT_TRUE(lost1);
  
  // Delete with lost_delete = false
  journal.append_delete(test_hoid, 8, false);
  auto [gen2, lost2] = journal.get_generation(test_hoid);
  ASSERT_EQ(5u, gen2);
  ASSERT_TRUE(lost2);
}

TEST(ecomapjournal, delete_then_create_workflow)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_delete_create", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Add entries
  journal.add_entry(test_hoid, create_insert_entry(eversion_t(1, 1), 1, 10));
  ASSERT_EQ(1u, journal.entries_size(test_hoid));
  
  // Delete object
  journal.append_delete(test_hoid, 5, false);
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
  
  // Add more entries after delete
  journal.add_entry(test_hoid, create_insert_entry(eversion_t(1, 6), 20, 30));
  ASSERT_EQ(1u, journal.entries_size(test_hoid));
  
  // Create object (simulating recreation)
  journal.append_create(test_hoid);
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
  
  // Object should still have the delete version tracked
  auto [gen, lost] = journal.get_generation(test_hoid);
  ASSERT_EQ(5u, gen);
  ASSERT_FALSE(lost);
}

TEST(ecomapjournal, multiple_objects_state_tracking)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid1("obj1", CEPH_NOSNAP, 1, 0, "ns");
  const hobject_t hoid2("obj2", CEPH_NOSNAP, 1, 0, "ns");
  const hobject_t hoid3("obj3", CEPH_NOSNAP, 1, 0, "ns");
  
  // Delete different objects at different versions
  journal.append_delete(hoid1, 10, false);
  journal.append_delete(hoid2, 5, false);
  journal.append_delete(hoid3, 15, false);
  
  auto [gen1, lost1] = journal.get_generation(hoid1);
  ASSERT_EQ(10u, gen1);
  ASSERT_FALSE(lost1);
  auto [gen2, lost2] = journal.get_generation(hoid2);
  ASSERT_EQ(5u, gen2);
  ASSERT_FALSE(lost2);
  auto [gen3, lost3] = journal.get_generation(hoid3);
  ASSERT_EQ(15u, gen3);
  ASSERT_FALSE(lost3);
  
  // Trim one object's delete
  journal.trim_delete(hoid2, 5);
  
  // Only hoid2 should have NO_GEN
  auto [gen1b, lost1b] = journal.get_generation(hoid1);
  ASSERT_EQ(10u, gen1b);
  ASSERT_FALSE(lost1b);
  auto [gen2b, lost2b] = journal.get_generation(hoid2);
  ASSERT_EQ(UINT64_MAX, gen2b);
  ASSERT_FALSE(lost2b);
  auto [gen3b, lost3b] = journal.get_generation(hoid3);
  ASSERT_EQ(15u, gen3b);
  ASSERT_FALSE(lost3b);
}

TEST(ecomapjournal, append_delete_clears_processed_entries)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_processed", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Add entries and process them
  journal.add_entry(test_hoid, create_insert_entry(eversion_t(1, 1), 1, 10));
  auto [updates, ranges] = journal.get_value_updates(test_hoid);
  
  // Verify entries were processed (entries_size should be 0 after processing)
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
  ASSERT_FALSE(updates.empty());
  
  // Delete the object - should clear processed entries too
  journal.append_delete(test_hoid, 5, false);
  
  // Get updates again - should be empty
  auto [updates2, ranges2] = journal.get_value_updates(test_hoid);
  ASSERT_TRUE(updates2.empty());
  ASSERT_TRUE(ranges2.empty());
}

TEST(ecomapjournal, generation_with_whiteout)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_whiteout", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Simulate whiteout by deleting
  journal.append_delete(test_hoid, 10, false);
  
  auto [gen1, lost1] = journal.get_generation(test_hoid);
  ASSERT_EQ(10u, gen1);
  ASSERT_FALSE(lost1);
  
  // Add another delete (could represent another whiteout)
  journal.append_delete(test_hoid, 12, false);
  
  // Generation should still be the lowest
  auto [gen2, lost2] = journal.get_generation(test_hoid);
  ASSERT_EQ(10u, gen2);
  ASSERT_FALSE(lost2);
}

TEST(ecomapjournal, append_whiteout_clears_entries)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_whiteout_entries", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Add some journal entries
  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);
  journal.add_entry(test_hoid, entry2);
  
  ASSERT_EQ(2u, journal.entries_size(test_hoid));
  
  // Whiteout the object
  journal.append_whiteout(test_hoid);
  
  // All entries should be cleared
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
}

TEST(ecomapjournal, append_whiteout_clears_processed_entries)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_whiteout_processed", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Add entries and process them
  journal.add_entry(test_hoid, create_insert_entry(eversion_t(1, 1), 1, 10));
  auto [updates, ranges] = journal.get_value_updates(test_hoid);
  
  // Verify entries were processed
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
  ASSERT_FALSE(updates.empty());
  
  // Whiteout the object - should clear processed entries too
  journal.append_whiteout(test_hoid);
  
  // Get updates again - should be empty
  auto [updates2, ranges2] = journal.get_value_updates(test_hoid);
  ASSERT_TRUE(updates2.empty());
  ASSERT_TRUE(ranges2.empty());
}

TEST(ecomapjournal, append_whiteout_clears_header)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_whiteout_header", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  const std::string omap_header_str = "test header";
  ceph::buffer::list omap_header_bl;
  encode(omap_header_str, omap_header_bl);
  
  ECOmapJournalEntry entry1(eversion_t(1, 1), false, omap_header_bl, {});
  journal.add_entry(test_hoid, entry1);
  
  // Verify header exists
  std::optional<ceph::buffer::list> header = journal.get_updated_header(test_hoid);
  ASSERT_TRUE(header.has_value());
  
  // Whiteout the object
  journal.append_whiteout(test_hoid);
  
  // Header should be cleared
  std::optional<ceph::buffer::list> header2 = journal.get_updated_header(test_hoid);
  ASSERT_FALSE(header2.has_value());
}

TEST(ecomapjournal, append_whiteout_on_nonexistent_object)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_whiteout_nonexist", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Whiteout on non-existent object should not crash
  journal.append_whiteout(test_hoid);
  
  // Should still be empty
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
}

TEST(ecomapjournal, append_whiteout_followed_by_new_entries)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_whiteout_new", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Add entries
  journal.add_entry(test_hoid, create_insert_entry(eversion_t(1, 1), 1, 10));
  ASSERT_EQ(1u, journal.entries_size(test_hoid));
  
  // Whiteout
  journal.append_whiteout(test_hoid);
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
  
  // Add new entries after whiteout
  journal.add_entry(test_hoid, create_insert_entry(eversion_t(1, 2), 20, 30));
  ASSERT_EQ(1u, journal.entries_size(test_hoid));
  
  // New entries should be present
  auto [updates, ranges] = journal.get_value_updates(test_hoid);
  ASSERT_FALSE(updates.empty());
  ASSERT_TRUE(updates.contains(make_key(20)));
}

TEST(ecomapjournal, append_whiteout_does_not_affect_generation)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_whiteout_gen", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Delete object to set generation
  journal.append_delete(test_hoid, 5, false);
  auto [gen1, lost1] = journal.get_generation(test_hoid);
  ASSERT_EQ(5u, gen1);
  
  // Add entries
  journal.add_entry(test_hoid, create_insert_entry(eversion_t(1, 6), 1, 10));
  
  // Whiteout should clear entries but not generation
  journal.append_whiteout(test_hoid);
  
  auto [gen2, lost2] = journal.get_generation(test_hoid);
  ASSERT_EQ(5u, gen2);
  ASSERT_FALSE(lost2);
}

TEST(ecomapjournal, whiteout_create_delete_workflow)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_whiteout_workflow", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Add entries
  journal.add_entry(test_hoid, create_insert_entry(eversion_t(1, 1), 1, 10));
  ASSERT_EQ(1u, journal.entries_size(test_hoid));
  
  // Whiteout
  journal.append_whiteout(test_hoid);
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
  
  // Create
  journal.append_create(test_hoid);
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
  
  // Add more entries
  journal.add_entry(test_hoid, create_insert_entry(eversion_t(1, 2), 20, 30));
  ASSERT_EQ(1u, journal.entries_size(test_hoid));
  
  // Delete
  journal.append_delete(test_hoid, 10, false);
  ASSERT_EQ(0u, journal.entries_size(test_hoid));
  
  auto [gen, lost] = journal.get_generation(test_hoid);
  ASSERT_EQ(10u, gen);
}

TEST(ecomapvalue, update_value_with_data)
{
  eversion_t v1(1, 1);
  ceph::buffer::list bl1;
  bl1.append("value1");
  
  ECOmapValue value(v1, bl1);
  ASSERT_EQ(v1, value.version);
  ASSERT_TRUE(value.value.has_value());
  
  eversion_t v2(1, 2);
  ceph::buffer::list bl2;
  bl2.append("value2");
  
  value.update_value(v2, bl2);
  ASSERT_EQ(v2, value.version);
  ASSERT_TRUE(value.value.has_value());
  ASSERT_EQ(bl2, *value.value);
}

TEST(ecomapvalue, update_value_to_nullopt)
{
  eversion_t v1(1, 1);
  ceph::buffer::list bl1;
  bl1.append("value1");
  
  ECOmapValue value(v1, bl1);
  ASSERT_TRUE(value.value.has_value());
  
  eversion_t v2(1, 2);
  value.update_value(v2, std::nullopt);
  
  ASSERT_EQ(v2, value.version);
  ASSERT_FALSE(value.value.has_value());
}

TEST(ecomapvalue, multiple_updates)
{
  eversion_t v1(1, 1);
  ECOmapValue value(v1, std::nullopt);
  
  for (int i = 2; i <= 5; ++i) {
    eversion_t v(1, i);
    ceph::buffer::list bl;
    bl.append(std::to_string(i));
    value.update_value(v, bl);
    ASSERT_EQ(v, value.version);
  }
  
  ASSERT_EQ(eversion_t(1, 5), value.version);
}

TEST(ecomapremovedranges, add_range_non_overlapping)
{
  ECOmapRemovedRanges ranges(eversion_t(1, 1));
  
  ranges.add_range("key_010", "key_020");
  ranges.add_range("key_030", "key_040");
  
  ASSERT_EQ(2u, ranges.ranges.size());
}

TEST(ecomapremovedranges, add_range_overlapping)
{
  ECOmapRemovedRanges ranges(eversion_t(1, 1));
  
  ranges.add_range("key_010", "key_030");
  ranges.add_range("key_020", "key_040");
  
  // Should merge into single range
  ASSERT_EQ(1u, ranges.ranges.size());
  EXPECT_EQ("key_010", ranges.ranges.front().first);
  EXPECT_EQ("key_040", *ranges.ranges.front().second);
}

TEST(ecomapremovedranges, add_range_adjacent)
{
  ECOmapRemovedRanges ranges(eversion_t(1, 1));
  
  ranges.add_range("key_010", "key_020");
  ranges.add_range("key_020", "key_030");
  
  // Should merge into single range
  ASSERT_EQ(1u, ranges.ranges.size());
  EXPECT_EQ("key_010", ranges.ranges.front().first);
  EXPECT_EQ("key_030", *ranges.ranges.front().second);
}

TEST(ecomapremovedranges, add_range_with_nullopt_end)
{
  ECOmapRemovedRanges ranges(eversion_t(1, 1));
  
  ranges.add_range("key_010", "key_020");
  ranges.add_range("key_015", std::nullopt);
  
  // Should merge and extend to end
  ASSERT_EQ(1u, ranges.ranges.size());
  EXPECT_EQ("key_010", ranges.ranges.front().first);
  EXPECT_FALSE(ranges.ranges.front().second.has_value());
}

TEST(ecomapremovedranges, clear_omap_test)
{
  ECOmapRemovedRanges ranges(eversion_t(1, 1));
  
  ranges.add_range("key_010", "key_020");
  ranges.add_range("key_030", "key_040");
  ASSERT_EQ(2u, ranges.ranges.size());
  
  ranges.clear_omap();
  
  // Should replace all ranges with single range from "" to nullopt
  ASSERT_EQ(1u, ranges.ranges.size());
  EXPECT_EQ("", ranges.ranges.front().first);
  EXPECT_FALSE(ranges.ranges.front().second.has_value());
}

TEST(ecomapheader, update_header_with_data)
{
  eversion_t v1(1, 1);
  ceph::buffer::list bl1;
  bl1.append("header1");
  
  ECOmapHeader header(v1, bl1);
  ASSERT_EQ(v1, header.version);
  ASSERT_TRUE(header.header.has_value());
  
  eversion_t v2(1, 2);
  ceph::buffer::list bl2;
  bl2.append("header2");
  
  header.update_header(v2, bl2);
  ASSERT_EQ(v2, header.version);
  ASSERT_TRUE(header.header.has_value());
  ASSERT_EQ(bl2, *header.header);
}

TEST(ecomapheader, update_header_to_nullopt)
{
  eversion_t v1(1, 1);
  ceph::buffer::list bl1;
  bl1.append("header1");
  
  ECOmapHeader header(v1, bl1);
  ASSERT_TRUE(header.header.has_value());
  
  eversion_t v2(1, 2);
  header.update_header(v2, std::nullopt);
  
  ASSERT_EQ(v2, header.version);
  ASSERT_FALSE(header.header.has_value());
}

TEST(ecomapheader, default_constructor)
{
  ECOmapHeader header;
  ASSERT_EQ(eversion_t(), header.version);
  ASSERT_FALSE(header.header.has_value());
}

TEST(ecomapjournal, remove_entry_on_empty_journal)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_empty", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  ECOmapJournalEntry entry(eversion_t(1, 1), false, std::nullopt, {});
  bool res = journal.remove_entry(test_hoid, entry);
  
  ASSERT_FALSE(res);
}

TEST(ecomapjournal, remove_entry_by_version_on_empty_journal)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_empty2", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  bool res = journal.remove_entry_by_version(test_hoid, eversion_t(1, 1));
  
  ASSERT_FALSE(res);
}

TEST(ecomapjournal, get_value_updates_after_clear)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_clear_updates", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  journal.add_entry(test_hoid, create_insert_entry(eversion_t(1, 1), 1, 10));
  journal.clear(test_hoid);
  
  auto [updates, ranges] = journal.get_value_updates(test_hoid);
  ASSERT_TRUE(updates.empty());
  ASSERT_TRUE(ranges.empty());
}

TEST(ecomapjournal, get_updated_header_after_clear)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_clear_header", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  ceph::buffer::list header_bl;
  header_bl.append("header");
  ECOmapJournalEntry entry(eversion_t(1, 1), false, header_bl, {});
  journal.add_entry(test_hoid, entry);
  
  journal.clear(test_hoid);
  
  std::optional<ceph::buffer::list> header = journal.get_updated_header(test_hoid);
  ASSERT_FALSE(header.has_value());
}

TEST(ecomapjournal, entries_with_empty_omap_updates)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_empty_updates", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  ECOmapJournalEntry entry(eversion_t(1, 1), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry);
  
  auto [updates, ranges] = journal.get_value_updates(test_hoid);
  ASSERT_TRUE(updates.empty());
  ASSERT_TRUE(ranges.empty());
}

TEST(ecomapjournal, trim_delete_nonexistent_version)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_trim_nonexist", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  journal.append_delete(test_hoid, 5, false);
  
  // Trim non-existent version should not crash
  journal.trim_delete(test_hoid, 10);
  
  auto [gen, lost] = journal.get_generation(test_hoid);
  ASSERT_EQ(5u, gen);
}

TEST(ecomapjournal, get_generation_after_clear_all)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_gen_clear_all", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  journal.append_delete(test_hoid, 5, false);
  journal.clear_all();
  
  auto [gen, lost] = journal.get_generation(test_hoid);
  ASSERT_EQ(UINT64_MAX, gen);
  ASSERT_FALSE(lost);
}

TEST(ecomapjournal, multiple_objects_interleaved_operations)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid1("obj1", CEPH_NOSNAP, 1, 0, "ns");
  const hobject_t hoid2("obj2", CEPH_NOSNAP, 1, 0, "ns");
  const hobject_t hoid3("obj3", CEPH_NOSNAP, 1, 0, "ns");
  
  // Interleave operations on multiple objects
  journal.add_entry(hoid1, create_insert_entry(eversion_t(1, 1), 1, 10));
  journal.add_entry(hoid2, create_insert_entry(eversion_t(1, 1), 20, 30));
  journal.append_delete(hoid3, 5, false);
  journal.add_entry(hoid1, create_insert_entry(eversion_t(1, 2), 11, 20));
  journal.append_whiteout(hoid2);
  
  // Verify each object's state
  ASSERT_EQ(2u, journal.entries_size(hoid1));
  ASSERT_EQ(0u, journal.entries_size(hoid2));
  ASSERT_EQ(0u, journal.entries_size(hoid3));
  
  auto [gen3, lost3] = journal.get_generation(hoid3);
  ASSERT_EQ(5u, gen3);
}

TEST(ecomapjournal, has_omap_updates_empty_journal)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_has_omap_1", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Empty journal should return false
  ASSERT_FALSE(journal.has_omap_updates(test_hoid));
}

TEST(ecomapjournal, has_omap_updates_with_unprocessed_entries)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_has_omap_2", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);
  
  // Journal with unprocessed entries should return true
  ASSERT_TRUE(journal.has_omap_updates(test_hoid));
}

TEST(ecomapjournal, has_omap_updates_with_processed_key_map)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_has_omap_3", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Create an entry with key-value updates
  std::map<std::string, ceph::buffer::list> key_value;
  ceph::buffer::list val_bl;
  encode("test_value", val_bl);
  key_value["test_key"] = val_bl;
  ceph::buffer::list map_bl;
  encode(key_value, map_bl);
  
  ECOmapJournalEntry entry1(
    eversion_t(1, 1), false, std::nullopt,
    {std::pair(OmapUpdateType::Insert, map_bl)}
  );
  journal.add_entry(test_hoid, entry1);
  
  // Process entries by calling get_value_updates
  auto [updates, ranges] = journal.get_value_updates(test_hoid);
  
  // Journal with processed key map should return true
  ASSERT_TRUE(journal.has_omap_updates(test_hoid));
  ASSERT_FALSE(updates.empty());
}

TEST(ecomapjournal, has_omap_updates_with_removed_ranges)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_has_omap_4", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Create an entry with range removal
  std::string range_begin = "key_a";
  std::string range_end = "key_z";
  ceph::buffer::list range_bl;
  encode(range_begin, range_bl);
  encode(range_end, range_bl);
  
  ECOmapJournalEntry entry1(
    eversion_t(1, 1), false, std::nullopt,
    {std::pair(OmapUpdateType::RemoveRange, range_bl)}
  );
  journal.add_entry(test_hoid, entry1);
  
  // Process entries by calling get_value_updates
  auto [updates, ranges] = journal.get_value_updates(test_hoid);
  
  // Journal with removed ranges should return true
  ASSERT_TRUE(journal.has_omap_updates(test_hoid));
  ASSERT_FALSE(ranges.empty());
}

TEST(ecomapjournal, has_omap_updates_with_header)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_has_omap_5", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  // Create an entry with header update
  ceph::buffer::list header_bl;
  encode("test_header", header_bl);
  
  ECOmapJournalEntry entry1(eversion_t(1, 1), false, header_bl, {});
  journal.add_entry(test_hoid, entry1);
  
  // Process entries by calling get_updated_header
  std::optional<ceph::buffer::list> header = journal.get_updated_header(test_hoid);
  
  // Journal with header update should return true
  ASSERT_TRUE(journal.has_omap_updates(test_hoid));
  ASSERT_TRUE(header.has_value());
}

TEST(ecomapjournal, has_omap_updates_after_clear)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_has_omap_6", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  journal.add_entry(test_hoid, entry1);
  
  // Should have updates before clear
  ASSERT_TRUE(journal.has_omap_updates(test_hoid));
  
  journal.clear(test_hoid);
  
  // Should not have updates after clear
  ASSERT_FALSE(journal.has_omap_updates(test_hoid));
}

TEST(ecomapjournal, has_omap_updates_different_objects)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid1("test_has_omap_7a", CEPH_NOSNAP, 1, 0, "test_namespace");
  const hobject_t test_hoid2("test_has_omap_7b", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  journal.add_entry(test_hoid1, entry1);
  
  // Object with entry should return true
  ASSERT_TRUE(journal.has_omap_updates(test_hoid1));
  
  // Different object without entry should return false
  ASSERT_FALSE(journal.has_omap_updates(test_hoid2));
}

TEST(ecomapjournal, has_omap_updates_after_remove_entry)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t test_hoid("test_has_omap_8", CEPH_NOSNAP, 1, 0, "test_namespace");
  
  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  
  journal.add_entry(test_hoid, entry1);
  journal.add_entry(test_hoid, entry2);
  
  ASSERT_TRUE(journal.has_omap_updates(test_hoid));
  
  // Remove one entry
  journal.remove_entry(test_hoid, entry1);
  
  // Should still have updates (entry2 remains)
  ASSERT_TRUE(journal.has_omap_updates(test_hoid));
  
  // Remove last entry
  journal.remove_entry(test_hoid, entry2);
  
  // Should not have updates after removing all entries
  ASSERT_FALSE(journal.has_omap_updates(test_hoid));
}

// A removed range spanning several adjacent keys erases all of them.
TEST(ecbackend_remove_keys_in_ranges, removes_contiguous_block)
{
  std::map<std::string, ceph::buffer::list> out;
  for (std::string_view k : {"k01", "k02", "k03", "k04", "k05", "k06"}) {
    out[std::string(k)].append(k);
  }
  std::map<std::string, std::optional<std::string>> removed = {
    {"k02", "k05"},  // -> erases k02, k03, k04
  };

  ec_omap::remove_keys_in_ranges(removed, &out);

  std::vector<std::string> remaining;
  for (const auto &[k, v] : out) {
    remaining.push_back(k);
  }
  EXPECT_EQ((std::vector<std::string>{"k01", "k05", "k06"}), remaining);

  // Surviving values must be untouched.
  ASSERT_TRUE(out.contains("k05"));
  ceph::buffer::list k05_bl;
  k05_bl.append("k05");
  EXPECT_TRUE(out["k05"].contents_equal(k05_bl));
}

TEST(ecomapjournal, replace_ordering_delete_before_add_preserves_header)
{
  // Simulate the corrected primary path for a copy-from / replace op:
  // delete_first() calls append_delete, then add_entry records the new header.
  // The header from the new incarnation must be returned by get_updated_header.
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("test_replace_order", CEPH_NOSNAP, 1, 0, "test_namespace");

  const std::string header_str = "replace header content";
  ceph::buffer::list header_bl;
  header_bl.append(header_str);

  // Step 1: append_delete (as delete_first() calls on the acting primary)
  journal.append_delete(hoid, 5, false);

  // Step 2: add_entry with the new omap header at the same version
  ECOmapJournalEntry entry(eversion_t(1, 5), false, header_bl, {});
  journal.add_entry(hoid, entry);

  // The header from the new incarnation must be returned
  std::optional<ceph::buffer::list> result = journal.get_updated_header(hoid);
  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(header_bl.length(), result->length());
}

TEST(ecomapjournal, replace_preserves_header_after_stale_prior_header)
{
  // Prior incarnation had a header at version 3. A replace at version 5
  // issues append_delete (wiping version 3), then add_entry for the new header.
  // Only the new 73-byte header must be visible.
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("test_replace_stale", CEPH_NOSNAP, 1, 0, "test_namespace");

  ceph::buffer::list old_header_bl;
  old_header_bl.append("old header");
  ECOmapJournalEntry old_entry(eversion_t(1, 3), false, old_header_bl, {});
  journal.add_entry(hoid, old_entry);

  // Replace: append_delete wipes the prior state, add_entry records the new header
  ceph::buffer::list new_header_bl;
  new_header_bl.append("new header 73 bytes long padded to fill the buffer here!!!!!!!!!!!!!!!!!!");
  ASSERT_EQ(73u, new_header_bl.length());

  journal.append_delete(hoid, 5, false);
  ECOmapJournalEntry new_entry(eversion_t(1, 5), false, new_header_bl, {});
  journal.add_entry(hoid, new_entry);

  std::optional<ceph::buffer::list> result = journal.get_updated_header(hoid);
  ASSERT_TRUE(result.has_value());
  ASSERT_EQ(73u, result->length());
  ASSERT_TRUE(result->contents_equal(new_header_bl));
}

TEST(ecomapjournal, remove_last_entry_cleans_up_unprocessed_node)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("empty_node_1", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry(eversion_t(1, 1), false, std::nullopt, {});
  journal.add_entry(hoid, entry);
  ASSERT_TRUE(journal.has_unprocessed_entries(hoid));

  journal.remove_entry(hoid, entry);

  // The outer map node must have been erased together with the last entry.
  EXPECT_FALSE(journal.has_unprocessed_entries(hoid));
}

TEST(ecomapjournal, remove_last_entry_by_version_cleans_up_unprocessed_node)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("empty_node_2", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry(eversion_t(1, 1), false, std::nullopt, {});
  journal.add_entry(hoid, entry);
  ASSERT_TRUE(journal.has_unprocessed_entries(hoid));

  journal.remove_entry_by_version(hoid, entry.version);

  EXPECT_FALSE(journal.has_unprocessed_entries(hoid));
}

TEST(ecomapjournal, remove_non_last_entry_keeps_unprocessed_node)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("empty_node_3", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry1(eversion_t(1, 1), false, std::nullopt, {});
  ECOmapJournalEntry entry2(eversion_t(1, 2), false, std::nullopt, {});
  journal.add_entry(hoid, entry1);
  journal.add_entry(hoid, entry2);

  journal.remove_entry(hoid, entry1);

  // One entry still remains; the node must still be present.
  EXPECT_TRUE(journal.has_unprocessed_entries(hoid));
  EXPECT_EQ(1u, journal.entries_size(hoid));
}

TEST(ecomapjournal, remove_processed_insert_cleans_up_key_map_node)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("empty_node_4", CEPH_NOSNAP, 1, 0, "test_namespace");
  const hobject_t other("empty_node_4b", CEPH_NOSNAP, 1, 0, "test_namespace");

  // Add a sibling object so we can verify isolation.
  journal.add_entry(other, create_insert_entry(eversion_t(1, 1), 1, 1));

  ECOmapJournalEntry entry = create_insert_entry(eversion_t(2, 1), 10, 12);
  journal.add_entry(hoid, entry);

  // Process: moves data from entries into key_map.
  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_FALSE(updates.empty());

  // Roll forward: remove the (now processed) entry.
  journal.remove_entry(hoid, entry);

  // The outer key_map node must have been erased.
  EXPECT_FALSE(journal.has_omap_updates(hoid));

  // The sibling object must be unaffected.
  EXPECT_TRUE(journal.has_omap_updates(other));
}

TEST(ecomapjournal, remove_processed_remove_keys_cleans_up_key_map_node)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("empty_node_5", CEPH_NOSNAP, 1, 0, "test_namespace");

  // Build a Remove-keys entry.
  std::set<std::string> keys_to_remove = {make_key(1), make_key(2)};
  ceph::buffer::list remove_bl;
  encode(keys_to_remove, remove_bl);
  ECOmapJournalEntry entry(
    eversion_t(1, 1), false, std::nullopt,
    {std::pair(OmapUpdateType::Remove, remove_bl)});
  journal.add_entry(hoid, entry);

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_FALSE(updates.empty());

  journal.remove_entry(hoid, entry);

  EXPECT_FALSE(journal.has_omap_updates(hoid));
}

TEST(ecomapjournal, remove_processed_entry_by_version_cleans_up_key_map_node)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("empty_node_6", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry = create_insert_entry(eversion_t(1, 1), 1, 3);
  journal.add_entry(hoid, entry);

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_FALSE(updates.empty());

  journal.remove_entry_by_version(hoid, entry.version);

  EXPECT_FALSE(journal.has_omap_updates(hoid));
}

TEST(ecomapjournal, remove_processed_range_cleans_up_removed_ranges_node)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("empty_node_7", CEPH_NOSNAP, 1, 0, "test_namespace");
  const hobject_t other("empty_node_7b", CEPH_NOSNAP, 1, 0, "test_namespace");

  // Add a sibling to verify isolation.
  journal.add_entry(other, create_insert_entry(eversion_t(1, 1), 1, 1));

  ECOmapJournalEntry entry(
    eversion_t(2, 1), false, std::nullopt,
    {std::pair(OmapUpdateType::RemoveRange, encode_range(make_key(10), make_key(20)))});
  journal.add_entry(hoid, entry);

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_FALSE(ranges.empty());

  journal.remove_entry(hoid, entry);

  // The outer removed_ranges_map node must have been erased.
  EXPECT_FALSE(journal.has_omap_updates(hoid));

  // Sibling unaffected.
  EXPECT_TRUE(journal.has_omap_updates(other));
}

TEST(ecomapjournal, remove_processed_clear_omap_cleans_up_removed_ranges_node)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("empty_node_8", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry(eversion_t(1, 1), true /*clear_omap*/, std::nullopt, {});
  journal.add_entry(hoid, entry);

  auto [updates, ranges] = journal.get_value_updates(hoid);
  // clear_omap always inserts a ["", nullopt] catch-all range.
  ASSERT_FALSE(ranges.empty());

  journal.remove_entry(hoid, entry);

  EXPECT_FALSE(journal.has_omap_updates(hoid));
}

TEST(ecomapjournal, remove_processed_range_by_version_cleans_up_removed_ranges_node)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("empty_node_9", CEPH_NOSNAP, 1, 0, "test_namespace");

  ECOmapJournalEntry entry(
    eversion_t(1, 1), false, std::nullopt,
    {std::pair(OmapUpdateType::RemoveRange, encode_range(make_key(5), make_key(15)))});
  journal.add_entry(hoid, entry);

  auto [updates, ranges] = journal.get_value_updates(hoid);
  ASSERT_FALSE(ranges.empty());

  journal.remove_entry_by_version(hoid, entry.version);

  EXPECT_FALSE(journal.has_omap_updates(hoid));
}

namespace {

ceph::buffer::list to_bl(std::string_view s)
{
  ceph::buffer::list bl;
  bl.append(s);
  return bl;
}

// Iterate as a store would: the keys of store after start_from, given
// to the merger in order until it stops. Returns the keys and values
// that the client sees, and whether the iteration was stopped.
std::pair<std::vector<std::pair<std::string, std::string>>, bool>
merge_iterate(
  const std::map<std::string, std::string> &store,
  ECOmapJournal::UpdateMapType updates,
  ECOmapJournal::RangeMapType removed,
  const ObjectStore::omap_iter_seek_t &start_from,
  size_t max_keys = 1000)
{
  std::vector<std::pair<std::string, std::string>> got;
  auto f = [&got, max_keys](std::string_view key, std::string_view value) {
    if (got.size() >= max_keys) {
      return ObjectStore::omap_iter_ret_t::STOP;
    }
    got.emplace_back(key, value);
    return ObjectStore::omap_iter_ret_t::NEXT;
  };
  ec_omap::IterateMerger merger(
    std::make_tuple(std::move(updates), std::move(removed)), start_from, f);
  auto it =
    start_from.seek_type == ObjectStore::omap_iter_seek_t::UPPER_BOUND ?
    store.upper_bound(start_from.seek_position) :
    store.lower_bound(start_from.seek_position);
  for (; it != store.end(); ++it) {
    if (merger.on_store_entry(it->first, it->second) ==
        ObjectStore::omap_iter_ret_t::STOP) {
      return {got, true};
    }
  }
  return {got, merger.finish() == ObjectStore::omap_iter_ret_t::STOP};
}

} // anonymous namespace

TEST(ec_omap_iterate_merger, merges_updates_and_removals_in_order)
{
  const eversion_t v(1, 1);
  ECOmapJournal::UpdateMapType updates;
  updates.emplace("a", ECOmapValue(v, to_bl("new a")));  // only in the journal
  updates.emplace("c", ECOmapValue(v, to_bl("new c")));  // replaces the store's
  updates.emplace("d", ECOmapValue(v, std::nullopt));    // removed
  updates.emplace("z", ECOmapValue(v, to_bl("new z")));  // after the store's keys
  ECOmapJournal::RangeMapType removed = {{"e", "g"}};    // removes e and f
  const std::map<std::string, std::string> store = {
    {"b", "b"}, {"c", "c"}, {"d", "d"}, {"e", "e"}, {"f", "f"}, {"g", "g"}};

  auto [got, stopped] = merge_iterate(
    store, updates, removed, ObjectStore::omap_iter_seek_t::min_lower_bound());
  EXPECT_FALSE(stopped);
  const std::vector<std::pair<std::string, std::string>> expected = {
    {"a", "new a"}, {"b", "b"}, {"c", "new c"}, {"g", "g"}, {"z", "new z"}};
  EXPECT_EQ(expected, got);
}

// omap_get_keys and omap_get_vals list the keys after start_after
TEST(ec_omap_iterate_merger, upper_bound_skips_the_start_key)
{
  const eversion_t v(1, 1);
  ECOmapJournal::UpdateMapType updates;
  updates.emplace("k2", ECOmapValue(v, to_bl("j2")));
  updates.emplace("k3", ECOmapValue(v, to_bl("j3")));
  const std::map<std::string, std::string> store = {{"k1", "s1"}, {"k4", "s4"}};

  auto [got, stopped] = merge_iterate(
    store, updates, {},
    ObjectStore::omap_iter_seek_t{
      .seek_position = "k2",
      .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND});
  EXPECT_FALSE(stopped);
  const std::vector<std::pair<std::string, std::string>> expected = {
    {"k3", "j3"}, {"k4", "s4"}};
  EXPECT_EQ(expected, got);

  std::tie(got, stopped) = merge_iterate(
    store, updates, {},
    ObjectStore::omap_iter_seek_t{
      .seek_position = "k2",
      .seek_type = ObjectStore::omap_iter_seek_t::LOWER_BOUND});
  const std::vector<std::pair<std::string, std::string>> expected_lower = {
    {"k2", "j2"}, {"k3", "j3"}, {"k4", "s4"}};
  EXPECT_EQ(expected_lower, got);
}

// a listing in pages returns each key once
TEST(ec_omap_iterate_merger, pages_return_each_key_once)
{
  const eversion_t v(1, 1);
  ECOmapJournal::UpdateMapType updates;
  std::map<std::string, std::string> store;
  std::vector<std::string> all;
  for (int i = 0; i < 20; ++i) {
    const auto key = fmt::format("k{:02}", i);
    if (i % 3 == 0) {
      updates.emplace(key, ECOmapValue(v, to_bl("j")));
    } else {
      store.emplace(key, "s");
    }
    all.push_back(key);
  }
  std::vector<std::string> listed;
  std::string start_after;
  for (bool more = true; more;) {
    auto [got, stopped] = merge_iterate(
      store, updates, {},
      ObjectStore::omap_iter_seek_t{
        .seek_position = start_after,
        .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND},
      3);
    for (auto &[key, value] : got) {
      listed.push_back(key);
    }
    ASSERT_FALSE(got.empty() && stopped);
    more = stopped;
    if (!got.empty()) {
      start_after = got.back().first;
    }
  }
  EXPECT_EQ(all, listed);
}

TEST(ec_omap_iterate_merger, stop_in_the_journal_keys)
{
  const eversion_t v(1, 1);
  ECOmapJournal::UpdateMapType updates;
  updates.emplace("x", ECOmapValue(v, to_bl("x")));
  updates.emplace("y", ECOmapValue(v, to_bl("y")));
  const std::map<std::string, std::string> store = {{"a", "a"}};

  auto [got, stopped] = merge_iterate(
    store, updates, {}, ObjectStore::omap_iter_seek_t::min_lower_bound(), 2);
  EXPECT_TRUE(stopped);
  const std::vector<std::pair<std::string, std::string>> expected = {
    {"a", "a"}, {"x", "x"}};
  EXPECT_EQ(expected, got);
}

TEST(ecomapjournal, assert_idle)
{
  MockDoutPrefixProvider dpp;
  ECOmapJournal journal(dpp);
  const hobject_t hoid("test_assert_idle", CEPH_NOSNAP, 1, 0, "test_namespace");

  journal.assert_idle();  // a new journal is idle

  ceph::buffer::list val;
  val.append("value");
  ECOmapJournalEntry entry(eversion_t(1, 1), false, std::nullopt,
                           {{OmapUpdateType::Insert,
                             encode_map({{make_key(1), val}})}});
  journal.add_entry(hoid, entry);
  // A read processes the entry into key_map ...
  journal.get_value_updates(hoid);
  // ... and roll-forward must release it and everything derived from it,
  // including the per-object nodes. The return value is not checked: for a
  // processed entry remove_entry() reports false whenever the object has no
  // removed-range list, even though the keys were released.
  journal.remove_entry(hoid, entry);
  journal.assert_idle();

  // Delete tracking in object_state_map is deliberately exempt: it lives
  // until the pg log is trimmed, not until the write completes.
  journal.append_delete(hoid, 7, false);
  journal.assert_idle();
  journal.trim_delete(hoid, 7);
  journal.assert_idle();
}
