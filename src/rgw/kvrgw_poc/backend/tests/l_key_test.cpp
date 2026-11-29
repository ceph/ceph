// -*- mode:C++; tab-width:8; c-basic-offset:2;
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Author: Gabriel BenHanokh <gbenhano@ibm.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

// This test checks with assert(): keep it active in builds that define NDEBUG
// (a no-op assert would make the test pass without checking anything).
#undef NDEBUG

#include "constants.hpp"
#include "keys.hpp"

#include <arpa/inet.h>
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <set>
#include <string>
#include <thread>
#include <vector>

int main()
{
  using namespace kvrgw;

  // The lane count has no default; keep an explicit value if the caller set one.
  setenv("KVRGW_LANE_COUNT", "128", 0);

  // parse_lane_count: 1..kMaxLanesP only, no default.
  {
    assert(parse_lane_count(nullptr) == 0);
    assert(parse_lane_count("") == 0);
    assert(parse_lane_count("0") == 0);
    assert(parse_lane_count("-1") == 0);
    assert(parse_lane_count("256") == 0);
    assert(parse_lane_count("abc") == 0);
    assert(parse_lane_count("12x") == 0);
    assert(parse_lane_count(" 12") == 0);
    assert(parse_lane_count("+12") == 0);
    assert(parse_lane_count("1") == 1);
    assert(parse_lane_count("128") == 128);
    assert(parse_lane_count("255") == 255);
  }

  const auto tenant_counter =
      make_l_key(kLocalTypeNumeric, kLocalCounterTenantId);
  assert(tenant_counter.len == 11);
  assert(tenant_counter.data[0] == static_cast<uint8_t>(kNamespaceLocal));
  assert(tenant_counter.data[1] == static_cast<uint8_t>(kLocalTypeNumeric));

  const auto parsed = parse_l_key(tenant_counter.view());
  assert(parsed);
  assert(parsed->type == kLocalTypeNumeric);
  assert(parsed->name == "tenant_id");

  const auto id_map = make_l_key(kLocalTypeIdMap, "compression-algorithm");
  const auto id_parsed = parse_l_key(id_map.view());
  assert(id_parsed);
  assert(id_parsed->type == kLocalTypeIdMap);
  assert(id_parsed->name == "compression-algorithm");

  assert(!parse_l_key("X"));
  assert(!parse_l_key(std::string(1, kNamespaceLocal)));
  assert(!parse_l_key(std::string({kNamespaceLocal, 'X', 'a'})));

  // V: key tests
  {
    bucket_id_t bucket_id(kvrgw::kNullBucket);
    std::string object_name = "photos/cat.jpg";
    KeyBuf vk1, vk2, vk3;
    make_v_key(bucket_id, object_name, version_id_t{0xFFFFFFFF}, vk1);
    make_v_key(bucket_id, object_name, version_id_t{0xFFFFFFFE}, vk2);
    make_v_key(bucket_id, object_name, version_id_t{0x00000002}, vk3);

    // Lower vid value → smaller BE bytes → sorts first in forward scan
    // This means most recently displaced version (lowest vid) sorts first
    assert(vk3.view() < vk2.view());
    assert(vk2.view() < vk1.view());

    // Parse round-trip
    auto p1 = parse_v_key(vk1.view());
    assert(p1);
    assert(p1->bucket_id == bucket_id);
    assert(p1->object_name == object_name);
    assert(p1->version_id == kNullVersion);

    auto p2 = parse_v_key(vk2.view());
    assert(p2);
    assert(p2->version_id == kFirstVersionId);

    auto p3 = parse_v_key(vk3.view());
    assert(p3);
    assert(p3->version_id == version_id_t{0x00000002});

    // Prefix matches
    auto prefix = make_v_prefix(bucket_id, object_name);
    assert(vk1.view().substr(0, prefix.len) == prefix.view());
    assert(vk2.view().substr(0, prefix.len) == prefix.view());

    // Different object sorts differently
    KeyBuf vk_other;
    make_v_key(bucket_id, "zzz", version_id_t{0xFFFFFFFF}, vk_other);
    assert(vk_other.view() > vk1.view());
  }

  // P: (pending) key tests: P:O, P:G, P:M share
  // [P][shard_count 2B][shard_id 2B][lane][ts 4B BE][type].
  {
    bucket_id_t bucket_id;
    const uint8_t bid_bytes[8] = {1, 2, 3, 4, 5, 6, 7, 8};
    bucket_id.load(bid_bytes);

    RefTag ref_tag;
    const uint8_t rt_bytes[12] = {10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21};
    ref_tag.load(rt_bytes);

    constexpr uint8_t kLane = 0x5C;  // a lane byte fdbcli is likely to mishandle
    constexpr uint32_t kTs = 0x01020304;

    // The shard fields follow the namespace byte; the type byte sits at
    // offset 10 for all three types.
    static_assert(offsetof(KeyHeaderPO, shard_count) == 1);
    static_assert(offsetof(KeyHeaderPO, shard_id) == 3);
    static_assert(offsetof(KeyHeaderPO, lane) == 5);
    static_assert(offsetof(KeyHeaderPO, ts) == 6);
    static_assert(offsetof(KeyHeaderPO, cat) == 10);
    static_assert(offsetof(KeyHeaderPOGroup, cat) == 10);
    static_assert(offsetof(KeyHeaderPM, cat) == 10);

    // Checks the common 11-byte prefix of a P: key.
    auto check_p_prefix = [&](const KeyBuf& k, char cat) {
      assert(k.data[0] == static_cast<uint8_t>(kNamespacePending));
      // shard_count and shard_id are big-endian.
      assert(k.data[1] == 0x00 && k.data[2] == static_cast<uint8_t>(kShardCount));
      assert(kShardCount == 1);
      assert(k.data[3] == 0x00 && k.data[4] == static_cast<uint8_t>(kShardId));
      assert(kShardId == 0);
      assert(k.data[5] == kLane);
      // Timestamp is plain big-endian.
      assert(k.data[6] == 0x01 && k.data[7] == 0x02 &&
             k.data[8] == 0x03 && k.data[9] == 0x04);
      assert(k.data[10] == static_cast<uint8_t>(cat));
    };

    // ---- P:O: 31B ----
    {
      KeyBuf po_key;
      make_po_key(bucket_id, ref_tag.view(), kLane, kTs, po_key);
      assert(po_key.len == 31);
      assert(po_key.len == sizeof(KeyHeaderPO) + kRefTagSize);
      check_p_prefix(po_key, kOpTypeObject);

      auto parsed = parse_po_key(po_key.view());
      assert(parsed.has_value());
      assert(parsed->shard_count == kShardCount);
      assert(parsed->shard_id == kShardId);
      assert(parsed->lane == kLane);
      assert(parsed->ts == kTs);
      assert(parsed->bucket_id == bucket_id);
      assert(parsed->ref_tag == ref_tag);

      // Wrong length
      assert(!parse_po_key(po_key.view().substr(0, 26)));
      assert(!parse_po_key(po_key.view().substr(0, 30)));
      std::string too_long(po_key.view());
      too_long.push_back('x');
      assert(!parse_po_key(too_long));

      // Wrong namespace
      std::string wrong_ns(po_key.view());
      wrong_ns[0] = 'S';
      assert(!parse_po_key(wrong_ns));

      // Other types are rejected
      std::string wrong_cat(po_key.view());
      wrong_cat[10] = kOpTypeGroup;
      assert(!parse_po_key(wrong_cat));
      wrong_cat[10] = kCategoryMultipart;
      assert(!parse_po_key(wrong_cat));
    }

    // ---- P:G: 23B, no bucket_id ----
    {
      KeyBuf group_key;
      make_group_po_key(ref_tag.view(), kLane, kTs, group_key);
      assert(group_key.len == 23);
      assert(group_key.len == sizeof(KeyHeaderPOGroup) + kRefTagSize);
      check_p_prefix(group_key, kOpTypeGroup);

      auto parsed = parse_group_po_key(group_key.view());
      assert(parsed.has_value());
      assert(parsed->shard_count == kShardCount);
      assert(parsed->shard_id == kShardId);
      assert(parsed->lane == kLane);
      assert(parsed->ts == kTs);
      assert(parsed->group_ref_tag == ref_tag);

      assert(!parse_group_po_key(group_key.view().substr(0, 19)));
      assert(!parse_group_po_key(group_key.view().substr(0, 22)));
      std::string too_long(group_key.view());
      too_long.push_back('x');
      assert(!parse_group_po_key(too_long));

      std::string wrong_ns(group_key.view());
      wrong_ns[0] = 'S';
      assert(!parse_group_po_key(wrong_ns));

      std::string wrong_cat(group_key.view());
      wrong_cat[10] = kOpTypeObject;
      assert(!parse_group_po_key(wrong_cat));
    }

    // ---- P:M: 31B ----
    {
      KeyBuf pm_key;
      make_pm_key(bucket_id, ref_tag.view(), kLane, kTs, pm_key);
      assert(pm_key.len == 31);
      assert(pm_key.len == sizeof(KeyHeaderPM) + kRefTagSize);
      check_p_prefix(pm_key, kCategoryMultipart);

      auto parsed = parse_pm_key(pm_key.view());
      assert(parsed.has_value());
      assert(parsed->shard_count == kShardCount);
      assert(parsed->shard_id == kShardId);
      assert(parsed->lane == kLane);
      assert(parsed->ts == kTs);
      assert(parsed->bucket_id == bucket_id);
      assert(parsed->ref_tag == ref_tag);

      assert(!parse_pm_key(pm_key.view().substr(0, 26)));
      assert(!parse_pm_key(pm_key.view().substr(0, 30)));
      std::string too_long(pm_key.view());
      too_long.push_back('x');
      assert(!parse_pm_key(too_long));

      std::string wrong_ns(pm_key.view());
      wrong_ns[0] = 'S';
      assert(!parse_pm_key(wrong_ns));

      std::string wrong_cat(pm_key.view());
      wrong_cat[10] = kOpTypeObject;
      assert(!parse_pm_key(wrong_cat));
    }

    // ---- Ordering inside one lane: smaller ts sorts first, any type ----
    {
      KeyBuf old_o, new_o, old_g, new_g, old_m, new_m;
      make_po_key(bucket_id, ref_tag.view(), kLane, 100, old_o);
      make_po_key(bucket_id, ref_tag.view(), kLane, 0x0100, new_o);
      make_group_po_key(ref_tag.view(), kLane, 100, old_g);
      make_group_po_key(ref_tag.view(), kLane, 0x0100, new_g);
      make_pm_key(bucket_id, ref_tag.view(), kLane, 100, old_m);
      make_pm_key(bucket_id, ref_tag.view(), kLane, 0x0100, new_m);
      assert(old_o.view() < new_o.view());
      assert(old_g.view() < new_g.view());
      assert(old_m.view() < new_m.view());
      // An old row of one type sorts before a young row of any other type.
      assert(old_m.view() < new_g.view());
      assert(old_g.view() < new_o.view());
      assert(old_o.view() < new_m.view());
      // Lanes do not interleave.
      KeyBuf other_lane;
      make_group_po_key(ref_tag.view(), kLane + 1, 1, other_lane);
      assert(new_o.view() < other_lane.view());
    }

    // ---- Per-lane scan bounds ----
    {
      KeyBuf begin, end;
      make_p_lane_range(kLane, kTs, begin, end);
      assert(begin.len == 6);
      assert(begin.data[0] == static_cast<uint8_t>(kNamespacePending));
      assert(begin.data[1] == 0x00 && begin.data[2] == kShardCount &&
             begin.data[3] == 0x00 && begin.data[4] == kShardId);
      assert(begin.data[5] == kLane);
      assert(end.len == 10);
      assert(end.view().substr(0, 6) == begin.view());
      assert(end.data[6] == 0x01 && end.data[7] == 0x02 &&
             end.data[8] == 0x03 && end.data[9] == 0x04);

      KeyBuf aged, young;
      make_po_key(bucket_id, ref_tag.view(), kLane, kTs - 1, aged);
      make_group_po_key(ref_tag.view(), kLane, kTs, young);
      assert(aged.view() >= begin.view() && aged.view() < end.view());
      assert(!(young.view() < end.view()));  // cutoff ts itself is too young
    }
  }

  // next_lane(): one thread hits every lane equally; threads start on
  // different lanes.
  {
    constexpr uint32_t kRounds = 5;
    const uint32_t lanes = lanes_p();
    std::vector<uint32_t> hits(lanes, 0);
    for (uint32_t i = 0; i < lanes * kRounds; ++i) {
      const uint8_t lane = next_lane();
      assert(lane < lanes);
      ++hits[lane];
    }
    for (uint32_t l = 0; l < lanes; ++l) {
      assert(hits[l] == kRounds);  // exact: the counter is consecutive
    }

    constexpr int kThreads = 16;
    std::vector<uint8_t> first(kThreads);
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
      threads.emplace_back([&first, t] { first[t] = next_lane(); });
    }
    for (auto& th : threads) {
      th.join();
    }
    std::set<uint8_t> distinct(first.begin(), first.end());
    assert(distinct.size() > 1);
  }

  std::cout << "l_key_test passed\n";
  return 0;
}
