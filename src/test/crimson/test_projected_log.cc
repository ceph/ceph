// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <vector>

#include "gtest/gtest.h"

#include "crimson/osd/projected_log.h"

namespace {

osd_reqid_t make_reqid(int64_t client_num, ceph_tid_t tid, int32_t inc = 1)
{
  return osd_reqid_t(entity_name_t::CLIENT(client_num), inc, tid);
}

hobject_t make_obj(const std::string& name, uint32_t hash = 1)
{
  return hobject_t(object_t(name), "", CEPH_NOSNAP, hash, 1, "");
}

pg_log_entry_t make_entry(
  int op,
  const hobject_t& soid,
  eversion_t version,
  eversion_t prior,
  version_t user_version,
  const osd_reqid_t& reqid,
  int return_code = 0)
{
  return pg_log_entry_t(
    op, soid, version, prior, user_version, reqid, utime_t(), return_code);
}

} // namespace

TEST(ProjectedLogTest, AddTrimAndClear)
{
  crimson::osd::ProjectedLog log;
  EXPECT_TRUE(log.empty());
  EXPECT_EQ(log.size(), 0u);
  EXPECT_EQ(log.get_head(), eversion_t());
  EXPECT_EQ(log.get_tail(), eversion_t());

  // Add > 8 entries to exercise small_vector heap spill and head_idx compaction.
  for (uint64_t i = 1; i <= 20; ++i) {
    auto e = make_entry(
      pg_log_entry_t::MODIFY,
      make_obj("obj" + std::to_string(i), static_cast<uint32_t>(i)),
      eversion_t(1, i),
      eversion_t(1, i - 1),
      i * 10,
      make_reqid(1, i));
    if (i % 2 == 0) {
      log.add(e);
    } else {
      log.add(std::move(e));
    }
  }

  EXPECT_FALSE(log.empty());
  EXPECT_EQ(log.size(), 20u);
  EXPECT_EQ(log.get_head(), eversion_t(1, 20));
  EXPECT_EQ(log.get_tail(), eversion_t());

  // Partial trim leaving head_idx > 0
  log.trim(eversion_t(1, 5));
  EXPECT_EQ(log.size(), 15u);
  EXPECT_EQ(log.get_tail(), eversion_t(1, 5));
  EXPECT_EQ(log.begin()->version, eversion_t(1, 6));

  // Trim past compaction threshold (head_idx >= 8 and >= size/2)
  log.trim(eversion_t(1, 14));
  EXPECT_EQ(log.size(), 6u);
  EXPECT_EQ(log.get_tail(), eversion_t(1, 14));
  EXPECT_EQ(log.begin()->version, eversion_t(1, 15));

  // Old reqid is no longer present after trim
  eversion_t v;
  version_t uv = 0;
  int rc = 0;
  std::vector<pg_log_op_return_item_t> op_returns;
  EXPECT_FALSE(log.get_request(make_reqid(1, 14), &v, &uv, &rc, &op_returns));
  EXPECT_TRUE(log.get_request(make_reqid(1, 15), &v, &uv, &rc, &op_returns));
  EXPECT_EQ(v, eversion_t(1, 15));
  EXPECT_EQ(uv, 150u);

  // Trim remaining entries
  log.trim(eversion_t(1, 20));
  EXPECT_TRUE(log.empty());
  EXPECT_EQ(log.size(), 0u);
  EXPECT_EQ(log.get_head(), eversion_t(1, 20));
  EXPECT_EQ(log.get_tail(), eversion_t(1, 20));

  log.clear();
  EXPECT_TRUE(log.empty());
  EXPECT_EQ(log.get_head(), eversion_t());
  EXPECT_EQ(log.get_tail(), eversion_t());
}

TEST(ProjectedLogTest, GetRequestSemantics)
{
  crimson::osd::ProjectedLog log;

  // Non-indexed CLONE op should not match reqid
  log.add(make_entry(
    pg_log_entry_t::CLONE,
    make_obj("obj_clone"),
    eversion_t(1, 1),
    eversion_t(),
    100,
    make_reqid(1, 10)));

  // MODIFY with op_returns and extra_reqids + extra_reqid_return_codes
  auto e2 = make_entry(
    pg_log_entry_t::MODIFY,
    make_obj("obj_modify"),
    eversion_t(1, 2),
    eversion_t(1, 1),
    200,
    make_reqid(1, 20),
    0);
  pg_log_op_return_item_t ret_item;
  ret_item.rval = 42;
  ret_item.bl.append("ok");
  e2.op_returns.push_back(ret_item);
  e2.extra_reqids.emplace_back(make_reqid(2, 201), 2010);
  e2.extra_reqids.emplace_back(make_reqid(2, 202), 2020);
  e2.extra_reqid_return_codes.emplace(1u, -ENOENT);
  log.add(std::move(e2));

  // ERROR op
  log.add(make_entry(
    pg_log_entry_t::ERROR,
    make_obj("obj_err"),
    eversion_t(1, 3),
    eversion_t(1, 2),
    300,
    make_reqid(1, 30),
    -EEXIST));

  // Duplicate reqid at newer version takes precedence
  log.add(make_entry(
    pg_log_entry_t::REPLACE,
    make_obj("obj_replace"),
    eversion_t(1, 4),
    eversion_t(1, 3),
    400,
    make_reqid(1, 20),
    0));

  eversion_t v;
  version_t uv = 0;
  int rc = 0;
  std::vector<pg_log_op_return_item_t> op_returns;

  EXPECT_FALSE(log.get_request(make_reqid(1, 10), &v, &uv, &rc, &op_returns));
  EXPECT_FALSE(log.get_request(make_reqid(9, 99), &v, &uv, &rc, &op_returns));

  EXPECT_TRUE(log.get_request(make_reqid(1, 20), &v, &uv, &rc, &op_returns));
  EXPECT_EQ(v, eversion_t(1, 4));
  EXPECT_EQ(uv, 400u);
  EXPECT_EQ(rc, 0);
  EXPECT_TRUE(op_returns.empty());

  EXPECT_TRUE(log.get_request(make_reqid(1, 30), &v, &uv, &rc, &op_returns));
  EXPECT_EQ(v, eversion_t(1, 3));
  EXPECT_EQ(uv, 300u);
  EXPECT_EQ(rc, -EEXIST);

  EXPECT_TRUE(log.get_request(make_reqid(2, 201), &v, &uv, &rc, &op_returns));
  EXPECT_EQ(v, eversion_t(1, 2));
  EXPECT_EQ(uv, 2010u);
  EXPECT_EQ(rc, 0);
  ASSERT_EQ(op_returns.size(), 1u);
  EXPECT_EQ(op_returns[0].rval, 42);

  EXPECT_TRUE(log.get_request(make_reqid(2, 202), &v, &uv, &rc, &op_returns));
  EXPECT_EQ(v, eversion_t(1, 2));
  EXPECT_EQ(uv, 2020u);
  EXPECT_EQ(rc, -ENOENT);
}

TEST(ProjectedLogTest, ScanLogAfterAndReverseIteration)
{
  crimson::osd::ProjectedLog log;
  for (uint64_t i = 1; i <= 5; ++i) {
    log.add(make_entry(
      pg_log_entry_t::MODIFY,
      make_obj("obj" + std::to_string(i), hobject_t::_reverse_bits(static_cast<uint32_t>(i * 10))),
      eversion_t(1, i),
      eversion_t(1, i - 1),
      i,
      make_reqid(1, i)));
  }

  // Trim first two entries so head_idx == 2 without compacting
  log.trim(eversion_t(1, 2));
  EXPECT_EQ(log.size(), 3u);

  std::vector<eversion_t> seen;
  log.scan_log_after(eversion_t(1, 3), [&](const pg_log_entry_t& e) {
    seen.push_back(e.version);
  });
  ASSERT_EQ(seen.size(), 2u);
  EXPECT_EQ(seen[0], eversion_t(1, 4));
  EXPECT_EQ(seen[1], eversion_t(1, 5));

  seen.clear();
  log.scan_log_after(eversion_t(1, 1), [&](const pg_log_entry_t& e) {
    seen.push_back(e.version);
  });
  ASSERT_EQ(seen.size(), 3u);
  EXPECT_EQ(seen[0], eversion_t(1, 3));
  EXPECT_EQ(seen[1], eversion_t(1, 4));
  EXPECT_EQ(seen[2], eversion_t(1, 5));

  seen.clear();
  log.scan_log_after(eversion_t(1, 5), [&](const pg_log_entry_t& e) {
    seen.push_back(e.version);
  });
  EXPECT_TRUE(seen.empty());

  // Reverse iteration (scrub range check) skips trimmed prefix
  const hobject_t begin = make_obj("obj1", hobject_t::_reverse_bits(10));
  const hobject_t end = make_obj("obj3", hobject_t::_reverse_bits(25));
  auto pi = std::find_if(
    log.crbegin(), log.crend(),
    [&](const pg_log_entry_t& e) {
      return e.soid >= begin && e.soid < end;
    });
  EXPECT_EQ(pi, log.crend());
}
