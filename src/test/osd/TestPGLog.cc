// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU Library Public License as published by
 * the Free Software Foundation; either version 2, or (at your option)
 * any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Library Public License for more details.
 *
 */

#include <stdio.h>
#include <signal.h>
#include "gtest/gtest.h"
#include "osd/PGLog.h"
#include "common/ceph_json.h"
#include <random>
#include "osd/OSDMap.h"
#include "include/coredumpctl.h"
#include "../objectstore/lsm_counter.h"
#include "../objectstore/store_test_fixture.h"

using namespace std;

struct PGLogTestBase {
  static hobject_t mk_obj(unsigned id) {
    hobject_t hoid;
    stringstream ss;
    ss << "obj_" << id;
    hoid.oid = ss.str();
    hoid.set_hash(id);
    hoid.pool = 1;
    return hoid;
  }
  static eversion_t mk_evt(unsigned ep, unsigned v) {
    return eversion_t(ep, v);
  }
  static pg_log_entry_t mk_ple_mod(
    const hobject_t &hoid, eversion_t v, eversion_t pv, osd_reqid_t reqid) {
    pg_log_entry_t e;
    e.mark_unrollbackable();
    e.op = pg_log_entry_t::MODIFY;
    e.soid = hoid;
    e.version = v;
    e.prior_version = pv;
    e.reqid = reqid;
    return e;
  }
  static pg_log_entry_t mk_ple_dt(
    const hobject_t &hoid, eversion_t v, eversion_t pv, osd_reqid_t reqid) {
    pg_log_entry_t e;
    e.mark_unrollbackable();
    e.op = pg_log_entry_t::DELETE;
    e.soid = hoid;
    e.version = v;
    e.prior_version = pv;
    e.reqid = reqid;
    return e;
  }
  static pg_log_entry_t mk_ple_ldt(
    const hobject_t &hoid, eversion_t v, eversion_t pv) {
    pg_log_entry_t e;
    e.mark_unrollbackable();
    e.op = pg_log_entry_t::LOST_DELETE;
    e.soid = hoid;
    e.version = v;
    e.prior_version = pv;
    return e;
  }
  static pg_log_entry_t mk_ple_mod_rb(
    const hobject_t &hoid, eversion_t v, eversion_t pv, osd_reqid_t reqid) {
    pg_log_entry_t e;
    e.op = pg_log_entry_t::MODIFY;
    e.soid = hoid;
    e.version = v;
    e.prior_version = pv;
    e.reqid = reqid;
    return e;
  }
  static pg_log_entry_t mk_ple_dt_rb(
    const hobject_t &hoid, eversion_t v, eversion_t pv, osd_reqid_t reqid) {
    pg_log_entry_t e;
    e.op = pg_log_entry_t::DELETE;
    e.soid = hoid;
    e.version = v;
    e.prior_version = pv;
    e.reqid = reqid;
    return e;
  }
  static pg_log_entry_t mk_ple_err(
    const hobject_t &hoid, eversion_t v, osd_reqid_t reqid) {
    pg_log_entry_t e;
    e.op = pg_log_entry_t::ERROR;
    e.soid = hoid;
    e.version = v;
    e.prior_version = eversion_t(0, 0);
    e.reqid = reqid;
    return e;
  }
  static pg_log_entry_t mk_ple_mod(
    const hobject_t &hoid, eversion_t v, eversion_t pv) {
    return mk_ple_mod(hoid, v, pv, osd_reqid_t());
  }
  static pg_log_entry_t mk_ple_dt(
    const hobject_t &hoid, eversion_t v, eversion_t pv) {
    return mk_ple_dt(hoid, v, pv, osd_reqid_t());
  }
  static pg_log_entry_t mk_ple_mod_rb(
    const hobject_t &hoid, eversion_t v, eversion_t pv) {
    return mk_ple_mod_rb(hoid, v, pv, osd_reqid_t());
  }
  static pg_log_entry_t mk_ple_dt_rb(
    const hobject_t &hoid, eversion_t v, eversion_t pv) {
    return mk_ple_dt_rb(hoid, v, pv, osd_reqid_t());
  }
  static pg_log_entry_t mk_ple_clone(
    const hobject_t &hoid, eversion_t v, eversion_t pv) {
    pg_log_entry_t e;
    e.mark_unrollbackable();
    e.op = pg_log_entry_t::CLONE;
    e.soid = hoid;
    e.version = v;
    e.prior_version = pv;
    return e;
  }
  static pg_log_entry_t mk_ple_err(
    const hobject_t &hoid, eversion_t v) {
    return mk_ple_err(hoid, v, osd_reqid_t());
  }
  static pg_pool_t mk_stretch_pool(int k_plus_m, int64_t num_zones) {
    pg_pool_t pool;
    pool.type = pg_pool_t::TYPE_ERASURE;
    pool.size = k_plus_m * num_zones;
    pool.num_zones = num_zones;
    pool.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
    return pool;
  }
}; // PGLogTestBase


class PGLogTest : virtual public ::testing::Test, protected PGLog, public PGLogTestBase  {
public:
  pg_pool_t test_pool;

  PGLogTest() : PGLog(g_ceph_context) {
    test_pool.type = pg_pool_t::TYPE_REPLICATED;
    test_pool.size = 3;
  }
  void SetUp() override {
    missing.may_include_deletes = true;
  }

#include "common/ceph_context.h"
#include "common/config.h"

  void TearDown() override {
    clear();
  }


  struct TestCase {
    list<pg_log_entry_t> base;
    list<pg_log_entry_t> auth;
    list<pg_log_entry_t> div;

    pg_missing_t init;
    pg_missing_t final;

    set<hobject_t> toremove;
    list<pg_log_entry_t> torollback;
    bool deletes_during_peering;

  private:
    IndexedLog fullauth;
    IndexedLog fulldiv;
    pg_info_t authinfo;
    pg_info_t divinfo;
  public:
    TestCase() : deletes_during_peering(false) {}
    void setup() {
      init.may_include_deletes = !deletes_during_peering;
      final.may_include_deletes = !deletes_during_peering;
      fullauth.log.insert(fullauth.log.end(), base.begin(), base.end());
      fullauth.log.insert(fullauth.log.end(), auth.begin(), auth.end());
      fulldiv.log.insert(fulldiv.log.end(), base.begin(), base.end());
      fulldiv.log.insert(fulldiv.log.end(), div.begin(), div.end());

      fullauth.head = authinfo.last_update = fullauth.log.rbegin()->version;
      authinfo.last_complete = fullauth.log.rbegin()->version;
      authinfo.log_tail = fullauth.log.begin()->version;
      authinfo.log_tail.version--;
      fullauth.tail = authinfo.log_tail;
      authinfo.last_backfill = hobject_t::get_max();

      fulldiv.head = divinfo.last_update = fulldiv.log.rbegin()->version;
      divinfo.last_complete = eversion_t();
      divinfo.log_tail = fulldiv.log.begin()->version;
      divinfo.log_tail.version--;
      fulldiv.tail = divinfo.log_tail;
      divinfo.last_backfill = hobject_t::get_max();

      if (init.get_items().empty()) {
	divinfo.last_complete = divinfo.last_update;
      } else {
	eversion_t fmissing = init.get_items().at(init.get_rmissing().begin()->second).need;
	for (list<pg_log_entry_t>::const_iterator i = fulldiv.log.begin();
	     i != fulldiv.log.end();
	     ++i) {
	  if (i->version < fmissing)
	    divinfo.last_complete = i->version;
	  else
	    break;
	}
      }

      fullauth.index();
      fulldiv.index();
    }
    void set_div_bounds(eversion_t head, eversion_t tail) {
      fulldiv.tail = divinfo.log_tail = tail;
      fulldiv.head = divinfo.last_update = head;
    }
    void set_auth_bounds(eversion_t head, eversion_t tail) {
      fullauth.tail = authinfo.log_tail = tail;
      fullauth.head = authinfo.last_update = head;
    }
    const IndexedLog &get_fullauth() const { return fullauth; }
    const IndexedLog &get_fulldiv() const { return fulldiv; }
    const pg_info_t &get_authinfo() const { return authinfo; }
    const pg_info_t &get_divinfo() const { return divinfo; }
  }; // struct TestCase

  struct LogHandler : public PGLog::LogEntryHandler {
    set<hobject_t> removed;
    list<pg_log_entry_t> rolledback;

    void rollback(
      const pg_log_entry_t &entry) override {
      rolledback.push_back(entry);
    }
    void rollforward(
      const pg_log_entry_t &entry) override {}
    void remove(
      const hobject_t &hoid) override {
      removed.insert(hoid);
    }
    void try_stash(const hobject_t &, version_t) override {
      // lost/unfound cases are not tested yet
    }
    void trim(
      const pg_log_entry_t &entry) override {}
    void trim_after_remove(
      const pg_log_entry_t &entry) override {}
    void partial_write(
        pg_info_t *info,
        eversion_t previous_version,
        const pg_log_entry_t &entry
      ) override {}
  };

  template <typename missing_t>
  void verify_missing(
    const TestCase &tcase,
    const missing_t &missing) {
    ASSERT_EQ(tcase.final.get_items().size(), missing.get_items().size());
    for (auto i = missing.get_items().begin();
	 i != missing.get_items().end();
	 ++i) {
      EXPECT_TRUE(tcase.final.get_items().count(i->first));
      EXPECT_EQ(tcase.final.get_items().find(i->first)->second.need, i->second.need);
      EXPECT_EQ(tcase.final.get_items().find(i->first)->second.have, i->second.have);
    }
    bool correct = missing.debug_verify_from_init(tcase.init, &(std::cout));
    ASSERT_TRUE(correct);
  }

  void verify_sideeffects(
    const TestCase &tcase,
    const LogHandler &handler) {
    ASSERT_EQ(tcase.toremove.size(), handler.removed.size());
    ASSERT_EQ(tcase.torollback.size(), handler.rolledback.size());

    {
      list<pg_log_entry_t>::const_iterator titer = tcase.torollback.begin();
      list<pg_log_entry_t>::const_iterator hiter = handler.rolledback.begin();
      for (; titer != tcase.torollback.end(); ++titer, ++hiter) {
	EXPECT_EQ(titer->version, hiter->version);
      }
    }

    {
      set<hobject_t>::const_iterator titer = tcase.toremove.begin();
      set<hobject_t>::const_iterator hiter = handler.removed.begin();
      for (; titer != tcase.toremove.end(); ++titer, ++hiter) {
	EXPECT_EQ(*titer, *hiter);
      }
    }
  }

  void test_merge_log(const TestCase &tcase) {
    clear();
    log = tcase.get_fulldiv();
    pg_info_t info = tcase.get_divinfo();

    missing = tcase.init;
    missing.flush();

    IndexedLog olog;
    olog = tcase.get_fullauth();
    pg_info_t oinfo = tcase.get_authinfo();

    LogHandler h;
    bool dirty_info = false;
    bool dirty_big_info = false;
    merge_log(
      oinfo, std::move(olog), pg_shard_t(1, shard_id_t(0)), info,
      pg_pool_t(), pg_shard_t(), &h, dirty_info, dirty_big_info, false);

    ASSERT_EQ(info.last_update, oinfo.last_update);
    verify_missing(tcase, missing);
    verify_sideeffects(tcase, h);
  }

  void test_proc_replica_log(const TestCase &tcase) {
    clear();
    log = tcase.get_fullauth();
    pg_info_t info = tcase.get_authinfo();

    pg_missing_t omissing = tcase.init;

    IndexedLog olog;
    olog = tcase.get_fulldiv();
    pg_info_t oinfo = tcase.get_divinfo();

    proc_replica_log(
      oinfo, olog, omissing, pg_shard_t(1, shard_id_t(0)),
      pg_shard_t(0, shard_id_t(1)), false, test_pool);

    ceph_assert(oinfo.last_update >= log.tail);

    if (!tcase.base.empty()) {
      ASSERT_EQ(tcase.base.rbegin()->version, oinfo.last_update);
    }

    for (list<pg_log_entry_t>::const_iterator i = tcase.auth.begin();
	 i != tcase.auth.end();
	 ++i) {
      if (i->version > oinfo.last_update) {
	if (i->is_delete() && tcase.deletes_during_peering) {
	  omissing.rm(i->soid, i->version);
	} else {
	  omissing.add_next_event(*i, pg_pool_t(), shard_id_t());
	}
      }
    }
    verify_missing(tcase, omissing);
  } // test_proc_replica_log

  void run_test_case(const TestCase &tcase) {
    test_merge_log(tcase);
    test_proc_replica_log(tcase);
  }
}; // class PGLogTest

struct TestHandler : public PGLog::LogEntryHandler {
  list<hobject_t> &removed;
  explicit TestHandler(list<hobject_t> &removed) : removed(removed) {}

  void rollback(
    const pg_log_entry_t &entry) override {}
  void rollforward(
    const pg_log_entry_t &entry) override {}
  void remove(
    const hobject_t &hoid) override {
    removed.push_back(hoid);
  }
  void cant_rollback(const pg_log_entry_t &entry) {}
  void try_stash(const hobject_t &, version_t) override {
    // lost/unfound cases are not tested yet
  }
  void trim(
    const pg_log_entry_t &entry) override {}
  void trim_after_remove(
    const pg_log_entry_t &entry) override {}
  void partial_write(
      pg_info_t *info,
      eversion_t previous_version,
      const pg_log_entry_t &entry
    ) override {}
};

TEST_F(PGLogTest, rewind_divergent_log) {
  /*        +----------------+
            |  log           |
            +--------+-------+
            |        |object |
            |version | hash  |
            |        |       |
       tail > (1,1)  |  x5   |
            |        |       |
            |        |       |
            | (1,4)  |  x9   < newhead
            | MODIFY |       |
            |        |       |
       head > (1,5)  |  x9   |
            | DELETE |       |
            |        |       |
            +--------+-------+

  */
  {
    clear();

    pg_info_t info;
    list<hobject_t> remove_snap;
    bool dirty_info = false;
    bool dirty_big_info = false;

    hobject_t divergent_object;
    eversion_t divergent_version;
    eversion_t newhead;

    hobject_t divergent;
    divergent.set_hash(0x9);

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x5);
      log.tail = e.version;
      log.log.push_back(e);
      e.version = newhead = eversion_t(1, 4);
      e.soid = divergent;
      e.op = pg_log_entry_t::MODIFY;
      log.log.push_back(e);
      e.version = divergent_version = eversion_t(1, 5);
      e.prior_version = eversion_t(1, 4);
      e.soid = divergent;
      divergent_object = e.soid;
      e.op = pg_log_entry_t::DELETE;
      log.log.push_back(e);
      log.head = e.version;
      log.index();

      info.last_update = log.head;
      info.last_complete = log.head;
    }

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(3U, log.log.size());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_EQ(log.head, info.last_update);
    EXPECT_EQ(log.head, info.last_complete);
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(dirty_info);
    EXPECT_FALSE(dirty_big_info);

    TestHandler h(remove_snap);
    rewind_divergent_log(newhead, info, &h,
                         dirty_info, dirty_big_info, false, pg_shard_t(), test_pool);

    EXPECT_TRUE(log.objects.count(divergent));
    EXPECT_TRUE(missing.is_missing(divergent_object));
    EXPECT_EQ(1U, log.objects.count(divergent_object));
    EXPECT_EQ(2U, log.log.size());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_EQ(newhead, info.last_update);
    EXPECT_EQ(newhead, info.last_complete);
    EXPECT_TRUE(is_dirty());
    EXPECT_TRUE(dirty_info);
    EXPECT_TRUE(dirty_big_info);
  }

  /*        +----------------+
            |  log           |
            +--------+-------+
            |        |object |
            |version | hash  |
            |        |       |
       tail > (1,1)  | NULL  |
            |        |       |
            | (1,4)  | NULL  < newhead
            |        |       |
       head > (1,5)  |  x9   |
            |        |       |
            +--------+-------+

  */
  {
    clear();

    pg_info_t info;
    list<hobject_t> remove_snap;
    bool dirty_info = false;
    bool dirty_big_info = false;

    hobject_t divergent_object;
    eversion_t divergent_version;
    eversion_t prior_version;
    eversion_t newhead;
    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      info.log_tail = log.tail = eversion_t(1, 1);
      newhead = eversion_t(1, 3);
      e.version = divergent_version = eversion_t(1, 5);
      e.soid.set_hash(0x9);
      divergent_object = e.soid;
      e.op = pg_log_entry_t::DELETE;
      e.prior_version = prior_version = eversion_t(0, 2);
      log.log.push_back(e);
      log.head = e.version;
    }

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(1U, log.log.size());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(dirty_info);
    EXPECT_FALSE(dirty_big_info);

    TestHandler h(remove_snap);
    rewind_divergent_log(newhead, info, &h,
                         dirty_info, dirty_big_info, false, pg_shard_t(), test_pool);

    EXPECT_TRUE(missing.is_missing(divergent_object));
    EXPECT_EQ(0U, log.objects.count(divergent_object));
    EXPECT_TRUE(log.empty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(is_dirty());
    EXPECT_TRUE(dirty_info);
    EXPECT_TRUE(dirty_big_info);
  }

  // Test for 13965
  {
    clear();

    list<hobject_t> remove_snap;
    pg_info_t info;
    info.log_tail = log.tail = eversion_t(1, 5);
    info.last_update = eversion_t(1, 6);
    bool dirty_info = false;
    bool dirty_big_info = false;

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();
      e.version = eversion_t(1, 5);
      e.soid.set_hash(0x9);
      add(e);
    }
    {
      pg_log_entry_t e;
      e.mark_unrollbackable();
      e.version = eversion_t(1, 6);
      e.soid.set_hash(0x10);
      add(e);
    }
    TestHandler h(remove_snap);
    roll_forward_to(eversion_t(1, 6), &info, &h);
    rewind_divergent_log(eversion_t(1, 5), info, &h,
                         dirty_info, dirty_big_info, false, pg_shard_t(), test_pool);
    pg_log_t log;
    reset_backfill_claim_log(log, &info, &h);
  }
}

TEST_F(PGLogTest, merge_old_entry) {
  // entries > last_backfill are silently ignored
  {
    clear();

    ObjectStore::Transaction t;
    pg_log_entry_t oe;
    oe.mark_unrollbackable();
    pg_info_t info;
    list<hobject_t> remove_snap;

    info.last_backfill = hobject_t();
    info.last_backfill.set_hash(100);
    oe.soid.set_hash(2);
    ASSERT_GT(oe.soid, info.last_backfill);

    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_FALSE(missing.have_missing());
    EXPECT_TRUE(log.empty());

    TestHandler h(remove_snap);
    merge_old_entry(t, oe, info, &h);

    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_FALSE(missing.have_missing());
    EXPECT_TRUE(log.empty());
  }

  // the new entry (from the logs) has a version that is higher than
  // the old entry (from the log entry given in argument) : do
  // nothing and return false
  {
    clear();

    ObjectStore::Transaction t;
    pg_info_t info;
    list<hobject_t> remove_snap;

    pg_log_entry_t ne;
    ne.mark_unrollbackable();
    ne.version = eversion_t(2,1);
    log.add(ne);

    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(1U, log.log.size());
    EXPECT_EQ(ne.version, log.log.front().version);

    // the newer entry ( from the logs ) can be DELETE
    {
      log.log.front().op = pg_log_entry_t::DELETE;
      pg_log_entry_t oe;
      oe.mark_unrollbackable();
      oe.version = eversion_t(1,1);

      TestHandler h(remove_snap);
      merge_old_entry(t, oe, info, &h);
    }

    // if the newer entry is not DELETE, the object must be in missing
    {
      pg_log_entry_t &ne = log.log.front();
      ne.op = pg_log_entry_t::MODIFY;
      missing.add_next_event(ne, pg_pool_t(), shard_id_t());
      pg_log_entry_t oe;
      oe.mark_unrollbackable();
      oe.version = eversion_t(1,1);

      TestHandler h(remove_snap);
      merge_old_entry(t, oe, info, &h);

      missing.rm(ne.soid, ne.version);
    }

    missing.flush();
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(1U, log.log.size());
    EXPECT_EQ(ne.version, log.log.front().version);

  }

  // the new entry (from the logs) has a version that is lower than
  // the old entry (from the log entry given in argument) and
  // old and new are delete : do nothing and return false
  {
    clear();

    ObjectStore::Transaction t;
    pg_log_entry_t oe;
    oe.mark_unrollbackable();
    pg_info_t info;
    list<hobject_t> remove_snap;

    pg_log_entry_t ne;
    ne.mark_unrollbackable();
    ne.version = eversion_t(1,1);
    ne.op = pg_log_entry_t::DELETE;
    log.add(ne);

    oe.version = eversion_t(2,1);
    oe.op = pg_log_entry_t::DELETE;

    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(1U, log.log.size());

    TestHandler h(remove_snap);
    merge_old_entry(t, oe, info, &h);

    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(1U, log.log.size());
  }

  // the new entry (from the logs) has a version that is lower than
  // the old entry (from the log entry given in argument) and
  // old is update and new is DELETE :
  // if the object is in missing, it is removed
  {
    clear();

    ObjectStore::Transaction t;
    pg_log_entry_t oe;
    oe.mark_unrollbackable();
    pg_info_t info;
    list<hobject_t> remove_snap;

    pg_log_entry_t ne;
    ne.mark_unrollbackable();
    ne.version = eversion_t(1,1);
    ne.op = pg_log_entry_t::DELETE;
    log.add(ne);

    oe.version = eversion_t(2,1);
    oe.op = pg_log_entry_t::MODIFY;
    missing.add_next_event(oe, pg_pool_t(), shard_id_t());

    missing.flush();
    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_TRUE(missing.is_missing(oe.soid));
    EXPECT_EQ(1U, log.log.size());

    TestHandler h(remove_snap);
    merge_old_entry(t, oe, info, &h);

    missing.flush();
    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.size() > 0);
    EXPECT_TRUE(t.empty());
    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(1U, log.log.size());
  }

  // there is no new entry (from the logs) and
  // the old entry (from the log entry given in argument) is not a CLONE and
  // the old entry prior_version is greater than the tail of the log :
  // do nothing and return false
  {
    clear();

    ObjectStore::Transaction t;
    pg_log_entry_t oe;
    oe.mark_unrollbackable();
    pg_info_t info;
    list<hobject_t> remove_snap;

    info.log_tail = eversion_t(1,1);
    oe.op = pg_log_entry_t::MODIFY;
    oe.prior_version = eversion_t(2,1);
    missing_add(oe.soid, oe.prior_version, eversion_t());

    missing.flush();
    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_TRUE(log.empty());

    TestHandler h(remove_snap);
    merge_old_entry(t, oe, info, &h);

    missing.flush();
    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_TRUE(log.empty());
  }

  // there is no new entry (from the logs) and
  // the old entry (from the log entry given in argument) is not a CLONE and
  // the old entry (from the log entry given in argument) is not a DELETE and
  // the old entry prior_version is lower than the tail of the log :
  //   add the old object to the remove_snap list and
  //   add the old object to divergent priors and
  //   add or update the prior_version of the object to missing and
  //   return false
  {
    clear();

    ObjectStore::Transaction t;
    pg_log_entry_t oe;
    oe.mark_unrollbackable();
    pg_info_t info;
    list<hobject_t> remove_snap;

    info.log_tail = eversion_t(2,1);
    oe.soid.set_hash(1);
    oe.op = pg_log_entry_t::MODIFY;
    oe.prior_version = eversion_t(1,1);

    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_FALSE(missing.have_missing());
    EXPECT_TRUE(log.empty());

    TestHandler h(remove_snap);
    merge_old_entry(t, oe, info, &h);

    EXPECT_TRUE(is_dirty());
    EXPECT_EQ(oe.soid, remove_snap.front());
    EXPECT_TRUE(t.empty());
    EXPECT_TRUE(missing.is_missing(oe.soid));
    EXPECT_TRUE(log.empty());
  }

  // there is no new entry (from the logs) and
  // the old entry (from the log entry given in argument) is not a CLONE and
  // the old entry (from the log entry given in argument) is a DELETE and
  // the old entry prior_version is lower than the tail of the log :
  //   add the old object to divergent priors and
  //   add or update the prior_version of the object to missing and
  //   return false
  {
    clear();

    ObjectStore::Transaction t;
    pg_log_entry_t oe;
    oe.mark_unrollbackable();
    pg_info_t info;
    list<hobject_t> remove_snap;

    info.log_tail = eversion_t(2,1);
    oe.soid.set_hash(1);
    oe.op = pg_log_entry_t::DELETE;
    oe.prior_version = eversion_t(1,1);

    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_FALSE(missing.have_missing());
    EXPECT_TRUE(log.empty());

    TestHandler h(remove_snap);
    merge_old_entry(t, oe, info, &h);

    EXPECT_TRUE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_TRUE(missing.is_missing(oe.soid));
    EXPECT_TRUE(log.empty());
  }


  // there is no new entry (from the logs) and
  // the old entry (from the log entry given in argument) is not a CLONE and
  // the old entry (from the log entry given in argument) is not a DELETE and
  // the old entry prior_version is eversion_t() :
  //   add the old object to the remove_snap list and
  //   remove the prior_version of the object from missing, if any and
  //   return false
  {
    clear();

    ObjectStore::Transaction t;
    pg_log_entry_t oe;
    oe.mark_unrollbackable();
    pg_info_t info;
    list<hobject_t> remove_snap;

    info.log_tail = eversion_t(10,1);
    oe.soid.set_hash(1);
    oe.op = pg_log_entry_t::MODIFY;
    oe.prior_version = eversion_t();

    missing.add(oe.soid, eversion_t(1,1), eversion_t(), false);

    missing.flush();
    EXPECT_FALSE(is_dirty());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(t.empty());
    EXPECT_TRUE(missing.is_missing(oe.soid));
    EXPECT_TRUE(log.empty());

    TestHandler h(remove_snap);
    merge_old_entry(t, oe, info, &h);

    missing.flush();
    EXPECT_FALSE(is_dirty());
    EXPECT_EQ(oe.soid, remove_snap.front());
    EXPECT_TRUE(t.empty());
    EXPECT_FALSE(missing.have_missing());
    EXPECT_TRUE(log.empty());
  }

}

TEST_F(PGLogTest, merge_log) {
  // head and tail match, last_backfill is set:
  // noop
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_shard_t fromosd;
    pg_info_t info;
    list<hobject_t> remove_snap;
    bool dirty_info = false;
    bool dirty_big_info = false;

    hobject_t last_backfill(object_t("oname"), string("key"), 1, 234, 1, "");
    info.last_backfill = last_backfill;
    eversion_t stat_version(10, 1);
    info.stats.version = stat_version;
    log.tail = olog.tail = eversion_t(1, 1);
    log.head = olog.head = eversion_t(2, 1);

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(0U, log.log.size());
    EXPECT_EQ(stat_version, info.stats.version);
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_EQ(last_backfill, info.last_backfill);
    EXPECT_TRUE(info.purged_snaps.empty());
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(dirty_info);
    EXPECT_FALSE(dirty_big_info);

    TestHandler h(remove_snap);
    merge_log(oinfo, std::move(olog), fromosd, info, pg_pool_t(), pg_shard_t(),
              &h, dirty_info, dirty_big_info, false);

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(0U, log.log.size());
    EXPECT_EQ(stat_version, info.stats.version);
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(info.purged_snaps.empty());
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(dirty_info);
    EXPECT_FALSE(dirty_big_info);
  }

  // head and tail match, last_backfill is not set: info.stats is
  // copied from oinfo.stats but info.stats.reported_* is guaranteed to
  // never be replaced by a lower version
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_shard_t fromosd;
    pg_info_t info;
    list<hobject_t> remove_snap;
    bool dirty_info = false;
    bool dirty_big_info = false;

    eversion_t stat_version(10, 1);
    oinfo.stats.version = stat_version;
    info.stats.reported_seq = 1;
    info.stats.reported_epoch = 10;
    oinfo.stats.reported_seq = 1;
    oinfo.stats.reported_epoch = 1;
    log.tail = olog.tail = eversion_t(1, 1);
    log.head = olog.head = eversion_t(2, 1);
    missing.may_include_deletes = false;

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(0U, log.log.size());
    EXPECT_EQ(eversion_t(), info.stats.version);
    EXPECT_EQ(1ull, info.stats.reported_seq);
    EXPECT_EQ(10u, info.stats.reported_epoch);
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(info.last_backfill.is_max());
    EXPECT_TRUE(info.purged_snaps.empty());
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(dirty_info);
    EXPECT_FALSE(dirty_big_info);

    TestHandler h(remove_snap);
    merge_log(oinfo, std::move(olog), fromosd, info, pg_pool_t(), pg_shard_t(),
              &h,dirty_info, dirty_big_info, false);

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(0U, log.log.size());
    EXPECT_EQ(stat_version, info.stats.version);
    EXPECT_EQ(1ull, info.stats.reported_seq);
    EXPECT_EQ(10u, info.stats.reported_epoch);
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(info.purged_snaps.empty());
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(dirty_info);
    EXPECT_FALSE(dirty_big_info);
  }

  /*         Before
            +--------------------------+
            |  log              olog   |
            +--------+-------+---------+
            |        |object |         |
            |version | hash  | version |
            |        |       |         |
            |        |  x5   |  (1,1)  < tail
            |        |       |         |
            |        |       |         |
       tail > (1,4)  |  x7   |         |
            |        |       |         |
            |        |       |         |
       head > (1,5)  |  x9   |  (1,5)  < head
            |        |       |         |
            |        |       |         |
            +--------+-------+---------+

             After
            +-----------------
            |  log           |
            +--------+-------+
            |        |object |
            |version | hash  |
            |        |       |
       tail > (1,1)  |  x5   |
            |        |       |
            |        |       |
            | (1,4)  |  x7   |
            |        |       |
            |        |       |
       head > (1,5)  |  x9   |
            |        |       |
            |        |       |
            +--------+-------+
  */
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_shard_t fromosd;
    pg_info_t info;
    list<hobject_t> remove_snap;
    bool dirty_info = false;
    bool dirty_big_info = false;
    missing.may_include_deletes = false;

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      e.version = eversion_t(1, 4);
      e.soid.set_hash(0x5);
      log.tail = e.version;
      log.log.push_back(e);
      e.version = eversion_t(1, 5);
      e.soid.set_hash(0x9);
      log.log.push_back(e);
      log.head = e.version;
      log.index();

      info.last_update = log.head;

      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x5);
      olog.tail = e.version;
      olog.log.push_back(e);
      e.version = eversion_t(1, 5);
      e.soid.set_hash(0x9);
      olog.log.push_back(e);
      olog.head = e.version;
    }

    hobject_t last_backfill(object_t("oname"), string("key"), 1, 234, 1, "");
    info.last_backfill = last_backfill;
    eversion_t stat_version(10, 1);
    info.stats.version = stat_version;

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(2U, log.log.size());
    EXPECT_EQ(stat_version, info.stats.version);
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_EQ(last_backfill, info.last_backfill);
    EXPECT_TRUE(info.purged_snaps.empty());
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(dirty_info);
    EXPECT_FALSE(dirty_big_info);

    TestHandler h(remove_snap);
    merge_log(oinfo, std::move(olog), fromosd, info, pg_pool_t(), pg_shard_t(),
              &h, dirty_info, dirty_big_info, false);

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(3U, log.log.size());
    EXPECT_EQ(stat_version, info.stats.version);
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_TRUE(info.purged_snaps.empty());
    EXPECT_TRUE(is_dirty());
    EXPECT_TRUE(dirty_info);
    EXPECT_TRUE(dirty_big_info);
  }

  /*        +--------------------------+
            |  log              olog   |
            +--------+-------+---------+
            |        |object |         |
            |version | hash  | version |
            |        |       |         |
       tail > (1,1)  |  x5   |  (1,1)  < tail
            |        |       |         |
            |        |       |         |
            | (1,2)  |  x3   |  (1,2)  < lower_bound
            |        |       |         |
            |        |       |         |
       head > (1,3)  |  x9   |         |
            | DELETE |       |         |
            |        |       |         |
            |        |  x9   |  (2,3)  |
            |        |       |  MODIFY |
            |        |       |         |
            |        |  x7   |  (2,4)  < head
            |        |       |  DELETE |
            +--------+-------+---------+

      The log entry (1,3) deletes the object x9 but the olog entry (2,3) modifies
      it and is authoritative : the log entry (1,3) is divergent.

  */
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_shard_t fromosd;
    pg_info_t info;
    list<hobject_t> remove_snap;
    bool dirty_info = false;
    bool dirty_big_info = false;

    hobject_t divergent_object;
    missing.may_include_deletes = true;

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x5);
      log.tail = e.version;
      log.log.push_back(e);
      e.version = eversion_t(1, 2);
      e.soid.set_hash(0x3);
      log.log.push_back(e);
      e.version = eversion_t(1,3);
      e.soid.set_hash(0x9);
      divergent_object = e.soid;
      e.op = pg_log_entry_t::DELETE;
      log.log.push_back(e);
      log.head = e.version;
      log.index();

      info.last_update = log.head;

      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x5);
      olog.tail = e.version;
      olog.log.push_back(e);
      e.version = eversion_t(1, 2);
      e.soid.set_hash(0x3);
      olog.log.push_back(e);
      e.version = eversion_t(2, 3);
      e.soid.set_hash(0x9);
      e.op = pg_log_entry_t::MODIFY;
      olog.log.push_back(e);
      e.version = eversion_t(2, 4);
      e.soid.set_hash(0x7);
      e.op = pg_log_entry_t::DELETE;
      olog.log.push_back(e);
      olog.head = e.version;
    }

    snapid_t purged_snap(1);
    {
      oinfo.last_update = olog.head;
      oinfo.purged_snaps.insert(purged_snap);
    }

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(1U, log.objects.count(divergent_object));
    EXPECT_EQ(3U, log.log.size());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_EQ(log.head, info.last_update);
    EXPECT_TRUE(info.purged_snaps.empty());
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(dirty_info);
    EXPECT_FALSE(dirty_big_info);

    TestHandler h(remove_snap);
    merge_log(oinfo, std::move(olog), fromosd, info, pg_pool_t(), pg_shard_t(),
              &h, dirty_info, dirty_big_info, false);

    /* When the divergent entry is a DELETE and the authoritative
       entry is a MODIFY, the object will be added to missing : it is
       a verifiable side effect proving the entry was identified
       to be divergent.
    */
    EXPECT_TRUE(missing.is_missing(divergent_object));
    EXPECT_EQ(1U, log.objects.count(divergent_object));
    EXPECT_EQ(4U, log.log.size());
    /* DELETE entries from olog that are appended to the hed of the
       log, and the divergent version of the object is removed (added
       to remove_snap)
     */
    EXPECT_EQ(0x9U, remove_snap.front().get_hash());
    EXPECT_EQ(log.head, info.last_update);
    EXPECT_TRUE(info.purged_snaps.contains(purged_snap));
    EXPECT_TRUE(is_dirty());
    EXPECT_TRUE(dirty_info);
    EXPECT_TRUE(dirty_big_info);
  }

  /*        +--------------------------+
            |  log              olog   |
            +--------+-------+---------+
            |        |object |         |
            |version | hash  | version |
            |        |       |         |
       tail > (1,1)  |  x5   |  (1,1)  < tail
            |        |       |         |
            |        |       |         |
            | (1,2)  |  x3   |  (1,2)  < lower_bound
            |        |       |         |
            |        |       |         |
       head > (1,3)  |  x9   |         |
            | DELETE |       |         |
            |        |       |         |
            |        |  x9   |  (2,3)  |
            |        |       |  MODIFY |
            |        |       |         |
            |        |  x7   |  (2,4)  < head
            |        |       |  DELETE |
            +--------+-------+---------+

      The log entry (1,3) deletes the object x9 but the olog entry (2,3) modifies
      it and is authoritative : the log entry (1,3) is divergent.

  */
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_shard_t fromosd;
    pg_info_t info;
    list<hobject_t> remove_snap;
    bool dirty_info = false;
    bool dirty_big_info = false;

    hobject_t divergent_object;

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x5);
      log.tail = e.version;
      log.log.push_back(e);
      e.version = eversion_t(1, 2);
      e.soid.set_hash(0x3);
      log.log.push_back(e);
      e.version = eversion_t(1,3);
      e.soid.set_hash(0x9);
      divergent_object = e.soid;
      e.op = pg_log_entry_t::DELETE;
      log.log.push_back(e);
      log.head = e.version;
      log.index();

      info.last_update = log.head;

      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x5);
      olog.tail = e.version;
      olog.log.push_back(e);
      e.version = eversion_t(1, 2);
      e.soid.set_hash(0x3);
      olog.log.push_back(e);
      e.version = eversion_t(2, 3);
      e.soid.set_hash(0x9);
      e.op = pg_log_entry_t::MODIFY;
      olog.log.push_back(e);
      e.version = eversion_t(2, 4);
      e.soid.set_hash(0x7);
      e.op = pg_log_entry_t::DELETE;
      olog.log.push_back(e);
      olog.head = e.version;
    }

    snapid_t purged_snap(1);
    {
      oinfo.last_update = olog.head;
      oinfo.purged_snaps.insert(purged_snap);
    }

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(1U, log.objects.count(divergent_object));
    EXPECT_EQ(3U, log.log.size());
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_EQ(log.head, info.last_update);
    EXPECT_TRUE(info.purged_snaps.empty());
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(dirty_info);
    EXPECT_FALSE(dirty_big_info);

    TestHandler h(remove_snap);
    missing.may_include_deletes = false;
    merge_log(oinfo, std::move(olog), fromosd, info, pg_pool_t(), pg_shard_t(),
              &h, dirty_info, dirty_big_info, false);

    /* When the divergent entry is a DELETE and the authoritative
       entry is a MODIFY, the object will be added to missing : it is
       a verifiable side effect proving the entry was identified
       to be divergent.
    */
    EXPECT_TRUE(missing.is_missing(divergent_object));
    EXPECT_EQ(1U, log.objects.count(divergent_object));
    EXPECT_EQ(4U, log.log.size());
    /* DELETE entries from olog that are appended to the hed of the
       log, and the divergent version of the object is removed (added
       to remove_snap). When peering handles deletes, it is the earlier
       version that is in the removed list.
     */
    EXPECT_EQ(0x7U, remove_snap.front().get_hash());
    EXPECT_EQ(log.head, info.last_update);
    EXPECT_TRUE(info.purged_snaps.contains(purged_snap));
    EXPECT_TRUE(is_dirty());
    EXPECT_TRUE(dirty_info);
    EXPECT_TRUE(dirty_big_info);
  }

  /*        +--------------------------+
            |  log              olog   |
            +--------+-------+---------+
            |        |object |         |
            |version | hash  | version |
            |        |       |         |
       tail > (1,1)  |  x5   |  (1,1)  < tail
            |        |       |         |
            |        |       |         |
            | (1,4)  |  x7   |  (1,4)  < head
            |        |       |         |
            |        |       |         |
       head > (1,5)  |  x9   |         |
            |        |       |         |
            |        |       |         |
            +--------+-------+---------+

      The head of the log entry (1,5) is divergent because it is greater than the
      head of olog.

  */
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_shard_t fromosd;
    pg_info_t info;
    list<hobject_t> remove_snap;
    bool dirty_info = false;
    bool dirty_big_info = false;

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x5);
      log.tail = e.version;
      log.log.push_back(e);
      e.version = eversion_t(1, 4);
      e.soid.set_hash(0x7);
      log.log.push_back(e);
      e.version = eversion_t(1, 5);
      e.soid.set_hash(0x9);
      log.log.push_back(e);
      log.head = e.version;
      log.index();

      info.last_update = log.head;

      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x5);
      olog.tail = e.version;
      olog.log.push_back(e);
      e.version = eversion_t(1, 4);
      e.soid.set_hash(0x7);
      olog.log.push_back(e);
      olog.head = e.version;
    }

    hobject_t last_backfill(object_t("oname"), string("key"), 1, 234, 1, "");
    info.last_backfill = last_backfill;
    eversion_t stat_version(10, 1);
    info.stats.version = stat_version;

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(3U, log.log.size());
    EXPECT_EQ(stat_version, info.stats.version);
    EXPECT_TRUE(remove_snap.empty());
    EXPECT_EQ(last_backfill, info.last_backfill);
    EXPECT_TRUE(info.purged_snaps.empty());
    EXPECT_FALSE(is_dirty());
    EXPECT_FALSE(dirty_info);
    EXPECT_FALSE(dirty_big_info);

    TestHandler h(remove_snap);
    missing.may_include_deletes = false;
    merge_log(oinfo, std::move(olog), fromosd, info, pg_pool_t(), pg_shard_t(),
              &h, dirty_info, dirty_big_info, false);

    EXPECT_FALSE(missing.have_missing());
    EXPECT_EQ(2U, log.log.size());
    EXPECT_EQ(stat_version, info.stats.version);
    EXPECT_EQ(0x9U, remove_snap.front().get_hash());
    EXPECT_TRUE(info.purged_snaps.empty());
    EXPECT_TRUE(is_dirty());
    EXPECT_TRUE(dirty_info);
    EXPECT_TRUE(dirty_big_info);
  }

}

TEST_F(PGLogTest, proc_replica_log) {
  // empty log : no side effect
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_missing_t omissing;
    pg_shard_t from;

    eversion_t last_update(1, 1);
    log.head = olog.head = oinfo.last_update = last_update;
    eversion_t last_complete(1, 1);
    oinfo.last_complete = last_complete;

    EXPECT_FALSE(omissing.have_missing());
    EXPECT_EQ(last_update, oinfo.last_update);
    EXPECT_EQ(last_complete, oinfo.last_complete);

    missing.may_include_deletes = false;
    proc_replica_log(oinfo, olog, omissing, from,
      pg_shard_t(0, shard_id_t(1)), false, test_pool);

    EXPECT_FALSE(omissing.have_missing());
    EXPECT_EQ(last_update, oinfo.last_update);
    EXPECT_EQ(last_update, oinfo.last_complete);
  }

  /*        +--------------------------+
            |  log              olog   |
            +--------+-------+---------+
            |        |object |         |
            |version | hash  | version |
            |        |       |         |
            |        |  x3   |  (1,1)  < tail
            |        |       |         |
            |        |       |         |
       tail > (1,2)  |  x5   |         |
            |        |       |         |
            |        |       |         |
       head > (1,3)  |  x9   |         |
            | DELETE |       |         |
            |        |       |         |
            |        |  x9   |  (2,3)  < head
            |        |       |  DELETE |
            |        |       |         |
            +--------+-------+---------+

      The log entry (1,3) deletes the object x9 and the olog entry
      (2,3) also deletes it : do nothing. The olog tail is ignored
      because it is before the log tail.

  */
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_missing_t omissing;
    pg_shard_t from;

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      e.version = eversion_t(1, 2);
      e.soid.set_hash(0x5);
      log.tail = e.version;
      log.log.push_back(e);
      e.version = eversion_t(1, 3);
      e.soid.set_hash(0x9);
      e.op = pg_log_entry_t::DELETE;
      log.log.push_back(e);
      log.head = e.version;
      log.index();

      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x3);
      olog.tail = e.version;
      olog.log.push_back(e);
      e.version = eversion_t(2, 3);
      e.soid.set_hash(0x9);
      e.op = pg_log_entry_t::DELETE;
      olog.log.push_back(e);
      olog.head = e.version;

      oinfo.last_update = olog.head;
      oinfo.last_complete = olog.head;
    }

    EXPECT_FALSE(omissing.have_missing());
    EXPECT_EQ(olog.head, oinfo.last_update);
    EXPECT_EQ(olog.head, oinfo.last_complete);

    missing.may_include_deletes = false;
    proc_replica_log(oinfo, olog, omissing, from,
      pg_shard_t(0, shard_id_t(1)), false, test_pool);

    EXPECT_FALSE(omissing.have_missing());
  }

 {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_missing_t omissing;
    pg_shard_t from;

    hobject_t divergent_object;

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      {
	e.soid = divergent_object;
	e.soid.set_hash(0x1);
	e.version = eversion_t(1, 1);
	log.tail = e.version;
	log.log.push_back(e);

	e.soid = divergent_object;
	e.prior_version = eversion_t(1, 1);
	e.version = eversion_t(1, 2);
	log.tail = e.version;
	log.log.push_back(e);

	e.soid.set_hash(0x3);
	e.version = eversion_t(1, 4);
	log.log.push_back(e);

	e.soid.set_hash(0x7);
	e.version = eversion_t(1, 5);
	log.log.push_back(e);

	e.soid.set_hash(0x8);
	e.version = eversion_t(1, 6);
	log.log.push_back(e);

	e.soid.set_hash(0x9);
	e.op = pg_log_entry_t::DELETE;
	e.version = eversion_t(2, 7);
	log.log.push_back(e);

	e.soid.set_hash(0xa);
	e.version = eversion_t(2, 8);
	log.head = e.version;
	log.log.push_back(e);
      }
      log.index();

      {
	e.soid = divergent_object;
	e.soid.set_hash(0x1);
	e.version = eversion_t(1, 1);
	olog.tail = e.version;
	olog.log.push_back(e);

	e.soid = divergent_object;
	e.prior_version = eversion_t(1, 1);
	e.version = eversion_t(1, 2);
	olog.log.push_back(e);

	e.prior_version = eversion_t(0, 0);
	e.soid.set_hash(0x3);
	e.version = eversion_t(1, 4);
	olog.log.push_back(e);

	e.soid.set_hash(0x7);
	e.version = eversion_t(1, 5);
	olog.log.push_back(e);

	e.soid.set_hash(0x8);
	e.version = eversion_t(1, 6);
	olog.log.push_back(e);

	e.soid.set_hash(0x9); // should not be added to missing, create
	e.op = pg_log_entry_t::MODIFY;
	e.version = eversion_t(1, 7);
	olog.log.push_back(e);

	e.soid = divergent_object; // should be added to missing at 1,2
	e.op = pg_log_entry_t::MODIFY;
	e.version = eversion_t(1, 8);
	e.prior_version = eversion_t(1, 2);
	olog.log.push_back(e);
	olog.head = e.version;
      }
      oinfo.last_update = olog.head;
      oinfo.last_complete = olog.head;
    }

    EXPECT_FALSE(omissing.have_missing());
    EXPECT_EQ(olog.head, oinfo.last_update);
    EXPECT_EQ(olog.head, oinfo.last_complete);

    missing.may_include_deletes = false;
    proc_replica_log(oinfo, olog, omissing, from,
      pg_shard_t(0, shard_id_t(1)), false, test_pool);

    EXPECT_TRUE(omissing.have_missing());
    EXPECT_TRUE(omissing.is_missing(divergent_object));
    EXPECT_EQ(eversion_t(1, 2), omissing.get_items().at(divergent_object).need);
    EXPECT_EQ(eversion_t(1, 6), oinfo.last_update);
    EXPECT_EQ(eversion_t(1, 1), oinfo.last_complete);
  }

  /*        +--------------------------+
            |  olog              log   |
            +--------+-------+---------+
            |        |object |         |
            |version | hash  | version |
            |        |       |         |
       tail > (1,1)  |  x9   |  (1,1)  < tail
            |        |       |         |
            |        |       |         |
            | (1,2)  |  x3   |  (1,2)  |
            |        |       |         |
            |        |       |         |
       head > (1,3)  |  x9   |         |
            | DELETE |       |         |
            |        |       |         |
            |        |  x9   |  (2,3)  < head
            |        |       |  DELETE |
            |        |       |         |
            +--------+-------+---------+

      The log entry (1,3) deletes the object x9 and the olog entry
      (2,3) also deletes it : do nothing.

  */
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_missing_t omissing;
    pg_shard_t from;

    eversion_t last_update(1, 2);
    hobject_t divergent_object;
    divergent_object.set_hash(0x9);

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      e.version = eversion_t(1, 1);
      e.soid = divergent_object;
      log.tail = e.version;
      log.log.push_back(e);
      e.version = last_update;
      e.soid.set_hash(0x3);
      log.log.push_back(e);
      e.version = eversion_t(2, 3);
      e.prior_version = eversion_t(1, 1);
      e.soid = divergent_object;
      e.op = pg_log_entry_t::DELETE;
      log.log.push_back(e);
      log.head = e.version;
      log.index();

      e.version = eversion_t(1, 1);
      e.soid = divergent_object;
      olog.tail = e.version;
      olog.log.push_back(e);
      e.version = last_update;
      e.soid.set_hash(0x3);
      olog.log.push_back(e);
      e.version = eversion_t(1, 3);
      e.prior_version = eversion_t(1, 1);
      e.soid = divergent_object;
      e.op = pg_log_entry_t::DELETE;
      olog.log.push_back(e);
      olog.head = e.version;

      oinfo.last_update = olog.head;
      oinfo.last_complete = olog.head;
    }

    EXPECT_FALSE(omissing.have_missing());
    EXPECT_EQ(olog.head, oinfo.last_update);
    EXPECT_EQ(olog.head, oinfo.last_complete);

    missing.may_include_deletes = false;
    proc_replica_log(oinfo, olog, omissing, from,
      pg_shard_t(0, shard_id_t(1)), false, test_pool);

    EXPECT_TRUE(omissing.have_missing());
    EXPECT_TRUE(omissing.is_missing(divergent_object));
    EXPECT_EQ(omissing.get_items().at(divergent_object).have, eversion_t(0, 0));
    EXPECT_EQ(omissing.get_items().at(divergent_object).need, eversion_t(1, 1));
    EXPECT_EQ(last_update, oinfo.last_update);
  }

  /*        +--------------------------+
            |  olog              log   |
            +--------+-------+---------+
            |        |object |         |
            |version | hash  | version |
            |        |       |         |
       tail > (1,1)  |  x9   |  (1,1)  < tail
            |        |       |         |
            |        |       |         |
            | (1,2)  |  x3   |  (1,2)  |
            |        |       |         |
            |        |       |         |
       head > (1,3)  |  x9   |         |
            | MODIFY |       |         |
            |        |       |         |
            |        |  x9   |  (2,3)  < head
            |        |       |  DELETE |
            |        |       |         |
            +--------+-------+---------+

      The log entry (2,3) deletes the object x9 but the olog entry
      (1,3) modifies it : remove it from omissing.

  */
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_missing_t omissing;
    pg_shard_t from;

    eversion_t last_update(1, 2);
    hobject_t divergent_object;

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      e.version = eversion_t(1, 1);
      e.soid = divergent_object;
      log.tail = e.version;
      log.log.push_back(e);
      e.version = last_update;
      e.soid.set_hash(0x3);
      log.log.push_back(e);
      e.version = eversion_t(2, 3);
      e.prior_version = eversion_t(1, 1);
      e.soid = divergent_object;
      e.op = pg_log_entry_t::DELETE;
      log.log.push_back(e);
      log.head = e.version;
      log.index();

      e.version = eversion_t(1, 1);
      e.soid = divergent_object;
      olog.tail = e.version;
      olog.log.push_back(e);
      e.version = last_update;
      e.soid.set_hash(0x3);
      olog.log.push_back(e);
      e.version = eversion_t(1, 3);
      e.prior_version = eversion_t(1, 1);
      e.soid = divergent_object;
      divergent_object = e.soid;
      omissing.add(divergent_object, e.version, eversion_t(), false);
      e.op = pg_log_entry_t::MODIFY;
      olog.log.push_back(e);
      olog.head = e.version;

      oinfo.last_update = olog.head;
      oinfo.last_complete = olog.head;
    }

    EXPECT_TRUE(omissing.have_missing());
    EXPECT_TRUE(omissing.is_missing(divergent_object));
    EXPECT_EQ(eversion_t(1, 3), omissing.get_items().at(divergent_object).need);
    EXPECT_EQ(olog.head, oinfo.last_update);
    EXPECT_EQ(olog.head, oinfo.last_complete);

    missing.may_include_deletes = false;
    proc_replica_log(oinfo, olog, omissing, from,
      pg_shard_t(0, shard_id_t(1)), false, test_pool);

    EXPECT_TRUE(omissing.have_missing());
    EXPECT_TRUE(omissing.is_missing(divergent_object));
    EXPECT_EQ(omissing.get_items().at(divergent_object).have, eversion_t(0, 0));
    EXPECT_EQ(omissing.get_items().at(divergent_object).need, eversion_t(1, 1));
    EXPECT_EQ(last_update, oinfo.last_update);
  }

  /*        +--------------------------+
            |  log              olog   |
            +--------+-------+---------+
            |        |object |         |
            |version | hash  | version |
            |        |       |         |
       tail > (1,1)  |  x9   |  (1,1)  < tail
            |        |       |         |
            |        |       |         |
            | (1,2)  |  x3   |  (1,2)  |
            |        |       |         |
            |        |       |         |
            |        |  x9   |  (1,3)  < head
            |        |       |  MODIFY |
            |        |       |         |
       head > (2,3)  |  x9   |         |
            | DELETE |       |         |
            |        |       |         |
            +--------+-------+---------+

      The log entry (2,3) deletes the object x9 but the olog entry
      (1,3) modifies it : proc_replica_log should adjust missing to
      1,1 for that object until add_next_event in PG::activate processes
      the delete.
  */
  {
    clear();

    pg_log_t olog;
    pg_info_t oinfo;
    pg_missing_t omissing;
    pg_shard_t from;

    eversion_t last_update(1, 2);
    hobject_t divergent_object;
    eversion_t new_version(2, 3);
    eversion_t divergent_version(1, 3);

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();

      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x9);
      log.tail = e.version;
      log.log.push_back(e);
      e.version = last_update;
      e.soid.set_hash(0x3);
      log.log.push_back(e);
      e.version = new_version;
      e.prior_version = eversion_t(1, 1);
      e.soid.set_hash(0x9);
      e.op = pg_log_entry_t::DELETE;
      log.log.push_back(e);
      log.head = e.version;
      log.index();

      e.op = pg_log_entry_t::MODIFY;
      e.version = eversion_t(1, 1);
      e.soid.set_hash(0x9);
      olog.tail = e.version;
      olog.log.push_back(e);
      e.version = last_update;
      e.soid.set_hash(0x3);
      olog.log.push_back(e);
      e.version = divergent_version;
      e.prior_version = eversion_t(1, 1);
      e.soid.set_hash(0x9);
      divergent_object = e.soid;
      omissing.add(divergent_object, e.version, eversion_t(), false);
      e.op = pg_log_entry_t::MODIFY;
      olog.log.push_back(e);
      olog.head = e.version;

      oinfo.last_update = olog.head;
      oinfo.last_complete = olog.head;
    }

    EXPECT_TRUE(omissing.have_missing());
    EXPECT_TRUE(omissing.is_missing(divergent_object));
    EXPECT_EQ(divergent_version, omissing.get_items().at(divergent_object).need);
    EXPECT_EQ(olog.head, oinfo.last_update);
    EXPECT_EQ(olog.head, oinfo.last_complete);

    missing.may_include_deletes = false;
    proc_replica_log(oinfo, olog, omissing, from,
      pg_shard_t(0, shard_id_t(1)), false, test_pool);

    EXPECT_TRUE(omissing.have_missing());
    EXPECT_TRUE(omissing.get_items().begin()->second.need == eversion_t(1, 1));
    EXPECT_EQ(last_update, oinfo.last_update);
    EXPECT_EQ(eversion_t(0, 0), oinfo.last_complete);
  }

}

TEST_F(PGLogTest, merge_log_1) {
  TestCase t;
  t.base.push_back(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.div.push_back(mk_ple_mod(mk_obj(1), mk_evt(10, 101), mk_evt(10, 100)));

  t.final.add(mk_obj(1), mk_evt(10, 100), mk_evt(0, 0), false);

  t.toremove.insert(mk_obj(1));

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_2) {
  TestCase t;
  t.base.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.div.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 101), mk_evt(10, 100)));
  t.div.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 102), mk_evt(10, 101)));

  t.torollback.insert(
    t.torollback.begin(), t.div.rbegin(), t.div.rend());

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_3) {
  TestCase t;
  t.base.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.div.push_back(mk_ple_mod(mk_obj(1), mk_evt(10, 101), mk_evt(10, 100)));
  t.div.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 102), mk_evt(10, 101)));

  t.final.add(mk_obj(1), mk_evt(10, 100), mk_evt(0, 0), false);

  t.toremove.insert(mk_obj(1));

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_4) {
  TestCase t;
  t.base.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.div.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 101), mk_evt(10, 100)));
  t.div.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 102), mk_evt(10, 101)));

  t.init.add(mk_obj(1), mk_evt(10, 102), mk_evt(0, 0), false);
  t.final.add(mk_obj(1), mk_evt(10, 100), mk_evt(0, 0), false);

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_5) {
  TestCase t;
  t.base.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.div.push_back(mk_ple_mod(mk_obj(1), mk_evt(10, 101), mk_evt(10, 100)));
  t.div.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 102), mk_evt(10, 101)));

  t.auth.push_back(mk_ple_mod(mk_obj(1), mk_evt(11, 101), mk_evt(10, 100)));

  t.final.add(mk_obj(1), mk_evt(11, 101), mk_evt(0, 0), false);

  t.toremove.insert(mk_obj(1));

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_6) {
  TestCase t;
  t.base.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.auth.push_back(mk_ple_mod(mk_obj(1), mk_evt(11, 101), mk_evt(10, 100)));

  t.final.add(mk_obj(1), mk_evt(11, 101), mk_evt(10, 100), false);

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_7) {
  TestCase t;
  t.base.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.auth.push_back(mk_ple_mod(mk_obj(1), mk_evt(11, 101), mk_evt(10, 100)));

  t.init.add(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80), false);
  t.final.add(mk_obj(1), mk_evt(11, 101), mk_evt(8, 80), false);

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_8) {
  TestCase t;
  t.base.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.auth.push_back(mk_ple_dt(mk_obj(1), mk_evt(11, 101), mk_evt(10, 100)));

  t.init.add(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80), false);
  t.final.add(mk_obj(1), mk_evt(11, 101), mk_evt(8, 80), true);

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_9) {
  TestCase t;
  t.base.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.auth.push_back(mk_ple_dt(mk_obj(1), mk_evt(11, 101), mk_evt(10, 100)));

  t.init.add(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80), false);
  t.toremove.insert(mk_obj(1));
  t.deletes_during_peering = true;

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_10) {
  TestCase t;
  t.base.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.auth.push_back(mk_ple_ldt(mk_obj(1), mk_evt(11, 101), mk_evt(10, 100)));

  t.init.add(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80), false);
  t.final.add(mk_obj(1), mk_evt(11, 101), mk_evt(8, 80), true);

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_prior_version_have) {
  TestCase t;
  t.base.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 80)));

  t.div.push_back(mk_ple_mod(mk_obj(1), mk_evt(10, 101), mk_evt(10, 100)));

  t.init.add(mk_obj(1), mk_evt(10, 101), mk_evt(10, 100), false);

  t.setup();
  run_test_case(t);
}

TEST_F(PGLogTest, merge_log_split_missing_entries_at_head) {
  TestCase t;
  t.auth.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(10, 100), mk_evt(8, 70)));
  t.auth.push_back(mk_ple_mod_rb(mk_obj(1), mk_evt(15, 150), mk_evt(10, 100)));

  t.div.push_back(mk_ple_mod(mk_obj(1), mk_evt(8, 70), mk_evt(8, 65)));

  t.setup();
  t.set_div_bounds(mk_evt(9, 79), mk_evt(8, 69));
  t.set_auth_bounds(mk_evt(15, 160), mk_evt(9, 77));
  t.final.add(mk_obj(1), mk_evt(15, 150), mk_evt(8, 70), false);
  run_test_case(t);
}

TEST_F(PGLogTest, olog_tail_gt_log_tail_split) {
  TestCase t;
  t.auth.push_back(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(8, 70)));
  t.auth.push_back(mk_ple_mod(mk_obj(1), mk_evt(15, 150), mk_evt(10, 100)));
  t.auth.push_back(mk_ple_mod(mk_obj(1), mk_evt(15, 155), mk_evt(15, 150)));

  t.setup();
  t.set_div_bounds(mk_evt(15, 153), mk_evt(15, 151));
  t.set_auth_bounds(mk_evt(15, 156), mk_evt(10, 99));
  t.final.add(mk_obj(1), mk_evt(15, 155), mk_evt(15, 150), false);
  run_test_case(t);
}

TEST_F(PGLogTest, olog_tail_gt_log_tail_split2) {
  TestCase t;
  t.auth.push_back(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(8, 70)));
  t.auth.push_back(mk_ple_mod(mk_obj(1), mk_evt(15, 150), mk_evt(10, 100)));
  t.auth.push_back(mk_ple_mod(mk_obj(1), mk_evt(16, 155), mk_evt(15, 150)));
  t.div.push_back(mk_ple_mod(mk_obj(1), mk_evt(15, 153), mk_evt(15, 150)));

  t.setup();
  t.set_div_bounds(mk_evt(15, 153), mk_evt(15, 151));
  t.set_auth_bounds(mk_evt(16, 156), mk_evt(10, 99));
  t.final.add(mk_obj(1), mk_evt(16, 155), mk_evt(0, 0), false);
  t.toremove.insert(mk_obj(1));
  run_test_case(t);
}

TEST_F(PGLogTest, filter_log_1) {
  {
    clear();

    int osd_id = 1;
    epoch_t epoch = 40;
    int64_t pool_id = 1;
    int bits = 2;
    int max_osd = 4;
    int pg_num = max_osd << bits;
    int num_objects = 1000;
    int num_internal = 10;

    // Set up splitting map
    std::unique_ptr<OSDMap> osdmap(new OSDMap);
    uuid_d test_uuid;
    test_uuid.generate_random();
    osdmap->build_simple_with_pool(g_ceph_context, epoch, test_uuid, max_osd, bits, bits);
    osdmap->set_state(osd_id, CEPH_OSD_EXISTS);

    const string hit_set_namespace("internal");

    {
      pg_log_entry_t e;
      e.mark_unrollbackable();
      e.op = pg_log_entry_t::MODIFY;
      e.soid.pool = pool_id;

      uuid_d uuid_name;
      int i;
      for (i = 1; i <= num_objects; ++i) {
        e.version = eversion_t(epoch, i);
        // Use this to generate random file names
        uuid_name.generate_random();
        ostringstream name;
        name << uuid_name;
        e.soid.oid.name = name.str();
	// First has no namespace
        if (i != 1) {
           // num_internal have the internal namspace
          if (i <= num_internal + 1) {
            e.soid.nspace = hit_set_namespace;
          } else { // rest have different namespaces
            ostringstream ns;
            ns << "ns" << i;
            e.soid.nspace = ns.str();
          }
        }
        log.log.push_back(e);
        if (i == 1)
          log.tail = e.version;
      }
      log.head = e.version;
      log.index();
    }

    spg_t pgid(pg_t(2, pool_id), shard_id_t::NO_SHARD);

    // See if we created the right number of entries
    int total = log.log.size();
    ASSERT_EQ(total, num_objects);

    // Some should be removed
    {
      pg_log_t filtered, reject;
      pg_log_t::filter_log(
	pgid, *osdmap, hit_set_namespace, log, filtered, reject);
      log = IndexedLog(filtered);
    }
    EXPECT_LE(log.log.size(), (size_t)total);

    // If we filter a second time, there should be the same total
    total = log.log.size();
    {
      pg_log_t filtered, reject;
      pg_log_t::filter_log(
	pgid, *osdmap, hit_set_namespace, log, filtered, reject);
      log = IndexedLog(filtered);
    }
    EXPECT_EQ(log.log.size(), (size_t)total);

    // Increase pg_num as if there would be a split
    int new_pg_num = pg_num * 16;
    OSDMap::Incremental inc(epoch + 1);
    inc.fsid = test_uuid;
    const pg_pool_t *pool = osdmap->get_pg_pool(pool_id);
    pg_pool_t newpool;
    newpool = *pool;
    newpool.set_pg_num(new_pg_num);
    newpool.set_pgp_num(new_pg_num);
    inc.new_pools[pool_id] = newpool;
    int ret = osdmap->apply_incremental(inc);
    ASSERT_EQ(ret, 0);

    // We should have fewer entries after a filter
    {
      pg_log_t filtered, reject;
      pg_log_t::filter_log(
	pgid, *osdmap, hit_set_namespace, log, filtered, reject);
      log = IndexedLog(filtered);
    }
    EXPECT_LE(log.log.size(), (size_t)total);

    // Make sure all internal entries are retained
    int count = 0;
    for (list<pg_log_entry_t>::iterator i = log.log.begin();
         i != log.log.end(); ++i) {
      if (i->soid.nspace == hit_set_namespace) count++;
    }
    EXPECT_EQ(count, num_internal);
  }
}

TEST_F(PGLogTest, get_request) {
  clear();

  // make sure writes, deletes, and errors are found
  vector<pg_log_entry_t> entries;
  hobject_t oid(object_t("objname"), "key", 123, 456, 0, "");
  entries.push_back(
    pg_log_entry_t(pg_log_entry_t::ERROR, oid, eversion_t(6,2), eversion_t(3,4),
		   1, osd_reqid_t(entity_name_t::CLIENT(777), 8, 1),
		   utime_t(0,1), -ENOENT));
  entries.push_back(
    pg_log_entry_t(pg_log_entry_t::MODIFY, oid, eversion_t(6,3), eversion_t(3,4),
		   2, osd_reqid_t(entity_name_t::CLIENT(777), 8, 2),
		   utime_t(1,2), 0));
  entries.push_back(
    pg_log_entry_t(pg_log_entry_t::DELETE, oid, eversion_t(7,4), eversion_t(7,4),
		   3, osd_reqid_t(entity_name_t::CLIENT(777), 8, 3),
		   utime_t(10,2), 0));
  entries.push_back(
    pg_log_entry_t(pg_log_entry_t::ERROR, oid, eversion_t(7,5), eversion_t(7,4),
		   3, osd_reqid_t(entity_name_t::CLIENT(777), 8, 4),
		   utime_t(20,1), -ENOENT));

  for (auto &entry : entries) {
    log.add(entry);
  }

  for (auto &entry : entries) {
    eversion_t replay_version;
    version_t user_version;
    int return_code = 0;
    vector<pg_log_op_return_item_t> op_returns;
    bool got = log.get_request(
      entry.reqid, &replay_version, &user_version, &return_code, &op_returns);
    EXPECT_TRUE(got);
    EXPECT_EQ(entry.return_code, return_code);
    EXPECT_EQ(entry.version, replay_version);
    EXPECT_EQ(entry.user_version, user_version);
  }
}

TEST_F(PGLogTest, ErrorNotIndexedByObject) {
  clear();

  // make sure writes, deletes, and errors are found
  hobject_t oid(object_t("objname"), "key", 123, 456, 0, "");
  log.add(
    pg_log_entry_t(pg_log_entry_t::ERROR, oid, eversion_t(6,2), eversion_t(3,4),
		   1, osd_reqid_t(entity_name_t::CLIENT(777), 8, 1),
		   utime_t(0,1), -ENOENT));

  EXPECT_FALSE(log.logged_object(oid));

  pg_log_entry_t modify(pg_log_entry_t::MODIFY, oid, eversion_t(6,3),
			eversion_t(3,4), 2,
			osd_reqid_t(entity_name_t::CLIENT(777), 8, 2),
			utime_t(1,2), 0);
  log.add(modify);

  EXPECT_TRUE(log.logged_object(oid));
  pg_log_entry_t *entry = log.objects[oid];
  EXPECT_EQ(modify.op, entry->op);
  EXPECT_EQ(modify.version, entry->version);
  EXPECT_EQ(modify.prior_version, entry->prior_version);
  EXPECT_EQ(modify.user_version, entry->user_version);
  EXPECT_EQ(modify.reqid, entry->reqid);

  pg_log_entry_t del(pg_log_entry_t::DELETE, oid, eversion_t(7,4),
		     eversion_t(7,4), 3,
		     osd_reqid_t(entity_name_t::CLIENT(777), 8, 3),
		     utime_t(10,2), 0);
  log.add(del);

  EXPECT_TRUE(log.logged_object(oid));
  entry = log.objects[oid];
  EXPECT_EQ(del.op, entry->op);
  EXPECT_EQ(del.version, entry->version);
  EXPECT_EQ(del.prior_version, entry->prior_version);
  EXPECT_EQ(del.user_version, entry->user_version);
  EXPECT_EQ(del.reqid, entry->reqid);

  log.add(
    pg_log_entry_t(pg_log_entry_t::ERROR, oid, eversion_t(7,5), eversion_t(7,4),
		   3, osd_reqid_t(entity_name_t::CLIENT(777), 8, 4),
		   utime_t(20,1), -ENOENT));

  EXPECT_TRUE(log.logged_object(oid));
  entry = log.objects[oid];
  EXPECT_EQ(del.op, entry->op);
  EXPECT_EQ(del.version, entry->version);
  EXPECT_EQ(del.prior_version, entry->prior_version);
  EXPECT_EQ(del.user_version, entry->user_version);
  EXPECT_EQ(del.reqid, entry->reqid);
}

TEST_F(PGLogTest, split_into_preserves_may_include_deletes) {
  clear();

  {
    may_include_deletes_in_missing_dirty = false;
    missing.may_include_deletes = true;
    PGLog child_log(cct);
    pg_t child_pg;
    split_into(child_pg, 6, &child_log);
    ASSERT_TRUE(child_log.get_missing().may_include_deletes);
    ASSERT_TRUE(child_log.get_may_include_deletes_in_missing_dirty());
  }

  {
    may_include_deletes_in_missing_dirty = false;
    missing.may_include_deletes = false;
    PGLog child_log(cct);
    pg_t child_pg;
    split_into(child_pg, 6, &child_log);
    ASSERT_FALSE(child_log.get_missing().may_include_deletes);
    ASSERT_FALSE(child_log.get_may_include_deletes_in_missing_dirty());
  }
}

class PGLogTestRebuildMissing : public PGLogTest, public StoreTestFixture {
public:
  PGLogTestRebuildMissing() : PGLogTest(), StoreTestFixture("memstore") {}
  void SetUp() override {
    StoreTestFixture::SetUp();
    ObjectStore::Transaction t;
    test_coll = coll_t(spg_t(pg_t(1, 1)));
    ch = store->create_new_collection(test_coll);
    t.create_collection(test_coll, 0);
    store->queue_transaction(ch, std::move(t));
    existing_oid = mk_obj(0);
    nonexistent_oid = mk_obj(1);
    ghobject_t existing_ghobj(existing_oid);
    object_info_t existing_info;
    existing_info.version = eversion_t(6, 2);
    bufferlist enc_oi;
    encode(existing_info, enc_oi, 0);
    ObjectStore::Transaction t2;
    t2.touch(test_coll, ghobject_t(existing_oid));
    t2.setattr(test_coll, ghobject_t(existing_oid), OI_ATTR, enc_oi);
    ASSERT_EQ(0, store->queue_transaction(ch, std::move(t2)));
    info.last_backfill = hobject_t::get_max();
    info.last_complete = eversion_t();
  }

  void TearDown() override {
    clear();
    missing.may_include_deletes = false;
    StoreTestFixture::TearDown();
  }

  pg_info_t info;
  coll_t test_coll;
  hobject_t existing_oid, nonexistent_oid;

  void run_rebuild_missing_test(const map<hobject_t, pg_missing_item> &expected_missing_items) {
    rebuild_missing_set_with_deletes(store.get(), ch, info);
    ASSERT_EQ(expected_missing_items, missing.get_items());
  }
};

TEST_F(PGLogTestRebuildMissing, EmptyLog) {
  missing.add(existing_oid, mk_evt(6, 2), mk_evt(6, 3), false);
  missing.add(nonexistent_oid, mk_evt(7, 4), mk_evt(0, 0), false);
  map<hobject_t, pg_missing_item> orig_missing = missing.get_items();
  run_rebuild_missing_test(orig_missing);
}

TEST_F(PGLogTestRebuildMissing, SameVersionMod) {
  missing.add(existing_oid, mk_evt(6, 2), mk_evt(6, 1), false);
  log.add(mk_ple_mod(existing_oid, mk_evt(6, 2), mk_evt(6, 1)));
  map<hobject_t, pg_missing_item> empty_missing;
  run_rebuild_missing_test(empty_missing);
}

TEST_F(PGLogTestRebuildMissing, DelExisting) {
  missing.add(existing_oid, mk_evt(6, 3), mk_evt(6, 2), false);
  log.add(mk_ple_dt(existing_oid, mk_evt(7, 5), mk_evt(7, 4)));
  map<hobject_t, pg_missing_item> expected;
  expected[existing_oid] = pg_missing_item(mk_evt(7, 5), mk_evt(6, 2), true);
  run_rebuild_missing_test(expected);
}

TEST_F(PGLogTestRebuildMissing, DelNonexistent) {
  log.add(mk_ple_dt(nonexistent_oid, mk_evt(7, 5), mk_evt(7, 4)));
  map<hobject_t, pg_missing_item> expected;
  expected[nonexistent_oid] = pg_missing_item(mk_evt(7, 5), mk_evt(0, 0), true);
  run_rebuild_missing_test(expected);
}

TEST_F(PGLogTestRebuildMissing, MissingNotInLog) {
  missing.add(mk_obj(10), mk_evt(8, 12), mk_evt(8, 10), false);
  log.add(mk_ple_dt(nonexistent_oid, mk_evt(7, 5), mk_evt(7, 4)));
  map<hobject_t, pg_missing_item> expected;
  expected[nonexistent_oid] = pg_missing_item(mk_evt(7, 5), mk_evt(0, 0), true);
  expected[mk_obj(10)] = pg_missing_item(mk_evt(8, 12), mk_evt(8, 10), false);
  run_rebuild_missing_test(expected);
}


class PGLogMergeDupsTest : protected PGLog, public StoreTestFixture {

public:

  PGLogMergeDupsTest() : PGLog(g_ceph_context), StoreTestFixture("memstore") { }

  void SetUp() override {
    StoreTestFixture::SetUp();
    ObjectStore::Transaction t;
    test_coll = coll_t(spg_t(pg_t(1, 1)));
    auto ch = store->create_new_collection(test_coll);
    t.create_collection(test_coll, 0);
    store->queue_transaction(ch, std::move(t));
  }

  void TearDown() override {
    test_disk_roundtrip();
    clear();
    StoreTestFixture::TearDown();
  }

  static pg_log_dup_t create_dup_entry(uint a, uint b) {
    // make each dup_entry unique by using different client id's
    static uint client_id = 777;
    return pg_log_dup_t(eversion_t(a, b),
			a,
			osd_reqid_t(entity_name_t::CLIENT(client_id++), 8, 1),
			0);
  }

  static std::vector<pg_log_dup_t> example_dups_1() {
    std::vector<pg_log_dup_t> result = {
      create_dup_entry(10, 11),
      create_dup_entry(10, 12),
      create_dup_entry(11, 1),
      create_dup_entry(12, 3),
      create_dup_entry(13, 99)
    };
    return result;
  }

  static std::vector<pg_log_dup_t> example_dups_2() {
    std::vector<pg_log_dup_t> result = {
      create_dup_entry(12, 3),
      create_dup_entry(13, 99),
      create_dup_entry(15, 11),
      create_dup_entry(16, 14),
      create_dup_entry(16, 32)
    };
    return result;
  }

  void add_dups(uint a, uint b) {
    log.dups.push_back(create_dup_entry(a, b));
    write_from_dups = std::min(write_from_dups, log.dups.back().version);
  }

  void add_dups(const std::vector<pg_log_dup_t>& l) {
    for (auto& i : l) {
      log.dups.push_back(i);
      write_from_dups = std::min(write_from_dups, log.dups.back().version);
    }
  }

  static void add_dups(IndexedLog& log, const std::vector<pg_log_dup_t>& dups) {
    for (auto& i : dups) {
      log.dups.push_back(i);
    }
  }

  void check_order() {
    eversion_t prev(0, 0);

    for (auto& i : log.dups) {
      EXPECT_LT(prev, i.version) << "verify versions monotonically increase";
      prev = i.version;
    }
  }

  void check_index() {
    EXPECT_EQ(log.dups.size(), log.dup_index.size());
    for (auto& i : log.dups) {
      EXPECT_EQ(1u, log.dup_index.count(i.reqid));
    }
  }

  void test_disk_roundtrip() {
    ObjectStore::Transaction t;
    hobject_t hoid;
    hoid.pool = 1;
    hoid.oid = "log";
    ghobject_t log_oid(hoid);
    map<string, bufferlist> km;
    write_log_and_missing(t, &km, test_coll, log_oid, false);
    if (!km.empty()) {
      t.omap_setkeys(test_coll, log_oid, km);
    }
    auto ch = store->open_collection(test_coll);
    ASSERT_EQ(0, store->queue_transaction(ch, std::move(t)));

    auto orig_dups = log.dups;
    clear();
    ostringstream err;
    read_log_and_missing(store.get(), ch, log_oid,
			 pg_info_t(), err, false, false);
    ASSERT_EQ(orig_dups.size(), log.dups.size());
    ASSERT_EQ(orig_dups, log.dups);
    auto dups_it = log.dups.begin();
    for (auto orig_dup : orig_dups) {
      ASSERT_EQ(orig_dup, *dups_it);
      ++dups_it;
    }
  }

  coll_t test_coll;
};

TEST_F(PGLogMergeDupsTest, OtherEmpty) {
  log.tail = eversion_t(14, 5);

  IndexedLog olog;

  add_dups(example_dups_1());
  index();

  bool changed = merge_log_dups(olog);

  EXPECT_FALSE(changed);
  EXPECT_EQ(5u, log.dups.size());

  if (5 == log.dups.size()) {
    EXPECT_EQ(10u, log.dups.front().version.epoch);
    EXPECT_EQ(11u, log.dups.front().version.version);
    EXPECT_EQ(13u, log.dups.back().version.epoch);
    EXPECT_EQ(99u, log.dups.back().version.version);
  }

  check_order();
  check_index();
}

TEST_F(PGLogMergeDupsTest, AmEmpty) {
  log.tail = eversion_t(14, 5);
  index();

  IndexedLog olog;

  add_dups(olog, example_dups_1());

  bool changed = merge_log_dups(olog);

  EXPECT_TRUE(changed);
  EXPECT_EQ(5u, log.dups.size());

  if (5 == log.dups.size()) {
    EXPECT_EQ(10u, log.dups.front().version.epoch);
    EXPECT_EQ(11u, log.dups.front().version.version);

    EXPECT_EQ(13u, log.dups.back().version.epoch);
    EXPECT_EQ(99u, log.dups.back().version.version);
  }

  check_order();
  check_index();
}

TEST_F(PGLogMergeDupsTest, AmEmptyOverlap) {
  log.tail = eversion_t(12, 3);
  index();

  IndexedLog olog;

  add_dups(olog, example_dups_1());

  bool changed = merge_log_dups(olog);

  EXPECT_TRUE(changed);
  EXPECT_EQ(4u, log.dups.size());

  if (4 == log.dups.size()) {
    EXPECT_EQ(10u, log.dups.front().version.epoch);
    EXPECT_EQ(11u, log.dups.front().version.version);

    EXPECT_EQ(12u, log.dups.back().version.epoch);
    EXPECT_EQ(3u, log.dups.back().version.version);
  }

  check_order();
  check_index();
}

TEST_F(PGLogMergeDupsTest, Same) {
  log.tail = eversion_t(14, 1);

  IndexedLog olog;

  add_dups(example_dups_1());
  index();
  add_dups(olog, example_dups_1());

  bool changed = merge_log_dups(olog);

  EXPECT_FALSE(changed);
  EXPECT_EQ(5u, log.dups.size());

  if (5 == log.dups.size()) {
    EXPECT_EQ(10u, log.dups.front().version.epoch);
    EXPECT_EQ(11u, log.dups.front().version.version);

    EXPECT_EQ(13u, log.dups.back().version.epoch);
    EXPECT_EQ(99u, log.dups.back().version.version);
  }

  check_order();
  check_index();
}


TEST_F(PGLogMergeDupsTest, Later) {
  log.tail = eversion_t(16, 14);

  IndexedLog olog;

  add_dups(example_dups_1());
  index();
  add_dups(olog, example_dups_2());

  bool changed = merge_log_dups(olog);

  EXPECT_TRUE(changed);
  EXPECT_EQ(7u, log.dups.size());

  if (7 == log.dups.size()) {
    EXPECT_EQ(10u, log.dups.front().version.epoch);
    EXPECT_EQ(11u, log.dups.front().version.version);

    EXPECT_EQ(16u, log.dups.back().version.epoch);
    EXPECT_EQ(14u, log.dups.back().version.version);
  }

  check_order();
  check_index();
}


TEST_F(PGLogMergeDupsTest, Earlier) {
  log.tail = eversion_t(17, 2);

  IndexedLog olog;

  add_dups(example_dups_2());
  index();
  add_dups(olog, example_dups_1());

  bool changed = merge_log_dups(olog);

  EXPECT_TRUE(changed);
  EXPECT_EQ(8u, log.dups.size());

  if (6 == log.dups.size()) {
    EXPECT_EQ(10u, log.dups.front().version.epoch);
    EXPECT_EQ(11u, log.dups.front().version.version);

    EXPECT_EQ(16u, log.dups.back().version.epoch);
    EXPECT_EQ(32u, log.dups.back().version.version);
  }

  check_order();
  check_index();
}


TEST_F(PGLogMergeDupsTest, Superset) {
  log.tail = eversion_t(17, 2);

  IndexedLog olog;

  add_dups(example_dups_1());
  index();

  olog.dups.push_back(create_dup_entry(9, 5));
  olog.dups.push_back(create_dup_entry(15, 11));

  bool changed = merge_log_dups(olog);

  EXPECT_TRUE(changed);
  EXPECT_EQ(7u, log.dups.size());

  if (7 == log.dups.size()) {
    EXPECT_EQ(9u, log.dups.front().version.epoch);
    EXPECT_EQ(5u, log.dups.front().version.version);

    EXPECT_EQ(15u, log.dups.back().version.epoch);
    EXPECT_EQ(11u, log.dups.back().version.version);
  }

  check_order();
  check_index();
}


struct PGLogTrimTest :
  public ::testing::Test,
  public PGLogTestBase,
  public PGLog::IndexedLog
{
  CephContext *cct = g_ceph_context;

  using ::testing::Test::SetUp;
  void SetUp(unsigned dup_track) {
    constexpr size_t size = 10;

    char dup_track_s[size];

    snprintf(dup_track_s, size, "%u", dup_track);

    cct->_conf.set_val_or_die("osd_pg_log_dups_tracked", dup_track_s);
  }
}; // struct PGLogTrimTest


TEST_F(PGLogTrimTest, TestMakingCephContext)
{
  SetUp(5);

  EXPECT_EQ(5u, cct->_conf->osd_pg_log_dups_tracked);
}


TEST_F(PGLogTrimTest, TestPartialTrim)
{
  SetUp(20);
  PGLog::IndexedLog log;
  log.head = mk_evt(24, 0);
  log.skip_can_rollback_to_to_head();
  log.head = mk_evt(9, 0);

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(8, 70)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 150), mk_evt(10, 100)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 155), mk_evt(15, 150)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(19, 160), mk_evt(25, 152)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 165), mk_evt(26, 160)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 167), mk_evt(31, 166)));

  std::set<eversion_t> trimmed;
  std::set<std::string> trimmed_dups;
  eversion_t write_from_dups = eversion_t::max();

  log.trim(cct, mk_evt(19, 157), &trimmed, &trimmed_dups, &write_from_dups);

  EXPECT_EQ(eversion_t(15, 150), write_from_dups);
  EXPECT_EQ(3u, log.log.size());
  EXPECT_EQ(3u, trimmed.size());
  EXPECT_EQ(2u, log.dups.size());
  EXPECT_EQ(0u, trimmed_dups.size());

  SetUp(15);

  std::set<eversion_t> trimmed2;
  std::set<std::string> trimmed_dups2;
  eversion_t write_from_dups2 = eversion_t::max();

  log.trim(cct, mk_evt(20, 164), &trimmed2, &trimmed_dups2, &write_from_dups2);

  EXPECT_EQ(eversion_t(19, 160), write_from_dups2);
  EXPECT_EQ(2u, log.log.size());
  EXPECT_EQ(1u, trimmed2.size());
  EXPECT_EQ(3u, log.dups.size());
  EXPECT_EQ(0u, trimmed_dups2.size());
}


TEST_F(PGLogTrimTest, TestTrimNoTrimmed) {
  SetUp(20);
  PGLog::IndexedLog log;
  log.head = mk_evt(20, 0);
  log.skip_can_rollback_to_to_head();
  log.head = mk_evt(9, 0);

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(8, 70)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 150), mk_evt(10, 100)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 155), mk_evt(15, 150)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(20, 160), mk_evt(25, 152)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 165), mk_evt(26, 160)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 167), mk_evt(31, 166)));

  eversion_t write_from_dups = eversion_t::max();

  log.trim(cct, mk_evt(19, 157), nullptr, nullptr, &write_from_dups);

  EXPECT_EQ(eversion_t(15, 150), write_from_dups);
  EXPECT_EQ(3u, log.log.size());
  EXPECT_EQ(2u, log.dups.size());
}


TEST_F(PGLogTrimTest, TestTrimNoDups)
{
  SetUp(10);
  PGLog::IndexedLog log;
  log.head = mk_evt(20, 0);
  log.skip_can_rollback_to_to_head();
  log.head = mk_evt(9, 0);

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(8, 70)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 150), mk_evt(10, 100)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 155), mk_evt(15, 150)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(20, 160), mk_evt(25, 152)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 165), mk_evt(26, 160)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 167), mk_evt(31, 166)));

  std::set<eversion_t> trimmed;
  std::set<std::string> trimmed_dups;
  eversion_t write_from_dups = eversion_t::max();

  log.trim(cct, mk_evt(19, 157), &trimmed, &trimmed_dups, &write_from_dups);

  EXPECT_EQ(eversion_t::max(), write_from_dups);
  EXPECT_EQ(3u, log.log.size());
  EXPECT_EQ(3u, trimmed.size());
  EXPECT_EQ(0u, log.dups.size());
  EXPECT_EQ(0u, trimmed_dups.size());
}

TEST_F(PGLogTrimTest, TestNoTrim)
{
  SetUp(20);
  PGLog::IndexedLog log;
  log.head = mk_evt(24, 0);
  log.skip_can_rollback_to_to_head();
  log.head = mk_evt(9, 0);

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(8, 70)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 150), mk_evt(10, 100)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 155), mk_evt(15, 150)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(19, 160), mk_evt(25, 152)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 165), mk_evt(26, 160)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 167), mk_evt(31, 166)));

  std::set<eversion_t> trimmed;
  std::set<std::string> trimmed_dups;
  eversion_t write_from_dups = eversion_t::max();

  log.trim(cct, mk_evt(9, 99), &trimmed, &trimmed_dups, &write_from_dups);

  EXPECT_EQ(eversion_t::max(), write_from_dups);
  EXPECT_EQ(6u, log.log.size());
  EXPECT_EQ(0u, trimmed.size());
  EXPECT_EQ(0u, log.dups.size());
  EXPECT_EQ(0u, trimmed_dups.size());
}

TEST_F(PGLogTrimTest, TestTrimAll)
{
  SetUp(20);
  PGLog::IndexedLog log;
  EXPECT_EQ(0u, log.dup_index.size()); // Sanity check
  log.head = mk_evt(24, 0);
  log.skip_can_rollback_to_to_head();
  log.head = mk_evt(9, 0);

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(8, 70)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 150), mk_evt(10, 100)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 155), mk_evt(15, 150)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(19, 160), mk_evt(25, 152)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 165), mk_evt(26, 160)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 167), mk_evt(31, 166)));

  std::set<eversion_t> trimmed;
  std::set<std::string> trimmed_dups;
  eversion_t write_from_dups = eversion_t::max();

  log.trim(cct, mk_evt(22, 180), &trimmed, &trimmed_dups, &write_from_dups);

  EXPECT_EQ(eversion_t(15, 150), write_from_dups);
  EXPECT_EQ(0u, log.log.size());
  EXPECT_EQ(6u, trimmed.size());
  EXPECT_EQ(5u, log.dups.size());
  EXPECT_EQ(0u, trimmed_dups.size());
  EXPECT_EQ(0u, log.dup_index.size()); // dup_index entry should be trimmed
}


TEST_F(PGLogTrimTest, TestGetRequest) {
  SetUp(20);
  PGLog::IndexedLog log;
  log.head = mk_evt(20, 0);
  log.skip_can_rollback_to_to_head();
  log.head = mk_evt(9, 0);

  entity_name_t client = entity_name_t::CLIENT(777);

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(8, 70),
		     osd_reqid_t(client, 8, 1)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 150), mk_evt(10, 100),
		    osd_reqid_t(client, 8, 2)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 155), mk_evt(15, 150),
			osd_reqid_t(client, 8, 3)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(20, 160), mk_evt(25, 152),
		     osd_reqid_t(client, 8, 4)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 165), mk_evt(26, 160),
		     osd_reqid_t(client, 8, 5)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 167), mk_evt(31, 166),
		       osd_reqid_t(client, 8, 6)));

  eversion_t write_from_dups = eversion_t::max();

  log.trim(cct, mk_evt(19, 157), nullptr, nullptr, &write_from_dups);

  EXPECT_EQ(eversion_t(15, 150), write_from_dups);
  EXPECT_EQ(3u, log.log.size());
  EXPECT_EQ(2u, log.dups.size());

  eversion_t version;
  version_t user_version;
  int return_code;
  vector<pg_log_op_return_item_t> op_returns;

  osd_reqid_t log_reqid = osd_reqid_t(client, 8, 5);
  osd_reqid_t dup_reqid = osd_reqid_t(client, 8, 3);
  osd_reqid_t bad_reqid = osd_reqid_t(client, 8, 1);

  bool result;

  result = log.get_request(log_reqid, &version, &user_version, &return_code,
			   &op_returns);
  EXPECT_EQ(true, result);
  EXPECT_EQ(mk_evt(21, 165), version);

  result = log.get_request(dup_reqid, &version, &user_version, &return_code,
			   &op_returns);
  EXPECT_EQ(true, result);
  EXPECT_EQ(mk_evt(15, 155), version);

  result = log.get_request(bad_reqid, &version, &user_version, &return_code,
			   &op_returns);
  EXPECT_FALSE(result);
}

TEST_F(PGLogTest, _merge_object_divergent_entries) {
  {
    // Test for issue 20843
    clear();
    hobject_t hoid(object_t(/*name*/"notify.7"),
                   /*key*/string(""),
                   /*snap*/7,
                   /*hash*/77,
                   /*pool*/5,
                   /*nspace*/string(""));
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    orig_entries.push_back(mk_ple_mod(hoid, eversion_t(8336, 957), eversion_t(8336, 952)));
    orig_entries.push_back(mk_ple_err(hoid, eversion_t(8336, 958)));
    orig_entries.push_back(mk_ple_err(hoid, eversion_t(8336, 959)));
    orig_entries.push_back(mk_ple_mod(hoid, eversion_t(8336, 960), eversion_t(8336, 957)));
    log.add(mk_ple_mod(hoid, eversion_t(8973, 1075), eversion_t(8971, 1070)));
    missing.add(hoid,
                /*need*/eversion_t(8971, 1070),
                /*have*/eversion_t(8336, 952),
                false);
    pg_info_t oinfo;
    LogHandler rollbacker;
    _merge_object_divergent_entries(log, hoid,
                                    orig_entries, oinfo,
                                    log.get_can_rollback_to(),
                                    missing, &rollbacker,
                                    false, shard_id_t(0), this);
    // No core dump
  }
  {
    // skip leading error entries
    clear();
    hobject_t hoid(object_t(/*name*/"notify.7"),
                   /*key*/string(""),
                   /*snap*/7,
                   /*hash*/77,
                   /*pool*/5,
                   /*nspace*/string(""));
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    orig_entries.push_back(mk_ple_err(hoid, eversion_t(8336, 956)));
    orig_entries.push_back(mk_ple_mod(hoid, eversion_t(8336, 957), eversion_t(8336, 952)));
    log.add(mk_ple_mod(hoid, eversion_t(8973, 1075), eversion_t(8971, 1070)));
    missing.add(hoid,
                /*need*/eversion_t(8971, 1070),
                /*have*/eversion_t(8336, 952),
                false);
    pg_info_t oinfo;
    LogHandler rollbacker;
    _merge_object_divergent_entries(log, hoid,
                                    orig_entries, oinfo,
                                    log.get_can_rollback_to(),
                                    missing, &rollbacker,
                                    false, shard_id_t(0), this);
    // No core dump
  }
}

TEST_F(PGLogTest, merge_object_divergent_entries_partial_writes) {
  {
    // Test case 1: Partial write on shard that did NOT participate
    // - should NOT remove object
    clear();
    hobject_t hoid = mk_obj(1);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    // Partial write: only shards 0 and 1 were written
    entry.written_shards.insert(shard_id_t(0));
    entry.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));

    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Shard 2 did NOT participate in the partial write
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(2), this);
    
    // Object should NOT be removed
    EXPECT_EQ(0U, rollbacker.removed.size());
  }
  
  {
    // Test case 2: Partial write on shard that DID participate
    // - SHOULD remove object
    clear();
    hobject_t hoid = mk_obj(2);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    entry.written_shards.insert(shard_id_t(0));
    entry.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Shard 1 DID participate in the partial write
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(1), this);
    
    // Object SHOULD be removed (Case 1: more recent entry in log)
    EXPECT_EQ(1U, rollbacker.removed.size());
    EXPECT_TRUE(rollbacker.removed.count(hoid));
    // Object should be in missing with have=eversion_t()
    EXPECT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(), missing.get_items().at(hoid).have);
  }
  
  {
    // Test case 3: Empty written_shards (full write)
    // - SHOULD remove object on any shard
    clear();
    hobject_t hoid = mk_obj(3);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    // Empty written_shards = full write to all shards
    orig_entries.push_back(entry);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Any shard should remove for full writes
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(5), this);
    
    // Object SHOULD be removed (Case 1: more recent entry in log)
    EXPECT_EQ(1U, rollbacker.removed.size());
    EXPECT_TRUE(rollbacker.removed.count(hoid));
    // Object should be in missing with have=eversion_t()
    EXPECT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(), missing.get_items().at(hoid).have);
  }
  
  {
    // Test case 4: Multiple entries, shard participated in one
    clear();
    hobject_t hoid = mk_obj(4);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    
    // First entry: partial write to shards 0, 1
    pg_log_entry_t entry1 = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    entry1.written_shards.insert(shard_id_t(0));
    entry1.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry1);
    
    // Second entry: partial write to shards 2, 3
    pg_log_entry_t entry2 = mk_ple_mod(hoid, eversion_t(10, 101), eversion_t(10, 100));
    entry2.written_shards.insert(shard_id_t(2));
    entry2.written_shards.insert(shard_id_t(3));
    orig_entries.push_back(entry2);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Shard 2 participated in second entry
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(2), this);
    
    // Object SHOULD be removed (Case 1: more recent entry in log)
    EXPECT_EQ(1U, rollbacker.removed.size());
    EXPECT_TRUE(rollbacker.removed.count(hoid));
    // Object should be in missing with have=eversion_t()
    EXPECT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(), missing.get_items().at(hoid).have);
  }
  
  {
    // Test case 5: Multiple entries, shard participated in none
    clear();
    hobject_t hoid = mk_obj(5);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    
    pg_log_entry_t entry1 = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    entry1.written_shards.insert(shard_id_t(0));
    entry1.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry1);
    
    pg_log_entry_t entry2 = mk_ple_mod(hoid, eversion_t(10, 101), eversion_t(10, 100));
    entry2.written_shards.insert(shard_id_t(2));
    entry2.written_shards.insert(shard_id_t(3));
    orig_entries.push_back(entry2);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Shard 5 did NOT participate in any entry
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(5), this);
    
    // Object should NOT be removed
    EXPECT_EQ(0U, rollbacker.removed.size());
  }
  
  {
    // Test case 7: Case 1 - More recent entry in log with partial write
    // Non-participating shard should NOT remove
    clear();
    hobject_t hoid = mk_obj(7);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    entry.written_shards.insert(shard_id_t(0));
    entry.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry);
    
    // Add more recent entry to log - triggers Case 1 (only if the log
    // indexes objects)
    log.index();
    log.add(mk_ple_mod(hoid, eversion_t(10, 105), eversion_t(10, 100)));
    missing.add(hoid, eversion_t(10, 105), eversion_t(), false);

    pg_info_t oinfo;
    LogHandler rollbacker;

    // Shard 2 did NOT participate - Case 1 with partial write check
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(2), this);

    // Object should NOT be removed (shard didn't participate)
    EXPECT_EQ(0U, rollbacker.removed.size());
    // Missing keeps the need of the more recent entry
    EXPECT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(10, 105), missing.get_items().at(hoid).need);
    EXPECT_EQ(eversion_t(), missing.get_items().at(hoid).have);
  }
  
  {
    // Test case 8: Case 3 - Object in missing with have != prior_version
    // and participating shard - should revise need, not remove
    clear();
    hobject_t hoid = mk_obj(8);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    entry.written_shards.insert(shard_id_t(0));
    entry.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry);
    
    log.add(mk_ple_mod(hoid, eversion_t(10, 105), eversion_t(10, 100)));
    missing.add(hoid, eversion_t(10, 105), eversion_t(), false);
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Case 3: object in missing, will revise need (not Case 1)
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(1), this);
    
    // Object should NOT be removed (Case 3 doesn't remove)
    EXPECT_EQ(0U, rollbacker.removed.size());
    // Should revise need
    EXPECT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(10, 99), missing.get_items().at(hoid).need);
  }
  
  {
    // Test case 9: Case 2 - prior_version is eversion_t() (creation)
    // Should always remove regardless of shard
    clear();
    hobject_t hoid = mk_obj(9);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t());
    // Creation - no partial write, written_shards should be empty
    orig_entries.push_back(entry);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Case 2: prior_version is eversion_t() - always removes
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(2), this);
    
    // Object SHOULD be removed (creation case)
    EXPECT_EQ(1U, rollbacker.removed.size());
    EXPECT_TRUE(rollbacker.removed.count(hoid));
  }
  
  {
    // Test case 10: Case 3 - Object in missing, have == prior_version
    // Should remove from missing but not call rollbacker->remove()
    clear();
    hobject_t hoid = mk_obj(10);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    entry.written_shards.insert(shard_id_t(0));
    entry.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    // Add to missing with have == prior_version - triggers Case 3
    missing.add(hoid, eversion_t(11, 110), eversion_t(10, 99), false);
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Case 3: missing.have == prior_version, shard participated
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(1), this);
    
    // Object should NOT be removed (Case 3 doesn't call remove)
    EXPECT_EQ(0U, rollbacker.removed.size());
    // Should be removed from missing
    EXPECT_FALSE(missing.is_missing(hoid));
  }
  
  {
    // Test case 11: Case 3 - Object in missing, have != prior_version
    // Should revise need but not remove object
    clear();
    hobject_t hoid = mk_obj(11);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    entry.written_shards.insert(shard_id_t(0));
    entry.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    // Add to missing with have != prior_version
    missing.add(hoid, eversion_t(11, 110), eversion_t(10, 95), false);
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Case 3: missing.have != prior_version, shard participated
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(1), this);
    
    // Object should NOT be removed (Case 3)
    EXPECT_EQ(0U, rollbacker.removed.size());
    // Should still be in missing with revised need
    EXPECT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(10, 99), missing.get_items().at(hoid).need);
  }
  
  {
    // Test case 12: Case 5 - Cannot rollback, partial write, non-participant
    // Should NOT add to missing and NOT remove object (entry skipped)
    clear();
    hobject_t hoid = mk_obj(12);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    entry.written_shards.insert(shard_id_t(0));
    entry.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    // Not in missing - will hit Case 5
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Shard 2 didn't participate - entry will be skipped, function returns early
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(2), this);
    
    // Object should NOT be removed (didn't participate)
    EXPECT_EQ(0U, rollbacker.removed.size());
    // Should NOT be added to missing (entry was skipped)
    EXPECT_FALSE(missing.is_missing(hoid));
  }
  
  {
    // Test case 13: Case 5 - Cannot rollback, full write
    // Should remove object and add to missing
    clear();
    hobject_t hoid = mk_obj(13);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    // Empty written_shards = full write
    orig_entries.push_back(entry);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Case 5: cannot rollback, full write
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(5), this);
    
    // Object SHOULD be removed (full write)
    EXPECT_EQ(1U, rollbacker.removed.size());
    EXPECT_TRUE(rollbacker.removed.count(hoid));
    // Should be added to missing
    EXPECT_TRUE(missing.is_missing(hoid));
  }
  
  {
    // Test case 14: Multiple divergent entries, first has partial write, second is full
    // Second entry is full write, so object SHOULD be removed
    clear();
    hobject_t hoid = mk_obj(14);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    
    // First entry: partial write, shard 2 didn't participate
    pg_log_entry_t entry1 = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    entry1.written_shards.insert(shard_id_t(0));
    entry1.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry1);
    
    // Second entry: full write (empty written_shards)
    pg_log_entry_t entry2 = mk_ple_mod(hoid, eversion_t(10, 101), eversion_t(10, 100));
    orig_entries.push_back(entry2);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Loop checks all entries - second is full write
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, false, shard_id_t(2), this);
    
    // Object SHOULD be removed (Case 1: more recent entry in log, second entry is full write)
    EXPECT_EQ(1U, rollbacker.removed.size());
    EXPECT_TRUE(rollbacker.removed.count(hoid));
    // Object should be in missing with have=eversion_t()
    EXPECT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(), missing.get_items().at(hoid).have);
  }
  
  {
    // Test case 15: EC optimizations enabled with partial write
    // Should work correctly with ec_optimizations_enabled flag
    clear();
    hobject_t hoid = mk_obj(15);
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99));
    entry.written_shards.insert(shard_id_t(0));
    entry.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry);
    
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Test with ec_optimizations_enabled = true
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, true, shard_id_t(2), this);
    
    // Object should NOT be removed (shard didn't participate)
    EXPECT_EQ(0U, rollbacker.removed.size());
  }
}

TEST_F(PGLogTest, merge_divergent_entries_clone_with_partial_write) {
  // Test the scenario where:
  // 1. Clone head object to snap :1 (creates :1)
  // 2. Partial write to head object (which also affects :1)
  // The partial write log entry ends up on a non-primary shard
  
  {
    // Test case 1: Shard did NOT participate in partial write
    clear();
    hobject_t head = mk_obj(100);
    hobject_t snap1 = head;
    snap1.snap = 1;
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    
    // Clone head to snap1 - this creates snap1
    pg_log_entry_t clone_entry = mk_ple_clone(snap1, eversion_t(10, 100), eversion_t());
    orig_entries.push_back(clone_entry);
    
    // Partial write to head (which also affects snap1)
    pg_log_entry_t partial_write = mk_ple_mod(head, eversion_t(10, 101), eversion_t(10, 100));
    partial_write.written_shards.insert(shard_id_t(0));
    partial_write.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(partial_write);
    
    // Add divergent entries in log
    log.add(mk_ple_mod(head, eversion_t(11, 110), eversion_t(10, 99)));
    log.add(mk_ple_mod(snap1, eversion_t(11, 111), eversion_t()));
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Process for shard 2 which did NOT participate in the partial write
    // The clone entry should be kept (creates snap1)
    // The partial write entry should be skipped (shard 2 didn't participate)
    _merge_divergent_entries(
      log,
      orig_entries,
      oinfo,
      log.get_can_rollback_to(),
      missing,
      &rollbacker,
      false,
      shard_id_t(2),
      this);
    
    // snap1 should be removed (it was created by clone, prior_version is eversion_t())
    EXPECT_TRUE(rollbacker.removed.count(snap1));
    // head should NOT be removed (shard 2 didn't participate in partial write)
    EXPECT_FALSE(rollbacker.removed.count(head));
    // snap1 should NOT be in missing (Case 2: creation, object is simply deleted)
    EXPECT_FALSE(missing.is_missing(snap1));
    // head should NOT be in missing (entry was skipped, no divergent entries processed)
    EXPECT_FALSE(missing.is_missing(head));
  }
  
  {
    // Test case 2: Shard DID participate in partial write
    clear();
    hobject_t head = mk_obj(101);
    hobject_t snap1 = head;
    snap1.snap = 1;
    
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    
    // Clone head to snap1
    pg_log_entry_t clone_entry = mk_ple_clone(snap1, eversion_t(10, 100), eversion_t());
    orig_entries.push_back(clone_entry);
    
    // Partial write to head
    pg_log_entry_t partial_write = mk_ple_mod(head, eversion_t(10, 101), eversion_t(10, 100));
    partial_write.written_shards.insert(shard_id_t(0));
    partial_write.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(partial_write);
    
    // Add divergent entries in log
    log.add(mk_ple_mod(head, eversion_t(11, 110), eversion_t(10, 99)));
    log.add(mk_ple_mod(snap1, eversion_t(11, 111), eversion_t()));
    
    pg_info_t oinfo;
    LogHandler rollbacker;
    
    // Process for shard 1 which DID participate in the partial write
    _merge_divergent_entries(
      log,
      orig_entries,
      oinfo,
      log.get_can_rollback_to(),
      missing,
      &rollbacker,
      false,
      shard_id_t(1),
      this);
    
    // Both snap1 and head should be removed
    EXPECT_TRUE(rollbacker.removed.count(snap1));
    EXPECT_TRUE(rollbacker.removed.count(head));
    // snap1 should NOT be in missing (Case 2: creation, object is simply deleted)
    EXPECT_FALSE(missing.is_missing(snap1));
    // head should be in missing (Case 1: more recent entry in log)
    EXPECT_TRUE(missing.is_missing(head));
    EXPECT_EQ(eversion_t(), missing.get_items().at(head).have);
  }
}



// merge_log adds the newer authoritative entries to missing before it merges
// the divergent ones. When every divergent entry for an object is a partial
// write that skipped this shard, the merge must keep what those newer
// entries set.
TEST_F(PGLogTest, merge_log_skipped_partial_write_then_newer_entry) {
  // 4+2: data shards 1-3 can never be primary. This is shard 2's log.
  pg_pool_t pool;
  pool.size = 6;
  pool.set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
  pool.nonprimary_shards.insert_range(shard_id_t(1), 3);
  const hobject_t hoid = mk_obj(1);
  const hobject_t other = mk_obj(2);

  // A partial write to shards 0, 1 and the parity shards
  auto skips_shard_2 = [](pg_log_entry_t e) {
    for (int s : {0, 1, 4, 5}) {
      e.written_shards.insert(shard_id_t(s));
    }
    return e;
  };
  // Both logs share base; shard 2 also has div, where the authoritative log
  // has the auth entries instead.
  auto merge = [&](const pg_log_entry_t &base, const pg_log_entry_t &div,
                   const std::vector<pg_log_entry_t> &auth) {
    log.tail = eversion_t(10, 90);
    log.log.push_back(base);
    log.log.push_back(div);
    log.head = div.version;
    log.index();

    pg_info_t info;
    info.last_update = log.head;
    info.log_tail = log.tail;
    info.last_backfill = hobject_t::get_max();

    IndexedLog olog;
    olog.tail = eversion_t(10, 90);
    olog.log.push_back(base);
    for (const auto &e : auth) {
      olog.log.push_back(e);
    }
    olog.head = auth.back().version;
    olog.index();

    pg_info_t oinfo;
    oinfo.last_update = oinfo.last_complete = olog.head;
    oinfo.log_tail = olog.tail;
    oinfo.last_backfill = hobject_t::get_max();

    LogHandler h;
    bool dirty_info = false;
    bool dirty_big_info = false;
    merge_log(oinfo, std::move(olog), pg_shard_t(1, shard_id_t(0)), info,
              pool, pg_shard_t(2, shard_id_t(2)), &h, dirty_info,
              dirty_big_info, true);
    EXPECT_TRUE(h.removed.empty());
    EXPECT_EQ(missing.num_missing(), missing.get_rmissing().size());
  };
  const pg_log_entry_t base =
    mk_ple_mod(hoid, eversion_t(10, 99), eversion_t(9, 50));
  const pg_log_entry_t div =
    skips_shard_2(mk_ple_mod(hoid, eversion_t(10, 100), eversion_t(10, 99)));
  const pg_log_entry_t newer =
    mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99));

  {
    // Not missing before: the newer entry needs recovery from 10'99
    clear();
    merge(base, div, {newer});
    ASSERT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(11, 110), missing.get_items().at(hoid).need);
    EXPECT_EQ(eversion_t(10, 99), missing.get_items().at(hoid).have);
  }
  {
    // Already missing, and the divergent entry moved need to 10'100:
    // need follows the newer entry, not prior_version
    clear();
    missing.add(hoid, eversion_t(10, 100), eversion_t(9, 50), false);
    missing.flush();
    merge(base, div, {newer});
    ASSERT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(11, 110), missing.get_items().at(hoid).need);
    EXPECT_EQ(eversion_t(9, 50), missing.get_items().at(hoid).have);
  }
  {
    // The divergent entry and the newer one both create the object
    clear();
    merge(mk_ple_mod(other, eversion_t(10, 99), eversion_t(9, 50)),
          skips_shard_2(mk_ple_mod(hoid, eversion_t(10, 100), eversion_t())),
          {mk_ple_mod(hoid, eversion_t(11, 110), eversion_t())});
    ASSERT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(11, 110), missing.get_items().at(hoid).need);
    EXPECT_EQ(eversion_t(), missing.get_items().at(hoid).have);
  }
  {
    // A newer partial write 11'105 also skipped shard 2 before 11'110 wrote
    // it, so the newer entries left need 11'110 with have 11'105. Rolling
    // need back to prior_version 10'99 would put it below have.
    clear();
    merge(base, div,
          {skips_shard_2(mk_ple_mod(hoid, eversion_t(11, 105),
                                    eversion_t(10, 99))),
           mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(11, 105))});
    ASSERT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(11, 110), missing.get_items().at(hoid).need);
    EXPECT_EQ(eversion_t(11, 105), missing.get_items().at(hoid).have);
  }
  {
    // No newer entry for the object: need goes back to prior_version
    clear();
    missing.add(hoid, eversion_t(10, 100), eversion_t(9, 50), false);
    missing.flush();
    merge(base, div,
          {mk_ple_mod(other, eversion_t(11, 110), eversion_t(9, 60))});
    ASSERT_TRUE(missing.is_missing(hoid));
    EXPECT_EQ(eversion_t(10, 99), missing.get_items().at(hoid).need);
    EXPECT_EQ(eversion_t(9, 50), missing.get_items().at(hoid).have);
  }
}

TEST(eversion_t, get_key_name) {
  eversion_t a(1234, 5678);
  std::string a_key_name = a.get_key_name();
  EXPECT_EQ("0000001234.00000000000000005678", a_key_name);
}

TEST(pg_log_dup_t, get_key_name) {
  pg_log_dup_t a(eversion_t(1234, 5678),
		 13,
		 osd_reqid_t(entity_name_t::CLIENT(777), 8, 999),
		 15);
  std::string a_key_name = a.get_key_name();
  EXPECT_EQ("dup_0000001234.00000000000000005678", a_key_name);
}


// This tests trim() to make copies of
// 2 log entries (107, 106) and 3 additional for a total
// of 5 dups.  Nothing from the original dups is copied.
TEST_F(PGLogTrimTest, TestTrimDups) {
  SetUp(5);
  PGLog::IndexedLog log;
  log.head = mk_evt(21, 107);
  log.skip_can_rollback_to_to_head();
  log.tail = mk_evt(9, 99);
  log.head = mk_evt(9, 99);

  entity_name_t client = entity_name_t::CLIENT(777);

  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(9, 99), mk_evt(8, 98), osd_reqid_t(client, 8, 1))));

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(9, 99),
		     osd_reqid_t(client, 8, 1)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 101), mk_evt(10, 100),
		    osd_reqid_t(client, 8, 2)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 102), mk_evt(15, 101),
			osd_reqid_t(client, 8, 3)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(20, 103), mk_evt(15, 102),
		     osd_reqid_t(client, 8, 4)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 104), mk_evt(20, 103),
		     osd_reqid_t(client, 8, 5)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 105), mk_evt(21, 104),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 106), mk_evt(21, 105),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 107), mk_evt(21, 106),
		       osd_reqid_t(client, 8, 6)));

  eversion_t write_from_dups = eversion_t::max();

  log.trim(cct, mk_evt(21, 105), nullptr, nullptr, &write_from_dups);

  EXPECT_EQ(eversion_t(20, 103), write_from_dups) << log;
  EXPECT_EQ(2u, log.log.size()) << log;
  EXPECT_EQ(4u, log.dups.size()) << log;
}

// This tests trim() to make copies of
// 4 log entries (107, 106, 105, 104) and 5 additional for a total
// of 9 dups.  Only 1 of 2 existing dups are copied.
TEST_F(PGLogTrimTest, TestTrimDups2) {
  SetUp(9);
  PGLog::IndexedLog log;
  log.head = mk_evt(21, 107);
  log.skip_can_rollback_to_to_head();
  log.tail = mk_evt(9, 99);
  log.head = mk_evt(9, 99);

  entity_name_t client = entity_name_t::CLIENT(777);

  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(9, 98), mk_evt(8, 97), osd_reqid_t(client, 8, 1))));
  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(9, 99), mk_evt(8, 98), osd_reqid_t(client, 8, 1))));

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(9, 99),
		     osd_reqid_t(client, 8, 1)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 101), mk_evt(10, 100),
		    osd_reqid_t(client, 8, 2)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 102), mk_evt(15, 101),
			osd_reqid_t(client, 8, 3)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(20, 103), mk_evt(15, 102),
		     osd_reqid_t(client, 8, 4)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 104), mk_evt(20, 103),
		     osd_reqid_t(client, 8, 5)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 105), mk_evt(21, 104),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 106), mk_evt(21, 105),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 107), mk_evt(21, 106),
		       osd_reqid_t(client, 8, 6)));

  eversion_t write_from_dups = eversion_t::max();

  log.trim(cct, mk_evt(20, 103), nullptr, nullptr, &write_from_dups);

  EXPECT_EQ(eversion_t(10, 100), write_from_dups) << log;
  EXPECT_EQ(4u, log.log.size()) << log;
  EXPECT_EQ(6u, log.dups.size()) << log;
}

// This tests copy_up_to() to make copies of
// 2 log entries (107, 106) and 3 additional for a total
// of 5 dups.  Nothing from the original dups is copied.
TEST_F(PGLogTrimTest, TestCopyUpTo) {
  SetUp(5);
  PGLog::IndexedLog log, copy;
  log.tail = mk_evt(9, 99);
  log.head = mk_evt(9, 99);

  entity_name_t client = entity_name_t::CLIENT(777);

  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(9, 99), mk_evt(8, 98), osd_reqid_t(client, 8, 1))));

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(9, 99),
		     osd_reqid_t(client, 8, 1)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 101), mk_evt(10, 100),
		    osd_reqid_t(client, 8, 2)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 102), mk_evt(15, 101),
			osd_reqid_t(client, 8, 3)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(20, 103), mk_evt(15, 102),
		     osd_reqid_t(client, 8, 4)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 104), mk_evt(20, 103),
		     osd_reqid_t(client, 8, 5)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 105), mk_evt(21, 104),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 106), mk_evt(21, 105),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 107), mk_evt(21, 106),
		       osd_reqid_t(client, 8, 6)));

  copy.copy_up_to(cct, log, 2);

  EXPECT_EQ(2u, copy.log.size()) << copy;
  EXPECT_EQ(copy.head, mk_evt(21, 107)) << copy;
  EXPECT_EQ(copy.tail, mk_evt(21, 105)) << copy;
  // Tracking 5 means 3 additional as dups
  EXPECT_EQ(3u, copy.dups.size()) << copy;
}

// This tests copy_up_to() to make copies of
// 4 log entries (107, 106, 105, 104) and 5 additional for a total
// of 5 dups.  Only 1 of 2 existing dups are copied.
TEST_F(PGLogTrimTest, TestCopyUpTo2) {
  SetUp(9);
  PGLog::IndexedLog log, copy;
  log.tail = mk_evt(9, 99);
  log.head = mk_evt(9, 99);

  entity_name_t client = entity_name_t::CLIENT(777);

  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(8, 98), mk_evt(8, 97), osd_reqid_t(client, 8, 1))));
  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(9, 99), mk_evt(8, 98), osd_reqid_t(client, 8, 1))));

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(9, 99),
		     osd_reqid_t(client, 8, 1)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 101), mk_evt(10, 100),
		    osd_reqid_t(client, 8, 2)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 102), mk_evt(15, 101),
			osd_reqid_t(client, 8, 3)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(20, 103), mk_evt(15, 102),
		     osd_reqid_t(client, 8, 4)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 104), mk_evt(20, 103),
		     osd_reqid_t(client, 8, 5)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 105), mk_evt(21, 104),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 106), mk_evt(21, 105),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 107), mk_evt(21, 106),
		       osd_reqid_t(client, 8, 6)));

  copy.copy_up_to(cct, log, 4);

  EXPECT_EQ(4u, copy.log.size()) << copy;
  EXPECT_EQ(copy.head, mk_evt(21, 107)) << copy;
  EXPECT_EQ(copy.tail, mk_evt(20, 103)) << copy;
  // Tracking 5 means 3 additional as dups
  EXPECT_EQ(5u, copy.dups.size()) << copy;
}

// This tests copy_after() by specifying a version that copies
// 2 log entries (107, 106) and 3 additional for a total
// of 5 dups.  Nothing of the original dups is copied.
TEST_F(PGLogTrimTest, TestCopyAfter) {
  SetUp(5);
  PGLog::IndexedLog log, copy;
  log.tail = mk_evt(9, 99);
  log.head = mk_evt(9, 99);

  entity_name_t client = entity_name_t::CLIENT(777);

  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(9, 99), mk_evt(8, 98), osd_reqid_t(client, 8, 1))));

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(9, 99),
		     osd_reqid_t(client, 8, 1)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 101), mk_evt(10, 100),
		    osd_reqid_t(client, 8, 2)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 102), mk_evt(15, 101),
			osd_reqid_t(client, 8, 3)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(20, 103), mk_evt(15, 102),
		     osd_reqid_t(client, 8, 4)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 104), mk_evt(20, 103),
		     osd_reqid_t(client, 8, 5)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 105), mk_evt(21, 104),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 106), mk_evt(21, 105),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 107), mk_evt(21, 106),
		       osd_reqid_t(client, 8, 6)));

  copy.copy_after(cct, log, mk_evt(21, 105));

  EXPECT_EQ(2u, copy.log.size()) << copy;
  EXPECT_EQ(copy.head, mk_evt(21, 107)) << copy;
  EXPECT_EQ(copy.tail, mk_evt(21, 105)) << copy;
  // Tracking 5 means 3 additional as dups
  EXPECT_EQ(3u, copy.dups.size()) << copy;
}

// This copies everything dups and log because of the large max dups
// and value passed to copy_after().
TEST_F(PGLogTrimTest, TestCopyAfter2) {
  SetUp(3000);
  PGLog::IndexedLog log, copy;
  log.tail = mk_evt(9, 99);
  log.head = mk_evt(9, 99);

  entity_name_t client = entity_name_t::CLIENT(777);

  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(8, 93), mk_evt(8, 92), osd_reqid_t(client, 8, 1))));
  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(8, 94), mk_evt(8, 93), osd_reqid_t(client, 8, 1))));
  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(8, 95), mk_evt(8, 94), osd_reqid_t(client, 8, 1))));
  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(8, 96), mk_evt(8, 95), osd_reqid_t(client, 8, 1))));
  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(8, 97), mk_evt(8, 96), osd_reqid_t(client, 8, 1))));
  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(8, 98), mk_evt(8, 97), osd_reqid_t(client, 8, 1))));
  log.dups.push_back(pg_log_dup_t(mk_ple_mod(mk_obj(1),
	  mk_evt(9, 99), mk_evt(8, 98), osd_reqid_t(client, 8, 1))));

  log.add(mk_ple_mod(mk_obj(1), mk_evt(10, 100), mk_evt(9, 99),
		     osd_reqid_t(client, 8, 1)));
  log.add(mk_ple_dt(mk_obj(2), mk_evt(15, 101), mk_evt(10, 100),
		    osd_reqid_t(client, 8, 2)));
  log.add(mk_ple_mod_rb(mk_obj(3), mk_evt(15, 102), mk_evt(15, 101),
			osd_reqid_t(client, 8, 3)));
  log.add(mk_ple_mod(mk_obj(1), mk_evt(20, 103), mk_evt(15, 102),
		     osd_reqid_t(client, 8, 4)));
  log.add(mk_ple_mod(mk_obj(4), mk_evt(21, 104), mk_evt(20, 103),
		     osd_reqid_t(client, 8, 5)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 105), mk_evt(21, 104),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 106), mk_evt(21, 105),
		       osd_reqid_t(client, 8, 6)));
  log.add(mk_ple_dt_rb(mk_obj(5), mk_evt(21, 107), mk_evt(21, 106),
		       osd_reqid_t(client, 8, 6)));

  copy.copy_after(cct, log, mk_evt(9, 99));

  EXPECT_EQ(8u, copy.log.size()) << copy;
  EXPECT_EQ(copy.head, mk_evt(21, 107)) << copy;
  EXPECT_EQ(copy.tail, mk_evt(9, 99)) << copy;
  // Tracking 3000 is larger than all entries, so all dups copied
  EXPECT_EQ(7u, copy.dups.size()) << copy;
}

// Test for merge_log with existing missing list and divergent log
// This reproduces the issue where missing and rmissing lists become inconsistent
// Test that merge_log correctly handles epoch changes with out-of-order recovery.
// When objects are recovered out of order after an epoch change, the missing and
// rmissing maps must remain consistent.
TEST_F(PGLogTest, merge_log_epoch_change_out_of_order_recovery) {
  clear();

  // Create objects matching the log scenario
  hobject_t obj_3, obj_4, obj_0, obj_5, obj_1, obj_2;

  obj_0.set_hash(0);
  obj_1.set_hash(1);
  obj_2.set_hash(2);
  obj_3.set_hash(3);
  obj_4.set_hash(4);
  obj_5.set_hash(5);

  // Set up the initial missing list with ALL 14 objects at epoch 1 versions
  missing.add(obj_3, eversion_t(1, 1), eversion_t(), false);
  missing.add(obj_1, eversion_t(1, 2), eversion_t(), false);
  missing.add(obj_4, eversion_t(1, 3), eversion_t(), false);
  missing.add(obj_0, eversion_t(1, 4), eversion_t(), false);
  missing.add(obj_5, eversion_t(1, 5), eversion_t(), false);
  missing.add(obj_2, eversion_t(1, 6), eversion_t(), false);

  missing.flush();

  // Build the divergent log (what we have locally) - epoch 1
  // This represents one branch of history
  log.tail = eversion_t(1, 0);
  // Divergent entries matching the actual log scenario
  log.log.push_back(mk_ple_mod(obj_3, eversion_t(1, 1), eversion_t()));
  log.log.push_back(mk_ple_mod(obj_1, eversion_t(1, 2), eversion_t()));
  log.log.push_back(mk_ple_mod(obj_4, eversion_t(1, 3), eversion_t()));
  log.log.push_back(mk_ple_mod(obj_0, eversion_t(1, 4), eversion_t()));
  log.log.push_back(mk_ple_mod(obj_5, eversion_t(1, 5), eversion_t()));
  log.log.push_back(mk_ple_mod(obj_2, eversion_t(1, 6), eversion_t()));

  log.head = eversion_t(1, 14);
  log.index();

  pg_info_t info;
  info.last_update = eversion_t(1, 6);
  info.last_complete = eversion_t();
  info.log_tail = eversion_t(1, 0);
  info.last_backfill = hobject_t::get_max();

  // Build the authoritative log (olog) - epoch 2 (NEWER epoch!)
  // This represents the authoritative branch that extends the head
  IndexedLog olog;
  olog.tail = eversion_t(1, 0);
  // Authoritative entries with NEWER epoch - this is the key difference!
  olog.log.push_back(mk_ple_mod(obj_3, eversion_t(2, 1), eversion_t()));
  olog.log.push_back(mk_ple_mod(obj_4, eversion_t(2, 2), eversion_t()));
  olog.log.push_back(mk_ple_mod(obj_0, eversion_t(2, 3), eversion_t()));
  olog.log.push_back(mk_ple_mod(obj_5, eversion_t(2, 4), eversion_t()));
  olog.log.push_back(mk_ple_mod(obj_1, eversion_t(2, 5), eversion_t()));
  olog.log.push_back(mk_ple_mod(obj_2, eversion_t(2, 6), eversion_t()));

  olog.head = eversion_t(2, 6);
  olog.index();

  pg_info_t oinfo;
  oinfo.last_update = eversion_t(2, 6);
  oinfo.last_complete = eversion_t();
  oinfo.log_tail = eversion_t(2, 0);
  oinfo.last_backfill = hobject_t::get_max();

  // Perform merge_log - this should handle the existing missing list correctly
  LogHandler h;
  bool dirty_info = false;
  bool dirty_big_info = false;

  merge_log(
    oinfo, std::move(olog), pg_shard_t(1, shard_id_t(0)), info,
    pg_pool_t(), pg_shard_t(), &h, dirty_info, dirty_big_info, false);

  // Recover objects in the order shown in the logs
  pg_info_t recovery_info;
  recovery_info.last_update = eversion_t(2, 2);
  recovery_info.last_complete = eversion_t();

  // Recover out of order.
  recover_got(obj_3, eversion_t(2, 1), recovery_info);
  // Skip v2
  recover_got(obj_0, eversion_t(2, 3), recovery_info);
  recover_got(obj_5, eversion_t(2, 4), recovery_info);
  recover_got(obj_1, eversion_t(2, 5), recovery_info);
  recover_got(obj_2, eversion_t(2, 6), recovery_info);
  // Now to v2.

  recover_got(obj_4, eversion_t(2, 2), recovery_info);

  ASSERT_FALSE(missing.have_missing());
  ASSERT_EQ(0, missing.get_rmissing().size());
}

// Test basic invariant: after merge_log with epoch change, missing and rmissing
// sizes must match. This is the fundamental consistency check.
TEST_F(PGLogTest, merge_log_epoch_change_basic) {
  clear();

  // Create objects matching the log scenario
  hobject_t obj_0, obj_1;

  obj_0.set_hash(0);
  obj_1.set_hash(1);

  // Set up the initial missing list with ALL 14 objects at epoch 1 versions
  missing.add(obj_0, eversion_t(1, 1), eversion_t(), false);
  missing.add(obj_1, eversion_t(1, 2), eversion_t(), false);

  missing.flush();

  // Build the divergent log (what we have locally) - epoch 1
  // This represents one branch of history
  log.tail = eversion_t(1, 0);
  // Divergent entries matching the actual log scenario
  log.log.push_back(mk_ple_mod(obj_0, eversion_t(1, 1), eversion_t()));
  log.log.push_back(mk_ple_mod(obj_1, eversion_t(1, 2), eversion_t()));

  log.head = eversion_t(1, 2);
  log.index();

  pg_info_t info;
  info.last_update = eversion_t(1, 2);
  info.last_complete = eversion_t();
  info.log_tail = eversion_t(1, 0);
  info.last_backfill = hobject_t::get_max();

  // Build the authoritative log (olog) - epoch 2 (NEWER epoch!)
  // This represents the authoritative branch that extends the head
  IndexedLog olog;
  olog.tail = eversion_t(1, 0);
  // Authoritative entries with NEWER epoch - this is the key difference!
  olog.log.push_back(mk_ple_mod(obj_1, eversion_t(2, 1), eversion_t()));
  olog.log.push_back(mk_ple_mod(obj_0, eversion_t(2, 2), eversion_t()));

  olog.head = eversion_t(2, 2);
  olog.index();

  pg_info_t oinfo;
  oinfo.last_update = eversion_t(2, 2);
  oinfo.last_complete = eversion_t(2, 2);
  oinfo.log_tail = eversion_t(1, 0);
  oinfo.last_backfill = hobject_t::get_max();

  // Perform merge_log - this should handle the existing missing list correctly
  LogHandler h;
  bool dirty_info = false;
  bool dirty_big_info = false;

  merge_log(
    oinfo, std::move(olog), pg_shard_t(1, shard_id_t(0)), info,
    pg_pool_t(), pg_shard_t(), &h, dirty_info, dirty_big_info, false);

  // Revers missing should be same length as missing!
  ASSERT_EQ(2, missing.num_missing());
  ASSERT_EQ(2, missing.get_rmissing().size());
}

// merge_log extending the head: a divergent partial write that the local
// shard took part in must be undone for a zone-1 shard as for its zone-0 twin.
TEST_F(PGLogTest, merge_log_divergent_partial_write_zone1_shard) {
  const pg_pool_t pool = mk_stretch_pool(3, 2);
  for (shard_id_t shard : {shard_id_t(1), shard_id_t(4)}) {
    clear();
    hobject_t a = mk_obj(1);
    hobject_t b = mk_obj(2);
    pg_info_t info;
    info.last_backfill = hobject_t::get_max();
    log.tail = eversion_t(1, 0);
    log.add(mk_ple_mod(a, eversion_t(1, 1), eversion_t(1, 0)));
    pg_log_entry_t partial = mk_ple_mod(a, eversion_t(1, 2), eversion_t(1, 1));
    partial.written_shards.insert(shard_id_t(0));
    partial.written_shards.insert(shard_id_t(1));
    log.add(partial);
    info.last_update = info.last_complete = log.head;

    pg_log_t olog;
    olog.tail = eversion_t(1, 0);
    olog.log.push_back(mk_ple_mod(a, eversion_t(1, 1), eversion_t(1, 0)));
    olog.log.push_back(mk_ple_mod(b, eversion_t(2, 3), eversion_t(1, 0)));
    olog.head = eversion_t(2, 3);
    pg_info_t oinfo;
    oinfo.last_update = olog.head;
    oinfo.last_backfill = hobject_t::get_max();

    LogHandler h;
    bool dirty_info = false;
    bool dirty_big_info = false;
    merge_log(oinfo, std::move(olog), pg_shard_t(1, shard_id_t(0)), info,
              pool, pg_shard_t(0, shard), &h, dirty_info, dirty_big_info,
              true);

    EXPECT_EQ(eversion_t(2, 3), info.last_update) << "shard " << shard;
    EXPECT_TRUE(h.removed.contains(a)) << "shard " << shard;
    ASSERT_TRUE(missing.is_missing(a)) << "shard " << shard;
    EXPECT_EQ(eversion_t(1, 1), missing.get_items().at(a).need)
      << "shard " << shard;
    EXPECT_TRUE(missing.is_missing(b)) << "shard " << shard;
  }
}

// rewind_divergent_log on a zone-1 shard matches written_shards by relative id.
TEST_F(PGLogTest, rewind_divergent_log_partial_write_zone1_shard) {
  const pg_pool_t pool = mk_stretch_pool(3, 2);
  for (shard_id_t shard : {shard_id_t(1), shard_id_t(4)}) {
    clear();
    hobject_t a = mk_obj(1);
    hobject_t b = mk_obj(2);
    pg_info_t info;
    info.last_backfill = hobject_t::get_max();
    log.tail = eversion_t(1, 0);
    log.add(mk_ple_mod(a, eversion_t(1, 1), eversion_t(1, 0)));
    log.add(mk_ple_mod(b, eversion_t(1, 2), eversion_t(1, 0)));
    pg_log_entry_t wrote_a = mk_ple_mod(a, eversion_t(1, 3), eversion_t(1, 1));
    wrote_a.written_shards.insert(shard_id_t(0));
    wrote_a.written_shards.insert(shard_id_t(1));
    log.add(wrote_a);
    pg_log_entry_t skipped_b = mk_ple_mod(b, eversion_t(1, 4), eversion_t(1, 2));
    skipped_b.written_shards.insert(shard_id_t(0));
    skipped_b.written_shards.insert(shard_id_t(2));
    log.add(skipped_b);
    info.last_update = info.last_complete = log.head;

    LogHandler h;
    bool dirty_info = false;
    bool dirty_big_info = false;
    rewind_divergent_log(eversion_t(1, 2), info, &h, dirty_info,
                         dirty_big_info, true, pg_shard_t(0, shard), pool);

    EXPECT_EQ(eversion_t(1, 2), info.last_update) << "shard " << shard;
    EXPECT_TRUE(h.removed.contains(a)) << "shard " << shard;
    ASSERT_TRUE(missing.is_missing(a)) << "shard " << shard;
    EXPECT_EQ(eversion_t(1, 1), missing.get_items().at(a).need)
      << "shard " << shard;
    EXPECT_FALSE(h.removed.contains(b)) << "shard " << shard;
    EXPECT_FALSE(missing.is_missing(b)) << "shard " << shard;
  }
}

// proc_replica_log for a peer in zone 1 matches written_shards by relative id.
TEST_F(PGLogTest, proc_replica_log_partial_write_zone1_peer) {
  const pg_pool_t pool = mk_stretch_pool(3, 2);
  for (shard_id_t from_shard : {shard_id_t(2), shard_id_t(5)}) {
    clear();
    hobject_t a = mk_obj(1);
    hobject_t b = mk_obj(2);
    log.tail = eversion_t(1, 0);
    log.add(mk_ple_mod(a, eversion_t(1, 1), eversion_t(1, 0)));
    log.add(mk_ple_mod(b, eversion_t(1, 2), eversion_t(1, 0)));

    pg_log_t olog;
    olog.tail = eversion_t(1, 0);
    olog.log.push_back(mk_ple_mod(a, eversion_t(1, 1), eversion_t(1, 0)));
    olog.log.push_back(mk_ple_mod(b, eversion_t(1, 2), eversion_t(1, 0)));
    pg_log_entry_t wrote_a = mk_ple_mod(a, eversion_t(1, 3), eversion_t(1, 1));
    wrote_a.written_shards.insert(shard_id_t(0));
    wrote_a.written_shards.insert(shard_id_t(2));
    olog.log.push_back(wrote_a);
    pg_log_entry_t skipped_b = mk_ple_mod(b, eversion_t(1, 4), eversion_t(1, 2));
    skipped_b.written_shards.insert(shard_id_t(0));
    skipped_b.written_shards.insert(shard_id_t(1));
    olog.log.push_back(skipped_b);
    olog.head = eversion_t(1, 4);

    pg_info_t oinfo;
    oinfo.last_update = oinfo.last_complete = olog.head;
    oinfo.log_tail = olog.tail;
    oinfo.last_backfill = hobject_t::get_max();
    pg_missing_t omissing;
    proc_replica_log(oinfo, olog, omissing, pg_shard_t(2, from_shard),
                     pg_shard_t(0, shard_id_t(0)), true, pool);

    EXPECT_EQ(eversion_t(1, 2), oinfo.last_update) << "from " << from_shard;
    ASSERT_TRUE(omissing.is_missing(a)) << "from " << from_shard;
    EXPECT_EQ(eversion_t(1, 1), omissing.get_items().at(a).need)
      << "from " << from_shard;
    EXPECT_FALSE(omissing.is_missing(b)) << "from " << from_shard;
  }
}

// _merge_object_divergent_entries expects a relative shard: an absolute
// zone-1 id does not match the relative ids in written_shards.
TEST_F(PGLogTest, merge_object_divergent_entries_needs_relative_shard) {
  for (auto [shard, participated] : {std::pair{shard_id_t(1), true},
                                     std::pair{shard_id_t(4), false}}) {
    clear();
    hobject_t hoid = mk_obj(1);
    mempool::osd_pglog::list<pg_log_entry_t> orig_entries;
    pg_log_entry_t entry = mk_ple_mod(hoid, eversion_t(10, 100),
                                      eversion_t(10, 99));
    entry.written_shards.insert(shard_id_t(0));
    entry.written_shards.insert(shard_id_t(1));
    orig_entries.push_back(entry);
    log.add(mk_ple_mod(hoid, eversion_t(11, 110), eversion_t(10, 99)));

    pg_info_t oinfo;
    oinfo.last_backfill = hobject_t::get_max();
    LogHandler rollbacker;
    _merge_object_divergent_entries(log, hoid, orig_entries, oinfo,
                                    log.get_can_rollback_to(), missing,
                                    &rollbacker, true, shard, this);
    EXPECT_EQ(participated, rollbacker.removed.contains(hoid))
      << "shard " << shard;
    EXPECT_EQ(participated, missing.is_missing(hoid)) << "shard " << shard;
  }
}

// reset_complete_to with an empty log, and with an oldest need beyond the
// log head.
TEST_F(PGLogTest, reset_complete_to_empty_log_and_need_beyond_head) {
  hobject_t a = mk_obj(1);
  {
    clear();
    log.tail = log.head = eversion_t(5, 12);
    missing.add(a, eversion_t(5, 10), eversion_t(), false);
    pg_info_t info;
    info.last_update = info.last_complete = eversion_t(5, 12);
    reset_complete_to(&info, true);
    EXPECT_TRUE(log.complete_to == log.log.end());
    EXPECT_EQ(eversion_t(5, 9), info.last_complete);
    EXPECT_TRUE(info.has_missing());
  }
  {
    clear();
    log.tail = log.head = eversion_t(5, 12);
    missing.add(a, eversion_t(5, 10), eversion_t(), false);
    pg_info_t info;
    info.last_update = info.last_complete = eversion_t(5, 12);
    reset_complete_to(&info, false);
    EXPECT_TRUE(log.complete_to == log.log.end());
    EXPECT_EQ(eversion_t(), info.last_complete);
  }
  {
    clear();
    log.tail = log.head = eversion_t(5, 12);
    pg_info_t info;
    info.last_update = info.last_complete = eversion_t(5, 12);
    reset_complete_to(&info, true);
    EXPECT_TRUE(log.complete_to == log.log.end());
    EXPECT_EQ(eversion_t(5, 12), info.last_complete);
    reset_complete_to(nullptr, true);
    EXPECT_TRUE(log.complete_to == log.log.end());
  }
  {
    clear();
    log.tail = eversion_t(1, 0);
    log.add(mk_ple_mod(mk_obj(2), eversion_t(1, 1), eversion_t(1, 0)));
    log.add(mk_ple_mod(mk_obj(3), eversion_t(1, 2), eversion_t(1, 0)));
    log.add(mk_ple_mod(mk_obj(4), eversion_t(1, 3), eversion_t(1, 0)));
    missing.add(a, eversion_t(1, 7), eversion_t(), false);
    pg_info_t info;
    info.last_update = info.last_complete = eversion_t(1, 3);
    reset_complete_to(&info, true);
    ASSERT_TRUE(log.complete_to != log.log.end());
    EXPECT_EQ(eversion_t(1, 3), log.complete_to->version);
    EXPECT_EQ(eversion_t(1, 2), info.last_complete);
  }
}

// Rebuilding the missing set of a zone-1 shard with the pool matches
// written_shards by relative id.
TEST_F(PGLogTestRebuildMissing, read_log_and_missing_rebuild_zone1_shard) {
  const pg_pool_t pool = mk_stretch_pool(3, 2);
  hobject_t written = mk_obj(20);
  hobject_t skipped = mk_obj(21);
  log.tail = eversion_t(6, 2);
  pg_log_entry_t wrote = mk_ple_mod(written, eversion_t(6, 3), eversion_t(6, 1));
  wrote.written_shards.insert(shard_id_t(0));
  wrote.written_shards.insert(shard_id_t(1));
  log.add(wrote);
  pg_log_entry_t skip = mk_ple_mod(skipped, eversion_t(6, 4), eversion_t(6, 1));
  skip.written_shards.insert(shard_id_t(0));
  skip.written_shards.insert(shard_id_t(2));
  log.add(skip);
  info.pgid = spg_t(pg_t(1, 1), shard_id_t(4));
  info.log_tail = log.tail;
  info.last_update = log.head;
  info.last_complete = eversion_t(6, 2);

  hobject_t log_hoid;
  log_hoid.pool = 1;
  log_hoid.oid = "log";
  ghobject_t log_oid(log_hoid);
  ObjectStore::Transaction t;
  map<string, bufferlist> km;
  mark_log_for_rewrite();
  write_log_and_missing(t, &km, test_coll, log_oid, true);
  bufferlist priors;
  encode(map<eversion_t, hobject_t>(), priors);
  km["divergent_priors"] = priors;
  t.omap_setkeys(test_coll, log_oid, km);
  ASSERT_EQ(0, store->queue_transaction(ch, std::move(t)));

  clear();
  ostringstream err;
  read_log_and_missing(store.get(), ch, log_oid, info, err, false, true,
                       false, &pool);
  ASSERT_EQ(2u, log.log.size());
  ASSERT_TRUE(missing.is_missing(written));
  EXPECT_EQ(eversion_t(6, 3), missing.get_items().at(written).need);
  EXPECT_FALSE(missing.is_missing(skipped));
}
TEST_F(PGLogTest, indexed_log_flat_maps_and_extra_reqids) {
  hobject_t obj1 = mk_obj(11);
  hobject_t obj2 = mk_obj(12);
  osd_reqid_t r1(entity_name_t::CLIENT(1), 1, 1);
  osd_reqid_t r2(entity_name_t::CLIENT(1), 1, 2);
  osd_reqid_t r_extra(entity_name_t::CLIENT(2), 1, 10);

  // Lazy index with empty extra_caller_ops
  add(mk_ple_mod(obj1, eversion_t(1, 1), eversion_t(0, 0), r1));
  add(mk_ple_mod(obj1, eversion_t(1, 2), eversion_t(1, 1), r2));
  EXPECT_TRUE(get_log().logged_object(obj1));
  EXPECT_FALSE(get_log().logged_object(obj2));
  auto obj_it = get_log().objects.find(obj1);
  ASSERT_NE(obj_it, get_log().objects.end());
  EXPECT_EQ(obj_it->second->version, eversion_t(1, 2));
  EXPECT_TRUE(get_log().logged_req(r1));
  EXPECT_FALSE(get_log().logged_req(r_extra));

  eversion_t v;
  version_t uv = 0;
  int rc = 0;
  vector<pg_log_op_return_item_t> op_returns;
  EXPECT_TRUE(get_log().get_request(r1, &v, &uv, &rc, &op_returns));
  EXPECT_EQ(v, eversion_t(1, 1));
  EXPECT_FALSE(get_log().get_request(r_extra, &v, &uv, &rc, &op_returns));

  // Add entry with extra_reqids after index was already built
  pg_log_entry_t e3 = mk_ple_mod(obj2, eversion_t(1, 3), eversion_t(0, 0),
                                 osd_reqid_t(entity_name_t::CLIENT(1), 1, 3));
  e3.extra_reqids.emplace_back(r_extra, 77);
  e3.extra_reqid_return_codes.emplace(0u, -EIO);
  add(e3);
  EXPECT_TRUE(get_log().logged_req(r_extra));
  EXPECT_TRUE(get_log().get_request(r_extra, &v, &uv, &rc, &op_returns));
  EXPECT_EQ(v, eversion_t(1, 3));
  EXPECT_EQ(uv, 77u);
  EXPECT_EQ(rc, -EIO);

  // Trim moves trimmed entries to dups & dup_index and unindexes extra_caller_ops
  pg_info_t info;
  info.last_update = eversion_t(1, 3);
  info.last_complete = eversion_t(1, 3);
  LogHandler h;
  roll_forward_to(eversion_t(1, 3), &info, &h);
  trim(eversion_t(1, 3), info, true, false);
  EXPECT_TRUE(get_log().get_request(r1, &v, &uv, &rc, &op_returns));
  EXPECT_TRUE(get_log().get_request(r_extra, &v, &uv, &rc, &op_returns));
  EXPECT_EQ(rc, -EIO);
}

namespace {
struct pglog_key_ops {
  std::set<std::string> removed;
  std::set<std::string> single;
  std::vector<std::pair<std::string, std::string>> ranges;
};

pglog_key_ops get_key_ops(ObjectStore::Transaction& t)
{
  using T = ObjectStore::Transaction;
  pglog_key_ops r;
  for (auto i = t.begin(); i.have_op();) {
    auto op = i.decode_op();
    switch (op->op) {
    case T::OP_TOUCH:
      break;
    case T::OP_OMAP_RMKEYS: {
      std::set<std::string> keys;
      i.decode_keyset(keys);
      auto& out = op->hint == T::OMAP_RMKEYS_HINT_SINGLE_DELETE ? r.single : r.removed;
      out.insert(keys.begin(), keys.end());
      break;
    }
    case T::OP_OMAP_RMKEYRANGE: {
      std::string first = i.decode_string();
      std::string last = i.decode_string();
      r.ranges.emplace_back(first, last);
      break;
    }
    case T::OP_OMAP_SETKEYS: {
      std::map<std::string, bufferlist> keys;
      i.decode_attrset(keys);
      break;
    }
    default:
      ceph_abort_msg("unexpected op");
    }
  }
  return r;
}

std::string log_key(eversion_t v)
{
  return v.get_key_name();
}

std::string dup_key(eversion_t v)
{
  pg_log_dup_t d;
  d.version = v;
  return d.get_key_name();
}
} // namespace

// Only log entries and dups written exactly once, and not in a range removed
// by the same write, are removed with a single delete.
class PGLogSingleDeleteTest : public PGLogTest {
public:
  coll_t coll{spg_t(pg_t(1, 1))};
  ghobject_t log_oid;
  list<hobject_t> removed_objs;
  TestHandler h{removed_objs};
  pg_info_t info;
  std::map<std::string, bufferlist> km;

  void SetUp() override {
    PGLogTest::SetUp();
    hobject_t hoid;
    hoid.pool = 1;
    hoid.oid = "log";
    log_oid = ghobject_t(hoid);
    set_conf("osd_pg_log_single_delete", "true");
  }
  void TearDown() override {
    auto& conf = g_ceph_context->_conf;
    for (auto& [k, v] : saved_conf) {
      conf.set_val_or_die(k, v);
    }
    conf.apply_changes(nullptr);
    PGLogTest::TearDown();
  }
  // options set by a test, with the values TearDown restores
  std::map<std::string, std::string> saved_conf;
  void set_conf(const std::string& k, const std::string& v) {
    auto& conf = g_ceph_context->_conf;
    if (!saved_conf.count(k)) {
      ASSERT_EQ(0, conf.get_val(k, &saved_conf[k]));
    }
    conf.set_val_or_die(k, v);
    conf.apply_changes(nullptr);
  }
  void append(eversion_t v, bool extra_reqid = false) {
    pg_log_entry_t e = mk_ple_mod(
      mk_obj(v.version), v, eversion_t(),
      osd_reqid_t(entity_name_t::CLIENT(1), 0, v.version));
    if (extra_reqid) {
      e.extra_reqids.emplace_back(
        osd_reqid_t(entity_name_t::CLIENT(2), 0, v.version), v.version);
    }
    add(e);
    roll_forward_to(v, &info, &h);
    info.last_update = info.last_complete = v;
  }
  void append(unsigned from, unsigned to) {
    for (unsigned v = from; v <= to; ++v) {
      append(eversion_t(1, v));
    }
  }
  pglog_key_ops write() {
    ObjectStore::Transaction t;
    km.clear();
    write_log_and_missing(t, &km, coll, log_oid, false);
    return get_key_ops(t);
  }
  void trim_to(eversion_t v) {
    trim(v, info);
  }
};

TEST_F(PGLogSingleDeleteTest, trim_written_once) {
  append(1, 4);
  auto ops = write();
  EXPECT_EQ(4u, km.size());
  EXPECT_TRUE(ops.single.empty());
  for (auto& e : log.log) {
    EXPECT_EQ(pg_log_sd_state_t::ONCE, e.sd_state);
  }
  trim_to(eversion_t(1, 2));
  ops = write();
  EXPECT_EQ((std::set<std::string>{log_key({1, 1}), log_key({1, 2})}), ops.single);
  EXPECT_TRUE(ops.removed.empty());
  EXPECT_TRUE(ops.ranges.empty());
}

TEST_F(PGLogSingleDeleteTest, trim_never_written) {
  append(1, 4);
  trim_to(eversion_t(1, 2));
  auto ops = write();
  EXPECT_TRUE(ops.single.empty());
  EXPECT_EQ((std::set<std::string>{log_key({1, 1}), log_key({1, 2})}), ops.removed);
}

TEST_F(PGLogSingleDeleteTest, option_off) {
  set_conf("osd_pg_log_single_delete", "false");
  append(1, 4);
  write();
  trim_to(eversion_t(1, 2));
  auto ops = write();
  EXPECT_TRUE(ops.single.empty());
  EXPECT_EQ(2u, ops.removed.size());
}

TEST_F(PGLogSingleDeleteTest, rewritten_entries) {
  append(1, 4);
  write();
  mark_dirty_from(eversion_t(1, 3));
  auto ops = write();
  ASSERT_EQ(1u, ops.ranges.size());
  EXPECT_EQ(pg_log_sd_state_t::ONCE, log.log.begin()->sd_state);
  EXPECT_EQ(pg_log_sd_state_t::UNSAFE, log.log.rbegin()->sd_state);
  append(5, 5);
  write();
  trim_to(eversion_t(1, 5));
  ops = write();
  EXPECT_EQ((std::set<std::string>{log_key({1, 1}), log_key({1, 2}), log_key({1, 5})}),
            ops.single);
  EXPECT_EQ((std::set<std::string>{log_key({1, 3}), log_key({1, 4})}), ops.removed);
}

TEST_F(PGLogSingleDeleteTest, trimmed_inside_rewrite) {
  append(1, 4);
  write();
  trim_to(eversion_t(1, 2));
  mark_log_for_rewrite();
  auto ops = write();
  EXPECT_TRUE(ops.single.empty());
  EXPECT_EQ((std::set<std::string>{log_key({1, 1}), log_key({1, 2})}), ops.removed);
  for (auto& e : log.log) {
    EXPECT_EQ(pg_log_sd_state_t::UNSAFE, e.sd_state);
  }
}

TEST_F(PGLogSingleDeleteTest, divergent_rewind) {
  append(1, 6);
  write();
  bool dirty_info = false, dirty_big_info = false;
  rewind_divergent_log(eversion_t(1, 4), info, &h, dirty_info, dirty_big_info,
                       false, pg_shard_t(), test_pool);
  auto ops = write();
  EXPECT_EQ(1u, ops.ranges.size());
  for (unsigned v = 2; v <= 4; ++v) {
    append(eversion_t(2, 4 + v));
  }
  write();
  trim_to(eversion_t(2, 7));
  ops = write();
  // the rewind removed 1'5 and 1'6 by range and rewrote nothing
  EXPECT_EQ((std::set<std::string>{log_key({1, 1}), log_key({1, 2}), log_key({1, 3}),
                                   log_key({1, 4}), log_key({2, 6}), log_key({2, 7})}),
            ops.single);
  EXPECT_TRUE(ops.removed.empty());
}

TEST_F(PGLogSingleDeleteTest, dups) {
  set_conf("osd_pg_log_dups_tracked", "4");
  append(1, 3);
  append(eversion_t(1, 4), true);
  append(5, 6);
  write();
  trim_to(eversion_t(1, 4));   // 1'3 and 1'4 (with its extra reqid) become dups
  auto ops = write();
  EXPECT_EQ(4u, ops.single.size());
  EXPECT_TRUE(km.count(dup_key({1, 3})));
  EXPECT_TRUE(km.count(dup_key({1, 4})));
  append(7, 10);
  write();
  trim_to(eversion_t(1, 9));   // dups 1'7..1'9 push out 1'3 and 1'4
  ops = write();
  EXPECT_TRUE(ops.single.count(dup_key({1, 3})));
  EXPECT_FALSE(ops.single.count(dup_key({1, 4})));
  EXPECT_TRUE(ops.removed.count(dup_key({1, 4})));
  for (unsigned v = 5; v <= 9; ++v) {
    EXPECT_TRUE(ops.single.count(log_key({1, v})));
  }
}

// merge_log_dups removes the dups of entries a tail extension splices back in
// with a regular delete, so the dups made when those entries are trimmed again
// must not be single-deleted.
TEST_F(PGLogSingleDeleteTest, dup_after_tail_extension) {
  append(1, 6);
  write();
  trim_to(eversion_t(1, 3));
  write();
  ASSERT_EQ(3u, log.dups.size());
  pg_log_t olog;
  for (unsigned v = 1; v <= 6; ++v) {
    olog.log.push_back(mk_ple_mod(
      mk_obj(v), eversion_t(1, v), eversion_t(),
      osd_reqid_t(entity_name_t::CLIENT(1), 0, v)));
  }
  olog.head = eversion_t(1, 6);
  pg_info_t oinfo;
  oinfo.last_update = oinfo.last_complete = olog.head;
  bool dirty_info = false, dirty_big_info = false;
  merge_log(oinfo, std::move(olog), pg_shard_t(1, shard_id_t::NO_SHARD), info,
            test_pool, pg_shard_t(), &h, dirty_info, dirty_big_info, false);
  ASSERT_EQ(6u, log.log.size());
  ASSERT_EQ(0u, log.dups.size());
  write();
  trim_to(eversion_t(1, 3));
  write();
  set_conf("osd_pg_log_dups_tracked", "0");
  trim_to(eversion_t(1, 4));
  auto ops = write();
  for (unsigned v = 1; v <= 3; ++v) {
    EXPECT_FALSE(ops.single.count(dup_key({1, v}))) << v;
    EXPECT_TRUE(ops.removed.count(dup_key({1, v}))) << v;
  }
}

TEST_F(PGLogSingleDeleteTest, rewound_versions_merged_again) {
  append(1, 6);
  write();
  bool dirty_info = false, dirty_big_info = false;
  rewind_divergent_log(eversion_t(1, 4), info, &h, dirty_info, dirty_big_info,
                       false, pg_shard_t(), test_pool);
  write();
  // the authoritative log has the rewound versions, so merge_log puts their
  // keys again over the range delete
  pg_log_t olog;
  for (unsigned v = 1; v <= 6; ++v) {
    olog.log.push_back(mk_ple_mod(
      mk_obj(v), eversion_t(1, v), eversion_t(),
      osd_reqid_t(entity_name_t::CLIENT(1), 0, v)));
  }
  olog.head = eversion_t(1, 6);
  pg_info_t oinfo;
  oinfo.last_update = oinfo.last_complete = olog.head;
  merge_log(oinfo, std::move(olog), pg_shard_t(1, shard_id_t::NO_SHARD), info,
            test_pool, pg_shard_t(), &h, dirty_info, dirty_big_info, false);
  ASSERT_EQ(eversion_t(1, 6), log.head);
  write();
  // merge_log rewrote the log from the rewind point
  for (auto& e : log.log) {
    EXPECT_EQ(e.version >= eversion_t(1, 4) ? pg_log_sd_state_t::UNSAFE
                                            : pg_log_sd_state_t::ONCE,
              e.sd_state) << e.version;
  }
  info.last_complete = eversion_t(1, 6);
  trim_to(eversion_t(1, 6));
  auto ops = write();
  EXPECT_EQ((std::set<std::string>{log_key({1, 1}), log_key({1, 2}), log_key({1, 3})}),
            ops.single);
  EXPECT_EQ((std::set<std::string>{log_key({1, 4}), log_key({1, 5}), log_key({1, 6})}),
            ops.removed);
}

// PG log writes on BlueStore with the RocksDB single delete checker on: no
// violation, and after a full compaction the stored keys match the log.
class PGLogSingleDeleteStoreTest : public PGLogSingleDeleteTest,
                                   public StoreTestFixture {
public:
  ObjectStore::CollectionHandle ch;
  PGLogSingleDeleteStoreTest() : StoreTestFixture("bluestore") {}

  void SetUp() override {
    set_conf("rocksdb_single_delete_check", "true");
    StoreTestFixture::SetUp();
    PGLogSingleDeleteTest::SetUp();
    ch = store->create_new_collection(coll);
    ObjectStore::Transaction t;
    t.create_collection(coll, 0);
    t.touch(coll, log_oid);
    ASSERT_EQ(0, store->queue_transaction(ch, std::move(t)));
  }
  void TearDown() override {
    ch.reset();
    StoreTestFixture::TearDown();
    PGLogSingleDeleteTest::TearDown();
  }
  uint64_t rocksdb_counter(const std::string& name) {
    return lsm_counter(store.get(), name);
  }
  void write_to_store() {
    ObjectStore::Transaction t;
    km.clear();
    write_log_and_missing(t, &km, coll, log_oid, false);
    if (!km.empty()) {
      t.omap_setkeys(coll, log_oid, km);
    }
    ASSERT_EQ(0, store->queue_transaction(ch, std::move(t)));
  }
  void reload() {
    clear();
    std::ostringstream err;
    read_log_and_missing(store.get(), ch, log_oid, info, err, false, false);
    for (auto& e : log.log) {
      ASSERT_EQ(pg_log_sd_state_t::UNSAFE, e.sd_state);
    }
  }
  // A key that comes back after a wrong single delete is stored but not in
  // memory. Dups of an entry's extra reqids share its key, and trimming the
  // first dup of a version removes the key while the others stay in memory,
  // so the store may hold fewer dup keys than memory.
  void check_stored_keys() {
    bufferlist header;
    std::map<std::string, bufferlist> stored;
    ASSERT_EQ(0, store->omap_get(ch, log_oid, &header, &stored));
    std::set<std::string> entries, dups, stored_entries;
    for (auto& e : log.log) {
      entries.insert(e.get_key_name());
    }
    for (auto& d : log.dups) {
      dups.insert(d.get_key_name());
    }
    for (auto& [k, v] : stored) {
      if (isdigit(k[0])) {
        stored_entries.insert(k);
      } else if (k.starts_with("dup_")) {
        EXPECT_TRUE(dups.count(k)) << k << " is stored but was trimmed";
      }
    }
    ASSERT_EQ(entries, stored_entries);
  }
};

TEST_F(PGLogSingleDeleteStoreTest, entry_below_tail_reported) {
  append(1, 6);
  write_to_store();
  auto written = km;
  trim_to(eversion_t(1, 3));
  write_to_store();
  {
    clear();
    std::ostringstream err;
    read_log_and_missing(store.get(), ch, log_oid, info, err, false, false);
    EXPECT_EQ("", err.str());
    EXPECT_EQ(3u, log.log.size());
  }
  // a trimmed key that came back, as after a lost delete
  ObjectStore::Transaction t;
  std::map<std::string, bufferlist> back{{log_key({1, 2}), written.at(log_key({1, 2}))}};
  t.omap_setkeys(coll, log_oid, back);
  ASSERT_EQ(0, store->queue_transaction(ch, std::move(t)));
  clear();
  std::ostringstream err;
  read_log_and_missing(store.get(), ch, log_oid, info, err, false, false);
  EXPECT_NE(std::string::npos,
            err.str().find("1 entries at or below log_tail 1'3, from 1'2")) << err.str();
  // without single deletes there is nothing to check for
  set_conf("osd_pg_log_single_delete", "false");
  clear();
  std::ostringstream err_off;
  read_log_and_missing(store.get(), ch, log_oid, info, err_off, false, false);
  EXPECT_EQ("", err_off.str());
}

TEST_F(PGLogSingleDeleteStoreTest, random_sequence) {
  // a short dup list, so that trims remove dups too
  set_conf("osd_pg_log_dups_tracked", "20");
  constexpr int steps = 600;
  constexpr size_t min_entries = 4;  // to trim or rewind from
  constexpr size_t max_rewind = 3;
  enum step_t { APPEND, TRIM, REWIND, REWRITE, RELOAD, COMPACT };
  // relative frequencies, in step_t order
  std::discrete_distribution<int> pick_step({55, 20, 10, 5, 5, 5});
  std::uniform_int_distribution<unsigned> appends(1, 4);
  std::bernoulli_distribution extra_reqid(1.0 / 8);
  std::mt19937 rng(1225);
  epoch_t epoch = 1;
  version_t version = 0;
  bool dirty_info = false, dirty_big_info = false;
  for (int step = 0; step < steps; ++step) {
    switch (log.log.size() < min_entries ? APPEND : pick_step(rng)) {
    case APPEND:
      for (unsigned n = appends(rng); n > 0; --n) {
        append(eversion_t(epoch, ++version), extra_reqid(rng));
      }
      break;
    case TRIM: {
      auto p = log.log.begin();
      std::advance(p, rng() % (log.log.size() - 1));
      trim_to(p->version);
      break;
    }
    case REWIND: {
      auto p = log.log.rbegin();
      std::advance(p, 1 + rng() % std::min(max_rewind, log.log.size() - 1));
      rewind_divergent_log(p->version, info, &h, dirty_info, dirty_big_info,
                           false, pg_shard_t(), test_pool);
      info.last_complete = info.last_update;
      ++epoch;
      break;
    }
    case REWRITE:
      mark_log_for_rewrite();
      break;
    case RELOAD:
      write_to_store();
      reload();
      continue;
    case COMPACT:
      write_to_store();
      store->compact();
      check_stored_keys();
      continue;
    }
    write_to_store();
  }
  write_to_store();
  store->compact();
  check_stored_keys();
  EXPECT_LT(0u, rocksdb_counter("single_delete"));
  EXPECT_LT(0u, rocksdb_counter("single_delete_checked"));
  EXPECT_EQ(0u, rocksdb_counter("single_delete_violations"));
  std::cout << "single deletes " << rocksdb_counter("single_delete") << std::endl;
}
