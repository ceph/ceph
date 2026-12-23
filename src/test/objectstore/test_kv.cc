// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <algorithm>
#include <common/pretty_binary.h>
#include <stdio.h>
#include <string.h>
#include <iostream>
#include <string>
#include <random>
#include <time.h>
#include <sys/mount.h>
#include "kv/KeyValueDB.h"
#include "kv/RocksDBStore.h"
#include "include/Context.h"
#include "common/ceph_argparse.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "global/global_init.h"
#include "common/Cond.h"
#include "common/errno.h"
#include "include/stringify.h"
#include "common/ceph_json.h"
#include "lsm_counter.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include <gtest/gtest.h>
#include <fmt/format.h>
#include <filesystem>
#include <fstream>

using namespace std;

std::string gen_random_string(size_t size) {
  std::string s;
  for (size_t i = 0; i < size; i++) {
    s.push_back(rand());
  }
  return s;
}

class KVTest : public ::testing::TestWithParam<const char*> {
public:
  boost::scoped_ptr<KeyValueDB> db;

  KVTest() : db(0) {}

  string _bl_to_str(bufferlist val) {
    string str(val.c_str(), val.length());
    return str;
  }

  void rm_r(string path) {
    string cmd = string("rm -r ") + path;
    cout << "==> " << cmd << std::endl;
    int r = ::system(cmd.c_str());
    if (r) {
      cerr << "failed with exit code " << r
	   << ", continuing anyway" << std::endl;
    }
  }

  void init() {
    cout << "Creating " << string(GetParam()) << "\n";
    db.reset(KeyValueDB::create(g_ceph_context, string(GetParam()),
				"kv_test_temp_dir"));
  }
  void fini() {
    db.reset(NULL);
  }

  // the column family of every SST of the (closed) store
  void sst_column_families(std::map<std::filesystem::path, std::string>* out) {
    rocksdb::Options options;
    std::vector<std::string> names;
    ASSERT_TRUE(rocksdb::DB::ListColumnFamilies(options, "kv_test_temp_dir",
                                                &names).ok());
    std::vector<rocksdb::ColumnFamilyDescriptor> cfs;
    for (auto& name : names) {
      cfs.emplace_back(name, rocksdb::ColumnFamilyOptions());
    }
    std::vector<rocksdb::ColumnFamilyHandle*> handles;
    rocksdb::DB* rdb = nullptr;
    ASSERT_TRUE(rocksdb::DB::OpenForReadOnly(rocksdb::DBOptions(),
                                             "kv_test_temp_dir", cfs,
                                             &handles, &rdb).ok());
    std::vector<rocksdb::LiveFileMetaData> files;
    rdb->GetLiveFilesMetaData(&files);
    out->clear();
    for (auto& f : files) {
      (*out)[std::filesystem::path("kv_test_temp_dir") / f.relative_filename] =
        f.column_family_name;
    }
    for (auto h : handles) {
      rdb->DestroyColumnFamilyHandle(h);
    }
    delete rdb;
  }

  void save_store() {
    namespace fs = std::filesystem;
    fs::remove_all("kv_test_temp_dir.orig");
    fs::copy("kv_test_temp_dir", "kv_test_temp_dir.orig",
             fs::copy_options::recursive);
  }

  void restore_store() {
    namespace fs = std::filesystem;
    fs::remove_all("kv_test_temp_dir");
    fs::copy("kv_test_temp_dir.orig", "kv_test_temp_dir",
             fs::copy_options::recursive);
  }

  void flip_bytes(const std::filesystem::path& sst, std::streamoff offset) {
    cout << "corrupting " << sst << " at " << offset << std::endl;
    std::fstream f(sst, std::ios::in | std::ios::out | std::ios::binary);
    char buf[32];
    ASSERT_TRUE(f.seekg(offset));
    ASSERT_TRUE(f.read(buf, sizeof(buf)));
    for (auto& c : buf) {
      c = ~c;
    }
    ASSERT_TRUE(f.seekp(offset));
    ASSERT_TRUE(f.write(buf, sizeof(buf)));
  }

  template <typename Iterator>
  int count_keys(Iterator& it) {
    int n = 0;
    for (it->seek_to_first(); it->valid(); it->next()) {
      n++;
    }
    return n;
  }

  void SetUp() override {
    int r = ::mkdir("kv_test_temp_dir", 0777);
    if (r < 0 && errno != EEXIST) {
      r = -errno;
      cerr << __func__ << ": unable to create kv_test_temp_dir: "
	   << cpp_strerror(r) << std::endl;
      return;
    }
    init();
  }
  void TearDown() override {
    fini();
    rm_r("kv_test_temp_dir");
  }
};

TEST_P(KVTest, OpenClose) {
  ASSERT_EQ(0, db->create_and_open(cout));
  db->close();
  db->open(cout);
  fini();
}

TEST_P(KVTest, OpenCloseReopenClose) {
  ASSERT_EQ(0, db->create_and_open(cout));
  fini();
  init();
  ASSERT_EQ(0, db->open(cout));
  fini();
}

/*
 * Basic write and read test case in same database session.
 */
TEST_P(KVTest, OpenWriteRead) {
  ASSERT_EQ(0, db->create_and_open(cout));
  {
    KeyValueDB::Transaction t = db->get_transaction();
    bufferlist value;
    value.append("value");
    t->set("prefix", "key", value);
    value.clear();
    value.append("value2");
    t->set("prefix", "key2", value);
    value.clear();
    value.append("value3");
    t->set("prefix", "key3", value);
    db->submit_transaction_sync(t);

    bufferlist v1, v2;
    ASSERT_EQ(0, db->get("prefix", "key", &v1));
    ASSERT_EQ(v1.length(), 5u);
    (v1.c_str())[v1.length()] = 0x0;
    ASSERT_EQ(std::string(v1.c_str()), std::string("value"));
    ASSERT_EQ(0, db->get("prefix", "key2", &v2));
    ASSERT_EQ(v2.length(), 6u);
    (v2.c_str())[v2.length()] = 0x0;
    ASSERT_EQ(std::string(v2.c_str()), std::string("value2"));
  }
  fini();
}

TEST_P(KVTest, RocksDBDumpTransaction) {
  RocksDBStore* rdb = dynamic_cast<RocksDBStore*>(db.get());
  if (!rdb) {
    return;
  }

  ASSERT_EQ(0, db->create_and_open(cout));
  {
    KeyValueDB::Transaction t = db->get_transaction();
    bufferlist value;
    value.append("value");
    t->set("O", "key", value);
    value.clear();
    value.append("value2");
    t->set("P", "key2", value);
    value.clear();
    value.append("value3");
    t->set("O", "key3", value);

    t->rmkey("O", "A1");
    t->rmkey("D", "A1");
    t->rmkey("D", "A2");
    t->rmkey("D", "A3");
    t->merge("A", "A5", value);
    // following txcs to be skipped
    t->merge("B", "A5", value);
    t->merge("B", "A5", value);

    auto* _t = dynamic_cast<RocksDBStore::RocksDBTransactionImpl*>(t.get());
    ASSERT_TRUE(_t != nullptr);
    RocksWBHandler bat_txc_short(*rdb, false, 8);
    _t->bat.Iterate(&bat_txc_short);
    auto seen = bat_txc_short.get_seen(true); // using 'sorted' result to ensure
                                              // fixed ordering in the result
    std::cout << "Seen short = " << seen << std::endl;
    ASSERT_EQ(seen, "DF:D*3,DF:O,MF:A,PF:O*2,PF:P,...*2");

    RocksWBHandler bat_txc_verbose(*rdb, true, 8);
    _t->bat.Iterate(&bat_txc_verbose);
    seen = bat_txc_verbose.get_seen();
    std::cout << "Seen verbose:" << seen << std::endl;
    ASSERT_EQ(seen,
      "\nPutCF(prefix = O, key = 'key', val len = 5)"
      "\nPutCF(prefix = P, key = 'key2', val len = 6)"
      "\nPutCF(prefix = O, key = 'key3', val len = 6)"
      "\nDeleteCF(prefix = O, key = 'A1')"
      "\nDeleteCF(prefix = D, key = 'A1')"
      "\nDeleteCF(prefix = D, key = 'A2')"
      "\nDeleteCF(prefix = D, key = 'A3')"
      "\nMergeCF(prefix = A, key = 'A5', val len = 6)"
      "\n<...>*2");
  }
  fini();
}

TEST_P(KVTest, PutReopen) {
  ASSERT_EQ(0, db->create_and_open(cout));
  {
    KeyValueDB::Transaction t = db->get_transaction();
    bufferlist value;
    value.append("value");
    t->set("prefix", "key", value);
    t->set("prefix", "key2", value);
    t->set("prefix", "key3", value);
    db->submit_transaction_sync(t);
  }
  fini();

  init();
  ASSERT_EQ(0, db->open(cout));
  {
    bufferlist v1, v2;
    ASSERT_EQ(0, db->get("prefix", "key", &v1));
    ASSERT_EQ(v1.length(), 5u);
    ASSERT_EQ(0, db->get("prefix", "key2", &v2));
    ASSERT_EQ(v2.length(), 5u);
  }
  {
    KeyValueDB::Transaction t = db->get_transaction();
    t->rmkey("prefix", "key");
    t->rmkey("prefix", "key3");
    db->submit_transaction_sync(t);
  }
  fini();

  init();
  ASSERT_EQ(0, db->open(cout));
  {
    bufferlist v1, v2, v3;
    ASSERT_EQ(-ENOENT, db->get("prefix", "key", &v1));
    ASSERT_EQ(0, db->get("prefix", "key2", &v2));
    ASSERT_EQ(v2.length(), 5u);
    ASSERT_EQ(-ENOENT, db->get("prefix", "key3", &v3));
  }
  fini();
}

TEST_P(KVTest, BenchCommit) {
  int n = 1024;
  ASSERT_EQ(0, db->create_and_open(cout));
  utime_t start = ceph_clock_now();
  {
    cout << "priming" << std::endl;
    // prime
    bufferlist big;
    bufferptr bp(1048576);
    bp.zero();
    big.append(bp);
    for (int i=0; i<30; ++i) {
      KeyValueDB::Transaction t = db->get_transaction();
      t->set("prefix", "big" + stringify(i), big);
      db->submit_transaction_sync(t);
    }
  }
  cout << "now doing small writes" << std::endl;
  bufferlist data;
  bufferptr bp(1024);
  bp.zero();
  data.append(bp);
  for (int i=0; i<n; ++i) {
    KeyValueDB::Transaction t = db->get_transaction();
    t->set("prefix", "key" + stringify(i), data);
    db->submit_transaction_sync(t);
  }
  utime_t end = ceph_clock_now();
  utime_t dur = end - start;
  cout << n << " commits in " << dur << ", avg latency " << (dur / (double)n)
       << std::endl;
  fini();
}

struct AppendMOP : public KeyValueDB::MergeOperator {
  void merge_nonexistent(
    const char *rdata, size_t rlen, std::string *new_value) override {
    *new_value = "?" + std::string(rdata, rlen);
  }
  void merge(
    const char *ldata, size_t llen,
    const char *rdata, size_t rlen,
    std::string *new_value) override {
    *new_value = std::string(ldata, llen) + std::string(rdata, rlen);
  }
  // We use each operator name and each prefix to construct the
  // overall RocksDB operator name for consistency check at open time.
  const char *name() const override {
    return "Append";
  }
};

string tostr(bufferlist& b) {
  return string(b.c_str(),b.length());
}

TEST_P(KVTest, Merge) {
  shared_ptr<KeyValueDB::MergeOperator> p(new AppendMOP);
  int r = db->set_merge_operator("A",p);
  if (r < 0)
    return; // No merge operators for this database type
  ASSERT_EQ(0, db->create_and_open(cout));
  {
    KeyValueDB::Transaction t = db->get_transaction();
    bufferlist v1, v2, v3;
    v1.append(string("1"));
    v2.append(string("2"));
    v3.append(string("3"));
    t->set("P", "K1", v1);
    t->set("A", "A1", v2);
    t->rmkey("A", "A2");
    t->merge("A", "A2", v3);
    db->submit_transaction_sync(t);
  }
  {
    bufferlist v1, v2, v3;
    ASSERT_EQ(0, db->get("P", "K1", &v1));
    ASSERT_EQ(tostr(v1), "1");
    ASSERT_EQ(0, db->get("A", "A1", &v2));
    ASSERT_EQ(tostr(v2), "2");
    ASSERT_EQ(0, db->get("A", "A2", &v3));
    ASSERT_EQ(tostr(v3), "?3");
  }
  {
    KeyValueDB::Transaction t = db->get_transaction();
    bufferlist v1;
    v1.append(string("1"));
    t->merge("A", "A2", v1);
    db->submit_transaction_sync(t);
  }
  {
    bufferlist v;
    ASSERT_EQ(0, db->get("A", "A2", &v));
    ASSERT_EQ(tostr(v), "?31");
  }
  fini();
}

TEST_P(KVTest, RMRange) {
  ASSERT_EQ(0, db->create_and_open(cout));
  bufferlist value;
  value.append("value");
  {
    KeyValueDB::Transaction t = db->get_transaction();
    t->set("prefix", "key1", value);
    t->set("prefix", "key2", value);
    t->set("prefix", "key3", value);
    t->set("prefix", "key4", value);
    t->set("prefix", "key45", value);
    t->set("prefix", "key5", value);
    t->set("prefix", "key6", value);
    db->submit_transaction_sync(t);
  }

  {
    KeyValueDB::Transaction t = db->get_transaction();
    t->set("prefix", "key7", value);
    t->set("prefix", "key8", value);
    t->rm_range_keys("prefix", "key2", "key7");
    db->submit_transaction_sync(t);
    bufferlist v1, v2;
    ASSERT_EQ(0, db->get("prefix", "key1", &v1));
    v1.clear();
    ASSERT_EQ(-ENOENT, db->get("prefix", "key45", &v1));
    ASSERT_EQ(0, db->get("prefix", "key8", &v1));
    v1.clear();
    ASSERT_EQ(-ENOENT, db->get("prefix", "key2", &v1));
    ASSERT_EQ(0, db->get("prefix", "key7", &v2));
  }

  {
    KeyValueDB::Transaction t = db->get_transaction();
    t->rm_range_keys("prefix", "key", "key");
    db->submit_transaction_sync(t);
    bufferlist v1, v2;
    ASSERT_EQ(0, db->get("prefix", "key1", &v1));
    ASSERT_EQ(0, db->get("prefix", "key8", &v2));
  }

  {
    KeyValueDB::Transaction t = db->get_transaction();
    t->rm_range_keys("prefix", "key-", "key~");
    db->submit_transaction_sync(t);
    bufferlist v1, v2;
    ASSERT_EQ(-ENOENT, db->get("prefix", "key1", &v1));
    ASSERT_EQ(-ENOENT, db->get("prefix", "key8", &v2));
  }

  fini();
}

TEST_P(KVTest, ShardingRMRange) {
  if(string(GetParam()) != "rocksdb")
    return;
  std::string cfs("O(7)=");
  ASSERT_EQ(0, db->create_and_open(cout, cfs));
  {
    KeyValueDB::Transaction t = db->get_transaction();
    for (size_t i = 0; i < 1000; i++) {
      bufferlist value;
      char* a;
      ASSERT_EQ(asprintf(&a, "key%3.3ld", i), 6);
      value.append(a);
      t->set("O", a, value);
      free(a);
    }
    db->submit_transaction_sync(t);
  }

  {
    KeyValueDB::Transaction t = db->get_transaction();
    t->rm_range_keys("O", "key277", "key467");
    db->submit_transaction_sync(t);
  }

  for (size_t i = 0; i < 1000; i++) {
    char* key;
    ASSERT_EQ(asprintf(&key, "key%3.3ld", i), 6);
    bufferlist value;
    int r = db->get("O", key, &value);
    ASSERT_EQ(r, (i >= 277 && i < 467 ? -ENOENT : 0));
    free(key);
  }

  fini();
}

// Every SingleDelete is checked against the key's history; histories that can
// resurrect an old value or make compaction fail are violations.
TEST_P(KVTest, RocksDBSingleDeleteCheck) {
  if (string(GetParam()) != "rocksdb")
    return;
  g_conf().set_val_or_die("rocksdb_single_delete_check", "true");
  g_conf().apply_changes(nullptr);
  ASSERT_EQ(0, db->create_and_open(cout, "O(3)"));
  bufferlist v;
  v.append("value");
  int n = 0;
  uint64_t single_deletes = 0;
  // ops: P = put, D = delete, S = single delete; '|' ends a batch
  auto run = [&](const std::string& prefix, const std::string& ops) {
    std::string key = "key" + std::to_string(n++);
    single_deletes += std::count(ops.begin(), ops.end(), 'S');
    auto t = db->get_transaction();
    for (char c : ops) {
      switch (c) {
      case 'P': t->set(prefix, key, v); break;
      case 'D': t->rmkey(prefix, key); break;
      case 'S': t->rm_single_key(prefix, key); break;
      case '|':
        ASSERT_EQ(0, db->submit_transaction_sync(t));
        t = db->get_transaction();
        break;
      }
    }
    ASSERT_EQ(0, db->submit_transaction_sync(t));
  };
  {
    // Runs first: the violation cases below leave histories that a flush rejects.
    // After a full compaction only the newest put is left, so the single delete is fine.
    std::string key = "compacted";
    for (int i = 0; i < 2; ++i) {
      auto t = db->get_transaction();
      t->set("O", key, v);
      ASSERT_EQ(0, db->submit_transaction_sync(t));
    }
    db->compact();
    uint64_t base_viol = lsm_counter(db.get(), "single_delete_violations");
    auto t = db->get_transaction();
    t->rm_single_key("O", key);
    ASSERT_EQ(0, db->submit_transaction_sync(t));
    ASSERT_EQ(base_viol, lsm_counter(db.get(), "single_delete_violations"));
  }
  for (std::string prefix : {"O", "X"}) {
    uint64_t base_viol = lsm_counter(db.get(), "single_delete_violations");
    uint64_t base_checked = lsm_counter(db.get(), "single_delete_checked");
    single_deletes = 0;
    run(prefix, "P|S");
    run(prefix, "P|S|P|S");
    run(prefix, "PS");
    run(prefix, "P|SP|S");   // rewrite as single delete + put
    {
      // each rewrite leaves two versions until a flush, so the checker sees
      // only the newest of them: still valid
      std::string ops = "P|";
      for (size_t i = 0; i < RocksDBStore::single_delete_check_max_versions; ++i) {
        ops += "SP|";
      }
      run(prefix, ops + "S");
      ASSERT_EQ(base_viol, lsm_counter(db.get(), "single_delete_violations"));
    }
    run(prefix, "P|D|S");    // delete only, then never touched again
    ASSERT_EQ(base_viol + 1, lsm_counter(db.get(), "single_delete_violations"));
    run(prefix, "P|P|S");    // two puts
    ASSERT_EQ(base_viol + 2, lsm_counter(db.get(), "single_delete_violations"));
    run(prefix, "PPS");      // two puts in one batch
    ASSERT_EQ(base_viol + 3, lsm_counter(db.get(), "single_delete_violations"));
    run(prefix, "P|D|P|S");  // an older incarnation under a delete
    ASSERT_EQ(base_viol + 4, lsm_counter(db.get(), "single_delete_violations"));
    run(prefix, "P|S|S");    // second single delete
    ASSERT_EQ(base_viol + 5, lsm_counter(db.get(), "single_delete_violations"));
    run(prefix, "D|P|S");    // delete with nothing under it is harmless
    ASSERT_EQ(base_viol + 5, lsm_counter(db.get(), "single_delete_violations"));
    ASSERT_EQ(base_checked + single_deletes, lsm_counter(db.get(), "single_delete_checked"));
  }
  db->close();
  g_conf().set_val_or_die("rocksdb_single_delete_check", "false");
  g_conf().apply_changes(nullptr);
}

TEST_P(KVTest, RocksDBKeyHistory) {
  if (string(GetParam()) != "rocksdb")
    return;
  ASSERT_EQ(0, db->create_and_open(cout, "O(3)"));
  bufferlist v;
  v.append("value");
  using kh = KeyValueDB::key_history_t;
  int n = 0;
  auto history = [&](const std::string& prefix, const std::string& ops) {
    std::string key = "key" + std::to_string(n++);
    for (char c : ops) {
      auto t = db->get_transaction();
      switch (c) {
      case 'P': t->set(prefix, key, v); break;
      case 'D': t->rmkey(prefix, key); break;
      case 'S': t->rm_single_key(prefix, key); break;
      }
      EXPECT_EQ(0, db->submit_transaction_sync(t));
    }
    return db->get_key_history(prefix, key.c_str(), key.size());
  };
  for (std::string prefix : {"O", "X"}) {
    EXPECT_EQ(kh::CLEAN, history(prefix, ""));
    EXPECT_EQ(kh::CLEAN, history(prefix, "PS"));
    EXPECT_EQ(kh::CLEAN, history(prefix, "PSPS"));
    EXPECT_EQ(kh::CLEAN, history(prefix, "D"));
    EXPECT_EQ(kh::POISONED, history(prefix, "P"));
    EXPECT_EQ(kh::POISONED, history(prefix, "PD"));
    EXPECT_EQ(kh::POISONED, history(prefix, "PPS"));
    EXPECT_EQ(kh::CLEAN, history(prefix, "PSD"));
    EXPECT_EQ(kh::CLEAN, history(prefix, "DPS"));
    EXPECT_EQ(kh::POISONED, history(prefix, "PSPD"));
  }
  db->close();
}

// Why a key that was ever removed with a plain Delete must not be single-deleted
// later: the flush drops the Delete under the newer Put, the SingleDelete then
// removes only the newest Put and the first value comes back.
TEST(RocksDBSingleDelete, ResurrectionAfterDelete) {
  const std::string dir = "kv_test_sd_resurrection";
  std::filesystem::remove_all(dir);
  rocksdb::Options opt;
  opt.create_if_missing = true;
  opt.disable_auto_compactions = true;
  rocksdb::DB* db = nullptr;
  ASSERT_TRUE(rocksdb::DB::Open(opt, dir, &db).ok());
  rocksdb::WriteOptions wo;
  rocksdb::CompactRangeOptions cro;
  cro.bottommost_level_compaction = rocksdb::BottommostLevelCompaction::kForce;
  auto get = [&](const char *k) {
    std::string out;
    auto s = db->Get(rocksdb::ReadOptions(), k, &out);
    return s.ok() ? out : std::string("<none>");
  };
  for (const char *k : {"poisoned", "clean"}) {
    ASSERT_TRUE(db->Put(wo, k, "v1").ok());
  }
  ASSERT_TRUE(db->CompactRange(cro, nullptr, nullptr).ok()); // v1 to the last level
  ASSERT_TRUE(db->Delete(wo, "poisoned").ok());
  ASSERT_TRUE(db->SingleDelete(wo, "clean").ok());
  for (const char *k : {"poisoned", "clean"}) {
    ASSERT_TRUE(db->Put(wo, k, "v3").ok());
  }
  ASSERT_TRUE(db->Flush(rocksdb::FlushOptions()).ok());      // drops the hidden Delete
  for (const char *k : {"poisoned", "clean"}) {
    ASSERT_TRUE(db->SingleDelete(wo, k).ok());
  }
  ASSERT_TRUE(db->Flush(rocksdb::FlushOptions()).ok());
  std::vector<rocksdb::LiveFileMetaData> files;
  db->GetLiveFilesMetaData(&files);
  std::vector<std::string> l0;
  for (auto& f : files) {
    if (f.level == 0) {
      l0.push_back(f.name);
    }
  }
  ASSERT_TRUE(db->CompactFiles(rocksdb::CompactionOptions(), l0, 1).ok());
  EXPECT_EQ("v1", get("poisoned"));  // resurrected
  EXPECT_EQ("<none>", get("clean"));
  delete db;
  std::filesystem::remove_all(dir);
}

// A SingleDelete directly over a Delete makes the next flush fail with
// Corruption, after which RocksDB refuses writes.
TEST(RocksDBSingleDelete, OverDeleteFailsFlush) {
  const std::string dir = "kv_test_sd_over_delete";
  std::filesystem::remove_all(dir);
  rocksdb::Options opt;
  opt.create_if_missing = true;
  rocksdb::DB* db = nullptr;
  ASSERT_TRUE(rocksdb::DB::Open(opt, dir, &db).ok());
  rocksdb::WriteOptions wo;
  ASSERT_TRUE(db->Put(wo, "k", "v").ok());
  ASSERT_TRUE(db->Delete(wo, "k").ok());
  ASSERT_TRUE(db->SingleDelete(wo, "k").ok());
  auto s = db->Flush(rocksdb::FlushOptions());
  EXPECT_TRUE(s.IsCorruption()) << s.ToString();
  EXPECT_FALSE(db->Put(wo, "other", "v").ok());
  delete db;
  std::filesystem::remove_all(dir);
}

// RocksDB's own deletion collector ignores SingleDeletes, so a flushed file of
// them is never marked for compaction.
TEST(RocksDBCompactOnDeletion, SingleDeletes) {
  for (bool single_deletes : {false, true}) {
    for (bool use_single_delete : {false, true}) {
      std::string dir = "kv_test_compact_on_deletion";
      std::filesystem::remove_all(dir);
      rocksdb::Options opt;
      opt.create_if_missing = true;
      opt.disable_auto_compactions = true;
      opt.table_properties_collector_factories.emplace_back(
        RocksDBStore::compact_on_deletion_factory(64, 32, single_deletes));
      rocksdb::DB* db = nullptr;
      ASSERT_TRUE(rocksdb::DB::Open(opt, dir, &db).ok());
      rocksdb::WriteOptions wo;
      for (int i = 0; i < 100; ++i) {
        ASSERT_TRUE(db->Put(wo, "key" + std::to_string(i), "v").ok());
      }
      ASSERT_TRUE(db->Flush(rocksdb::FlushOptions()).ok());
      for (int i = 0; i < 100; ++i) {
        std::string key = "key" + std::to_string(i);
        auto s = use_single_delete ? db->SingleDelete(wo, key) : db->Delete(wo, key);
        ASSERT_TRUE(s.ok());
      }
      ASSERT_TRUE(db->Flush(rocksdb::FlushOptions()).ok());
      rocksdb::ColumnFamilyMetaData md;
      db->GetColumnFamilyMetaData(&md);
      EXPECT_EQ(2u, md.levels[0].files.size());
      // two L0 files are below the size trigger, so a compaction is pending
      // only if the file of tombstones was marked for one
      uint64_t pending = 0;
      ASSERT_TRUE(db->GetIntProperty("rocksdb.compaction-pending", &pending));
      EXPECT_EQ(use_single_delete && !single_deletes ? 0u : 1u, pending)
        << "single_deletes " << single_deletes
        << " use_single_delete " << use_single_delete;
      delete db;
      std::filesystem::remove_all(dir);
    }
  }
}

TEST_P(KVTest, RocksDBColumnFamilyTest) {
  if(string(GetParam()) != "rocksdb")
    return;

  std::string cfs("cf1 cf2");
  ASSERT_EQ(0, db->init(g_conf()->bluestore_rocksdb_options));
  cout << "creating two column families and opening them" << std::endl;
  ASSERT_EQ(0, db->create_and_open(cout, cfs));
  {
    KeyValueDB::Transaction t = db->get_transaction();
    bufferlist value;
    value.append("value");
    cout << "write a transaction includes three keys in different CFs" << std::endl;
    t->set("prefix", "key", value);
    t->set("cf1", "key", value);
    t->set("cf2", "key2", value);
    ASSERT_EQ(0, db->submit_transaction_sync(t));
  }
  fini();

  init();
  ASSERT_EQ(0, db->open(cout, cfs));
  {
    bufferlist v1, v2, v3;
    cout << "reopen db and read those keys" << std::endl;
    ASSERT_EQ(0, db->get("prefix", "key", &v1));
    ASSERT_EQ(0, _bl_to_str(v1) != "value");
    ASSERT_EQ(0, db->get("cf1", "key", &v2));
    ASSERT_EQ(0, _bl_to_str(v2) != "value");
    ASSERT_EQ(0, db->get("cf2", "key2", &v3));
    ASSERT_EQ(0, _bl_to_str(v2) != "value");
  }
  {
    cout << "delete two keys in CFs" << std::endl;
    KeyValueDB::Transaction t = db->get_transaction();
    t->rmkey("prefix", "key");
    t->rmkey("cf2", "key2");
    ASSERT_EQ(0, db->submit_transaction_sync(t));
  }
  fini();

  init();
  ASSERT_EQ(0, db->open(cout, cfs));
  {
    cout << "reopen db and read keys again." << std::endl;
    bufferlist v1, v2, v3;
    ASSERT_EQ(-ENOENT, db->get("prefix", "key", &v1));
    ASSERT_EQ(0, db->get("cf1", "key", &v2));
    ASSERT_EQ(0, _bl_to_str(v2) != "value");
    ASSERT_EQ(-ENOENT, db->get("cf2", "key2", &v3));
  }
  fini();
}

TEST_P(KVTest, RocksDBIteratorTest) {
  if(string(GetParam()) != "rocksdb")
    return;

  std::string cfs("cf1");
  ASSERT_EQ(0, db->init(g_conf()->bluestore_rocksdb_options));
  cout << "creating one column family and opening it" << std::endl;
  ASSERT_EQ(0, db->create_and_open(cout, cfs));
  {
    KeyValueDB::Transaction t = db->get_transaction();
    bufferlist bl1;
    bl1.append("hello");
    bufferlist bl2;
    bl2.append("world");
    cout << "write some kv pairs into default and new CFs" << std::endl;
    t->set("prefix", "key1", bl1);
    t->set("prefix", "key2", bl2);
    t->set("cf1", "key1", bl1);
    t->set("cf1", "key2", bl2);
    ASSERT_EQ(0, db->submit_transaction_sync(t));
  }
  {
    cout << "iterating the default CF" << std::endl;
    KeyValueDB::Iterator iter = db->get_iterator("prefix");
    iter->seek_to_first();
    ASSERT_EQ(1, iter->valid());
    ASSERT_EQ("key1", iter->key());
    ASSERT_EQ("hello", _bl_to_str(iter->value()));
    ASSERT_EQ(0, iter->next());
    ASSERT_EQ(1, iter->valid());
    ASSERT_EQ("key2", iter->key());
    ASSERT_EQ("world", _bl_to_str(iter->value()));
  }
  {
    cout << "iterating the new CF" << std::endl;
    KeyValueDB::Iterator iter = db->get_iterator("cf1");
    iter->seek_to_first();
    ASSERT_EQ(1, iter->valid());
    ASSERT_EQ("key1", iter->key());
    ASSERT_EQ("hello", _bl_to_str(iter->value()));
    ASSERT_EQ(0, iter->next());
    ASSERT_EQ(1, iter->valid());
    ASSERT_EQ("key2", iter->key());
    ASSERT_EQ("world", _bl_to_str(iter->value()));
  }
  fini();
}

TEST_P(KVTest, RocksDBShardingIteratorTest) {
  if(string(GetParam()) != "rocksdb")
    return;

  std::string cfs("A(6)");
  ASSERT_EQ(0, db->init(g_conf()->bluestore_rocksdb_options));
  cout << "creating one column family and opening it" << std::endl;
  ASSERT_EQ(0, db->create_and_open(cout, cfs));
  {
    KeyValueDB::Transaction t = db->get_transaction();
    for (int v = 100; v <= 999; v++) {
      std::string str = to_string(v);
      bufferlist val;
      val.append(str);
      t->set("A", str, val);
    }
    ASSERT_EQ(0, db->submit_transaction_sync(t));
  }
  {
    KeyValueDB::Iterator it = db->get_iterator("A");
    int pos = 0;
    ASSERT_EQ(it->lower_bound(to_string(pos)), 0);
    for (pos = 100; pos <= 999; pos++) {
      ASSERT_EQ(it->valid(), true);
      ASSERT_EQ(it->key(), to_string(pos));
      ASSERT_EQ(it->value().to_str(), to_string(pos));
      it->next();
    }
    ASSERT_EQ(it->valid(), false);
    pos = 999;
    ASSERT_EQ(it->lower_bound(to_string(pos)), 0);
    for (pos = 999; pos >= 100; pos--) {
      ASSERT_EQ(it->valid(), true);
      ASSERT_EQ(it->key(), to_string(pos));
      ASSERT_EQ(it->value().to_str(), to_string(pos));
      it->prev();
    }
    ASSERT_EQ(it->valid(), false);
  }
  fini();
}

TEST_P(KVTest, RocksDBShardingIteratorReadError) {
  if(string(GetParam()) != "rocksdb")
    return;

  namespace fs = std::filesystem;
  const std::string cfs("B(3)");
  const int nkeys = 300;
  ASSERT_EQ(0, db->init(g_conf()->bluestore_rocksdb_options));
  ASSERT_EQ(0, db->create_and_open(cout, cfs));
  {
    KeyValueDB::Transaction t = db->get_transaction();
    for (int i = 0; i < nkeys; i++) {
      std::string key = fmt::format("{:04}", i);
      bufferlist val;
      val.append(key + std::string(100, 'x'));
      t->set("A", key, val);
      t->set("B", key, val);
    }
    ASSERT_EQ(0, db->submit_transaction_sync(t));
  }
  db->compact();
  fini();

  // one SST for A in the default column family, one per shard of B
  std::map<fs::path, std::string> ssts;
  ASSERT_NO_FATAL_FAILURE(sst_column_families(&ssts));
  ASSERT_EQ(4u, ssts.size());
  fs::path a_sst;
  std::vector<fs::path> b_ssts;
  for (auto& [sst, cf] : ssts) {
    if (cf == "default") {
      a_sst = sst;
    } else {
      b_ssts.push_back(sst);
    }
  }
  ASSERT_EQ(3u, b_ssts.size());
  save_store();

  // A unreadable: the whole-space listing skips A and must report it, B is complete
  ASSERT_NO_FATAL_FAILURE(flip_bytes(a_sst, 0));
  init();
  ASSERT_EQ(0, db->open(cout, cfs));
  {
    KeyValueDB::WholeSpaceIterator it = db->get_wholespace_iterator();
    EXPECT_EQ(nkeys, count_keys(it));
    EXPECT_NE(0, it->status());
  }
  {
    KeyValueDB::Iterator it = db->get_iterator("B");
    EXPECT_EQ(nkeys, count_keys(it));
    EXPECT_EQ(0, it->status());
  }
  fini();

  // every shard of B unreadable: the listings stop before B and must report it
  restore_store();
  for (auto& sst : b_ssts) {
    ASSERT_NO_FATAL_FAILURE(flip_bytes(sst, 0));
  }
  init();
  ASSERT_EQ(0, db->open(cout, cfs));
  {
    KeyValueDB::WholeSpaceIterator it = db->get_wholespace_iterator();
    EXPECT_EQ(nkeys, count_keys(it));
    EXPECT_NE(0, it->status());
  }
  {
    KeyValueDB::Iterator it = db->get_iterator("B");
    EXPECT_EQ(0, count_keys(it));
    EXPECT_NE(0, it->status());
  }
  fini();
  fs::remove_all("kv_test_temp_dir.orig");
}

TEST_P(KVTest, RocksDBCFMerge) {
  if(string(GetParam()) != "rocksdb")
    return;

  shared_ptr<KeyValueDB::MergeOperator> p(new AppendMOP);
  int r = db->set_merge_operator("cf1",p);
  if (r < 0)
    return; // No merge operators for this database type
  std::string cfs("cf1");
  ASSERT_EQ(0, db->init(g_conf()->bluestore_rocksdb_options));
  cout << "creating one column family and opening it" << std::endl;
  ASSERT_EQ(0, db->create_and_open(cout, cfs));

  {
    KeyValueDB::Transaction t = db->get_transaction();
    bufferlist v1, v2, v3;
    v1.append(string("1"));
    v2.append(string("2"));
    v3.append(string("3"));
    t->set("P", "K1", v1);
    t->set("cf1", "A1", v2);
    t->rmkey("cf1", "A2");
    t->merge("cf1", "A2", v3);
    db->submit_transaction_sync(t);
  }
  {
    bufferlist v1, v2, v3;
    ASSERT_EQ(0, db->get("P", "K1", &v1));
    ASSERT_EQ(tostr(v1), "1");
    ASSERT_EQ(0, db->get("cf1", "A1", &v2));
    ASSERT_EQ(tostr(v2), "2");
    ASSERT_EQ(0, db->get("cf1", "A2", &v3));
    ASSERT_EQ(tostr(v3), "?3");
  }
  {
    KeyValueDB::Transaction t = db->get_transaction();
    bufferlist v1;
    v1.append(string("1"));
    t->merge("cf1", "A2", v1);
    db->submit_transaction_sync(t);
  }
  {
    bufferlist v;
    ASSERT_EQ(0, db->get("cf1", "A2", &v));
    ASSERT_EQ(tostr(v), "?31");
  }
  fini();
}

TEST_P(KVTest, RocksDB_estimate_size) {
  if(string(GetParam()) != "rocksdb")
    GTEST_SKIP();

  std::string cfs("cf1");
  ASSERT_EQ(0, db->init(g_conf()->bluestore_rocksdb_options));
  cout << "creating one column family and opening it" << std::endl;
  ASSERT_EQ(0, db->create_and_open(cout));

  srand(0);
  for(int test = 0; test < 20; test++)
  {
    KeyValueDB::Transaction t = db->get_transaction();
    for (int i = 0; i < 100; i++) {
      bufferlist v1;
      v1.append(gen_random_string(1000));
      t->set("A", to_string(rand()%100000), v1);
    }
    db->submit_transaction_sync(t);
    db->compact();

    int64_t size_a = db->estimate_prefix_size("A","");
    ASSERT_GT(size_a, (test + 1) * 1000 * 100 * 0.5);
    ASSERT_LT(size_a, (test + 1) * 1000 * 100 * 1.5);
    int64_t size_a1 = db->estimate_prefix_size("A","1");
    ASSERT_GT(size_a1, (test + 1) * 1000 * 100 * 0.1 * 0.5);
    ASSERT_LT(size_a1, (test + 1) * 1000 * 100 * 0.1 * 1.5);
    int64_t size_b = db->estimate_prefix_size("B","");
    ASSERT_EQ(size_b, 0);
  }

  fini();
}

TEST_P(KVTest, RocksDB_estimate_size_column_family) {
  if(string(GetParam()) != "rocksdb")
    GTEST_SKIP();

  std::string cfs("cf1");
  ASSERT_EQ(0, db->init(g_conf()->bluestore_rocksdb_options));
  cout << "creating one column family and opening it" << std::endl;
  ASSERT_EQ(0, db->create_and_open(cout, cfs));

  srand(0);
  for(int test = 0; test < 20; test++)
  {
    KeyValueDB::Transaction t = db->get_transaction();
    for (int i = 0; i < 100; i++) {
      bufferlist v1;
      v1.append(gen_random_string(1000));
      t->set("cf1", to_string(rand()%100000), v1);
    }
    db->submit_transaction_sync(t);
    db->compact();

    int64_t size_a = db->estimate_prefix_size("cf1","");
    ASSERT_GT(size_a, (test + 1) * 1000 * 100 * 0.5);
    ASSERT_LT(size_a, (test + 1) * 1000 * 100 * 1.5);
    int64_t size_a1 = db->estimate_prefix_size("cf1","1");
    ASSERT_GT(size_a1, (test + 1) * 1000 * 100 * 0.1 * 0.5);
    ASSERT_LT(size_a1, (test + 1) * 1000 * 100 * 0.1 * 1.5);
    int64_t size_b = db->estimate_prefix_size("B","");
    ASSERT_EQ(size_b, 0);
  }

  fini();
}

TEST_P(KVTest, RocksDB_parse_sharding_def) {
  if(string(GetParam()) != "rocksdb")
    GTEST_SKIP();

  bool result;
  std::vector<RocksDBStore::ColumnFamily> sharding_def;
  char const* error_position = nullptr;
  std::string error_msg;

  std::string_view text_def = "A(10,0-30) B(6)=option1,option2=aaaa C";
  result = RocksDBStore::parse_sharding_def(text_def,
					    sharding_def,
					    &error_position,
					    &error_msg);

  ASSERT_EQ(result, true);
  ASSERT_EQ(error_position, nullptr);
  ASSERT_EQ(error_msg, "");
  std::cout << text_def << std::endl;
  if (error_position) std::cout << std::string(error_position - text_def.begin(), ' ') << "^" << error_msg << std::endl;

  ASSERT_EQ(sharding_def.size(), 3);
  ASSERT_EQ(sharding_def[0].name, "A");
  ASSERT_EQ(sharding_def[0].shard_cnt, 10);
  ASSERT_EQ(sharding_def[0].hash_l, 0);
  ASSERT_EQ(sharding_def[0].hash_h, 30);

  ASSERT_EQ(sharding_def[1].name, "B");
  ASSERT_EQ(sharding_def[1].shard_cnt, 6);
  ASSERT_EQ(sharding_def[1].options, "option1,option2=aaaa");
  ASSERT_EQ(sharding_def[2].name, "C");
  ASSERT_EQ(sharding_def[2].shard_cnt, 1);


  text_def = "A(10 B(6)=option C";
  result = RocksDBStore::parse_sharding_def(text_def,
					    sharding_def,
					    &error_position,
					    &error_msg);
  std::cout << text_def << std::endl;
  if (error_position)
    std::cout << std::string(error_position - text_def.begin(), ' ') << "^" << error_msg << std::endl;
  ASSERT_EQ(result, false);
  ASSERT_NE(error_position, nullptr);
  ASSERT_NE(error_msg, "");

  text_def = "A(10,1) B(6)=option C";
  result = RocksDBStore::parse_sharding_def(text_def,
					    sharding_def,
					    &error_position,
					    &error_msg);
  std::cout << text_def << std::endl;
  std::cout << std::string(error_position - text_def.begin(), ' ') << "^" << error_msg << std::endl;
  ASSERT_EQ(result, false);
  ASSERT_NE(error_position, nullptr);
  ASSERT_NE(error_msg, "");
}



class RocksDBShardingTest : public ::testing::TestWithParam<const char*> {
public:
  boost::scoped_ptr<KeyValueDB> db;

  RocksDBShardingTest() : db(0) {}

  string _bl_to_str(bufferlist val) {
    string str(val.c_str(), val.length());
    return str;
  }

  void rm_r(string path) {
    string cmd = string("rm -r ") + path;
    if (verbose)
      cout << "==> " << cmd << std::endl;
    int r = ::system(cmd.c_str());
    if (r) {
      cerr << "failed with exit code " << r
	   << ", continuing anyway" << std::endl;
    }
  }

  void SetUp() override {
    verbose = getenv("VERBOSE") && strcmp(getenv("VERBOSE"), "1") == 0;

    int r = ::mkdir("kv_test_temp_dir", 0777);
    if (r < 0 && errno != EEXIST) {
      r = -errno;
      cerr << __func__ << ": unable to create kv_test_temp_dir: "
	   << cpp_strerror(r) << std::endl;
      return;
    }
    db.reset(KeyValueDB::create(g_ceph_context, "rocksdb",
				"kv_test_temp_dir"));
    ASSERT_EQ(0, db->init(g_conf()->bluestore_rocksdb_options));
    if (verbose)
      cout << "Creating database with sharding: " << GetParam() << std::endl;
    ASSERT_EQ(0, db->create_and_open(cout, GetParam()));
  }
  void TearDown() override {
    db.reset(nullptr);
    rm_r("kv_test_temp_dir");
  }

  /*
    A - main 0/1/20
    B - shard 1/3 x 0/1/20
    C - main 0/1/20
    D - shard 1/3 x 0/1/20
    E - main 0/1/20
  */
  bool verbose;
  std::vector<std::string> sharding_defs = {
    "Betelgeuse D",
    "Betelgeuse(3) D",
    "Betelgeuse D(3)",
    "Betelgeuse(3) D(3)"};
  std::vector<std::string> prefixes = {"Ad", "Betelgeuse", "C", "D", "Evade"};
  std::vector<std::string> randoms = {"0", "1", "2", "3", "4", "5",
				      "found", "brain", "fully", "pen", "worth", "race",
				      "stand", "nodded", "whenever", "surrounded", "industrial", "skin",
				      "this", "direction", "family", "beginning", "whenever", "held",
				      "metal", "year", "like", "valuable", "softly", "whistle",
				      "perfectly", "broken", "idea", "also", "coffee", "branch",
				      "tongue", "immediately", "bent", "partly", "burn", "include",
				      "certain", "burst", "final", "smoke", "positive", "perfectly"
  };
  int R = randoms.size();

  typedef int test_id[6];
  void zero(test_id& x) {
    k = 0;
    v = 0;
    for (auto& i:x)
      i = 0;
  }
  bool end(const test_id& x) {
    return x[5] != 0;
  }
  void next(test_id& x) {
    x[0]++;
    for (int i = 0; i < 5; i++) {
      if (x[i] == 3) {
	x[i] = 0;
	++x[i + 1];
      }
    }
  }

  std::map<std::string, std::string> data;
  int k = 0;
  int v = 0;

  void generate_data(const test_id& x) {
    data.clear();
    for (int i = 0; i < 5; i++) {
      if (verbose)
	std::cout << x[i] << "-";
      switch (x[i]) {
      case 0:
	break;
      case 1:
	data[RocksDBStore::combine_strings(prefixes[i], randoms[k++ % R])] = randoms[v++ % R];
	break;
      case 2:
	std::string base = randoms[k++ % R];
	for (int j = 0; j < 10; j++) {
	  data[RocksDBStore::combine_strings(prefixes[i], base + "." + randoms[k++ % R])] = randoms[v++ % R];
	}
	break;
      }
    }
  }

  void data_to_db() {
    KeyValueDB::Transaction t = db->get_transaction();
    for (auto &d : data) {
      bufferlist v1;
      v1.append(d.second);
      string prefix;
      string key;
      RocksDBStore::split_key(d.first, &prefix, &key);
      t->set(prefix, key, v1);
      if (verbose)
	std::cout << "SET " << prefix << " " << key << std::endl;
    }
    ASSERT_EQ(db->submit_transaction_sync(t), 0);
  }

  void clear_db() {
    KeyValueDB::Transaction t = db->get_transaction();
    for (auto &d : data) {
      string prefix;
      string key;
      RocksDBStore::split_key(d.first, &prefix, &key);
      t->rmkey(prefix, key);
    }
    ASSERT_EQ(db->submit_transaction_sync(t), 0);
    //paranoid, check if db empty
    KeyValueDB::WholeSpaceIterator it = db->get_wholespace_iterator();
    ASSERT_EQ(it->seek_to_first(), 0);
    ASSERT_EQ(it->valid(), false);
  }
};

TEST_P(RocksDBShardingTest, wholespace_next) {
  test_id X;
  zero(X);
  do {
    generate_data(X);
    data_to_db();

    KeyValueDB::WholeSpaceIterator it = db->get_wholespace_iterator();
    //move forward
    auto dit = data.begin();
    int r = it->seek_to_first();
    ASSERT_EQ(r, 0);
    ASSERT_EQ(it->valid(), (dit != data.end()));

    while (dit != data.end()) {
      ASSERT_EQ(it->valid(), true);
      string prefix;
      string key;
      RocksDBStore::split_key(dit->first, &prefix, &key);
      auto raw_key = it->raw_key();
      ASSERT_EQ(raw_key.first, prefix);
      ASSERT_EQ(raw_key.second, key);
      ASSERT_EQ(it->value().to_str(), dit->second);
      if (verbose)
	std::cout << "next " << prefix << " " << key << std::endl;
      ASSERT_EQ(it->next(), 0);
      ++dit;
    }
    ASSERT_EQ(it->valid(), false);

    clear_db();
    next(X);
  } while (!end(X));
}

TEST_P(RocksDBShardingTest, wholespace_prev) {
  test_id X;
  zero(X);
  do {
    generate_data(X);
    data_to_db();

    KeyValueDB::WholeSpaceIterator it = db->get_wholespace_iterator();
    auto dit = data.rbegin();
    int r = it->seek_to_last();
    ASSERT_EQ(r, 0);
    ASSERT_EQ(it->valid(), (dit != data.rend()));

    while (dit != data.rend()) {
      ASSERT_EQ(it->valid(), true);
      string prefix;
      string key;
      RocksDBStore::split_key(dit->first, &prefix, &key);
      auto raw_key = it->raw_key();
      ASSERT_EQ(raw_key.first, prefix);
      ASSERT_EQ(raw_key.second, key);
      ASSERT_EQ(it->value().to_str(), dit->second);
      if (verbose)
	std::cout << "prev " << prefix << " " << key << std::endl;
      ASSERT_EQ(it->prev(), 0);
      ++dit;
    }
    ASSERT_EQ(it->valid(), false);

    clear_db();
    next(X);
  } while (!end(X));
}

TEST_P(RocksDBShardingTest, wholespace_lower_bound) {
  test_id X;
  zero(X);
  do {
    generate_data(X);
    data_to_db();

    KeyValueDB::WholeSpaceIterator it = db->get_wholespace_iterator();
    auto dit = data.begin();
    int r = it->seek_to_first();
    ASSERT_EQ(r, 0);
    ASSERT_EQ(it->valid(), (dit != data.end()));

    while (dit != data.end()) {
      ASSERT_EQ(it->valid(), true);
      string prefix;
      string key;
      RocksDBStore::split_key(dit->first, &prefix, &key);
      KeyValueDB::WholeSpaceIterator it1 = db->get_wholespace_iterator();
      ASSERT_EQ(it1->lower_bound(prefix, key), 0);
      ASSERT_EQ(it1->valid(), true);
      auto raw_key = it1->raw_key();
      ASSERT_EQ(raw_key.first, prefix);
      ASSERT_EQ(raw_key.second, key);
      if (verbose)
	std::cout << "lower_bound " << prefix << " " << key << std::endl;
      ASSERT_EQ(it->next(), 0);
      ++dit;
    }
    ASSERT_EQ(it->valid(), false);

    clear_db();
    next(X);
  } while (!end(X));
}

TEST_P(RocksDBShardingTest, wholespace_upper_bound) {
  test_id X;
  zero(X);
  do {
    generate_data(X);
    data_to_db();

    KeyValueDB::WholeSpaceIterator it = db->get_wholespace_iterator();
    auto dit = data.begin();
    int r = it->seek_to_first();
    ASSERT_EQ(r, 0);
    ASSERT_EQ(it->valid(), (dit != data.end()));

    while (dit != data.end()) {
      ASSERT_EQ(it->valid(), true);
      string prefix;
      string key;
      string key_minus_1;
      RocksDBStore::split_key(dit->first, &prefix, &key);
      //decrement key minimally
      key_minus_1 = key.substr(0, key.length() - 1) + std::string(1, key[key.length() - 1] - 1);
      KeyValueDB::WholeSpaceIterator it1 = db->get_wholespace_iterator();
      ASSERT_EQ(it1->upper_bound(prefix, key_minus_1), 0);
      ASSERT_EQ(it1->valid(), true);
      auto raw_key = it1->raw_key();
      ASSERT_EQ(raw_key.first, prefix);
      ASSERT_EQ(raw_key.second, key);
      if (verbose)
	std::cout << "upper_bound " << prefix << " " << key_minus_1 << std::endl;
      ASSERT_EQ(it->next(), 0);
      ++dit;
    }
    ASSERT_EQ(it->valid(), false);

    clear_db();
    next(X);
  } while (!end(X));
}

TEST_P(RocksDBShardingTest, wholespace_lookup_limits) {
  test_id X;
  zero(X);
  do {
    generate_data(X);
    data_to_db();

    //lookup before first
    if (data.size() > 0) {
      auto dit = data.begin();
      string prefix;
      string key;
      RocksDBStore::split_key(dit->first, &prefix, &key);
      KeyValueDB::WholeSpaceIterator it1 = db->get_wholespace_iterator();
      ASSERT_EQ(it1->lower_bound(" ", " "), 0);
      ASSERT_EQ(it1->valid(), true);
      auto raw_key = it1->raw_key();
      ASSERT_EQ(raw_key.first, prefix);
      ASSERT_EQ(raw_key.second, key);
    }
    //lookup after last
    KeyValueDB::WholeSpaceIterator it1 = db->get_wholespace_iterator();
    ASSERT_EQ(it1->lower_bound("~", "~"), 0);
    ASSERT_EQ(it1->valid(), false);

    clear_db();
    next(X);
  } while (!end(X));
}



class RocksDBResharding : public ::testing::Test {
public:
  boost::scoped_ptr<RocksDBStore> db;

  RocksDBResharding() : db(0) {}

  string _bl_to_str(bufferlist val) {
    string str(val.c_str(), val.length());
    return str;
  }

  void rm_r(string path) {
    string cmd = string("rm -r ") + path;
    if (verbose)
      cout << "==> " << cmd << std::endl;
    int r = ::system(cmd.c_str());
    if (r) {
      cerr << "failed with exit code " << r
	   << ", continuing anyway" << std::endl;
    }
  }

  void SetUp() override {
    verbose = getenv("VERBOSE") && strcmp(getenv("VERBOSE"), "1") == 0;

    int r = ::mkdir("kv_test_temp_dir", 0777);
    if (r < 0 && errno != EEXIST) {
      r = -errno;
      cerr << __func__ << ": unable to create kv_test_temp_dir: "
	   << cpp_strerror(r) << std::endl;
      return;
    }

    KeyValueDB* db_kv = KeyValueDB::create(g_ceph_context, "rocksdb",
					 "kv_test_temp_dir");
    RocksDBStore* db_rocks = dynamic_cast<RocksDBStore*>(db_kv);
    ceph_assert(db_rocks);
    db.reset(db_rocks);
    ASSERT_EQ(0, db->init(g_conf()->bluestore_rocksdb_options));
  }
  void TearDown() override {
    db.reset(nullptr);
    rm_r("kv_test_temp_dir");
  }

  bool verbose;
  std::vector<std::string> prefixes = {"Ad", "Betelgeuse", "C", "D", "Evade"};
  std::vector<std::string> randoms = {"0", "1", "2", "3", "4", "5",
				      "found", "brain", "fully", "pen", "worth", "race",
				      "stand", "nodded", "whenever", "surrounded", "industrial", "skin",
				      "this", "direction", "family", "beginning", "whenever", "held",
				      "metal", "year", "like", "valuable", "softly", "whistle",
				      "perfectly", "broken", "idea", "also", "coffee", "branch",
				      "tongue", "immediately", "bent", "partly", "burn", "include",
				      "certain", "burst", "final", "smoke", "positive", "perfectly"
  };
  int R = randoms.size();
  int k = 0;
  std::map<std::string, std::string> data;

  void generate_data() {
    data.clear();
    for (size_t p = 0; p < prefixes.size(); p++) {
      size_t elem_count = 1 << (( p * 3 ) + 3);
      for (size_t i = 0; i < elem_count; i++) {
	std::string key;
	for (int x = 0; x < 5; x++) {
	  key = key + randoms[rand() % R];
	}
	std::string value;
	for (int x = 0; x < 3; x++) {
	  value = value + randoms[rand() % R];
	}
	data[RocksDBStore::combine_strings(prefixes[p], key)] = value;
      }
    }
  }

  void data_to_db() {
    KeyValueDB::Transaction t = db->get_transaction();
    size_t i = 0;
    for (auto& d: data) {
      bufferlist v1;
      v1.append(d.second);
      string prefix;
      string key;
      RocksDBStore::split_key(d.first, &prefix, &key);
      t->set(prefix, key, v1);
      if (verbose)
	std::cout << "SET " << prefix << " " << key << std::endl;
      i++;
      if ((i % 1000) == 0) {
	ASSERT_EQ(db->submit_transaction_sync(t), 0);
	t.reset();
	if (verbose)
	  std::cout << "writing key to DB" << std::endl;
	t = db->get_transaction();
      }
    }
    if (verbose)
      std::cout << "writing keys to DB" << std::endl;
    ASSERT_EQ(db->submit_transaction_sync(t), 0);
  }

  void clear_db() {
    KeyValueDB::Transaction t = db->get_transaction();
    for (auto &d : data) {
      string prefix;
      string key;
      RocksDBStore::split_key(d.first, &prefix, &key);
      t->rmkey(prefix, key);
    }
    ASSERT_EQ(db->submit_transaction_sync(t), 0);
    //paranoid, check if db empty
    KeyValueDB::WholeSpaceIterator it = db->get_wholespace_iterator();
    ASSERT_EQ(it->seek_to_first(), 0);
    ASSERT_EQ(it->valid(), false);
  }

  void check_db() {
    KeyValueDB::WholeSpaceIterator it = db->get_wholespace_iterator();
    //move forward
    auto dit = data.begin();
    int r = it->seek_to_first();
    ASSERT_EQ(r, 0);
    ASSERT_EQ(it->valid(), (dit != data.end()));

    while (dit != data.end()) {
      ASSERT_EQ(it->valid(), true);
      string prefix;
      string key;
      RocksDBStore::split_key(dit->first, &prefix, &key);
      auto raw_key = it->raw_key();
      ASSERT_EQ(raw_key.first, prefix);
      ASSERT_EQ(raw_key.second, key);
      ASSERT_EQ(it->value().to_str(), dit->second);
      if (verbose)
	std::cout << "next " << prefix << " " << key << std::endl;
      ASSERT_EQ(it->next(), 0);
      ++dit;
    }
    ASSERT_EQ(it->valid(), false);
  }
};

TEST_F(RocksDBResharding, basic) {
  ASSERT_EQ(0, db->create_and_open(cout, ""));
  generate_data();
  data_to_db();
  check_db();
  db->close();
  ASSERT_EQ(db->reshard("Evade(4)"), 0);
  ASSERT_EQ(db->open(cout), 0);
  check_db();
  db->close();
}

TEST_F(RocksDBResharding, all_to_shards) {
  ASSERT_EQ(0, db->create_and_open(cout, ""));
  generate_data();
  data_to_db();
  check_db();
  db->close();
  ASSERT_EQ(db->reshard("Ad(1) Betelgeuse(1) C(1) D(1) Evade(1)"), 0);
  ASSERT_EQ(db->open(cout), 0);
  check_db();
  db->close();
}

TEST_F(RocksDBResharding, all_to_shards_and_back_again) {
  ASSERT_EQ(0, db->create_and_open(cout, ""));
  generate_data();
  data_to_db();
  check_db();
  db->close();
  ASSERT_EQ(db->reshard("Ad(1) Betelgeuse(1) C(1) D(1) Evade(1)"), 0);
  ASSERT_EQ(db->open(cout), 0);
  check_db();
  db->close();
  ASSERT_EQ(db->reshard(""), 0);
  ASSERT_EQ(db->open(cout), 0);
  check_db();
  db->close();
}

TEST_F(RocksDBResharding, resume_interrupted_at_batch) {
  ASSERT_EQ(0, db->create_and_open(cout, ""));
  generate_data();
  data_to_db();
  check_db();
  db->close();
  RocksDBStore::resharding_ctrl ctrl;
  ctrl.unittest_fail_after_first_batch = true;
  ASSERT_EQ(db->reshard("Evade(4)", &ctrl), -1000);
  ASSERT_NE(db->open(cout), 0);
  ASSERT_EQ(db->reshard("Evade(4)"), 0);
  ASSERT_EQ(db->open(cout), 0);
  check_db();
  db->close();
}

TEST_F(RocksDBResharding, resume_interrupted_at_column) {
  ASSERT_EQ(0, db->create_and_open(cout, ""));
  generate_data();
  data_to_db();
  check_db();
  db->close();
  RocksDBStore::resharding_ctrl ctrl;
  ctrl.unittest_fail_after_processing_column = true;
  ASSERT_EQ(db->reshard("Evade(4)", &ctrl), -1001);
  ASSERT_NE(db->open(cout), 0);
  ASSERT_EQ(db->reshard("Evade(4)"), 0);
  ASSERT_EQ(db->open(cout), 0);
  check_db();
  db->close();
}

TEST_F(RocksDBResharding, resume_interrupted_before_commit) {
  ASSERT_EQ(0, db->create_and_open(cout, ""));
  generate_data();
  data_to_db();
  check_db();
  db->close();
  RocksDBStore::resharding_ctrl ctrl;
  ctrl.unittest_fail_after_successful_processing = true;
  ASSERT_EQ(db->reshard("Evade(4)", &ctrl), -1002);
  ASSERT_NE(db->open(cout), 0);
  ASSERT_EQ(db->reshard("Evade(4)"), 0);
  ASSERT_EQ(db->open(cout), 0);
  check_db();
  db->close();
}

TEST_F(RocksDBResharding, prevent_incomplete_hash_change) {
  ASSERT_EQ(0, db->create_and_open(cout, "Evade(4,0-3)"));
  generate_data();
  data_to_db();
  check_db();
  db->close();
  RocksDBStore::resharding_ctrl ctrl;
  ctrl.unittest_fail_after_successful_processing = true;
  ASSERT_EQ(db->reshard("Evade(4,0-8)", &ctrl), -1002);
  ASSERT_NE(db->open(cout), 0);
  ASSERT_EQ(db->reshard("Evade(4,0-8)"), 0);
  ASSERT_EQ(db->open(cout), 0);
  check_db();
  db->close();
}

TEST_F(RocksDBResharding, change_reshard) {
  ASSERT_EQ(0, db->create_and_open(cout, "Ad(4)"));
  generate_data();
  data_to_db();
  check_db();
  db->close();
  {
    RocksDBStore::resharding_ctrl ctrl;
    ctrl.unittest_fail_after_first_batch = true;
    ASSERT_EQ(db->reshard("C(5) D(3)", &ctrl), -1000);
  }
  {
    RocksDBStore::resharding_ctrl ctrl;
    ASSERT_NE(db->open(cout), 0);
    ctrl.unittest_fail_after_first_batch = false;
    ctrl.unittest_fail_after_processing_column = true;
    ASSERT_EQ(db->reshard("C(5) Evade(2)", &ctrl), -1001);
  }
  {
    RocksDBStore::resharding_ctrl ctrl;
    ASSERT_NE(db->open(cout), 0);
    ctrl.unittest_fail_after_processing_column = false;
    ctrl.unittest_fail_after_successful_processing = true;
    ASSERT_EQ(db->reshard("Evade(2) D(3)", &ctrl), -1002);
  }
  {
    ASSERT_NE(db->open(cout), 0);
    ASSERT_EQ(db->reshard("Ad(1) Evade(5)"), 0);
  }
  {
    ASSERT_EQ(db->open(cout), 0);
    check_db();
    db->close();
  }
}

// Resharding moves a key with a Delete in its old column family and a Put in
// the new one. Moving it out of a column family that is kept and back leaves
// Put, Delete, Put there, so the single delete its user may still issue (the
// key was put once) could bring back the first Put.
TEST_F(RocksDBResharding, single_delete_after_move_and_back) {
  g_conf().set_val_or_die("rocksdb_single_delete_check", "true");
  g_conf().apply_changes(nullptr);
  ASSERT_EQ(0, db->create_and_open(cout, "O(3)"));
  std::vector<std::string> keys;
  {
    bufferlist v;
    v.append("value");
    auto t = db->get_transaction();
    for (int i = 0; i < 64; ++i) {
      keys.push_back("key" + std::to_string(i));
      t->set("O", keys.back(), v);
    }
    ASSERT_EQ(0, db->submit_transaction_sync(t));
  }
  db->close();
  ASSERT_EQ(0, db->reshard("O(5)"));
  ASSERT_EQ(0, db->reshard("O(3)"));
  ASSERT_EQ(0, db->open(cout));
  auto t = db->get_transaction();
  for (auto& k : keys) {
    t->rm_single_key("O", k);
  }
  ASSERT_EQ(0, db->submit_transaction_sync(t));
  EXPECT_EQ(0u, lsm_counter(db.get(), "single_delete_violations"));
  db->compact();
  for (auto& k : keys) {
    bufferlist v;
    EXPECT_EQ(-ENOENT, db->get("O", k, &v)) << k;
  }
  db->close();
  g_conf().set_val_or_die("rocksdb_single_delete_check", "false");
  g_conf().apply_changes(nullptr);
}

typedef std::mt19937 gen_type;

class RocksDBSplitRange : public ::testing::Test {
public:
  boost::scoped_ptr<RocksDBStore> db;
  gen_type rng = gen_type(0);
  RocksDBSplitRange() : db(0) {}

  string _bl_to_str(bufferlist val) {
    string str(val.c_str(), val.length());
    return str;
  }

  void rm_r(string path) {
    string cmd = string("rm -r ") + path;
    if (verbose)
      cout << "==> " << cmd << std::endl;
    int r = ::system(cmd.c_str());
    if (r) {
      cerr << "failed with exit code " << r
        << ", continuing anyway" << std::endl;
    }
  }

  void SetUp() override {
    verbose = getenv("VERBOSE") && strcmp(getenv("VERBOSE"), "1") == 0;

    int r = ::mkdir("kv_test_temp_dir", 0777);
    if (r < 0 && errno != EEXIST) {
      r = -errno;
      cerr << __func__ << ": unable to create kv_test_temp_dir: "
        << cpp_strerror(r) << std::endl;
      return;
    }

    KeyValueDB* db_kv = KeyValueDB::create(g_ceph_context, "rocksdb", "kv_test_temp_dir");
    RocksDBStore* db_rocks = dynamic_cast<RocksDBStore*>(db_kv);
    ceph_assert(db_rocks);
    db.reset(db_rocks);
    ASSERT_EQ(0, db->init(g_conf()->bluestore_rocksdb_options));
  }

  void TearDown() override {
    db.reset(nullptr);
    rm_r("kv_test_temp_dir");
  }

  bool is_jenkins() {
    return (getenv("JENKINS_HOME") != nullptr);
  }

  bool verbose;
  std::vector<std::string> random_words = {
    "found", "brain", "fully", "pen", "worth", "race",
    "stand", "nodded", "whenever", "surrounded", "industrial", "skin",
    "this", "direction", "family", "beginning", "whenever", "held",
    "metal", "year", "like", "valuable", "softly", "whistle",
    "perfectly", "broken", "idea", "also", "coffee", "branch",
    "tongue", "immediately", "bent", "partly", "burn", "include",
    "certain", "burst", "final", "smoke", "positive", "perfectly"
  };
  uniform_int_distribution<> uniform_random_words =
    uniform_int_distribution<>(0, random_words.size() - 1);
  uniform_int_distribution<> random_byte =
    uniform_int_distribution<>('!', '~');
  std::map<std::string, std::string> data;

  std::string random_string(uint32_t msg_size, uint32_t compress_target)
  {
    std::string result;
    uint32_t s = 0; // accumulated message
    uint32_t c = 0; // estimated compressed size
    // pick words
    while (s < msg_size && (msg_size - s) > (compress_target - c)) {
      uint32_t idx = uniform_random_words(rng);
      result += random_words[idx];
      s += random_words[idx].length();
      c += 2; //~1 = random byte, ~2 = ref message
    }
    // fillup with full random bytes
    while (s < msg_size) {
      result.push_back(random_byte(rng));
      s++;
    }
    return result;
  }

  struct DataToDB {
    KeyValueDB* db;
    std::string prefix;
    KeyValueDB::Transaction t;
    uint32_t cnt = 0;
    DataToDB(KeyValueDB* db, const std::string& prefix)
    : db(db), prefix(prefix)
    {
      t = db->get_transaction();
    }
    void add(const std::string& key, const std::string& value)
    {
      bufferlist v;
      v.append(value);
      t->set(prefix, key, v);
      cnt++;
      if ((cnt % 1000) == 0) {
        ASSERT_EQ(db->submit_transaction_sync(t), 0);
        t.reset();
        t = db->get_transaction();
      }
    }
    void rm(const std::string& key)
    {
      t->rmkey(prefix, key);
      cnt++;
      if ((cnt % 1000) == 0) {
        ASSERT_EQ(db->submit_transaction_sync(t), 0);
        t.reset();
        t = db->get_transaction();
      }
    }
    void flush()
    {
      ASSERT_EQ(db->submit_transaction_sync(t), 0);
      t.reset();
      t = db->get_transaction();
    }
  };

  struct TreeGen {
    uint32_t left_w;
    uint32_t right_w;
    std::string left_name;
    std::string right_name;
    bool sub_tree_branch(int& n) const
    {
      uint32_t count_left = (n * left_w) / (left_w + right_w);
      uint32_t rem = (n * left_w) % (left_w + right_w);
      uint32_t count_right = n - count_left;
      if (rem >= right_w) {
        n = count_left;
        return false; //left
      } else {
        n = count_right - 1; //right
        return true;
      }
    }
    std::string get_branch_name(int n) const
    {
      std::string result;
      while (n > 0) {
        bool do_right = sub_tree_branch(n);
        if (do_right)
          result.append(right_name);
        else
          result.append(left_name);
      }
      return result;
    }
    TreeGen(
      uint32_t left_weight,
      uint32_t right_weight,
      const std::string& left_name,
      const std::string& right_name)
      : left_w(left_weight)
      , right_w(right_weight)
      , left_name(left_name)
      , right_name(right_name)
    {
      if (left_weight < right_weight) {
        std::swap(this->left_name, this->right_name);
        std::swap(left_weight, right_weight);
      }
    }
  };

  void grow_tree(
    const TreeGen& t, DataToDB& data_to_db,
    uint32_t key_from, uint32_t key_to,
    const std::string& key_tail,
    uint32_t value_size, uint32_t value_comp_size)
  {
    for(uint32_t i = key_from; i < key_to; i++) {
      std::string key = t.get_branch_name(i) + key_tail;
      std::string value = random_string(value_size, value_comp_size);
      data_to_db.add(key, value);
    }
    data_to_db.flush();
  }

  void prune_tree(
    const TreeGen& t, DataToDB& data_to_db,
    uint32_t key_from, uint32_t key_to,
    const std::string& key_tail)
  {
    for(uint32_t i = key_from; i < key_to; i++) {
      std::string key = t.get_branch_name(i) + key_tail;
      data_to_db.rm(key);
    }
    data_to_db.flush();
  }

  std::pair<uint64_t, uint64_t> get_split_quality(
    const std::string& prefix,
    const std::vector<KeyValueDB::keyrange_t>& chunks)
  {
    uint64_t all_keys = 0;
    uint64_t max_keys = 0;
    KeyValueDB::Iterator it;
    it = db->get_iterator(prefix);
    if (verbose) std::cout << "keys_in_shards: ";
    for (const auto& c : chunks) {
      uint64_t keys = 0;
      it->lower_bound(c.first_key);
      while(it->valid() && it->key() < c.upper_bound) {
        keys++;
        all_keys++;
        it->next();
      }
      if (verbose) std::cout << keys << " " << std::flush;
      if (max_keys < keys) {
        max_keys = keys;
      }
    }
    if (verbose) std::cout << std::endl;
    return make_pair(all_keys, max_keys);
  }

  void scan_split_quality(
    const std::string& prefix)
  {
    if (!verbose) return;
    std::vector<KeyValueDB::keyrange_t> chunks;
    auto c_set = {1, 3, 5, 10, 20, 30};
    auto p_set = {0.2, 0.1, 0.05, 0.02, 0.01};
    std::cout << fmt::format("{:6}","");
    for (uint32_t c: c_set) {
      std::cout << fmt::format("{:10}",c);
    }
    std::cout << std::endl;
    for (double prec: p_set) {
      std::cout << fmt::format("{:5.2f} ",prec);
      for (uint32_t c: c_set) {
        utime_t start = ceph_clock_now();
        db->util_divide_key_range(
          prefix, "", std::string(20, '\377'),
          c, 1000000, prec, chunks);
        utime_t end = ceph_clock_now();
        std::cout << fmt::format("{:7.3f}/{:2}", double(end - start) * 1000, chunks.size());
      }
      std::cout << std::endl;
    }
  }
};

TEST_F(RocksDBSplitRange, grow_tree) {
  ASSERT_EQ(0, db->create_and_open(cout, "O"));

  TreeGen t(70, 30, "l", "r");
  DataToDB to_db(db.get(), "O");
  vector<uint32_t> keys_to_test = {0, 1000, 10000, 100000, 1'000'000, 2'000'000, 5'000'000, 10'000'000};
  if (is_jenkins()) keys_to_test = {1'000'000};
  uint64_t keys = 0;
  for (auto keys_end : keys_to_test) {
    if (verbose) std::cout << "grow " << keys << "->" << keys_end << std::endl;
    grow_tree(t, to_db, keys, keys_end, "a", 1000, 300);
    keys = keys_end;
    keys_end = keys_end * 2;

    std::vector<KeyValueDB::keyrange_t> chunks;
    utime_t start = ceph_clock_now();
    db->util_divide_key_range(
      "O", "", "",
      10, 10000000, 0.1, chunks);
    utime_t end = ceph_clock_now();
    if (verbose) std::cout << "time=" << end - start << std::endl;
    auto [all_keys, max_keys] = get_split_quality("O", chunks);
    double speedup = double(all_keys) / max_keys;
    if (verbose) std::cout << "quality=" << double(all_keys) / max_keys / chunks.size()
      << " speedup=" << speedup << std::endl;
    EXPECT_EQ(all_keys, keys);
    if (all_keys > 1000000) {
      EXPECT_GT(speedup, 8);
    }
    scan_split_quality("O");
  }
  db->close();
}

TEST_F(RocksDBSplitRange, grow_tree_high_quality) {
  ASSERT_EQ(0, db->create_and_open(cout, "O"));

  TreeGen t(70, 30, "l", "r");
  DataToDB to_db(db.get(), "O");
  vector<uint32_t> keys_to_test = {0, 1000, 10000, 100000, 1'000'000, 2'000'000, 5'000'000, 10'000'000};
  if (is_jenkins()) keys_to_test = {1'000'000};
  uint64_t keys = 0;
  for (auto keys_end : keys_to_test) {
    if (verbose) std::cout << "grow " << keys << "->" << keys_end << std::endl;
    grow_tree(t, to_db, keys, keys_end, "a", 1000, 300);
    keys = keys_end;
    keys_end = keys_end * 2;

    std::vector<KeyValueDB::keyrange_t> chunks;
    db->util_divide_key_range(
      "O", "", "",
      10, 10000000, 0.02, chunks);
    auto [all_keys, max_keys] = get_split_quality("O", chunks);
    double speedup = double(all_keys) / max_keys;
    if (verbose) std::cout << "quality=" << double(all_keys) / max_keys / chunks.size()
      << " speedup=" << speedup << std::endl;
    EXPECT_EQ(all_keys, keys);
    if (all_keys > 1000000) {
      EXPECT_GT(speedup, 8);
    }
    scan_split_quality("O");
  }
  db->close();
}

TEST_F(RocksDBSplitRange, grow_two_trees) {
  ASSERT_EQ(0, db->create_and_open(cout, "O"));

  TreeGen t1(70, 30, "left", "right");
  TreeGen t2(60, 40, "left", "right");
  DataToDB to_db(db.get(), "O");
  vector<uint32_t> keys_to_test = {0, 1000, 10000, 100000, 1'000'000, 2'000'000, 5'000'000, 10'000'000};
  if (is_jenkins()) keys_to_test = {1'000'000};
  uint64_t keys = 0;
  for (auto keys_end : keys_to_test) {
    if (verbose) std::cout << "grow " << keys << "->" << keys_end << std::endl;
    grow_tree(t1, to_db, keys, keys_end, "a", 1000, 300);
    grow_tree(t2, to_db, keys, keys_end, "b", 500, 150);
    keys = keys_end;
    keys_end = keys_end * 2;

    std::vector<KeyValueDB::keyrange_t> chunks;
    db->util_divide_key_range(
      "O", "", "",
      10, 10000000, 0.1, chunks);
    auto [all_keys, max_keys] = get_split_quality("O", chunks);
    double speedup = double(all_keys) / max_keys;
    if (verbose) std::cout << "quality=" << double(all_keys) / max_keys / chunks.size()
      << " speedup=" << speedup << std::endl;
    EXPECT_EQ(all_keys, keys * 2);
    if (all_keys > 1000000) {
      EXPECT_GT(speedup, 5);
    }
    scan_split_quality("O");
  }
  db->close();
}

TEST_F(RocksDBSplitRange, grow_prune_tree) {
  ASSERT_EQ(0, db->create_and_open(cout, "O"));

  TreeGen t(70, 30, "l", "r");
  DataToDB to_db(db.get(), "O");
  vector<uint32_t> keys_to_test = {0, 1000, 10000, 100000, 1'000'000, 2'000'000, 5'000'000, 10'000'000};
  if (is_jenkins()) keys_to_test = {1'000'000};
  uint64_t keys = 0;
  uint64_t pruned_keys = 0;
  for (auto keys_end : keys_to_test) {
    if (verbose) std::cout << "grow  " << keys << "->" << keys_end << std::endl;
    grow_tree(t, to_db, keys, keys_end, "a", 1000, 300);
    if (verbose) std::cout << "prune " << pruned_keys << "->" << keys / 2 << std::endl;
    prune_tree(t, to_db, pruned_keys, keys / 2, "a");
    pruned_keys = keys / 2;
    keys = keys_end;
    keys_end = keys_end * 2;

    std::vector<KeyValueDB::keyrange_t> chunks;
    db->util_divide_key_range(
      "O", "", "",
      10, 10000000, 0.1, chunks);
    auto [all_keys, max_keys] = get_split_quality("O", chunks);
    double speedup = double(all_keys) / max_keys;
    if (verbose) std::cout << "quality=" << double(all_keys) / max_keys / chunks.size()
      << " speedup=" << speedup << std::endl;
    EXPECT_EQ(all_keys, keys - pruned_keys);
    if (all_keys > 1000000) {
      EXPECT_GT(speedup, 5);
    }
    scan_split_quality("O");
  }
  db->close();
}

TEST_F(RocksDBSplitRange, grow_tree_small_leaves) {
  ASSERT_EQ(0, db->create_and_open(cout, "O"));

  TreeGen t(7, 3, "0", "1");
  DataToDB to_db(db.get(), "O");
  vector<uint32_t> keys_to_test = {
    0, 1000, 10000, 100000, 1'000'000, 2'000'000, 5'000'000, 10'000'000, 20'000'000, 50'000'000};
  if (is_jenkins()) keys_to_test = {2'500'000};

  uint64_t keys = 0;
  for (auto keys_end : keys_to_test) {
    if (verbose) std::cout << "grow " << keys << "->" << keys_end << std::endl;
    grow_tree(t, to_db, keys, keys_end, "aaaa", 100, 30);
    keys = keys_end;
    keys_end = keys_end * 2;

    std::vector<KeyValueDB::keyrange_t> chunks;
    db->util_divide_key_range(
      "O", "", "",
      10, 10000000, 0.05, chunks);
    auto [all_keys, max_keys] = get_split_quality("O", chunks);
    double speedup = double(all_keys) / max_keys;
    if (verbose) std::cout << "quality=" << double(all_keys) / max_keys / chunks.size()
      << " speedup=" << speedup << std::endl;
    EXPECT_EQ(all_keys, keys);
    if (all_keys > 2000000) {
      EXPECT_GT(speedup, 6);
    }
    scan_split_quality("O");
  }
  db->close();
}


INSTANTIATE_TEST_SUITE_P(
  KeyValueDB,
  KVTest,
  ::testing::Values("rocksdb"));

INSTANTIATE_TEST_SUITE_P(
  KeyValueDB,
  RocksDBShardingTest,
  ::testing::Values("Betelgeuse D",
		    "Betelgeuse(3) D",
		    "Betelgeuse D(3)",
		    "Betelgeuse(3) D(3)"));

int main(int argc, char **argv) {
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
			 CODE_ENVIRONMENT_UTILITY,
			 CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  g_ceph_context->_conf.set_val(
    "enable_experimental_unrecoverable_data_corrupting_features",
    "rocksdb");
  g_ceph_context->_conf.apply_changes(nullptr);

  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
