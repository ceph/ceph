// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <limits>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/thread.hh>

#include "os/Transaction.h"

#include "crimson/os/cyanstore/cyan_store.h"
#include "test/crimson/gtest_seastar.h"

using ceph::bufferlist;
using crimson::os::CollectionRef;
using crimson::os::CyanStore;
using CTransaction = ceph::os::Transaction;

namespace {

bufferlist to_bl(const std::string& data)
{
  bufferlist bl;
  bl.append(data);
  return bl;
}

ghobject_t make_oid(const std::string& name, uint32_t hash = 0)
{
  return ghobject_t(
    hobject_t(object_t(name), "", CEPH_NOSNAP, hash, 1, ""));
}

ghobject_t make_gen_oid(const ghobject_t& oid, gen_t gen)
{
  auto ret = oid;
  ret.generation = gen;
  return ret;
}

} // namespace

struct cyan_store_test_t : public seastar_test_suite_t {
  const coll_t cid{spg_t{pg_t{0, 1}}};
  std::unique_ptr<CyanStore::Shard> store;
  CollectionRef coll;

  seastar::future<> set_up_fut() final {
    return seastar::async([this] {
      store = std::make_unique<CyanStore::Shard>("not_used", 1, 0);
      coll = create_collection(cid, 0);
    });
  }

  seastar::future<> tear_down_fut() final {
    coll.reset();
    store.reset();
    return seastar::now();
  }

  // all of these run in a seastar thread

  CollectionRef create_collection(const coll_t& c, int bits) {
    auto ret = store->create_new_collection(c).get();
    CTransaction t;
    t.create_collection(c, bits);
    store->do_transaction(ret, std::move(t)).get();
    return ret;
  }

  void do_transaction(CTransaction&& t) {
    store->do_transaction(coll, std::move(t)).get();
  }

  void write(const ghobject_t& oid, uint64_t off, const std::string& data) {
    CTransaction t;
    t.write(cid, oid, off, data.size(), to_bl(data));
    do_transaction(std::move(t));
  }

  void check_contents(
    CollectionRef c, const ghobject_t& oid, const std::string& expected) {
    auto st = store->stat(c, oid).unsafe_get();
    EXPECT_EQ(uint64_t(st.st_size), expected.size());
    auto ret = store->read(c, oid, 0, expected.size()).unsafe_get();
    EXPECT_EQ(ret.to_str(), expected);
  }

  void check_contents(const ghobject_t& oid, const std::string& expected) {
    check_contents(coll, oid, expected);
  }

  bool object_exists(CollectionRef c, const ghobject_t& oid) {
    return store->exists(c, oid).unsafe_get();
  }

  // as a scrub lists them: without a limit
  std::vector<ghobject_t> list(CollectionRef c) {
    auto ret = store->list_objects(
      c, ghobject_t(), ghobject_t::get_max(),
      std::numeric_limits<uint64_t>::max()).get();
    return std::get<0>(ret);
  }
};

TEST_F(cyan_store_test_t, clone_range)
{
  run_async([this] {
    const auto src = make_oid("src");
    const auto dst = make_oid("dst");
    write(src, 0, std::string(8192, 'a'));

    // creates the destination
    {
      CTransaction t;
      t.clone_range(cid, src, dst, 4096, 4096, 4096);
      do_transaction(std::move(t));
    }
    check_contents(dst, std::string(4096, '\0') + std::string(4096, 'a'));
    EXPECT_EQ(store->get_used_bytes(), 2u * 8192);

    // all of the source into a larger destination
    write(dst, 0, std::string(16384, 'b'));
    {
      CTransaction t;
      t.clone_range(cid, src, dst, 0, 8192, 0);
      do_transaction(std::move(t));
    }
    check_contents(dst, std::string(8192, 'a') + std::string(8192, 'b'));
    check_contents(src, std::string(8192, 'a'));
    EXPECT_EQ(store->get_used_bytes(), 8192u + 16384);
  });
}

TEST_F(cyan_store_test_t, rename)
{
  run_async([this] {
    const auto oid = make_oid("object");
    const auto gen1 = make_gen_oid(oid, 1);
    const auto gen2 = make_gen_oid(oid, 2);
    const std::string data(4096, 'a');
    write(oid, 0, data);
    {
      CTransaction t;
      t.collection_move_rename(cid, oid, cid, gen1);
      do_transaction(std::move(t));
    }
    EXPECT_FALSE(object_exists(coll, oid));
    check_contents(gen1, data);
    EXPECT_EQ(list(coll), std::vector<ghobject_t>{gen1});
    {
      CTransaction t;
      t.try_rename(cid, gen1, oid);
      do_transaction(std::move(t));
    }
    EXPECT_FALSE(object_exists(coll, gen1));
    check_contents(oid, data);
    EXPECT_EQ(list(coll), std::vector<ghobject_t>{oid});

    // without a source nothing happens, and the next operation is applied
    const auto other = make_oid("other");
    {
      CTransaction t;
      t.try_rename(cid, gen1, gen2);
      t.collection_move_rename(cid, gen1, cid, gen2);
      t.touch(cid, other);
      do_transaction(std::move(t));
    }
    EXPECT_FALSE(object_exists(coll, gen2));
    EXPECT_TRUE(object_exists(coll, other));
    EXPECT_EQ(store->get_used_bytes(), data.size());
  });
}

// An overwrite and a delete in an EC pool, and the rollback of both.
TEST_F(cyan_store_test_t, ec_rollback)
{
  run_async([this] {
    const auto oid = make_oid("object");
    const auto gen1 = make_gen_oid(oid, 1);
    const auto gen2 = make_gen_oid(oid, 2);
    const std::string data(16384, 'a');
    write(oid, 0, data);
    {
      CTransaction t;
      t.touch(cid, gen1);
      t.clone_range(cid, oid, gen1, 4096, 4096, 4096);
      t.write(cid, oid, 4096, 4096, to_bl(std::string(4096, 'b')));
      do_transaction(std::move(t));
    }
    {
      CTransaction t;
      t.collection_move_rename(cid, oid, cid, gen2);
      do_transaction(std::move(t));
    }
    EXPECT_FALSE(object_exists(coll, oid));
    {
      CTransaction t;
      t.remove(cid, oid);
      t.collection_move_rename(cid, gen2, cid, oid);
      t.clone_range(cid, gen1, oid, 4096, 4096, 4096);
      t.remove(cid, gen1);
      do_transaction(std::move(t));
    }
    check_contents(oid, data);
    EXPECT_EQ(list(coll), std::vector<ghobject_t>{oid});
    EXPECT_EQ(store->get_used_bytes(), data.size());
  });
}

TEST_F(cyan_store_test_t, split_collection)
{
  run_async([this] {
    // the lowest bit of the hash selects the PG after the split
    const auto stays = make_oid("stays", 2);
    const auto moves = make_oid("moves", 3);
    const auto moves_gen = make_gen_oid(moves, 1);
    for (auto& oid : {stays, moves, moves_gen}) {
      write(oid, 0, oid.hobj.oid.name);
    }
    const coll_t child_cid{spg_t{pg_t{1, 1}}};
    auto child = create_collection(child_cid, 1);
    {
      CTransaction t;
      t.split_collection(cid, 1, 1, child_cid);
      do_transaction(std::move(t));
    }
    EXPECT_EQ(list(coll), std::vector<ghobject_t>{stays});
    EXPECT_EQ(list(child), (std::vector<ghobject_t>{moves_gen, moves}));
    EXPECT_FALSE(object_exists(coll, moves));
    check_contents(coll, stays, "stays");
    check_contents(child, moves, "moves");
    check_contents(child, moves_gen, "moves");

    // and merge them again
    {
      CTransaction t;
      t.merge_collection(child_cid, cid, 0);
      t.collection_set_bits(cid, 0);
      do_transaction(std::move(t));
    }
    EXPECT_EQ(list(coll).size(), 3u);
    check_contents(coll, moves, "moves");
  });
}

// These do nothing if there is no object or attribute, as in the other
// stores, and the operations behind them are applied.
TEST_F(cyan_store_test_t, skip_missing)
{
  run_async([this] {
    const auto oid = make_oid("object");
    const auto missing = make_oid("missing");
    {
      CTransaction t;
      t.remove(cid, missing);
      t.truncate(cid, missing, 0);
      t.rmattrs(cid, missing);
      t.omap_clear(cid, missing);
      t.touch(cid, oid);
      t.rmattr(cid, oid, "attr");
      t.write(cid, oid, 0, 4096, to_bl(std::string(4096, 'a')));
      do_transaction(std::move(t));
    }
    EXPECT_FALSE(object_exists(coll, missing));
    check_contents(oid, std::string(4096, 'a'));
  });
}
