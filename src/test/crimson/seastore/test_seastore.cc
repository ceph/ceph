// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <limits>
#include <set>
#include <span>
#include <string>
#include <iostream>
#include <sstream>

#include "test/crimson/gtest_seastar.h"

#include "test/crimson/seastore/transaction_manager_test_state.h"

#include "crimson/os/futurized_collection.h"
#include "crimson/os/seastore/seastore.h"
#include "crimson/os/seastore/onode.h"

#include "common/strtol.h" // for ritoa()
#include "include/ceph_features.h"

using namespace crimson;
using namespace crimson::os;
using namespace crimson::os::seastore;
using SeaStoreShard = FuturizedStore::Shard;
using CTransaction = ceph::os::Transaction;
using namespace std;

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_test);
  }
}

ghobject_t make_oid(int i) {
  stringstream ss;
  ss << "object_" << i;
  auto ret = ghobject_t(
    hobject_t(
      sobject_t(ss.str(), CEPH_NOSNAP)));
  ret.set_shard(shard_id_t(shard_id_t::NO_SHARD));
  ret.hobj.nspace = "asdf";
  ret.hobj.pool = 0;
  uint32_t reverse_hash = hobject_t::_reverse_bits(0);
  ret.hobj.set_bitwise_key_u32(reverse_hash + i * 100);
  return ret;
}

ghobject_t make_temp_oid(int i) {
  stringstream ss;
  ss << "temp_object_" << i;
  auto ret = ghobject_t(
    hobject_t(
      sobject_t(ss.str(), CEPH_NOSNAP)));
  ret.set_shard(shard_id_t(shard_id_t::NO_SHARD));
  ret.hobj.nspace = "hjkl";
  ret.hobj.pool = -2ll;
  uint32_t reverse_hash = hobject_t::_reverse_bits(0);
  ret.hobj.set_bitwise_key_u32(reverse_hash + i * 100);
  return ret;
}

// the rollback object that an EC pool keeps for a write of the given version
ghobject_t make_gen_oid(const ghobject_t &oid, gen_t gen) {
  auto ret = oid;
  ret.generation = gen;
  return ret;
}

// an object of a pool with several PGs, the hashes are spread out
ghobject_t make_hashed_oid(int64_t pool, int i) {
  auto ret = make_oid(i);
  ret.hobj.pool = pool;
  ret.hobj.set_hash(static_cast<uint32_t>(i) * 2654435761u);
  return ret;
}

struct seastore_test_t :
  public seastar_test_suite_t,
  SeaStoreTestState {

  coll_t coll_name{spg_t{pg_t{0, 0}}};
  CollectionRef coll;

  seastore_test_t() {}

  seastar::future<> set_up_fut() final {
    return tm_setup(
    ).then([this] {
      return sharded_seastore->create_new_collection(coll_name);
    }).then([this](auto coll_ref) {
      coll = coll_ref;
      CTransaction t;
      t.create_collection(coll_name, 0);
      return sharded_seastore->do_transaction(
	coll,
	std::move(t));
    });
  }

  seastar::future<> tear_down_fut() final {
    coll.reset();
    return tm_teardown();
  }

  void do_transaction(CTransaction &&t) {
    return (void)sharded_seastore->do_transaction(
      coll,
      std::move(t)).get();
  }

  SeaStore::Shard &seastore_shard() {
    return static_cast<SeaStore::Shard&>(*sharded_seastore);
  }

  // A restart leaves the open segments, and opens new ones. This is for tests
  // that restart so often that the small device runs out of them otherwise.
  void clean_and_restart() {
    seastore->do_gc().get();
    restart();
  }

  uint64_t submit_concurrently(std::vector<CTransaction> &&txns) {
    const auto before = seastore_shard().get_num_batches();
    std::vector<seastar::future<>> futs;
    for (auto &t : txns) {
      futs.push_back(sharded_seastore->do_transaction(coll, std::move(t)));
    }
    seastar::when_all_succeed(futs.begin(), futs.end()).get();
    return seastore_shard().get_num_batches() - before;
  }

  static CTransaction make_write_txn(
    const coll_t &cid, const ghobject_t &oid, size_t len, char fill) {
    bufferlist bl;
    bl.append(std::string(len, fill));
    CTransaction t;
    t.write(cid, oid, 0, bl.length(), bl);
    return t;
  }

  void check_contents(const ghobject_t &oid, size_t len, char fill) {
    auto ret = sharded_seastore->read(coll, oid, 0, len).unsafe_get();
    bufferlist expected;
    expected.append(std::string(len, fill));
    EXPECT_EQ(ret, expected);
  }

  static bufferlist to_bl(const std::string &data) {
    bufferlist bl;
    bl.append(data);
    return bl;
  }

  // data that differs from one 512 byte piece to the next, from the given
  // letter on
  static std::string make_pattern(size_t len, char first) {
    std::string ret(len, first);
    for (size_t i = 0; i < len; ++i) {
      ret[i] = first + (i / 512) % 23;
    }
    return ret;
  }

  static void overwrite_data(
    std::string &data, size_t off, const std::string &with) {
    if (data.size() < off + with.size()) {
      data.resize(off + with.size(), '\0');
    }
    data.replace(off, with.size(), with);
  }

  // all of the object's data
  void check_contents(const ghobject_t &oid, const std::string &expected) {
    auto st = sharded_seastore->stat(coll, oid).unsafe_get();
    EXPECT_EQ(uint64_t(st.st_size), expected.size());
    auto ret = sharded_seastore->read(
      coll, oid, 0, expected.size()).unsafe_get();
    EXPECT_EQ(ret, to_bl(expected));
  }

  // memory that is freed here and used again must not have the right data
  static void fill_freed_memory() {
    for (auto len : {0x1000, 0x6000, 0x8000}) {
      std::vector<ceph::bufferptr> bufs;
      for (int i = 0; i < 64; ++i) {
        bufs.push_back(ceph::buffer::create_page_aligned(len));
        memset(bufs.back().c_str(), 0xff, len);
      }
    }
  }

  static coll_t make_coll(int64_t pool, unsigned ps) {
    return coll_t{spg_t{pg_t{ps, static_cast<uint64_t>(pool)}}};
  }

  CollectionRef create_collection(const coll_t &cid, int bits) {
    auto ret = sharded_seastore->create_new_collection(cid).get();
    CTransaction t;
    t.create_collection(cid, bits);
    do_transaction(std::move(t));
    return ret;
  }

  void touch_all(const coll_t &cid, const std::set<ghobject_t> &oids) {
    CTransaction t;
    for (const auto &oid : oids) {
      t.touch(cid, oid);
      if (t.get_num_ops() == 64) {
        do_transaction(std::move(t));
        t = CTransaction{};
      }
    }
    do_transaction(std::move(t));
  }

  std::set<ghobject_t> list_all(const CollectionRef &c) {
    const auto [objects, next] = sharded_seastore->list_objects(
      c, ghobject_t(), ghobject_t::get_max(),
      std::numeric_limits<int32_t>::max()).get();
    EXPECT_EQ(next, ghobject_t::get_max());
    return std::set<ghobject_t>(objects.begin(), objects.end());
  }

  // those of the given objects whose hash is in a PG
  static std::set<ghobject_t> select_objects(
    const std::set<ghobject_t> &oids, int bits, unsigned ps) {
    std::set<ghobject_t> ret;
    for (const auto &oid : oids) {
      if (oid.match(bits, ps)) {
        ret.insert(oid);
      }
    }
    return ret;
  }

  bool object_exists(const ghobject_t &oid) {
    return object_exists_in(coll, oid);
  }

  bool object_exists_in(const CollectionRef &c, const ghobject_t &oid) {
    return sharded_seastore->exists(c, oid).unsafe_get();
  }

  // the mappings in the LBA tree that belong to objects
  struct lba_counts_t {
    uint64_t direct = 0;
    uint64_t indirect = 0;
    uint64_t reserved = 0;
    std::vector<laddr_t> addresses;

    uint64_t total() const {
      return direct + indirect + reserved;
    }
  };

  static base_iertr::future<> count_lba_mappings(
    TransactionManager &tm,
    crimson::os::seastore::Transaction &t,
    lba_counts_t &counts) {
    auto mapping = co_await tm.lower_bound_pin(t, L_ADDR_MIN);
    while (!mapping.is_end()) {
      if (mapping.get_key().is_object_address()) {
        counts.addresses.push_back(mapping.get_key());
        if (mapping.is_indirect()) {
          ++counts.indirect;
        } else if (mapping.is_zero_reserved()) {
          ++counts.reserved;
        } else {
          ++counts.direct;
        }
      }
      mapping = co_await mapping.next();
    }
  }

  lba_counts_t get_lba_counts() {
    auto &tm = seastore_shard().get_transaction_manager();
    lba_counts_t counts;
    repeat_eagain([&tm, &counts] {
      counts = lba_counts_t{};
      return tm.with_transaction_intr(
        crimson::os::seastore::Transaction::src_t::READ,
        "count_lba_mappings",
        CACHE_HINT_TOUCH,
        [&tm, &counts](auto &t) {
          return count_lba_mappings(tm, t, counts);
        });
    }).unsafe_get();
    return counts;
  }

  void set_meta(
    const std::string& key,
    const std::string& value) {
    return (void)seastore->write_meta(key, value).get();
  }

  std::tuple<int, std::string> get_meta(
    const std::string& key) {
    return seastore->read_meta(key).get();
  }

  store_statfs_t get_stat() {
    auto st = seastore->stat(
      ).get();
    return st;
  }

  struct object_state_t {
    const coll_t cid;
    const CollectionRef coll;
    const ghobject_t oid;

    std::map<string, bufferlist> omap;
    bufferlist contents;

    ObjectStore::omap_iter_ret_t check_iterate(
      std::string_view key,
      std::string_view value,
      std::map<string, bufferlist>::iterator &refiter)
    {
      if (refiter != omap.end()) {
        EXPECT_EQ(refiter->first, key);
      }
      if (refiter != omap.end() && refiter->first < key) {
        auto ite = omap.find(std::string(key));
        auto dist = std::distance(refiter, ite);
        for (int i = 0; i < dist; i++) {
          logger().debug(
            "check_omap: missing omap key {}",
            refiter->first);
          EXPECT_TRUE(false) << "missing omap key " << refiter->first;
          return ObjectStore::omap_iter_ret_t::STOP;
        }
        ++refiter;
        EXPECT_EQ(refiter->first, key);
      } else if (refiter == omap.end() || refiter->first > key) {
        logger().debug(
          "check_omap: extra omap key {}",
          key);
        EXPECT_TRUE(false) << "extra omap key " << key;
        return ObjectStore::omap_iter_ret_t::STOP;
      } else {
        ceph::bufferlist bl;
        bl.append(value);
        EXPECT_EQ(bl, refiter->second);
        ++refiter;
      }
      return ObjectStore::omap_iter_ret_t::NEXT;
    }

    std::map<snapid_t, bufferlist> clone_contents;

    void touch(
      CTransaction &t) {
      t.touch(cid, oid);
    }

    void touch(
      SeaStoreShard &sharded_seastore) {
      CTransaction t;
      touch(t);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    void set_log_object(
      SeaStoreShard &sharded_seastore) {
      CTransaction t;
      t.set_alloc_hint(cid, oid, 0, 0, CEPH_OSD_ALLOC_HINT_FLAG_LOG);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    void truncate(
      CTransaction &t,
      uint64_t off) {
      t.truncate(cid, oid, off);
    }

    void truncate(
      SeaStoreShard &sharded_seastore,
      uint64_t off) {
      CTransaction t;
      truncate(t, off);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    std::map<uint64_t, uint64_t> fiemap(
      SeaStoreShard &sharded_seastore,
      uint64_t off,
      uint64_t len) {
      return sharded_seastore.fiemap(coll, oid, off, len).unsafe_get();
    }

    bufferlist readv(
      SeaStoreShard &sharded_seastore,
      interval_set<uint64_t>&m) {
      return sharded_seastore.readv(coll, oid, m).unsafe_get();
    }

    void remove(
      CTransaction &t) {
      t.remove(cid, oid);
    }

    void remove(
      SeaStoreShard &sharded_seastore) {
      CTransaction t;
      remove(t);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    void set_omap(
      CTransaction &t,
      const string &key,
      const bufferlist &val) {
      omap[key] = val;
      std::map<string, bufferlist> arg;
      arg[key] = val;
      t.omap_setkeys(
	cid,
	oid,
	arg);
    }

    void set_omaps(
      CTransaction &t,
      std::map<string, bufferlist> arg) {
      for (auto p : arg) {
	omap[p.first] = p.second;
      }
      t.omap_setkeys(
	cid,
	oid,
	arg);
    }

    void set_omap(
      SeaStoreShard &sharded_seastore,
      const string &key,
      const bufferlist &val) {
      CTransaction t;
      set_omap(t, key, val);
      sharded_seastore.do_transaction(
	coll,
	std::move(t)).get();
    }

    auto get_omaps(
      SeaStoreShard &sharded_seastore,
      std::string start,
      decltype(ObjectStore::omap_iter_seek_t::seek_type) bound =
	ObjectStore::omap_iter_seek_t::LOWER_BOUND) {
      ObjectStore::omap_iter_seek_t start_from{start, bound};
      std::map<std::string, bufferlist> kvs;
      std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
        [&kvs] (std::string_view key, std::string_view value)
      {
        ceph::bufferlist bl;
        bl.append(value);
	kvs[std::string(key)] = bl;
        return ObjectStore::omap_iter_ret_t::NEXT;
      };

      sharded_seastore.omap_iterate(
        coll,
        oid,
	start_from,
        callback).unsafe_get();
      return kvs;
    }

    void rm_omap(
      CTransaction &t,
      const string &key) {
      omap.erase(key);
      t.omap_rmkey(
        cid,
        oid,
        key);
    }

    void rm_omap(
      SeaStoreShard &sharded_seastore,
      const string &key) {
      CTransaction t;
      rm_omap(t, key);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    void rm_omaps(
      CTransaction &t,
      const std::set<std::string> &s) {
      for (auto p : s) {
        omap.erase(p);
      }
      t.omap_rmkeys(
        cid,
        oid,
        s);
    }

    void rm_omaps(
      SeaStoreShard &sharded_seastore,
      const std::set<std::string> &keys) {
      CTransaction t;
      rm_omaps(t, keys);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    void rm_omap_range(
      CTransaction &t,
      const std::string &first,
      const std::string &last) {
      auto s = omap.lower_bound(first);
      auto l = omap.upper_bound(last); 
      omap.erase(s, l);
      t.omap_rmkeyrange(
        cid,
        oid,
        first,
        last);
    }

    void rm_omap_range(
      SeaStoreShard &sharded_seastore,
      const std::string &first,
      const std::string &last) {
      CTransaction t;
      rm_omap_range(t, first, last);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    void clone_range(
      SeaStoreShard &sharded_seastore,
      const object_state_t &s_obj,
      extent_len_t srcoff,
      extent_len_t length,
      extent_len_t dstoff) {
      CTransaction t;
      clone_range(sharded_seastore, t, s_obj, srcoff, length, dstoff);
      sharded_seastore.do_transaction(coll, std::move(t)).get();
    }

    void clone_range(
      SeaStoreShard &sharded_seastore,
      CTransaction &t,
      const object_state_t &s_obj,
      extent_len_t srcoff,
      extent_len_t length,
      extent_len_t dstoff) {
      bufferlist to_check;
      if (s_obj.contents.length() >= srcoff) {
	to_check.substr_of(
	  s_obj.contents,
	  srcoff,
	  std::min((uint64_t)length,
		   (uint64_t)s_obj.contents.length() - srcoff));
      }
      auto ret = sharded_seastore.read(
	coll,
	s_obj.oid,
	srcoff,
	length).unsafe_get();
      EXPECT_EQ(ret.length(), to_check.length());
      EXPECT_EQ(ret, to_check);

      bufferlist new_contents;
      if (srcoff > 0 && contents.length()) {
	new_contents.substr_of(
	  contents,
	  0,
	  std::min<size_t>(srcoff, contents.length())
	);
      }
      new_contents.append_zero(srcoff - new_contents.length());
      new_contents.append(ret);

      auto tail_offset = srcoff + ret.length();
      if (contents.length() > tail_offset) {
	bufferlist tail;
	tail.substr_of(
	  contents,
	  tail_offset,
	  contents.length() - tail_offset);
	new_contents.append(tail);
      }
      contents.swap(new_contents);
      t.clone_range(cid, s_obj.oid, oid, srcoff, length, dstoff);
    }

    void write(
      SeaStoreShard &sharded_seastore,
      CTransaction &t,
      uint64_t offset,
      bufferlist bl)  {
      bufferlist new_contents;
      if (offset > 0 && contents.length()) {
	new_contents.substr_of(
	  contents,
	  0,
	  std::min<size_t>(offset, contents.length())
	);
      }
      new_contents.append_zero(offset - new_contents.length());
      new_contents.append(bl);

      auto tail_offset = offset + bl.length();
      if (contents.length() > tail_offset) {
	bufferlist tail;
	tail.substr_of(
	  contents,
	  tail_offset,
	  contents.length() - tail_offset);
	new_contents.append(tail);
      }
      contents.swap(new_contents);

      t.write(
	cid,
	oid,
	offset,
	bl.length(),
	bl);
    }

    void write(
      SeaStoreShard &sharded_seastore,
      uint64_t offset,
      bufferlist bl)  {
      CTransaction t;
      write(sharded_seastore, t, offset, bl);
      sharded_seastore.do_transaction(
	coll,
	std::move(t)).get();
    }

    object_state_t clone(
      SeaStoreShard &sharded_seastore,
      snapid_t snap) {
      ghobject_t coid = oid;
      coid.hobj.snap = snap;
      CTransaction t;
      t.clone(cid, oid, coid);
      sharded_seastore.do_transaction(
	coll,
	std::move(t)).get();
      clone_contents[snap].reserve(contents.length());
      auto it = contents.begin();
      it.copy_all(clone_contents[snap]);
      return get_clone(snap);
    }

    object_state_t get_clone(snapid_t snap) {
      auto coid = oid;
      coid.hobj.snap = snap;
      auto clone_obj = object_state_t{cid, coll, coid};
      clone_obj.contents.reserve(clone_contents[snap].length());
      auto it = clone_contents[snap].begin();
      it.copy_all(clone_obj.contents);
      return clone_obj;
    }

    void rename(
      SeaStoreShard &sharded_seastore,
      object_state_t &other) {
      CTransaction t;
      t.collection_move_rename(cid, oid, cid, other.oid);
      sharded_seastore.do_transaction(
	coll,
	std::move(t)).get();
      other.contents = contents;
      other.omap = omap;
      other.clone_contents = clone_contents;
    }

    void write(
      SeaStoreShard &sharded_seastore,
      uint64_t offset,
      size_t len,
      char fill)  {
      auto buffer = bufferptr(buffer::create(len));
      ::memset(buffer.c_str(), fill, len);
      bufferlist bl;
      bl.append(buffer);
      write(sharded_seastore, offset, bl);
    }

    void zero(
      SeaStoreShard &sharded_seastore,
      CTransaction &t,
      uint64_t offset,
      size_t len) {
      ceph::buffer::list bl;
      bl.append_zero(len);
      bufferlist new_contents;
      if (offset > 0 && contents.length()) {
        new_contents.substr_of(
          contents,
          0,
          std::min<size_t>(offset, contents.length())
        );
      }
      new_contents.append_zero(offset - new_contents.length());
      new_contents.append(bl);

      auto tail_offset = offset + bl.length();
      if (contents.length() > tail_offset) {
        bufferlist tail;
        tail.substr_of(
          contents,
          tail_offset,
          contents.length() - tail_offset);
        new_contents.append(tail);
      }
      contents.swap(new_contents);

      t.zero(
        cid,
        oid,
        offset,
        len);
    }

    void zero(
      SeaStoreShard &sharded_seastore,
      uint64_t offset,
      size_t len) {
      CTransaction t;
      zero(sharded_seastore, t, offset, len);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    void read(
      SeaStoreShard &sharded_seastore,
      uint64_t offset,
      uint64_t len) {
      bufferlist to_check;
      if (contents.length() >= offset) {
	to_check.substr_of(
	  contents,
	  offset,
	  std::min(len, (uint64_t)contents.length()));
      }
      auto ret = sharded_seastore.read(
	coll,
	oid,
	offset,
	len).unsafe_get();
      EXPECT_EQ(ret.length(), to_check.length());
      EXPECT_EQ(ret, to_check);
    }

    void check_size(SeaStoreShard &sharded_seastore) {
      auto st = sharded_seastore.stat(coll, oid).handle_error(
        SeaStoreShard::stat_ertr::assert_all("stat failed in check_size")
      ).get();
      EXPECT_EQ(contents.length(), st.st_size);
    }

    void set_attr(
      SeaStoreShard &sharded_seastore,
      std::string key,
      bufferlist& val) {
      CTransaction t;
      t.setattr(cid, oid, key, val);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    void rm_attr(
      SeaStoreShard &sharded_seastore,
      std::string key) {
      CTransaction t;
      t.rmattr(cid, oid, key);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    void rm_attrs(
      SeaStoreShard &sharded_seastore) {
      CTransaction t;
      t.rmattrs(cid, oid);
      sharded_seastore.do_transaction(
        coll,
        std::move(t)).get();
    }

    SeaStoreShard::attrs_t get_attrs(
      SeaStoreShard &sharded_seastore) {
      return sharded_seastore.get_attrs(coll, oid)
	.handle_error(
	  SeaStoreShard::get_attrs_ertr::assert_all("unexpected error"))
	.get();
    }

    ceph::bufferlist get_attr(
      SeaStoreShard& sharded_seastore,
      std::string_view name) {
      return sharded_seastore.get_attr(coll, oid, name)
	.handle_error(
	  SeaStoreShard::get_attr_errorator::assert_all("unexpected error"))
	.get();
    }

    void check_omap_key(
      SeaStoreShard &sharded_seastore,
      const string &key) {
      std::set<string> to_check;
      to_check.insert(key);
      auto result = sharded_seastore.omap_get_values(
	coll,
	oid,
	to_check).unsafe_get();
      if (result.empty()) {
	EXPECT_EQ(omap.find(key), omap.end());
      } else {
	auto iter = omap.find(key);
	EXPECT_NE(iter, omap.end());
	if (iter != omap.end()) {
	  EXPECT_EQ(result.size(), 1);
	  EXPECT_EQ(iter->second, result.begin()->second);
	}
      }
    }

    void check_omap(SeaStoreShard &sharded_seastore,
      std::map<string, bufferlist>::iterator &refiter,
      std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback)
    {
      ObjectStore::omap_iter_seek_t start_from = ObjectStore::omap_iter_seek_t::min_lower_bound();
      refiter = omap.begin();
      sharded_seastore.omap_iterate(
        coll,
        oid,
        start_from,
        callback).unsafe_get();

      if (refiter == omap.end()) {
        return;
      } else {
        for (; refiter != omap.end(); refiter++) {
          logger().debug(
            "check_omap: missing omap key {}",
            refiter->first);
          GTEST_FAIL() << "missing omap key " << refiter->first;
        }
      }
    }
  };

  // an overwrite of an EC object: keep the old data in a rollback object
  void ec_overwrite(
    const ghobject_t &head, gen_t gen,
    uint64_t off, uint64_t len, char fill) {
    const auto gen_oid = make_gen_oid(head, gen);
    CTransaction t;
    t.touch(coll_name, gen_oid);
    t.clone_range(coll_name, head, gen_oid, off, len, off);
    t.write(coll_name, head, off, len, to_bl(std::string(len, fill)));
    do_transaction(std::move(t));
  }

  // An omap that needs a tree with inner nodes. A leaf has 64 KiB and an inner
  // node has 8 KiB, so long keys make a deep tree from few leaves.
  struct omap_shape_t {
    size_t key_len;
    size_t val_len;
    int num_keys; // a multiple of 8
    uint64_t min_depth;

    // the keys sort by i
    std::string key(int i) const {
      auto ret = fmt::format("key{:06}", i);
      ret.resize(key_len, '.');
      return ret;
    }
    bufferlist val(int i, char first) const {
      return to_bl(std::string(val_len, static_cast<char>(first + i % 13)));
    }
  };

  static std::vector<omap_shape_t> get_omap_shapes() {
    return {
      {9, 1024, 200, 2},
      {1000, 4096, 120, 3},
    };
  }

  // the depth of the omap or xattr tree that was last created, split or merged
  uint64_t get_last_omap_depth() {
    auto &tm = seastore_shard().get_transaction_manager();
    return tm.get_cache()->get_omap_tree_depth();
  }

  // An object with data and an omap. The omap is written by one transaction,
  // or by many, so that there are changes of its nodes in the journal.
  object_state_t make_omap_object(
    int index, const omap_shape_t &shape, bool one_txn) {
    auto obj = object_state_t{coll_name, coll, make_oid(index)};
    const int step = one_txn ? shape.num_keys : 20;
    for (int i = 0; i < shape.num_keys; i += step) {
      CTransaction t;
      if (i == 0) {
        obj.write(*sharded_seastore, t, 0, to_bl(make_pattern(0x10000, 'a')));
      }
      std::map<string, bufferlist> kvs;
      for (int k = i; k < std::min(i + step, shape.num_keys); ++k) {
        // leave room for the keys that change_omap() adds
        kvs[shape.key(2 * k)] = shape.val(2 * k, 'a');
      }
      obj.set_omaps(t, kvs);
      do_transaction(std::move(t));
    }
    EXPECT_GE(get_last_omap_depth(), shape.min_depth);
    return obj;
  }

  enum class omap_change_t { SET, RMKEYS, RMKEYRANGE, CLEAR, ALL };
  static constexpr omap_change_t ALL_OMAP_CHANGES[] = {
    omap_change_t::SET, omap_change_t::RMKEYS, omap_change_t::RMKEYRANGE,
    omap_change_t::CLEAR, omap_change_t::ALL};

  void change_omap(
    object_state_t &obj,
    CTransaction &t,
    const omap_shape_t &shape,
    omap_change_t change,
    char first) {
    const int end = 2 * shape.num_keys;
    const bool all = change == omap_change_t::ALL;
    if (change == omap_change_t::CLEAR) {
      obj.omap.clear();
      t.omap_clear(coll_name, obj.oid);
    }
    if (all || change == omap_change_t::SET ||
        change == omap_change_t::CLEAR) {
      std::map<string, bufferlist> kvs;
      // some keys of each leaf, and new keys that split the leaves
      for (int i = 0; i < end; i += 14) {
        kvs[shape.key(i)] = shape.val(i, first);
      }
      for (int i = end / 4 + 1; i < end / 2; i += 2) {
        kvs[shape.key(i)] = shape.val(i, first);
      }
      obj.set_omaps(t, kvs);
    }
    if (all || change == omap_change_t::RMKEYS) {
      // most of the keys, so that nodes are merged
      std::set<std::string> keys;
      for (int i = 0; i < end / 2; ++i) {
        if (i % 10) {
          keys.insert(shape.key(i));
        }
      }
      obj.rm_omaps(t, keys);
    }
    if (all || change == omap_change_t::RMKEYRANGE) {
      // from a key that exists up to one that doesn't
      auto it = obj.omap.lower_bound(shape.key(end / 8 * 5));
      const auto last = shape.key(end / 8 * 7 + 1);
      if (it != obj.omap.end() && it->first < last) {
        const std::string from = it->first;
        obj.rm_omap_range(t, from, last);
      }
    }
  }

  void check_omap_object(object_state_t &obj) {
    SCOPED_TRACE(obj.oid.generation);
    EXPECT_EQ(obj.get_omaps(*sharded_seastore, std::string()), obj.omap);
    int i = 0;
    for (auto &[key, val] : obj.omap) {
      if (i++ % 16 == 0) {
        obj.check_omap_key(*sharded_seastore, key);
      }
    }
    obj.read(*sharded_seastore, 0, obj.contents.length());
    obj.check_size(*sharded_seastore);
  }

  object_state_t rename_object(
    CTransaction &t, const object_state_t &from, const ghobject_t &to) {
    auto ret = object_state_t{coll_name, coll, to};
    t.collection_move_rename(coll_name, from.oid, coll_name, to);
    ret.contents = from.contents;
    ret.omap = from.omap;
    return ret;
  }

  // Keep the start of an object in a rollback object and overwrite it, which
  // moves its omap and xattrs (copy-on-write).
  void overwrite_start(CTransaction &t, object_state_t &obj, gen_t gen) {
    const auto gen_oid = make_gen_oid(obj.oid, gen);
    t.touch(coll_name, gen_oid);
    t.clone_range(coll_name, obj.oid, gen_oid, 0, 0x1000, 0);
    obj.write(*sharded_seastore, t, 0, to_bl(std::string(0x1000, '#')));
  }

  // clone_range() onto a new or an existing object, for ranges that match,
  // surround, or partly overlap what was written there just before
  void test_clone_range_onto(
    int first_index,  // of the objects to use
    bool same_object, // the source is a rollback object of the destination
    bool create,      // the destination does not exist before
    bool write_first  // write to it in the same transaction
  ) {
    SCOPED_TRACE(
      std::string(same_object ? "same object" : "other object") +
      (create ? ", create" : "") + (write_first ? ", write first" : ""));
    constexpr uint64_t WRITE_OFF = 0x4000;
    constexpr uint64_t WRITE_LEN = 0x8000;
    const std::vector<std::pair<uint64_t, uint64_t>> ranges{
      {0x4000, 0x8000},  // the same range
      {0x2000, 0xc000},  // around it
      {0x6000, 0x2000},  // inside
      {0x2000, 0x6000},  // ends in it
      {0x8000, 0x8000},  // starts in it
      {0x4200, 0x2400},  // not aligned
      {0x3800, 0x8900},  // not aligned, around it
      {0x6000, 0x800},   // start of a block
      {0x6800, 0x800},   // end of a block
      {0x6400, 0x800},   // middle of a block
    };
    const auto src_data = make_pattern(0x20000, 'a');
    int index = first_index;
    for (auto &[off, len] : ranges) {
      SCOPED_TRACE(index);
      const auto oid = make_oid(index++);
      const auto src_oid = same_object ?
        make_gen_oid(oid, 1) : make_oid(index++);
      std::string expected;
      if (!create) {
        expected = make_pattern(0x20000, 'A');
        CTransaction t;
        t.write(coll_name, oid, 0, expected.size(), to_bl(expected));
        do_transaction(std::move(t));
      }
      {
        CTransaction t;
        t.write(coll_name, src_oid, 0, src_data.size(), to_bl(src_data));
        do_transaction(std::move(t));
      }
      CTransaction t;
      if (write_first) {
        const std::string data(WRITE_LEN, '#');
        t.write(coll_name, oid, WRITE_OFF, WRITE_LEN, to_bl(data));
        overwrite_data(expected, WRITE_OFF, data);
      }
      t.clone_range(coll_name, src_oid, oid, off, len, off);
      overwrite_data(expected, off, src_data.substr(off, len));
      do_transaction(std::move(t));
      check_contents(oid, expected);
      check_contents(src_oid, src_data);
    }
  }

  map<ghobject_t, object_state_t> test_objects;
  object_state_t &get_object(
    const ghobject_t &oid) {
    return test_objects.emplace(
      std::make_pair(
	oid,
	object_state_t{coll_name, coll, oid})).first->second;
  }

  void remove_object(
    object_state_t &sobj) {

    sobj.remove(*sharded_seastore);
    auto erased = test_objects.erase(sobj.oid);
    ceph_assert(erased == 1);
  }

  void validate_objects() const {
    std::vector<ghobject_t> oids;
    for (auto& [oid, obj] : test_objects) {
      oids.emplace_back(oid);
    }
    auto ret = sharded_seastore->list_objects(
        coll,
        ghobject_t(),
        ghobject_t::get_max(),
        std::numeric_limits<uint64_t>::max()).get();
    EXPECT_EQ(std::get<1>(ret), ghobject_t::get_max());
    EXPECT_EQ(std::get<0>(ret), oids);
  }

  // create temp objects
  struct bound_t {
    enum class type_t {
      MIN,
      MAX,
      TEMP,
      TEMP_END,
      NORMAL_BEGIN,
      NORMAL,
    } type = type_t::MIN;
    unsigned index = 0;

    static bound_t get_temp(unsigned index) {
      return bound_t{type_t::TEMP, index};
    }
    static bound_t get_normal(unsigned index) {
      return bound_t{type_t::NORMAL, index};
    }
    static bound_t get_min() { return bound_t{type_t::MIN}; }
    static bound_t get_max() { return bound_t{type_t::MAX}; }
    static bound_t get_temp_end() { return bound_t{type_t::TEMP_END}; }
    static bound_t get_normal_begin() {
      return bound_t{type_t::NORMAL_BEGIN};
    }

    ghobject_t get_oid(SeaStore &seastore, CollectionRef &coll) const {
      switch (type) {
      case type_t::MIN:
	return ghobject_t();
      case type_t::MAX:
	return ghobject_t::get_max();
      case type_t::TEMP:
	return make_temp_oid(index);
      case type_t::TEMP_END:
	return seastore.get_objs_range(coll->get_cid(), 0).temp_end;
      case type_t::NORMAL_BEGIN:
	return seastore.get_objs_range(coll->get_cid(), 0).obj_begin;
      case type_t::NORMAL:
	return make_oid(index);
      default:
	assert(0 == "impossible");
	return ghobject_t();
      }
    }
  };
  struct list_test_case_t {
    bound_t left;
    bound_t right;
    unsigned limit;
  };
  // list_test_cases_t :: [<limit, left_bound, right_bound>]
  using list_test_cases_t = std::list<std::tuple<unsigned, bound_t, bound_t>>;

  void test_list(
    unsigned temp_to_create,   /// create temp 0..temp_to_create-1
    unsigned normal_to_create, /// create normal 0..normal_to_create-1
    list_test_cases_t cases              /// cases to test
  ) {
    std::vector<ghobject_t> objs;

    // setup
    auto create = [this, &objs](ghobject_t hoid) {
      objs.emplace_back(std::move(hoid));
      auto &obj = get_object(objs.back());
      obj.touch(*sharded_seastore);
      obj.check_size(*sharded_seastore);
    };
    for (unsigned i = 0; i < temp_to_create; ++i) {
      create(make_temp_oid(i));
    }
    for (unsigned i = 0; i < normal_to_create; ++i) {
      create(make_oid(i));
    }

    // list and validate each case
    for (auto [limit, in_left_bound, in_right_bound] : cases) {
      auto left_bound = in_left_bound.get_oid(*seastore, coll);
      auto right_bound = in_right_bound.get_oid(*seastore, coll);

      // get results from seastore
      auto [listed, next] = sharded_seastore->list_objects(
	coll, left_bound, right_bound, limit).get();

      // compute correct answer
      auto correct_begin = std::find_if(
	objs.begin(), objs.end(),
	[&left_bound](const auto &in) {
	  return in >= left_bound;
	});
      unsigned count = 0;
      auto correct_end = correct_begin;
      for (; count < limit &&
	     correct_end != objs.end() &&
	     *correct_end < right_bound;
	   ++correct_end, ++count);

      // validate return -- [correct_begin, correct_end) should match listed
      decltype(objs) correct_listed(correct_begin, correct_end);
      EXPECT_EQ(listed, correct_listed);

      if (count < limit) {
	if (correct_end == objs.end()) {
	  // if listed extends to end of range, next should be >= right_bound
	  EXPECT_GE(next, right_bound);
	} else {
	  // next <= *correct_end since *correct_end is the next object to list
	  EXPECT_LE(listed.back(), *correct_end);
	  // next > *(correct_end - 1) since we already listed it
	  EXPECT_GT(next, *(correct_end - 1));
	}
      } else {
	// we listed exactly limit objects
	EXPECT_EQ(limit, listed.size());

	EXPECT_GE(next, left_bound);
	if (limit == 0) {
	  if (correct_end != objs.end()) {
	    // next <= *correct_end since *correct_end is the next object to list
	    EXPECT_LE(next, *correct_end);
	  }
	} else {
	  // next > *(correct_end - 1) since we already listed it
	  EXPECT_GT(next, *(correct_end - 1));
	}
      }
    }

    // teardown
    for (auto &&hoid : objs) { get_object(hoid).remove(*sharded_seastore); }
  }
};

template <typename T, typename V>
auto contains(const T &t, const V &v) {
  return std::find(
    t.begin(),
    t.end(),
    v) != t.end();
}

TEST_P(seastore_test_t, collection_create_list_remove)
{
  run_async([this] {
    coll_t test_coll{spg_t{pg_t{1, 0}}};
    {
      sharded_seastore->create_new_collection(test_coll).get();
      {
	CTransaction t;
	t.create_collection(test_coll, 4);
	do_transaction(std::move(t));
      }
      auto colls_cores = seastore->list_collections().get();
      std::vector<coll_t> colls;
      colls.resize(colls_cores.size());
      std::transform(
        colls_cores.begin(), colls_cores.end(), colls.begin(),
        [](auto p) { return p.first; });
      EXPECT_EQ(colls.size(), 2);
      EXPECT_TRUE(contains(colls, coll_name));
      EXPECT_TRUE(contains(colls,  test_coll));
    }

    {
      {
	CTransaction t;
	t.remove_collection(test_coll);
	do_transaction(std::move(t));
      }
      auto colls_cores = seastore->list_collections().get();
      std::vector<coll_t> colls;
      colls.resize(colls_cores.size());
      std::transform(
        colls_cores.begin(), colls_cores.end(), colls.begin(),
        [](auto p) { return p.first; });
      EXPECT_EQ(colls.size(), 1);
      EXPECT_TRUE(contains(colls, coll_name));
    }
  });
}

TEST_P(seastore_test_t, collection_split)
{
  run_async([this] {
    coll_t test_coll{spg_t{pg_t{1, 0}}};
    {
      sharded_seastore->create_new_collection(test_coll).get();
      {
	CTransaction t;
	t.create_collection(test_coll, 4);
	do_transaction(std::move(t));
      }
      {
	coll_t test_coll2{spg_t{pg_t{17, 0}}};
	sharded_seastore->create_new_collection(test_coll2).get();
	CTransaction t;
	t.create_collection(test_coll2, 5);
	t.split_collection(test_coll, 5, 5, test_coll2);
	do_transaction(std::move(t));
      }
    }
  });
}

TEST_P(seastore_test_t, collection_split_with_clone)
{
  run_async([this] {
    coll_t test_coll{spg_t{pg_t{1, 0}}};
    coll_t test_coll2{spg_t{pg_t{17, 0}}};
    auto src_coll = sharded_seastore->create_new_collection(test_coll).get();
    {
      CTransaction t;
      t.create_collection(test_coll, 0);
      do_transaction(std::move(t));
    }
    auto dst_coll = sharded_seastore->create_new_collection(test_coll2).get();
    {
      CTransaction t;
      t.create_collection(test_coll2, 0);
      do_transaction(std::move(t));
    }

    auto src_obj = object_state_t{test_coll, src_coll, make_oid(0)};
    src_obj.write(*sharded_seastore, 0, 4096, 'a');
    // No write after clone data mapping is still shared
    // need_cow() set, no write since sthe clone was taken.
    src_obj.clone(*sharded_seastore, 10);

    {
      CTransaction t;
      t.split_collection(test_coll, 0, 0, test_coll2);
      do_transaction(std::move(t));
    }

    auto dst_obj = object_state_t{test_coll2, dst_coll, src_obj.oid};
    dst_obj.contents = src_obj.contents;
    dst_obj.omap = src_obj.omap;
    dst_obj.clone_contents = src_obj.clone_contents;
    dst_obj.read(*sharded_seastore, 0, 4096);

    auto dst_clone10 = dst_obj.get_clone(10);
    dst_clone10.read(*sharded_seastore, 0, 4096);
  });
}

TEST_P(seastore_test_t, collection_split_with_omap)
{
  run_async([this] {
    coll_t test_coll{spg_t{pg_t{1, 0}}};
    coll_t test_coll2{spg_t{pg_t{17, 0}}};
    auto src_coll = sharded_seastore->create_new_collection(test_coll).get();
    {
      CTransaction t;
      t.create_collection(test_coll, 0);
      do_transaction(std::move(t));
    }
    auto dst_coll = sharded_seastore->create_new_collection(test_coll2).get();
    {
      CTransaction t;
      t.create_collection(test_coll2, 0);
      do_transaction(std::move(t));
    }

    auto src_obj = object_state_t{test_coll, src_coll, make_oid(0)};
    // No write: collection_split_with_clone covers an object with data.
    src_obj.touch(*sharded_seastore);
    for (int i = 0; i < 10; i++) {
      bufferlist bl;
      std::string val = "value" + std::to_string(i);
      bl.append(val);
      src_obj.set_omap(*sharded_seastore, "key" + std::to_string(i), bl);
    }

    {
      CTransaction t;
      // bits=0 matches every object regardless of hash, so this object
      // is guaranteed to move.
      t.split_collection(test_coll, 0, 0, test_coll2);
      do_transaction(std::move(t));
    }

    auto dst_obj = object_state_t{test_coll2, dst_coll, src_obj.oid};
    dst_obj.omap = src_obj.omap;
    auto kvs = dst_obj.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), src_obj.omap.size());
    for (auto &[k, v] : src_obj.omap) {
      auto it = kvs.find(k);
      ASSERT_NE(it, kvs.end()) << "missing omap key " << k;
      EXPECT_EQ(it->second, v) << "wrong value for omap key " << k;
    }
  });
}

// The new PG has the objects at the same addresses, so that a split does not
// change the mapping of each extent.
TEST_P(seastore_test_t, collection_split_keeps_addresses)
{
  run_async([this] {
    coll_t test_coll{spg_t{pg_t{1, 0}}};
    coll_t test_coll2{spg_t{pg_t{17, 0}}};
    auto src_coll = sharded_seastore->create_new_collection(test_coll).get();
    auto dst_coll = sharded_seastore->create_new_collection(test_coll2).get();
    {
      CTransaction t;
      t.create_collection(test_coll, 0);
      t.create_collection(test_coll2, 0);
      do_transaction(std::move(t));
    }

    const auto empty = get_lba_counts();
    auto src_obj = object_state_t{test_coll, src_coll, make_oid(0)};
    src_obj.write(*sharded_seastore, 0, 0x10000, 'a');
    src_obj.write(*sharded_seastore, 0x4000, 0x1000, 'b');
    // one that fits into the onode, and one that does not
    auto oi = to_bl(std::string(200, 'o'));
    auto ss = to_bl(std::string(1000, 's'));
    src_obj.set_attr(*sharded_seastore, OI_ATTR, oi);
    src_obj.set_attr(*sharded_seastore, SS_ATTR, ss);
    {
      CTransaction t;
      std::map<string, bufferlist> kvs;
      for (int i = 0; i < 200; ++i) {
        kvs[fmt::format("key{:03}", i)] = to_bl(std::string(1024, 'v'));
      }
      src_obj.set_omaps(t, kvs);
      do_transaction(std::move(t));
    }
    // the clone and the object share their data
    src_obj.clone(*sharded_seastore, 10);

    const auto before = get_lba_counts();
    ASSERT_GT(before.total(), empty.total());
    {
      CTransaction t;
      t.split_collection(test_coll, 0, 0, test_coll2);
      do_transaction(std::move(t));
    }
    EXPECT_TRUE(get_lba_counts().addresses == before.addresses);
    EXPECT_FALSE(sharded_seastore->exists(
      src_coll, src_obj.oid).unsafe_get());

    auto dst_obj = object_state_t{test_coll2, dst_coll, src_obj.oid};
    dst_obj.contents = src_obj.contents;
    dst_obj.omap = src_obj.omap;
    dst_obj.clone_contents = src_obj.clone_contents;
    auto check = [&] {
      dst_obj.check_size(*sharded_seastore);
      dst_obj.read(*sharded_seastore, 0, 0x10000);
      EXPECT_EQ(dst_obj.get_attr(*sharded_seastore, OI_ATTR), oi);
      EXPECT_EQ(dst_obj.get_attr(*sharded_seastore, SS_ATTR), ss);
      EXPECT_EQ(
        dst_obj.get_omaps(*sharded_seastore, std::string()), dst_obj.omap);
    };
    check();
    // the write has to leave the data of the clone alone
    dst_obj.write(*sharded_seastore, 0, 0x2000, 'c');
    dst_obj.set_omap(*sharded_seastore, "key_new", to_bl("new"));
    check();
    dst_obj.get_clone(10).read(*sharded_seastore, 0, 0x10000);

    // free all of it
    dst_obj.get_clone(10).remove(*sharded_seastore);
    dst_obj.remove(*sharded_seastore);
    EXPECT_EQ(get_lba_counts().total(), empty.total());
  });
}

// One transaction splits a PG into three more, which do not all have the same
// number of bits, and merges them again.
TEST_P(seastore_test_t, collection_split_into_several)
{
  run_async([this] {
    constexpr int64_t POOL = 7;
    std::set<ghobject_t> oids;
    for (int i = 0; i < 300; ++i) {
      const auto oid = make_hashed_oid(POOL, i);
      oids.insert(oid);
      if (i % 10 == 0) {
        auto clone = oid;
        clone.hobj.snap = 4;
        oids.insert(clone);
        oids.insert(make_gen_oid(oid, 5));
        auto temp = oid;
        temp.hobj.pool = hobject_t::get_temp_pool(POOL);
        oids.insert(temp);
      }
    }
    const auto parent = create_collection(make_coll(POOL, 0), 0);
    touch_all(parent->get_cid(), oids);
    ASSERT_EQ(list_all(parent), oids);

    // {number of bits, ps} for a pg_num of 5
    const std::vector<std::pair<int, unsigned>> pgs{
      {3, 0}, {2, 1}, {2, 2}, {2, 3}, {3, 4}};
    std::vector<CollectionRef> colls{parent};
    {
      CTransaction t;
      for (auto [bits, ps] : std::span(pgs).subspan(1)) {
        const auto cid = make_coll(POOL, ps);
        colls.push_back(sharded_seastore->create_new_collection(cid).get());
        t.create_collection(cid, bits);
        t.split_collection(parent->get_cid(), bits, ps, cid);
      }
      do_transaction(std::move(t));
    }
    for (size_t i = 0; i < pgs.size(); ++i) {
      const auto [bits, ps] = pgs[i];
      const auto expected = select_objects(oids, bits, ps);
      EXPECT_FALSE(expected.empty());
      EXPECT_EQ(list_all(colls[i]), expected);
      if (i > 0) {
        for (const auto &oid : expected) {
          EXPECT_FALSE(object_exists_in(parent, oid));
        }
      }
    }

    {
      CTransaction t;
      for (size_t i = 1; i < colls.size(); ++i) {
        t.merge_collection(colls[i]->get_cid(), parent->get_cid(), 0);
      }
      do_transaction(std::move(t));
    }
    EXPECT_EQ(list_all(parent), oids);
  });
}

// The objects of a large PG do not fit in one transaction. If the store stops
// between two of them, the split or merge can be done again.
TEST_P(seastore_test_t, collection_split_and_merge_in_steps)
{
  run_async([this] {
    constexpr int64_t POOL = 7;
    constexpr size_t STEP = SeaStore::Shard::MAX_ONODES_TO_MOVE;
    const auto parent_cid = make_coll(POOL, 0);
    const auto child_cid = make_coll(POOL, 1);
    const auto parent_meta = spg_t{pg_t{0, POOL}}.make_pgmeta_oid();
    const auto child_meta = spg_t{pg_t{1, POOL}}.make_pgmeta_oid();

    create_collection(parent_cid, 0);
    std::set<ghobject_t> oids;
    for (size_t i = 0; i < 5 * STEP; ++i) {
      oids.insert(make_hashed_oid(POOL, i));
    }
    touch_all(parent_cid, oids);
    // the objects that are looked at in detail
    std::vector<ghobject_t> with_data;
    for (size_t i = 0; const auto &oid : oids) {
      if (i++ % 64 == 0) {
        do_transaction(make_write_txn(parent_cid, oid, 0x1000, 'd'));
        with_data.push_back(oid);
      }
    }
    auto in_parent = select_objects(oids, 1, 0);
    auto in_child = select_objects(oids, 1, 1);
    ASSERT_GT(in_child.size(), 2 * STEP);
    in_parent.insert(parent_meta);
    in_child.insert(child_meta);
    oids.insert(parent_meta);
    touch_all(parent_cid, {parent_meta});

    CollectionRef parent;
    CollectionRef child;
    auto reopen = [&] {
      parent.reset();
      child.reset();
      restart();
      coll = sharded_seastore->open_collection(coll_name).get();
      parent = sharded_seastore->open_collection(parent_cid).get();
      ASSERT_TRUE(parent);
      child = sharded_seastore->open_collection(child_cid).get();
      ASSERT_TRUE(child);
    };
    auto check_data = [&](bool merged) {
      const auto expected = to_bl(std::string(0x1000, 'd'));
      for (const auto &oid : with_data) {
        const auto &c = !merged && in_child.contains(oid) ? child : parent;
        EXPECT_EQ(
          sharded_seastore->read(c, oid, 0, 0x1000).unsafe_get(), expected);
      }
    };

    auto make_split = [&] {
      CTransaction t;
      t.create_collection(child_cid, 1);
      t.split_collection(parent_cid, 1, 1, child_cid);
      t.touch(child_cid, child_meta);
      return t;
    };
    {
      auto t = make_split();
      seastore_shard().move_onodes_ahead(t, 1).get();
    }
    reopen();
    EXPECT_EQ(list_all(child).size(), STEP);
    EXPECT_FALSE(object_exists_in(child, child_meta));
    EXPECT_TRUE(object_exists_in(parent, parent_meta));
    do_transaction(make_split());
    EXPECT_EQ(list_all(parent), in_parent);
    EXPECT_EQ(list_all(child), in_child);
    check_data(false);
    reopen();
    EXPECT_EQ(list_all(parent), in_parent);
    EXPECT_EQ(list_all(child), in_child);
    check_data(false);

    auto make_merge = [&] {
      CTransaction t;
      t.remove(child_cid, child_meta);
      t.merge_collection(child_cid, parent_cid, 0);
      return t;
    };
    {
      auto t = make_merge();
      seastore_shard().move_onodes_ahead(t, 1).get();
    }
    reopen();
    // the PG that the other one is merged into still has its own hash range
    EXPECT_EQ(list_all(parent), in_parent);
    EXPECT_EQ(list_all(child).size(), in_child.size() - STEP);
    EXPECT_TRUE(object_exists_in(child, child_meta));
    do_transaction(make_merge());
    EXPECT_EQ(list_all(parent), oids);
    check_data(true);
  });
}

// The PG is so large that a record with all of its objects does not fit in a
// segment. The split and the merge have to find that out on their own.
TEST_P(seastore_test_t, collection_split_and_merge_larger_than_a_segment)
{
  if (std::string_view(std::get<0>(GetParam())) != "segmented") {
    GTEST_SKIP() << "only a segment limits the size of a record";
  }
  run_async([this] {
    constexpr int64_t POOL = 7;
    // Each of them adds at least its name and its onode to the record, that is
    // about 1.5 KiB, and a segment has 16 MiB here.
    constexpr int NUM_OBJECTS = 16000;
    constexpr size_t NAME_LEN = 1024;
    const auto parent_cid = make_coll(POOL, 0);
    const auto child_cid = make_coll(POOL, 1);

    const auto parent = create_collection(parent_cid, 0);
    std::set<ghobject_t> oids;
    for (int i = 0; i < NUM_OBJECTS; ++i) {
      auto oid = make_hashed_oid(POOL, i);
      oid.hobj.oid.name.resize(NAME_LEN, 'x');
      // all of them move
      oid.hobj.set_hash(oid.hobj.get_hash() | 1);
      oids.insert(oid);
    }
    ASSERT_EQ(oids.size(), size_t(NUM_OBJECTS));
    ASSERT_EQ(select_objects(oids, 1, 1), oids);
    touch_all(parent_cid, oids);

    const auto child =
      sharded_seastore->create_new_collection(child_cid).get();
    {
      CTransaction t;
      t.create_collection(child_cid, 1);
      t.split_collection(parent_cid, 1, 1, child_cid);
      do_transaction(std::move(t));
    }
    EXPECT_TRUE(list_all(parent).empty());
    EXPECT_TRUE(list_all(child) == oids);

    {
      CTransaction t;
      t.merge_collection(child_cid, parent_cid, 0);
      do_transaction(std::move(t));
    }
    EXPECT_TRUE(list_all(parent) == oids);
  });
}

TEST_P(seastore_test_t, collection_merge)
{
  run_async([this] {
    coll_t src_coll{spg_t{pg_t{17, 0}}};
    coll_t dest_coll{spg_t{pg_t{1, 0}}};

    sharded_seastore->create_new_collection(dest_coll).get();
    {
      CTransaction t;
      t.create_collection(dest_coll, 5);
      do_transaction(std::move(t));
    }
    sharded_seastore->create_new_collection(src_coll).get();
    {
      CTransaction t;
      t.create_collection(src_coll, 5);
      do_transaction(std::move(t));
    }

    {
      CTransaction t;
      t.merge_collection(src_coll, dest_coll, 4);
      do_transaction(std::move(t));
    }

    auto raw = seastore->list_collections().get();
    std::vector<coll_t> colls;
    colls.reserve(raw.size());
    std::ranges::transform(raw, std::back_inserter(colls),
                           [](const auto& p) { return p.first; });
    EXPECT_EQ(colls.size(), 2u);
    EXPECT_TRUE(contains(colls, coll_name));
    EXPECT_TRUE(contains(colls, dest_coll));
    EXPECT_FALSE(contains(colls, src_coll));
  });
}

TEST_P(seastore_test_t, collection_merge_with_clone)
{
  run_async([this] {
    coll_t src_coll_id{spg_t{pg_t{17, 0}}};
    coll_t dest_coll_id{spg_t{pg_t{1, 0}}};

    auto dest_coll = sharded_seastore->create_new_collection(dest_coll_id).get();
    {
      CTransaction t;
      t.create_collection(dest_coll_id, 0);
      do_transaction(std::move(t));
    }
    auto src_coll = sharded_seastore->create_new_collection(src_coll_id).get();
    {
      CTransaction t;
      t.create_collection(src_coll_id, 0);
      do_transaction(std::move(t));
    }

    auto src_obj = object_state_t{src_coll_id, src_coll, make_oid(0)};
    src_obj.write(*sharded_seastore, 0, 4096, 'a');
    // No write after clone data mapping is still shared
    // need_cow() set, no write since sthe clone was taken.
    src_obj.clone(*sharded_seastore, 10);

    {
      CTransaction t;
      t.merge_collection(src_coll_id, dest_coll_id, 0);
      do_transaction(std::move(t));
    }

    auto dst_obj = object_state_t{dest_coll_id, dest_coll, src_obj.oid};
    dst_obj.contents = src_obj.contents;
    dst_obj.omap = src_obj.omap;
    dst_obj.clone_contents = src_obj.clone_contents;
    dst_obj.read(*sharded_seastore, 0, 4096);

    auto dst_clone10 = dst_obj.get_clone(10);
    dst_clone10.read(*sharded_seastore, 0, 4096);

    auto raw = seastore->list_collections().get();
    std::vector<coll_t> colls;
    colls.reserve(raw.size());
    std::ranges::transform(raw, std::back_inserter(colls),
                           [](const auto& p) { return p.first; });
    EXPECT_EQ(colls.size(), 2u);
    EXPECT_TRUE(contains(colls, coll_name));
    EXPECT_TRUE(contains(colls, dest_coll_id));
    EXPECT_FALSE(contains(colls, src_coll_id));
  });
}

TEST_P(seastore_test_t, meta) {
  run_async([this] {
    set_meta("key1", "value1");
    set_meta("key2", "value2");

    const auto [ret1, value1] = get_meta("key1");
    const auto [ret2, value2] = get_meta("key2");
    EXPECT_EQ(ret1, 0);
    EXPECT_EQ(ret2, 0);
    EXPECT_EQ(value1, "value1");
    EXPECT_EQ(value2, "value2");
  });
}

TEST_P(seastore_test_t, touch_stat_list_remove)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.touch(*sharded_seastore);
    test_obj.check_size(*sharded_seastore);
    validate_objects();

    remove_object(test_obj);
    validate_objects();
  });
}

TEST_P(seastore_test_t, stat_nonexistent)
{
  run_async([this] {
    auto st = sharded_seastore->stat(coll, make_oid(99)).handle_error(
      crimson::ct_error::enoent::handle([] {
        struct stat empty = {};
        return seastar::make_ready_future<struct stat>(empty);
      }),
      crimson::ct_error::assert_all("stat failed in stat_nonexistent")
    ).get();
    EXPECT_EQ(st.st_size, 0);
  });
}

using bound_t = seastore_test_t::bound_t;
constexpr unsigned MAX_LIMIT = std::numeric_limits<unsigned>::max();
static const seastore_test_t::list_test_cases_t temp_list_cases{
  // list all temp, maybe overlap to normal on right
  {MAX_LIMIT, bound_t::get_min()     , bound_t::get_max()     },
  {        5, bound_t::get_min()     , bound_t::get_temp_end()},
  {        6, bound_t::get_min()     , bound_t::get_temp_end()},
  {        6, bound_t::get_min()     , bound_t::get_max()     },

  // list temp starting at min up to but not past boundary
  {        3, bound_t::get_min()     , bound_t::get_temp(3)   },
  {        3, bound_t::get_min()     , bound_t::get_temp(4)   },
  {        3, bound_t::get_min()     , bound_t::get_temp(2)   },

  // list temp starting > min up to or past boundary
  {        3, bound_t::get_temp(2)   , bound_t::get_temp_end()},
  {        3, bound_t::get_temp(2)   , bound_t::get_max()     },
  {        3, bound_t::get_temp(3)   , bound_t::get_max()     },
  {        3, bound_t::get_temp(1)   , bound_t::get_max()     },

  // 0 limit
  {        0, bound_t::get_min()     , bound_t::get_max()     },
  {        0, bound_t::get_temp(1)   , bound_t::get_max()     },
  {        0, bound_t::get_temp_end(), bound_t::get_max()     },
};

TEST_P(seastore_test_t, list_objects_temp_only)
{
  run_async([this] { test_list(5, 0, temp_list_cases); });
}

TEST_P(seastore_test_t, list_objects_temp_overlap)
{
  run_async([this] { test_list(5, 5, temp_list_cases); });
}

static const seastore_test_t::list_test_cases_t normal_list_cases{
  // list all normal, maybe overlap to temp on left
  {MAX_LIMIT, bound_t::get_min()         , bound_t::get_max()    },
  {        5, bound_t::get_normal_begin(), bound_t::get_max()    },
  {        6, bound_t::get_normal_begin(), bound_t::get_max()    },
  {        6, bound_t::get_temp(4)       , bound_t::get_max()    },

  // list normal starting <= normal_begin < end
  {        3, bound_t::get_normal_begin(), bound_t::get_normal(3)},
  {        3, bound_t::get_normal_begin(), bound_t::get_normal(4)},
  {        3, bound_t::get_normal_begin(), bound_t::get_normal(2)},
  {        3, bound_t::get_temp(5)       , bound_t::get_normal(2)},
  {        3, bound_t::get_temp(4)       , bound_t::get_normal(2)},

  // list normal starting > min up to end
  {        3, bound_t::get_normal(2)     , bound_t::get_max()    },
  {        3, bound_t::get_normal(2)     , bound_t::get_max()    },
  {        3, bound_t::get_normal(3)     , bound_t::get_max()    },
  {        3, bound_t::get_normal(1)     , bound_t::get_max()    },

  // 0 limit
  {        0, bound_t::get_min()         , bound_t::get_max()    },
  {        0, bound_t::get_normal(1)     , bound_t::get_max()    },
  {        0, bound_t::get_normal_begin(), bound_t::get_max()    },
};

TEST_P(seastore_test_t, list_objects_normal_only)
{
  run_async([this] { test_list(5, 0, normal_list_cases); });
}

TEST_P(seastore_test_t, list_objects_normal_overlap)
{
  run_async([this] { test_list(5, 5, normal_list_cases); });
}

bufferlist make_bufferlist(size_t len) {
  bufferptr ptr(len);
  bufferlist bl;
  bl.append(ptr);
  return bl;
}

TEST_P(seastore_test_t, omap_test_simple)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.touch(*sharded_seastore);
    test_obj.set_omap(
      *sharded_seastore,
      "asdf",
      make_bufferlist(128));
    test_obj.check_omap_key(
      *sharded_seastore,
      "asdf");
  });
}

// The end of a range of omap keys is the first key behind it. So there is no
// key in a range that ends with an empty string or before it begins.
TEST_P(seastore_test_t, omap_rm_empty_range)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.touch(*sharded_seastore);
    for (auto key : {"a", "b", "c"}) {
      test_obj.set_omap(*sharded_seastore, key, make_bufferlist(128));
    }
    for (const auto &[first, last] :
	 std::vector<std::pair<std::string, std::string>>{
	   {"", ""}, {"b", ""}, {"c", "a"}, {"b", "b"}}) {
      CTransaction t;
      t.omap_rmkeyrange(test_obj.cid, test_obj.oid, first, last);
      sharded_seastore->do_transaction(test_obj.coll, std::move(t)).get();
      EXPECT_EQ(
	test_obj.get_omaps(*sharded_seastore, std::string()), test_obj.omap
      ) << "range " << first << " ~ " << last;
    }
    {
      CTransaction t;
      t.omap_rmkeyrange(test_obj.cid, test_obj.oid, "", "b");
      sharded_seastore->do_transaction(test_obj.coll, std::move(t)).get();
      test_obj.omap.erase("a");
      EXPECT_EQ(
	test_obj.get_omaps(*sharded_seastore, std::string()), test_obj.omap);
    }
    remove_object(test_obj);
  });
}

// After a clone, the next write to the head moves its omap tree to new
// laddrs (TransactionManager::move_region). Only a root loaded by laddr is
// in the laddr index, so the moved root is not in it until it is loaded
// again. Mutating and removing the moved tree must keep the index correct;
// debug builds check each index hit against an LBA walk.
TEST_P(seastore_test_t, omap_root_moved_by_copy_on_write)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    auto check = [this](object_state_t &obj) {
      auto kvs = obj.get_omaps(*sharded_seastore, std::string());
      EXPECT_EQ(kvs, obj.omap);
    };
    test_obj.write(*sharded_seastore, 0, 4096, 'a');
    for (int i = 0; i < 10; i++) {
      test_obj.set_omap(
        *sharded_seastore, "key" + std::to_string(i), make_bufferlist(128));
    }
    check(test_obj);

    auto clone10 = test_obj.clone(*sharded_seastore, 10);
    clone10.omap = test_obj.omap;
    // loads the head's root by laddr, so it is in the laddr index
    check(test_obj);

    // copy on write: moves the head's omap tree
    test_obj.write(*sharded_seastore, 0, 4096, 'b');
    check(test_obj);
    check(clone10);

    // mutate, then retire, the moved root
    test_obj.set_omap(*sharded_seastore, "key_new", make_bufferlist(128));
    check(test_obj);
    test_obj.rm_omap(*sharded_seastore, "key0");
    check(test_obj);
    check(clone10);

    clone10.remove(*sharded_seastore);
    check(test_obj);
    remove_object(test_obj);
  });
}

// move_region() relocates a clean omap root to a new laddr as an existing
// (remapped) extent, and a mutated (dirty) root by a copy. Here a clean root
// is relocated and mutated in the same transaction, so it commits as an
// existing extent. It must be in the laddr index, because a later rename
// moves the tree again and retires the root without a read (debug builds
// assert that a retired root is in the index).
TEST_P(seastore_test_t, omap_root_relocated_and_mutated)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    auto check = [this](object_state_t &obj) {
      auto kvs = obj.get_omaps(*sharded_seastore, std::string());
      EXPECT_EQ(kvs, obj.omap);
    };
    test_obj.write(*sharded_seastore, 0, 4096, 'a');
    {
      // one transaction makes the root, so it is not mutated after commit
      CTransaction t;
      std::map<string, bufferlist> kvs;
      for (int i = 0; i < 10; i++) {
        kvs["key" + std::to_string(i)] = make_bufferlist(128);
      }
      test_obj.set_omaps(t, kvs);
      do_transaction(std::move(t));
    }
    auto clone10 = test_obj.clone(*sharded_seastore, 10);
    clone10.omap = test_obj.omap;

    // after a restart the root is read again from the device, so it is clean
    restart();
    coll = sharded_seastore->open_collection(coll_name).get();
    ASSERT_TRUE(coll);
    check(test_obj);
    check(clone10);

    {
      // the clone shares the head's data, so its next write does a copy on
      // write: it relocates the clone's clean root, then the same
      // transaction mutates it
      CTransaction t;
      clone10.write(*sharded_seastore, t, 0, make_bufferlist(4096));
      clone10.set_omap(t, "key_new", make_bufferlist(128));
      do_transaction(std::move(t));
    }

    // rename moves the clone's omap tree again: it copies the dirty root
    // and retires it, with no read before that would link it into the index
    auto oid30 = clone10.oid;
    oid30.hobj.snap = 30;
    auto clone30 = object_state_t{clone10.cid, clone10.coll, oid30};
    clone10.rename(*sharded_seastore, clone30);
    check(test_obj);
    check(clone30);
    clone30.remove(*sharded_seastore);
    check(test_obj);
    remove_object(test_obj);
  });
}

TEST_P(seastore_test_t, rename)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.write(*sharded_seastore, 0, 4096, 'a');
    test_obj.set_omap(
      *sharded_seastore,
      "asdf",
      make_bufferlist(128));
    auto test_other = object_state_t{
      test_obj.cid, 
      test_obj.coll,
      ghobject_t(hobject_t(sobject_t(std::string("object_1"), CEPH_NOSNAP)))};

    std::map<string, bufferlist>::iterator refiter;
    std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
      [&test_other, &refiter](std::string_view key, std::string_view val)
    {
      return test_other.check_iterate(key, val, refiter);
    };
    test_obj.rename(*sharded_seastore, test_other);
    test_other.read(*sharded_seastore, 0, 4096);
    test_other.check_omap(*sharded_seastore, refiter, callback);
  });
}

TEST_P(seastore_test_t, rename_after_clone)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.write(*sharded_seastore, 0, 4096, 'a');
    test_obj.clone(*sharded_seastore, 10);

    auto test_other = object_state_t{
      test_obj.cid,
      test_obj.coll,
      ghobject_t(hobject_t(sobject_t(std::string("object_1"), CEPH_NOSNAP)))};
    test_obj.rename(*sharded_seastore, test_other);
    test_other.read(*sharded_seastore, 0, 4096);

    auto clone_obj10 = test_obj.get_clone(10);
    clone_obj10.read(*sharded_seastore, 0, 4096);
  });
}

TEST_P(seastore_test_t, clone_aligned_extents)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.write(*sharded_seastore, 0, 4096, 'a');

    test_obj.clone(*sharded_seastore, 10);
    test_obj.read(*sharded_seastore, 0, 4096);
    test_obj.write(*sharded_seastore, 0, 4096, 'b');
    test_obj.write(*sharded_seastore, 4096, 4096, 'c');
    test_obj.read(*sharded_seastore, 0, 8192);
    auto clone_obj10 = test_obj.get_clone(10);
    clone_obj10.read(*sharded_seastore, 0, 8192);

    test_obj.clone(*sharded_seastore, 20);
    test_obj.read(*sharded_seastore, 0, 4096);
    test_obj.write(*sharded_seastore, 0, 4096, 'd');
    test_obj.write(*sharded_seastore, 4096, 4096, 'e');
    test_obj.write(*sharded_seastore, 8192, 4096, 'f');
    test_obj.read(*sharded_seastore, 0, 12288);
    auto clone_obj20 = test_obj.get_clone(20);
    clone_obj10.read(*sharded_seastore, 0, 12288);
    clone_obj20.read(*sharded_seastore, 0, 12288);
  });
}

TEST_P(seastore_test_t, clone_remove)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.write(*sharded_seastore, 0, 64 << 10, 'a');

    auto clone_obj10 = test_obj.clone(*sharded_seastore, 10);
    test_obj.write(*sharded_seastore, 4 << 10, 4 << 10, 'b');
    test_obj.write(*sharded_seastore, 8 << 10, 4 << 10, 'c');

    auto clone_obj20 = test_obj.clone(*sharded_seastore, 20);
    test_obj.write(*sharded_seastore, 4 << 10, 4 << 10, 'b');
    test_obj.write(*sharded_seastore, 8 << 10, 4 << 10, 'c');

    clone_obj20.remove(*sharded_seastore);
    clone_obj10.remove(*sharded_seastore);
  });
}

// SeaStore copies the omap in steps, as one listing has at most 128 keys.
TEST_P(seastore_test_t, clone_omap)
{
  run_async([this] {
    unsigned id = 0;
    for (int num_keys : {1, 128, 129, 300}) {
      auto &test_obj = get_object(make_oid(id++));
      test_obj.touch(*sharded_seastore);
      std::map<string, bufferlist> kvs;
      for (int i = 0; i < num_keys; ++i) {
	bufferlist bl;
	bl.append(std::string(1000, 'a' + i % 26));
	kvs["key" + std::to_string(1000 + i)] = bl;
      }
      {
	CTransaction t;
	test_obj.set_omaps(t, kvs);
	do_transaction(std::move(t));
      }

      auto clone_obj = test_obj.clone(*sharded_seastore, 10);
      EXPECT_EQ(clone_obj.get_omaps(*sharded_seastore, std::string()), kvs)
	<< num_keys << " keys";

      // the clone keeps its own keys
      test_obj.rm_omap(*sharded_seastore, "key1000");
      EXPECT_EQ(clone_obj.get_omaps(*sharded_seastore, std::string()), kvs)
	<< num_keys << " keys";
      EXPECT_EQ(
	test_obj.get_omaps(*sharded_seastore, std::string()), test_obj.omap)
	<< num_keys << " keys";
    }
  });
}

TEST_P(seastore_test_t, clone_unaligned_extents)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.write(*sharded_seastore, 0, 8192, 'a');
    test_obj.write(*sharded_seastore, 8192, 8192, 'b');
    test_obj.write(*sharded_seastore, 16384, 8192, 'c');

    test_obj.clone(*sharded_seastore, 10);
    test_obj.write(*sharded_seastore, 4096, 12288, 'd');
    test_obj.read(*sharded_seastore, 0, 24576);

    auto clone_obj10 = test_obj.get_clone(10);
    clone_obj10.read(*sharded_seastore, 0, 24576);

    test_obj.clone(*sharded_seastore, 20);
    test_obj.write(*sharded_seastore, 8192, 12288, 'e');
    test_obj.read(*sharded_seastore, 0, 24576);

    auto clone_obj20 = test_obj.get_clone(20);
    clone_obj10.read(*sharded_seastore, 0, 24576);
    clone_obj20.read(*sharded_seastore, 0, 24576);

    test_obj.write(*sharded_seastore, 0, 24576, 'f');
    test_obj.clone(*sharded_seastore, 30);
    test_obj.write(*sharded_seastore, 8192, 4096, 'g');
    test_obj.read(*sharded_seastore, 0, 24576);

    auto clone_obj30 = test_obj.get_clone(30);
    clone_obj10.read(*sharded_seastore, 0, 24576);
    clone_obj20.read(*sharded_seastore, 0, 24576);
    clone_obj30.read(*sharded_seastore, 0, 24576);
  });
}

TEST_P(seastore_test_t, attr)
{
  run_async([this] {
    auto& test_obj = get_object(make_oid(0));
    test_obj.touch(*sharded_seastore);
  {
    std::string oi("asdfasdfasdf");
    bufferlist bl;
    encode(oi, bl);
    test_obj.set_attr(*sharded_seastore, OI_ATTR, bl);

    std::string ss("fdsfdsfs");
    bl.clear();
    encode(ss, bl);
    test_obj.set_attr(*sharded_seastore, SS_ATTR, bl);

    std::string test_val("ssssssssssss");
    bl.clear();
    encode(test_val, bl);
    test_obj.set_attr(*sharded_seastore, "test_key", bl);

    auto attrs = test_obj.get_attrs(*sharded_seastore);
    std::string oi2;
    bufferlist bl2 = attrs[OI_ATTR];
    decode(oi2, bl2);
    bl2.clear();
    bl2 = attrs[SS_ATTR];
    std::string ss2;
    decode(ss2, bl2);
    std::string test_val2;
    bl2.clear();
    bl2 = attrs["test_key"];
    decode(test_val2, bl2);
    EXPECT_EQ(ss, ss2);
    EXPECT_EQ(oi, oi2);
    EXPECT_EQ(test_val, test_val2);

    bl2.clear();
    bl2 = test_obj.get_attr(*sharded_seastore, "test_key");
    test_val2.clear();
    decode(test_val2, bl2);
    EXPECT_EQ(test_val, test_val2);
    //test rm_attrs
    test_obj.rm_attrs(*sharded_seastore);
    attrs = test_obj.get_attrs(*sharded_seastore);
    EXPECT_EQ(attrs.find(OI_ATTR), attrs.end());
    EXPECT_EQ(attrs.find(SS_ATTR), attrs.end());
    EXPECT_EQ(attrs.find("test_key"), attrs.end());

    //create OI_ATTR with len > onode_layout_t::MAX_OI_LENGTH, rm OI_ATTR
    //create SS_ATTR with len > onode_layout_t::MAX_SS_LENGTH, rm SS_ATTR
    char oi_array[onode_layout_t::MAX_OI_LENGTH + 1] = {'a'};
    std::string oi_str(&oi_array[0], sizeof(oi_array));
    bl.clear();
    encode(oi_str, bl);
    test_obj.set_attr(*sharded_seastore, OI_ATTR, bl);

    char ss_array[onode_layout_t::MAX_SS_LENGTH + 1] = {'b'};
    std::string ss_str(&ss_array[0], sizeof(ss_array));
    bl.clear();
    encode(ss_str, bl);
    test_obj.set_attr(*sharded_seastore, SS_ATTR, bl);

    attrs = test_obj.get_attrs(*sharded_seastore);
    bl2.clear();
    bl2 = attrs[OI_ATTR];
    std::string oi_str2;
    decode(oi_str2, bl2);
    EXPECT_EQ(oi_str, oi_str2);

    bl2.clear();
    bl2 = attrs[SS_ATTR];
    std::string ss_str2;
    decode(ss_str2, bl2);
    EXPECT_EQ(ss_str, ss_str2);

    bl2.clear();
    ss_str2.clear();
    bl2 = test_obj.get_attr(*sharded_seastore, SS_ATTR);
    decode(ss_str2, bl2);
    EXPECT_EQ(ss_str, ss_str2);

    bl2.clear();
    oi_str2.clear();
    bl2 = test_obj.get_attr(*sharded_seastore, OI_ATTR);
    decode(oi_str2, bl2);
    EXPECT_EQ(oi_str, oi_str2);

    test_obj.rm_attr(*sharded_seastore, OI_ATTR);
    test_obj.rm_attr(*sharded_seastore, SS_ATTR);

    attrs = test_obj.get_attrs(*sharded_seastore);
    EXPECT_EQ(attrs.find(OI_ATTR), attrs.end());
    EXPECT_EQ(attrs.find(SS_ATTR), attrs.end());
  }
  {
    //create OI_ATTR with len <= onode_layout_t::MAX_OI_LENGTH, rm OI_ATTR
    //create SS_ATTR with len <= onode_layout_t::MAX_SS_LENGTH, rm SS_ATTR
    std::string oi("asdfasdfasdf");
    bufferlist bl;
    encode(oi, bl);
    test_obj.set_attr(*sharded_seastore, OI_ATTR, bl);

    std::string ss("f");
    bl.clear();
    encode(ss, bl);
    test_obj.set_attr(*sharded_seastore, SS_ATTR, bl);

    std::string test_val("ssssssssssss");
    bl.clear();
    encode(test_val, bl);
    test_obj.set_attr(*sharded_seastore, "test_key", bl);

    auto attrs = test_obj.get_attrs(*sharded_seastore);
    std::string oi2;
    bufferlist bl2 = attrs[OI_ATTR];
    decode(oi2, bl2);
    bl2.clear();
    bl2 = attrs[SS_ATTR];
    std::string ss2;
    decode(ss2, bl2);
    std::string test_val2;
    bl2.clear();
    bl2 = attrs["test_key"];
    decode(test_val2, bl2);
    EXPECT_EQ(ss, ss2);
    EXPECT_EQ(oi, oi2);
    EXPECT_EQ(test_val, test_val2);

    test_obj.rm_attr(*sharded_seastore, OI_ATTR);
    test_obj.rm_attr(*sharded_seastore, SS_ATTR);
    test_obj.rm_attr(*sharded_seastore, "test_key");

    attrs = test_obj.get_attrs(*sharded_seastore);
    EXPECT_EQ(attrs.find(OI_ATTR), attrs.end());
    EXPECT_EQ(attrs.find(SS_ATTR), attrs.end());
    EXPECT_EQ(attrs.find("test_key"), attrs.end());
  }
  {
    // create OI_ATTR with len > onode_layout_t::MAX_OI_LENGTH, then
    // overwrite it with another OI_ATTR len of which < onode_layout_t::MAX_OI_LENGTH
    // create SS_ATTR with len > onode_layout_t::MAX_SS_LENGTH, then
    // overwrite it with another SS_ATTR len of which < onode_layout_t::MAX_SS_LENGTH
    char oi_array[onode_layout_t::MAX_OI_LENGTH + 1] = {'a'};
    std::string oi(&oi_array[0], sizeof(oi_array));
    bufferlist bl;
    encode(oi, bl);
    test_obj.set_attr(*sharded_seastore, OI_ATTR, bl);

    oi = "asdfasdfasdf";
    bl.clear();
    encode(oi, bl);
    test_obj.set_attr(*sharded_seastore, OI_ATTR, bl);

    char ss_array[onode_layout_t::MAX_SS_LENGTH + 1] = {'b'};
    std::string ss(&ss_array[0], sizeof(ss_array));
    bl.clear();
    encode(ss, bl);
    test_obj.set_attr(*sharded_seastore, SS_ATTR, bl);

    ss = "f";
    bl.clear();
    encode(ss, bl);
    test_obj.set_attr(*sharded_seastore, SS_ATTR, bl);

    auto attrs = test_obj.get_attrs(*sharded_seastore);
    std::string oi2, ss2;
    bufferlist bl2 = attrs[OI_ATTR];
    decode(oi2, bl2);
    bl2.clear();
    bl2 = attrs[SS_ATTR];
    decode(ss2, bl2);
    EXPECT_EQ(oi, oi2);
    EXPECT_EQ(ss, ss2);
  }
  });
}

TEST_P(seastore_test_t, omap_test_iterator)
{
  run_async([this] {
    auto make_key = [](unsigned i) {
      std::stringstream ss;
      ss << "key" << i;
      return ss.str();
    };
    auto &test_obj = get_object(make_oid(0));
    test_obj.touch(*sharded_seastore);
    for (unsigned i = 0; i < 20; ++i) {
      test_obj.set_omap(
        *sharded_seastore,
        make_key(i),
        make_bufferlist(128));
    }
    std::map<string, bufferlist>::iterator refiter;
    std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
      [&test_obj, &refiter](std::string_view key, std::string_view val)
    {
      return test_obj.check_iterate(key, val, refiter);
    };
    test_obj.check_omap(*sharded_seastore, refiter, callback);
  });
}

// When a write makes the transaction of an iteration start again, the caller
// drops what it has got. It must then get all of the entries again, also those
// of the leaves that were read before.
TEST_P(seastore_test_t, omap_iterate_conflict)
{
  run_async([this] {
    using ret_t = ObjectStore::omap_iter_ret_t;
    const auto shape = get_omap_shapes().back();
    auto obj = make_omap_object(0, shape, true);
    const std::string first_key = obj.omap.begin()->first;
    const bufferlist first_val = obj.omap.begin()->second;
    int num_dropped = 0;
    for (int round = 0; round < 10; ++round) {
      // the nodes are then read from the device, which lets the write run
      // before the iteration gets to the last leaf
      clean_and_restart();
      coll = sharded_seastore->open_collection(coll_name).get();
      ASSERT_TRUE(coll);

      std::map<std::string, bufferlist> kvs;
      std::optional<seastar::future<>> write;
      auto collect = [&](std::string_view key, std::string_view value) {
        if (!write) {
          // one write, of the same value, to the first leaf
          write = seastar::yield().then([&] {
            CTransaction t;
            obj.set_omap(t, first_key, first_val);
            return sharded_seastore->do_transaction(coll, std::move(t));
          });
        }
        bufferlist bl;
        bl.append(value);
        kvs[std::string(key)] = std::move(bl);
        return ret_t::NEXT;
      };
      auto on_conflict = [&] {
        if (!kvs.empty()) {
          ++num_dropped;
        }
        kvs.clear();
        return ret_t::NEXT;
      };
      const auto ret = sharded_seastore->omap_iterate(
        coll, obj.oid, ObjectStore::omap_iter_seek_t::min_lower_bound(),
        collect, 0, on_conflict).unsafe_get();
      ASSERT_TRUE(write);
      std::move(*write).get();
      EXPECT_EQ(ret, ret_t::NEXT);
      EXPECT_EQ(kvs, obj.omap) << "round " << round;
    }
    // or this test has shown nothing
    EXPECT_GT(num_dropped, 0);
  });
}

// A listing that hits a conflict starts again. What it has found before that
// must not stay in the result, nor count towards the limit.
TEST_P(seastore_test_t, list_objects_conflict)
{
  run_async([this] {
    // The temporary objects are listed first. The others fill many leaves, so
    // that a write can run after that and before the end.
    std::set<ghobject_t> objs;
    for (int i = 0; i < 8; ++i) {
      objs.insert(make_temp_oid(i));
    }
    for (int i = 0; i < 400; ++i) {
      objs.insert(make_oid(i));
    }
    touch_all(coll_name, objs);
    const std::vector<ghobject_t> expected(objs.begin(), objs.end());

    uint64_t num_conflicts = 0;
    for (int round = 0; round < 30; ++round) {
      // the nodes are then read from the device, one after the other
      clean_and_restart();
      coll = sharded_seastore->open_collection(coll_name).get();
      ASSERT_TRUE(coll);
      // the statistics from here on
      (void)seastore_shard().get_io_stats(false, 0);

      auto listing = sharded_seastore->list_objects(
        coll, ghobject_t(), ghobject_t::get_max(), expected.size());
      // change the first leaf, a little later in each round
      for (int i = 0; i < round; ++i) {
        seastar::yield().get();
      }
      bufferlist value = to_bl(std::string(8, 'a' + round % 26));
      CTransaction t;
      t.setattr(coll_name, make_temp_oid(0), SS_ATTR, value);
      do_transaction(std::move(t));
      const auto [listed, next] = std::move(listing).get();

      const auto stats = seastore_shard().get_io_stats(false, 0);
      num_conflicts += stats.repeat_read_num - stats.read_num;
      EXPECT_EQ(listed.size(), expected.size()) << "round " << round;
      EXPECT_TRUE(listed == expected) << "round " << round;
      EXPECT_EQ(next, ghobject_t::get_max()) << "round " << round;
    }
    // or this test has shown nothing
    EXPECT_GT(num_conflicts, 0u);
  });
}

TEST_P(seastore_test_t, object_data_omap_remove)
{
  run_async([this] {
    auto make_key = [](unsigned i) {
      std::stringstream ss;
      ss << "key" << i;
      return ss.str();
    };
    auto &test_obj = get_object(make_oid(0));
    test_obj.touch(*sharded_seastore);
    for (unsigned i = 0; i < 1024; ++i) {
      test_obj.set_omap(
        *sharded_seastore,
        make_key(i),
        make_bufferlist(128));
    }
    std::map<string, bufferlist>::iterator refiter;
    std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
      [&test_obj, &refiter](std::string_view key, std::string_view val)
    {
      return test_obj.check_iterate(key, val, refiter);
    };
    test_obj.check_omap(*sharded_seastore, refiter, callback);

    for (uint64_t i = 0; i < 16; i++) {
      test_obj.write(
        *sharded_seastore,
        4096 * i,
        4096,
        'a');
    }
    test_obj.remove(*sharded_seastore);
  });
}


TEST_P(seastore_test_t, simple_extent_test)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.write(
      *sharded_seastore,
      1024,
      1024,
      'a');
    test_obj.read(
      *sharded_seastore,
      1024,
      1024);
    test_obj.check_size(*sharded_seastore);
  });
}

TEST_P(seastore_test_t, cross_collection_batch)
{
  run_async([this] {
    coll_t coll2_name{spg_t{pg_t{1, 0}}};
    auto coll2 = sharded_seastore->create_new_collection(coll2_name).get();
    {
      CTransaction t;
      t.create_collection(coll2_name, 0);
      sharded_seastore->do_transaction(coll2, std::move(t)).get();
    }

    auto check = [this](CollectionRef c, const ghobject_t &oid, char fill) {
      auto ret = sharded_seastore->read(c, oid, 0, 4096).unsafe_get();
      bufferlist expected;
      expected.append(std::string(4096, fill));
      EXPECT_EQ(ret, expected);
    };

    // The first transaction starts a batch alone. The other two are queued
    // while it commits and are merged into one batch across the collections.
    const auto before = seastore_shard().get_num_batches();
    std::vector<seastar::future<>> futs;
    futs.push_back(sharded_seastore->do_transaction(
      coll, make_write_txn(coll_name, make_oid(1), 4096, 'a')));
    futs.push_back(sharded_seastore->do_transaction(
      coll, make_write_txn(coll_name, make_oid(0), 4096, 'b')));
    futs.push_back(sharded_seastore->do_transaction(
      coll2, make_write_txn(coll2_name, make_oid(0), 4096, 'c')));
    seastar::when_all_succeed(futs.begin(), futs.end()).get();
    EXPECT_EQ(seastore_shard().get_num_batches() - before, 2u);

    check(coll, make_oid(1), 'a');
    check(coll, make_oid(0), 'b');
    check(coll2, make_oid(0), 'c');
  });
}

TEST_P(seastore_test_t, batch_limit_txns)
{
  run_async([this] {
    seastore_shard().set_batch_limits(2, 0);
    std::vector<CTransaction> txns;
    for (int i = 0; i < 5; ++i) {
      txns.push_back(make_write_txn(coll_name, make_oid(i), 4096, 'a' + i));
    }
    EXPECT_EQ(submit_concurrently(std::move(txns)), 3u);
    for (int i = 0; i < 5; ++i) {
      check_contents(make_oid(i), 4096, 'a' + i);
    }

    seastore_shard().set_batch_limits(0, 0);
    txns.clear();
    for (int i = 0; i < 5; ++i) {
      txns.push_back(make_write_txn(coll_name, make_oid(i), 4096, 'f' + i));
    }
    EXPECT_EQ(submit_concurrently(std::move(txns)), 2u);
    for (int i = 0; i < 5; ++i) {
      check_contents(make_oid(i), 4096, 'f' + i);
    }
  });
}

TEST_P(seastore_test_t, batch_limit_bytes)
{
  run_async([this] {
    seastore_shard().set_batch_limits(0, 40 << 10);
    std::vector<CTransaction> txns;
    for (int i = 0; i < 5; ++i) {
      txns.push_back(make_write_txn(coll_name, make_oid(i), 16384, 'a' + i));
    }
    EXPECT_EQ(submit_concurrently(std::move(txns)), 3u);
    for (int i = 0; i < 5; ++i) {
      check_contents(make_oid(i), 16384, 'a' + i);
    }

    seastore_shard().set_batch_limits(0, 1024);
    txns.clear();
    for (int i = 0; i < 3; ++i) {
      txns.push_back(make_write_txn(coll_name, make_oid(i), 4096, 'f' + i));
    }
    EXPECT_EQ(submit_concurrently(std::move(txns)), 3u);
    for (int i = 0; i < 3; ++i) {
      check_contents(make_oid(i), 4096, 'f' + i);
    }
  });
}

TEST_P(seastore_test_t, batch_limit_keeps_order)
{
  run_async([this] {
    seastore_shard().set_batch_limits(2, 0);
    std::vector<CTransaction> txns;
    for (int i = 0; i < 9; ++i) {
      txns.push_back(make_write_txn(coll_name, make_oid(0), 4096, 'a' + i));
    }
    EXPECT_EQ(submit_concurrently(std::move(txns)), 5u);
    check_contents(make_oid(0), 4096, 'a' + 8);
  });
}

// An OMAP removal on an object other than pgmeta does not stop a batch: the
// transactions queued behind the first one are merged, the removal included.
TEST_P(seastore_test_t, batch_merges_omap_rmkeys)
{
  run_async([this] {
    auto &obj = get_object(make_oid(0));
    obj.touch(*sharded_seastore);
    {
      CTransaction t;
      bufferlist bl;
      bl.append("value");
      obj.set_omaps(t, {{"key", bl}, {"other", bl}});
      sharded_seastore->do_transaction(coll, std::move(t)).get();
    }
    std::vector<CTransaction> txns;
    txns.push_back(make_write_txn(coll_name, make_oid(1), 4096, 'a'));
    txns.push_back(make_write_txn(coll_name, make_oid(2), 4096, 'b'));
    {
      CTransaction t;
      obj.rm_omaps(t, {"key"});
      txns.push_back(std::move(t));
    }
    txns.push_back(make_write_txn(coll_name, make_oid(3), 4096, 'c'));
    EXPECT_EQ(submit_concurrently(std::move(txns)), 2u);
    check_contents(make_oid(1), 4096, 'a');
    check_contents(make_oid(2), 4096, 'b');
    check_contents(make_oid(3), 4096, 'c');
    obj.check_omap_key(*sharded_seastore, "key");
    obj.check_omap_key(*sharded_seastore, "other");
  });
}

// An OMAP removal on the pgmeta object (a pg log trim) still runs solo.
TEST_P(seastore_test_t, batch_pgmeta_omap_rmkeys_solo)
{
  run_async([this] {
    const ghobject_t pgmeta_oid = spg_t{pg_t{0, 0}}.make_pgmeta_oid();
    ASSERT_TRUE(pgmeta_oid.is_pgmeta());
    // as the OSD makes it: a log object (LogManager omap)
    auto &pgmeta = get_object(pgmeta_oid);
    pgmeta.touch(*sharded_seastore);
    pgmeta.set_log_object(*sharded_seastore);
    {
      CTransaction t;
      bufferlist bl;
      bl.append("value");
      pgmeta.set_omaps(t, {{"key", bl}, {"other", bl}});
      sharded_seastore->do_transaction(coll, std::move(t)).get();
    }
    std::vector<CTransaction> txns;
    txns.push_back(make_write_txn(coll_name, make_oid(0), 4096, 'a'));
    txns.push_back(make_write_txn(coll_name, make_oid(1), 4096, 'b'));
    {
      CTransaction t;
      pgmeta.rm_omaps(t, {"key"});
      txns.push_back(std::move(t));
    }
    txns.push_back(make_write_txn(coll_name, make_oid(2), 4096, 'c'));
    EXPECT_EQ(submit_concurrently(std::move(txns)), 4u);
    check_contents(make_oid(0), 4096, 'a');
    check_contents(make_oid(1), 4096, 'b');
    check_contents(make_oid(2), 4096, 'c');
    pgmeta.check_omap_key(*sharded_seastore, "key");
    pgmeta.check_omap_key(*sharded_seastore, "other");
  });
}

TEST_P(seastore_test_t, batch_solo_clone)
{
  run_async([this] {
    sharded_seastore->do_transaction(
      coll, make_write_txn(coll_name, make_oid(0), 4096, 'a')).get();
    std::vector<CTransaction> txns;
    txns.push_back(make_write_txn(coll_name, make_oid(1), 4096, 'b'));
    txns.push_back(make_write_txn(coll_name, make_oid(2), 4096, 'c'));
    {
      auto coid = make_oid(0);
      coid.hobj.snap = 10;
      CTransaction t;
      t.clone(coll_name, make_oid(0), coid);
      txns.push_back(std::move(t));
    }
    txns.push_back(make_write_txn(coll_name, make_oid(3), 4096, 'd'));
    EXPECT_EQ(submit_concurrently(std::move(txns)), 4u);
    check_contents(make_oid(1), 4096, 'b');
    check_contents(make_oid(2), 4096, 'c');
    check_contents(make_oid(3), 4096, 'd');
  });
}

TEST_P(seastore_test_t, batch_tree_growth_many_collections)
{
  run_async([this] {
    constexpr int num_colls = 4;
    constexpr int num_objs = 200;
    std::vector<std::pair<coll_t, CollectionRef>> colls;
    colls.emplace_back(coll_name, coll);
    for (int c = 1; c < num_colls; ++c) {
      coll_t cn{spg_t{pg_t{static_cast<ps_t>(c), 0}}};
      auto cr = sharded_seastore->create_new_collection(cn).get();
      CTransaction t;
      t.create_collection(cn, 0);
      sharded_seastore->do_transaction(cr, std::move(t)).get();
      colls.emplace_back(cn, cr);
    }

    auto submit_all = [&](auto make_txn) {
      const auto before = seastore_shard().get_num_batches();
      std::vector<seastar::future<>> futs;
      for (int i = 0; i < num_objs; ++i) {
        for (auto &[cn, cr] : colls) {
          futs.push_back(sharded_seastore->do_transaction(cr, make_txn(cn, i)));
        }
      }
      seastar::when_all_succeed(futs.begin(), futs.end()).get();
      return seastore_shard().get_num_batches() - before;
    };

    auto num_batches = submit_all([](const coll_t &cn, int i) {
      return make_write_txn(cn, make_oid(i), 4096, 'a' + i % 26);
    });
    EXPECT_LT(num_batches, uint64_t(num_colls * num_objs));
    for (auto &[cn, cr] : colls) {
      for (int i = 0; i < num_objs; ++i) {
        auto ret = sharded_seastore->read(cr, make_oid(i), 0, 4096).unsafe_get();
        bufferlist expected;
        expected.append(std::string(4096, 'a' + i % 26));
        EXPECT_EQ(ret, expected);
      }
    }

    num_batches = submit_all([](const coll_t &cn, int i) {
      CTransaction t;
      t.remove(cn, make_oid(i));
      return t;
    });
    EXPECT_LT(num_batches, uint64_t(num_colls * num_objs));
    for (auto &[cn, cr] : colls) {
      EXPECT_EQ(
        sharded_seastore->exists(cr, make_oid(0)).unsafe_get(), false);
    }
  });
}

TEST_P(seastore_test_t, fiemap_empty)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.touch(*sharded_seastore);
    test_obj.truncate(*sharded_seastore, 100000);

    std::map<uint64_t, uint64_t> m;
    m = test_obj.fiemap(*sharded_seastore, 0, 100000);
    EXPECT_TRUE(m.empty());

    test_obj.remove(*sharded_seastore);
  });
}

TEST_P(seastore_test_t, fiemap_holes)
{
  run_async([this] {
    const uint64_t MAX_EXTENTS = 100;

    // large enough to ensure that seastore will allocate each write seperately
    const uint64_t SKIP_STEP = 16 << 10;
    auto &test_obj = get_object(make_oid(0));
    bufferlist bl;
    bl.append("foo");

    test_obj.touch(*sharded_seastore);
    for (uint64_t i = 0; i < MAX_EXTENTS; i++) {
      test_obj.write(*sharded_seastore, SKIP_STEP * i, bl);
    }

    { // fiemap test from 0 to SKIP_STEP * (MAX_EXTENTS - 1) + 3
      auto m = test_obj.fiemap(
	*sharded_seastore, 0, SKIP_STEP * (MAX_EXTENTS - 1) + 3);
      ASSERT_EQ(m.size(), MAX_EXTENTS);
      for (uint64_t i = 0; i < MAX_EXTENTS; i++) {
	ASSERT_TRUE(m.count(SKIP_STEP * i));
	ASSERT_GE(m[SKIP_STEP * i], bl.length());
      }
    }

    { // fiemap test from SKIP_STEP to SKIP_STEP * (MAX_EXTENTS - 2) + 3
      auto m = test_obj.fiemap(
	*sharded_seastore, SKIP_STEP, SKIP_STEP * (MAX_EXTENTS - 3) + 3);
      ASSERT_EQ(m.size(), MAX_EXTENTS - 2);
      for (uint64_t i = 1; i < MAX_EXTENTS - 1; i++) {
	ASSERT_TRUE(m.count(SKIP_STEP * i));
	ASSERT_GE(m[SKIP_STEP * i], bl.length());
      }
    }

    { // fiemap test SKIP_STEP + 1 to 2 * SKIP_STEP + 1 (partial overlap)
      auto m = test_obj.fiemap(
	*sharded_seastore, SKIP_STEP + 1, SKIP_STEP + 1);
      ASSERT_EQ(m.size(), 2);
      ASSERT_EQ(m.begin()->first, SKIP_STEP + 1);
      ASSERT_GE(m.begin()->second, bl.length());
      ASSERT_LE(m.rbegin()->first, (2 * SKIP_STEP) + 1);
      ASSERT_EQ(m.rbegin()->first + m.rbegin()->second, 2 * SKIP_STEP + 2);
    }

    test_obj.remove(*sharded_seastore);
  });
}

TEST_P(seastore_test_t, sparse_read)
{
  run_async([this] {
    const uint64_t MAX_EXTENTS = 100;
    const uint64_t SKIP_STEP = 16 << 10;
    auto &test_obj = get_object(make_oid(0));
    bufferlist wbl;
    wbl.append("foo");

    test_obj.touch(*sharded_seastore);
    for (uint64_t i = 0; i < MAX_EXTENTS; i++) {
      test_obj.write(*sharded_seastore, SKIP_STEP * i, wbl);
    }
    interval_set<uint64_t> m;
    m = interval_set<uint64_t>(
	test_obj.fiemap(*sharded_seastore, 0, SKIP_STEP * (MAX_EXTENTS - 1) + 3));
    ASSERT_TRUE(!m.empty());
    uint64_t off = 0;
    auto rbl = test_obj.readv(*sharded_seastore, m);

    for (auto &&miter : m) {
      bufferlist subl;
      subl.substr_of(rbl, off, std::min(miter.second, uint64_t(wbl.length())));
      ASSERT_TRUE(subl.contents_equal(wbl));
      off += miter.second;
    }
    test_obj.remove(*sharded_seastore);
  });
}

TEST_P(seastore_test_t, clone_range)
{
  run_async([this] {
    auto &test_obj1 = get_object(make_oid(0));
    test_obj1.write(*sharded_seastore, 0, 4096 * 1024, 'c');
    auto test_obj2 = test_obj1.get_clone(10);
    test_obj2.write(*sharded_seastore, 65536, 65536, 'b');
    test_obj2.write(*sharded_seastore, 1 << 18, 1 << 16, 'd');

    auto test_obj3 = test_obj1.get_clone(20);
    test_obj3.clone_range(*sharded_seastore, test_obj1, 98304, 4096, 98304);
    std::cout << "seastore_test_t.clone_range 1 clone_range" << std::endl;
    test_obj3.read(*sharded_seastore, 0, 131072);

    test_obj3.clone_range(*sharded_seastore, test_obj1, 1 << 18, 4096, 1 << 18);
    std::cout << "seastore_test_t.clone_range 2 clone_range" << std::endl;
    test_obj3.read(*sharded_seastore, 0, (1 << 18) + (1 << 16));

    test_obj3.clone_range(
      *sharded_seastore,
      test_obj1,
      (1 << 18) + (1 << 16) - 4096,
      4096,
      (1 << 18) + (1 << 16) - 4096);
    std::cout << "seastore_test_t.clone_range 3 clone_range" << std::endl;
    test_obj3.read(*sharded_seastore, 0, (1 << 18) + (1 << 16));

    auto test_obj4 = test_obj1.get_clone(30);
    test_obj4.clone_range(*sharded_seastore, test_obj2, 98304, 4096, 98304);
    std::cout << "seastore_test_t.clone_range 4 clone_range" << std::endl;
    test_obj4.read(*sharded_seastore, 0, 131072);

    test_obj4.clone_range(*sharded_seastore, test_obj2, 1 << 18, 4096, 1 << 18);
    std::cout << "seastore_test_t.clone_range 5 clone_range" << std::endl;
    test_obj4.read(*sharded_seastore, 0, (1 << 18) + (1 << 16));

    test_obj4.clone_range(
      *sharded_seastore,
      test_obj2,
      (1 << 18) + (1 << 16) - 4096,
      4096,
      (1 << 18) + (1 << 16) - 4096);
    std::cout << "seastore_test_t.clone_range 6 clone_range" << std::endl;
    test_obj4.read(*sharded_seastore, 0, (1 << 18) + (1 << 16));

    auto test_obj5 =test_obj1.get_clone(40);
    test_obj5.clone_range(*sharded_seastore, test_obj1, 2048, (1 << 18), 2048);
    std::cout << "seastore_test_t.clone_range 7 clone_range" << std::endl;
    test_obj5.read(*sharded_seastore, 0, (1 << 18) + 2048);
  });
}

// A generation of the same hobject shares local_object_id and stays an
// indirect clone. A different object does not: an indirect entry stores
// only a local_clone_id and cannot name another object id, which is what
// aborts EC rollback clone_range (tracker 83535). That clone must copy.
TEST_P(seastore_test_t, clone_range_other_object)
{
  run_async([this] {
    auto &head = get_object(make_oid(0));
    head.write(*sharded_seastore, 0, 0x21000, 'x');

    ghobject_t gen_oid = head.oid;
    gen_oid.generation = 8;
    auto &gen = get_object(gen_oid);
    gen.clone_range(*sharded_seastore, head, 0, 0x21000, 0);
    gen.read(*sharded_seastore, 0, 0x21000);

    // Overwriting the head must leave the rollback copy unchanged.
    head.write(*sharded_seastore, 0, 4096, 'y');
    gen.read(*sharded_seastore, 0, 0x21000);

    auto &other = get_object(make_oid(1));
    other.write(*sharded_seastore, 0, 16384, 'z');
    other.clone_range(*sharded_seastore, head, 4096, 8192, 4096);
    other.read(*sharded_seastore, 0, 16384);
  });
}

// A range that is written and cloned onto in one transaction must have the
// data of the source, also if the two objects can't share extents.
TEST_P(seastore_test_t, clone_range_onto_pending)
{
  run_async([this] {
    int index = 0;
    for (bool same_object : {true, false}) {
      for (bool create : {true, false}) {
        for (bool write_first : {true, false}) {
          test_clone_range_onto(index, same_object, create, write_first);
          index += 50;
        }
      }
    }
  });
}

TEST_P(seastore_test_t, clone_range_with_delta_based_overwrite)
{
  run_async([this] {
    auto set_max_delta = [this](const std::string &size) {
      crimson::common::local_conf().set_val(
        "seastore_data_delta_based_overwrite", size).get();
      restart();
      coll = sharded_seastore->open_collection(coll_name).get();
      ceph_assert(coll);
    };
    set_max_delta("65536");
    int index = 0;
    for (bool same_object : {true, false}) {
      for (bool write_first : {true, false}) {
        test_clone_range_onto(index, same_object, false, write_first);
        index += 50;
      }
    }
    set_max_delta("0");
  });
}

// Without any data to clone, the destination is created like by a touch, and an
// existing one is not changed.
TEST_P(seastore_test_t, clone_range_empty)
{
  run_async([this] {
    const auto data = make_pattern(0x8000, 'a');
    const auto oid = make_oid(0);
    const auto gen_oid = make_gen_oid(oid, 1);
    const auto other_oid = make_oid(1);
    for (auto &[o, len] : {std::make_pair(oid, 0x8000),
                           std::make_pair(other_oid, 0x2000)}) {
      CTransaction t;
      t.write(coll_name, o, 0, len, to_bl(data.substr(0, len)));
      do_transaction(std::move(t));
    }
    {
      CTransaction t;
      t.clone_range(coll_name, oid, gen_oid, 0x4000, 0, 0x4000);
      t.clone_range(coll_name, oid, other_oid, 0x4000, 0, 0x4000);
      do_transaction(std::move(t));
    }
    EXPECT_TRUE(object_exists(gen_oid));
    check_contents(gen_oid, std::string());
    check_contents(other_oid, data.substr(0, 0x2000));
    {
      CTransaction t;
      t.clone_range(coll_name, oid, gen_oid, 0, 0x8000, 0);
      do_transaction(std::move(t));
    }
    check_contents(gen_oid, data);
    check_contents(oid, data);
  });
}

// The destination of the clone_range() shares its extents with a clone,
// which must keep its data.
TEST_P(seastore_test_t, clone_range_onto_cloned_object)
{
  run_async([this] {
    const auto old_data = make_pattern(0x20000, 'A');
    const auto new_data = make_pattern(0x20000, 'a');
    int index = 0;
    // A snapshot takes over the extents of the object, which refers to them
    // afterwards. The copy of a range refers to the extents of the object,
    // which has to leave them to the copy when it is changed.
    for (bool snapshot : {true, false}) {
      for (bool same_object : {true, false}) {
        SCOPED_TRACE(fmt::format(
          "snapshot={} same_object={}", snapshot, same_object));
        const auto oid = make_oid(index++);
        const auto src_oid = same_object ?
          make_gen_oid(oid, 1) : make_oid(index++);
        auto clone_oid = make_gen_oid(oid, 2);
        if (snapshot) {
          clone_oid = oid;
          clone_oid.hobj.snap = 10;
        }
        for (auto &[o, data] : {std::make_pair(oid, old_data),
                                std::make_pair(src_oid, new_data)}) {
          CTransaction t;
          t.write(coll_name, o, 0, data.size(), to_bl(data));
          do_transaction(std::move(t));
        }
        {
          CTransaction t;
          if (snapshot) {
            t.clone(coll_name, oid, clone_oid);
          } else {
            t.touch(coll_name, clone_oid);
            t.clone_range(
              coll_name, oid, clone_oid, 0, old_data.size(), 0);
          }
          do_transaction(std::move(t));
        }
        {
          CTransaction t;
          t.clone_range(coll_name, src_oid, oid, 0x4000, 0x8000, 0x4000);
          do_transaction(std::move(t));
        }
        auto expected = old_data;
        overwrite_data(expected, 0x4000, new_data.substr(0x4000, 0x8000));
        check_contents(oid, expected);
        check_contents(clone_oid, old_data);
        check_contents(src_oid, new_data);
      }
    }
  });
}

TEST_P(seastore_test_t, try_rename)
{
  run_async([this] {
    const auto oid = make_oid(0);
    const auto gen_oid = make_gen_oid(oid, 1);
    const auto data = make_pattern(0x10000, 'a');
    auto attr = to_bl("value");
    {
      CTransaction t;
      t.write(coll_name, oid, 0, data.size(), to_bl(data));
      t.setattr(coll_name, oid, "attr", attr);
      do_transaction(std::move(t));
    }
    {
      CTransaction t;
      t.try_rename(coll_name, oid, gen_oid);
      do_transaction(std::move(t));
    }
    EXPECT_FALSE(object_exists(oid));
    check_contents(gen_oid, data);
    auto gen = object_state_t{coll_name, coll, gen_oid};
    EXPECT_EQ(gen.get_attr(*sharded_seastore, "attr"), attr);

    // without a source the destination is not created, and the rest of the
    // transaction is applied
    {
      CTransaction t;
      t.try_rename(coll_name, oid, make_gen_oid(oid, 2));
      t.remove(coll_name, make_gen_oid(oid, 2));
      t.write(coll_name, make_oid(1), 0, data.size(), to_bl(data));
      do_transaction(std::move(t));
    }
    EXPECT_FALSE(object_exists(oid));
    EXPECT_FALSE(object_exists(make_gen_oid(oid, 2)));
    check_contents(gen_oid, data);
    check_contents(make_oid(1), data);
  });
}

// The collection of the rename is not the first one of the batch.
TEST_P(seastore_test_t, batch_try_rename)
{
  run_async([this] {
    coll_t coll2_name{spg_t{pg_t{1, 0}}};
    auto coll2 = sharded_seastore->create_new_collection(coll2_name).get();
    {
      CTransaction t;
      t.create_collection(coll2_name, 0);
      sharded_seastore->do_transaction(coll2, std::move(t)).get();
    }
    const auto oid = make_oid(0);
    const auto gen_oid = make_gen_oid(oid, 1);
    do_transaction(make_write_txn(coll_name, oid, 4096, 'a'));

    const auto before = seastore_shard().get_num_batches();
    std::vector<seastar::future<>> futs;
    futs.push_back(sharded_seastore->do_transaction(
      coll, make_write_txn(coll_name, make_oid(1), 4096, 'b')));
    futs.push_back(sharded_seastore->do_transaction(
      coll2, make_write_txn(coll2_name, oid, 4096, 'c')));
    {
      CTransaction t;
      t.try_rename(coll_name, oid, gen_oid);
      futs.push_back(sharded_seastore->do_transaction(coll, std::move(t)));
    }
    seastar::when_all_succeed(futs.begin(), futs.end()).get();
    EXPECT_EQ(seastore_shard().get_num_batches() - before, 2u);

    EXPECT_FALSE(object_exists(oid));
    check_contents(gen_oid, 4096, 'a');
    check_contents(make_oid(1), 4096, 'b');
    auto ret = sharded_seastore->read(coll2, oid, 0, 4096).unsafe_get();
    EXPECT_EQ(ret, to_bl(std::string(4096, 'c')));
  });
}

// An omap tree that is moved while its nodes are in the cache. The inner node
// was changed after it was written, because leaves were split later on.
TEST_P(seastore_test_t, rename_after_omap_split)
{
  run_async([this] {
    int next_key = 0;
    auto add_keys = [&next_key](object_state_t &obj, CTransaction &t, int num) {
      std::map<string, bufferlist> kvs;
      for (int i = 0; i < num; ++i) {
        kvs[fmt::format("key{:06}", next_key++)] = make_bufferlist(1024);
      }
      obj.set_omaps(t, kvs);
    };
    auto check = [this](object_state_t &obj) {
      EXPECT_EQ(obj.get_omaps(*sharded_seastore, std::string()), obj.omap);
    };
    std::vector<object_state_t> renamed;
    int index = 0;
    // the last split commits before the rename, or is part of its transaction
    for (bool same_txn : {false, true}) {
      SCOPED_TRACE(same_txn);
      auto head = object_state_t{coll_name, coll, make_oid(index++)};
      auto gen = object_state_t{coll_name, coll, make_gen_oid(head.oid, 1)};
      for (int i = 0; i < 8; ++i) {
        CTransaction t;
        head.touch(t);
        add_keys(head, t, 40);
        do_transaction(std::move(t));
      }
      check(head);
      {
        CTransaction t;
        if (same_txn) {
          add_keys(head, t, 80);
        }
        t.collection_move_rename(coll_name, head.oid, coll_name, gen.oid);
        do_transaction(std::move(t));
      }
      gen.omap = head.omap;
      EXPECT_FALSE(object_exists(head.oid));
      check(gen);
      // change every leaf, and add new ones
      for (int i = 0; i < 4; ++i) {
        CTransaction t;
        std::map<string, bufferlist> kvs;
        for (int k = i; k < next_key; k += 20) {
          if (auto key = fmt::format("key{:06}", k); gen.omap.contains(key)) {
            kvs[key] = make_bufferlist(512);
          }
        }
        gen.set_omaps(t, kvs);
        add_keys(gen, t, 40);
        do_transaction(std::move(t));
        check(gen);
      }
      renamed.push_back(gen);
    }
    // the same after reading everything from the device
    restart();
    coll = sharded_seastore->open_collection(coll_name).get();
    ASSERT_TRUE(coll);
    for (auto &obj : renamed) {
      check(obj);
    }
  });
}

// A rename moves the extents of an object. They may have been changed by the
// same transaction, or by another one of the batch.
TEST_P(seastore_test_t, rename_after_mutation)
{
  run_async([this] {
    int index = 0;
    std::vector<object_state_t> renamed;
    auto check = [this](object_state_t &obj) {
      obj.read(*sharded_seastore, 0, obj.contents.length());
      obj.check_size(*sharded_seastore);
      EXPECT_EQ(obj.get_omaps(*sharded_seastore, std::string()), obj.omap);
      EXPECT_EQ(obj.get_attr(*sharded_seastore, "attr"), to_bl("new"));
    };
    // the keys fit into one leaf, or need a tree with an inner node
    for (int num_keys : {10, 200}) {
      for (bool same_txn : {true, false}) {
        SCOPED_TRACE(index);
        auto head = object_state_t{coll_name, coll, make_oid(index++)};
        auto gen = object_state_t{coll_name, coll, make_gen_oid(head.oid, 1)};
        {
          CTransaction t;
          head.write(
            *sharded_seastore, t, 0, to_bl(make_pattern(0x10000, 'a')));
          std::map<string, bufferlist> kvs;
          for (int i = 0; i < num_keys; ++i) {
            kvs["key" + std::to_string(i)] = make_bufferlist(1024);
          }
          head.set_omaps(t, kvs);
          auto attr = to_bl("old");
          t.setattr(coll_name, head.oid, "attr", attr);
          do_transaction(std::move(t));
        }

        CTransaction mutate;
        head.write(
          *sharded_seastore, mutate, 0x2000, to_bl(std::string(0x1000, '#')));
        head.set_omap(mutate, "key5", make_bufferlist(512));
        auto attr = to_bl("new");
        mutate.setattr(coll_name, head.oid, "attr", attr);
        if (same_txn) {
          mutate.collection_move_rename(
            coll_name, head.oid, coll_name, gen.oid);
          do_transaction(std::move(mutate));
        } else {
          CTransaction rename;
          rename.collection_move_rename(
            coll_name, head.oid, coll_name, gen.oid);
          std::vector<CTransaction> txns;
          txns.push_back(make_write_txn(coll_name, make_oid(100), 4096, 'z'));
          txns.push_back(std::move(mutate));
          txns.push_back(std::move(rename));
          EXPECT_EQ(submit_concurrently(std::move(txns)), 2u);
        }
        gen.contents = head.contents;
        gen.omap = head.omap;
        EXPECT_FALSE(object_exists(head.oid));
        check(gen);
        renamed.push_back(gen);
      }
    }
    // the same after reading everything from the device
    restart();
    coll = sharded_seastore->open_collection(coll_name).get();
    ASSERT_TRUE(coll);
    for (auto &obj : renamed) {
      check(obj);
    }
  });
}

// The omap of an object is moved to other addresses, and the same transaction
// goes on using it.
TEST_P(seastore_test_t, omap_changes_after_move)
{
  run_async([this] {
    enum class move_t { RENAME, COW, COW_AND_RENAME, RENAME_TWICE };
    const auto empty = get_lba_counts();

    auto test_move = [this](
      const omap_shape_t &shape, move_t move, int first_index) {
      std::vector<object_state_t> heads;
      int index = first_index;
      for ([[maybe_unused]] auto change : ALL_OMAP_CHANGES) {
        heads.push_back(make_omap_object(index, shape, index & 1));
        ++index;
      }
      // so that the nodes are not in memory
      restart();
      coll = sharded_seastore->open_collection(coll_name).get();

      std::vector<object_state_t> moved;
      index = first_index;
      for (auto change : ALL_OMAP_CHANGES) {
        SCOPED_TRACE(index);
        auto &head = heads[index - first_index];
        // vary what state the nodes are in when they are moved
        if (index & 2) {
          check_omap_object(head);
        }
        CTransaction t;
        if (index & 4) {
          change_omap(head, t, shape, omap_change_t::SET, 'b');
        }
        if (move == move_t::COW || move == move_t::COW_AND_RENAME) {
          overwrite_start(t, head, 1);
        }
        if (move == move_t::COW) {
          moved.push_back(head);
        } else {
          auto gen = rename_object(t, head, make_gen_oid(head.oid, 2));
          if (move == move_t::RENAME_TWICE) {
            moved.push_back(
              rename_object(t, gen, make_gen_oid(head.oid, 3)));
          } else {
            moved.push_back(gen);
          }
        }
        auto &obj = moved.back();
        change_omap(obj, t, shape, change, 'c');
        do_transaction(std::move(t));
        EXPECT_EQ(object_exists(head.oid), move == move_t::COW);
        check_omap_object(obj);

        CTransaction t2;
        change_omap(obj, t2, shape, omap_change_t::ALL, 'd');
        do_transaction(std::move(t2));
        check_omap_object(obj);
        ++index;
      }

      restart();
      coll = sharded_seastore->open_collection(coll_name).get();
      for (auto &obj : moved) {
        SCOPED_TRACE(obj.oid.hobj.oid.name);
        check_omap_object(obj);
        CTransaction t;
        change_omap(obj, t, shape, omap_change_t::ALL, 'e');
        do_transaction(std::move(t));
        check_omap_object(obj);

        CTransaction t2;
        t2.remove(coll_name, obj.oid);
        t2.remove(coll_name, make_gen_oid(obj.oid, 1));
        do_transaction(std::move(t2));
      }
    };

    int index = 0;
    for (auto &shape : get_omap_shapes()) {
      for (auto move : {move_t::RENAME, move_t::COW,
                        move_t::COW_AND_RENAME, move_t::RENAME_TWICE}) {
        SCOPED_TRACE(fmt::format(
          "depth {}, move {}", shape.min_depth, static_cast<int>(move)));
        test_move(shape, move, index);
        index += std::size(ALL_OMAP_CHANGES);
      }
    }
    // no node was left behind
    EXPECT_EQ(get_lba_counts().total(), empty.total());
  });
}

// The same if the transactions that move and use the omap are committed as one
// batch: an object is deleted, and the delete is rolled back.
TEST_P(seastore_test_t, omap_changes_after_move_in_batch)
{
  run_async([this] {
    int index = 0;
    for (auto &shape : get_omap_shapes()) {
      std::vector<object_state_t> moved;
      for (auto change : ALL_OMAP_CHANGES) {
        SCOPED_TRACE(index);
        auto head = make_omap_object(index, shape, index & 1);
        ++index;

        // the first one keeps the store busy, the others are one batch
        std::vector<CTransaction> txns(5);
        txns[0] = make_write_txn(coll_name, make_oid(100), 4096, 'z');
        auto gen = rename_object(txns[1], head, make_gen_oid(head.oid, 1));
        change_omap(gen, txns[2], shape, change, 'b');
        auto back = rename_object(txns[3], gen, head.oid);
        change_omap(back, txns[4], shape, omap_change_t::ALL, 'c');
        EXPECT_EQ(submit_concurrently(std::move(txns)), 2u);
        EXPECT_FALSE(object_exists(gen.oid));
        check_omap_object(back);

        CTransaction t;
        change_omap(back, t, shape, omap_change_t::SET, 'd');
        do_transaction(std::move(t));
        check_omap_object(back);
        moved.push_back(back);
      }
      restart();
      coll = sharded_seastore->open_collection(coll_name).get();
      for (auto &obj : moved) {
        SCOPED_TRACE(obj.oid.hobj.oid.name);
        check_omap_object(obj);
        obj.remove(*sharded_seastore);
      }
    }
  });
}

// The transactions of an EC pool for an object with more than 64 KiB of xattrs:
// a partial overwrite, and the rollback of a delete together with that of the
// overwrite before it.
TEST_P(seastore_test_t, ec_many_xattrs)
{
  run_async([this] {
    const auto empty = get_lba_counts();
    std::map<string, bufferlist> attrs;
    auto head = object_state_t{coll_name, coll, make_oid(0)};
    auto set_attr = [&](CTransaction &t, int i, char fill) {
      auto name = fmt::format("attr{:02}", i);
      auto val = to_bl(std::string(12 << 10, fill));
      t.setattr(coll_name, head.oid, name, val);
      attrs[name] = val;
    };
    auto rm_attr = [&](CTransaction &t, int i) {
      auto name = fmt::format("attr{:02}", i);
      t.rmattr(coll_name, head.oid, name);
      attrs.erase(name);
    };
    auto check = [&] {
      head.read(*sharded_seastore, 0, head.contents.length());
      auto ret = head.get_attrs(*sharded_seastore);
      EXPECT_EQ(ret.size(), attrs.size());
      for (auto &[name, val] : attrs) {
        SCOPED_TRACE(name);
        EXPECT_EQ(head.get_attr(*sharded_seastore, name), val);
      }
    };

    CTransaction create;
    head.write(*sharded_seastore, create, 0, to_bl(make_pattern(0x10000, 'a')));
    for (int i = 0; i < 20; ++i) {
      set_attr(create, i, 'a');
    }
    do_transaction(std::move(create));
    EXPECT_GE(get_last_omap_depth(), 2u);
    check();

    const auto old_contents = head.contents;
    const auto old_attrs = attrs;
    {
      CTransaction t;
      overwrite_start(t, head, 1);
      set_attr(t, 7, 'b');
      set_attr(t, 20, 'b');
      rm_attr(t, 3);
      do_transaction(std::move(t));
    }
    check();
    {
      CTransaction t;
      std::ignore = rename_object(t, head, make_gen_oid(head.oid, 2));
      do_transaction(std::move(t));
      EXPECT_FALSE(object_exists(head.oid));
    }
    {
      CTransaction t;
      t.remove(coll_name, head.oid);
      t.collection_move_rename(
        coll_name, make_gen_oid(head.oid, 2), coll_name, head.oid);
      set_attr(t, 7, 'a');
      set_attr(t, 3, 'a');
      rm_attr(t, 20);
      t.clone_range(
        coll_name, make_gen_oid(head.oid, 1), head.oid, 0, 0x1000, 0);
      t.remove(coll_name, make_gen_oid(head.oid, 1));
      do_transaction(std::move(t));
    }
    head.contents = old_contents;
    EXPECT_EQ(attrs, old_attrs);
    check();
    restart();
    coll = sharded_seastore->open_collection(coll_name).get();
    ASSERT_TRUE(coll);
    check();
    {
      CTransaction t;
      t.remove(coll_name, head.oid);
      do_transaction(std::move(t));
    }
    EXPECT_EQ(get_lba_counts().total(), empty.total());
  });
}

// An object that was partly overwritten shares extents. A rename to a
// rollback object, and back, must not copy them.
TEST_P(seastore_test_t, rename_keeps_sharing)
{
  run_async([this] {
    const auto empty = get_lba_counts();
    const auto oid = make_oid(0);
    auto data = make_pattern(0x10000, 'a');
    {
      CTransaction t;
      t.write(coll_name, oid, 0, data.size(), to_bl(data));
      do_transaction(std::move(t));
    }
    ec_overwrite(oid, 1, 0, 0x4000, '#');
    overwrite_data(data, 0, std::string(0x4000, '#'));
    {
      CTransaction t;
      t.remove(coll_name, make_gen_oid(oid, 1));
      do_transaction(std::move(t));
    }
    const auto before = get_lba_counts();
    EXPECT_GT(before.indirect, 0u);

    const auto gen_oid = make_gen_oid(oid, 2);
    for (auto &[from, to] : {std::make_pair(oid, gen_oid),
                             std::make_pair(gen_oid, oid)}) {
      CTransaction t;
      t.collection_move_rename(coll_name, from, coll_name, to);
      do_transaction(std::move(t));
      check_contents(to, data);
      const auto after = get_lba_counts();
      EXPECT_EQ(after.indirect, before.indirect);
      EXPECT_EQ(after.direct, before.direct);
    }
    {
      CTransaction t;
      t.remove(coll_name, oid);
      do_transaction(std::move(t));
    }
    EXPECT_EQ(get_lba_counts().total(), empty.total());
  });
}

// The transactions of an EC pool that deletes and writes an object again,
// and of a rollback of that.
TEST_P(seastore_test_t, ec_rollback_delete)
{
  run_async([this] {
    const auto empty = get_lba_counts();
    const auto oid = make_oid(0);
    const auto gen_oid = make_gen_oid(oid, 1);
    const auto data = make_pattern(0x10000, 'a');
    auto head = object_state_t{coll_name, coll, oid};
    auto old_attr = to_bl("old");
    auto new_attr = to_bl("new");
    {
      CTransaction t;
      t.write(coll_name, oid, 0, data.size(), to_bl(data));
      t.setattr(coll_name, oid, "attr", old_attr);
      do_transaction(std::move(t));
    }
    {
      CTransaction t;
      t.collection_move_rename(coll_name, oid, coll_name, gen_oid);
      t.touch(coll_name, oid);
      t.write(coll_name, oid, 0, 4096, to_bl(std::string(4096, '#')));
      t.setattr(coll_name, oid, "attr", new_attr);
      do_transaction(std::move(t));
    }
    check_contents(oid, 4096, '#');
    check_contents(gen_oid, data);
    EXPECT_EQ(head.get_attr(*sharded_seastore, "attr"), new_attr);
    {
      CTransaction t;
      t.remove(coll_name, oid);
      t.collection_move_rename(coll_name, gen_oid, coll_name, oid);
      do_transaction(std::move(t));
    }
    EXPECT_FALSE(object_exists(gen_oid));
    check_contents(oid, data);
    EXPECT_EQ(head.get_attr(*sharded_seastore, "attr"), old_attr);
    {
      CTransaction t;
      t.remove(coll_name, oid);
      do_transaction(std::move(t));
    }
    EXPECT_EQ(get_lba_counts().total(), empty.total());
  });
}

// Undo several overwrites of an EC object in one transaction, the newest one
// first, as peering does for divergent log entries.
TEST_P(seastore_test_t, ec_rollback_overwrites)
{
  run_async([this] {
    const auto empty = get_lba_counts();
    const auto data = make_pattern(0x20000, 'a');
    const std::vector<std::tuple<gen_t, uint64_t, uint64_t>> writes{
      {1, 0x0, 0x8000},
      {2, 0x4000, 0x8000},
      {3, 0x6000, 0x10000},
      {4, 0x0, 0x1000},
      {5, 0x1f000, 0x1000},
    };
    auto key_oid = make_oid(1);
    key_oid.hobj.set_key("locator");
    for (auto &oid : {make_oid(0), key_oid}) {
      SCOPED_TRACE(oid.hobj.oid.name);
      {
        CTransaction t;
        t.write(coll_name, oid, 0, data.size(), to_bl(data));
        do_transaction(std::move(t));
      }
      auto expected = data;
      for (auto &[gen, off, len] : writes) {
        const char fill = '0' + gen;
        ec_overwrite(oid, gen, off, len, fill);
        overwrite_data(expected, off, std::string(len, fill));
        check_contents(oid, expected);
      }
      CTransaction t;
      for (auto i = writes.rbegin(); i != writes.rend(); ++i) {
        auto &[gen, off, len] = *i;
        const auto gen_oid = make_gen_oid(oid, gen);
        t.clone_range(coll_name, gen_oid, oid, off, len, off);
        t.remove(coll_name, gen_oid);
      }
      do_transaction(std::move(t));
      check_contents(oid, data);
      for (auto &[gen, off, len] : writes) {
        EXPECT_FALSE(object_exists(make_gen_oid(oid, gen)));
      }
      {
        CTransaction t;
        t.remove(coll_name, oid);
        do_transaction(std::move(t));
      }
      EXPECT_EQ(get_lba_counts().total(), empty.total());
    }
  });
}

// After an overwrite was undone, the object has several mappings that share one
// extent. The first read of the whole object loads the extent in pieces.
TEST_P(seastore_test_t, ec_rollback_then_cold_read)
{
  run_async([this] {
    const auto data = make_pattern(0x8000, 'a');
    const auto oid = make_oid(0);
    {
      CTransaction t;
      t.write(coll_name, oid, 0, data.size(), to_bl(data));
      do_transaction(std::move(t));
    }
    ec_overwrite(oid, 1, 0x1000, 0x1000, 'x');
    {
      CTransaction t;
      const auto gen_oid = make_gen_oid(oid, 1);
      t.clone_range(coll_name, gen_oid, oid, 0x1000, 0x1000, 0x1000);
      t.remove(coll_name, gen_oid);
      do_transaction(std::move(t));
    }
    restart();
    coll = sharded_seastore->open_collection(coll_name).get();
    ASSERT_TRUE(coll);
    fill_freed_memory();
    check_contents(oid, data);
  });
}

// An overwrite after a snapshot leads to the same, if a read of the snapshot
// has loaded a part of the shared extent before.
TEST_P(seastore_test_t, cow_then_cold_read)
{
  run_async([this] {
    const auto snap_data = make_pattern(0x8000, 'a');
    auto data = snap_data;
    const auto oid = make_oid(0);
    auto snap_oid = oid;
    snap_oid.hobj.snap = 10;
    {
      CTransaction t;
      t.write(coll_name, oid, 0, data.size(), to_bl(data));
      do_transaction(std::move(t));
    }
    {
      CTransaction t;
      t.clone(coll_name, oid, snap_oid);
      do_transaction(std::move(t));
    }
    {
      const std::string with(0x1000, 'x');
      CTransaction t;
      t.write(coll_name, oid, 0x1000, with.size(), to_bl(with));
      do_transaction(std::move(t));
      overwrite_data(data, 0x1000, with);
    }
    restart();
    coll = sharded_seastore->open_collection(coll_name).get();
    ASSERT_TRUE(coll);
    auto part = sharded_seastore->read(
      coll, snap_oid, 0x1000, 0x1000).unsafe_get();
    EXPECT_EQ(part, to_bl(snap_data.substr(0x1000, 0x1000)));
    fill_freed_memory();
    check_contents(oid, data);
    check_contents(snap_oid, snap_data);
  });
}

// The rollback object of an object with a locator key shares its extents,
// and so do its clones.
TEST_P(seastore_test_t, clones_of_object_with_locator_key)
{
  run_async([this] {
    const auto empty = get_lba_counts();
    auto oid = make_oid(0);
    oid.hobj.set_key("locator");
    const auto gen_oid = make_gen_oid(oid, 1);
    auto snap_oid = oid;
    snap_oid.hobj.snap = 10;
    const auto data = make_pattern(0x10000, 'a');
    {
      CTransaction t;
      t.write(coll_name, oid, 0, data.size(), to_bl(data));
      do_transaction(std::move(t));
    }
    const auto before = get_lba_counts();
    {
      CTransaction t;
      t.touch(coll_name, gen_oid);
      t.clone_range(coll_name, oid, gen_oid, 0, data.size(), 0);
      do_transaction(std::move(t));
    }
    const auto after = get_lba_counts();
    EXPECT_EQ(after.direct, before.direct);
    EXPECT_GT(after.indirect, before.indirect);
    {
      CTransaction t;
      t.clone(coll_name, oid, snap_oid);
      do_transaction(std::move(t));
    }
    {
      CTransaction t;
      t.write(coll_name, oid, 0, 0x4000, to_bl(std::string(0x4000, '#')));
      do_transaction(std::move(t));
    }
    auto expected = data;
    overwrite_data(expected, 0, std::string(0x4000, '#'));
    check_contents(oid, expected);
    check_contents(gen_oid, data);
    check_contents(snap_oid, data);
    for (auto &o : {gen_oid, oid, snap_oid}) {
      CTransaction t;
      t.remove(coll_name, o);
      do_transaction(std::move(t));
    }
    EXPECT_EQ(get_lba_counts().total(), empty.total());
  });
}

// The end of the range can have a locator key. It takes the place of the name
// in the order of the objects, also of those that have no key.
TEST_P(seastore_test_t, list_objects_up_to_locator_key)
{
  run_async([this] {
    for (int i = 0; i < 3; ++i) {
      do_transaction(make_write_txn(coll_name, make_oid(i), 4096, 'a'));
    }
    auto check = [this](const char *key, std::vector<ghobject_t> expected) {
      SCOPED_TRACE(key);
      auto end = make_oid(1);
      end.hobj.set_key(key);
      auto [listed, next] = sharded_seastore->list_objects(
        coll, ghobject_t(), end, 10).get();
      EXPECT_EQ(listed, expected);
      EXPECT_EQ(next, end);
    };
    check("a", {make_oid(0)});
    // make_oid(1) is in front of the end, as its name is less than the key
    check("z", {make_oid(0), make_oid(1)});
  });
}

// Objects are listed with their locator keys. The key is in front of the name
// in the order of the objects, and other objects can have the same hash.
TEST_P(seastore_test_t, list_objects_with_locator_key)
{
  run_async([this] {
    std::vector<ghobject_t> objs;
    auto create = [this, &objs](
      CTransaction &t, int hash, const std::string &name,
      const std::string &key) {
      auto oid = make_oid(hash);
      oid.hobj.oid.name = name;
      oid.hobj.set_key(key);
      bufferlist bl;
      object_info_t(oid.hobj).encode(bl, CEPH_FEATURES_ALL);
      t.touch(coll_name, oid);
      t.setattr(coll_name, oid, OI_ATTR, bl);
      objs.push_back(oid);
    };
    // page by page, and each of the pages that starts in the middle
    auto check = [this, &objs](uint64_t limit) {
      std::sort(objs.begin(), objs.end());
      ghobject_t start;
      for (size_t pos = 0; pos < objs.size(); pos += limit) {
        const auto end = std::min<size_t>(pos + limit, objs.size());
        auto [listed, next] = sharded_seastore->list_objects(
          coll, start, ghobject_t::get_max(), limit).get();
        ASSERT_EQ(listed, std::vector<ghobject_t>(
          objs.begin() + pos, objs.begin() + end)) << "limit " << limit;
        ASSERT_EQ(next, end < objs.size() ? objs[end] : ghobject_t::get_max());
        start = next;
      }
    };
    {
      CTransaction t;
      for (int hash = 0; hash < 3; ++hash) {
        create(t, hash, "a", "z");
        create(t, hash, "b", "y");
        create(t, hash, "c", "");
        create(t, hash, "d", "y");
        create(t, hash, "e", "a");
        create(t, hash, "f", "x");
      }
      // this object info is not in the onode, but in the tree of the xattrs
      create(t, 3, std::string(200, 'n'), std::string(200, 'k'));
      do_transaction(std::move(t));
    }
    for (uint64_t limit : {1, 2, 5, 6, 7, 100}) {
      check(limit);
    }
    for (size_t i = 0; i < objs.size(); ++i) {
      for (size_t j = i; j < objs.size(); ++j) {
        auto [listed, next] = sharded_seastore->list_objects(
          coll, objs[i], objs[j], 100).get();
        EXPECT_EQ(listed, std::vector<ghobject_t>(
          objs.begin() + i, objs.begin() + j)) << i << " to " << j;
        EXPECT_EQ(next, objs[j]);
      }
    }

    // more objects with the same key than are put in order
    for (int i = 0; i < 12; ++i) {
      CTransaction t;
      for (int j = 0; j < 100; ++j) {
        create(t, 4, "many" + std::to_string(1000 + i * 100 + j), "shared");
      }
      do_transaction(std::move(t));
    }
    check(300);
  });
}

// Rollback objects that are created and removed must leave nothing behind
// in the LBA tree, or it grows with every write to an EC pool.
TEST_P(seastore_test_t, ec_trim_leaves_no_mappings)
{
  run_async([this] {
    const auto empty = get_lba_counts();
    const auto oid = make_oid(0);
    {
      const auto data = make_pattern(0x10000, 'a');
      auto attr = to_bl("value");
      CTransaction t;
      t.write(coll_name, oid, 0, data.size(), to_bl(data));
      t.setattr(coll_name, oid, "attr", attr);
      do_transaction(std::move(t));
    }

    gen_t gen = 0;
    auto trim = [this, &gen, oid] {
      CTransaction t;
      t.remove(coll_name, make_gen_oid(oid, gen));
      do_transaction(std::move(t));
    };
    lba_counts_t steady;
    for (int i = 0; i < 20; ++i) {
      ec_overwrite(oid, ++gen, 0x4000, 0x4000, 'A' + i);
      trim();
      if (i == 1) {
        steady = get_lba_counts();
      }
    }
    EXPECT_EQ(get_lba_counts().reserved, steady.reserved);
    EXPECT_EQ(get_lba_counts().indirect, steady.indirect);

    // replace the whole object
    for (int i = 0; i < 20; ++i) {
      const auto gen_oid = make_gen_oid(oid, ++gen);
      CTransaction t;
      t.collection_move_rename(coll_name, oid, coll_name, gen_oid);
      t.touch(coll_name, oid);
      t.write(coll_name, oid, 0, 4096, to_bl(std::string(4096, 'A' + i)));
      do_transaction(std::move(t));
      trim();
    }
    check_contents(oid, 4096, 'A' + 19);

    {
      CTransaction t;
      t.remove(coll_name, oid);
      do_transaction(std::move(t));
    }
    EXPECT_EQ(get_lba_counts().total(), empty.total());
  });
}

// A write and the removal of its rollback object can be one transaction, if
// the write is rolled forward at once.
TEST_P(seastore_test_t, remove_rollback_object_in_same_txn)
{
  run_async([this] {
    const auto empty = get_lba_counts();
    const auto oid = make_oid(0);
    auto data = make_pattern(0x10000, 'a');
    {
      auto attr = to_bl("value");
      CTransaction t;
      t.write(coll_name, oid, 0, data.size(), to_bl(data));
      t.setattr(coll_name, oid, "attr", attr);
      do_transaction(std::move(t));
    }
    {
      const auto gen_oid = make_gen_oid(oid, 1);
      CTransaction t;
      t.touch(coll_name, gen_oid);
      t.clone_range(coll_name, oid, gen_oid, 0x1000, 0x8000, 0x1000);
      t.write(coll_name, oid, 0x1000, 0x8000, to_bl(std::string(0x8000, '#')));
      t.remove(coll_name, gen_oid);
      do_transaction(std::move(t));
      EXPECT_FALSE(object_exists(gen_oid));
    }
    overwrite_data(data, 0x1000, std::string(0x8000, '#'));
    check_contents(oid, data);
    {
      const auto gen_oid = make_gen_oid(oid, 2);
      CTransaction t;
      t.collection_move_rename(coll_name, oid, coll_name, gen_oid);
      t.remove(coll_name, gen_oid);
      do_transaction(std::move(t));
      EXPECT_FALSE(object_exists(gen_oid));
      EXPECT_FALSE(object_exists(oid));
    }
    EXPECT_EQ(get_lba_counts().total(), empty.total());
  });
}

// The operations that are skipped if there is no object must not disturb the
// ones behind them.
TEST_P(seastore_test_t, skip_ops_on_missing_object)
{
  run_async([this] {
    const auto missing = make_oid(0);
    auto attr = to_bl("value");
    std::map<string, bufferlist, std::less<>> attrs{{"attr", attr}};
    CTransaction t;
    t.remove(coll_name, missing);
    t.truncate(coll_name, missing, 0);
    t.setattr(coll_name, missing, "attr", attr);
    t.setattrs(coll_name, missing, attrs);
    t.rmattr(coll_name, missing, "attr");
    t.rmattrs(coll_name, missing);
    t.omap_clear(coll_name, missing);
    t.collection_move_rename(
      coll_name, missing, coll_name, make_gen_oid(missing, 1));
    t.write(coll_name, make_oid(1), 0, 4096, to_bl(std::string(4096, 'a')));
    do_transaction(std::move(t));
    EXPECT_FALSE(object_exists(missing));
    EXPECT_FALSE(object_exists(make_gen_oid(missing, 1)));
    check_contents(make_oid(1), 4096, 'a');
  });
}

TEST_P(seastore_test_t, zero)
{
  run_async([this] {
    auto test_zero = [this](
      // [(off, len, repeat)]
      std::vector<std::tuple<uint64_t, uint64_t, uint64_t>> writes,
      uint64_t zero_off, uint64_t zero_len) {

      // Test zero within a block
      auto &test_obj = get_object(make_oid(0));
      uint64_t size = 0;
      for (auto &[off, len, repeat]: writes) {
	for (decltype(repeat) i = 0; i < repeat; ++i) {
	  test_obj.write(*sharded_seastore, off + (len * repeat), len, 'a');
	}
	size = off + (len * (repeat + 1));
      }
      test_obj.read(
	*sharded_seastore,
	0,
	size);
      test_obj.check_size(*sharded_seastore);
      test_obj.zero(*sharded_seastore, zero_off, zero_len);
      test_obj.read(
	*sharded_seastore,
	0,
	size);
      test_obj.check_size(*sharded_seastore);
      remove_object(test_obj);
    };

    const uint64_t BS = 4<<10;

    // Test zero within a block
    test_zero(
      {{1<<10, 1<<10, 1}},
      1124, 200);

    // Multiple writes, partial on left, partial on right.
    test_zero(
      {{BS, BS, 10}},
      BS + 128,
      BS * 4);

    // Single large write, block boundary on right, partial on left.
    test_zero(
      {{BS, BS * 10, 1}},
      BS + 128,
      (BS * 4) - 128);

    // Multiple writes, block boundary on left, partial on right.
    test_zero(
      {{BS, BS, 10}},
      BS,
      (BS * 4) + 128);
  });
}

#include "crimson/os/seastore/omap_manager/log/log_node.h"
TEST_P(seastore_test_t, repeated_set_alloc_hint_log_is_idempotent)
{
  run_async([this] {
    auto &obj = get_object(make_oid(2001));
    obj.touch(*sharded_seastore);
    obj.set_log_object(*sharded_seastore);
    obj.set_log_object(*sharded_seastore);
    obj.set_log_object(*sharded_seastore);
  });
}

TEST_P(seastore_test_t, pgmeta_io)
{
  run_async([this] {

    auto &test_obj = get_object(make_oid(0));
    test_obj.touch(*sharded_seastore);
    test_obj.set_log_object(*sharded_seastore);
    int log_count = 1024;
    version_t version = 271;
    epoch_t epoch = 11;

    std::set<std::string> key_for_test_obj, key_for_test_obj2, key_for_test_obj3,
      key_for_test_obj4, key_for_test_obj5, key_for_test_obj6;
    auto generate_key = [](epoch_t &e, version_t &v) {
      char key[32] = {0};
      key[31] = 0;
      ritoa<uint64_t, 10, 20>(v, key + 31);
      key[10] = '.';
      ritoa<uint32_t, 10, 10>(e, key + 10);
      return std::string(key);
    };
    for (int i = 0; i < log_count; i++) {
      version += i;
      std::string key = generate_key(epoch, version);
      char c_array[238] = {(char)((i % 10) + '0')};
      bufferlist l;
      std::string ss(&c_array[0], sizeof(c_array));
      encode(ss, l);
      test_obj.set_omap(*sharded_seastore, key, l);
      key_for_test_obj.insert(key);
    }

    version += 1;
    std::string to_remove = generate_key(epoch, version);
    auto &test_obj2 = get_object(make_oid(100));
    test_obj2.touch(*sharded_seastore);
    test_obj2.set_log_object(*sharded_seastore);

    version = 275;
    epoch = 13;
    // 2 kv pair for leaf in the same transaction
    for (int i = 0; i < 100; i = i + 2) {
      version = i;
      std::string key = generate_key(epoch, version);
      char c_array[238] = {(char)((i % 10) + '0')};
      bufferlist l;
      std::string ss(&c_array[0], sizeof(c_array));
      encode(ss, l);

      version += 1;
      std::string key2 = generate_key(epoch, version);
      bufferlist l2;
      char c_array2[238] = {(char)(((i + 1) % 10) + '0')};
      std::string ss2(&c_array2[0], sizeof(c_array2));
      encode(ss, l2);

      CTransaction t;
      if ((i / 2) % 2 == 0) {
	test_obj2.set_omap(t, key, l);
	test_obj2.set_omap(t, key2, l2); // x2
      } else {
	std::map<string, bufferlist> kvs;
	kvs[key] = l;
	kvs[key2] = l2;
	test_obj2.set_omaps(t, kvs);
      }
      do_transaction(std::move(t));
      key_for_test_obj2.insert(key);
      key_for_test_obj2.insert(key2);
    }
    for (auto p : key_for_test_obj) {
      test_obj.check_omap_key(
        *sharded_seastore,
        p);
    }

    version += 1;
    // 1 kv pair for leaf and 5 kv pairs for node
    for (int i = 0; i < 50; i++) {
      version += i;
      std::string key = generate_key(epoch, version);
      char c_array[238] = {(char)((i % 10) + '0')};
      bufferlist l;
      std::string ss(&c_array[0], sizeof(c_array));
      encode(ss, l);
      CTransaction t;
      std::string key2("_fastinfo");
      std::string key3("_biginfo");
      std::string key4("_info");
      std::string key5("_epoch");
      if (i % 2 == 0) {
	test_obj2.set_omap(t, "can_rollback_to", l);
	key_for_test_obj2.insert("can_rollback_to");
      }
      test_obj2.set_omap(t, key, l);
      test_obj2.set_omap(t, key2, l);
      test_obj2.set_omap(t, key3, l);
      test_obj2.set_omap(t, key4, l);
      test_obj2.set_omap(t, key5, l);
      do_transaction(std::move(t));
      key_for_test_obj2.insert(key);
      key_for_test_obj2.insert(key2);
      key_for_test_obj2.insert(key3);
      key_for_test_obj2.insert(key4);
      key_for_test_obj2.insert(key5);
    }
    for (auto p : key_for_test_obj2) {
      test_obj2.check_omap_key(
        *sharded_seastore,
        p);
    }

    // more than 64 entries in a node to check bitmap operation
    auto &test_obj3 = get_object(make_oid(200));
    test_obj3.touch(*sharded_seastore);
    test_obj3.set_log_object(*sharded_seastore);
    for (int i = 0; i < 96; i++) {
      std::string key = std::to_string(i);
      char c_array[16] = {(char)((i % 10) + '0')};
      bufferlist l;
      std::string ss(&c_array[0], sizeof(c_array));
      encode(ss, l);
      test_obj3.set_omap(*sharded_seastore, key, l);
      key_for_test_obj3.insert(key);
    }
    for (auto p : key_for_test_obj3) {
      test_obj3.check_omap_key(
        *sharded_seastore,
        p);
    }

    // normal write (_fastinfo + pg log entry)
    auto &test_obj4 = get_object(make_oid(300));
    test_obj4.touch(*sharded_seastore);
    test_obj4.set_log_object(*sharded_seastore);
    epoch += 1;
    for (int i = 0; i < 128; i++) {
      version += i + 1;
      std::string key = generate_key(epoch, version);
      char c_array[238] = {(char)((i % 10) + '0')};
      bufferlist l;
      std::string ss(&c_array[0], sizeof(c_array));
      encode(ss, l);
      CTransaction t;
      std::string key2("_fastinfo");
      std::map<string, bufferlist> kvs;
      kvs[key] = l;
      kvs[key2] = l;
      test_obj4.set_omaps(t, kvs);
      do_transaction(std::move(t));
      key_for_test_obj4.insert(key);
      key_for_test_obj4.insert(key2);
    }
    for (auto p : key_for_test_obj4) {
      test_obj4.check_omap_key(
        *sharded_seastore,
        p);
    }

    // small fastinfo
    std::string fastinfo_key = "_fastinfo";
    {
      for (int i = 0; i < 128; i++) {
	CTransaction t;
	bufferlist bl;
	bl.append(std::string(50, 'b')); 
	test_obj4.set_omap(t, fastinfo_key, bl);
	do_transaction(std::move(t));
      }
      test_obj4.check_omap_key(*sharded_seastore, fastinfo_key);
    }

    // large fastinfo
    {
      for (int i = 0; i < 128; i++) {
	CTransaction t;
	bufferlist bl;
	bl.append(std::string(256, 'c')); 
	test_obj4.set_omap(t, fastinfo_key, bl);
	do_transaction(std::move(t));
      }
      test_obj4.check_omap_key(*sharded_seastore, fastinfo_key);
    }

    // pglog entry doesn't fit in the existing LogNode
    {
      CTransaction t;
      bufferlist bl_fast, bl_normal;
      bl_fast.append(std::string(128, 'f'));
      bl_normal.append(std::string(15192, 'n'));

      test_obj4.set_omap(t, fastinfo_key, bl_fast);
      test_obj4.set_omap(t, "next_key", bl_normal);
      do_transaction(std::move(t));
      test_obj4.check_omap_key(*sharded_seastore, "next_key");
      test_obj4.check_omap_key(*sharded_seastore, fastinfo_key);
    }

    // mixed writes (_fastinfo + pglog entry + _info + dup pglog entry)
    auto &test_obj5 = get_object(make_oid(400));
    test_obj5.touch(*sharded_seastore);
    test_obj5.set_log_object(*sharded_seastore);
    epoch += 1;
    std::string obj5_from_remove = generate_key(epoch, version);
    for (int i = 0; i < 128; i++) {
      version += i + 1;
      std::string key = generate_key(epoch, version);
      char c_array[240] = {(char)((i % 10) + '0')};
      bufferlist l, v;
      std::string ss(&c_array[0], sizeof(c_array));
      encode(ss, l);
      v.append(std::string((i+1)*2, 'z'));
      CTransaction t;
      std::map<string, bufferlist> kvs;
      if (i % 2 == 0) {
	std::string key2("_fastinfo");
	kvs[key] = l;
	kvs[key2] = v;
	key_for_test_obj5.insert(key);
	key_for_test_obj5.insert(key2);
      } else {
	std::string key3("_info");
	std::string key4 = "dup_" + key;
	kvs[key3] = v;
	kvs[key4] = l;
	key_for_test_obj5.insert(key3);
	key_for_test_obj5.insert(key4);
      }
      test_obj5.set_omaps(t, kvs);
      do_transaction(std::move(t));
    }
    for (auto p : key_for_test_obj5) {
      test_obj5.check_omap_key(
        *sharded_seastore,
        p);
    }

    // multi block writes 
    auto &test_obj6 = get_object(make_oid(500));
    test_obj6.touch(*sharded_seastore);
    test_obj6.set_log_object(*sharded_seastore);
    epoch += 1;
    std::string obj6_from_remove, obj6_to_remove;
    for (int i = 0; i < 3; i++) {
      version += i + 1;
      std::string key = generate_key(epoch, version);
      char c_array[240] = {(char)((i % 10) + '0')};
      bufferlist l, v;
      std::string ss(&c_array[0], sizeof(c_array));
      encode(ss, l);
      v.append(std::string(crimson::os::seastore::log_manager::LOG_NODE_BLOCK_SIZE * 2, i+1));
      CTransaction t;
      std::map<string, bufferlist> kvs;
      if (i == 2) {
	std::string key2("_fastinfo");
	kvs[key2] = v;
	for (int i = 0; i < crimson::os::seastore::log_manager::BATCH_CREATE_SIZE; i++) {
	  std::string key3("test" + std::to_string(i));
	  kvs[key3] = l;
	  key_for_test_obj6.insert(key3);
	}
	std::string key4 = "dup_" + key;
	kvs[key4] = v;
	key_for_test_obj6.insert(key2);
	key_for_test_obj6.insert(key4);
	obj6_to_remove = key4;
      } else if (i == 1) {
	std::string key2("_fastinfo");
	kvs[key] = l;
	kvs[key2] = v;
	key_for_test_obj6.insert(key);
	key_for_test_obj6.insert(key2);
      } else {
	std::string key3("_info");
	std::string key4 = "dup_" + key;
	kvs[key3] = l;
	kvs[key4] = v;
	key_for_test_obj6.insert(key3);
	key_for_test_obj6.insert(key4);
	obj6_from_remove = key4;
      }
      test_obj6.set_omaps(t, kvs);
      do_transaction(std::move(t));
    }
    for (auto p : key_for_test_obj6) {
      test_obj6.check_omap_key(
        *sharded_seastore,
        p);
    }

    auto &test_obj7 = get_object(make_oid(600));
    test_obj7.touch(*sharded_seastore);
    test_obj7.set_log_object(*sharded_seastore);
    epoch += 1;
    {
      std::string start = generate_key(epoch, version);
      {
	CTransaction t;
	for (int i = 0; i < 20; i++) {
	  std::string key = generate_key(epoch, version);
	  char c_array[240] = {(char)((i % 10) + '0')};
	  std::string ss(&c_array[0], sizeof(c_array));
	  bufferlist l;
	  encode(ss, l);
	  std::map<string, bufferlist> kvs;
	  kvs[key] = l;
	  test_obj7.set_omaps(t, kvs);
	  version += i;
	}
	do_transaction(std::move(t));
      }
      bufferlist l;
      test_obj7.set_omap(*sharded_seastore, "_info", l);
      test_obj7.rm_omap_range(*sharded_seastore, eversion_t().get_key_name(), 
	eversion_t::max().get_key_name());
      std::map<string, bufferlist> kvs;
      kvs[start] = l;
      test_obj7.set_omap(*sharded_seastore, start, l);
      std::set<std::string> keys;
      keys.insert(start);
      keys.insert(generate_key(epoch, version));
      test_obj7.rm_omaps(*sharded_seastore, keys);
      kvs = test_obj7.get_omaps(*sharded_seastore, start);
      // test_obj7 should have only _info at this point
      EXPECT_EQ(kvs.size(), 1);
    }

    auto kvs = test_obj.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj.omap.size());

    std::string str_for_del = "_biginfo";
    test_obj2.rm_omap(*sharded_seastore, str_for_del);
    auto kvs2 = test_obj2.get_omaps(*sharded_seastore, str_for_del);
    for (auto p : kvs2) {
      EXPECT_NE(p.first, str_for_del);
    }

    str_for_del = "_epoch";
    test_obj2.rm_omap(*sharded_seastore, str_for_del);
    kvs2 = test_obj2.get_omaps(*sharded_seastore, str_for_del);
    for (auto p : kvs2) {
      EXPECT_NE(p.first, str_for_del);
    }

    str_for_del = *(key_for_test_obj3.rbegin());
    test_obj3.rm_omap(*sharded_seastore, str_for_del);
    auto kvs3 = test_obj3.get_omaps(*sharded_seastore, str_for_del);
    for (auto p : kvs3) {
      EXPECT_NE(p.first, str_for_del);
    }

    auto it = std::next(key_for_test_obj.begin(), 2);
    auto target_value = *it;  
    kvs = test_obj.get_omaps(*sharded_seastore, target_value,
      ObjectStore::omap_iter_seek_t::UPPER_BOUND);
    EXPECT_EQ(kvs.size(), test_obj.omap.size() - 3);
    kvs = test_obj.get_omaps(*sharded_seastore, "",
      ObjectStore::omap_iter_seek_t::UPPER_BOUND);
    EXPECT_EQ(kvs.size(), test_obj.omap.size());
    test_obj.rm_omap_range(*sharded_seastore, std::string(), target_value);
    kvs = test_obj.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), log_count - 3);

    auto rit = std::next(key_for_test_obj.rbegin(), 2);
    target_value = *rit;  
    test_obj.rm_omap_range(*sharded_seastore, std::string(), target_value);
    kvs = test_obj.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), 2);
    test_obj.rm_omap_range(*sharded_seastore, std::string(), to_remove);
    kvs = test_obj.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj.omap.size());

    // for test_obj5
    auto orig_st = get_stat();
    std::string del_key = generate_key(epoch, version);
    test_obj5.rm_omap_range(*sharded_seastore, obj5_from_remove, del_key);
    kvs = test_obj5.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj5.omap.size());
    test_obj5.rm_omap_range(*sharded_seastore, std::string("dup_" + obj5_from_remove),
      std::string("dup_" + del_key));
    kvs = test_obj5.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj5.omap.size());
    test_obj5.check_omap_key(*sharded_seastore, "_info");
    test_obj5.check_omap_key(*sharded_seastore, "_fastinfo");
    test_obj5.rm_omap(*sharded_seastore, "_info");
    test_obj5.rm_omap(*sharded_seastore, "_fastinfo");
    kvs = test_obj5.get_omaps(*sharded_seastore, std::string());

    EXPECT_EQ(kvs.size(), test_obj5.omap.size());
    auto st = get_stat();
    EXPECT_LE(orig_st.available, st.available);

    // for test_obj6
    kvs = test_obj6.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj6.omap.size());
    test_obj6.rm_omap_range(*sharded_seastore, std::string("test" + std::to_string(0)),
      std::string("test" + std::to_string(crimson::os::seastore::log_manager::BATCH_CREATE_SIZE - 1)));
    kvs = test_obj6.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj6.omap.size());
    test_obj5.rm_omap(*sharded_seastore, "_fastinfo");
    kvs = test_obj6.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj6.omap.size());
    test_obj5.rm_omap_range(*sharded_seastore, std::string("dup_" + obj6_from_remove),
      std::string("dup_" + obj6_to_remove));
    kvs = test_obj6.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj6.omap.size());

    // test to detect continous keys
    std::set<std::string> keys;
    std::string continous_key = generate_key(epoch, version);
    for (int i = 0; i < 100; i++) {
      version += 1;
      keys.insert(generate_key(epoch, version));
    }
    ASSERT_TRUE(crimson::os::seastore::log_manager::is_continuous_fixed_width(keys));
    keys.clear();
    for (int i = 0; i < 100; i++) {
      version += 1;
      keys.insert(generate_key(epoch, version));
      if (i == 0) {
	epoch += 1;
      }
    }
    ASSERT_TRUE(crimson::os::seastore::log_manager::is_continuous_fixed_width(keys));

    {
      CTransaction t;
      bufferlist bl;
      std::string key = "missing/0000000000000003.E915304E.head.benchmark%udata%utrial165%u44927%uobject62";
      bl.append(std::string(128, 'f'));
      test_obj.set_omap(t, key, bl);
      do_transaction(std::move(t));
      test_obj.check_omap_key(*sharded_seastore, key);
      test_obj.rm_omap_range(*sharded_seastore, key, key);
    }
  });
}

// A set of pg log keys with gaps in it does not qualify as a range, so
// omap_rm_keys() falls back to matching the keys while walking the chain.
// Both groups it splits its input into - the dup_ keys and the rest - must be
// removed from their own chain. See https://tracker.ceph.com/issues/81486.
TEST_P(seastore_test_t, pglog_rm_discontinuous_keys)
{
  run_async([this] {
    auto &test_obj = get_object(make_oid(0));
    test_obj.touch(*sharded_seastore);
    test_obj.set_log_object(*sharded_seastore);

    auto generate_key = [](epoch_t e, version_t v) {
      char key[32] = {0};
      key[31] = 0;
      ritoa<uint64_t, 10, 20>(v, key + 31);
      key[10] = '.';
      ritoa<uint32_t, 10, 10>(e, key + 10);
      return std::string(key);
    };

    // Fill both chains, a pg log entry and its dup_ twin per version. The
    // values are large enough for the entries to span several LogNodes.
    const epoch_t epoch = 11;
    const int entries = 128;
    std::set<std::string> log_keys, dup_keys;
    for (int i = 0; i < entries; i++) {
      std::string key = generate_key(epoch, 100 + i);
      bufferlist l;
      l.append(std::string(240, (char)((i % 10) + '0')));
      std::map<std::string, bufferlist> kvs;
      kvs[key] = l;
      kvs["dup_" + key] = l;
      CTransaction t;
      test_obj.set_omaps(t, kvs);
      do_transaction(std::move(t));
      log_keys.insert(key);
      dup_keys.insert("dup_" + key);
    }
    auto kvs = test_obj.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj.omap.size());

    // Every other key of each group: the gaps keep is_continuous_fixed_width()
    // from recognizing a range.
    auto every_other = [](const std::set<std::string> &keys) {
      std::set<std::string> ret;
      int i = 0;
      for (const auto &key : keys) {
        if (i++ % 2 == 0) {
          ret.insert(key);
        }
      }
      return ret;
    };
    auto removed_log = every_other(log_keys);
    auto removed_dup = every_other(dup_keys);
    ASSERT_FALSE(crimson::os::seastore::log_manager::is_continuous_fixed_width(
      removed_log));
    ASSERT_FALSE(crimson::os::seastore::log_manager::is_continuous_fixed_width(
      removed_dup));

    std::set<std::string> to_remove = removed_log;
    to_remove.insert(removed_dup.begin(), removed_dup.end());
    test_obj.rm_omaps(*sharded_seastore, to_remove);

    kvs = test_obj.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj.omap.size());
    for (const auto &key : to_remove) {
      EXPECT_EQ(kvs.find(key), kvs.end()) << "key " << key << " not removed";
      test_obj.check_omap_key(*sharded_seastore, key);
    }
    // the keys in the gaps are still there
    for (const auto &key : test_obj.omap) {
      EXPECT_NE(kvs.find(key.first), kvs.end()) << "key " << key.first
        << " wrongly removed";
      test_obj.check_omap_key(*sharded_seastore, key.first);
    }
  });
}

INSTANTIATE_TEST_SUITE_P(
  seastore_test,
  seastore_test_t,
  ::testing::Combine(
    ::testing::Values (
      "segmented",
      "circularbounded"
    ),
    ::testing::Values(
      integrity_check_t::FULL_CHECK,
      integrity_check_t::NONFULL_CHECK)
  )
);
