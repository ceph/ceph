// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <string>
#include <iostream>
#include <sstream>

#include "test/crimson/gtest_seastar.h"

#include "test/crimson/seastore/transaction_manager_test_state.h"

#include "crimson/os/futurized_collection.h"
#include "crimson/os/seastore/seastore.h"
#include "crimson/os/seastore/onode.h"

#include "common/strtol.h" // for ritoa()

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
    CollectionRef coll;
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

    void set_omap(
      SeaStoreShard &sharded_seastore,
      CollectionRef &coll,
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

    auto get_omaps(
      SeaStoreShard &sharded_seastore,
      CollectionRef &coll, 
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

    void rm_omap(
      SeaStoreShard &sharded_seastore,
      CollectionRef &coll,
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

    void rm_omaps(
      SeaStoreShard &sharded_seastore,
      CollectionRef &coll,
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

    void rm_omap_range(
      SeaStoreShard &sharded_seastore,
      CollectionRef &coll,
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

    void check_omap_key(
      SeaStoreShard &sharded_seastore,
      CollectionRef &coll,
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

  object_state_t& get_pgmeta_object(uint32_t pg_seed)
  {
    spg_t pgid{pg_t{pg_seed, 0}};
    coll_t cid{pgid};
    ghobject_t oid = pgid.make_pgmeta_oid();

    ceph_assert(oid.is_pgmeta());

    auto it = test_objects.find(oid);
    if (it != test_objects.end()) {
      return it->second;
    }

    CollectionRef pg_coll = coll;

    if (cid != coll_name) {
      pg_coll =
	sharded_seastore->create_new_collection(cid).get();

      CTransaction t;
      t.create_collection(cid, 0);
      do_transaction(std::move(t));
    }

    return test_objects.emplace(
      std::make_pair(
	oid,
	object_state_t{cid, pg_coll, oid}
      )
    ).first->second;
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
	return seastore.get_objs_range(coll, 0).temp_end;
      case type_t::NORMAL_BEGIN:
	return seastore.get_objs_range(coll, 0).obj_begin;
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
    // No write -- isolates the metadata-region move from the data-region
    // move that collection_split_with_clone already covers.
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

TEST_P(seastore_test_t, max_object_size)
{
  run_async([this] {
    const uint64_t expected_max =
      crimson::common::local_conf()->osd_max_object_size;
    ASSERT_EQ(seastore->get_max_object_size(), expected_max);
    ASSERT_GT(expected_max, 16u << 20);

    const auto oid = make_oid(0);
    const uint64_t len = 4096;
    const uint64_t off = expected_max - len;
    bufferlist write_bl;
    write_bl.append(std::string(len, 'z'));

    {
      CTransaction t;
      t.write(coll->get_cid(), oid, off, len, write_bl);
      sharded_seastore->do_transaction(coll, std::move(t)).get();
    }

    auto st = sharded_seastore->stat(coll, oid).unsafe_get();
    EXPECT_EQ(static_cast<uint64_t>(st.st_size), expected_max);

    auto read_bl = sharded_seastore->read(coll, oid, off, len).unsafe_get();
    EXPECT_EQ(read_bl, write_bl);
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

TEST_P(seastore_test_t, batch_same_object_multi_txn)
{
  run_async([this] {
    const auto oid = make_oid(0);
    std::vector<CTransaction> txns;
    // Txn 0 runs solo to hold the batch gate while txns 1..3 queue together.
    txns.push_back(make_write_txn(coll_name, make_oid(99), 4096, 'z'));
    {
      CTransaction t;
      bufferlist d1;
      d1.append(std::string(4096, 'a'));
      t.write(coll_name, oid, 0, d1.length(), d1);
      bufferlist v1;
      v1.append("v1");
      t.setattr(coll_name, oid, "k1", v1);
      txns.push_back(std::move(t));
    }
    {
      CTransaction t;
      bufferlist d2;
      d2.append(std::string(4096, 'b'));
      t.write(coll_name, oid, 4096, d2.length(), d2);
      bufferlist v2;
      v2.append("v2");
      t.setattr(coll_name, oid, "k2", v2);
      txns.push_back(std::move(t));
    }
    {
      CTransaction t;
      bufferlist v1_new;
      v1_new.append("v1_updated");
      t.setattr(coll_name, oid, "k1", v1_new);
      std::map<std::string, bufferlist> omap_vals;
      omap_vals["ok1"].append("ov1");
      t.omap_setkeys(coll_name, oid, omap_vals);
      txns.push_back(std::move(t));
    }
    EXPECT_EQ(submit_concurrently(std::move(txns)), 2u);

    auto ret = sharded_seastore->read(coll, oid, 0, 8192).unsafe_get();
    bufferlist expected;
    expected.append(std::string(4096, 'a'));
    expected.append(std::string(4096, 'b'));
    EXPECT_EQ(ret, expected);

    auto attrs = sharded_seastore->get_attrs(coll, oid).unsafe_get();
    bufferlist exp_k1, exp_k2;
    exp_k1.append("v1_updated");
    exp_k2.append("v2");
    ASSERT_TRUE(attrs.contains("k1"));
    ASSERT_TRUE(attrs.contains("k2"));
    EXPECT_EQ(bufferlist{attrs.at("k1")}, exp_k1);
    EXPECT_EQ(bufferlist{attrs.at("k2")}, exp_k2);

    auto omap_ret = sharded_seastore->omap_get_values(
      coll, oid, std::set<std::string>{"ok1"}).unsafe_get();
    bufferlist exp_ov1;
    exp_ov1.append("ov1");
    ASSERT_EQ(omap_ret.size(), 1u);
    EXPECT_EQ(omap_ret.at("ok1"), exp_ov1);
  });
}

TEST_P(seastore_test_t, batch_remove_and_recreate_same_object)
{
  run_async([this] {
    const auto oid = make_oid(0);
    {
      CTransaction t;
      bufferlist d0;
      d0.append(std::string(4096, 'x'));
      t.write(coll_name, oid, 0, d0.length(), d0);
      bufferlist old_v;
      old_v.append("old_val");
      t.setattr(coll_name, oid, "old_key", old_v);
      do_transaction(std::move(t));
    }

    std::vector<CTransaction> txns;
    // Txn 0 holds the gate so remove + recreate execute in one batch.
    txns.push_back(make_write_txn(coll_name, make_oid(99), 4096, 'z'));
    {
      CTransaction t;
      t.remove(coll_name, oid);
      txns.push_back(std::move(t));
    }
    {
      CTransaction t;
      bufferlist d1;
      d1.append(std::string(4096, 'y'));
      t.create(coll_name, oid);
      t.write(coll_name, oid, 0, d1.length(), d1);
      bufferlist new_v;
      new_v.append("new_val");
      t.setattr(coll_name, oid, "new_key", new_v);
      txns.push_back(std::move(t));
    }
    EXPECT_EQ(submit_concurrently(std::move(txns)), 2u);

    check_contents(oid, 4096, 'y');
    auto attrs = sharded_seastore->get_attrs(coll, oid).unsafe_get();
    EXPECT_FALSE(attrs.contains("old_key"));
    ASSERT_TRUE(attrs.contains("new_key"));
    bufferlist exp_new;
    exp_new.append("new_val");
    EXPECT_EQ(bufferlist{attrs.at("new_key")}, exp_new);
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

    auto &test_obj  = get_pgmeta_object(0);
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
      CTransaction t;
      test_obj.set_omap(t, key, l);
      sharded_seastore->do_transaction(
	test_obj.coll, std::move(t)).get();
      key_for_test_obj.insert(key);
    }

    version += 1;
    std::string to_remove = generate_key(epoch, version);
    auto &test_obj2  = get_pgmeta_object(1);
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
      sharded_seastore->do_transaction(
	test_obj2.coll, std::move(t)).get();
      key_for_test_obj2.insert(key);
      key_for_test_obj2.insert(key2);
    }
    for (auto p : key_for_test_obj) {
      test_obj.check_omap_key(
        *sharded_seastore,
	test_obj.coll,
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
      sharded_seastore->do_transaction(
	test_obj2.coll, std::move(t)).get();
      key_for_test_obj2.insert(key);
      key_for_test_obj2.insert(key2);
      key_for_test_obj2.insert(key3);
      key_for_test_obj2.insert(key4);
      key_for_test_obj2.insert(key5);
    }
    for (auto p : key_for_test_obj2) {
      test_obj2.check_omap_key(
        *sharded_seastore,
	test_obj2.coll,
        p);
    }

    // more than 64 entries in a node to check bitmap operation
    auto &test_obj3  = get_pgmeta_object(2);
    test_obj3.touch(*sharded_seastore);
    test_obj3.set_log_object(*sharded_seastore);
    for (int i = 0; i < 96; i++) {
      std::string key = std::to_string(i);
      char c_array[16] = {(char)((i % 10) + '0')};
      bufferlist l;
      std::string ss(&c_array[0], sizeof(c_array));
      encode(ss, l);
      CTransaction t;
      test_obj3.set_omap(t, key, l);
      sharded_seastore->do_transaction(
	test_obj3.coll, std::move(t)).get();
      key_for_test_obj3.insert(key);
    }
    for (auto p : key_for_test_obj3) {
      test_obj3.check_omap_key(
        *sharded_seastore,
	test_obj3.coll,
        p);
    }

    // normal write (_fastinfo + pg log entry)
    auto &test_obj4  = get_pgmeta_object(3);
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
      sharded_seastore->do_transaction(
	test_obj4.coll, std::move(t)).get();
      key_for_test_obj4.insert(key);
      key_for_test_obj4.insert(key2);
    }
    for (auto p : key_for_test_obj4) {
      test_obj4.check_omap_key(
        *sharded_seastore,
	test_obj4.coll,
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
	//do_transaction(std::move(t));
	sharded_seastore->do_transaction(
	  test_obj4.coll, std::move(t)).get();
      }
      test_obj4.check_omap_key(*sharded_seastore, test_obj4.coll, fastinfo_key);
    }

    // large fastinfo
    {
      for (int i = 0; i < 128; i++) {
	CTransaction t;
	bufferlist bl;
	bl.append(std::string(256, 'c')); 
	test_obj4.set_omap(t, fastinfo_key, bl);
	//do_transaction(std::move(t));
	sharded_seastore->do_transaction(
	  test_obj4.coll, std::move(t)).get();
      }
      test_obj4.check_omap_key(*sharded_seastore, test_obj4.coll, fastinfo_key);
    }

    // pglog entry doesn't fit in the existing LogNode
    {
      CTransaction t;
      bufferlist bl_fast, bl_normal;
      bl_fast.append(std::string(128, 'f'));
      bl_normal.append(std::string(15192, 'n'));

      test_obj4.set_omap(t, fastinfo_key, bl_fast);
      test_obj4.set_omap(t, "next_key", bl_normal);
      sharded_seastore->do_transaction(
	test_obj4.coll, std::move(t)).get();
      test_obj4.check_omap_key(*sharded_seastore, test_obj4.coll, "next_key");
      test_obj4.check_omap_key(*sharded_seastore, test_obj4.coll, fastinfo_key);
    }

    // mixed writes (_fastinfo + pglog entry + _info + dup pglog entry)
    auto &test_obj5  = get_pgmeta_object(4);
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
      sharded_seastore->do_transaction(
	test_obj5.coll, std::move(t)).get();
    }
    for (auto p : key_for_test_obj5) {
      test_obj5.check_omap_key(
        *sharded_seastore,
	test_obj5.coll,
        p);
    }

    // multi block writes 
    auto &test_obj6  = get_pgmeta_object(5);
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
      sharded_seastore->do_transaction(
	test_obj6.coll, std::move(t)).get();
    }
    for (auto p : key_for_test_obj6) {
      test_obj6.check_omap_key(
        *sharded_seastore,
	test_obj6.coll,
        p);
    }

    auto &test_obj7  = get_pgmeta_object(6);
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
	sharded_seastore->do_transaction(
	  test_obj7.coll, std::move(t)).get();
      }
      bufferlist l;
      test_obj7.set_omap(*sharded_seastore, test_obj7.coll, "_info", l);
      test_obj7.rm_omap_range(*sharded_seastore, test_obj7.coll, eversion_t().get_key_name(), 
	eversion_t::max().get_key_name());
      std::map<string, bufferlist> kvs;
      kvs[start] = l;
      test_obj7.set_omap(*sharded_seastore, test_obj7.coll, start, l);
      std::set<std::string> keys;
      keys.insert(start);
      keys.insert(generate_key(epoch, version));
      test_obj7.rm_omaps(*sharded_seastore, test_obj7.coll, keys);
      kvs = test_obj7.get_omaps(*sharded_seastore, test_obj7.coll, start);
      EXPECT_EQ(kvs.size(), 1);
    }

    auto kvs = test_obj.get_omaps(*sharded_seastore, test_obj.coll, std::string());
    EXPECT_EQ(kvs.size(), test_obj.omap.size());

    std::string str_for_del = "_biginfo";
    test_obj2.rm_omap(*sharded_seastore, test_obj2.coll, str_for_del);
    auto kvs2 = test_obj2.get_omaps(*sharded_seastore, test_obj2.coll, str_for_del);
    for (auto p : kvs2) {
      EXPECT_NE(p.first, str_for_del);
    }

    str_for_del = "_epoch";
    test_obj2.rm_omap(*sharded_seastore, test_obj2.coll, str_for_del);
    kvs2 = test_obj2.get_omaps(*sharded_seastore, test_obj2.coll, str_for_del);
    for (auto p : kvs2) {
      EXPECT_NE(p.first, str_for_del);
    }

    str_for_del = *(key_for_test_obj3.rbegin());
    test_obj3.rm_omap(*sharded_seastore, test_obj3.coll, str_for_del);
    auto kvs3 = test_obj3.get_omaps(*sharded_seastore, test_obj3.coll,  str_for_del);
    for (auto p : kvs3) {
      EXPECT_NE(p.first, str_for_del);
    }

    auto it = std::next(key_for_test_obj.begin(), 2);
    auto target_value = *it;  
    kvs = test_obj.get_omaps(*sharded_seastore, test_obj.coll, target_value,
      ObjectStore::omap_iter_seek_t::UPPER_BOUND);
    EXPECT_EQ(kvs.size(), test_obj.omap.size() - 3);
    kvs = test_obj.get_omaps(*sharded_seastore, test_obj.coll, "",
      ObjectStore::omap_iter_seek_t::UPPER_BOUND);
    EXPECT_EQ(kvs.size(), test_obj.omap.size());
    test_obj.rm_omap_range(*sharded_seastore, test_obj.coll, std::string(), target_value);
    kvs = test_obj.get_omaps(*sharded_seastore, test_obj.coll,  std::string());
    EXPECT_EQ(kvs.size(), log_count - 3);

    auto rit = std::next(key_for_test_obj.rbegin(), 2);
    target_value = *rit;  
    test_obj.rm_omap_range(*sharded_seastore, std::string(), target_value);
    kvs = test_obj.get_omaps(*sharded_seastore, test_obj.coll, std::string());
    EXPECT_EQ(kvs.size(), 2);
    test_obj.rm_omap_range(*sharded_seastore, test_obj.coll, std::string(), to_remove);
    kvs = test_obj.get_omaps(*sharded_seastore, test_obj.coll, std::string());
    EXPECT_EQ(kvs.size(), test_obj.omap.size());

    // for test_obj5
    auto orig_st = get_stat();
    std::string del_key = generate_key(epoch, version);
    test_obj5.rm_omap_range(*sharded_seastore, obj5_from_remove, del_key);
    kvs = test_obj5.get_omaps(*sharded_seastore, test_obj5.coll, std::string());
    EXPECT_EQ(kvs.size(), test_obj5.omap.size());
    test_obj5.rm_omap_range(*sharded_seastore, test_obj5.coll, std::string("dup_" + obj5_from_remove),
      std::string("dup_" + del_key));
    kvs = test_obj5.get_omaps(*sharded_seastore, std::string());
    EXPECT_EQ(kvs.size(), test_obj5.omap.size());
    test_obj5.check_omap_key(*sharded_seastore, test_obj5.coll, "_info");
    test_obj5.check_omap_key(*sharded_seastore, test_obj5.coll, "_fastinfo");
    test_obj5.rm_omap(*sharded_seastore, test_obj5.coll, "_info");
    test_obj5.rm_omap(*sharded_seastore, test_obj5.coll, "_fastinfo");
    kvs = test_obj5.get_omaps(*sharded_seastore, std::string());

    EXPECT_EQ(kvs.size(), test_obj5.omap.size());
    auto st = get_stat();
    EXPECT_LE(orig_st.available, st.available);

    // for test_obj6
    kvs = test_obj6.get_omaps(*sharded_seastore, test_obj6.coll, std::string());
    EXPECT_EQ(kvs.size(), test_obj6.omap.size());
    test_obj6.rm_omap_range(*sharded_seastore, test_obj6.coll, std::string("test" + std::to_string(0)),
      std::string("test" + std::to_string(crimson::os::seastore::log_manager::BATCH_CREATE_SIZE - 1)));
    kvs = test_obj6.get_omaps(*sharded_seastore, test_obj6.coll, std::string());
    EXPECT_EQ(kvs.size(), test_obj6.omap.size());
    test_obj5.rm_omap(*sharded_seastore, test_obj5.coll, "_fastinfo");
    kvs = test_obj6.get_omaps(*sharded_seastore, test_obj6.coll, std::string());
    EXPECT_EQ(kvs.size(), test_obj6.omap.size());
    test_obj5.rm_omap_range(*sharded_seastore, test_obj5.coll, std::string("dup_" + obj6_from_remove),
      std::string("dup_" + obj6_to_remove));
    kvs = test_obj6.get_omaps(*sharded_seastore, test_obj6.coll, std::string());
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
      test_obj.check_omap_key(*sharded_seastore, test_obj.coll, key);
      test_obj.rm_omap_range(*sharded_seastore, test_obj.coll, key, key);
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
    auto &test_obj = get_pgmeta_object(0);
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

TEST_P(seastore_test_t, pglog_rm_many_missing_keys_mixed)
{
  run_async([this] {
    auto &test_obj = get_pgmeta_object(0);
    test_obj.touch(*sharded_seastore);
    test_obj.set_log_object(*sharded_seastore);

    constexpr int key_count = 4096;
    constexpr int batch_size = 128;
    constexpr int value_size = 240;

    auto make_key = [](int i) {
      auto number = std::to_string(i);
      return std::string(
        "missing/0000000000000003."
        "EAABB304E.head.object_") +
        std::string(4 - number.size(), '0') +
        number;
    };

    bufferlist value;
    value.append(std::string(value_size, 'v'));

    // 1. Build a long LogNode chain.
    //
    // Insert 4096 entries across multiple transactions.
    // Each entry has a 240-byte value, forcing the LOG
    // implementation to allocate many LogNodes.
    for (int base = 0; base < key_count; base += batch_size) {
      std::map<std::string, bufferlist> kvs;

      for (int i = base;
           i < base + batch_size && i < key_count;
           ++i) {
        kvs.emplace(make_key(i), value);
      }

      CTransaction t;
      test_obj.set_omaps(t, std::move(kvs));
      do_transaction(std::move(t));
    }

    // Force pending inserts to flush before deletion.
    // This ensures that the delete operation must walk
    // an already populated LogNode chain.
    auto kvs = test_obj.get_omaps(
      *sharded_seastore, std::string());

    ASSERT_EQ(kvs.size(), static_cast<size_t>(key_count));
    ASSERT_EQ(kvs.size(), test_obj.omap.size());

    // 2. Build a large set of non-contiguous keys.
    //
    // Remove 3 out of every 4 keys:
    //
    //   delete: 0, 1, 2
    //   keep:   3
    //   delete: 4, 5, 6
    //   keep:   7
    //
    // Total:
    //   3072 deleted
    //   1024 retained
    std::set<std::string> to_remove;

    for (int i = 0; i < key_count; ++i) {
      if (i % 4 != 3) {
        to_remove.insert(make_key(i));
      }
    }

    ASSERT_EQ(to_remove.size(), 3072u);

    // Non-contiguous missing/ keys must not be treated
    // as a single continuous pg-log range.
    ASSERT_FALSE(
      crimson::os::seastore::log_manager::
        is_continuous_fixed_width(to_remove));

    // 3. Exercise the mixed DELETE/INSERT path.
    //
    // Both operations are issued in ONE transaction:
    //
    //   DELETE 3072 missing/ keys
    //   INSERT missing/...0000 again
    //
    // merge_deltas() must flush the collected DELETE
    // keys before applying the INSERT.
    bufferlist updated_value;
    updated_value.append(std::string("reinserted"));

    {
      CTransaction t;

      // Exactly one omap_rmkeys operation.
      test_obj.rm_omaps(t, to_remove);

      // Reinsert a key deleted above.
      test_obj.set_omap(
        t, make_key(0), updated_value);

      do_transaction(std::move(t));
    }

    // 4. Force deferred deltas to flush and read back.
    kvs = test_obj.get_omaps(
      *sharded_seastore, std::string());

    // Expected:
    //   1024 surviving original keys
    //      1 reinserted key
    //   --------------------------
    //   1025 total
    ASSERT_EQ(kvs.size(), 1025u);
    ASSERT_EQ(kvs.size(), test_obj.omap.size());

    // 5. Check every key and its value.
    for (int i = 0; i < key_count; ++i) {
      const auto key = make_key(i);
      auto it = kvs.find(key);

      if (i == 0) {
        // DELETE followed by INSERT: new value wins.
        ASSERT_NE(it, kvs.end()) << key;
        EXPECT_EQ(it->second, updated_value);
      } else if (i % 4 == 3) {
        // Retained keys must have their original values.
        ASSERT_NE(it, kvs.end()) << key;
        EXPECT_EQ(it->second, value);
      } else {
        // Every deleted key must be absent.
        EXPECT_EQ(it, kvs.end())
          << "key not removed: " << key;
      }
    }

    // 6. Check the entire OMAP against the expected map.
    for (const auto &[key, expected] : test_obj.omap) {
      auto it = kvs.find(key);
      ASSERT_NE(it, kvs.end()) << key;
      EXPECT_EQ(it->second, expected);
    }
  });
}


TEST_P(seastore_test_t, pglog_replay_pending_deltas)
{
  run_async([this] {
    auto &test_obj = get_pgmeta_object(0);
    test_obj.touch(*sharded_seastore);
    test_obj.set_log_object(*sharded_seastore);

    auto make_value = [](const std::string& str) {
      bufferlist bl;
      bl.append(str);
      return bl;
    };

    auto restart_store = [this, &test_obj] {
      // Release collection references before restarting.
      test_obj.coll.reset();
      coll.reset();

      restart();

      // Reopen the existing collection after mount.
      coll = sharded_seastore->open_collection(
        coll_name).get();
      ASSERT_TRUE(coll);
      test_obj.coll = coll;
    };

    auto check_lognode = [this, &test_obj] {
      auto kvs = test_obj.get_omaps(
        *sharded_seastore, std::string());

      EXPECT_EQ(kvs, test_obj.omap);
    };

    // 1. Replay pending INSERT and DELETE.
    //
    // Flush the initial key to the LogNode first.
    test_obj.set_omap(
      *sharded_seastore,
      "missing/base",
      make_value("base"));

    check_lognode();

    // Leave these operations pending before restart.
    test_obj.set_omap(
      *sharded_seastore,
      "missing/pending",
      make_value("pending"));

    test_obj.rm_omap(
      *sharded_seastore,
      "missing/base");

    restart_store();
    check_lognode();

    // 2. Replay CLEAR.
    //
    // The INSERT before CLEAR must not reappear.
    test_obj.set_omap(
      *sharded_seastore,
      "missing/old",
      make_value("old"));

    {
      CTransaction t;
      t.omap_clear(test_obj.cid, test_obj.oid);
      do_transaction(std::move(t));
      test_obj.omap.clear();
    }

    test_obj.set_omap(
      *sharded_seastore,
      "missing/new",
      make_value("new"));

    restart_store();
    check_lognode();

    // 3. Replay after a partial flush.
    //
    // Flush an earlier update first, then leave
    // a later update pending before restart.
    test_obj.set_omap(
      *sharded_seastore,
      "missing/flushed",
      make_value("flushed"));

    check_lognode();

    test_obj.set_omap(
      *sharded_seastore,
      "missing/unflushed",
      make_value("unflushed"));

    restart_store();
    check_lognode();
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
