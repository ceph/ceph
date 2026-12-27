// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <array>
#include <map>
#include <optional>
#include <set>
#include <string>

#include "gtest/gtest.h"

#include "crimson/osd/attr_cache_update.h"

using crimson::osd::attr_map_t;
using crimson::osd::omap_header_t;
using crimson::osd::tracked_attrs_t;
using crimson::osd::pending_meta_attrs_t;
using crimson::osd::update_attr_cache;
using crimson::osd::update_attr_cache_meta;

namespace {

ceph::bufferlist bl_of(const std::string& s)
{
  ceph::bufferlist bl;
  bl.append(s);
  return bl;
}

attr_map_t attrs_of(
  std::initializer_list<std::pair<const std::string, std::string>> kv)
{
  attr_map_t attrs;
  for (const auto& [k, v] : kv) {
    attrs[k] = bl_of(v);
  }
  return attrs;
}

// compares the names and the contents of the values
void expect_attrs(const attr_map_t& expected, const attr_map_t& actual)
{
  ASSERT_EQ(expected.size(), actual.size());
  for (const auto& [name, val] : expected) {
    auto it = actual.find(name);
    ASSERT_NE(it, actual.end()) << "missing " << name;
    EXPECT_TRUE(val.contents_equal(it->second)) << "value of " << name;
  }
}

// compares the omap header, or that it is unknown (std::nullopt)
void expect_header(const std::optional<std::string>& expected,
                   const omap_header_t& actual)
{
  ASSERT_EQ(expected.has_value(), actual.has_value());
  if (expected) {
    EXPECT_TRUE(bl_of(*expected).contents_equal(*actual));
  }
}

struct AttrCacheUpdate : public ::testing::Test {
  const coll_t cid{spg_t{pg_t{1, 1}}};
  const hobject_t head{object_t{"obj"}, "", CEPH_NOSNAP, 1, 1, ""};
  const hobject_t clone{object_t{"obj"}, "", 4, 1, 1, ""};
  const hobject_t other{object_t{"other"}, "", CEPH_NOSNAP, 2, 1, ""};
  attr_map_t head_attrs;
  attr_map_t clone_attrs;
  omap_header_t head_header;
  omap_header_t clone_header;

  ghobject_t g(const hobject_t& o) const {
    return ghobject_t{o};
  }

  // Transaction::setattr() takes a non-const bufferlist
  void setattr(ceph::os::Transaction& t, const hobject_t& o,
               const std::string& name, const std::string& value) {
    ceph::bufferlist bl = bl_of(value);
    t.setattr(cid, g(o), name.c_str(), bl);
  }

  // tracks the head and the clone, not other
  void apply(ceph::os::Transaction& t) {
    std::array<tracked_attrs_t, 2> objs{
      tracked_attrs_t{&head, &head_attrs, &head_header},
      tracked_attrs_t{&clone, &clone_attrs, &clone_header}};
    update_attr_cache(t, objs);
  }
};

} // anonymous namespace

TEST_F(AttrCacheUpdate, SetattrAndRmattr)
{
  head_attrs = attrs_of({{"_a", "1"}, {"_b", "2"}});
  ceph::os::Transaction t;
  setattr(t, head, "_a", "10");
  setattr(t, head, "_c", "3");
  t.rmattr(cid, g(head), "_b");
  apply(t);
  expect_attrs(attrs_of({{"_a", "10"}, {"_c", "3"}}), head_attrs);
}

TEST_F(AttrCacheUpdate, SetattrsMerges)
{
  head_attrs = attrs_of({{"_a", "1"}, {"_b", "2"}});
  ceph::os::Transaction t;
  std::map<std::string, ceph::bufferlist, std::less<>> aset;
  aset["_b"] = bl_of("20");
  aset["_c"] = bl_of("3");
  t.setattrs(cid, g(head), aset);
  apply(t);
  expect_attrs(attrs_of({{"_a", "1"}, {"_b", "20"}, {"_c", "3"}}), head_attrs);
}

TEST_F(AttrCacheUpdate, RmattrsAndRemoveClear)
{
  head_attrs = attrs_of({{"_a", "1"}});
  clone_attrs = attrs_of({{"_a", "1"}});
  ceph::os::Transaction t;
  t.rmattrs(cid, g(head));
  t.remove(cid, g(clone));
  apply(t);
  EXPECT_TRUE(head_attrs.empty());
  EXPECT_TRUE(clone_attrs.empty());
}

// as RGW does: DELETE, CREATE, then new xattrs
TEST_F(AttrCacheUpdate, RemoveCreateSetattr)
{
  head_attrs = attrs_of({{"_", "oi"}, {"_old", "x"}});
  ceph::os::Transaction t;
  t.remove(cid, g(head));
  t.create(cid, g(head));
  setattr(t, head, "_", "oi2");
  setattr(t, head, "_new", "y");
  apply(t);
  expect_attrs(attrs_of({{"_", "oi2"}, {"_new", "y"}}), head_attrs);
}

// as a write after a snapshot does: the clone gets the xattrs from before
// the write, without the snapset, and the head gets the new value
TEST_F(AttrCacheUpdate, CloneBeforeWrite)
{
  head_attrs = attrs_of({{"_", "oi"}, {"snapset", "ss"}, {"_key", "v1"}});
  clone_attrs = attrs_of({{"_stale", "z"}});
  ceph::os::Transaction t;
  t.clone(cid, g(head), g(clone));
  t.rmattr(cid, g(clone), "snapset");
  setattr(t, head, "_key", "v2");
  setattr(t, clone, "_", "clone-oi");
  apply(t);
  expect_attrs(attrs_of({{"_", "oi"}, {"snapset", "ss"}, {"_key", "v2"}}),
	       head_attrs);
  expect_attrs(attrs_of({{"_", "clone-oi"}, {"_key", "v1"}}), clone_attrs);
}

// as ROLLBACK does: remove the head, then clone the snapshot to the head
TEST_F(AttrCacheUpdate, RollbackFromClone)
{
  head_attrs = attrs_of({{"_", "oi"}, {"_key", "v2"}});
  clone_attrs = attrs_of({{"_", "clone-oi"}, {"_key", "v1"}});
  ceph::os::Transaction t;
  t.remove(cid, g(head));
  t.clone(cid, g(clone), g(head));
  apply(t);
  expect_attrs(attrs_of({{"_", "clone-oi"}, {"_key", "v1"}}), head_attrs);
  expect_attrs(attrs_of({{"_", "clone-oi"}, {"_key", "v1"}}), clone_attrs);
}

TEST_F(AttrCacheUpdate, UntrackedObjectIsIgnored)
{
  head_attrs = attrs_of({{"_a", "1"}});
  ceph::os::Transaction t;
  setattr(t, other, "_a", "x");
  t.remove(cid, g(other));
  // a clone from a tracked object to an untracked one
  t.clone(cid, g(head), g(other));
  apply(t);
  expect_attrs(attrs_of({{"_a", "1"}}), head_attrs);
}

// Every op must decode exactly its own data, or the ops after it read the
// wrong data. Put an xattr op after each op that has data.
TEST_F(AttrCacheUpdate, DataOpsKeepDecodingInStep)
{
  ceph::os::Transaction t;
  const auto marker = [&](int n) {
    setattr(t, head, "_m" + std::to_string(n), std::to_string(n));
  };
  // a write larger than a page, to use the aligned data buffer too
  ceph::bufferlist big;
  big.append(std::string(3 * CEPH_PAGE_SIZE + 123, 'w'));
  t.write(cid, g(head), 17, big.length(), big);
  marker(1);
  ceph::bufferlist small = bl_of("small");
  t.write(cid, g(other), 0, small.length(), small);
  marker(2);
  std::map<std::string, ceph::bufferlist> keys;
  keys["k1"] = bl_of("v1");
  keys["k2"] = bl_of("v2");
  t.omap_setkeys(cid, g(head), keys);
  marker(3);
  std::set<std::string> rm_keys{"k1"};
  t.omap_rmkeys(cid, g(head), rm_keys);
  marker(4);
  t.omap_rmkeyrange(cid, g(head), "a", "z");
  marker(5);
  t.omap_setheader(cid, g(head), bl_of("header"));
  marker(6);
  t.collection_hint(cid, 1, bl_of("hint"));
  marker(7);
  t.zero(cid, g(head), 0, 4);
  t.truncate(cid, g(head), 8);
  t.touch(cid, g(other));
  t.omap_clear(cid, g(other));
  t.set_alloc_hint(cid, g(head), 4096, 4096, 0);
  t.clone_range(cid, g(head), g(other), 0, 4, 0);
  t.nop();
  marker(8);
  apply(t);
  expect_attrs(attrs_of({{"_m1", "1"}, {"_m2", "2"}, {"_m3", "3"},
                         {"_m4", "4"}, {"_m5", "5"}, {"_m6", "6"},
                         {"_m7", "7"}, {"_m8", "8"}}),
               head_attrs);
  expect_header("header", head_header);
}

TEST_F(AttrCacheUpdate, OmapSetheader)
{
  ceph::os::Transaction t;
  t.omap_setheader(cid, g(head), bl_of("h1"));
  apply(t);
  expect_header("h1", head_header);

  ceph::os::Transaction t2;
  t2.omap_setheader(cid, g(head), bl_of("h2"));
  t2.omap_setheader(cid, g(head), bl_of("h3"));
  apply(t2);
  expect_header("h3", head_header);
}

// OMAP_CLEAR and REMOVE leave no omap header, on all stores
TEST_F(AttrCacheUpdate, OmapClearAndRemoveEmptyHeader)
{
  head_header = bl_of("h");
  clone_header = bl_of("h");
  ceph::os::Transaction t;
  t.omap_clear(cid, g(head));
  t.remove(cid, g(clone));
  apply(t);
  expect_header("", head_header);
  expect_header("", clone_header);
}

// SeaStore keeps the omap header with the xattrs, so RMATTRS removes it
// there, but not on the other stores
TEST_F(AttrCacheUpdate, RmattrsMakesHeaderUnknown)
{
  head_header = bl_of("h");
  ceph::os::Transaction t;
  t.rmattrs(cid, g(head));
  apply(t);
  expect_header(std::nullopt, head_header);
}

// the ops on omap keys, data and xattrs do not change the omap header
TEST_F(AttrCacheUpdate, OtherOpsKeepHeader)
{
  head_header = bl_of("h");
  ceph::os::Transaction t;
  std::map<std::string, ceph::bufferlist> keys;
  keys["k1"] = bl_of("v1");
  t.omap_setkeys(cid, g(head), keys);
  std::set<std::string> rm_keys{"k1"};
  t.omap_rmkeys(cid, g(head), rm_keys);
  t.omap_rmkeyrange(cid, g(head), "a", "z");
  ceph::bufferlist data = bl_of("data");
  t.write(cid, g(head), 0, data.length(), data);
  t.truncate(cid, g(head), 0);
  setattr(t, head, "_a", "1");
  t.rmattr(cid, g(head), "_a");
  apply(t);
  expect_header("h", head_header);
}

// as RGW does: DELETE, CREATE, then a new omap header
TEST_F(AttrCacheUpdate, RemoveCreateSetheader)
{
  head_header = bl_of("old");
  ceph::os::Transaction t;
  t.remove(cid, g(head));
  t.create(cid, g(head));
  t.omap_setheader(cid, g(head), bl_of("new"));
  apply(t);
  expect_header("new", head_header);
}

// as a write after a snapshot does: the clone gets the omap header from
// before the write
TEST_F(AttrCacheUpdate, CloneCopiesHeaderBeforeWrite)
{
  head_header = bl_of("h1");
  clone_header = bl_of("stale");
  ceph::os::Transaction t;
  t.clone(cid, g(head), g(clone));
  t.omap_setheader(cid, g(head), bl_of("h2"));
  apply(t);
  expect_header("h2", head_header);
  expect_header("h1", clone_header);
}

TEST_F(AttrCacheUpdate, CloneOfUnknownHeaderIsUnknown)
{
  clone_header = bl_of("stale");
  ceph::os::Transaction t;
  t.clone(cid, g(head), g(clone));
  apply(t);
  expect_header(std::nullopt, head_header);
  expect_header(std::nullopt, clone_header);
}

// as ROLLBACK does: remove the head, then clone the snapshot to the head
TEST_F(AttrCacheUpdate, RollbackFromCloneHeader)
{
  head_header = bl_of("h2");
  clone_header = bl_of("h1");
  ceph::os::Transaction t;
  t.remove(cid, g(head));
  t.clone(cid, g(clone), g(head));
  apply(t);
  expect_header("h1", head_header);
  expect_header("h1", clone_header);
}

TEST_F(AttrCacheUpdate, UntrackedHeaderIsIgnored)
{
  head_header = bl_of("h");
  ceph::os::Transaction t;
  t.omap_setheader(cid, g(other), bl_of("x"));
  t.omap_clear(cid, g(other));
  t.remove(cid, g(other));
  apply(t);
  expect_header("h", head_header);

  // the object is tracked, but not its omap header (as on EC pools)
  ceph::os::Transaction t2;
  t2.omap_setheader(cid, g(head), bl_of("x"));
  t2.omap_clear(cid, g(head));
  setattr(t2, head, "_a", "1");
  t2.clone(cid, g(head), g(clone));
  t2.remove(cid, g(head));
  std::array<tracked_attrs_t, 2> objs{
    tracked_attrs_t{&head, &head_attrs},
    tracked_attrs_t{&clone, &clone_attrs}};
  update_attr_cache(t2, objs);
  expect_header("h", head_header);
  expect_attrs(attrs_of({{"_a", "1"}}), clone_attrs);
  EXPECT_TRUE(head_attrs.empty());
}

// collection_move() emits OP_COLL_ADD and OP_COLL_REMOVE, which have no
// dest_oid. Their dest_oid is 0, which here is the head: the update must
// not look at it.
TEST_F(AttrCacheUpdate, CollAddRemoveIgnoreDestOid)
{
  head_attrs = attrs_of({{"_a", "1"}});
  ceph::os::Transaction t;
  setattr(t, head, "_a", "2");  // the head gets object id 0
  const coll_t other_cid{spg_t{pg_t{2, 1}}};
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated-declarations"
  t.collection_move(other_cid, cid, g(other));
#pragma GCC diagnostic pop
  apply(t);
  expect_attrs(attrs_of({{"_a", "2"}}), head_attrs);
}

TEST_F(AttrCacheUpdate, RenameOfTempObjectIsIgnored)
{
  head_attrs = attrs_of({{"_a", "1"}});
  const hobject_t temp = other.make_temp_hobject("temp");
  ceph::os::Transaction t;
  t.touch(cid, g(temp));
  setattr(t, temp, "_a", "x");
  t.try_rename(cid, g(temp), g(other));
  t.collection_move_rename(cid, g(other), cid, g(temp));
  apply(t);
  expect_attrs(attrs_of({{"_a", "1"}}), head_attrs);
}

TEST_F(AttrCacheUpdate, CloneFromUntrackedObjectAborts)
{
  ceph::os::Transaction t;
  t.clone(cid, g(other), g(head));
  EXPECT_DEATH(apply(t), "");
}

TEST_F(AttrCacheUpdate, FastPathMetaMatchesTransactionHead)
{
  head_attrs = attrs_of({{"_", "oi1"}, {"snapset", "ss1"}, {"_user", "keep"}});
  head_header = bl_of("hdr");
  attr_map_t fast_attrs = head_attrs;

  ceph::os::Transaction t;
  t.write(cid, g(head), 0, 4, bl_of("data"));
  setattr(t, head, "_", "oi2");
  setattr(t, head, "snapset", "ss2");
  apply(t);

  pending_meta_attrs_t pending{bl_of("oi2"), bl_of("ss2")};
  update_attr_cache_meta(fast_attrs, std::move(pending));

  expect_attrs(head_attrs, fast_attrs);
  expect_header("hdr", head_header);
}

TEST_F(AttrCacheUpdate, FastPathMetaMatchesTransactionNonHead)
{
  head_attrs = attrs_of({{"_", "oi1"}, {"_user", "keep"}});
  attr_map_t fast_attrs = head_attrs;

  ceph::os::Transaction t;
  setattr(t, head, "_", "oi2");
  apply(t);

  pending_meta_attrs_t pending{bl_of("oi2"), std::nullopt};
  update_attr_cache_meta(fast_attrs, std::move(pending));

  expect_attrs(head_attrs, fast_attrs);
}

TEST_F(AttrCacheUpdate, FastPathMetaInsertsIntoEmptyCache)
{
  attr_map_t fast_attrs;
  pending_meta_attrs_t pending{bl_of("oi1"), bl_of("ss1")};
  update_attr_cache_meta(fast_attrs, std::move(pending));

  expect_attrs(attrs_of({{"_", "oi1"}, {"snapset", "ss1"}}), fast_attrs);
}

TEST_F(AttrCacheUpdate, DetachesOversizedBackingRaw)
{
  auto huge = ceph::buffer::ptr(ceph::buffer::create_page_aligned(4u << 20));
  memcpy(huge.c_str(), "val1val2hdr1", 12);

  ceph::bufferlist a1, hdr;
  a1.append(ceph::buffer::ptr(huge, 0, 4));
  hdr.append(ceph::buffer::ptr(huge, 8, 4));

  {
    ceph::os::Transaction t;
    t.setattr(cid, g(head), "_a1", a1);
    std::map<std::string, ceph::buffer::ptr, std::less<>> aset;
    aset["_a2"] = ceph::buffer::ptr(huge, 4, 4);
    t.setattrs(cid, g(head), aset);
    t.omap_setheader(cid, g(head), hdr);
    t.clone(cid, g(head), g(clone));
    a1.clear();
    aset.clear();
    hdr.clear();
    apply(t);
  }

  // Transaction and temporary bufferlists are gone; obc->attr_cache and
  // omap_header (including cloned copies) must have detached from the 4 MiB raw.
  EXPECT_EQ(huge.raw_nref(), 1);
  expect_attrs(attrs_of({{"_a1", "val1"}, {"_a2", "val2"}}), head_attrs);
  expect_attrs(attrs_of({{"_a1", "val1"}, {"_a2", "val2"}}), clone_attrs);
  expect_header("hdr1", head_header);
  expect_header("hdr1", clone_header);
}

TEST_F(AttrCacheUpdate, DetachOversizedAttrBufferBoundaries)
{
  // 1. Tight buffer (raw_bytes <= len + 4096) must NOT be needlessly copied.
  {
    auto tight = ceph::buffer::ptr(ceph::buffer::create(4100));
    memset(tight.c_str(), 't', tight.length());
    ceph::bufferlist bl;
    bl.append(ceph::buffer::ptr(tight, 0, 4)); // raw=4100 == len(4) + 4096
    const char* orig_raw = tight.raw_c_str();
    crimson::osd::detach_oversized_attr_buffer(bl);
    EXPECT_EQ(tight.raw_nref(), 2);
    EXPECT_EQ(bl.front().raw_c_str(), orig_raw);
    EXPECT_EQ(bl.to_str(), "tttt");
  }

  // 2. One byte past threshold (raw_bytes == len + 4097) MUST detach.
  {
    auto over = ceph::buffer::ptr(ceph::buffer::create(4101));
    memset(over.c_str(), 'o', over.length());
    ceph::bufferlist bl;
    bl.append(ceph::buffer::ptr(over, 0, 4)); // raw=4101 == len(4) + 4097
    crimson::osd::detach_oversized_attr_buffer(bl);
    EXPECT_EQ(over.raw_nref(), 1);
    EXPECT_EQ(bl.to_str(), "oooo");
  }

  // 3. Multi-bufferlist whose combined raw_bytes exceed len + 4096 MUST detach.
  {
    auto r1 = ceph::buffer::ptr(ceph::buffer::create(4096));
    auto r2 = ceph::buffer::ptr(ceph::buffer::create(4096));
    memcpy(r1.c_str(), "abc", 3);
    memcpy(r2.c_str(), "def", 3);
    ceph::bufferlist bl;
    bl.append(ceph::buffer::ptr(r1, 0, 3));
    bl.append(ceph::buffer::ptr(r2, 0, 3)); // raw=8192 > len(6) + 4096
    crimson::osd::detach_oversized_attr_buffer(bl);
    EXPECT_EQ(r1.raw_nref(), 1);
    EXPECT_EQ(r2.raw_nref(), 1);
    EXPECT_EQ(bl.to_str(), "abcdef");
  }

  // 4. Zero-length slice referencing an oversized raw MUST clear and detach.
  {
    auto huge = ceph::buffer::ptr(ceph::buffer::create_page_aligned(1u << 20));
    ceph::bufferlist bl;
    bl.push_back(ceph::buffer::ptr_node::create(ceph::buffer::ptr(huge, 0, 0)));
    ASSERT_EQ(bl.length(), 0u);
    ASSERT_EQ(bl.get_num_buffers(), 1u);
    ASSERT_EQ(huge.raw_nref(), 2);
    crimson::osd::detach_oversized_attr_buffer(bl);
    EXPECT_EQ(huge.raw_nref(), 1);
    EXPECT_EQ(bl.length(), 0u);
    EXPECT_EQ(bl.get_num_buffers(), 0u);
  }
}
