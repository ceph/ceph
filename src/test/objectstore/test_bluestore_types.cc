// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"
#include "gtest/gtest.h"
#include "include/stringify.h"
#include "common/ceph_time.h"
#include "os/bluestore/BlueStore.h"
#include "onode_cache_fixture.h"
#include "os/bluestore/BlueStore_objects.h"
#include "os/bluestore/BlueStore_components.h"
#include "os/bluestore/BlueStore_inlines.h"
#include "os/bluestore/simple_bitmap.h"
#include "os/bluestore/AvlAllocator.h" // for range_seg_t, FIXME: remove?
#include "common/ceph_argparse.h"
#include "global/global_init.h"
#include "global/global_context.h"
#include "perfglue/heap_profiler.h"
#include "os/bluestore/Writer.h"
#include "common/pretty_binary.h"
#include "test/sanitized_bench.h"
#include <bitset>
#include <iomanip>  // for std::setfill, std::setw
#include <sstream>
#include <boost/random/mersenne_twister.hpp>
#include <boost/random/uniform_int.hpp>

typedef boost::mt11213b generator_type;

#define _STR(x) #x
#define STRINGIFY(x) _STR(x)

using namespace std;

TEST(bluestore, sizeof) {
#define P(t) cout << STRINGIFY(t) << "\t" << sizeof(t) << std::endl
  P(BlueStore::Onode);
  P(BlueStore::Extent);
  P(BlueStore::Blob);
  P(BlueStore::SharedBlob);
  P(BlueStore::ExtentMap);
  P(bluestore::extent_map_t);
  P(bluestore::blob_map_t);
  P(BlueStore::BufferSpace);
  P(BlueStore::Buffer);
  P(bluestore_onode_t);
  P(bluestore_blob_t);
  P(PExtentVector);
  P(ghobject_t);
  P(bluestore_shared_blob_t);
  P(bluestore_extent_ref_map_t);
  P(bluestore_extent_ref_map_t::record_t);
  P(bluestore_blob_use_tracker_t);
  P(std::atomic_int);
  P(BlueStore::SharedBlobRef);
  P(boost::intrusive::set_base_hook<>);
  P(boost::intrusive::unordered_set_base_hook<>);
  P(bufferlist);
  P(bufferptr);
  P(range_seg_t);
  P(sb_info_t);
  P(SimpleBitmap);
  cout << "map<uint64_t,uint64_t>\t" << sizeof(map<uint64_t, uint64_t>)
       << std::endl;
  cout << "map<char,char>\t" << sizeof(map<char, char>) << std::endl;
}

// Note: Reusable for future bit-flip fuzzing.
static void expect_decode_tolerated(std::function<void()> decode,
                                    bool expect_thrown = false) {
  bool threw_buffer_error = false, escaped_std = false;
  try {
    bluestore_decode::throwing_guard g;
    decode();
  } catch (const ceph::buffer::error&) { threw_buffer_error = true; }
    catch (const std::bad_alloc&)      { escaped_std = true; }
    catch (const std::length_error&)   { escaped_std = true; }
    EXPECT_FALSE(escaped_std)
      << "corrupt decode escaped as a std:: allocation exception (uncaught OOM)";
  if (expect_thrown) {
    EXPECT_TRUE(threw_buffer_error) << "expected the guard to reject this input";
  }
}

TEST(bluestore_blob_use_tracker_t, decode_bogus_au_count_throws_buffer_error) {
  bufferlist bl;
  { auto app = bl.get_contiguous_appender(16);
    denc_varint((uint32_t)0x1000, app);        // au_size != 0 -> array branch
    denc_varint((uint32_t)0xffffffff, app); }  // num_au straight from disk
  bluestore_blob_use_tracker_t t;
  expect_decode_tolerated([&]{ auto p = bl.front().begin_deep(); t.decode(p); }, true);
}

TEST(PExtentVector, decode_bogus_extent_count_throws_buffer_error) {
  bufferlist bl;
  { auto app = bl.get_contiguous_appender(8);
    denc_varint((uint32_t)0xffffffff, app); }  // no payload
  PExtentVector v;
  expect_decode_tolerated([&]{ auto p = bl.front().begin_deep(); denc(v, p); }, true);
}

void dump_mempools() {
  ostringstream ostr;
  auto f =
      Formatter::create_unique("json-pretty", "json-pretty", "json-pretty");
  ostr << "Mempools: ";
  f->open_object_section("mempools");
  mempool::dump(f.get());
  f->close_section();
  f->flush(ostr);
  cout << ostr.str() << std::endl;
}
/*void get_mempool_stats(uint64_t* total_bytes, uint64_t* total_items)
{
  uint64_t meta_allocated = mempool::bluestore_cache_meta::allocated_bytes();
  uint64_t onode_allocated = mempool::bluestore_cache_onode::allocated_bytes();
  uint64_t other_allocated = mempool::bluestore_cache_other::allocated_bytes();

  uint64_t meta_items = mempool::bluestore_cache_meta::allocated_items();
  uint64_t onode_items = mempool::bluestore_cache_onode::allocated_items();
  uint64_t other_items = mempool::bluestore_cache_other::allocated_items();
  cout << "meta(" << meta_allocated << "/" << meta_items
       << ") onode(" << onode_allocated << "/" << onode_items
       << ") other(" << other_allocated << "/" << other_items
       << ")" << std::endl;
  *total_bytes = meta_allocated + onode_allocated + other_allocated;
  *total_items = onode_items;
}*/

TEST(sb_info_space_efficient_map_t, basic) {
  sb_info_space_efficient_map_t sb_info;
  const size_t num_shared = 1000;
  for (size_t i = 0; i < num_shared; i += 2) {
    auto &sbi = sb_info.add_maybe_stray(i);
    sbi.pool_id = i;
  }
  ASSERT_TRUE(sb_info.find(0) != sb_info.end());
  ASSERT_TRUE(sb_info.find(1) == sb_info.end());
  ASSERT_TRUE(sb_info.find(2) != sb_info.end());
  ASSERT_TRUE(sb_info.find(4)->pool_id == 4);
  ASSERT_TRUE(sb_info.find(num_shared) == sb_info.end());

  // ordered insertion
  sb_info.add_or_adopt(num_shared).pool_id = num_shared;
  ASSERT_TRUE(sb_info.find(num_shared) != sb_info.end());
  ASSERT_TRUE(sb_info.find(num_shared)->pool_id == num_shared);

  // out of order insertion
  sb_info.add_or_adopt(1).pool_id = 1;
  ASSERT_TRUE(sb_info.find(1) != sb_info.end());
  ASSERT_TRUE(sb_info.find(1)->pool_id == 1);

  // ordered insertion
  sb_info.add_maybe_stray(num_shared + 1).pool_id = num_shared + 1;
  ASSERT_TRUE(sb_info.find(num_shared + 1) != sb_info.end());
  ASSERT_TRUE(sb_info.find(num_shared + 1)->pool_id == num_shared + 1);

  // out of order insertion
  sb_info.add_maybe_stray(105).pool_id = 105;
  ASSERT_TRUE(sb_info.find(105) != sb_info.end());
  ASSERT_TRUE(sb_info.find(105)->pool_id == 105);
}

TEST(sb_info_space_efficient_map_t, size) {
  const size_t num_shared = 10000000;
  sb_info_space_efficient_map_t sb_info;

  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};

  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());

  for (size_t i = 0; i < num_shared; i++) {
    auto &sbi = sb_info.add_or_adopt(i);
    // primarily to silent the 'unused' warning
    ceph_assert(sbi.pool_id == sb_info_t::INVALID_POOL_ID);
  }
  dump_mempools();
}

// Collection::split_cache() moves cached buffers to the new collection's
// shard with _move(). The moved bytes must then be counted in the
// destination shard's age bins, not in the source shard's.
TEST(BufferCacheShard, move_rebins) {
  BlueStore store(g_ceph_context, "", 4096);
  for (auto type : {"lru", "2q"}) {
    std::unique_ptr<BlueStore::BufferCacheShard> src{
        BlueStore::BufferCacheShard::create(&store, type, NULL)};
    std::unique_ptr<BlueStore::BufferCacheShard> dst{
        BlueStore::BufferCacheShard::create(&store, type, NULL)};
    bufferlist bl;
    bl.append_zero(4096);
    auto b = std::make_unique<BlueStore::Buffer>(
        nullptr, BlueStore::Buffer::STATE_CLEAN, nullptr, 0, bl);

    std::scoped_lock l{src->lock, dst->lock};
    src->_add(b.get(), 1, nullptr);
    ASSERT_EQ(4096u, src->sum_bins(0, src->get_bin_count()))
      << type << ": _add() does not count the buffer in the age bins";

    dst->_move(src.get(), b.get());
    EXPECT_EQ(0u, src->_get_bytes())
      << type << ": source shard still counts the buffer bytes";
    EXPECT_EQ(4096u, dst->_get_bytes())
      << type << ": destination shard does not count the buffer bytes";
    EXPECT_EQ(0u, src->sum_bins(0, src->get_bin_count()))
      << type << ": source age bins still count the buffer";
    EXPECT_EQ(4096u, dst->sum_bins(0, dst->get_bin_count()))
      << type << ": destination age bins do not count the buffer";

    dst->_rm(b.get());
    EXPECT_EQ(0u, dst->sum_bins(0, dst->get_bin_count()))
      << type << ": age bins still count the removed buffer";
  }
}

TEST(bluestore_extent_ref_map_t, add) {
  bluestore_extent_ref_map_t m;
  m.get(10, 10);
  ASSERT_EQ(1u, m.ref_map.size());
  cout << m << std::endl;
  m.get(20, 10);
  cout << m << std::endl;
  ASSERT_EQ(1u, m.ref_map.size());
  ASSERT_EQ(20u, m.ref_map[10].length);
  ASSERT_EQ(1u, m.ref_map[10].refs);
  m.get(40, 10);
  cout << m << std::endl;
  ASSERT_EQ(2u, m.ref_map.size());
  m.get(30, 10);
  cout << m << std::endl;
  ASSERT_EQ(1u, m.ref_map.size());
  m.get(50, 10);
  cout << m << std::endl;
  ASSERT_EQ(1u, m.ref_map.size());
  m.get(5, 5);
  cout << m << std::endl;
  ASSERT_EQ(1u, m.ref_map.size());
}

TEST(bluestore_extent_ref_map_t, get) {
  bluestore_extent_ref_map_t m;
  m.get(00, 30);
  cout << m << std::endl;
  m.get(10, 10);
  cout << m << std::endl;
  ASSERT_EQ(3u, m.ref_map.size());
  ASSERT_EQ(10u, m.ref_map[0].length);
  ASSERT_EQ(1u, m.ref_map[0].refs);
  ASSERT_EQ(10u, m.ref_map[10].length);
  ASSERT_EQ(2u, m.ref_map[10].refs);
  ASSERT_EQ(10u, m.ref_map[20].length);
  ASSERT_EQ(1u, m.ref_map[20].refs);
  m.get(20, 5);
  cout << m << std::endl;
  ASSERT_EQ(3u, m.ref_map.size());
  ASSERT_EQ(15u, m.ref_map[10].length);
  ASSERT_EQ(2u, m.ref_map[10].refs);
  ASSERT_EQ(5u, m.ref_map[25].length);
  ASSERT_EQ(1u, m.ref_map[25].refs);
  m.get(5, 20);
  cout << m << std::endl;
  ASSERT_EQ(4u, m.ref_map.size());
  ASSERT_EQ(5u, m.ref_map[0].length);
  ASSERT_EQ(1u, m.ref_map[0].refs);
  ASSERT_EQ(5u, m.ref_map[5].length);
  ASSERT_EQ(2u, m.ref_map[5].refs);
  ASSERT_EQ(15u, m.ref_map[10].length);
  ASSERT_EQ(3u, m.ref_map[10].refs);
  ASSERT_EQ(5u, m.ref_map[25].length);
  ASSERT_EQ(1u, m.ref_map[25].refs);
  m.get(25, 3);
  cout << m << std::endl;
  ASSERT_EQ(5u, m.ref_map.size());
  ASSERT_EQ(5u, m.ref_map[0].length);
  ASSERT_EQ(1u, m.ref_map[0].refs);
  ASSERT_EQ(5u, m.ref_map[5].length);
  ASSERT_EQ(2u, m.ref_map[5].refs);
  ASSERT_EQ(15u, m.ref_map[10].length);
  ASSERT_EQ(3u, m.ref_map[10].refs);
  ASSERT_EQ(3u, m.ref_map[25].length);
  ASSERT_EQ(2u, m.ref_map[25].refs);
  ASSERT_EQ(2u, m.ref_map[28].length);
  ASSERT_EQ(1u, m.ref_map[28].refs);
}

TEST(bluestore_extent_ref_map_t, put) {
  bluestore_extent_ref_map_t m;
  PExtentVector r;
  bool maybe_unshared = false;
  m.get(10, 30);
  maybe_unshared = true;
  m.put(10, 30, &r, &maybe_unshared);
  cout << m << " " << r << " " << (int)maybe_unshared << std::endl;
  ASSERT_EQ(0u, m.ref_map.size());
  ASSERT_EQ(1u, r.size());
  ASSERT_EQ(10u, r[0].offset);
  ASSERT_EQ(30u, r[0].length);
  ASSERT_TRUE(maybe_unshared);
  r.clear();
  m.get(10, 30);
  m.get(20, 10);
  maybe_unshared = true;
  m.put(10, 30, &r, &maybe_unshared);
  cout << m << " " << r << " " << (int)maybe_unshared << std::endl;
  ASSERT_EQ(1u, m.ref_map.size());
  ASSERT_EQ(10u, m.ref_map[20].length);
  ASSERT_EQ(1u, m.ref_map[20].refs);
  ASSERT_EQ(2u, r.size());
  ASSERT_EQ(10u, r[0].offset);
  ASSERT_EQ(10u, r[0].length);
  ASSERT_EQ(30u, r[1].offset);
  ASSERT_EQ(10u, r[1].length);
  ASSERT_TRUE(maybe_unshared);
  r.clear();
  m.get(30, 10);
  m.get(30, 10);
  maybe_unshared = true;
  m.put(20, 15, &r, &maybe_unshared);
  cout << m << " " << r << " " << (int)maybe_unshared << std::endl;
  ASSERT_EQ(2u, m.ref_map.size());
  ASSERT_EQ(5u, m.ref_map[30].length);
  ASSERT_EQ(1u, m.ref_map[30].refs);
  ASSERT_EQ(5u, m.ref_map[35].length);
  ASSERT_EQ(2u, m.ref_map[35].refs);
  ASSERT_EQ(1u, r.size());
  ASSERT_EQ(20u, r[0].offset);
  ASSERT_EQ(10u, r[0].length);
  ASSERT_FALSE(maybe_unshared);
  r.clear();
  maybe_unshared = true;
  m.put(33, 5, &r, &maybe_unshared);
  cout << m << " " << r << " " << (int)maybe_unshared << std::endl;
  ASSERT_EQ(3u, m.ref_map.size());
  ASSERT_EQ(3u, m.ref_map[30].length);
  ASSERT_EQ(1u, m.ref_map[30].refs);
  ASSERT_EQ(3u, m.ref_map[35].length);
  ASSERT_EQ(1u, m.ref_map[35].refs);
  ASSERT_EQ(2u, m.ref_map[38].length);
  ASSERT_EQ(2u, m.ref_map[38].refs);
  ASSERT_EQ(1u, r.size());
  ASSERT_EQ(33u, r[0].offset);
  ASSERT_EQ(2u, r[0].length);
  ASSERT_FALSE(maybe_unshared);
  r.clear();
  maybe_unshared = true;
  m.put(38, 2, &r, &maybe_unshared);
  cout << m << " " << r << " " << (int)maybe_unshared << std::endl;
  ASSERT_TRUE(maybe_unshared);
}

TEST(bluestore_extent_ref_map_t, contains) {
  bluestore_extent_ref_map_t m;
  m.get(10, 30);
  ASSERT_TRUE(m.contains(10, 30));
  ASSERT_TRUE(m.contains(10, 10));
  ASSERT_TRUE(m.contains(30, 10));
  ASSERT_FALSE(m.contains(0, 10));
  ASSERT_FALSE(m.contains(0, 20));
  ASSERT_FALSE(m.contains(0, 100));
  ASSERT_FALSE(m.contains(40, 10));
  ASSERT_FALSE(m.contains(30, 11));
  m.get(40, 10);
  m.get(40, 10);
  ASSERT_TRUE(m.contains(30, 11));
  ASSERT_TRUE(m.contains(30, 20));
  ASSERT_TRUE(m.contains(10, 40));
  ASSERT_FALSE(m.contains(0, 50));
  ASSERT_FALSE(m.contains(40, 20));
  m.get(60, 100);
  ASSERT_TRUE(m.contains(60, 10));
  ASSERT_TRUE(m.contains(40, 10));
  ASSERT_FALSE(m.contains(40, 11));
  ASSERT_FALSE(m.contains(40, 20));
  ASSERT_FALSE(m.contains(40, 30));
  ASSERT_FALSE(m.contains(40, 3000));
  ASSERT_FALSE(m.contains(4000, 30));
}

TEST(bluestore_extent_ref_map_t, intersects) {
  bluestore_extent_ref_map_t m;
  m.get(10, 30);
  ASSERT_TRUE(m.intersects(10, 30));
  ASSERT_TRUE(m.intersects(0, 11));
  ASSERT_TRUE(m.intersects(10, 40));
  ASSERT_TRUE(m.intersects(15, 40));
  ASSERT_FALSE(m.intersects(0, 10));
  ASSERT_FALSE(m.intersects(0, 5));
  ASSERT_FALSE(m.intersects(40, 20));
  ASSERT_FALSE(m.intersects(41, 20));
  m.get(40, 10);
  m.get(40, 10);
  ASSERT_TRUE(m.intersects(0, 100));
  ASSERT_TRUE(m.intersects(10, 35));
  ASSERT_TRUE(m.intersects(45, 10));
  ASSERT_FALSE(m.intersects(50, 5));
  m.get(60, 100);
  ASSERT_TRUE(m.intersects(45, 10));
  ASSERT_TRUE(m.intersects(55, 10));
  ASSERT_TRUE(m.intersects(50, 11));
  ASSERT_FALSE(m.intersects(50, 10));
  ASSERT_FALSE(m.intersects(51, 9));
  ASSERT_FALSE(m.intersects(55, 1));
}

TEST(bluestore_blob_t, calc_csum) {
  bufferlist bl;
  bl.append("asdfghjkqwertyuizxcvbnm,");
  bufferlist bl2;
  bl2.append("xxxxXXXXyyyyYYYYzzzzZZZZ");
  bufferlist f;
  f.substr_of(bl, 0, 8);
  bufferlist m;
  m.substr_of(bl, 8, 8);
  bufferlist e;
  e.substr_of(bl, 16, 8);
  bufferlist n;
  n.append("12345678");

  for (unsigned csum_type = Checksummer::CSUM_NONE + 1;
       csum_type < Checksummer::CSUM_MAX; ++csum_type) {
    cout << "csum_type " << Checksummer::get_csum_type_string(csum_type)
         << std::endl;

    bluestore_blob_t b;
    int bad_off;
    uint64_t bad_csum;
    ASSERT_EQ(0, b.verify_csum(0, bl, &bad_off, &bad_csum));
    ASSERT_EQ(-1, bad_off);

    b.init_csum(csum_type, 3, 24);
    cout << "  value size " << b.get_csum_value_size() << std::endl;
    b.calc_csum(0, bl);
    ASSERT_EQ(0, b.verify_csum(0, bl, &bad_off, &bad_csum));
    ASSERT_EQ(-1, bad_off);
    ASSERT_EQ(-1, b.verify_csum(0, bl2, &bad_off, &bad_csum));
    ASSERT_EQ(0, bad_off);

    ASSERT_EQ(0, b.verify_csum(0, f, &bad_off, &bad_csum));
    ASSERT_EQ(-1, bad_off);
    ASSERT_EQ(-1, b.verify_csum(8, f, &bad_off, &bad_csum));
    ASSERT_EQ(8, bad_off);
    ASSERT_EQ(-1, b.verify_csum(16, f, &bad_off, &bad_csum));
    ASSERT_EQ(16, bad_off);

    ASSERT_EQ(-1, b.verify_csum(0, m, &bad_off, &bad_csum));
    ASSERT_EQ(0, bad_off);
    ASSERT_EQ(0, b.verify_csum(8, m, &bad_off, &bad_csum));
    ASSERT_EQ(-1, bad_off);
    ASSERT_EQ(-1, b.verify_csum(16, m, &bad_off, &bad_csum));
    ASSERT_EQ(16, bad_off);

    ASSERT_EQ(-1, b.verify_csum(0, e, &bad_off, &bad_csum));
    ASSERT_EQ(0, bad_off);
    ASSERT_EQ(-1, b.verify_csum(8, e, &bad_off, &bad_csum));
    ASSERT_EQ(8, bad_off);
    ASSERT_EQ(0, b.verify_csum(16, e, &bad_off, &bad_csum));
    ASSERT_EQ(-1, bad_off);

    b.calc_csum(8, n);
    ASSERT_EQ(0, b.verify_csum(0, f, &bad_off, &bad_csum));
    ASSERT_EQ(-1, bad_off);
    ASSERT_EQ(0, b.verify_csum(8, n, &bad_off, &bad_csum));
    ASSERT_EQ(-1, bad_off);
    ASSERT_EQ(0, b.verify_csum(16, e, &bad_off, &bad_csum));
    ASSERT_EQ(-1, bad_off);
    ASSERT_EQ(-1, b.verify_csum(0, bl, &bad_off, &bad_csum));
    ASSERT_EQ(8, bad_off);
  }
}

TEST(bluestore_blob_t, csum_bench) {
  bufferlist bl;
  bufferptr bp(10485760);
  for (char *a = bp.c_str(); a < bp.c_str() + bp.length(); ++a)
    *a = (unsigned long)a & 0xff;
  bl.append(bp);
  int count = sanitized_bench_rounds(256);
  for (unsigned csum_type = 1; csum_type < Checksummer::CSUM_MAX; ++csum_type) {
    bluestore_blob_t b;
    b.init_csum(csum_type, 12, bl.length());
    ceph::mono_clock::time_point start = ceph::mono_clock::now();
    for (int i = 0; i < count; ++i) {
      b.calc_csum(0, bl);
    }
    ceph::mono_clock::time_point end = ceph::mono_clock::now();
    auto dur = std::chrono::duration_cast<ceph::timespan>(end - start);
    double mbsec = (double)count * (double)bl.length() / 1000000.0 /
                   (double)dur.count() * 1000000000.0;
    cout << "csum_type " << Checksummer::get_csum_type_string(csum_type) << ", "
         << dur << " seconds, " << mbsec << " MB/sec" << std::endl;
  }
}

TEST(Blob, put_ref) {
  {
    BlueStore store(g_ceph_context, "", 4096);
    std::unique_ptr<BlueStore::OnodeCacheShard> oc{
        BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
    std::unique_ptr<BlueStore::BufferCacheShard> bc{
        BlueStore::BufferCacheShard::create(&store, "lru", NULL)};

    auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
    BlueStore::BlobRef b = coll->new_blob();
    b->dirty_blob().allocated_test(bluestore_pextent_t(0x40715000, 0x2000));
    b->dirty_blob().allocated_test(
        bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, 0x8000));
    b->dirty_blob().allocated_test(bluestore_pextent_t(0x4071f000, 0x5000));
    b->get_ref(coll.get(), 0, 0x1200);
    b->get_ref(coll.get(), 0xae00, 0x4200);
    ASSERT_EQ(0x5400u, b->get_referenced_bytes());
    cout << b << std::endl;
    PExtentVector r;

    ASSERT_FALSE(b->put_ref(coll.get(), 0, 0x1200, &r));
    ASSERT_EQ(0x4200u, b->get_referenced_bytes());
    cout << " r " << r << std::endl;
    cout << b << std::endl;

    r.clear();
    ASSERT_TRUE(b->put_ref(coll.get(), 0xae00, 0x4200, &r));
    ASSERT_EQ(0u, b->get_referenced_bytes());
    cout << " r " << r << std::endl;
    cout << b << std::endl;
  }

  unsigned mas = 4096;
  BlueStore store(g_ceph_context, "", 8192);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};
  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());

  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    PExtentVector r;
    b.allocated_test(bluestore_pextent_t(0, mas * 2));
    B->get_ref(coll.get(), 0, mas * 2);
    ASSERT_EQ(mas * 2, B->get_referenced_bytes());
    ASSERT_TRUE(b.is_allocated(0, mas * 2));
    ASSERT_TRUE(B->put_ref(coll.get(), 0, mas * 2, &r));
    ASSERT_EQ(0u, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(1u, r.size());
    ASSERT_EQ(0u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_FALSE(b.is_allocated(0, mas * 2));
    ASSERT_FALSE(b.is_allocated(0, mas));
    ASSERT_FALSE(b.is_allocated(mas, 0));
    ASSERT_FALSE(b.get_extents()[0].is_valid());
    ASSERT_EQ(mas * 2, b.get_extents()[0].length);
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    PExtentVector r;
    b.allocated_test(bluestore_pextent_t(123, mas * 2));
    B->get_ref(coll.get(), 0, mas * 2);
    ASSERT_EQ(mas * 2, B->get_referenced_bytes());
    ASSERT_FALSE(B->put_ref(coll.get(), 0, mas, &r));
    ASSERT_EQ(mas, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 2));
    ASSERT_TRUE(B->put_ref(coll.get(), mas, mas, &r));
    ASSERT_EQ(0u, B->get_referenced_bytes());
    ASSERT_EQ(0u, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(1u, r.size());
    ASSERT_EQ(123u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_FALSE(b.is_allocated(0, mas * 2));
    ASSERT_FALSE(b.get_extents()[0].is_valid());
    ASSERT_EQ(mas * 2, b.get_extents()[0].length);
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    PExtentVector r;
    b.allocated_test(bluestore_pextent_t(1, mas));
    b.allocated_test(bluestore_pextent_t(2, mas));
    b.allocated_test(bluestore_pextent_t(3, mas));
    b.allocated_test(bluestore_pextent_t(4, mas));
    B->get_ref(coll.get(), 0, mas * 4);
    ASSERT_EQ(mas * 4, B->get_referenced_bytes());
    ASSERT_FALSE(B->put_ref(coll.get(), mas, mas, &r));
    ASSERT_EQ(mas * 3, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 4));
    ASSERT_TRUE(b.is_allocated(mas, mas));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 2, mas, &r));
    ASSERT_EQ(mas * 2, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(mas * 2, mas));
    ASSERT_TRUE(b.is_allocated(0, mas * 4));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 3, mas, &r));
    ASSERT_EQ(mas, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(2u, r.size());
    ASSERT_EQ(3u, r[0].offset);
    ASSERT_EQ(mas, r[0].length);
    ASSERT_EQ(4u, r[1].offset);
    ASSERT_EQ(mas, r[1].length);
    ASSERT_TRUE(b.is_allocated(0, mas * 2));
    ASSERT_FALSE(b.is_allocated(mas * 2, mas * 2));
    ASSERT_TRUE(b.get_extents()[0].is_valid());
    ASSERT_TRUE(b.get_extents()[1].is_valid());
    ASSERT_FALSE(b.get_extents()[2].is_valid());
    ASSERT_EQ(3u, b.get_extents().size());
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    PExtentVector r;
    b.allocated_test(bluestore_pextent_t(1, mas));
    b.allocated_test(bluestore_pextent_t(2, mas));
    b.allocated_test(bluestore_pextent_t(3, mas));
    b.allocated_test(bluestore_pextent_t(4, mas));
    b.allocated_test(bluestore_pextent_t(5, mas));
    b.allocated_test(bluestore_pextent_t(6, mas));
    B->get_ref(coll.get(), 0, mas * 6);
    ASSERT_EQ(mas * 6, B->get_referenced_bytes());
    ASSERT_FALSE(B->put_ref(coll.get(), mas, mas, &r));
    ASSERT_EQ(mas * 5, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 6));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 2, mas, &r));
    ASSERT_EQ(mas * 4, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 6));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 3, mas, &r));
    ASSERT_EQ(mas * 3, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(2u, r.size());
    ASSERT_EQ(3u, r[0].offset);
    ASSERT_EQ(mas, r[0].length);
    ASSERT_EQ(4u, r[1].offset);
    ASSERT_EQ(mas, r[1].length);
    ASSERT_TRUE(b.is_allocated(0, mas * 2));
    ASSERT_FALSE(b.is_allocated(mas * 2, mas * 2));
    ASSERT_TRUE(b.is_allocated(mas * 4, mas * 2));
    ASSERT_EQ(5u, b.get_extents().size());
    ASSERT_TRUE(b.get_extents()[0].is_valid());
    ASSERT_TRUE(b.get_extents()[1].is_valid());
    ASSERT_FALSE(b.get_extents()[2].is_valid());
    ASSERT_TRUE(b.get_extents()[3].is_valid());
    ASSERT_TRUE(b.get_extents()[4].is_valid());
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    PExtentVector r;
    b.allocated_test(bluestore_pextent_t(1, mas * 6));
    B->get_ref(coll.get(), 0, mas * 6);
    ASSERT_EQ(mas * 6, B->get_referenced_bytes());
    ASSERT_FALSE(B->put_ref(coll.get(), mas, mas, &r));
    ASSERT_EQ(mas * 5, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 6));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 2, mas, &r));
    ASSERT_EQ(mas * 4, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 6));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 3, mas, &r));
    ASSERT_EQ(mas * 3, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(1u, r.size());
    ASSERT_EQ(0x2001u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_TRUE(b.is_allocated(0, mas * 2));
    ASSERT_FALSE(b.is_allocated(mas * 2, mas * 2));
    ASSERT_TRUE(b.is_allocated(mas * 4, mas * 2));
    ASSERT_EQ(3u, b.get_extents().size());
    ASSERT_TRUE(b.get_extents()[0].is_valid());
    ASSERT_FALSE(b.get_extents()[1].is_valid());
    ASSERT_TRUE(b.get_extents()[2].is_valid());
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    PExtentVector r;
    b.allocated_test(bluestore_pextent_t(1, mas * 4));
    b.allocated_test(bluestore_pextent_t(2, mas * 4));
    b.allocated_test(bluestore_pextent_t(3, mas * 4));
    B->get_ref(coll.get(), 0, mas * 12);
    ASSERT_EQ(mas * 12, B->get_referenced_bytes());
    ASSERT_FALSE(B->put_ref(coll.get(), mas, mas, &r));
    ASSERT_EQ(mas * 11, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 12));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 9, mas, &r));
    ASSERT_EQ(mas * 10, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 12));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 2, mas * 7, &r));
    ASSERT_EQ(mas * 3, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(3u, r.size());
    ASSERT_EQ(0x2001u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_EQ(0x2u, r[1].offset);
    ASSERT_EQ(mas * 4, r[1].length);
    ASSERT_EQ(0x3u, r[2].offset);
    ASSERT_EQ(mas * 2, r[2].length);
    ASSERT_TRUE(b.is_allocated(0, mas * 2));
    ASSERT_FALSE(b.is_allocated(mas * 2, mas * 8));
    ASSERT_TRUE(b.is_allocated(mas * 10, mas * 2));
    ASSERT_EQ(3u, b.get_extents().size());
    ASSERT_TRUE(b.get_extents()[0].is_valid());
    ASSERT_FALSE(b.get_extents()[1].is_valid());
    ASSERT_TRUE(b.get_extents()[2].is_valid());
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    PExtentVector r;
    b.allocated_test(bluestore_pextent_t(1, mas * 4));
    b.allocated_test(bluestore_pextent_t(2, mas * 4));
    b.allocated_test(bluestore_pextent_t(3, mas * 4));
    B->get_ref(coll.get(), 0, mas * 12);
    ASSERT_EQ(mas * 12, B->get_referenced_bytes());
    ASSERT_FALSE(B->put_ref(coll.get(), mas, mas, &r));
    ASSERT_EQ(mas * 11, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 12));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 9, mas, &r));
    ASSERT_EQ(mas * 10, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 12));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 2, mas * 7, &r));
    ASSERT_EQ(mas * 3, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(3u, r.size());
    ASSERT_EQ(0x2001u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_EQ(0x2u, r[1].offset);
    ASSERT_EQ(mas * 4, r[1].length);
    ASSERT_EQ(0x3u, r[2].offset);
    ASSERT_EQ(mas * 2, r[2].length);
    ASSERT_TRUE(b.is_allocated(0, mas * 2));
    ASSERT_FALSE(b.is_allocated(mas * 2, mas * 8));
    ASSERT_TRUE(b.is_allocated(mas * 10, mas * 2));
    ASSERT_EQ(3u, b.get_extents().size());
    ASSERT_TRUE(b.get_extents()[0].is_valid());
    ASSERT_FALSE(b.get_extents()[1].is_valid());
    ASSERT_TRUE(b.get_extents()[2].is_valid());
    ASSERT_FALSE(B->put_ref(coll.get(), 0, mas, &r));
    ASSERT_EQ(mas * 2, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(1u, r.size());
    ASSERT_EQ(0x1u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_EQ(2u, b.get_extents().size());
    ASSERT_FALSE(b.get_extents()[0].is_valid());
    ASSERT_TRUE(b.get_extents()[1].is_valid());
    ASSERT_TRUE(B->put_ref(coll.get(), mas * 10, mas * 2, &r));
    ASSERT_EQ(mas * 0, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(1u, r.size());
    ASSERT_EQ(0x2003u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_EQ(1u, b.get_extents().size());
    ASSERT_FALSE(b.get_extents()[0].is_valid());
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    PExtentVector r;
    b.allocated_test(bluestore_pextent_t(1, mas * 4));
    b.allocated_test(bluestore_pextent_t(2, mas * 4));
    b.allocated_test(bluestore_pextent_t(3, mas * 4));
    B->get_ref(coll.get(), 0, mas * 12);
    ASSERT_EQ(mas * 12, B->get_referenced_bytes());
    ASSERT_FALSE(B->put_ref(coll.get(), mas, mas, &r));
    ASSERT_EQ(mas * 11, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 12));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 9, mas, &r));
    ASSERT_EQ(mas * 10, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 12));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 2, mas * 7, &r));
    ASSERT_EQ(mas * 3, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(3u, r.size());
    ASSERT_EQ(0x2001u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_EQ(0x2u, r[1].offset);
    ASSERT_EQ(mas * 4, r[1].length);
    ASSERT_EQ(0x3u, r[2].offset);
    ASSERT_EQ(mas * 2, r[2].length);
    ASSERT_TRUE(b.is_allocated(0, mas * 2));
    ASSERT_FALSE(b.is_allocated(mas * 2, mas * 8));
    ASSERT_TRUE(b.is_allocated(mas * 10, mas * 2));
    ASSERT_EQ(3u, b.get_extents().size());
    ASSERT_TRUE(b.get_extents()[0].is_valid());
    ASSERT_FALSE(b.get_extents()[1].is_valid());
    ASSERT_TRUE(b.get_extents()[2].is_valid());
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 10, mas * 2, &r));
    ASSERT_EQ(mas * 1, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(1u, r.size());
    ASSERT_EQ(0x2003u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_EQ(2u, b.get_extents().size());
    ASSERT_TRUE(b.get_extents()[0].is_valid());
    ASSERT_FALSE(b.get_extents()[1].is_valid());
    ASSERT_TRUE(B->put_ref(coll.get(), 0, mas, &r));
    ASSERT_EQ(mas * 0, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(1u, r.size());
    ASSERT_EQ(0x1u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_EQ(1u, b.get_extents().size());
    ASSERT_FALSE(b.get_extents()[0].is_valid());
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    PExtentVector r;
    b.allocated_test(bluestore_pextent_t(1, mas * 8));
    B->get_ref(coll.get(), 0, mas * 8);
    ASSERT_EQ(mas * 8, B->get_referenced_bytes());
    ASSERT_FALSE(B->put_ref(coll.get(), 0, mas, &r));
    ASSERT_EQ(mas * 7, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 8));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 7, mas, &r));
    ASSERT_EQ(mas * 6, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 8));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 2, mas, &r));
    ASSERT_EQ(mas * 5, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, 8));
    ASSERT_FALSE(B->put_ref(coll.get(), mas * 3, mas * 4, &r));
    ASSERT_EQ(mas * 1, B->get_referenced_bytes());
    ASSERT_EQ(1u, r.size());
    ASSERT_EQ(0x2001u, r[0].offset);
    ASSERT_EQ(mas * 6, r[0].length);
    ASSERT_TRUE(b.is_allocated(0, mas * 2));
    ASSERT_FALSE(b.is_allocated(mas * 2, mas * 6));
    ASSERT_EQ(2u, b.get_extents().size());
    ASSERT_TRUE(b.get_extents()[0].is_valid());
    ASSERT_FALSE(b.get_extents()[1].is_valid());
    ASSERT_TRUE(B->put_ref(coll.get(), mas, mas, &r));
    ASSERT_EQ(mas * 0, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(1u, r.size());
    ASSERT_EQ(0x1u, r[0].offset);
    ASSERT_EQ(mas * 2, r[0].length);
    ASSERT_EQ(1u, b.get_extents().size());
    ASSERT_FALSE(b.get_extents()[0].is_valid());
  }
  // verify csum chunk size if factored in properly
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    PExtentVector r;
    b.allocated_test(bluestore_pextent_t(0, mas * 4));
    b.init_csum(Checksummer::CSUM_CRC32C, 14, mas * 4);
    B->get_ref(coll.get(), 0, mas * 4);
    ASSERT_EQ(mas * 4, B->get_referenced_bytes());
    ASSERT_TRUE(b.is_allocated(0, mas * 4));
    ASSERT_FALSE(B->put_ref(coll.get(), 0, mas * 3, &r));
    ASSERT_EQ(mas * 1, B->get_referenced_bytes());
    cout << "r " << r << " " << b << std::endl;
    ASSERT_EQ(0u, r.size());
    ASSERT_TRUE(b.is_allocated(0, mas * 4));
    ASSERT_TRUE(b.get_extents()[0].is_valid());
    ASSERT_EQ(mas * 4, b.get_extents()[0].length);
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    b.allocated_test(bluestore_pextent_t(0x40101000, 0x4000));
    b.allocated_test(
        bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, 0x13000));

    b.allocated_test(bluestore_pextent_t(0x40118000, 0x7000));
    B->get_ref(coll.get(), 0x0, 0x3800);
    B->get_ref(coll.get(), 0x17c00, 0x6400);
    ASSERT_EQ(0x3800u + 0x6400u, B->get_referenced_bytes());
    b.set_flag(bluestore_blob_t::FLAG_SHARED);
    b.init_csum(Checksummer::CSUM_CRC32C, 12, 0x1e000);

    cout << "before: " << B << std::endl;
    PExtentVector r;
    ASSERT_FALSE(B->put_ref(coll.get(), 0x1800, 0x2000, &r));
    ASSERT_EQ(0x3800u + 0x6400u - 0x2000u, B->get_referenced_bytes());
    cout << "after: " << B << std::endl;
    cout << "r " << r << std::endl;
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    b.allocated_test(bluestore_pextent_t(1, 0x5000));
    b.allocated_test(bluestore_pextent_t(2, 0x5000));
    B->get_ref(coll.get(), 0x0, 0xa000);
    ASSERT_EQ(0xa000u, B->get_referenced_bytes());
    cout << "before: " << *B << std::endl;
    PExtentVector r;
    ASSERT_FALSE(B->put_ref(coll.get(), 0x8000, 0x2000, &r));
    cout << "after: " << B << std::endl;
    cout << "r " << r << std::endl;
    ASSERT_EQ(0x8000u, B->get_referenced_bytes());
    ASSERT_EQ(1u, r.size());
    ASSERT_EQ(0x3002u, r[0].offset);
    ASSERT_EQ(0x2000u, r[0].length);
  }
  {
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    b.allocated_test(bluestore_pextent_t(1, 0x7000));
    b.allocated_test(bluestore_pextent_t(2, 0x7000));
    B->get_ref(coll.get(), 0x0, 0xe000);
    ASSERT_EQ(0xe000u, B->get_referenced_bytes());
    cout << "before: " << *B << std::endl;
    PExtentVector r;
    ASSERT_FALSE(B->put_ref(coll.get(), 0, 0xb000, &r));
    ASSERT_EQ(0x3000u, B->get_referenced_bytes());
    cout << "after: " << B << std::endl;
    cout << "r " << r << std::endl;
    ASSERT_EQ(0x3000u, B->get_referenced_bytes());
    ASSERT_EQ(2u, r.size());
    ASSERT_EQ(1u, r[0].offset);
    ASSERT_EQ(0x7000u, r[0].length);
    ASSERT_EQ(2u, r[1].offset);
    ASSERT_EQ(0x3000u,
              r[1].length); // we have 0x1000 bytes less due to
                            // alignment caused by min_alloc_size = 0x2000
  }
  {
    BlueStore store(g_ceph_context, "", 0x4000);
    std::unique_ptr<BlueStore::OnodeCacheShard> oc{
        BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
    std::unique_ptr<BlueStore::BufferCacheShard> bc{
        BlueStore::BufferCacheShard::create(&store, "lru", NULL)};

    auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
    // Blob assumes that it is in the coll_cache, and removes itself from the
    // coll_cache in the dtor,
    BlueStore::BlobRef B = coll->new_blob();
    bluestore_blob_t &b = B->dirty_blob();
    b.allocated_test(bluestore_pextent_t(1, 0x5000));
    b.allocated_test(bluestore_pextent_t(2, 0x7000));
    B->get_ref(coll.get(), 0x0, 0xc000);
    ASSERT_EQ(0xc000u, B->get_referenced_bytes());
    cout << "before: " << *B << std::endl;
    PExtentVector r;
    ASSERT_FALSE(B->put_ref(coll.get(), 0x2000, 0xa000, &r));
    cout << "after: " << B << std::endl;
    cout << "r " << r << std::endl;
    ASSERT_EQ(0x2000u, B->get_referenced_bytes());
    ASSERT_EQ(2u, r.size());
    ASSERT_EQ(0x4001u, r[0].offset);
    ASSERT_EQ(0x1000u, r[0].length);
    ASSERT_EQ(2u, r[1].offset);
    ASSERT_EQ(0x7000u, r[1].length);
    ASSERT_EQ(1u, b.get_extents()[0].offset);
    ASSERT_EQ(0x4000u, b.get_extents()[0].length);
  }
}

TEST(bluestore_blob_t, can_split) {
  bluestore_blob_t a;
  ASSERT_TRUE(a.can_split());
  a.flags = bluestore_blob_t::FLAG_SHARED;
  ASSERT_FALSE(a.can_split());
  a.flags = bluestore_blob_t::FLAG_COMPRESSED;
  ASSERT_FALSE(a.can_split());
  a.flags = bluestore_blob_t::FLAG_HAS_UNUSED;
  ASSERT_FALSE(a.can_split());
}

TEST(bluestore_blob_t, can_split_at) {
  bluestore_blob_t a;
  a.allocated_test(bluestore_pextent_t(0x10000, 0x2000));
  a.allocated_test(bluestore_pextent_t(0x20000, 0x2000));
  ASSERT_TRUE(a.can_split_at(0x1000));
  ASSERT_TRUE(a.can_split_at(0x1800));
  a.init_csum(Checksummer::CSUM_CRC32C, 12, 0x4000);
  ASSERT_TRUE(a.can_split_at(0x1000));
  ASSERT_TRUE(a.can_split_at(0x2000));
  ASSERT_TRUE(a.can_split_at(0x3000));
  ASSERT_FALSE(a.can_split_at(0x2800));
}

TEST(bluestore_blob_t, prune_tail) {
  bluestore_blob_t a;
  a.allocated_test(bluestore_pextent_t(0x10000, 0x2000));
  a.allocated_test(bluestore_pextent_t(0x20000, 0x2000));
  ASSERT_FALSE(a.can_prune_tail());
  a.allocated_test(
      bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, 0x2000));
  ASSERT_TRUE(a.can_prune_tail());
  a.prune_tail();
  ASSERT_FALSE(a.can_prune_tail());
  ASSERT_EQ(2u, a.get_extents().size());
  ASSERT_EQ(0x4000u, a.get_logical_length());

  a.allocated_test(
      bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, 0x2000));
  a.init_csum(Checksummer::CSUM_CRC32C_8, 12, 0x6000);
  ASSERT_EQ(6u, a.csum_data.length());
  ASSERT_TRUE(a.can_prune_tail());
  a.prune_tail();
  ASSERT_FALSE(a.can_prune_tail());
  ASSERT_EQ(2u, a.get_extents().size());
  ASSERT_EQ(0x4000u, a.get_logical_length());
  ASSERT_EQ(4u, a.csum_data.length());

  bluestore_blob_t b;
  b.allocated_test(
      bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, 0x2000));
  ASSERT_FALSE(a.can_prune_tail());
}

TEST(Blob, split) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};
  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
  {
    BlueStore::BlobRef L = coll->new_blob();
    BlueStore::BlobRef R = coll->new_blob();
    L->dirty_blob().allocated_test(bluestore_pextent_t(0x2000, 0x2000));
    L->dirty_blob().init_csum(Checksummer::CSUM_CRC32C, 12, 0x2000);
    L->get_ref(coll.get(), 0, 0x2000);
    L->split(coll.get(), 0x1000, R.get());
    ASSERT_EQ(0x1000u, L->get_blob().get_logical_length());
    ASSERT_EQ(4u, L->get_blob().csum_data.length());
    ASSERT_EQ(1u, L->get_blob().get_extents().size());
    ASSERT_EQ(0x2000u, L->get_blob().get_extents().front().offset);
    ASSERT_EQ(0x1000u, L->get_blob().get_extents().front().length);
    ASSERT_EQ(0x1000u, L->get_referenced_bytes());
    ASSERT_EQ(0x1000u, R->get_blob().get_logical_length());
    ASSERT_EQ(4u, R->get_blob().csum_data.length());
    ASSERT_EQ(1u, R->get_blob().get_extents().size());
    ASSERT_EQ(0x3000u, R->get_blob().get_extents().front().offset);
    ASSERT_EQ(0x1000u, R->get_blob().get_extents().front().length);
    ASSERT_EQ(0x1000u, R->get_referenced_bytes());
  }
  {
    BlueStore::BlobRef L = coll->new_blob();
    BlueStore::BlobRef R = coll->new_blob();
    L->dirty_blob().allocated_test(bluestore_pextent_t(0x2000, 0x1000));
    L->dirty_blob().allocated_test(bluestore_pextent_t(0x12000, 0x1000));
    L->dirty_blob().init_csum(Checksummer::CSUM_CRC32C, 12, 0x2000);
    L->get_ref(coll.get(), 0, 0x1000);
    L->get_ref(coll.get(), 0x1000, 0x1000);
    L->split(coll.get(), 0x1000, R.get());
    ASSERT_EQ(0x1000u, L->get_blob().get_logical_length());
    ASSERT_EQ(4u, L->get_blob().csum_data.length());
    ASSERT_EQ(1u, L->get_blob().get_extents().size());
    ASSERT_EQ(0x2000u, L->get_blob().get_extents().front().offset);
    ASSERT_EQ(0x1000u, L->get_blob().get_extents().front().length);
    ASSERT_EQ(0x1000u, L->get_referenced_bytes());
    ASSERT_EQ(0x1000u, R->get_blob().get_logical_length());
    ASSERT_EQ(4u, R->get_blob().csum_data.length());
    ASSERT_EQ(1u, R->get_blob().get_extents().size());
    ASSERT_EQ(0x12000u, R->get_blob().get_extents().front().offset);
    ASSERT_EQ(0x1000u, R->get_blob().get_extents().front().length);
    ASSERT_EQ(0x1000u, R->get_referenced_bytes());
  }
  {
    // Check if we prune 'invalid' tails for resulting blobs

    size_t l1 = 0x1000;
    size_t l2 = 0x2000;
    size_t l3 = 0x1000;
    size_t l4 = 0x4000;
    size_t csum_order = 12;
    int csum_type = Checksummer::CSUM_CRC32C;
    size_t csum_chunk = (1u << csum_order);
    size_t csum_val_size = Checksummer::get_csum_value_size(csum_type);
    auto make_blob = [&](BlueStore::BlobRef b) {
      b->dirty_blob().allocated_test(bluestore_pextent_t(0x2000, l1));
      b->dirty_blob().allocated_test(bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, l2));
      b->dirty_blob().allocated_test(bluestore_pextent_t(0x12000, l3));
      b->dirty_blob().allocated_test(bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET, l4));
      // csum block size = 1K, full blob length covered with csum
      b->dirty_blob().init_csum(csum_type, csum_order, l1 + l2 + l3 + l4);
      b->get_ref(coll.get(), 0, l1);
      b->get_ref(coll.get(), l1 + l2, l3);
      return b;
    };
    {
      BlueStore::BlobRef L = coll->new_blob();
      BlueStore::BlobRef R = coll->new_blob();
      make_blob(L);
      L->split(coll.get(), l1, R.get());

      // L blob verification
      ASSERT_EQ(l1, L->get_blob().get_logical_length());
      ASSERT_EQ(l1 / csum_chunk * csum_val_size, L->get_blob().csum_data.length());
      ASSERT_EQ(1u, L->get_blob().get_extents().size());
      ASSERT_EQ(0x2000u, L->get_blob().get_extents().front().offset);
      ASSERT_EQ(l1, L->get_blob().get_extents().front().length);
      ASSERT_EQ(l1, L->get_referenced_bytes());
      // R blob verification
      ASSERT_EQ(l2 + l3, R->get_blob().get_logical_length());
      ASSERT_EQ((l2 + l3) / csum_chunk * csum_val_size, R->get_blob().csum_data.length());
      ASSERT_EQ(2u, R->get_blob().get_extents().size());
      ASSERT_EQ(0x12000u, R->get_blob().get_extents().back().offset);
      ASSERT_EQ(l3, R->get_blob().get_extents().back().length);
      ASSERT_EQ(l3, R->get_referenced_bytes());
    }
    {
      BlueStore::BlobRef L = coll->new_blob();
      BlueStore::BlobRef R = coll->new_blob();
      make_blob(L);
      L->split(coll.get(), l1 + l2, R.get());
      // L blob verification
      ASSERT_EQ(l1, L->get_blob().get_logical_length());
      ASSERT_EQ(l1 / csum_chunk * csum_val_size, L->get_blob().csum_data.length());
      ASSERT_EQ(1u, L->get_blob().get_extents().size());
      ASSERT_EQ(0x2000u, L->get_blob().get_extents().front().offset);
      ASSERT_EQ(l1, L->get_blob().get_extents().front().length);
      ASSERT_EQ(l1, L->get_referenced_bytes());
      // R blob verification
      ASSERT_EQ(l3, R->get_blob().get_logical_length());
      ASSERT_EQ(l3 / csum_chunk * csum_val_size, R->get_blob().csum_data.length());
      ASSERT_EQ(1u, R->get_blob().get_extents().size());
      ASSERT_EQ(0x12000u, R->get_blob().get_extents().front().offset);
      ASSERT_EQ(l3, R->get_blob().get_extents().front().length);
      ASSERT_EQ(l3, R->get_referenced_bytes());
    }
  }
}

TEST(ExtentMap, split_blob) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};

  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
  BlueStore::Onode onode(coll.get(), ghobject_t(), "");
  size_t shard_size =
    g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size;
  // csum block size = 1K, full blob length covered with csum
  size_t csum_order = 12;
  size_t csum_chunk = 1u << csum_order;
  int csum_type = Checksummer::CSUM_CRC32C;
  size_t csum_val_size = Checksummer::get_csum_value_size(csum_type);

  auto make_blob = [&](uint64_t o1,
                       uint64_t l1,
                       uint64_t o2,
                       uint64_t l2,
                       uint64_t o3,
                       uint64_t l3,
                       uint64_t o4,
                       uint64_t l4) {
    BlueStore::BlobRef b1(coll->new_blob());
    b1->dirty_blob().allocated_test(bluestore_pextent_t(o1, l1));
    b1->dirty_blob().allocated_test(bluestore_pextent_t(o2, l2));
    b1->dirty_blob().allocated_test(bluestore_pextent_t(o3, l3));
    b1->dirty_blob().allocated_test(bluestore_pextent_t(o4, l4));
    b1->dirty_blob().init_csum(csum_type, csum_order, l1 + l2 + l3 + l4);
    return b1;
  };
  {
    // Split at 0x1000:
    // [0(0x2000)~0x1000, 0x1000(-1)~0x2000, 0x3000(0x7000)~0x3000, 0xa000(-1)~0x4000]
    //   result is [0(0x2000)~0x1000]], [0(-1)~2000, 0x2000(0x7000)~0x3000]
    // (note: offsets above are in the following format: blob_offset(lba))
    uint64_t o1 = 0x2000;
    uint64_t l1 = 0x1000;
    uint64_t o2 = bluestore_pextent_t::INVALID_OFFSET;
    uint64_t l2 = 0x2000;
    uint64_t o3 = 0x7000;
    uint64_t l3 = 0x3000;
    uint64_t o4 = bluestore_pextent_t::INVALID_OFFSET;
    uint64_t l4 = 0x4000;

    BlueStore::ExtentMap em(&onode, shard_size);
    BlueStore::BlobRef lb = make_blob(o1, l1, o2, l2, o3, l3, o4, l4);
    size_t full_len = l1 + l2 + l3 + l4;
    // We deliberately span this extent over both valid and invalid
    // pextents of the blob. Which rather shouldn't happen
    // in real life.
    em.set_lextent(coll, 0, 0, full_len, lb, nullptr);
    auto rb = em.split_blob(lb, l1, l1);

    ASSERT_EQ(l1, lb->get_blob().get_logical_length());
    ASSERT_EQ(l1 / csum_chunk * csum_val_size, lb->get_blob().csum_data.length());
    ASSERT_EQ(1u, lb->get_blob().get_extents().size());
    ASSERT_EQ(o1, lb->get_blob().get_extents().back().offset);
    ASSERT_EQ(l1, lb->get_blob().get_extents().back().length);
    ASSERT_EQ(l1, lb->get_referenced_bytes());

    ASSERT_TRUE(rb != nullptr);
    ASSERT_EQ(l2 + l3, rb->get_blob().get_logical_length()); // tail(l4) was pruned
    ASSERT_EQ((l2 + l3) / csum_chunk * csum_val_size, rb->get_blob().csum_data.length());
    ASSERT_EQ(2u, rb->get_blob().get_extents().size());
    ASSERT_EQ(l2 + l3, rb->get_referenced_bytes());

    ASSERT_EQ(bluestore_pextent_t::INVALID_OFFSET  ,
              rb->get_blob().get_extents().front().offset);
    ASSERT_EQ(l2, rb->get_blob().get_extents().front().length);
    ASSERT_EQ(o3, rb->get_blob().get_extents().back().offset);
    ASSERT_EQ(l3, rb->get_blob().get_extents().back().length);

    ASSERT_EQ(2u, em.extent_map.size());
    auto ex_it = em.seek_lextent(0);
    ASSERT_EQ(lb, ex_it->blob);
    ASSERT_EQ(0u, ex_it->logical_offset);
    ASSERT_EQ(0u, ex_it->blob_offset);
    ASSERT_EQ(l1, ex_it->length);
    ++ex_it;
    ASSERT_EQ(rb, ex_it->blob);
    ASSERT_EQ(l1, ex_it->logical_offset);
    ASSERT_EQ(0, ex_it->blob_offset);
    ASSERT_EQ(l2 + l3 + l4, ex_it->length);

  }
  {
    // Split at 0x3000:
    // [0(0x2000)~0x1000, -1~0x2000, 0x3000(0x7000)~0x3000, -1~0x4000],
    //   result is [0(0x2000)~0x1000], [0(0x7000)~0x3000]
    // (note: offsets above are in the following format: blob_offset(lba))
    uint64_t o1 = 0x2000;
    uint64_t l1 = 0x1000;
    uint64_t o2 = bluestore_pextent_t::INVALID_OFFSET;
    uint64_t l2 = 0x2000;
    uint64_t o3 = 0x7000;
    uint64_t l3 = 0x3000;
    uint64_t o4 = bluestore_pextent_t::INVALID_OFFSET;
    uint64_t l4 = 0x4000;

    BlueStore::ExtentMap em(&onode, shard_size);
    BlueStore::BlobRef lb = make_blob(o1, l1, o2, l2, o3, l3, o4, l4);
    size_t full_len = l1 + l2 + l3 + l4;
    // We deliberately span this extent over both valid and invalid
    // pextents of the blob. Which rather shouldn't happen
    // in real life.
    em.set_lextent(coll, 0, 0, full_len, lb, nullptr);
    auto rb = em.split_blob(lb, l1 + l2, l1 + l2);

    ASSERT_EQ(l1, lb->get_blob().get_logical_length()); // tail(l2) was pruned
    ASSERT_EQ(l1 / csum_chunk * csum_val_size, lb->get_blob().csum_data.length());
    ASSERT_EQ(1u, lb->get_blob().get_extents().size());
    ASSERT_EQ(o1, lb->get_blob().get_extents().back().offset);
    ASSERT_EQ(l1, lb->get_blob().get_extents().back().length);
    ASSERT_EQ(l1, lb->get_referenced_bytes());

    ASSERT_TRUE(rb != nullptr);
    ASSERT_EQ(l3, rb->get_blob().get_logical_length()); // tail(l4) was pruned
    ASSERT_EQ((l3) / csum_chunk * csum_val_size, rb->get_blob().csum_data.length());
    ASSERT_EQ(1u, rb->get_blob().get_extents().size());

    ASSERT_EQ(o3, rb->get_blob().get_extents().back().offset);
    ASSERT_EQ(l3, rb->get_blob().get_extents().back().length);
    ASSERT_EQ(l3, rb->get_referenced_bytes());

    ASSERT_EQ(2u, em.extent_map.size());
    auto ex_it = em.seek_lextent(0);

    ASSERT_EQ(lb, ex_it->blob);
    ASSERT_EQ(0u, ex_it->logical_offset);
    ASSERT_EQ(0u, ex_it->blob_offset);
    ASSERT_EQ(l1 + l2, ex_it->length);
    ++ex_it;
    ASSERT_EQ(rb, ex_it->blob);
    ASSERT_EQ(l1 + l2, ex_it->logical_offset);
    ASSERT_EQ(0, ex_it->blob_offset);
    ASSERT_EQ(l3 + l4, ex_it->length);
  }
  {
    // Split at 0x6000:
    // [0(0x2000)~0x1000, -1~0x2000, 0x3000(0x7000)~0x3000], -1~0x4000,
    //   result is  [0(0x2000)~0x1000, -1~0x2000, 0x3000(0x7000)~0x3000]
    // (note: offsets above are in the following format: blob_offset(lba))
    uint64_t o1 = 0x2000;
    uint64_t l1 = 0x1000;
    uint64_t o2 = bluestore_pextent_t::INVALID_OFFSET;
    uint64_t l2 = 0x2000;
    uint64_t o3 = 0x7000;
    uint64_t l3 = 0x3000;
    uint64_t o4 = bluestore_pextent_t::INVALID_OFFSET;
    uint64_t l4 = 0x4000;

    BlueStore::ExtentMap em(&onode, shard_size);
    BlueStore::BlobRef lb = make_blob(o1, l1, o2, l2, o3, l3, o4, l4);
    size_t full_len = l1 + l2 + l3 + l4;
    // We deliberately span this extent over both valid and the first(!)
    // invalid  pextents of the blob. Which permits prunning the tail
    // during the split
    em.set_lextent(coll, 0, 0, full_len - l4, lb, nullptr);
    auto rb = em.split_blob(lb, full_len - l4, full_len - l4);

    ASSERT_EQ(full_len - l4, lb->get_blob().get_logical_length()); // tail(l4) was pruned
    ASSERT_EQ((full_len - l4) / csum_chunk * csum_val_size, lb->get_blob().csum_data.length());
    ASSERT_EQ(full_len - l4, lb->get_referenced_bytes());
    ASSERT_EQ(3u, lb->get_blob().get_extents().size());
    ASSERT_EQ(o1, lb->get_blob().get_extents().front().offset);
    ASSERT_EQ(l1, lb->get_blob().get_extents().front().length);
    ASSERT_EQ(o3, lb->get_blob().get_extents().back().offset);
    ASSERT_EQ(l3, lb->get_blob().get_extents().back().length);

    ASSERT_TRUE(rb->get_blob().get_ondisk_size() == 0);

    ASSERT_EQ(1u, em.extent_map.size());
    auto ex_it = em.seek_lextent(0);

    ASSERT_EQ(lb, ex_it->blob);
    ASSERT_EQ(0u, ex_it->logical_offset);
    ASSERT_EQ(0u, ex_it->blob_offset);
    ASSERT_EQ(l1 + l2 + l3, ex_it->length);
  }
  {
    // Split at 0x6000:
    // [0(0x2000)~0x1000], -1~0x2000, [0x3000(0x7000)~0x3000], -1~0x4000,
    //   result is [0(0x2000)~0x1000], -1~0x2000, [0x3000(0x7000)~0x3000]
    // (note: offsets above are in the following format: blob_offset(lba))
    uint64_t o1 = 0x2000;
    uint64_t l1 = 0x1000;
    uint64_t o2 = bluestore_pextent_t::INVALID_OFFSET;
    uint64_t l2 = 0x2000;
    uint64_t o3 = 0x7000;
    uint64_t l3 = 0x3000;
    uint64_t o4 = bluestore_pextent_t::INVALID_OFFSET;
    uint64_t l4 = 0x4000;

    BlueStore::ExtentMap em(&onode, shard_size);
    BlueStore::BlobRef lb = make_blob(o1, l1, o2, l2, o3, l3, o4, l4);
    size_t full_len = l1 + l2 + l3 + l4;
    em.set_lextent(coll, 0, 0, l1, lb, nullptr);
    em.set_lextent(coll, l1 + l2, l1 + l2, l3, lb, nullptr);
    auto rb = em.split_blob(lb, full_len - l4, full_len - 4);

    ASSERT_EQ(full_len - l4, lb->get_blob().get_logical_length()); // tail(l4) was pruned
    ASSERT_EQ((full_len - l4) / csum_chunk * csum_val_size, lb->get_blob().csum_data.length());
    ASSERT_EQ(l1 + l3, lb->get_referenced_bytes());
    ASSERT_EQ(3u, lb->get_blob().get_extents().size());
    ASSERT_EQ(o1, lb->get_blob().get_extents().front().offset);
    ASSERT_EQ(l1, lb->get_blob().get_extents().front().length);
    ASSERT_EQ(o3, lb->get_blob().get_extents().back().offset);
    ASSERT_EQ(l3, lb->get_blob().get_extents().back().length);

    ASSERT_TRUE(rb->get_blob().get_ondisk_size() == 0);

    ASSERT_EQ(2u, em.extent_map.size());
    auto ex_it = em.seek_lextent(0);

    ASSERT_EQ(lb, ex_it->blob);
    ASSERT_EQ(0u, ex_it->logical_offset);
    ASSERT_EQ(0u, ex_it->blob_offset);
    ASSERT_EQ(l1, ex_it->length);
    ++ex_it;
    ASSERT_EQ(lb, ex_it->blob);
    ASSERT_EQ(l1 + l2, ex_it->logical_offset);
    ASSERT_EQ(l1 + l2, ex_it->blob_offset);
    ASSERT_EQ(l3, ex_it->length);
  }

  {
    // Split at 0x6000:
    // [0(-1)~0x6000, 0x6000(0x2000)~0x3000, 0x9000(-1)~0x6000, 0xF000(0x7000)~0x1000],
    //   result is [0(0x2000)~0x3000, -1~0x6000, 0x9000(0x7000)~0x1000]]
    // (note: offsets above are in the following format: blob_offset(lba))
    uint64_t o1 = bluestore_pextent_t::INVALID_OFFSET;
    uint64_t l1 = 0x6000;
    uint64_t o2 = 0x2000;
    uint64_t l2 = 0x3000;
    uint64_t o3 = bluestore_pextent_t::INVALID_OFFSET;;
    uint64_t l3 = 0x6000;
    uint64_t o4 = 0x7000;
    uint64_t l4 = 0x1000;

    BlueStore::ExtentMap em(&onode, shard_size);
    BlueStore::BlobRef lb = make_blob(o1, l1, o2, l2, o3, l3, o4, l4);
    size_t full_len = l1 + l2 + l3 + l4;
    em.set_lextent(coll, l1, l1, full_len - l1, lb, nullptr);
    auto rb = em.split_blob(lb, l1, l1);

    ASSERT_TRUE(!lb->is_referenced());
    ASSERT_TRUE(rb != nullptr);
    ASSERT_EQ(l2 + l3 + l4, rb->get_blob().get_logical_length()); // head(l1) was pruned
    ASSERT_EQ((l2 + l3 + l4) / csum_chunk * csum_val_size, rb->get_blob().csum_data.length());
    ASSERT_EQ(3u, rb->get_blob().get_extents().size());
    ASSERT_EQ(o2, rb->get_blob().get_extents().front().offset);
    ASSERT_EQ(l2, rb->get_blob().get_extents().front().length);
    ASSERT_EQ(o4, rb->get_blob().get_extents().back().offset);
    ASSERT_EQ(l4, rb->get_blob().get_extents().back().length);
    ASSERT_EQ(l2 + l3 + l4, rb->get_referenced_bytes());

    auto ex_it = em.seek_lextent(0);

    ASSERT_EQ(1u, em.extent_map.size());
    ASSERT_EQ(rb, ex_it->blob);
    ASSERT_EQ(l1, ex_it->logical_offset);
    ASSERT_EQ(0u, ex_it->blob_offset);
    ASSERT_EQ(l2 + l3 + l4, ex_it->length);
  }
  {
    // Split at 0x6000:
    // [-1~0x6000, 0x6000(0x2000)~0x3000], (-1)~0x6000, [0xF000(0x7000)~0x1000],
    //   result is [0(0x2000)~0x3000], -1~0x6000, [0x9000(0x7000)~0x1000]]
    // (note: offsets above are in the following format: blob_offset(lba))
    uint64_t o1 = bluestore_pextent_t::INVALID_OFFSET;
    uint64_t l1 = 0x6000;
    uint64_t o2 = 0x2000;
    uint64_t l2 = 0x3000;
    uint64_t o3 = bluestore_pextent_t::INVALID_OFFSET;;
    uint64_t l3 = 0x6000;
    uint64_t o4 = 0x7000;
    uint64_t l4 = 0x1000;

    BlueStore::ExtentMap em(&onode, shard_size);
    BlueStore::BlobRef lb = make_blob(o1, l1, o2, l2, o3, l3, o4, l4);
    size_t full_len = l1 + l2 + l3 + l4;
    em.set_lextent(coll, l1, l1, l2, lb, nullptr);
    em.set_lextent(coll, full_len - l4, full_len - l4, l4, lb, nullptr);
    auto rb = em.split_blob(lb, l1, l1);

    ASSERT_TRUE(!lb->is_referenced());
    ASSERT_TRUE(rb != nullptr);
    ASSERT_EQ(l2 + l3 + l4, rb->get_blob().get_logical_length()); // head(l1) was pruned
    ASSERT_EQ((l2 + l3 + l4) / csum_chunk * csum_val_size, rb->get_blob().csum_data.length());
    ASSERT_EQ(3u, rb->get_blob().get_extents().size());
    ASSERT_EQ(o2, rb->get_blob().get_extents().front().offset);
    ASSERT_EQ(l2, rb->get_blob().get_extents().front().length);
    ASSERT_EQ(o4, rb->get_blob().get_extents().back().offset);
    ASSERT_EQ(l4, rb->get_blob().get_extents().back().length);
    ASSERT_EQ(l2 + l4, rb->get_referenced_bytes());

    ASSERT_EQ(2u, em.extent_map.size());

    auto ex_it = em.seek_lextent(0);
    ASSERT_EQ(rb, ex_it->blob);
    ASSERT_EQ(l1, ex_it->logical_offset);
    ASSERT_EQ(0u, ex_it->blob_offset);
    ASSERT_EQ(l2, ex_it->length);
    ++ex_it;
    ASSERT_EQ(rb, ex_it->blob);
    ASSERT_EQ(l1 + l2 + l3, ex_it->logical_offset);
    ASSERT_EQ(l2 + l3, ex_it->blob_offset);
    ASSERT_EQ(l4, ex_it->length);
  }
}

TEST(Blob, legacy_decode) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};
  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
  bufferlist bl, bl2;
  {
    BlueStore::BlobRef B = coll->new_blob();

    B->dirty_blob().allocated_test(bluestore_pextent_t(0x1, 0x2000));
    B->dirty_blob().init_csum(Checksummer::CSUM_CRC32C, 12, 0x2000);
    B->get_ref(coll.get(), 0, 0xff0);
    B->get_ref(coll.get(), 0x1fff, 1);

    bluestore_extent_ref_map_t fake_ref_map;
    fake_ref_map.get(0, 0xff0);
    fake_ref_map.get(0x1fff, 1);

    size_t bound = 0, bound2 = 0;

    B->bound_encode(bound, 1, /*struct_v*/
		    0,        /*sbid*/
		    false);
    fake_ref_map.bound_encode(bound);

    B->bound_encode(bound2, 2, /*struct_v*/
                   0,         /*sbid*/
                   true);

    {
      auto app = bl.get_contiguous_appender(bound);
      auto app2 = bl2.get_contiguous_appender(bound2);
      B->encode(app, 1, /*struct_v*/
		0,      /*sbid*/
		false);
      fake_ref_map.encode(app);

      B->encode(app2, 2, /*struct_v*/
		0,       /*sbid*/
		true);
    }

    auto p = bl.front().begin_deep();
    auto p2 = bl2.front().begin_deep();
    BlueStore::BlobRef Bres = coll->new_blob();
    BlueStore::BlobRef Bres2 = coll->new_blob();

    uint64_t sbid, sbid2;
    Bres->decode(p, 1, /*struct_v*/
		 &sbid, true, coll.get());
    Bres2->decode(p2, 2, /*struct_v*/
		  &sbid2, true, coll.get());

    ASSERT_EQ(0xff0u + 1u, Bres->get_blob_use_tracker().get_referenced_bytes());
    ASSERT_EQ(0xff0u + 1u, Bres2->get_blob_use_tracker().get_referenced_bytes());
    ASSERT_TRUE(
        Bres->get_blob_use_tracker().equal(Bres2->get_blob_use_tracker()));
  }
}

TEST(ExtentMap, seek_lextent) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};

  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
  BlueStore::Onode onode(coll.get(), ghobject_t(), "");
  BlueStore::ExtentMap em(
      &onode,
      g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size);
  BlueStore::BlobRef br(coll->new_blob());

  ASSERT_EQ(em.extent_map.end(), em.seek_lextent(0));
  ASSERT_EQ(em.extent_map.end(), em.seek_lextent(100));

  em.extent_map.insert(*new BlueStore::Extent(100, 0, 100, br));
  auto a = em.find(100);
  ASSERT_EQ(a, em.seek_lextent(0));
  ASSERT_EQ(a, em.seek_lextent(99));
  ASSERT_EQ(a, em.seek_lextent(100));
  ASSERT_EQ(a, em.seek_lextent(101));
  ASSERT_EQ(a, em.seek_lextent(199));
  ASSERT_EQ(em.extent_map.end(), em.seek_lextent(200));

  em.extent_map.insert(*new BlueStore::Extent(200, 0, 100, br));
  auto b = em.find(200);
  ASSERT_EQ(a, em.seek_lextent(0));
  ASSERT_EQ(a, em.seek_lextent(99));
  ASSERT_EQ(a, em.seek_lextent(100));
  ASSERT_EQ(a, em.seek_lextent(101));
  ASSERT_EQ(a, em.seek_lextent(199));
  ASSERT_EQ(b, em.seek_lextent(200));
  ASSERT_EQ(b, em.seek_lextent(299));
  ASSERT_EQ(em.extent_map.end(), em.seek_lextent(300));

  em.extent_map.insert(*new BlueStore::Extent(400, 0, 100, br));
  auto d = em.find(400);
  ASSERT_EQ(a, em.seek_lextent(0));
  ASSERT_EQ(a, em.seek_lextent(99));
  ASSERT_EQ(a, em.seek_lextent(100));
  ASSERT_EQ(a, em.seek_lextent(101));
  ASSERT_EQ(a, em.seek_lextent(199));
  ASSERT_EQ(b, em.seek_lextent(200));
  ASSERT_EQ(b, em.seek_lextent(299));
  ASSERT_EQ(d, em.seek_lextent(300));
  ASSERT_EQ(d, em.seek_lextent(399));
  ASSERT_EQ(d, em.seek_lextent(400));
  ASSERT_EQ(d, em.seek_lextent(499));
  ASSERT_EQ(em.extent_map.end(), em.seek_lextent(500));
}

TEST(ExtentMap, has_any_lextents) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};
  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
  BlueStore::Onode onode(coll.get(), ghobject_t(), "");
  BlueStore::ExtentMap em(
      &onode,
      g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size);
  BlueStore::BlobRef b(coll->new_blob());

  ASSERT_FALSE(em.has_any_lextents(0, 0));
  ASSERT_FALSE(em.has_any_lextents(0, 1000));
  ASSERT_FALSE(em.has_any_lextents(1000, 1000));

  em.extent_map.insert(*new BlueStore::Extent(100, 0, 100, b));
  ASSERT_FALSE(em.has_any_lextents(0, 50));
  ASSERT_FALSE(em.has_any_lextents(0, 100));
  ASSERT_FALSE(em.has_any_lextents(50, 50));
  ASSERT_TRUE(em.has_any_lextents(50, 51));
  ASSERT_TRUE(em.has_any_lextents(50, 100051));
  ASSERT_TRUE(em.has_any_lextents(100, 100));
  ASSERT_TRUE(em.has_any_lextents(100, 1));
  ASSERT_TRUE(em.has_any_lextents(199, 1));
  ASSERT_TRUE(em.has_any_lextents(199, 2));
  ASSERT_FALSE(em.has_any_lextents(200, 2));

  em.extent_map.insert(*new BlueStore::Extent(200, 0, 100, b));
  ASSERT_TRUE(em.has_any_lextents(199, 1));
  ASSERT_TRUE(em.has_any_lextents(199, 2));
  ASSERT_TRUE(em.has_any_lextents(200, 2));
  ASSERT_TRUE(em.has_any_lextents(200, 200));
  ASSERT_TRUE(em.has_any_lextents(299, 1));
  ASSERT_FALSE(em.has_any_lextents(300, 1));

  em.extent_map.insert(*new BlueStore::Extent(400, 0, 100, b));
  ASSERT_TRUE(em.has_any_lextents(0, 10000));
  ASSERT_TRUE(em.has_any_lextents(199, 1));
  ASSERT_FALSE(em.has_any_lextents(300, 1));
  ASSERT_FALSE(em.has_any_lextents(300, 100));
  ASSERT_FALSE(em.has_any_lextents(399, 1));
  ASSERT_TRUE(em.has_any_lextents(400, 1));
  ASSERT_TRUE(em.has_any_lextents(400, 100));
  ASSERT_TRUE(em.has_any_lextents(400, 1000));
  ASSERT_TRUE(em.has_any_lextents(499, 1000));
  ASSERT_FALSE(em.has_any_lextents(500, 1000));
}

void erase_and_delete(BlueStore::ExtentMap &em, size_t v) {
  auto d = em.find(v);
  ASSERT_NE(d, em.extent_map.end());
  em.extent_map.erase(d);
  delete &*d;
}

TEST(ExtentMap, compress_extent_map) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};

  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
  BlueStore::Onode onode(coll.get(), ghobject_t(), "");
  BlueStore::ExtentMap em(
      &onode,
      g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size);
  BlueStore::BlobRef b1(coll->new_blob());
  BlueStore::BlobRef b2(coll->new_blob());
  BlueStore::BlobRef b3(coll->new_blob());
  b1->set_shared_blob(new BlueStore::SharedBlob(coll.get()));
  b2->set_shared_blob(new BlueStore::SharedBlob(coll.get()));
  b3->set_shared_blob(new BlueStore::SharedBlob(coll.get()));

  em.extent_map.insert(*new BlueStore::Extent(0, 0, 100, b1));
  em.extent_map.insert(*new BlueStore::Extent(100, 0, 100, b2));
  ASSERT_EQ(0, em.compress_extent_map(0, 10000));
  ASSERT_EQ(2u, em.extent_map.size());

  em.extent_map.insert(*new BlueStore::Extent(200, 100, 100, b2));
  em.extent_map.insert(*new BlueStore::Extent(300, 200, 100, b2));
  ASSERT_EQ(0, em.compress_extent_map(0, 0));
  ASSERT_EQ(0, em.compress_extent_map(100000, 1000));
  ASSERT_EQ(2, em.compress_extent_map(0, 100000));
  ASSERT_EQ(2u, em.extent_map.size());
  erase_and_delete(em, 100);
  em.extent_map.insert(*new BlueStore::Extent(100, 0, 100, b2));
  em.extent_map.insert(*new BlueStore::Extent(200, 100, 100, b3));
  em.extent_map.insert(*new BlueStore::Extent(300, 200, 100, b2));
  ASSERT_EQ(0, em.compress_extent_map(0, 1));
  ASSERT_EQ(0, em.compress_extent_map(0, 100000));
  ASSERT_EQ(4u, em.extent_map.size());

  em.extent_map.insert(*new BlueStore::Extent(400, 300, 100, b2));
  em.extent_map.insert(*new BlueStore::Extent(500, 500, 100, b2));
  em.extent_map.insert(*new BlueStore::Extent(600, 600, 100, b2));
  em.extent_map.insert(*new BlueStore::Extent(700, 0, 100, b1));
  em.extent_map.insert(*new BlueStore::Extent(800, 0, 100, b3));
  ASSERT_EQ(0, em.compress_extent_map(0, 99));
  ASSERT_EQ(0, em.compress_extent_map(800, 1000));
  ASSERT_EQ(2, em.compress_extent_map(100, 500));
  ASSERT_EQ(7u, em.extent_map.size());
  erase_and_delete(em, 300);
  erase_and_delete(em, 500);
  erase_and_delete(em, 700);
  em.extent_map.insert(*new BlueStore::Extent(400, 300, 100, b2));
  em.extent_map.insert(*new BlueStore::Extent(500, 400, 100, b2));
  em.extent_map.insert(*new BlueStore::Extent(700, 500, 100, b2));
  ASSERT_EQ(1, em.compress_extent_map(0, 1000));
  ASSERT_EQ(6u, em.extent_map.size());
}

TEST(ExtentMap, reshard_failure) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc(
    BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL));
  std::unique_ptr<BlueStore::BufferCacheShard> bc(
    BlueStore::BufferCacheShard::create(&store, "lru", NULL));

  {
    auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
    BlueStore::Onode onode(coll.get(), ghobject_t(), "");
    // csum block size = 1K, full blob length covered with csum
    size_t csum_order = 12;
    int csum_type = Checksummer::CSUM_CRC32C;

    auto make_blob = [&](uint64_t o1,
      uint64_t l1,
      uint64_t o2,
      uint64_t l2,
      uint64_t o3,
      uint64_t l3,
      uint64_t o4,
      uint64_t l4) {
        BlueStore::BlobRef b1(coll->new_blob());
        b1->dirty_blob().allocated_test(bluestore_pextent_t(o1, l1));
        b1->dirty_blob().allocated_test(bluestore_pextent_t(o2, l2));
        b1->dirty_blob().allocated_test(bluestore_pextent_t(o3, l3));
        b1->dirty_blob().allocated_test(bluestore_pextent_t(o4, l4));
        b1->dirty_blob().init_csum(csum_type, csum_order, l1 + l2 + l3 + l4);
        return b1;
      };
    {
      // [0(0x2000)~0x1000, 0x1000(0x4000)~0x2000, 0x3000(0x7000)~0x3000, 0xa000(0xb000)~0x4000]
      // (note: offsets above are in the following format: blob_offset(lba))
      uint64_t o1 = 0x2000;
      uint64_t l1 = 0x1000;
      uint64_t o2 = 0x4000;
      uint64_t l2 = 0x2000;
      uint64_t o3 = 0x7000;
      uint64_t l3 = 0x3000;
      uint64_t o4 = 0xb000;
      uint64_t l4 = 0x4000;

      size_t blob_len = l1 + l2 + l3 + l4;

      BlueStore::ExtentMap& em = onode.extent_map;
      BlueStore::BlobRef lb = make_blob(o1, l1, o2, l2, o3, l3, o4, l4);
      BlueStore::BlobRef rb = make_blob(o1 + blob_len, l1,
                                        o2 + blob_len, l2,
                                        o3 + blob_len, l3,
                                        o4 + blob_len, l4);

      size_t expected_spanning_blobs = 0;
      size_t expected_extents = 4;
      em.set_lextent(coll, 0, 0, blob_len, lb, nullptr);
      em.set_lextent(coll, blob_len, 0, blob_len, rb, nullptr);

      // make blob unsplittable which causes
      // reshard() to make it spanning.
      // Relevant extent must be splitted anyway but this didn't happen
      // in the original reshard() implementaion.
      if(1) {
        lb->dirty_blob().set_flag(bluestore_blob_t::FLAG_HAS_UNUSED);
        ASSERT_FALSE(lb->can_split());
        expected_spanning_blobs = 1;
      }
      em.request_reshard(0, blob_len * 2);

      BlueStore::ExtentMap::ReshardPlan rp;
      rp.new_shard_info.emplace_back(0, 0);
      // shard before 3rd blob in the first extent
      rp.new_shard_info.emplace_back(l1 + l2, 0);
      // and shard before 3rd blob in the second extent
      rp.new_shard_info.emplace_back(blob_len + l1 + l2, 0);
      rp.shard_index_begin = 0;
      rp.shard_index_end = 2;
      rp.spanning_scan_begin = 0; // doesn't matter
      rp.spanning_scan_end =  0; // doesn't matter

      em.reshard_action(rp, nullptr, nullptr);

      ASSERT_EQ(em.shards.size(), 3);
      ASSERT_EQ(em.spanning_blob_map.size(), expected_spanning_blobs);
      EXPECT_EQ(em.extent_map.size(), expected_extents);
      if (false) {
        // make sure hat encode_some detects that extent spans over shard boundary
        bufferlist bl;
        size_t prev_shard = 0;
        for (auto& s : em.shards) {
          if (s.shard_info->offset > 0) {
            em.encode_some(prev_shard, s.shard_info->offset, bl, nullptr, true, true);
            prev_shard = s.shard_info->offset;
          }
        }
      }
    }
  }
}


TEST(ExtentMap, reshard_split_creates_empty_blob) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc(
    BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL));
  std::unique_ptr<BlueStore::BufferCacheShard> bc(
    BlueStore::BufferCacheShard::create(&store, "lru", NULL));

  {
    auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
    BlueStore::Onode onode(coll.get(), ghobject_t(), "");
    // csum block size = 1K, full blob length covered with csum
    size_t csum_order = 14;
    int csum_type = Checksummer::CSUM_CRC32C;

    {

      BlueStore::ExtentMap& em = onode.extent_map;
      BlueStore::BlobRef bb1(coll->new_blob());
      {
      auto& dbb = bb1->dirty_blob();
      dbb.allocated_test(bluestore_pextent_t(0x12345000,0x4000));
      dbb.allocated_test(bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET,0xc000));
      dbb.init_csum(csum_type, csum_order, 0x10000);
      em.set_lextent(coll, 0, 0, 0x4000, bb1, nullptr);
      }
      std::cout << "start:" << std::endl;
      std::cout << onode.print(42) << std::endl;

      BlueStore::ExtentMap::ReshardPlan rp;
      rp.new_shard_info.emplace_back(0, 0);
      rp.new_shard_info.emplace_back(0x4000, 0);
      rp.new_shard_info.emplace_back(0xf000, 0);
      rp.shard_index_begin = 0;
      rp.shard_index_end = 2;
      rp.spanning_scan_begin = 0; // doesn't matter
      rp.spanning_scan_end =  0; // doesn't matter

      em.request_reshard(0, 0x10000);
      em.reshard_action(rp, nullptr, nullptr);
      std::cout << "resharded:" << std::endl;
      std::cout << onode.print(42) << std::endl;
      for(auto& bi : em.spanning_blob_map) {
        EXPECT_NE(bi.second->get_blob().get_ondisk_size(), 0);
      }
    }
  }
}


class BlueStoreFixture :
  virtual public ::testing::Test,
  virtual public ::testing::WithParamInterface<std::vector<int>>
 {
public:
  BlueStore* store;
  BlueStore::OnodeCacheShard *oc;
  BlueStore::BufferCacheShard *bc;
  BlueStore::CollectionRef coll;
  uint32_t au_size = 0;
  uint32_t csum_order = 12;
  BlueStore::OnodeRef onode;

  explicit BlueStoreFixture() {}
  void Init(uint32_t _au_size) {
    au_size = _au_size;
    store = new BlueStore(g_ceph_context, "", au_size);
    oc = BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL);
    bc = BlueStore::BufferCacheShard::create(store, "lru", NULL);
    coll = ceph::make_ref<BlueStore::Collection>(store, oc, bc, coll_t());
  }
  void SetUp() override {
    std::vector param = GetParam();
    Init(param[0]);
    onode = new BlueStore::Onode(coll.get(), ghobject_t(), "");
  }
  void TearDown() override {
    onode.reset(nullptr);
    coll.reset(nullptr);
    delete bc;
    delete oc;
    if (store->debug_get_alloc()) {
      delete store->debug_get_alloc();
      store->debug_get_alloc() = nullptr;
    }
    delete store;
  }
};

class PunchHoleFixture : public BlueStoreFixture
{
  public:
  struct logical_range_t {
    uint32_t offset = 0;
    uint32_t length = 0;
    uint32_t compressed = 0;
  };
  struct punch_range_t {
    uint32_t offset = 0;
    uint32_t length = 0;
  };

  interval_set<uint64_t> disk_allocated;
  std::set<BlueStore::BlobRef> blobs_created;
  std::set<BlueStore::SharedBlobRef> blobs_shared_created;
  volatile_statfs statfs;

  interval_set<uint64_t> disk_to_free;
  std::set<BlueStore::BlobRef> blobs_to_free;
  std::set<BlueStore::SharedBlobRef> blobs_shared_to_free;
  volatile_statfs statfs_to_free;

  uint32_t allocate_block = 10; //let's not start from 0
  uint32_t allocate_offset = 0;

  uint32_t align_nom;
  uint32_t align_denom;
  uint32_t compr_nom = 0;
  uint32_t compr_denom = 0;
  uint32_t compr_low = 0;
  uint32_t compr_high = 0;
  uint32_t shared_nom = 0;
  uint32_t shared_denom = 0;
  // random maybe aligned
  uint32_t rma(
    uint32_t low,
    uint32_t high = 0) {
      if (high == 0) {
        high = low;
        low = 0;
      }
      if (low == high) {
        return low;
      }
      if (rand() % align_denom < align_nom) {
        if (a2align(high) > a2roundup(low)) {
          uint32_t v = rand() % (a2align(high) - a2roundup(low));
          return a2align(v) + a2roundup(low);
        }
      }
      return rand() % (high - low) + low;
    }

  void SetUp() override {
    std::vector param = GetParam();
    BlueStoreFixture::SetUp(); //uses param[0]
    align_nom = param[1];
    align_denom = param[2];
    if (param.size() > 7) {
      ceph_assert(param.size() >= 11);
      compr_nom = param[7];
      compr_denom = param[8];
      compr_low = param[9];
      compr_high = param[10];
    }
    if (param.size() > 11) {
      ceph_assert(param.size() >= 13);
      shared_nom = param[11];
      shared_denom = param[12];
    }
  }
  void clear() {
    disk_allocated.clear();
    blobs_created.clear();
    blobs_shared_created.clear();
    statfs.reset();
    disk_to_free.clear();
    blobs_to_free.clear();
    blobs_shared_to_free.clear();
    statfs_to_free.reset();
    allocate_block = 10;
    allocate_offset = 0;
  }

  void append(interval_set<uint64_t>& d, const PExtentVector& vec) {
    for (auto v: vec) {
      if (v.length > 0)
        d.insert(v.offset, v.length);
    }
  }
  interval_set<uint64_t> to_iset(const PExtentVector& vec) {
    interval_set<uint64_t> set;
    for (auto& v : vec) {
      set.insert(v.offset, v.length);
    }
    return set;
  }
  std::set<BlueStore::BlobRef> to_set(const std::vector<BlueStore::BlobRef>& vec) {
    std::set<BlueStore::BlobRef> set;
    for (auto& b : vec) {
      ceph_assert(!set.contains(b));
      set.insert(b);
    }
    return set;
  }
  PExtentVector allocate(uint32_t size) {
    if (rand()% 6 < 5) {
      return allocate_continue(size);
    }
    ++allocate_block;
    allocate_offset = 0;
    PExtentVector v;
    if (size > 0)
      v.emplace_back((uint64_t)allocate_block << 32 | allocate_offset, size);
    allocate_offset += size;
    return v;
  }
  PExtentVector allocate_continue(uint32_t size) {
    PExtentVector v;
    if (size > 0)
      v.emplace_back((uint64_t)allocate_block << 32 | allocate_offset, size);
    allocate_offset += size;
    return v;
  }
  uint32_t a2roundup(uint32_t x) {
    return p2roundup(x, au_size);
  }
  uint32_t a2align(uint32_t x) {
    return p2align(x, au_size);
  }
  uint32_t a2phase(uint32_t x) {
    return p2phase(x, au_size);
  }

// Fills onode data on specific range.
// Simulates blob-like operation.
// Specifies which part of the data will be punched in future.
  void populate(logical_range_t blob_like, punch_range_t will_punch)
  {
    if (compr_denom > 0 && rand() % compr_denom < compr_nom) {
      blob_like.compressed = blob_like.length *
        (rand() % (compr_high - compr_low) + compr_low);
      populate_compressed(blob_like, will_punch);
      return;
    }
    uint32_t al_start = a2align(blob_like.offset);
    uint32_t al_hole_begin = a2roundup(will_punch.offset);
    uint32_t al_hole_end = a2align(will_punch.offset + will_punch.length);
    uint32_t al_end = a2roundup(blob_like.offset + blob_like.length);
    if (will_punch.length == 0) {
      // no punch, no hole
      al_hole_begin = al_end;
      al_hole_end = al_end;
    } else {
      if (blob_like.offset == will_punch.offset) {
        al_hole_begin = al_start;
      }
      if (will_punch.offset + will_punch.length == blob_like.offset + blob_like.length) {
        al_hole_end = al_end;
      }
      if (al_hole_end < al_hole_begin) {
        al_hole_begin = al_end;
        al_hole_end = al_end;
      }
    }
    PExtentVector disk;
    PExtentVector d_a = allocate(al_hole_begin - al_start);
    PExtentVector d_b = allocate_continue(al_hole_end - al_hole_begin);
    PExtentVector d_c = allocate_continue(al_end - al_hole_end);

    bool blob_remains = al_start != al_hole_begin || al_hole_end != al_end;
    BlueStore::BlobRef b(coll->new_blob());
    coll->open_shared_blob(0, b);
    blobs_created.insert(b);
    if (!blob_remains) {
      blobs_to_free.insert(b);
    }
    append(disk_allocated, d_a);
    append(disk_allocated, d_b);
    append(disk_allocated, d_c);

    disk.insert(disk.end(), d_a.begin(), d_a.end());
    disk.insert(disk.end(), d_b.begin(), d_b.end());
    disk.insert(disk.end(), d_c.begin(), d_c.end());

    uint32_t blob_length = al_end - al_start;
    bluestore_blob_t &bb = b->dirty_blob();
    bb.init_csum(Checksummer::CSUM_CRC32C, csum_order, blob_length);
    ceph_assert(p2phase(blob_length, au_size) == 0);
    uint32_t num_aus = blob_length / au_size;
    for (size_t i = 0; i < num_aus; ++i) {
      bb.set_csum_item(i, 0);
    }
    bb.allocated(0, blob_length, disk);
    BlueStore::Extent *ext = new BlueStore::Extent(
      blob_like.offset, a2phase(blob_like.offset), blob_like.length, b);
    onode->extent_map.extent_map.insert(*ext);
    b->get_ref(coll.get(), a2phase(blob_like.offset), blob_like.length);
    bb.mark_used(a2phase(blob_like.offset), blob_like.length);

    //when shared is triggered, select how much is will be shared
    bool do_shared = shared_denom !=0 && rand() % shared_denom < shared_nom;
    uint32_t hole_range = al_hole_end - al_hole_begin;
    if (do_shared && hole_range > 0) {
      uint32_t x = (rand() % shared_denom < shared_nom)
        ? 0 : a2align(rand() % hole_range);
      uint32_t y = (rand() % shared_denom < shared_nom)
        ? hole_range : hole_range - a2roundup(rand() % (hole_range - x));
      if (x == y) {
        x = 0;
        y = hole_range;
      }
      coll->make_blob_shared(rand(), b);
      BlueStore::BlobRef cb = coll->new_blob();
      b->dup(*cb);
      ceph_assert(d_b.size() == 1);
      ceph_assert(d_b[0].length == hole_range);
      PExtentVector d_b_non_shared;
      if (x != 0) {
        d_b_non_shared.emplace_back(d_b[0].offset, x);
      }
      if (y != hole_range) {
        d_b_non_shared.emplace_back(d_b[0].offset + y, hole_range - y);
      }
      append(disk_to_free, d_b_non_shared);
      if (x < y) {
        cb->get_dirty_shared_blob()->get_ref(d_b[0].offset + x, y - x);
        statfs_to_free.allocated() += y - x;
      }
    } else {
      append(disk_to_free, d_b);
    }
    statfs_to_free.stored() -= will_punch.length;
    statfs_to_free.allocated() -= al_hole_end - al_hole_begin;
  }

  void populate_compressed(logical_range_t blob_like, punch_range_t will_punch)
  {
    //compressed are never aligning data
    ceph_assert(blob_like.compressed > 0);
    uint32_t al_size = a2roundup(blob_like.compressed);
    bool blob_remains =
      will_punch.offset > blob_like.offset ||
      will_punch.offset + will_punch.length < blob_like.offset + blob_like.length;
    PExtentVector disk = allocate(al_size);

    BlueStore::BlobRef b(coll->new_blob());
    coll->open_shared_blob(0, b);
    blobs_created.insert(b);
    if (!blob_remains) {
      blobs_to_free.insert(b);
    }
    append(disk_allocated, disk);

    uint32_t blob_length = al_size;
    bluestore_blob_t &bb = b->dirty_blob();
    bb.set_compressed(blob_like.length, blob_like.compressed);
    bb.init_csum(Checksummer::CSUM_CRC32C, csum_order, blob_length);
    ceph_assert(p2phase(blob_length, au_size) == 0);
    uint32_t num_aus = blob_length / au_size;
    for (size_t i = 0; i < num_aus; ++i) {
      bb.set_csum_item(i, 0);
    }
    bb.allocated(0, blob_length, disk);
    BlueStore::Extent *ext = new BlueStore::Extent(
      blob_like.offset, 0, blob_like.length, b);
    onode->extent_map.extent_map.insert(*ext);
    b->get_ref(coll.get(), 0, blob_like.length);

    //when shared is triggered, it is all or nothing
    bool do_shared = shared_denom !=0 && rand() % shared_denom < shared_nom;
    bool create_additional_ref = false;
    if (do_shared) {
      create_additional_ref = rand() % 2 == 0;
      coll->make_blob_shared(rand(), b);
      BlueStore::BlobRef cb = coll->new_blob();
      b->dup(*cb);
      ceph_assert(disk.size() == 1);
      ceph_assert(disk[0].length == al_size);
      if (create_additional_ref) {
        cb->get_dirty_shared_blob()->get_ref(disk[0].offset, al_size);
      }
    }
    statfs_to_free.stored() -= will_punch.length;
    statfs_to_free.compressed_original() -= will_punch.length;
    if (!blob_remains) {
      statfs_to_free.compressed() -= blob_like.compressed;
      if (!create_additional_ref) {
        statfs_to_free.allocated() -= al_size;
        statfs_to_free.compressed_allocated() -= al_size;
        append(disk_to_free, disk);
      }
    }
  }
};


class ExtentMapFixture : virtual public ::testing::Test {

public:
  BlueStore store;
  std::unique_ptr<BlueStore::OnodeCacheShard> oc;
  std::unique_ptr<BlueStore::BufferCacheShard> bc;
  BlueStore::CollectionRef coll;

  static constexpr uint32_t au_size = 4096;
  uint32_t blob_size = 65536;
  size_t csum_order = 12; // 1^12 = 4096 bytes

  struct au {
    uint32_t chksum;
    uint32_t refs;
  };
  std::vector<au> disk;

  // test onode that glues some simplifications in representation
  // with actual BlueStore's onode
  struct t_onode {
    BlueStore::OnodeRef onode;  // actual BS onode
    std::vector<uint32_t> data; // map to AUs
    static constexpr uint32_t empty = std::numeric_limits<uint32_t>::max();
  };
  void print(std::ostream &out, t_onode &onode) {
    for (size_t i = 0; i < onode.data.size(); ++i) {
      if (i != 0)
        out << " ";
      if (onode.data[i] == t_onode::empty) {
        out << "-";
      } else {
        out << std::hex << onode.data[i] << "/" << disk[onode.data[i]].chksum
            << ":" << std::dec << disk[onode.data[i]].refs;
      }
    }
  }
  explicit ExtentMapFixture() : store(g_ceph_context, "", au_size) {
    oc.reset(BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL));
    bc.reset(BlueStore::BufferCacheShard::create(&store, "lru", NULL));
    coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
  }

  void SetUp() override {}
  void TearDown() override {}

  // takes new space from disk, initializes csums
  // returns index of first au
  uint32_t allocate(uint32_t num_au) {
    uint32_t pos = disk.size();
    disk.resize(pos + num_au);
    for (uint32_t i = 0; i < num_au; i++) {
      uint32_t p = pos + i;
      disk[p].chksum = 2 * p + 1;
      disk[p].refs = 0;
    }
    return pos;
  }
  void release(uint32_t &au_idx) {
    if (au_idx != t_onode::empty) {
      disk_unref(au_idx);
    }
    au_idx = t_onode::empty;
  }
  void disk_ref(uint32_t au_idx) { ++disk[au_idx].refs; }
  void disk_unref(uint32_t au_idx) {
    ceph_assert(disk[au_idx].refs > 0);
    --disk[au_idx].refs;
  }

  t_onode create() {
    t_onode res;
    res.onode = new BlueStore::Onode(coll.get(), ghobject_t(), "");
    return res;
  }

  void fillup(t_onode &onode, uint32_t end) {
    if (end > onode.data.size()) {
      size_t e = onode.data.size();
      onode.data.resize(end);
      for (; e < end; ++e) {
        onode.data[e] = t_onode::empty;
      }
    }
  }
  void punch_hole(t_onode &onode, uint32_t off, uint32_t len) {
    ceph_assert((off % au_size) == 0);
    ceph_assert((len % au_size) == 0);
    uint32_t i = off / au_size;
    uint32_t end = (off + len) / au_size;
    fillup(onode, end);
    while (i < end && i < onode.data.size()) {
      if (onode.data[i] != t_onode::empty)
        release(onode.data[i]);
      onode.data[i] = t_onode::empty;
      i++;
    }
    store.debug_punch_hole(coll, onode.onode, off, len);
  }

  void write(t_onode &onode, uint32_t off, uint32_t len) {
    ceph_assert((off % au_size) == 0);
    ceph_assert((len % au_size) == 0);
    punch_hole(onode, off, len);

    uint32_t i = off / au_size;
    uint32_t end = (off + len) / au_size;
    fillup(onode, end);

    uint32_t au_idx = allocate(end - i);
    uint32_t idx = au_idx;
    while (i < end) {
      onode.data[i] = idx;
      disk_ref(idx);
      ++idx;
      ++i;
    }

    // below simulation of write performed by BlueStore::do_write()
    auto helper_blob_write =
        [&](uint32_t log_off,   // logical offset of blob to put to onode
            uint32_t empty_aus, // amount of unreferenced aus in the beginning
            uint32_t first_au,  // first au that will be referenced
            uint32_t num_aus // number of aus, first, first+1.. first+num_au-1
        ) {
          uint32_t blob_length = (empty_aus + num_aus) * au_size;
          BlueStore::BlobRef b(coll->new_blob());
          bluestore_blob_t &bb = b->dirty_blob();
          bb.init_csum(Checksummer::CSUM_CRC32C, csum_order, blob_length);
          for (size_t i = 0; i < num_aus; ++i) {
            bb.set_csum_item(empty_aus + i, disk[first_au + i].chksum);
          }

          PExtentVector pextents;
          pextents.emplace_back(first_au * au_size, num_aus * au_size);
          bb.allocated(empty_aus * au_size, num_aus * au_size, pextents);

          auto *ext = new BlueStore::Extent(log_off, empty_aus * au_size,
                                            num_aus * au_size, b);
          onode.onode->extent_map.extent_map.insert(*ext);
          b->get_ref(coll.get(), empty_aus * au_size, num_aus * au_size);
          bb.mark_used(empty_aus * au_size, num_aus * au_size);
        };

    size_t off_blob_aligned = p2align(off, blob_size);
    size_t off_blob_roundup = p2align(off + blob_size, blob_size);
    uint32_t skip_aus = (off - off_blob_aligned) / au_size;
    size_t l = std::min<size_t>(off_blob_roundup - off, len);
    uint32_t num_aus = l / au_size;

    while (len > 0) {
      helper_blob_write(off, skip_aus, au_idx, num_aus);
      skip_aus = 0;
      au_idx += num_aus;
      len -= num_aus * au_size;
      off += (skip_aus + num_aus) * au_size;
      l = std::min<size_t>(blob_size, len);
      num_aus = l / au_size;
    };
  }

  void dup(t_onode &ofrom, t_onode &oto, uint64_t off, uint64_t len) {
    ceph_assert((off % au_size) == 0);
    ceph_assert((len % au_size) == 0);
    punch_hole(oto, off, len);

    uint32_t i = off / au_size;
    uint32_t end = (off + len) / au_size;
    fillup(ofrom, end);
    ceph_assert(end <= ofrom.data.size());
    while (i < end) {
      oto.data[i] = ofrom.data[i];
      if (oto.data[i] != t_onode::empty) {
        disk_ref(oto.data[i]);
      }
      ++i;
    }
    BlueStore::TransContext txc(store.cct, coll.get(), nullptr, nullptr);
    ofrom.onode->extent_map.dup_esb(&store, &txc, coll, ofrom.onode, oto.onode,
                                    off, len, off);
  }

  int32_t compare(t_onode &onode) {
    BlueStore::ExtentMap::debug_au_vector_t debug =
        onode.onode->extent_map.debug_list_disk_layout();
    size_t pos = 0;
    for (size_t i = 0; i < debug.size(); ++i) {
      if (debug[i].disk_offset == -1ULL) {
        size_t len = debug[i].disk_length;
        size_t l = len / au_size;
        if (pos + l > onode.data.size()) {
          return pos + l;
        }
        while (l > 0) {
          if (onode.data[pos] != t_onode::empty) {
            return pos;
          }
          --l;
          ++pos;
        };
      } else {
        ceph_assert(pos < onode.data.size());
        uint32_t au = onode.data[pos];
        if (debug[i].disk_offset != au * au_size ||
            debug[i].disk_length != au_size ||
            debug[i].chksum != disk[au].chksum) {
          return pos;
        }
        if ((int32_t)debug[i].ref_cnts == -1) {
          if (disk[au].refs != 1) {
            return pos;
          }
        } else {
          if (disk[au].refs != debug[i].ref_cnts) {
            return pos;
          }
        }
        ++pos;
      }
    }
    // remaining aus must be empty
    while (pos < onode.data.size()) {
      if (onode.data[pos] != t_onode::empty) {
        return pos;
      }
      ++pos;
    }
    return -1;
  }

  bool check(t_onode &onode) {
    int32_t res = compare(onode);
    if (res != -1) {
      cout << "Discrepancy at 0x" << std::hex << res * au_size << std::dec
           << std::endl;
      cout << "Simulated: ";
      print(cout, onode);
      cout << std::endl;
      cout << "Onode: " << onode.onode->extent_map.debug_list_disk_layout()
           << std::endl;
      return false;
    }
    return true;
  }
  void print(t_onode &onode) {
    cout << "Simulated: ";
    print(cout, onode);
    cout << std::endl;
    cout << "Onode: " << onode.onode->extent_map.debug_list_disk_layout()
         << std::endl;
  }
};

// https://tracker.ceph.com/issues/72848
//
// merge_blob() uses move_data() that moves csum data in whole csum chunks.
// So, it must be prepared to handle tha case when multiple allocations
// encoded by pextents are in total a multiply of csum size, but individual
// allocations are not. This has not been the case and merge_blob()
// asserted on (len % (1 << csum_chunk_order)) == 0.
TEST_F(ExtentMapFixture, merge_blob_csum_chunk_unaligned) {
  constexpr uint32_t csum_chunk_order = 15;               // 32K csum chunks
  constexpr uint32_t csum_chunk = 1 << csum_chunk_order;

  // Emulates a write of one csum chunk at blob offset 'b_off' of a blob
  // starting at logical offset 'blob_start'.  'fragments' is how the
  // allocator split the space; they must add up to csum_chunk.
  auto write_blob = [&](t_onode& o, uint32_t blob_start, uint32_t b_off,
                        uint32_t blob_length,
                        const std::vector<uint32_t>& fragments) {
    BlueStore::BlobRef b(coll->new_blob());
    bluestore_blob_t& bb = b->dirty_blob();
    bb.init_csum(Checksummer::CSUM_CRC32C, csum_chunk_order, blob_length);
    bb.set_csum_item(b_off / csum_chunk, 0x11111111 + b_off);
    PExtentVector pex;
    uint32_t total = 0;
    for (auto len : fragments) {
      ceph_assert((len % au_size) == 0);
      pex.emplace_back(allocate(len / au_size) * au_size, len);
      total += len;
    }
    ceph_assert(total == csum_chunk);
    bb.allocated(b_off, csum_chunk, pex);
    auto* e = new BlueStore::Extent(blob_start + b_off, b_off, csum_chunk, b);
    o.onode->extent_map.extent_map.insert(*e);
    b->get_ref(coll.get(), b_off, csum_chunk);
    return b;
  };
  auto clone = [&](t_onode& from, t_onode& to, uint64_t len) {
    BlueStore::TransContext txc(store.cct, coll.get(), nullptr, nullptr);
    uint64_t off = 0, dstoff = 0;
    from.onode->extent_map.dup_esb(&store, &txc, coll, from.onode, to.onode,
                                   off, len, dstoff);
  };
  auto blob_at = [&](t_onode& o, uint32_t logical_offset) {
    return o.onode->extent_map.seek_lextent(logical_offset)->blob.get();
  };

  // 1. blobs that are csum chunk aligned still do get merged.
  //    Blob #2 lives at blob offset 32K of a 64K blob that starts at logical
  //    0 - this is what the 'suggested_boff' logic in _do_alloc_write() does
  //    to keep blobs aligned with max_blob_size.
  {
    t_onode a = create();
    write_blob(a, 0, 0, csum_chunk, {csum_chunk});
    t_onode c1 = create();
    clone(a, c1, csum_chunk);                     // makes blob #1 shared
    ASSERT_TRUE(blob_at(a, 0)->get_blob().is_shared());

    write_blob(a, 0, csum_chunk, 2 * csum_chunk, {csum_chunk});
    uint32_t blob_width = 0;
    ASSERT_NE(blob_at(a, 0), blob_at(a, csum_chunk));
    ASSERT_TRUE(blob_at(a, 0)->can_merge_blob(blob_at(a, csum_chunk),
                                              blob_width));

    t_onode c2 = create();
    clone(a, c2, 2 * csum_chunk);
    // blob #2 got dissolved into the shared blob #1
    ASSERT_EQ(blob_at(a, 0), blob_at(a, csum_chunk));
    ASSERT_TRUE(blob_at(a, csum_chunk)->get_blob().is_shared());
  }

  // 2. same layout, but blob #2's 32K got allocated as 12K + 20K, so its
  //    pextents do not align with the 32K csum chunk.  The merge still
  //    has to complete successfully.
  {
    t_onode a = create();
    write_blob(a, 0, 0, csum_chunk, {csum_chunk});
    t_onode c1 = create();
    clone(a, c1, csum_chunk);                     // makes blob #1 shared
    ASSERT_TRUE(blob_at(a, 0)->get_blob().is_shared());

    write_blob(a, 0, csum_chunk, 2 * csum_chunk, {0x3000, 0x5000});
    BlueStore::Blob* shared = blob_at(a, 0);
    BlueStore::Blob* fragmented = blob_at(a, csum_chunk);
    uint32_t blob_width = 0;
    ASSERT_TRUE(shared->can_merge_blob(fragmented, blob_width));

    t_onode c2 = create();
    clone(a, c2, 2 * csum_chunk);
    // check is blobs are merged
    shared = blob_at(a, 0);
    fragmented = blob_at(a, csum_chunk);
    EXPECT_EQ(shared, fragmented);

   // and its csum data is still where it belongs
    ASSERT_EQ(fragmented->get_blob().get_csum_item(1), 0x11111111 + csum_chunk);
  }
}

TEST_F(ExtentMapFixture, walk) {
  std::vector<t_onode> X;
  for (size_t i = 0; i < 100; i++) {
    X.push_back(create());
  }

  for (size_t i = 0; i < 100 - 1; i++) {
    write(X[i], (i + 2) * au_size, 4 * au_size);
    dup(X[i], X[i + 1], (i + 1) * au_size, 8 * au_size);
  }
  for (size_t i = 0; i < 100; i++) {
    ASSERT_EQ(check(X[i]), true);
  }
}

TEST_F(ExtentMapFixture, pyramid) {
  constexpr size_t H = 100;
  std::vector<t_onode> X;
  for (size_t i = 0; i < H; i++) {
    X.push_back(create());
  }
  write(X[0], 0, (H * 2 + 1) * au_size);

  for (size_t i = 0; i < H - 1; i++) {
    dup(X[i], X[i + 1], i * au_size, (H * 2 + 1 - i * 2) * au_size);
  }
  for (size_t i = 0; i < H; i++) {
    ASSERT_EQ(check(X[i]), true);
  }
}

TEST_F(ExtentMapFixture, rain) {
  constexpr size_t H = 100;
  constexpr size_t W = 100;
  std::vector<t_onode> X;
  for (size_t i = 0; i < H; i++) {
    X.push_back(create());
  }
  for (size_t i = 0; i < H - 1; i++) {
    write(X[i], (rand() % (W - 1)) * au_size, au_size);
    dup(X[i], X[i + 1], 0, W * au_size);
  }
  for (size_t i = 0; i < H; i++) {
    ASSERT_EQ(check(X[i]), true);
  }
}

TEST_F(ExtentMapFixture, pollock) {
  constexpr size_t H = 100;
  constexpr size_t W = 100;
  std::vector<t_onode> X;
  for (size_t i = 0; i < H; i++) {
    X.push_back(create());
  }
  for (size_t i = 0; i < H - 1; i++) {
    size_t w = rand() % (W / 3) + 1;
    size_t l = rand() % (W - w);
    write(X[i], l * au_size, w * au_size);
    w = rand() % (W / 3) + 1;
    l = rand() % (W - w);
    dup(X[i], X[i + 1], l * au_size, w * au_size);
  }
  for (size_t i = 0; i < H; i++) {
    ASSERT_EQ(check(X[i]), true);
  }
}

TEST_F(ExtentMapFixture, carousel) {
  constexpr size_t R = 10;
  constexpr size_t CNT = 300;
  constexpr size_t W = 100;
  std::vector<t_onode> X;
  for (size_t i = 0; i < R; i++) {
    X.push_back(create());
  }
  for (size_t i = 0; i < CNT; i++) {
    size_t w = rand() % (W / 3) + 1;
    size_t l = rand() % (W - w);
    write(X[i % R], l * au_size, w * au_size);
    w = rand() % (W / 3) + 1;
    l = rand() % (W - w);
    dup(X[i % R], X[(i + 1) % R], l * au_size, w * au_size);
  }
  for (size_t i = 0; i < R; i++) {
    ASSERT_EQ(check(X[i]), true);
  }
}

TEST_F(ExtentMapFixture, petri) {
  constexpr size_t R = 10;
  constexpr size_t CNT = 300;
  constexpr size_t W = 100;
  std::vector<t_onode> X;
  for (size_t i = 0; i < R; i++) {
    X.push_back(create());
    write(X[i], 0 * au_size, W * au_size);
  }
  for (size_t i = 0; i < CNT; i++) {
    size_t from = rand() % R;
    size_t to = from;
    while (to == from) {
      to = rand() % R;
    }
    size_t w = rand() % (W / 5) + 1;
    size_t l = rand() % (W - w);
    dup(X[from], X[to], l * au_size, w * au_size);
  }
  for (size_t i = 0; i < R; i++) {
    ASSERT_EQ(check(X[i]), true);
  }
}

TEST_P(PunchHoleFixture, selftest)
{
  populate({1000, 32000}, {11000, 9000});
  PExtentVector released;
  std::vector<BlueStore::BlobRef> pruned_blobs;
  std::set<BlueStore::SharedBlobRef> shared_changed;
  volatile_statfs statfs_delta;
  store->debug_punch_hole_2(coll, onode, 1000, 32000,
    released, pruned_blobs, shared_changed, statfs_delta);
  clear();
}

TEST_P(PunchHoleFixture, all)
{
  for (int i = 0; i < 1000; i++) {
    onode = new BlueStore::Onode(coll.get(), ghobject_t(), "");

    uint32_t start = (rand() % 30000) + 1;
    uint32_t end = start + (rand() % 100000) + 1;
    uint32_t blob_length;
    uint32_t pos = start;
    while (pos < end) {
      blob_length = (rand() % 30000) + 1;
      if (pos + blob_length > end) {
        blob_length = end - pos;
      }
      populate({pos, blob_length}, {pos, blob_length});
      pos = pos + blob_length;
    }
    PExtentVector released;
    std::vector<BlueStore::BlobRef> pruned_blobs;
    std::set<BlueStore::SharedBlobRef> shared_changed;
    volatile_statfs statfs_delta;
    store->debug_punch_hole_2(coll, onode, start, end - start,
                         released, pruned_blobs, shared_changed, statfs_delta);
    EXPECT_EQ(to_iset(released), disk_to_free);
    EXPECT_EQ(to_set(pruned_blobs), blobs_to_free);
    EXPECT_EQ(statfs_delta, statfs_to_free);
    clear();
  }
}

TEST_P(PunchHoleFixture, some)
{
  for (int i = 0; i < 1000; i++) {
    onode = new BlueStore::Onode(coll.get(), ghobject_t(), "");

    uint32_t start = (rand() % 30000) + 1;
    uint32_t hole_start = start + (rand() % 30000);
    uint32_t hole_end = hole_start + (rand() % 100000) + 1;
    uint32_t end = hole_end  + (rand() % 30000);
    uint32_t blob_length;
    uint32_t pos = start;
    while (pos < end) {
      blob_length = (rand() % 30000) + 1;
      if (pos + blob_length > end) {
        blob_length = end - pos;
      }
      uint32_t a = hole_start;
      uint32_t b = hole_end;
      if (a < pos) a = pos;
      if (b > pos + blob_length) b = pos + blob_length;
      if (a < b)
        populate({pos, blob_length}, {a, b - a});
      else
        populate({pos, blob_length}, {});
      pos = pos + blob_length;
    }
    PExtentVector released;
    std::vector<BlueStore::BlobRef> pruned_blobs;
    std::set<BlueStore::SharedBlobRef> shared_changed;
    volatile_statfs statfs_delta;
    store->debug_punch_hole_2(coll, onode, hole_start, hole_end - hole_start,
                         released, pruned_blobs, shared_changed, statfs_delta);
    EXPECT_EQ(to_iset(released), disk_to_free);
    EXPECT_EQ(to_set(pruned_blobs), blobs_to_free);
    EXPECT_EQ(statfs_delta, statfs_to_free);
    clear();
  }
}

TEST_P(PunchHoleFixture, multipunch)
{
  std::vector param = GetParam();
  ceph_assert(param.size() >= 7);
  //param[0] for au_size
  uint32_t object_size_low = param[3];
  uint32_t object_size_high = param[4];
  uint32_t blob_size_low = param[5];
  uint32_t blob_size_high = param[6];

  for (int i = 0; i < 1000; i++) {
    onode = new BlueStore::Onode(coll.get(), ghobject_t(), "");
    uint32_t step = object_size_high - object_size_low / 4;
    uint32_t start =      rma(30000);
    uint32_t hole_start = rma(start, start + step);
    uint32_t hole_end;
    do {
      hole_end = rma(hole_start, hole_start + step * 2 + 1);
    } while (hole_end == hole_start);
    uint32_t end =        rma(hole_end, hole_end + step);
    uint32_t blob_length;
    uint32_t pos = start;
    while (pos < end) {
      blob_length = rma(blob_size_low, blob_size_high);
      if (pos + blob_length > end) {
        blob_length = end - pos;
      }
      uint32_t a = hole_start;
      uint32_t b = hole_end;
      if (a < pos) a = pos;
      if (b > pos + blob_length) b = pos + blob_length;
      if (a < b)
        populate({pos, blob_length}, {a, b - a});
      else
        populate({pos, blob_length}, {});
      pos = pos + blob_length;
    }
    PExtentVector released;
    std::vector<BlueStore::BlobRef> pruned_blobs;
    std::set<BlueStore::SharedBlobRef> shared_changed;
    volatile_statfs statfs_delta;

    for (int j = 0; j < 10; j++) {
      uint32_t s = rand() % ((hole_end - hole_start) / 5 + 1);
      uint32_t p = rand() % (hole_end - hole_start - s) + hole_start;
      store->debug_punch_hole_2(
        coll, onode, p, s,
        released, pruned_blobs, shared_changed, statfs_delta);
    }
    // and mandatory full clear at the end
    store->debug_punch_hole_2(
      coll, onode, hole_start, hole_end - hole_start,
      released, pruned_blobs, shared_changed, statfs_delta);
    EXPECT_EQ(to_iset(released), disk_to_free);
    EXPECT_EQ(to_set(pruned_blobs), blobs_to_free);
    EXPECT_EQ(statfs_delta, statfs_to_free);
    clear();
  }
}

//0 = au_size, 1/2 = %is_aligned, 3-4 = min-max object
//5-6 = min-max blob, 7/8 = %is_compressed, 9-10 = min-max %compressed
INSTANTIATE_TEST_SUITE_P(
  BlueStore,
  PunchHoleFixture,
  ::testing::Values(
    std::vector<int>({4096, 2, 7, 10000, 100000, 20000, 40000}),
    std::vector<int>({4096, 11, 13, 30000, 300000, 65536, 65536}),
    std::vector<int>({8192, 3, 4, 20000, 150000, 10000, 25000}),
    std::vector<int>({32768, 3, 4, 40000, 400000, 65536, 65536}),
    std::vector<int>({4096, 2, 7, 10000, 100000, 20000, 40000, 1, 2, 10, 50}),
    std::vector<int>({4096, 11, 13, 30000, 300000, 65536, 65536, 2, 3, 20, 70}),
    std::vector<int>({8192, 3, 4, 20000, 150000, 10000, 25000, 2, 3 ,10, 50}),
    std::vector<int>({32768, 3, 4, 40000, 400000, 65536, 65536, 1, 2, 20, 70}),
    std::vector<int>({4096, 2, 7, 10000, 100000, 20000, 40000, 1, 2, 10, 50, 2, 3}),
    std::vector<int>({4096, 11, 13, 30000, 300000, 65536, 65536, 2, 3, 20, 70, 1, 5}),
    std::vector<int>({8192, 3, 4, 20000, 150000, 10000, 25000, 2, 3 ,10, 50, 5, 7}),
    std::vector<int>({32768, 3, 4, 40000, 400000, 65536, 65536, 1, 2, 20, 70, 1, 3})
    )
);



class BlueStoreWriteFixture : public BlueStoreFixture
{
public:
  uint32_t block_size;
  uint32_t blob_size;
  uint32_t checksum_type;
  uint32_t checksum_order;
  uint32_t size_range;

  void SetUp() override {
    std::vector param = GetParam();
    BlueStoreFixture::SetUp(); //uses param[0]
    block_size = param[1];
    blob_size = param[2];
    checksum_type = param[3];
    checksum_order = param[4];
    size_range = param[5];
  }
  // 0 = au_size, 1 = block_size, 2 = blob size
  // 3 = checksum type, 4 = checksum order
  // 5 = size range
  uint32_t get_offset(uint32_t value) {
    switch (rand() % 3) {
    case 0:
      value = p2align<uint32_t>(value, au_size);
      break;
    case 1:
      value = p2align<uint32_t>(value, block_size);
      break;
    case 2:
      ;
    }
    return value;
  }
  uint32_t get_length(uint32_t value) {
    switch (rand() % 3) {
    case 0:
      value = p2roundup<uint32_t>(value, au_size);
      break;
    case 1:
      value = p2roundup<uint32_t>(value, block_size);
      break;
    case 2:
      ;
    }
    return value;
  }
};

TEST_P(BlueStoreWriteFixture, expand_lr)
{
  struct print_writer : BlueStore::Writer::write_divertor {
    ~print_writer() {};
    void write(
      uint64_t disk_offset,
      const bufferlist& data,
      bool deferred) override {
    }
  };
  struct zero_reader: BlueStore::Writer::read_divertor {
    ~zero_reader() {};
    uint32_t read_cnt = 0;
    bufferlist read(uint32_t offset, uint32_t length) override {
      ++read_cnt;
      bufferlist tmp;
      tmp.append_zero(length);
      return tmp;
    }
  };
  store->debug_set_block_size(block_size);
  uint64_t disk_size = (uint64_t)1024 * 1024 * 1024 * 1024;
  store->debug_get_alloc() = Allocator::create(g_ceph_context, "avl", disk_size, au_size);
  store->debug_get_alloc()->init_add_free(0, disk_size);

  for (int i = 0; i < 1000; i++) {
    BlueStore::TransContext txc(g_ceph_context, coll.get(), nullptr, nullptr);
    BlueStore::WriteContext wctx;
    wctx.csum_type = checksum_type;
    wctx.csum_order = checksum_order;
    BlueStore::Onode* o = new BlueStore::Onode(coll.get(), ghobject_t(), "");
    BlueStore::Writer w(store, &txc, &wctx, o);
    print_writer pw;
    zero_reader zr;
    w.test_write_divertor = &pw;
    w.test_read_divertor = &zr;
    wctx.target_blob_size = blob_size;

    // step 1: select chsum, order
    // step 2: write object
    // step 3:
    uint32_t primary_offset = get_offset(rand() % size_range);
    uint32_t primary_length = get_length((rand() % size_range) + 1);
    bufferlist primary_data;
    primary_data.append(std::string(primary_length, 'a'));
    uint32_t primary_end = primary_offset + primary_length;
    w.do_write(primary_offset, primary_data);

    uint32_t secondary_offset = get_offset(rand() % size_range);
    uint32_t secondary_length = get_length((rand() % size_range) + 1);
    bufferlist secondary_data;
    secondary_data.append(std::string(secondary_length, 'a'));
    uint32_t secondary_end = secondary_offset + secondary_length;

    uint32_t min_read = 0;
    if (primary_offset <= secondary_offset && secondary_offset < primary_end &&
        p2phase(secondary_offset, block_size) != 0) {
      min_read++;
    }
    if (primary_offset <= secondary_end && secondary_end < primary_end &&
        p2phase(secondary_end, block_size) != 0) {
      min_read++;
    }
    w.do_write(secondary_offset, secondary_data);
    o->extent_map.clear();
    ASSERT_LE(min_read, zr.read_cnt);
  }
}

TEST_P(BlueStoreWriteFixture, buffer_check)
{
  char* ref_data = nullptr;
  struct print_writer : BlueStore::Writer::write_divertor {
    ~print_writer() {};
    void write(
      uint64_t disk_offset,
      const bufferlist& data,
      bool deferred) override {
    }
  };
  struct ref_reader: BlueStore::Writer::read_divertor {
    ~ref_reader() {};
    uint32_t read_cnt = 0;
    char* ref_data = nullptr;
    bufferlist read(uint32_t offset, uint32_t length) override {
      ++read_cnt;
      bufferlist tmp;
      tmp.append(std::string(ref_data + offset, length));
      return tmp;
    }
  };
  store->debug_set_block_size(block_size);
  uint64_t disk_size = (uint64_t)1024 * 1024 * 1024 * 1024;
  store->debug_get_alloc() = Allocator::create(g_ceph_context, "avl", disk_size, au_size);
  store->debug_get_alloc()->init_add_free(0, disk_size);

  for (int i = 0; i < 1000; i++) {
    BlueStore::TransContext txc(g_ceph_context, coll.get(), nullptr, nullptr);
    BlueStore::WriteContext wctx;
    wctx.csum_type = checksum_type;
    wctx.csum_order = checksum_order;
    BlueStore::Onode* o = new BlueStore::Onode(coll.get(), ghobject_t(), "");
    BlueStore::Writer w(store, &txc, &wctx, o);
    print_writer pw;
    ref_reader zr;
    w.test_write_divertor = &pw;
    w.test_read_divertor = &zr;
    wctx.target_blob_size = blob_size;

    ref_data = (char *)malloc(size_range * 3);
    zr.ref_data = ref_data;
    uint8_t ref_none = 0;
    memset(ref_data, ref_none, size_range * 3);

    int write_cnt = (rand() % 5) + 1;
    for (int j = 0; j < write_cnt; j++) {
      uint32_t offset = get_offset(rand() % size_range);
      uint32_t length = get_length((rand() % size_range) + 1);
      bufferlist data;
      uint8_t data_val = rand() % 256;
      data.append(std::string(length, data_val));
      memcpy(ref_data + offset, data.c_str(), length);
      w.do_write(offset, data);
    }

    bool equal = true;
    auto check_buffer = [&](uint32_t offset, const bufferlist data) {
      lsubdout(g_ceph_context, bluestore, 20)
          << std::hex << "CHECK AT 0x" << offset << "~" << data.length() << dendl;
      bufferlist ref;
      ref.append(std::string(ref_data + offset, data.length()));
      if (ref.to_str() != data.to_str()) {
        equal = false;
      }
    };
    w.debug_iterate_buffers(check_buffer);
    ASSERT_TRUE(equal);

    free(ref_data);
    o->extent_map.clear();
  }
}

TEST_P(BlueStoreWriteFixture, deferred_check)
{
  struct check_writer : BlueStore::Writer::write_divertor {
    ~check_writer() {};
    interval_set<uint64_t> already_written;
    uint64_t bad_direct = 0;
    uint64_t needless_deferred = 0;
    void write(
      uint64_t disk_offset,
      const bufferlist& data,
      bool deferred) override {
        lsubdout(g_ceph_context, bluestore, 20)
              << std::hex << "write: 0x"
              << disk_offset << "~" << data.length() << std::dec
              << (deferred ? " deferred" : " direct") << dendl;
      if (!deferred) {
        interval_set<uint64_t> res;
        res.insert(disk_offset, data.length());
        res.intersection_of(already_written);
        if (!res.empty()) {
          for (auto& r : res) {
            lsubdout(g_ceph_context, bluestore, 10)
              << std::hex << "direct on used: 0x"
              << r.first << "~" << r.second << std::dec << dendl;
            bad_direct += r.second;
          }
        }
        already_written.union_insert(disk_offset, data.length());
      } else {
        interval_set<uint64_t> res, a;
        a.insert(disk_offset, data.length());
        res = a;
        a.intersection_of(already_written);
        res.subtract(a);
        if (!res.empty()) {
          //it is warning, not error to write deferred to unused space
          for (auto& r : res) {
            lsubdout(g_ceph_context, bluestore, 10)
              << std::hex << "deferred on not used: 0x"
              << r.first << "~" << r.second << std::dec << dendl;
            needless_deferred = r.second;
          }
        }
        already_written.union_insert(disk_offset, data.length());
      }
    }
  };
  struct ref_reader: BlueStore::Writer::read_divertor {
    ~ref_reader() {};
    bufferlist read(uint32_t offset, uint32_t length) override {
      bufferlist tmp;
      tmp.append_zero(length);
      return tmp;
    }
  };
  store->debug_set_block_size(block_size);
  uint64_t disk_size = (uint64_t)1024 * 1024 * 1024 * 1024;
  store->debug_get_alloc() = Allocator::create(g_ceph_context, "avl", disk_size, au_size);
  store->debug_get_alloc()->init_add_free(0, disk_size);
  store->debug_set_prefer_deferred_size(65536);
  uint64_t needless_deferred = 0;
  uint64_t needless_deferred_cnt = 0;
  for (int i = 0; i < 1000; i++) {
    BlueStore::TransContext txc(g_ceph_context, coll.get(), nullptr, nullptr);
    BlueStore::WriteContext wctx;
    wctx.csum_type = checksum_type;
    wctx.csum_order = checksum_order;
    BlueStore::Onode* o = new BlueStore::Onode(coll.get(), ghobject_t(), "");
    BlueStore::Writer w(store, &txc, &wctx, o);
    check_writer pw;
    ref_reader zr;
    w.test_write_divertor = &pw;
    w.test_read_divertor = &zr;
    wctx.target_blob_size = blob_size;

    int write_cnt = (rand() % 5) + 1;
    for (int j = 0; j < write_cnt; j++) {
      uint32_t offset = get_offset(rand() % size_range);
      uint32_t length = get_length((rand() % size_range) + 1);
      bufferlist data;
      data.append(std::string(length, 0));
      w.do_write(offset, data);
      ASSERT_EQ(pw.bad_direct, 0);
    }
    o->extent_map.clear();
    if (pw.needless_deferred != 0) {
      needless_deferred += pw.needless_deferred;
      needless_deferred_cnt++;
    }
  }
  if (needless_deferred != 0) {
    std::cout << "note! " << needless_deferred_cnt
      << " deferred events over never-used regions for total 0x"
      << std::hex << needless_deferred << std::dec << " bytes" << std::endl;
  }
}

TEST_P(BlueStoreWriteFixture, statfs_zero)
{
  struct check_writer : BlueStore::Writer::write_divertor {
    ~check_writer() {};
    void write(
      uint64_t disk_offset,
      const bufferlist& data,
      bool deferred) override {
    }
  };
  struct ref_reader: BlueStore::Writer::read_divertor {
    ~ref_reader() {};
    bufferlist read(uint32_t offset, uint32_t length) override {
      bufferlist tmp;
      tmp.append_zero(length);
      return tmp;
    }
  };
  store->debug_set_block_size(block_size);
  uint64_t disk_size = (uint64_t)1024 * 1024 * 1024 * 1024;
  store->debug_get_alloc() = Allocator::create(g_ceph_context, "avl", disk_size, au_size);
  store->debug_get_alloc()->init_add_free(0, disk_size);
  for (int i = 0; i < 1000; i++) {
    BlueStore::TransContext txc(g_ceph_context, coll.get(), nullptr, nullptr);
    BlueStore::WriteContext wctx;
    wctx.csum_type = checksum_type;
    wctx.csum_order = checksum_order;
    BlueStore::OnodeRef o = new BlueStore::Onode(coll.get(), ghobject_t(), "");
    BlueStore::Writer w(store, &txc, &wctx, o);
    check_writer pw;
    ref_reader zr;
    w.test_write_divertor = &pw;
    w.test_read_divertor = &zr;
    wctx.target_blob_size = blob_size;

    volatile_statfs statfs_delta;
    int write_cnt = (rand() % 10) + 1;
    for (int j = 0; j < write_cnt; j++) {
      uint32_t offset = get_offset(rand() % size_range);
      uint32_t length = get_length((rand() % size_range) + 1);
      bufferlist data;
      data.append(std::string(length, 0));
      w.do_write(offset, data);
    }
    PExtentVector released;
    std::vector<BlueStore::BlobRef> pruned_blobs;
    std::set<BlueStore::SharedBlobRef> shared_changed;

    store->debug_punch_hole_2(coll, o, 0, size_range * 3,
      released, pruned_blobs, shared_changed,
      w.statfs_delta);
    ASSERT_EQ(w.statfs_delta.allocated(), 0);
    ASSERT_EQ(w.statfs_delta.stored(), 0);
    o->extent_map.clear();
  }
}


// 0 = au_size, 1 = block_size, 2 = blob size
// 3 = checksum type, 4 = checksum order
// 5 = size range
INSTANTIATE_TEST_SUITE_P(
  BlueStore,
  BlueStoreWriteFixture,
  ::testing::Values(
    std::vector<int>({4096, 4096, 64 * 1024, Checksummer::CSUM_CRC32C, 12, 100000}),
    std::vector<int>({4096, 4096, 64 * 1024, Checksummer::CSUM_CRC32C, 12, 200000}),
    std::vector<int>({4096, 4096, 64 * 1024, Checksummer::CSUM_NONE, 12, 100000}),
    std::vector<int>({4096, 4096, 64 * 1024, Checksummer::CSUM_CRC32C, 10, 100000}),
    std::vector<int>({4 * 4096, 4096, 64 * 1024, Checksummer::CSUM_CRC32C, 12, 100000}),
    std::vector<int>({16 * 4096, 4096, 128 * 1024, Checksummer::CSUM_CRC32C, 12, 100000}),
    std::vector<int>({16 * 4096, 4096, 128 * 1024, Checksummer::CSUM_CRC32C, 14, 100000}),
    std::vector<int>({4096, 4096, 64 * 1024, Checksummer::CSUM_CRC32C, 14, 100000}),
    std::vector<int>({4 * 4096, 4096, 64 * 1024, Checksummer::CSUM_CRC32C, 12, 200000}),
    std::vector<int>({16 * 4096, 4096, 128 * 1024, Checksummer::CSUM_CRC32C, 12, 300000}),
    std::vector<int>({16 * 4096, 4096, 128 * 1024, Checksummer::CSUM_CRC32C, 14, 200000}),
    std::vector<int>({16 * 4096, 4096, 128 * 1024, Checksummer::CSUM_NONE, 12, 200000}),
    std::vector<int>({4096, 4096, 64 * 1024, Checksummer::CSUM_CRC32C, 14, 250000}),
    std::vector<int>({4096, 4096, 64 * 1024, Checksummer::CSUM_NONE, 12, 250000})
    )
);


TEST(ExtentMap, dup_extent_map)
{
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};

  size_t csum_order = 12; // 1^12 = 4096 bytes
  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
  std::unique_ptr<ceph::Formatter> formatter(Formatter::create("json"));

  ///////////////////////////
  // constructing onode1
  BlueStore::OnodeRef onode1(
      new BlueStore::Onode(coll.get(), ghobject_t(), ""));

  // BlueStore::ExtentMap em1(&onode1,
  //   g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size);
  BlueStore::ExtentMap &em1 = onode1->extent_map;
  ///////////////////////////
  // constructing extent/Blob: 0x0~2000 at <0x100000~2000>
  size_t ext1_offs = 0x0;
  size_t ext1_len = 0x2000;
  size_t ext1_boffs = 0x0;
  BlueStore::BlobRef b1 = coll->new_blob();
  auto &_b1 = b1->dirty_blob();
  _b1.init_csum(Checksummer::CSUM_CRC32C, csum_order, ext1_len);
  for (size_t i = 0; i < _b1.get_csum_count(); i++) {
    *(_b1.get_csum_item_ptr(i)) = i + 1;
  }
  PExtentVector pextents;
  pextents.emplace_back(0x100000, ext1_len);
  _b1.allocated(0, ext1_len, pextents);

  auto *ext1 = new BlueStore::Extent(ext1_offs, ext1_boffs, ext1_len, b1);
  em1.extent_map.insert(*ext1);
  b1->get_ref(coll.get(), ext1->blob_offset, ext1->length);
  _b1.mark_used(ext1->blob_offset, ext1->length);

  ///////////////////////////
  // constructing onode2 which is a full clone from onode1
  BlueStore::OnodeRef onode2(
      new BlueStore::Onode(coll.get(), ghobject_t(), ""));
  // BlueStore::ExtentMap em2(&onode2,
  //   g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size);
  BlueStore::ExtentMap &em2 = onode2->extent_map;
  {
    BlueStore::TransContext txc(store.cct, coll.get(), nullptr, nullptr);

    // em1.dup(&store, &txc, coll, em2, ext1_offs, ext1_len, ext1_offs);
    onode1->extent_map.dup_esb(&store, &txc, coll, onode1, onode2, ext1_offs,
                               ext1_len, ext1_offs);

    em1.dump(formatter.get()); // see the log if any
    formatter->flush(std::cout);
    std::cout << std::endl;
    em2.dump(formatter.get());
    formatter->flush(std::cout);
    std::cout << std::endl;

    ASSERT_TRUE(b1->get_blob().is_shared());
    ASSERT_EQ(b1->get_referenced_bytes(), ext1_len);

    BlueStore::BlobRef b2 = em2.seek_lextent(ext1_offs)->blob;
    ASSERT_TRUE(b2->get_blob().is_shared());
    ASSERT_EQ(b2->get_referenced_bytes(), ext1_len);
    ASSERT_EQ(b1->get_shared_blob(), b2->get_shared_blob());
    auto &_b2 = b2->get_blob();
    ASSERT_EQ(_b1.get_csum_count(), _b2.get_csum_count());
    for (size_t i = 0; i < _b2.get_csum_count(); i++) {
      ASSERT_EQ(*(_b1.get_csum_item_ptr(i)), *(_b2.get_csum_item_ptr(i)));
    }
  }

  ///////////////////////////
  // constructing onode3 which is partial clone (tail part) from onode2
  BlueStore::OnodeRef onode3(
      new BlueStore::Onode(coll.get(), ghobject_t(), ""));
  // BlueStore::ExtentMap em3(&onode3,
  //   g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size);
  BlueStore::ExtentMap &em3 = onode3->extent_map;
  {
    size_t clone_shift = 0x1000;
    ceph_assert(ext1_len > clone_shift);
    size_t clone_offs = ext1_offs + clone_shift;
    size_t clone_len = ext1_len - clone_shift;
    BlueStore::TransContext txc(store.cct, coll.get(), nullptr, nullptr);

    onode1->extent_map.dup_esb(&store, &txc, coll, onode1, onode3, clone_offs,
                               clone_len, clone_offs);
    em1.dump(formatter.get()); // see the log if any
    formatter->flush(std::cout);
    std::cout << std::endl;
    em3.dump(formatter.get());
    formatter->flush(std::cout);
    std::cout << std::endl;

    // make sure (basically) onode1&2 are unmodified
    BlueStore::BlobRef b1 = em1.seek_lextent(ext1_offs)->blob;
    BlueStore::BlobRef b2 = em2.seek_lextent(ext1_offs)->blob;
    ASSERT_EQ(b1->get_shared_blob(), b2->get_shared_blob());

    BlueStore::Extent &ext3 = *em3.seek_lextent(clone_offs);
    ASSERT_EQ(ext3.blob_offset, clone_shift);
    ASSERT_EQ(ext3.length, clone_len);
    BlueStore::BlobRef b3 = ext3.blob;
    ASSERT_TRUE(b3->get_blob().is_shared());
    ASSERT_EQ(b3->get_shared_blob(), b1->get_shared_blob());
    ASSERT_EQ(b3->get_referenced_bytes(), clone_len);
    auto ll = b3->get_blob().get_logical_length();
    ASSERT_EQ(ll, ext1_len);
    auto &_b3 = b3->get_blob();
    ASSERT_EQ(_b1.get_csum_count(), _b3.get_csum_count());
    for (size_t i = 0; i < _b3.get_csum_count(); i++) {
      ASSERT_EQ(*(_b1.get_csum_item_ptr(i)), *(_b3.get_csum_item_ptr(i)));
    }
  }

  ///////////////////////////
  // constructing onode4 which is partial clone (head part) from onode2
  BlueStore::OnodeRef onode4(
      new BlueStore::Onode(coll.get(), ghobject_t(), ""));
  // BlueStore::ExtentMap em4(&onode4,
  //   g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size);
  BlueStore::ExtentMap &em4 = onode4->extent_map;

  {
    size_t clone_shift = 0;
    size_t clone_len = 0x1000;
    ceph_assert(ext1_len >= clone_shift + clone_len);
    size_t clone_offs = ext1_offs + clone_shift;
    BlueStore::TransContext txc(store.cct, coll.get(), nullptr, nullptr);

    onode2->extent_map.dup_esb(&store, &txc, coll, onode2, onode4, clone_offs,
                               clone_len, clone_offs);
    em2.dump(formatter.get()); // see the log if any
    formatter->flush(std::cout);
    std::cout << std::endl;
    em4.dump(formatter.get());
    formatter->flush(std::cout);
    std::cout << std::endl;

    // make sure (basically) onode1&2 are unmodified
    BlueStore::BlobRef b1 = em1.seek_lextent(ext1_offs)->blob;
    BlueStore::BlobRef b2 = em2.seek_lextent(ext1_offs)->blob;
    BlueStore::BlobRef b3 = em3.seek_lextent(ext1_offs)->blob;
    ASSERT_EQ(b1->get_shared_blob(), b2->get_shared_blob());
    ASSERT_EQ(b1->get_shared_blob(), b3->get_shared_blob());
    auto &_b2 = b2->get_blob();

    BlueStore::Extent &ext4 = *em4.seek_lextent(clone_offs);
    ASSERT_EQ(ext4.blob_offset, clone_shift);
    ASSERT_EQ(ext4.length, clone_len);
    BlueStore::BlobRef b4 = ext4.blob;
    ASSERT_TRUE(b4->get_blob().is_shared());
    ASSERT_EQ(b4->get_shared_blob(), b2->get_shared_blob());
    ASSERT_EQ(b4->get_referenced_bytes(), clone_len);
    auto &_b4 = b4->get_blob();
    auto ll = _b4.get_logical_length();
    auto csum_entries = ll / (1 << csum_order);
    ASSERT_EQ(ll, clone_len);
    ASSERT_EQ(csum_entries, _b4.get_csum_count());

    ASSERT_GT(_b2.get_csum_count(), csum_entries);
    for (size_t i = 0; i < csum_entries; i++) {
      ASSERT_EQ(*(_b2.get_csum_item_ptr(i)), *(_b4.get_csum_item_ptr(i)));
    }
  }
}

void clear_and_dispose(bluestore::old_extent_map_t &old_em) {
  auto oep = old_em.begin();
  while (oep != old_em.end()) {
    auto &lo = *oep;
    oep = old_em.erase(oep);
    delete &lo;
  }
}

TEST(GarbageCollector, BasicTest) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};

  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
  BlueStore::Onode onode(coll.get(), ghobject_t(), "");
  BlueStore::ExtentMap em(
      &onode,
      g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size);

  bluestore::old_extent_map_t old_extents;

  /*
   min_alloc_size = 4096
   original disposition
   extent1 <loffs = 100, boffs = 100, len  = 10>
     -> blob1<compressed, len_on_disk=4096, logical_len=8192>
   extent2 <loffs = 200, boffs = 200, len  = 10>
     -> blob2<raw, len_on_disk=4096, llen=4096>
   extent3 <loffs = 300, boffs = 300, len  = 10>
     -> blob1<compressed, len_on_disk=4096, llen=8192>
   extent4 <loffs = 4096, boffs = 0, len  = 10>
     -> blob3<raw, len_on_disk=4096, llen=4096>
   on write(300~100) resulted in
   extent1 <loffs = 100, boffs = 100, len  = 10>
     -> blob1<compressed, len_on_disk=4096, logical_len=8192>
   extent2 <loffs = 200, boffs = 200, len  = 10>
     -> blob2<raw, len_on_disk=4096, llen=4096>
   extent3 <loffs = 300, boffs = 300, len  = 100>
     -> blob4<raw, len_on_disk=4096, llen=4096>
   extent4 <loffs = 4096, boffs = 0, len  = 10>
     -> blob3<raw, len_on_disk=4096, llen=4096>
   */
  {
    bluestore::GarbageCollector gc(g_ceph_context);
    int64_t saving;
    BlueStore::BlobRef b1(coll->new_blob());
    BlueStore::BlobRef b2(coll->new_blob());
    BlueStore::BlobRef b3(coll->new_blob());
    BlueStore::BlobRef b4(coll->new_blob());
    b1->dirty_blob().set_compressed(0x2000, 0x1000);
    b1->dirty_blob().allocated_test(bluestore_pextent_t(0, 0x1000));
    b2->dirty_blob().allocated_test(bluestore_pextent_t(1, 0x1000));
    b3->dirty_blob().allocated_test(bluestore_pextent_t(2, 0x1000));
    b4->dirty_blob().allocated_test(bluestore_pextent_t(3, 0x1000));
    em.extent_map.insert(*new BlueStore::Extent(100, 100, 10, b1));
    b1->get_ref(coll.get(), 100, 10);
    em.extent_map.insert(*new BlueStore::Extent(200, 200, 10, b2));
    b2->get_ref(coll.get(), 200, 10);
    em.extent_map.insert(*new BlueStore::Extent(300, 300, 100, b4));
    b4->get_ref(coll.get(), 300, 100);
    em.extent_map.insert(*new BlueStore::Extent(4096, 0, 10, b3));
    b3->get_ref(coll.get(), 0, 10);

    old_extents.push_back(*new BlueStore::OldExtent(300, 300, 10, b1));

    saving = gc.estimate(300, 100, em, old_extents, 4096);
    ASSERT_EQ(saving, 1);
    auto &to_collect = gc.get_extents_to_collect();
    ASSERT_EQ(to_collect.num_intervals(), 1u);
    {
      auto it = to_collect.begin();
      using p = decltype(*it);
      auto v = p{100ul, 10ul};
      ASSERT_EQ(*it, v);
    }
    em.clear();
    clear_and_dispose(old_extents);
  }
  /*
   original disposition
   min_alloc_size = 0x10000
   extent1 <loffs = 0, boffs = 0, len  = 0x40000>
     -> blob1<compressed, len_on_disk=0x20000, logical_len=0x40000>
   Write 0x8000~37000 resulted in the following extent map prior to GC
   for the last write_small(0x30000~0xf000):

   extent1 <loffs = 0, boffs = 0, len  = 0x8000>
     -> blob1<compressed, len_on_disk=0x20000, logical_len=0x40000>
   extent2 <loffs = 0x8000, boffs = 0x8000, len  = 0x8000>
     -> blob2<raw, len_on_disk=0x10000, llen=0x10000>
   extent3 <loffs = 0x10000, boffs = 0, len  = 0x20000>
     -> blob3<raw, len_on_disk=0x20000, llen=0x20000>
   extent4 <loffs = 0x30000, boffs = 0, len  = 0xf000>
     -> blob4<raw, len_on_disk=0x10000, llen=0x10000>
   extent5 <loffs = 0x3f000, boffs = 0x3f000, len  = 0x1000>
     -> blob1<compressed, len_on_disk=0x20000, llen=0x40000>
   */
  {
    BlueStore store(g_ceph_context, "", 0x10000);
    auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
    BlueStore::Onode onode(coll.get(), ghobject_t(), "");
    BlueStore::ExtentMap em(
        &onode,
        g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size);

    bluestore::old_extent_map_t old_extents;
    bluestore::GarbageCollector gc(g_ceph_context);
    int64_t saving;
    BlueStore::BlobRef b1(coll->new_blob());
    BlueStore::BlobRef b2(coll->new_blob());
    BlueStore::BlobRef b3(coll->new_blob());
    BlueStore::BlobRef b4(coll->new_blob());
    b1->dirty_blob().set_compressed(0x40000, 0x20000);
    b1->dirty_blob().allocated_test(bluestore_pextent_t(0, 0x20000));
    b2->dirty_blob().allocated_test(bluestore_pextent_t(1, 0x10000));
    b3->dirty_blob().allocated_test(bluestore_pextent_t(2, 0x20000));
    b4->dirty_blob().allocated_test(bluestore_pextent_t(3, 0x10000));

    em.extent_map.insert(*new BlueStore::Extent(0, 0, 0x8000, b1));
    b1->get_ref(coll.get(), 0, 0x8000);
    em.extent_map.insert(
        *new BlueStore::Extent(0x8000, 0x8000, 0x8000, b2)); // new extent
    b2->get_ref(coll.get(), 0x8000, 0x8000);
    em.extent_map.insert(
        *new BlueStore::Extent(0x10000, 0, 0x20000, b3)); // new extent
    b3->get_ref(coll.get(), 0, 0x20000);
    em.extent_map.insert(
        *new BlueStore::Extent(0x30000, 0, 0xf000, b4)); // new extent
    b4->get_ref(coll.get(), 0, 0xf000);
    em.extent_map.insert(*new BlueStore::Extent(0x3f000, 0x3f000, 0x1000, b1));
    b1->get_ref(coll.get(), 0x3f000, 0x1000);

    old_extents.push_back(
        *new BlueStore::OldExtent(0x8000, 0x8000, 0x8000, b1));
    old_extents.push_back(
        *new BlueStore::OldExtent(0x10000, 0x10000, 0x20000, b1));
    old_extents.push_back(
        *new BlueStore::OldExtent(0x30000, 0x30000, 0xf000, b1));

    saving = gc.estimate(0x30000, 0xf000, em, old_extents, 0x10000);
    ASSERT_EQ(saving, 2);
    auto &to_collect = gc.get_extents_to_collect();
    ASSERT_EQ(to_collect.num_intervals(), 2u);
    {
      auto it1 = to_collect.begin();
      auto it2 = ++to_collect.begin();
      using p = decltype(*it1);
      {
        auto v1 = p{0x0ul, 0x8000ul};
        auto v2 = p{0x0ul, 0x8000ul};
        ASSERT_TRUE(*it1 == v1 || *it2 == v2);
      }
      {
        auto v1 = p{0x3f000ul, 0x1000ul};
        auto v2 = p{0x3f000ul, 0x1000ul};
        ASSERT_TRUE(*it1 == v1 || *it2 == v2);
      }
    }

    em.clear();
    clear_and_dispose(old_extents);
  }
  /*
   original disposition
   min_alloc_size = 0x1000
   extent1 <loffs = 0, boffs = 0, len  = 0x4000>
     -> blob1<compressed, len_on_disk=0x2000, logical_len=0x4000>
   write 0x3000~4000 resulted in the following extent map
   (future feature - suppose we can compress incoming write prior to
   GC invocation)

   extent1 <loffs = 0, boffs = 0, len  = 0x4000>
     -> blob1<compressed, len_on_disk=0x2000, logical_len=0x4000>
   extent2 <loffs = 0x3000, boffs = 0, len  = 0x4000>
     -> blob2<compressed, len_on_disk=0x2000, llen=0x4000>
   */
  {
    bluestore::GarbageCollector gc(g_ceph_context);
    int64_t saving;
    BlueStore::BlobRef b1(coll->new_blob());
    BlueStore::BlobRef b2(coll->new_blob());
    b1->dirty_blob().set_compressed(0x4000, 0x2000);
    b1->dirty_blob().allocated_test(bluestore_pextent_t(0, 0x2000));
    b2->dirty_blob().set_compressed(0x4000, 0x2000);
    b2->dirty_blob().allocated_test(bluestore_pextent_t(0, 0x2000));

    em.extent_map.insert(*new BlueStore::Extent(0, 0, 0x3000, b1));
    b1->get_ref(coll.get(), 0, 0x3000);
    em.extent_map.insert(
        *new BlueStore::Extent(0x3000, 0, 0x4000, b2)); // new extent
    b2->get_ref(coll.get(), 0, 0x4000);

    old_extents.push_back(
        *new BlueStore::OldExtent(0x3000, 0x3000, 0x1000, b1));

    saving = gc.estimate(0x3000, 0x4000, em, old_extents, 0x1000);
    ASSERT_EQ(saving, 0);
    auto &to_collect = gc.get_extents_to_collect();
    ASSERT_EQ(to_collect.num_intervals(), 0u);
    em.clear();
    clear_and_dispose(old_extents);
  }
  /*
   original disposition
   min_alloc_size = 0x10000
   extent0 <loffs = 0, boffs = 0, len  = 0x20000>
     -> blob0<compressed, len_on_disk=0x10000, logical_len=0x20000>
   extent1 <loffs = 0x20000, boffs = 0, len  = 0x20000>
      -> blob1<compressed, len_on_disk=0x10000, logical_len=0x20000>
   write 0x8000~37000 resulted in the following extent map prior
   to GC for the last write_small(0x30000~0xf000)

   extent0 <loffs = 0, boffs = 0, len  = 0x8000>
     -> blob0<compressed, len_on_disk=0x10000, logical_len=0x20000>
   extent2 <loffs = 0x8000, boffs = 0x8000, len  = 0x8000>
     -> blob2<raw, len_on_disk=0x10000, llen=0x10000>
   extent3 <loffs = 0x10000, boffs = 0, len  = 0x20000>
     -> blob3<raw, len_on_disk=0x20000, llen=0x20000>
   extent4 <loffs = 0x30000, boffs = 0, len  = 0xf000>
     -> blob4<raw, len_on_disk=0x1000, llen=0x1000>
   extent5 <loffs = 0x3f000, boffs = 0x1f000, len  = 0x1000>
    -> blob1<compressed, len_on_disk=0x10000, llen=0x20000>
   */
  {
    BlueStore store(g_ceph_context, "", 0x10000);
    auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(), coll_t());
    BlueStore::Onode onode(coll.get(), ghobject_t(), "");
    BlueStore::ExtentMap em(
        &onode,
        g_ceph_context->_conf->bluestore_extent_map_inline_shard_prealloc_size);

    bluestore::old_extent_map_t old_extents;
    bluestore::GarbageCollector gc(g_ceph_context);
    int64_t saving;
    BlueStore::BlobRef b0(coll->new_blob());
    BlueStore::BlobRef b1(coll->new_blob());
    BlueStore::BlobRef b2(coll->new_blob());
    BlueStore::BlobRef b3(coll->new_blob());
    BlueStore::BlobRef b4(coll->new_blob());
    b0->dirty_blob().set_compressed(0x2000, 0x1000);
    b0->dirty_blob().allocated_test(bluestore_pextent_t(0, 0x10000));
    b1->dirty_blob().set_compressed(0x20000, 0x10000);
    b1->dirty_blob().allocated_test(bluestore_pextent_t(0, 0x10000));
    b2->dirty_blob().allocated_test(bluestore_pextent_t(1, 0x10000));
    b3->dirty_blob().allocated_test(bluestore_pextent_t(2, 0x20000));
    b4->dirty_blob().allocated_test(bluestore_pextent_t(3, 0x1000));

    em.extent_map.insert(*new BlueStore::Extent(0, 0, 0x8000, b0));
    b0->get_ref(coll.get(), 0, 0x8000);
    em.extent_map.insert(
        *new BlueStore::Extent(0x8000, 0x8000, 0x8000, b2)); // new extent
    b2->get_ref(coll.get(), 0x8000, 0x8000);
    em.extent_map.insert(
        *new BlueStore::Extent(0x10000, 0, 0x20000, b3)); // new extent
    b3->get_ref(coll.get(), 0, 0x20000);
    em.extent_map.insert(
        *new BlueStore::Extent(0x30000, 0, 0xf000, b4)); // new extent
    b4->get_ref(coll.get(), 0, 0xf000);
    em.extent_map.insert(*new BlueStore::Extent(0x3f000, 0x1f000, 0x1000, b1));
    b1->get_ref(coll.get(), 0x1f000, 0x1000);

    old_extents.push_back(
        *new BlueStore::OldExtent(0x8000, 0x8000, 0x8000, b0));
    old_extents.push_back(
        *new BlueStore::OldExtent(0x10000, 0x10000, 0x10000, b0));
    old_extents.push_back(
        *new BlueStore::OldExtent(0x20000, 0x00000, 0x1f000, b1));

    saving = gc.estimate(0x30000, 0xf000, em, old_extents, 0x10000);
    ASSERT_EQ(saving, 2);
    auto &to_collect = gc.get_extents_to_collect();
    ASSERT_EQ(to_collect.num_intervals(), 2u);
    {
      auto it1 = to_collect.begin();
      auto it2 = ++to_collect.begin();
      using p = decltype(*it1);
      {
        auto v1 = p{0x0ul, 0x8000ul};
        auto v2 = p{0x0ul, 0x8000ul};
        ASSERT_TRUE(*it1 == v1 || *it2 == v2);
      }
      {
        auto v1 = p{0x3f000ul, 0x1000ul};
        auto v2 = p{0x3f000ul, 0x1000ul};
        ASSERT_TRUE(*it1 == v1 || *it2 == v2);
      }
    }

    em.clear();
    clear_and_dispose(old_extents);
  }
}

TEST(BlueStoreRepairer, StoreSpaceTracker) {
  BlueStoreRepairer::StoreSpaceTracker bmap0;
  bmap0.init((uint64_t)4096 * 1024 * 1024 * 1024, 0x1000);
  ASSERT_EQ(bmap0.granularity, 2 * 1024 * 1024U);
  ASSERT_EQ(bmap0.collections_bfs.size(), 2048u * 1024u);
  ASSERT_EQ(bmap0.objects_bfs.size(), 2048u * 1024u);

  BlueStoreRepairer::StoreSpaceTracker bmap;
  bmap.init(0x2000 * 0x1000 - 1, 0x1000, 512 * 1024);
  ASSERT_EQ(bmap.granularity, 0x1000u);
  ASSERT_EQ(bmap.collections_bfs.size(), 0x2000u);
  ASSERT_EQ(bmap.objects_bfs.size(), 0x2000u);

  coll_t cid;
  ghobject_t hoid;

  ASSERT_FALSE(bmap.is_used(cid, 0));
  ASSERT_FALSE(bmap.is_used(hoid, 0));
  bmap.set_used(0, 1, cid, hoid);
  ASSERT_TRUE(bmap.is_used(cid, 0));
  ASSERT_TRUE(bmap.is_used(hoid, 0));

  ASSERT_FALSE(bmap.is_used(cid, 0x1023));
  ASSERT_FALSE(bmap.is_used(hoid, 0x1023));
  ASSERT_FALSE(bmap.is_used(cid, 0x2023));
  ASSERT_FALSE(bmap.is_used(hoid, 0x2023));
  ASSERT_FALSE(bmap.is_used(cid, 0x3023));
  ASSERT_FALSE(bmap.is_used(hoid, 0x3023));
  bmap.set_used(0x1023, 0x3000, cid, hoid);
  ASSERT_TRUE(bmap.is_used(cid, 0x1023));
  ASSERT_TRUE(bmap.is_used(hoid, 0x1023));
  ASSERT_TRUE(bmap.is_used(cid, 0x2023));
  ASSERT_TRUE(bmap.is_used(hoid, 0x2023));
  ASSERT_TRUE(bmap.is_used(cid, 0x3023));
  ASSERT_TRUE(bmap.is_used(hoid, 0x3023));

  ASSERT_FALSE(bmap.is_used(cid, 0x9001));
  ASSERT_FALSE(bmap.is_used(hoid, 0x9001));
  ASSERT_FALSE(bmap.is_used(cid, 0xa001));
  ASSERT_FALSE(bmap.is_used(hoid, 0xa001));
  ASSERT_FALSE(bmap.is_used(cid, 0xb000));
  ASSERT_FALSE(bmap.is_used(hoid, 0xb000));
  ASSERT_FALSE(bmap.is_used(cid, 0xc000));
  ASSERT_FALSE(bmap.is_used(hoid, 0xc000));
  bmap.set_used(0x9001, 0x2fff, cid, hoid);
  ASSERT_TRUE(bmap.is_used(cid, 0x9001));
  ASSERT_TRUE(bmap.is_used(hoid, 0x9001));
  ASSERT_TRUE(bmap.is_used(cid, 0xa001));
  ASSERT_TRUE(bmap.is_used(hoid, 0xa001));
  ASSERT_TRUE(bmap.is_used(cid, 0xb001));
  ASSERT_TRUE(bmap.is_used(hoid, 0xb001));
  ASSERT_FALSE(bmap.is_used(cid, 0xc000));
  ASSERT_FALSE(bmap.is_used(hoid, 0xc000));

  bmap.set_used(0xa001, 0x2, cid, hoid);
  ASSERT_TRUE(bmap.is_used(cid, 0x9001));
  ASSERT_TRUE(bmap.is_used(hoid, 0x9001));
  ASSERT_TRUE(bmap.is_used(cid, 0xa001));
  ASSERT_TRUE(bmap.is_used(hoid, 0xa001));
  ASSERT_TRUE(bmap.is_used(cid, 0xb001));
  ASSERT_TRUE(bmap.is_used(hoid, 0xb001));
  ASSERT_FALSE(bmap.is_used(cid, 0xc000));
  ASSERT_FALSE(bmap.is_used(hoid, 0xc000));

  ASSERT_FALSE(bmap.is_used(cid, 0xc0000));
  ASSERT_FALSE(bmap.is_used(hoid, 0xc0000));
  ASSERT_FALSE(bmap.is_used(cid, 0xc1000));
  ASSERT_FALSE(bmap.is_used(hoid, 0xc1000));

  bmap.set_used(0xc0000, 0x2000, cid, hoid);
  ASSERT_TRUE(bmap.is_used(cid, 0xc0000));
  ASSERT_TRUE(bmap.is_used(hoid, 0xc0000));
  ASSERT_TRUE(bmap.is_used(cid, 0xc1000));
  ASSERT_TRUE(bmap.is_used(hoid, 0xc1000));

  interval_set<uint64_t> extents;
  extents.insert(0, 0x500);
  extents.insert(0x800, 0x100);
  extents.insert(0x1000, 0x1000);
  extents.insert(0xa001, 1);
  extents.insert(0xa0000, 0xff8);

  ASSERT_EQ(3u, bmap.filter_out(extents));
  ASSERT_TRUE(bmap.is_used(cid));
  ASSERT_TRUE(bmap.is_used(hoid));

  BlueStoreRepairer::StoreSpaceTracker bmap2;
  bmap2.init((uint64_t)0x3223b1d1000, 0x10000);
  ASSERT_EQ(0x1a0000u, bmap2.granularity);
  ASSERT_EQ(0x1edae4u, bmap2.collections_bfs.size());
  ASSERT_EQ(0x1edae4u, bmap2.objects_bfs.size());
  bmap2.set_used(0x3223b190000, 0x10000, cid, hoid);
  ASSERT_TRUE(bmap2.is_used(cid, 0x3223b190000));
  ASSERT_TRUE(bmap2.is_used(hoid, 0x3223b190000));
  ASSERT_TRUE(bmap2.is_used(cid, 0x3223b19f000));
  ASSERT_TRUE(bmap2.is_used(hoid, 0x3223b19ffff));
}

TEST(bluestore_blob_t, unused) {
  {
    bluestore_blob_t b;
    uint64_t min_alloc_size = 64 << 10; // 64 kB

    // _do_write_small 0x0~1000
    uint64_t offset = 0x0;
    uint64_t length = 0x1000; // 4kB
    uint64_t suggested_boff = 0;
    PExtentVector extents;
    extents.emplace_back(0x1a560000, min_alloc_size);
    b.allocated(p2align(suggested_boff, min_alloc_size), 0 /*no matter*/,
                extents);
    b.mark_used(offset, length);
    ASSERT_FALSE(b.is_unused(offset, length));

    // _do_write_small 0x2000~1000
    offset = 0x2000;
    length = 0x1000;
    b.add_unused(0, 0x10000);
    ASSERT_TRUE(b.is_unused(offset, length));
    b.mark_used(offset, length);
    ASSERT_FALSE(b.is_unused(offset, length));

    // _do_write_small 0xc000~2000
    offset = 0xc000;
    length = 0x2000;
    ASSERT_TRUE(b.is_unused(offset, length));
    b.mark_used(offset, length);
    ASSERT_FALSE(b.is_unused(offset, length));
  }

  {
    bluestore_blob_t b;
    uint64_t min_alloc_size = 64 << 10; // 64 kB

    // _do_write_small 0x11000~1000
    uint64_t offset = 0x11000;
    uint64_t length = 0x1000; // 4kB
    uint64_t suggested_boff = 0x11000;
    PExtentVector extents;
    extents.emplace_back(0x1a560000, min_alloc_size);
    b.allocated(p2align(suggested_boff, min_alloc_size), 0 /*no matter*/,
                extents);
    b.add_unused(0, offset);
    b.add_unused(offset + length, min_alloc_size * 2 - offset - length);
    b.mark_used(offset, length);
    ASSERT_FALSE(b.is_unused(offset, length));

    // _do_write_small 0x15000~3000
    offset = 0x15000;
    length = 0x3000;
    ASSERT_TRUE(b.is_unused(offset, length));
    b.mark_used(offset, length);
    ASSERT_FALSE(b.is_unused(offset, length));
  }

  {
    // reuse blob
    bluestore_blob_t b;
    uint64_t min_alloc_size = 64 << 10; // 64 kB

    // _do_write_small 0x2a000~1000
    // and 0x1d000~1000
    uint64_t unused_granularity = 0x3000;
    // offsets and lenght below are selected to
    // be aligned with unused_granularity
    uint64_t offset0 = 0x2a000;
    uint64_t offset = 0x1d000;
    uint64_t length = 0x1000; // 4kB
    PExtentVector extents;
    extents.emplace_back(0x410000, min_alloc_size);
    b.allocated(p2align(offset0, min_alloc_size), min_alloc_size, extents);
    b.add_unused(0, min_alloc_size * 3);
    b.mark_used(offset0, length);
    ASSERT_FALSE(b.is_unused(offset0, length));
    ASSERT_TRUE(b.is_unused(offset, length));

    extents.clear();
    extents.emplace_back(0x430000, min_alloc_size);
    b.allocated(p2align(offset, min_alloc_size), min_alloc_size, extents);
    b.mark_used(offset, length);
    ASSERT_FALSE(b.is_unused(offset0, length));
    ASSERT_FALSE(b.is_unused(offset, length));
    ASSERT_FALSE(b.is_unused(offset, unused_granularity));

    ASSERT_TRUE(
        b.is_unused(0, offset / unused_granularity * unused_granularity));
    ASSERT_TRUE(b.is_unused(offset + length, offset0 - offset - length));
    auto end0_aligned = round_up_to(offset0 + length, unused_granularity);
    ASSERT_TRUE(b.is_unused(end0_aligned, min_alloc_size * 3 - end0_aligned));
  }
}
// This UT is primarily intended to show how repair procedure
// causes erroneous write to INVALID_OFFSET which is reported in
// https://tracker.ceph.com/issues/51682
// Basic map_any functionality is tested as well though.
//
TEST(bluestore_blob_t, wrong_map_bl_in_51682) {
  {
    bluestore_blob_t b;
    uint64_t min_alloc_size = 4 << 10; // 64 kB

    b.allocated_test(bluestore_pextent_t(0x17ba000, 4 * min_alloc_size));
    b.allocated_test(bluestore_pextent_t(0x17bf000, 4 * min_alloc_size));
    b.allocated_test(bluestore_pextent_t(bluestore_pextent_t::INVALID_OFFSET,
                                         1 * min_alloc_size));
    b.allocated_test(bluestore_pextent_t(0x153c44d000, 7 * min_alloc_size));

    b.mark_used(0, 0x8000);
    b.mark_used(0x9000, 0x7000);

    string s(0x7000, 'a');
    bufferlist bl;
    bl.append(s);
    const size_t num_expected_entries = 5;
    uint64_t expected[num_expected_entries][2] = {{0x17ba000, 0x4000},
                                                  {0x17bf000, 0x3000},
                                                  {0x17c0000, 0x3000},
                                                  {0xffffffffffffffff, 0x1000},
                                                  {0x153c44d000, 0x3000}};
    size_t expected_pos = 0;
    b.map_bl(0, bl, [&](uint64_t o, bufferlist &bl) {
      ASSERT_EQ(o, expected[expected_pos][0]);
      ASSERT_EQ(bl.length(), expected[expected_pos][1]);
      ++expected_pos;
    });
    // 0x5000 is an improper offset presumably provided when doing a repair
    b.map_bl(0x5000, bl, [&](uint64_t o, bufferlist &bl) {
      ASSERT_EQ(o, expected[expected_pos][0]);
      ASSERT_EQ(bl.length(), expected[expected_pos][1]);
      ++expected_pos;
    });
    ASSERT_EQ(expected_pos, num_expected_entries);
  }
}

TEST(bluestore_blob_t, get_unused_mask) {
  uint32_t disk_block = 4 * 1024;
  for (uint32_t alloc = 4 * 1024; alloc <= 256 * 1024; alloc *= 2) {
    for (uint32_t t = 0; t < 10000; t++) {
      bluestore_blob_t b;
      uint32_t size = (rand() % 10 + 1) * alloc;
      b.allocated_test({uint64_t(rand() * 0x1000), size});
      b.add_unused(0, size);
      // sprinkle used
      uint32_t regions = (rand() % 4) + 1;
      for (uint32_t i = 0; i < regions; i++) {
        uint32_t left = (rand() % 4) ?
          rand() % (size / disk_block + 1) * disk_block : //aligned to disk block
          (rand() * 1024 + rand()) % size; // completely free
        uint32_t right = (rand() % 4) ?
          rand() % (size / disk_block + 1) * disk_block : //aligned to disk block
          (rand() * 1024 + rand()) % size; // completely free
        if (left == right) continue;
        if (left > right) swap(left, right);
        b.mark_used(left, right - left);
      }

      for (uint32_t io_chunk_size = 1024; io_chunk_size <= 32 * 1024; io_chunk_size *= 2) {
        if (size < io_chunk_size || (size % io_chunk_size) != 0) {
          continue;
        }
        if (size / io_chunk_size > 64) continue;
        uint32_t io_begin = rand() % (size / io_chunk_size + 1) * io_chunk_size;
        uint32_t io_end  = rand() % (size / io_chunk_size + 1) * io_chunk_size;
        if (io_begin == io_end) continue;
        if (io_begin > io_end) swap(io_begin, io_end);

        uint64_t mask = 0;
        uint64_t bit = 1;
        for (uint32_t i = io_begin; i < io_end; i += io_chunk_size) {
          mask = mask | (b.is_unused(i, io_chunk_size) ? bit : 0);
          bit = bit << 1;
        }
        uint64_t result = b.get_unused_mask(io_begin, io_end - io_begin, io_chunk_size);
        auto ref = std::bitset<64>(mask).to_string().substr(64 - (io_end - io_begin) / io_chunk_size);
        auto uuu = std::bitset<64>(result).to_string().substr(64 - (io_end - io_begin) / io_chunk_size);
        EXPECT_EQ(ref, uuu);
      }
    }
  }
}

class bluestore_blob_t_test :
  public ::testing::Test,
  public ::testing::WithParamInterface<std::vector<int>>
{
};

TEST_P(bluestore_blob_t_test, release_extents)
{
  // how to construct valid release input
  // 1. pre-release area (might be empty)
  // 2. release area (cannot be empty anywhere), likely to continue extents
  // 3. post-release area (might be empty)
  // result:
  // pre-release + empty_region + post-release
  // +
  // release area

  std::vector<int> param = GetParam();
  ASSERT_EQ(param.size(), 8);
  uint32_t alloc_unit =         param[0];
  uint32_t test_region_range =  param[1];
  uint32_t test_is_empty_nom =  param[2];
  uint32_t test_is_empty_denom = param[3];
  uint32_t test_pmp_range =     param[4];
  uint32_t test_pmp_iszero =    param[5];
  uint32_t test_pmp_cont_nom =  param[6];
  uint32_t test_pmp_cont_denom = param[7];

  auto generate = [&](PExtentVector* cont, PExtentVector& v, uint32_t num_aus) {
    bool prev_is_empty = false;
    uint32_t illegal_pos = (uint32_t)-1;
    while (num_aus > 0) {
      uint32_t a = (rand() % test_region_range) + 1;
      if (a > num_aus) a = num_aus;
      if (prev_is_empty) {
        prev_is_empty = false;
      } else {
        prev_is_empty = (rand() % test_is_empty_denom) < test_is_empty_nom;
      }
      if (prev_is_empty) {
        v.emplace_back(bluestore_pextent_t::INVALID_OFFSET, a * alloc_unit);
      } else {
        if (cont && cont->size() > 0 && cont->back().is_valid()) {
          v.emplace_back(cont->back().end(), a * alloc_unit);
          cont = nullptr;
        } else {
          uint32_t pos;
          do {
            pos = (rand() % 1000000) * alloc_unit;
          } while (pos == illegal_pos);
          v.emplace_back(pos, a * alloc_unit);
          illegal_pos = pos + a * alloc_unit;
        }
      }
      num_aus -= a;
    }
  };
  auto generate_nonempty = [&](PExtentVector* cont, PExtentVector& v, uint32_t num_aus) {
    uint32_t illegal_pos = (uint32_t)-1;
    while (num_aus > 0) {
      uint32_t a = (rand() % test_region_range) + 1;
      if (a > num_aus) a = num_aus;
      if (cont && cont->size() > 0 && cont->back().is_valid()) {
        illegal_pos = cont->back().end() + a * alloc_unit;
        v.emplace_back(cont->back().end(), a * alloc_unit);
        cont = nullptr;
      } else {
        uint32_t pos;
        do {
          pos = (rand() % 1000000) * alloc_unit;
        } while (pos == illegal_pos);
        v.emplace_back(pos, a * alloc_unit);
        illegal_pos = pos + a * alloc_unit;
      }
      num_aus -= a;
    }
  };
  auto append = [&](PExtentVector& dest, const PExtentVector& src) {
    for (auto s: src) {
      if (dest.size() > 0 &&
        ((dest.back().is_valid() && dest.back().end() == s.offset) ||
        (!dest.back().is_valid() && !s.is_valid()) ) ) {
        dest.back().length += s.length;
      } else {
        dest.push_back(s);
      }
    }
  };

  for (int i = 0; i < 10000; i++) {
    PExtentVector pre;
    PExtentVector mid;
    PExtentVector post;

    uint32_t aus1 = std::rand() % (test_pmp_range + test_pmp_iszero);
    uint32_t punch_offset = 0;
    if (aus1 > test_pmp_iszero) {
      aus1 -= test_pmp_iszero;
      generate(nullptr, pre, aus1);
      punch_offset = aus1 * alloc_unit;
    } else {
      aus1 = 0;
    }
    uint32_t aus2 = (std::rand() % test_pmp_range) + 1;
    uint32_t punch_length = aus2 * alloc_unit;
    bool cont2 = std::rand() % test_pmp_cont_denom < test_pmp_cont_nom;
    generate_nonempty(cont2 ? &pre: nullptr, mid, aus2);
    uint32_t aus3 = std::rand() % (test_pmp_range + test_pmp_iszero);
    bool cont3 = std::rand() % test_pmp_cont_denom < test_pmp_cont_nom;
    if (aus3 > test_pmp_iszero) {
      aus3 -= test_pmp_iszero;
      generate(cont3 ? &mid: nullptr, post, aus3);
    } else {
      aus3 = 0;
    }
    uint32_t total_length = (aus1 + aus2 + aus3) * alloc_unit;

    PExtentVector input;
    input.insert(input.end(), pre.begin(), pre.end());
    append(input, mid);
    append(input, post);
    PExtentVector output;
    output.insert(output.end(), pre.begin(), pre.end());
    PExtentVector empty;
    empty.emplace_back(bluestore_pextent_t::INVALID_OFFSET, punch_length);
    append(output, empty);
    append(output, post);

    bluestore_blob_t blob;
    blob.allocated(0, total_length, input);
    PExtentVector result;
//    std::cout << "inp=" << blob.get_extents() << std::endl;
//    std::cout << "punch=0x" << std::hex << punch_offset << "~" << punch_length
//              << std::dec << std::endl;
    //PExtentVector punch;
    //punch.emplace_back(punch_offset, punch_length);
    //blob.release_extents(false, punch, &result);
    blob.release_extents(punch_offset, punch_length, &result);
//    std::cout << "rel=" << result << std::endl;
//    std::cout << "out=" << blob.get_extents() << std::endl;
//    std::cout << std::endl;
    ASSERT_EQ(result, mid);
    ASSERT_EQ(blob.get_extents(), output);
  }
}

/*
  uint32_t alloc_unit = 4096;
  uint32_t test_region_range = 5;
  uint32_t test_is_empty_nom = 1;
  uint32_t test_is_empty_denom = 3;
  uint32_t test_pmp_range = 10;
  uint32_t test_pmp_iszero = 3;
  uint32_t test_pmp_cont_nom = 2;
  uint32_t test_pmp_cont_denom = 4;
  */
INSTANTIATE_TEST_SUITE_P(
  ObjectStore,
  bluestore_blob_t_test,
  ::testing::Values(
    std::vector<int>({4096, 5, 1, 3, 10, 3, 2, 4}),
    std::vector<int>({4096, 10, 2, 3, 30, 10, 3, 5}),
    std::vector<int>({8192, 10, 2, 5, 30, 10, 4, 5}),
    std::vector<int>({32768, 15, 1, 6, 60, 30, 3, 4})
    )
);

class bluestore_blob_use_tracker_t_test :
  public ::testing::Test,
  public ::testing::WithParamInterface<std::vector<int>>
{
};

TEST_P(bluestore_blob_use_tracker_t_test, put_simple)
{
  // generate offset / length
  // get region [offset~length] in tracker
  // choose randomly x points in range [offset~length]
  // in random order
  // put them into tracker
  // check if all is cleared as it should

  std::vector<int> param = GetParam();
  ASSERT_EQ(param.size(), 6);
  uint32_t alloc_unit =         param[0];
  uint32_t test_size_range =    param[1];
  uint32_t test_offset_range =  param[2];
  uint32_t test_offset_length = param[3];
  uint32_t test_aligned_nom =   param[4];
  uint32_t test_aligned_denom = param[5];

  auto rand_next = [&](uint32_t prev) -> uint32_t {
    uint32_t next;
    uint32_t len = rand() % test_size_range + 1;
    if (rand() % test_aligned_denom < test_aligned_nom) {
      // go for aligned
      next = p2roundup(prev + len, alloc_unit);
    } else {
      // unaligned
      next = prev + len;
    }
    return next;
  };
  auto rand_pos = [&](uint32_t range) -> uint32_t {
    if (rand() % test_aligned_denom < test_aligned_nom) {
      return p2align(rand() % range, alloc_unit);
    } else {
      return rand() % range;
    }
  };

  for (int k = 0; k < 10000; k++) {
    std::map<int, std::pair<int, int>> regions;
    uint32_t offset = rand_pos(test_offset_range);
    uint32_t length = 0;
    while (length == 0) {
      length = rand_pos(test_offset_length);
    }
    //std::cout << std::hex << "offset=" << offset
    //          << " length=" << length << std::dec << std::endl;
    uint32_t i = offset;
    uint32_t j = offset;
    while (i < offset + length) {
      j = rand_next(i);
      if (j > offset + length)
        j = offset + length;
      regions[rand() * 10000 + regions.size()] = std::make_pair(i, j - i);
      i = j;
    }
    bluestore_blob_use_tracker_t t;
    t.init(offset + length, alloc_unit);
    t.get(offset, length);

    interval_set<uint32_t> released;
    for (auto r : regions) {
      auto v = t.put_simple(r.second.first, r.second.second);
      //std::cout << std::hex << "0x" << r.second.first << "~" << r.second.second
      //          << "->0x" << v.first << "~" << v.second << std::dec << std::endl;
      if (v.second > 0) {
        released.insert(v.first, v.second);
      }
    }
    ASSERT_FALSE(released.empty());
    ASSERT_EQ(t.get_referenced_bytes(), 0);
    ASSERT_EQ(released.begin().get_start(), p2align(offset, alloc_unit));
    ASSERT_EQ(released.begin().get_end(), p2roundup(offset + length, alloc_unit));
  }
}

/*
  uint32_t alloc_unit = 4096;
  uint32_t test_size_range = 10000;
  uint32_t test_offset_range = 50000;
  uint32_t test_offset_length = 100000;
  uint32_t test_aligned_denom = 3;
  uint32_t test_aligned_nom = 2;
*/
INSTANTIATE_TEST_SUITE_P(
  BlueStore,
  bluestore_blob_use_tracker_t_test,
  ::testing::Values(
    std::vector<int>({4096, 10000, 50000, 100000, 2, 3}),
    std::vector<int>({4096, 10000, 40000, 80000, 1, 11}),
    std::vector<int>({8192, 30000, 80000, 160000, 2, 4}),
    std::vector<int>({32768, 40000, 80000, 160000, 5, 6})
    )
);


//---------------------------------------------------------------------------------
static int verify_extent(const extent_t &ext, const extent_t *ext_arr,
                         uint64_t ext_arr_size, uint64_t idx) {
  const extent_t &ext_ref = ext_arr[idx];
  if (ext.offset == ext_ref.offset && ext.length == ext_ref.length) {
    return 0;
  } else {
    std::cerr << "mismatch was found at index " << idx << std::endl;
    if (ext.length == 0) {
      std::cerr << "Null extent was returned at idx = " << idx << std::endl;
    }
    unsigned start = std::max(((int32_t)(idx)-3), 0);
    unsigned end = std::min(idx + 3, ext_arr_size);
    for (unsigned j = start; j < end; j++) {
      const extent_t &ext_ref = ext_arr[j];
      std::cerr << j << ") ref_ext = [" << ext_ref.offset << ", "
                << ext_ref.length << "]" << std::endl;
    }
    std::cerr << idx << ") ext     = [" << ext.offset << ", " << ext.length
              << "]" << std::endl;
    return -1;
  }
}

//---------------------------------------------------------------------------------
static int test_extents(uint64_t index, extent_t *ext_arr,
                        uint64_t ext_arr_size, SimpleBitmap &sbmap, bool set) {
  const uint64_t MAX_JUMP_BIG = 1523;
  const uint64_t MAX_JUMP_SMALL = 19;
  const uint64_t MAX_LEN_BIG = 523;
  const uint64_t MAX_LEN_SMALL = 23;

  uint64_t n = sbmap.get_size();
  uint64_t offset = 0;
  unsigned length, jump, i;
  for (i = 0; i < ext_arr_size; i++) {
    if (i & 3) {
      jump = std::rand() % MAX_JUMP_BIG;
    } else {
      jump = std::rand() % MAX_JUMP_SMALL;
    }
    offset += jump;
    if (i & 1) {
      length = std::rand() % MAX_LEN_BIG;
    } else {
      length = std::rand() % MAX_LEN_SMALL;
    }
    // make sure no zero length will be used
    length++;
    if (offset + length >= n) {
      break;
    }

    bool success;
    if (set) {
      success = sbmap.set(offset, length);
    } else {
      success = sbmap.clr(offset, length);
    }
    if (!success) {
      std::cerr << "Failed sbmap." << (set ? "set(" : "clr(") << offset << ", "
                << length << ")" << std::endl;
      return -1;
    }

    // if this is not the first entry and no jump -> merge extents
    if ((i == 0) || (jump > 0)) {
      ext_arr[i] = {offset, length};
    } else {
      // merge 2 extents
      i--;
      ext_arr[i].length += length;
    }
    offset += length;
  }
  unsigned arr_size = std::min((uint64_t)i, ext_arr_size);
  std::cout << std::hex << std::right;
  std::cout << "[" << index << "] " << (set ? "Set::" : "Clr::")
            << " extents count = 0x" << arr_size;
  std::cout << std::dec << std::endl;

  offset = 0;
  extent_t ext;
  for (unsigned i = 0; i < arr_size; i++) {
    if (set) {
      ext = sbmap.get_next_set_extent(offset);
    } else {
      ext = sbmap.get_next_clr_extent(offset);
    }

    if (verify_extent(ext, ext_arr, ext_arr_size, i) != 0) {
      return -1;
    }
    offset = ext.offset + ext.length;
  }

  if (set) {
    ext = sbmap.get_next_set_extent(offset);
  } else {
    ext = sbmap.get_next_clr_extent(offset);
  }
  if (ext.length == 0) {
    return 0;
  } else {
    std::cerr << "sbmap.get_next_" << (set ? "set" : "clr") << "_extent("
              << offset << ") return length = " << ext.length << std::endl;
    return -1;
  }
}

//---------------------------------------------------------------------------------
TEST(SimpleBitmap, basic) {
  const uint64_t MAX_EXTENTS_COUNT = 7131177;
  std::unique_ptr<extent_t[]> ext_arr =
      std::make_unique<extent_t[]>(MAX_EXTENTS_COUNT);
  ASSERT_TRUE(ext_arr != nullptr);
  const uint64_t BIT_COUNT = 4ULL << 30; // 4Gb = 512MB
  SimpleBitmap sbmap(g_ceph_context, BIT_COUNT);

  // use current time as seed for random generator
  std::srand(std::time(nullptr));
  for (unsigned i = 0; i < 3; i++) {
    memset(ext_arr.get(), 0, sizeof(extent_t) * MAX_EXTENTS_COUNT);
    sbmap.clear_all();
    ASSERT_TRUE(
        test_extents(i, ext_arr.get(), MAX_EXTENTS_COUNT, sbmap, true) == 0);

    memset(ext_arr.get(), 0, sizeof(extent_t) * MAX_EXTENTS_COUNT);
    sbmap.set_all();
    ASSERT_TRUE(
        test_extents(i, ext_arr.get(), MAX_EXTENTS_COUNT, sbmap, false) == 0);
  }
}

//---------------------------------------------------------------------------------
static int test_intersections(unsigned test_idx, SimpleBitmap &sbmap,
                              uint8_t map[], uint64_t map_size) {
  const uint64_t MAX_LEN_BIG = 523;
  const uint64_t MAX_LEN_SMALL = 23;

  bool success;
  uint64_t set_op_count = 0, clr_op_count = 0;
  unsigned length, i;
  for (i = 0; i < map_size / (MAX_LEN_BIG * 2); i++) {
    uint64_t offset = (std::rand() % (map_size - 1));
    if (i & 1) {
      length = std::rand() % MAX_LEN_BIG;
    } else {
      length = std::rand() % MAX_LEN_SMALL;
    }
    // make sure no zero length will be used
    length++;
    if (offset + length >= map_size) {
      continue;
    }
    // 2:1 set/clr
    bool set = (std::rand() % 3);
    if (set) {
      success = sbmap.set(offset, length);
      memset(map + offset, 0xFF, length);
      set_op_count++;
    } else {
      success = sbmap.clr(offset, length);
      memset(map + offset, 0x0, length);
      clr_op_count++;
    }
    if (!success) {
      std::cerr << "Failed sbmap." << (set ? "set(" : "clr(") << offset << ", "
                << length << ")" << std::endl;
      return -1;
    }
  }

  uint64_t set_bit_count = 0;
  uint64_t clr_bit_count = 0;
  for (uint64_t idx = 0; idx < map_size; idx++) {
    if (map[idx]) {
      set_bit_count++;
      success = sbmap.bit_is_set(idx);
    } else {
      clr_bit_count++;
      success = sbmap.bit_is_clr(idx);
    }
    if (!success) {
      std::cerr << "expected: sbmap.bit_is_" << (map[idx] ? "set(" : "clr(")
                << idx << ")" << std::endl;
      return -1;
    }
  }
  std::cout << std::hex << std::right << __func__;
  std::cout << " [" << test_idx << "] set_bit_count = 0x" << std::setfill('0')
            << std::setw(8) << set_bit_count << ", clr_bit_count = 0x"
            << std::setfill('0') << std::setw(8) << clr_bit_count
            << ", sum = 0x" << set_bit_count + clr_bit_count << std::endl;
  std::cout << std::dec;
  uint64_t offset = 0;
  for (uint64_t i = 0; i < (set_op_count + clr_op_count); i++) {
    extent_t ext = sbmap.get_next_set_extent(offset);
    // std::cout << "set_ext:: " << i << ") [" << ext.offset     << ", " <<
    // ext.length     << "]" << std::endl;
    for (uint64_t idx = ext.offset; idx < ext.offset + ext.length; idx++) {
      if (map[idx] != 0xFF) {
        std::cerr << "map[" << idx << "] is clear, but extent [" << ext.offset
                  << ", " << ext.length << "] is set" << std::endl;
        return -1;
      }
    }
    offset = ext.offset + ext.length;
  }

  offset = 0;
  for (uint64_t i = 0; i < (set_op_count + clr_op_count); i++) {
    extent_t ext = sbmap.get_next_clr_extent(offset);
    // std::cout << "clr_ext:: " << i << ") [" << ext.offset     << ", " <<
    // ext.length     << "]" << std::endl;
    for (uint64_t idx = ext.offset; idx < ext.offset + ext.length; idx++) {
      if (map[idx]) {
        std::cerr << "map[" << idx << "] is set, but extent [" << ext.offset
                  << ", " << ext.length << "] is free" << std::endl;
        return -1;
      }
    }
    offset = ext.offset + ext.length;
  }

  return 0;
}

//---------------------------------------------------------------------------------
TEST(SimpleBitmap, intersection) {
  const uint64_t MAP_SIZE = 1ULL << 30; // 1G
  SimpleBitmap sbmap(g_ceph_context, MAP_SIZE);

  // use current time as seed for random generator
  std::srand(std::time(nullptr));

  std::unique_ptr<uint8_t[]> map = std::make_unique<uint8_t[]>(MAP_SIZE);
  ASSERT_TRUE(map != nullptr);

  for (unsigned i = 0; i < 1; i++) {
    sbmap.clear_all();
    memset(map.get(), 0, MAP_SIZE);
    ASSERT_TRUE(test_intersections(i, sbmap, map.get(), MAP_SIZE) == 0);

    sbmap.set_all();
    memset(map.get(), 0xFF, MAP_SIZE);
    ASSERT_TRUE(test_intersections(i, sbmap, map.get(), MAP_SIZE) == 0);
  }
}

//---------------------------------------------------------------------------------
static int test_extents_boundaries(uint64_t index, extent_t *ext_arr,
                                   uint64_t ext_arr_size, SimpleBitmap &sbmap,
                                   bool set) {
  uint64_t n = sbmap.get_size();
  uint64_t offset = 0, k = 0;
  for (unsigned i = 0; i < 64; i++) {
    offset += i;
    if (offset >= n) {
      break;
    }

    for (unsigned length = 1; length <= 128; length++) {
      if (offset + length >= n) {
        break;
      }

      if (k >= ext_arr_size) {
        break;
      }
      bool success;
      if (set) {
        success = sbmap.set(offset, length);
      } else {
        success = sbmap.clr(offset, length);
      }
      if (!success) {
        std::cerr << "Failed sbmap." << (set ? "set(" : "clr(") << offset
                  << ", " << length << ")" << std::endl;
        return -1;
      }
      ext_arr[k++] = {offset, length};
      if (length < 64) {
        offset += 64;
      } else {
        offset += 128;
      }
    }
    if (k >= ext_arr_size) {
      break;
    }
  }

  unsigned arr_size = std::min((uint64_t)k, ext_arr_size);
  std::cout << std::hex << std::right << __func__;
  std::cout << " [" << index << "] " << (set ? "Set::" : "Clr::")
            << " extents count = 0x" << arr_size;
  std::cout << std::dec << std::endl;

  offset = 0;
  extent_t ext;
  for (unsigned i = 0; i < arr_size; i++) {
    if (set) {
      ext = sbmap.get_next_set_extent(offset);
    } else {
      ext = sbmap.get_next_clr_extent(offset);
    }

    if (verify_extent(ext, ext_arr, ext_arr_size, i) != 0) {
      return -1;
    }
    offset = ext.offset + ext.length;
  }

  if (set) {
    ext = sbmap.get_next_set_extent(offset);
  } else {
    ext = sbmap.get_next_clr_extent(offset);
  }
  if (ext.length == 0) {
    return 0;
  } else {
    std::cerr << "sbmap.get_next_" << (set ? "set" : "clr") << "_extent("
              << offset << ") return length = " << ext.length << std::endl;
    return -1;
  }
}

//---------------------------------------------------------------------------------
TEST(SimpleBitmap, boundaries) {
  const uint64_t MAX_EXTENTS_COUNT = 64 << 10;
  std::unique_ptr<extent_t[]> ext_arr =
      std::make_unique<extent_t[]>(MAX_EXTENTS_COUNT);
  ASSERT_TRUE(ext_arr != nullptr);

  // use current time as seed for random generator
  std::srand(std::time(nullptr));

  uint64_t bit_count = 32 << 20; // 32Mb = 4MB
  unsigned count = 0;
  for (unsigned i = 0; i < 64; i++) {
    SimpleBitmap sbmap(g_ceph_context, bit_count + i);
    memset(ext_arr.get(), 0, sizeof(extent_t) * MAX_EXTENTS_COUNT);
    sbmap.clear_all();
    ASSERT_TRUE(test_extents_boundaries(count, ext_arr.get(), MAX_EXTENTS_COUNT,
                                        sbmap, true) == 0);

    memset(ext_arr.get(), 0, sizeof(extent_t) * MAX_EXTENTS_COUNT);
    sbmap.set_all();
    ASSERT_TRUE(test_extents_boundaries(count++, ext_arr.get(),
                                        MAX_EXTENTS_COUNT, sbmap, false) == 0);
  }
}

//---------------------------------------------------------------------------------
TEST(SimpleBitmap, boundaries2) {
  const uint64_t bit_count_base = 64 << 10; // 64Kb = 8MB
  const extent_t null_extent = {0, 0};

  for (unsigned i = 0; i < 64; i++) {
    uint64_t bit_count = bit_count_base + i;
    extent_t full_extent = {0, bit_count};
    SimpleBitmap sbmap(g_ceph_context, bit_count);

    sbmap.set(0, bit_count);
    ASSERT_TRUE(sbmap.get_next_set_extent(0) == full_extent);
    ASSERT_TRUE(sbmap.get_next_clr_extent(0) == null_extent);

    for (uint64_t bit = 0; bit < bit_count; bit++) {
      sbmap.clr(bit, 1);
    }
    ASSERT_TRUE(sbmap.get_next_set_extent(0) == null_extent);
    ASSERT_TRUE(sbmap.get_next_clr_extent(0) == full_extent);

    for (uint64_t bit = 0; bit < bit_count; bit++) {
      sbmap.set(bit, 1);
    }
    ASSERT_TRUE(sbmap.get_next_set_extent(0) == full_extent);
    ASSERT_TRUE(sbmap.get_next_clr_extent(0) == null_extent);

    sbmap.clr(0, bit_count);
    ASSERT_TRUE(sbmap.get_next_set_extent(0) == null_extent);
    ASSERT_TRUE(sbmap.get_next_clr_extent(0) == full_extent);
  }
}

TEST(SimpleBitmap, multithread) {
  generator_type rng(1234567);
  // 2^10 = 1K * 4KB = 4MB
  // 2^20 = 1M * 4KB = 4GB
  // 2^30 = 1G * 4KB = 4TB
  for (uint64_t scale = 10; scale < 30; scale++) {
    uint64_t bit_count = boost::uniform_int<uint64_t>(1 << scale, 2 << scale)(rng);
    std::cout << "bit_count=" << bit_count << std::endl;
    SimpleBitmap sbmap(g_ceph_context, bit_count);

    auto randomer = [&](int thread_nr, int64_t* overall_set) {
      generator_type local_rng(thread_nr);
      boost::uniform_int<> size_gen(1, 100);
      boost::uniform_int<> set_clear_gen(0,1);
      int64_t overall_set_counter = 0;
      for (int i = 0; i < 100000; i++) {
        uint64_t size = size_gen(local_rng);
        uint64_t location = boost::uniform_int<uint64_t>(0, bit_count - size)(local_rng);
        int d = set_clear_gen(local_rng);
        if (d) {
          overall_set_counter += sbmap.set_atomic(location, size);
        } else {
          overall_set_counter -= sbmap.clr_atomic(location, size);
        }
      }
      *overall_set = overall_set_counter;
    };
    static constexpr uint8_t thread_count = 8;
    thread thr[thread_count];
    int64_t overall_set[thread_count] = {0};
    for (int t = 0; t < thread_count; t++) {
      thr[t] = thread(randomer, t, &overall_set[t]);
    }
    int64_t bits_set_in_threads = 0;
    for (int t = 0; t < thread_count; t++) {
      thr[t].join();
      bits_set_in_threads += overall_set[t];
    }

    uint64_t bits_cleared = sbmap.clr_atomic(0, bit_count);
    EXPECT_EQ(bits_cleared, bits_set_in_threads);
  }
}

TEST(shared_blob_2hash_tracker_t, basic_test) {
  shared_blob_2hash_tracker_t t1(1024 * 1024, 4096);

  ASSERT_TRUE(t1.count_non_zero() == 0);

  t1.inc(0, 0, 1);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(0, 0, -1);
  ASSERT_TRUE(t1.count_non_zero() == 0);

  t1.inc(3, 0x1000, 2);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(3, 0x1000, -1);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(3, 0x1000, -1);
  ASSERT_TRUE(t1.count_non_zero() == 0);

  t1.inc(2, 0x2000, 5);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(18, 0x2000, -5);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(18, 0x2000, 1);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(2, 0x2000, -1);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(18, 0x2000, 4);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(2, 0x2000, -4);
  ASSERT_TRUE(t1.count_non_zero() == 0);

  t1.inc(3, 0x3000, 2);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(4, 0x3000, -1);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(4, 0x3000, -1);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(3, 0x3000, -2);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(4, 0x3000, 1);
  ASSERT_TRUE(t1.count_non_zero() != 0);
  t1.inc(4, 0x3000, 1);
  ASSERT_TRUE(t1.count_non_zero() == 0);

  t1.inc(5, 0x1000, 1);
  t1.inc(5, 0x2000, 3);
  t1.inc(5, 0x3000, 2);
  t1.inc(5, 0x8000, 1);

  ASSERT_TRUE(t1.count_non_zero() != 0);

  ASSERT_TRUE(!t1.test_all_zero(5, 0x1000));
  ASSERT_TRUE(!t1.test_all_zero(5, 0x2000));
  ASSERT_TRUE(!t1.test_all_zero(5, 0x3000));
  ASSERT_TRUE(t1.test_all_zero(5, 0x4000));
  ASSERT_TRUE(!t1.test_all_zero(5, 0x8000));

  ASSERT_TRUE(t1.test_all_zero_range(5, 0, 0x1000));
  ASSERT_TRUE(t1.test_all_zero_range(5, 0x500, 0x500));
  ASSERT_TRUE(!t1.test_all_zero_range(5, 0x500, 0x1500));
  ASSERT_TRUE(!t1.test_all_zero_range(5, 0x1500, 0x3200));
  ASSERT_TRUE(t1.test_all_zero_range(5, 0x4500, 0x1500));
  ASSERT_TRUE(t1.test_all_zero_range(5, 0x4500, 0x3b00));
  ASSERT_TRUE(!t1.test_all_zero_range(5, 0, 0x9000));
}

TEST(bluestore_blob_use_tracker_t, mempool_stats_test) {
  using mempool::bluestore_cache_other::allocated_bytes;
  using mempool::bluestore_cache_other::allocated_items;
  uint64_t other_items0 = allocated_items();
  uint64_t other_bytes0 = allocated_bytes();
  {
    bluestore_blob_use_tracker_t *t1 = new bluestore_blob_use_tracker_t;

    t1->init(1024 * 1024, 4096);
    ASSERT_EQ(256, allocated_items() - other_items0);  // = 1M / 4K
    ASSERT_EQ(1024, allocated_bytes() - other_bytes0); // = 1M / 4K * 4

    delete t1;
    ASSERT_EQ(allocated_items(), other_items0);
    ASSERT_EQ(allocated_bytes(), other_bytes0);
  }
  {
    bluestore_blob_use_tracker_t *t1 = new bluestore_blob_use_tracker_t;

    t1->init(1024 * 1024, 4096);
    t1->add_tail(2048 * 1024, 4096);
    // proper stats update after tail add
    ASSERT_EQ(512, allocated_items() - other_items0);  // = 2M / 4K
    ASSERT_EQ(2048, allocated_bytes() - other_bytes0); // = 2M / 4K * 4

    delete t1;
    ASSERT_EQ(allocated_items(), other_items0);
    ASSERT_EQ(allocated_bytes(), other_bytes0);
  }
  {
    bluestore_blob_use_tracker_t *t1 = new bluestore_blob_use_tracker_t;

    t1->init(1024 * 1024, 4096);
    t1->prune_tail(512 * 1024);
    // no changes in stats after pruning
    ASSERT_EQ(256, allocated_items() - other_items0);  // = 1M / 4K
    ASSERT_EQ(1024, allocated_bytes() - other_bytes0); // = 1M / 4K * 4

    delete t1;
    ASSERT_EQ(allocated_items(), other_items0);
    ASSERT_EQ(allocated_bytes(), other_bytes0);
  }
  {
    bluestore_blob_use_tracker_t *t1 = new bluestore_blob_use_tracker_t;
    bluestore_blob_use_tracker_t *t2 = new bluestore_blob_use_tracker_t;

    t1->init(1024 * 1024, 4096);

    // t1 keeps the same amount of entries + t2 has got half of them
    t1->split(512 * 1024, t2);
    ASSERT_EQ(256 + 128, allocated_items() - other_items0);  //= 1M / 4K*1.5
    ASSERT_EQ(1024 + 512, allocated_bytes() - other_bytes0); //= 1M / 4K*4*1.5

    // t1 & t2 release everything, then t2 get one less entry than t2 had had
    // before
    t1->split(4096, t2);
    ASSERT_EQ(127, allocated_items() - other_items0);     // = 512K / 4K - 1
    ASSERT_EQ(127 * 4, allocated_bytes() - other_bytes0); // = 512L / 4K * 4 - 4
    delete t1;
    delete t2;
    ASSERT_EQ(allocated_items(), other_items0);
    ASSERT_EQ(allocated_bytes(), other_bytes0);
  }
}

// maybe_unpin() may be entered through the shard an onode was in before a
// PG split moved it; the shard that holds it now must do the work, or the
// caller links the onode into the wrong shard's lists under the wrong lock.
TEST(OnodeCache, maybe_unpin_works_on_the_shard_that_holds_the_onode) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> old_shard{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::OnodeCacheShard> new_shard{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "lru", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};
  for (auto* sh : {old_shard.get(), new_shard.get()}) {
    sh->set_bin_count(64);
    sh->set_max(1ull << 40);
  }
  auto coll = ceph::make_ref<BlueStore::Collection>(&store, new_shard.get(),
                                                    bc.get(), coll_t());
  ghobject_t oid(hobject_t(object_t("o1"), "", CEPH_NOSNAP, 1, 0, ""));
  BlueStore::Onode* raw;
  {
    BlueStore::OnodeRef o = new BlueStore::Onode(coll.get(), oid, "");
    o->exists = true;
    coll->onode_space.add_onode(oid, o);
    raw = o.get();
  }
  // promote it: the move-within-LRU path is the one that touches the lists
  for (int b = 0; b < 2; b++) {
    new_shard->shift_bins();
    BlueStore::OnodeRef o = coll->onode_space.lookup(oid);
    ASSERT_TRUE(o);
  }
  uint64_t onodes = 0, pinned = 0;
  new_shard->add_stats(&onodes, &pinned);
  ASSERT_EQ(1u, onodes);

  // as if the caller had read the collection's shard before the split
  old_shard->maybe_unpin(raw);

  onodes = pinned = 0;
  old_shard->add_stats(&onodes, &pinned);
  EXPECT_EQ(0u, onodes);
  EXPECT_EQ(0u, pinned);
  onodes = pinned = 0;
  new_shard->add_stats(&onodes, &pinned);
  EXPECT_EQ(1u, onodes);
  EXPECT_EQ(0u, pinned);
  // the touch stamps the onode into the age bin of the shard whose lists
  // it is in: the list sizes alone cannot tell a wrongly linked onode apart
  EXPECT_EQ(0u, old_shard->sum_bins(0, 64)) << "stamped into the wrong shard";
  EXPECT_EQ(1u, new_shard->sum_bins(0, 64)) << "lost from its shard's bins";

  // the shard that holds the onode must still be able to evict it; an onode
  // linked into old_shard's list leaves new_shard's list inconsistent here
  old_shard->flush();
  EXPECT_TRUE(coll->onode_space.lookup(oid));
  new_shard->flush();
  EXPECT_FALSE(coll->onode_space.lookup(oid));
  onodes = pinned = 0;
  new_shard->add_stats(&onodes, &pinned);
  EXPECT_EQ(0u, onodes);
}

// The data cache budget split among the buffer cache shards, and what the
// data cache asks the autotuner for (BlueStore::MempoolThread::DataCache).
namespace {
constexpr uint64_t MiB = 1ull << 20;
constexpr size_t SHARDS = 32;
constexpr uint64_t TUNED = 2048 * MiB;

uint64_t sum(const std::vector<uint64_t>& v) {
  uint64_t t = 0;
  for (auto x : v) t += x;
  return t;
}
}

class UT_bluestore_cache_shards : virtual public ::testing::Test {
protected:
  using DataCache = BlueStore::MempoolThread::DataCache;

  // The loop the autotuner closes around the data cache: the committed size
  // becomes the shard limits, the shards with data fill them, the cache asks
  // for `scale` of what it holds, and the next commit is that plus a chunk of
  // headroom (PriorityCache::get_chunk). `with_data` shards have more data
  // than any limit; the others have none.
  static uint64_t next_commit(uint64_t committed, size_t with_data, bool scaled) {
    std::vector<uint64_t> held(SHARDS, 0);
    // the shards were split by the current commit and have filled their limits
    auto limits = DataCache::weighted_limits(committed, held);
    for (size_t s = 0; s < with_data; ++s) held[s] = limits[s];
    // ... and are split again by the bytes they hold, and fill again
    limits = DataCache::weighted_limits(committed, held);
    for (size_t s = 0; s < with_data; ++s) held[s] = limits[s];
    double scale = scaled ?
      DataCache::even_split_fraction(committed, held) : 1.0;
    uint64_t request = static_cast<uint64_t>(sum(held) * scale);
    return PriorityCache::get_chunk(request, TUNED);
  }
};

TEST_F(UT_bluestore_cache_shards, weighted_limits_even_when_nothing_held) {
  std::vector<uint64_t> held(SHARDS, 0);
  auto limits = DataCache::weighted_limits(128 * MiB, held);
  ASSERT_EQ(SHARDS, limits.size());
  for (auto l : limits) EXPECT_EQ(4 * MiB, l);
  EXPECT_TRUE(DataCache::weighted_limits(128 * MiB, {}).empty());
}

TEST_F(UT_bluestore_cache_shards, weighted_limits_floor_and_sum) {
  // 15 of 32 shards hold data, unevenly; 17 hold nothing
  uint64_t alloc = 480 * MiB;
  std::vector<uint64_t> held(SHARDS, 0);
  for (size_t s = 0; s < 15; ++s) held[s] = (s + 1) * MiB;
  auto limits = DataCache::weighted_limits(alloc, held);
  uint64_t floor = static_cast<uint64_t>(
    alloc / SHARDS * DataCache::MIN_EVEN_RATIO);
  EXPECT_LE(sum(limits), alloc);
  EXPECT_GE(sum(limits), alloc - SHARDS);   // only the integer rounding is lost
  for (size_t s = 0; s < SHARDS; ++s) {
    EXPECT_GE(limits[s], floor) << s;
    if (held[s] == 0) EXPECT_EQ(floor, limits[s]) << s;
  }
  // more held, bigger limit
  for (size_t s = 1; s < 15; ++s) EXPECT_GT(limits[s], limits[s - 1]) << s;
}

TEST_F(UT_bluestore_cache_shards, weighted_limits_full_even_split_is_fixed_point) {
  uint64_t alloc = 1024 * MiB;
  std::vector<uint64_t> held(SHARDS, alloc / SHARDS);
  auto limits = DataCache::weighted_limits(alloc, held);
  for (auto l : limits) EXPECT_EQ(alloc / SHARDS, l);
}

TEST_F(UT_bluestore_cache_shards, weighted_limits_full_shards_converge_to_even) {
  // four full shards at 40/20/20/20 % of the budget: each resize moves the
  // limits 1/8 of the way to the even split, so there is no uneven state
  // they can freeze in
  uint64_t alloc = 100 * MiB;
  std::vector<uint64_t> held = {40 * MiB, 20 * MiB, 20 * MiB, 20 * MiB};
  uint64_t even = alloc / held.size();
  uint64_t prev_gap = held[0] - even;
  for (int round = 0; round < 40; ++round) {
    auto limits = DataCache::weighted_limits(alloc, held);
    EXPECT_LE(sum(limits), alloc);
    held = limits;                        // every shard fills its limit
    uint64_t gap = held[0] - even;
    EXPECT_LT(gap, prev_gap) << round;
    prev_gap = gap;
  }
  for (auto h : held) EXPECT_NEAR(even, h, MiB / 4);
}

TEST_F(UT_bluestore_cache_shards, even_split_fraction_is_one_when_nothing_is_over) {
  std::vector<uint64_t> held(SHARDS, 3 * MiB);
  EXPECT_DOUBLE_EQ(1.0, DataCache::even_split_fraction(128 * MiB, held));
  EXPECT_DOUBLE_EQ(1.0, DataCache::even_split_fraction(0, held));
  EXPECT_DOUBLE_EQ(1.0, DataCache::even_split_fraction(128 * MiB, {}));
  std::vector<uint64_t> empty(SHARDS, 0);
  EXPECT_DOUBLE_EQ(1.0, DataCache::even_split_fraction(128 * MiB, empty));
}

TEST_F(UT_bluestore_cache_shards, even_split_fraction_caps_shards_over_their_share) {
  // 15 shards hold 8 MiB each under a 128 MiB commit whose even share is
  // 4 MiB: an even split would have held 60 of the 120 MiB
  std::vector<uint64_t> held(SHARDS, 0);
  for (size_t s = 0; s < 15; ++s) held[s] = 8 * MiB;
  EXPECT_DOUBLE_EQ(0.5, DataCache::even_split_fraction(128 * MiB, held));
  // a shard under its share counts as is
  held.assign(SHARDS, 0);
  held[0] = 3 * MiB;
  held[1] = MiB / 2;
  EXPECT_DOUBLE_EQ(1.5 / 3.5, DataCache::even_split_fraction(32 * MiB, held));
}

TEST_F(UT_bluestore_cache_shards, scaled_request_keeps_the_commit_where_the_even_split_had_it) {
  // 15 of 32 shards have data. Under the even split the cache holds 60 of a
  // 128 MiB commit and 60 MiB + 64 MiB headroom rounds back to 128: the
  // commit is a fixed point. With weighted limits the shards hold nearly
  // the whole 128 MiB; asking for all of it by age is committed 184, then
  // more, every round. Asking by age for the even-split fraction only stays
  // at 128 when nothing is left for the LAST request (the saturated pool;
  // the unsaturated one is the tuner test below).
  uint64_t committed = 128 * MiB;
  EXPECT_EQ(committed, next_commit(committed, 15, true));
  EXPECT_EQ(184 * MiB, next_commit(committed, 15, false));
  uint64_t d = committed;
  for (int round = 0; round < 10; ++round) {
    d = next_commit(d, 15, false);
  }
  EXPECT_GE(d, 4 * committed);   // the unscaled loop keeps growing: 576 MiB
  d = committed;
  for (int round = 0; round < 10; ++round) {
    d = next_commit(d, 15, true);
  }
  EXPECT_EQ(committed, d);   // the scaled one does not move
}

TEST_F(UT_bluestore_cache_shards, scaled_request_is_the_full_request_when_shards_are_dense) {
  // every shard has data: the weighted split is the even split, nothing is
  // over its share, and the request is what is held. The commit then grows
  // by the headroom, scaled or not, as it does for any cache whose working
  // set is larger than its budget.
  std::vector<uint64_t> held(SHARDS, 0);
  uint64_t committed = 512 * MiB;
  auto limits = DataCache::weighted_limits(committed, held);
  held = limits;
  EXPECT_DOUBLE_EQ(1.0, DataCache::even_split_fraction(committed, held));
  EXPECT_EQ(next_commit(committed, SHARDS, false), next_commit(committed, SHARDS, true));
  EXPECT_EQ(576 * MiB, next_commit(committed, SHARDS, true));
}

// The data cache's request through the real tuner. A fake cache asks for a
// fixed number of bytes per priority; the data cache asks for its even-split
// fraction by age and for the rest at LAST, as
// DataCache::request_cache_bytes() does.
namespace {
struct FakeCache : public PriorityCache::PriCache {
  std::string name;
  double ratio;
  int64_t want[PriorityCache::Priority::LAST + 1] = {0};
  int64_t bytes[PriorityCache::Priority::LAST + 1] = {0};
  int64_t committed = 0;
  FakeCache(std::string n, double r) : name(n), ratio(r) {}
  int64_t request_cache_bytes(PriorityCache::Priority pri, uint64_t) const override {
    return want[pri] > bytes[pri] ? want[pri] - bytes[pri] : 0;
  }
  int64_t get_cache_bytes(PriorityCache::Priority pri) const override { return bytes[pri]; }
  int64_t get_cache_bytes() const override {
    int64_t t = 0;
    for (auto b : bytes) t += b;
    return t;
  }
  void set_cache_bytes(PriorityCache::Priority pri, int64_t b) override { bytes[pri] = b; }
  void add_cache_bytes(PriorityCache::Priority pri, int64_t b) override { bytes[pri] += b; }
  int64_t commit_cache_size(uint64_t total) override {
    return committed = PriorityCache::get_chunk(get_cache_bytes(), total);
  }
  int64_t get_committed_size() const override { return committed; }
  double get_cache_ratio() const override { return ratio; }
  void set_cache_ratio(double r) override { ratio = r; }
  std::string get_cache_name() const override { return name; }
  void shift_bins() override {}
  void import_bins(const std::vector<uint64_t>&) override {}
  void set_bins(PriorityCache::Priority, uint64_t) override {}
  uint64_t get_bins(PriorityCache::Priority) const override { return 0; }
};

struct Tuner {
  // the c28 test OSD: 2 GiB target, 256 MiB base, 15 % fragmentation, so a
  // 1484.8 MiB pool; meta and kv ratios 0.30, kv_onode 0.04, data the rest
  static constexpr uint64_t POOL = 1484 * MiB + 819 * 1024;
  static int instances;
  // reserve_extra true, as BlueStore constructs it; a distinct perf counter
  // name per instance, since two tuners live in one test
  PriorityCache::Manager pcm{g_ceph_context, POOL, POOL, 64 * TUNED, true,
                             "test-pricache-" + std::to_string(instances++)};
  std::shared_ptr<FakeCache> data{new FakeCache("data", 0.36)};
  std::shared_ptr<FakeCache> meta{new FakeCache("meta", 0.30)};
  std::shared_ptr<FakeCache> kv{new FakeCache("kv", 0.30)};
  std::shared_ptr<FakeCache> kv_onode{new FakeCache("kv_onode", 0.04)};
  Tuner() {
    // with perf counters: balance() commits only the caches that have them
    pcm.insert("data", data, true);
    pcm.insert("meta", meta, true);
    pcm.insert("kv", kv, true);
    pcm.insert("kv_onode", kv_onode, true);
    pcm.tune_memory();   // min == max: the pool, whatever this process maps
    kv->want[PriorityCache::Priority::PRI0] = 64 * MiB;        // RocksDB always
    kv_onode->want[PriorityCache::Priority::PRI0] = 64 * MiB;  // asks a chunk at PRI0
  }
  // the data cache holds `held`, of which an even split would have held
  // `even_part`: that part by age (all in PRI2 here), the rest at LAST
  void data_holds(int64_t held, int64_t even_part) {
    data->want[PriorityCache::Priority::PRI2] = even_part;
    data->want[PriorityCache::Priority::LAST] = held - even_part;
  }
};
int Tuner::instances = 0;
}

TEST(PriorityCache, request_at_last_is_credited) {
  // a cache with content older than its last age bin asks for it at LAST;
  // the ratio split of the remainder must come on top of that grant, and
  // the pool must be handed out in full
  Tuner t;
  t.meta->want[PriorityCache::Priority::PRI2] = 50 * MiB;
  t.meta->want[PriorityCache::Priority::LAST] = 300 * MiB;
  t.data_holds(100 * MiB, 100 * MiB);
  t.pcm.balance();
  int64_t avail = Tuner::POOL - 4 * PriorityCache::get_chunk(1, Tuner::POOL);
  EXPECT_GE(t.meta->bytes[PriorityCache::Priority::LAST], 300 * MiB);
  int64_t granted = t.data->get_cache_bytes() + t.meta->get_cache_bytes() +
                    t.kv->get_cache_bytes() + t.kv_onode->get_cache_bytes();
  EXPECT_NEAR(avail, granted, 4096);
}

TEST_F(UT_bluestore_cache_shards, request_at_last_grows_into_unclaimed_memory) {
  // the hot-set test: 648 MiB hot on 32 shards of which 18 have data; an
  // even split of the 688 MiB commit holds 387 MiB, the weighted one 648;
  // meta holds 6 MiB, RocksDB next to nothing. Most of the pool is unclaimed.
  Tuner t;
  t.meta->want[PriorityCache::Priority::PRI2] = 6 * MiB;
  t.data_holds(648 * MiB, 387 * MiB);
  t.pcm.balance();
  EXPECT_EQ(1484 * MiB + 819 * 1024, t.pcm.get_tuned_mem());
  // every byte asked for by age was granted, the others' included
  EXPECT_EQ(387 * MiB, t.data->bytes[PriorityCache::Priority::PRI2]);
  EXPECT_EQ(6 * MiB, t.meta->bytes[PriorityCache::Priority::PRI2]);
  EXPECT_EQ(64 * MiB, t.kv->bytes[PriorityCache::Priority::PRI0]);
  EXPECT_EQ(64 * MiB, t.kv_onode->bytes[PriorityCache::Priority::PRI0]);
  // the LAST request was served in full from the unclaimed memory, and the
  // data cache still got its ratio share of what was left after that
  EXPECT_GE(t.data->bytes[PriorityCache::Priority::LAST], (648 - 387) * MiB);
  EXPECT_GE(t.data->committed, 648 * MiB + 64 * MiB);   // the hot set fits
  // asking by age for the even-split part only (v4) commits what stock did
  Tuner s;
  s.meta->want[PriorityCache::Priority::PRI2] = 6 * MiB;
  s.data_holds(387 * MiB, 387 * MiB);
  s.pcm.balance();
  EXPECT_LT(s.data->committed, t.data->committed);
  EXPECT_NEAR(688 * MiB, s.data->committed, 16 * MiB);  // the stock commit measured on c28
}

TEST_F(UT_bluestore_cache_shards, request_at_last_takes_nothing_from_age_bins) {
  // the drain test: meta and the RocksDB onode cache hold more than the pool
  // can fund; the even split of a 128 MiB commit held 60 MiB, the weighted
  // one 119. Asking the extra 59 by age (the PR as first pushed) took them
  // from kv_onode; asking at LAST gets nothing and takes nothing.
  Tuner t;
  t.meta->want[PriorityCache::Priority::PRI5] = 700 * MiB;
  t.kv_onode->want[PriorityCache::Priority::PRI10] = 400 * MiB;
  t.data_holds(119 * MiB, 60 * MiB);
  t.pcm.balance();
  int64_t avail = Tuner::POOL - 4 * PriorityCache::get_chunk(1, Tuner::POOL);
  EXPECT_EQ(60 * MiB, t.data->bytes[PriorityCache::Priority::PRI2]);
  EXPECT_EQ(700 * MiB, t.meta->bytes[PriorityCache::Priority::PRI5]);
  // kv_onode, last in age order, gets all that is left; the data cache's
  // LAST request gets nothing
  // (within the tuner's integer truncation of fair shares)
  EXPECT_NEAR(avail - (60 + 700 + 64 + 64) * MiB, t.kv_onode->bytes[PriorityCache::Priority::PRI10], 4096);
  EXPECT_EQ(0, t.data->bytes[PriorityCache::Priority::LAST]);
  EXPECT_EQ(PriorityCache::get_chunk(60 * MiB, Tuner::POOL), t.data->committed);
  EXPECT_EQ(128 * MiB, t.data->committed);
  // the same 119 MiB asked by age, as the PR first did: committed 184, the
  // 59 MiB come out of kv_onode
  Tuner v3;
  v3.meta->want[PriorityCache::Priority::PRI5] = 700 * MiB;
  v3.kv_onode->want[PriorityCache::Priority::PRI10] = 400 * MiB;
  v3.data_holds(119 * MiB, 119 * MiB);
  v3.pcm.balance();
  EXPECT_EQ(184 * MiB, v3.data->committed);
  EXPECT_NEAR(t.kv_onode->bytes[PriorityCache::Priority::PRI10] - 59 * MiB,
              v3.kv_onode->bytes[PriorityCache::Priority::PRI10], 4096);
}

// ---------------------------------------------------------------------------
// onode cache: what any onode cache type must do, checked on every type
// ---------------------------------------------------------------------------

class OnodeCacheTypes : public ::testing::TestWithParam<const char*> {};

INSTANTIATE_TEST_SUITE_P(OnodeCache, OnodeCacheTypes,
                         ::testing::Values("lru", "2q"));

TEST_P(OnodeCacheTypes, added_onode_is_found) {
  OnodeCacheFixture f(GetParam());
  f.create(1);
  EXPECT_TRUE(f.cached(1));
  EXPECT_FALSE(f.cached(2));
  EXPECT_EQ(1u, f.stats().onodes);
  EXPECT_EQ(0u, f.stats().pinned);
}

TEST_P(OnodeCacheTypes, trim_keeps_the_limit_and_evicts_the_least_recently_used) {
  OnodeCacheFixture f(GetParam());
  for (unsigned i = 0; i < 10; i++) {
    f.create(i);
  }
  f.trim_to(4);
  EXPECT_EQ(4u, f.stats().onodes);
  for (unsigned i = 0; i < 6; i++) {
    EXPECT_FALSE(f.cached(i)) << i;
  }
  for (unsigned i = 6; i < 10; i++) {
    EXPECT_TRUE(f.cached(i)) << i;
  }
}

TEST_P(OnodeCacheTypes, a_use_saves_an_onode_from_the_next_trim) {
  OnodeCacheFixture f(GetParam());
  for (unsigned i = 0; i < 4; i++) {
    f.create(i);
  }
  ASSERT_TRUE(f.access(0));   // the oldest becomes the most recently used
  f.trim_to(2);
  EXPECT_TRUE(f.cached(0));
  EXPECT_FALSE(f.cached(1));
  EXPECT_FALSE(f.cached(2));
  EXPECT_TRUE(f.cached(3));
}

TEST_P(OnodeCacheTypes, add_over_the_limit_evicts_the_least_recently_used) {
  OnodeCacheFixture f(GetParam());
  f.oc->set_max(4);
  for (unsigned i = 0; i < 10; i++) {
    f.create(i);
  }
  f.oc->trim();
  EXPECT_EQ(4u, f.stats().onodes);
  EXPECT_FALSE(f.cached(0));
  EXPECT_TRUE(f.cached(9));
}

TEST_P(OnodeCacheTypes, held_onode_survives_trim_and_counts_as_pinned) {
  OnodeCacheFixture f(GetParam());
  for (unsigned i = 0; i < 4; i++) {
    f.create(i);
  }
  {
    BlueStore::OnodeRef held = f.get(0);
    ASSERT_TRUE(held);
    // pinning is lazy: the trim that meets a held onode takes it off the
    // list and keeps it
    f.trim_to(0);
    EXPECT_EQ(1u, f.stats().onodes);
    EXPECT_EQ(1u, f.stats().pinned);
  }
  // released: unpinned, and back under the limit at the next trim
  EXPECT_EQ(1u, f.stats().onodes);
  EXPECT_EQ(0u, f.stats().pinned);
  f.oc->trim();
  EXPECT_EQ(0u, f.stats().onodes);
}

TEST_P(OnodeCacheTypes, pinned_onode_that_no_longer_exists_leaves_on_release) {
  OnodeCacheFixture f(GetParam());
  f.create(1);
  f.create(2);
  {
    BlueStore::OnodeRef o = f.get(1);
    ASSERT_TRUE(o);
    f.trim_to(1);        // meets the held onode: pinned now
    ASSERT_EQ(1u, f.stats().pinned);
    o->exists = false;   // as a remove does
  }
  EXPECT_EQ(1u, f.stats().onodes);
  EXPECT_EQ(0u, f.stats().pinned);
  EXPECT_FALSE(f.cached(1));
  EXPECT_TRUE(f.cached(2));
}

TEST_P(OnodeCacheTypes, pinned_onode_moves_to_another_shard) {
  OnodeCacheFixture f(GetParam());
  std::unique_ptr<BlueStore::OnodeCacheShard> to{
      BlueStore::OnodeCacheShard::create(g_ceph_context, GetParam(), NULL)};
  to->set_bin_count(64);
  to->set_max(1ull << 40);
  f.create(1);
  f.create(2);
  {
    BlueStore::OnodeRef held = f.get(1);
    ASSERT_TRUE(held);
    {
      std::scoped_lock l(f.oc->lock, to->lock);
      f.oc->_move_pinned(to.get(), held.get());
      f.coll->onode_space.cache = to.get();   // as split_cache() does
    }
    EXPECT_EQ(1u, f.stats().onodes);
    uint64_t onodes = 0, pinned = 0;
    to->add_stats(&onodes, &pinned);
    EXPECT_EQ(1u, onodes);
    EXPECT_EQ(1u, pinned);
  }
  // released into the shard that holds it now
  uint64_t onodes = 0, pinned = 0;
  to->add_stats(&onodes, &pinned);
  EXPECT_EQ(1u, onodes);
  EXPECT_EQ(0u, pinned);
  // the fixture clears the collection through its own shard
  {
    std::scoped_lock l(f.oc->lock, to->lock);
    BlueStore::OnodeRef held = f.coll->onode_space.lookup(f.oid(1));
    to->_move_pinned(f.oc.get(), held.get());
    f.coll->onode_space.cache = f.oc.get();
  }
}


// ---------------------------------------------------------------------------
// the 2q onode cache type: probation and promotion
// ---------------------------------------------------------------------------

namespace {

struct TwoQFixture : OnodeCacheFixture {
  double ratio;
  uint64_t floor = 1024;
  explicit TwoQFixture(double probation_ratio)
    : OnodeCacheFixture("2q"), ratio(probation_ratio) {
    oc->set_probation(ratio, floor);
  }
  void set_ratio(double r) {
    ratio = r;
    oc->set_probation(ratio, floor);
  }
  void set_floor(uint64_t f) {
    floor = f;
    oc->set_probation(ratio, floor);
  }
  /// one use of a cached onode: look it up and drop the reference
  void use(unsigned i) {
    ASSERT_TRUE(get(i));
  }
  /// trim until done: one call evicts only a few onodes
  void trim_all() {
    for (uint64_t before = ~0ull; before != oc->_get_num(); ) {
      before = oc->_get_num();
      oc->trim();
    }
  }
  struct counts { uint64_t onodes, pinned, probation, ghosts; };
  counts stats() {
    counts c{0, 0, 0, 0};
    oc->add_stats(&c.onodes, &c.pinned);
    oc->add_probation_stats(&c.probation, &c.ghosts);
    return c;
  }
};

} // anonymous namespace

TEST(OnodeCache2Q, promoted_after_uses_in_two_later_bins) {
  TwoQFixture f(0.1);
  f.create(1);
  auto c = f.stats();
  EXPECT_EQ(1u, c.onodes);
  EXPECT_EQ(0u, c.pinned);
  EXPECT_EQ(1u, c.probation) << "a new onode goes on probation";

  f.use(1);
  EXPECT_EQ(1u, f.stats().probation) << "a use in the same bin does not count";

  f.oc->shift_bins();
  f.use(1);
  EXPECT_EQ(1u, f.stats().probation) << "one later use is not enough";
  f.use(1);
  EXPECT_EQ(1u, f.stats().probation) << "nor a second use in that same bin";

  f.oc->shift_bins();
  f.use(1);
  c = f.stats();
  EXPECT_EQ(1u, c.onodes);
  EXPECT_EQ(0u, c.probation) << "a use in a second later bin promotes";
}

// A shard starts with probation off, like the block cache's: only BlueStore,
// which rotates the age bins the rule needs, turns it on.
TEST(OnodeCache2Q, shard_starts_with_probation_off) {
  BlueStore store(g_ceph_context, "", 4096);
  std::unique_ptr<BlueStore::OnodeCacheShard> oc{
      BlueStore::OnodeCacheShard::create(g_ceph_context, "2q", NULL)};
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};
  oc->set_max(1ull << 40);
  auto coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(),
                                                    coll_t());
  ghobject_t oid = TwoQFixture::oid(1);
  {
    BlueStore::OnodeRef o = new BlueStore::Onode(coll.get(), oid, "");
    o->exists = true;
    coll->onode_space.add_onode(oid, o);
  }
  uint64_t onodes = 0, pinned = 0, probation = 0, ghosts = 0;
  oc->add_stats(&onodes, &pinned);
  oc->add_probation_stats(&probation, &ghosts);
  EXPECT_EQ(1u, onodes);
  EXPECT_EQ(0u, probation);
  coll->onode_space.clear();
}

TEST(OnodeCache2Q, probation_ratio_zero_admits_at_once) {
  TwoQFixture f(0);
  f.create(1);
  auto c = f.stats();
  EXPECT_EQ(1u, c.onodes);
  EXPECT_EQ(0u, c.probation);
}

// A hot set that is touched every bin while a scan brings in new onodes:
// probation must be bounded by the scan's arrivals of the last four bins,
// not by the hot set's touches as well, or the shard lets probation grow by
// a hot set's worth of scan residue and, once over budget, evicts the hot
// set to keep it.
TEST(OnodeCache2Q, scan_beside_hot_set_evicts_the_scan_not_the_hot_set) {
  const unsigned HOT = 1000;        // per shard, promoted and touched every bin
  const unsigned PER_BIN = 400;     // scan arrivals per bin
  const unsigned BINS = 6;          // more than the four probation keeps
  TwoQFixture f(1e-6);        // ratio term below the floor: the bound
                                    // is the floor or the recent arrivals

  // promote the hot set: first use, then uses in two later bins
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  auto c = f.stats();
  ASSERT_EQ(HOT, c.onodes);
  ASSERT_EQ(0u, c.probation);

  // the scan, with the hot set touched in every bin
  unsigned next = HOT;
  for (unsigned b = 0; b < BINS; b++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < PER_BIN; i++) f.create(next++);
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  c = f.stats();
  ASSERT_EQ(HOT + BINS * PER_BIN, c.onodes);
  ASSERT_EQ(BINS * PER_BIN, c.probation) << "nothing trimmed under a huge max";

  // a budget far above the shard, with a ratio term of 1: probation is held
  // to the arrivals of the last four bins. The age bins of those four count
  // the hot set too, so a bound taken from them would keep every arrival.
  f.oc->set_max(1 << 20);
  f.trim_all();
  c = f.stats();
  EXPECT_EQ(4 * PER_BIN, c.probation);
  EXPECT_EQ(HOT, c.onodes - c.probation) << "the hot set is intact";

  // the tuner's budget covers the hot set and the last four bins of arrivals
  const uint64_t budget = HOT + 4 * PER_BIN;
  f.oc->set_max(budget);
  f.oc->trim();

  c = f.stats();
  EXPECT_EQ(budget, c.onodes);
  EXPECT_EQ(4 * PER_BIN, c.probation)
      << "probation keeps the last four bins of arrivals and no more";
  EXPECT_EQ(HOT, c.onodes - c.probation) << "the hot set is intact";
  EXPECT_TRUE(f.cached(0));
  EXPECT_TRUE(f.cached(HOT - 1));
  EXPECT_FALSE(f.cached(HOT)) << "the oldest scan onode is gone";
  EXPECT_TRUE(f.cached(next - 1)) << "the newest scan onode is kept";
}

// The same with a budget short of the hot set plus four bins of arrivals:
// the promoted set always fits, probation gets what the budget leaves.
TEST(OnodeCache2Q, short_budget_squeezes_probation_not_the_hot_set) {
  const unsigned HOT = 1000, PER_BIN = 400, BINS = 6;
  TwoQFixture f(1e-6);
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  unsigned next = HOT;
  for (unsigned b = 0; b < BINS; b++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < PER_BIN; i++) f.create(next++);
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  const uint64_t budget = HOT + 2 * PER_BIN;  // two bins short of the guarantee
  f.oc->set_max(budget);
  f.oc->trim();
  auto c = f.stats();
  EXPECT_EQ(budget, c.onodes);
  EXPECT_EQ(2 * PER_BIN, c.probation) << "probation takes the whole shortfall";
  EXPECT_EQ(HOT, c.onodes - c.probation) << "the hot set is intact";
  EXPECT_TRUE(f.cached(0));
  EXPECT_TRUE(f.cached(next - 1));
}

// The OSD trims a few onodes on every arrival, while the arriving onode is
// still pinned. With the budget exactly the hot set, arrivals must come and
// go through probation without taking anything from the promoted LRU.
TEST(OnodeCache2Q, arrivals_at_budget_do_not_drain_the_hot_set) {
  const unsigned HOT = 1000;
  TwoQFixture f(0.1);  // newcomers' reserve: half the share, 50 here
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  f.oc->set_max(HOT);
  unsigned next = HOT;
  for (unsigned b = 0; b < 4; b++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < 200; i++) f.create(next++);
  }
  f.oc->trim();
  auto c = f.stats();
  // over budget, newcomers keep half of probation's share and no more; the
  // rest of the promoted LRU is intact
  EXPECT_EQ(HOT / 20, c.probation);
  EXPECT_EQ(HOT - HOT / 20, c.onodes - c.probation) << "the LRU lost more";
  EXPECT_TRUE(f.cached(HOT - 1));
}

// A working set that shifts after the hot set filled the budget: the new
// objects must be able to prove themselves and replace the old ones, as a
// plain LRU would, rather than being evicted before their second use.
TEST(OnodeCache2Q, shifted_working_set_gets_promoted_at_budget) {
  const unsigned HOT = 1000, NEW = 40;  // NEW within half the share (50)
  TwoQFixture f(0.1);
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  f.oc->set_max(HOT);
  f.oc->shift_bins();
  for (unsigned i = HOT; i < HOT + NEW; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = HOT; i < HOT + NEW; i++) f.use(i);
  }
  f.oc->trim();  // the last arrival was pinned through its own add's trim
  auto c = f.stats();
  EXPECT_EQ(0u, c.probation) << "the new set is promoted";
  EXPECT_EQ(HOT, c.onodes) << "at budget";
  EXPECT_TRUE(f.cached(HOT));
  EXPECT_TRUE(f.cached(HOT + NEW - 1));
  EXPECT_FALSE(f.cached(0)) << "the least recently used old onodes made room";
}

// Arrivals older than the four-bin window are kept up to the floor, here
// with a ratio term of 1 and a budget the shard does not reach.
TEST(OnodeCache2Q, probation_floor_is_an_option) {
  TwoQFixture f(1e-6);
  f.set_floor(200);
  const unsigned HOT = 100;
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  for (unsigned i = HOT; i < HOT + 1500; i++) f.create(i);
  for (int b = 0; b < 4; b++) f.oc->shift_bins();
  f.oc->set_max(1 << 20);
  f.trim_all();
  auto c = f.stats();
  EXPECT_EQ(200u, c.probation);
  EXPECT_EQ(HOT, c.onodes - c.probation);
}

TEST(OnodeCache2Q, probation_floor_keeps_the_newest_arrivals) {
  TwoQFixture f(1e-6);  // the default floor, 1024
  const unsigned HOT = 100;
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  ASSERT_EQ(0u, f.stats().probation);
  for (unsigned i = HOT; i < HOT + 1500; i++) f.create(i);
  // let the arrivals fall out of the four-bin window, so only the floor holds
  for (int b = 0; b < 4; b++) f.oc->shift_bins();
  f.oc->set_max(1 << 20);
  f.trim_all();
  auto c = f.stats();
  EXPECT_EQ(1024u, c.probation);
  EXPECT_EQ(HOT, c.onodes - c.probation) << "the hot set is intact";
  EXPECT_TRUE(f.cached(0));
  EXPECT_FALSE(f.cached(HOT)) << "the oldest arrival is gone";
  EXPECT_TRUE(f.cached(HOT + 1499)) << "the newest is kept";
}

// A lru that fills the budget leaves probation half its share, whatever
// the floor: a backfill scan larger than that misses on its pushes, and
// its two uses do not promote.
TEST(OnodeCache2Q, scan_and_push_at_budget_are_not_promoted) {
  const unsigned HOT = 5000, SCAN = 512;
  TwoQFixture f(0.1);
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  f.oc->set_max(HOT);
  f.oc->shift_bins();
  for (unsigned i = HOT; i < HOT + SCAN; i++) f.create(i);
  f.trim_all();
  auto c = f.stats();
  ASSERT_EQ(HOT / 20, c.probation) << "half of probation's share";
  const uint64_t promoted = c.onodes - c.probation;
  f.oc->shift_bins();
  unsigned hits = 0;
  for (unsigned i = HOT; i < HOT + SCAN; i++) hits += f.access(i);
  f.trim_all();
  c = f.stats();
  EXPECT_EQ(0u, hits) << "evicted before the push";
  EXPECT_EQ(promoted, c.onodes - c.probation) << "the pushes promoted nothing";
  EXPECT_EQ(HOT / 20, c.probation);
}

// A trim pops a pinned onode off its list but cannot evict it. When its use
// ends it re-enters probation as a new arrival: the use that was in progress
// is not a later use, whatever bins rotated meanwhile.
TEST(OnodeCache2Q, pinned_onode_popped_by_trim_starts_over) {
  TwoQFixture f(0.1);
  f.create(1);
  ASSERT_EQ(1u, f.stats().probation);
  {
    BlueStore::OnodeRef held = f.coll->onode_space.lookup(f.oid(1));  // pinned
    ASSERT_TRUE(held);
    f.oc->flush();  // pops it; it stays cached, pinned
    auto c = f.stats();
    EXPECT_EQ(1u, c.onodes);
    EXPECT_EQ(1u, c.pinned);
    f.oc->shift_bins();
  }  // the use ends: back on probation, as an arrival
  EXPECT_EQ(1u, f.stats().probation);
  f.oc->shift_bins();
  f.use(1);  // first later use
  EXPECT_EQ(1u, f.stats().probation) << "one later use must not promote";
  f.oc->shift_bins();
  f.use(1);  // second later use
  EXPECT_EQ(0u, f.stats().probation) << "promoted after two later uses";
}

// A later use earned before the pop is kept: the onode returns to probation
// where it was, and one more later use promotes it.
TEST(OnodeCache2Q, pinned_onode_popped_by_trim_keeps_its_later_use) {
  TwoQFixture f(0.1);
  f.create(1);
  f.oc->shift_bins();
  f.use(1);  // a later use, earned
  ASSERT_EQ(1u, f.stats().probation);
  {
    BlueStore::OnodeRef held = f.coll->onode_space.lookup(f.oid(1));
    ASSERT_TRUE(held);
    f.oc->flush();  // popped while pinned
    f.oc->shift_bins();
  }  // back on probation
  EXPECT_EQ(1u, f.stats().probation);
  f.oc->shift_bins();
  f.use(1);  // the second later use
  EXPECT_EQ(0u, f.stats().probation) << "promoted: the earlier later use counts";
}

// Turning probation off at run time keeps the onodes on it: under budget
// nothing is trimmed, and each is promoted on its next use.
TEST(OnodeCache2Q, ratio_set_to_zero_keeps_probation_onodes) {
  TwoQFixture f(0.1);
  for (unsigned i = 0; i < 1500; i++) f.create(i);
  ASSERT_EQ(1500u, f.stats().probation);
  f.set_ratio(0);
  f.oc->trim();
  auto c = f.stats();
  EXPECT_EQ(1500u, c.onodes) << "nothing evicted under budget";
  f.use(7);  // admitted at once now
  c = f.stats();
  EXPECT_EQ(1500u, c.onodes);
  EXPECT_EQ(1499u, c.probation);
}

TEST(OnodeCache2Q, working_set_larger_than_probation_gets_promoted) {
  const unsigned HOT = 1000, NEW = 200, PER_BIN = 100;
  TwoQFixture f(0.1);  // probation keeps 50 beside a full lru
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  f.oc->set_max(HOT);
  unsigned next = 0, hits = 0;
  for (unsigned b = 0; b < 8; b++) {
    f.oc->shift_bins();
    if (b == 6) hits = 0;  // three passes over the new set are done
    for (unsigned i = 0; i < PER_BIN; i++) hits += f.access(HOT + next++ % NEW);
  }
  f.trim_all();
  auto c = f.stats();
  EXPECT_EQ(2 * PER_BIN, hits) << "every use of the fourth pass is a hit";
  EXPECT_EQ(0u, c.probation) << "the new set is promoted";
  EXPECT_EQ(HOT, c.onodes) << "at budget";
  EXPECT_FALSE(f.cached(0)) << "the least recently used old onodes made room";
  EXPECT_TRUE(f.cached(HOT - 1));
}

TEST(OnodeCache2Q, re_misses_within_one_bin_do_not_promote) {
  const unsigned HOT = 1000, NEW = 200;
  TwoQFixture f(0.1);
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  f.oc->set_max(HOT);
  f.oc->shift_bins();
  for (int pass = 0; pass < 5; pass++) {
    for (unsigned i = HOT; i < HOT + NEW; i++) f.access(i);
  }
  f.trim_all();
  auto c = f.stats();
  EXPECT_EQ(HOT / 20, c.probation);
  EXPECT_EQ(HOT - HOT / 20, c.onodes - c.probation);
  EXPECT_TRUE(f.cached(HOT / 20)) << "nothing promoted: the old set is intact";
}

TEST(OnodeCache2Q, re_miss_in_the_bin_of_the_eviction_is_a_later_use) {
  const unsigned HOT = 1000, N = 50;  // N: what probation keeps here
  TwoQFixture f(0.1);
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  f.oc->set_max(HOT);
  f.oc->shift_bins();
  for (unsigned i = HOT; i < HOT + N; i++) f.create(i);
  f.oc->shift_bins();
  for (unsigned i = HOT + N; i < HOT + 2 * N; i++) f.create(i);  // evicts the first N
  unsigned hits = 0;
  for (unsigned i = HOT; i < HOT + N; i++) hits += f.access(i);
  ASSERT_EQ(0u, hits);
  auto c = f.stats();
  const uint64_t promoted = c.onodes - c.probation;
  f.oc->shift_bins();
  for (unsigned i = HOT; i < HOT + N; i++) hits += f.access(i);
  EXPECT_EQ(N, hits);
  c = f.stats();
  EXPECT_EQ(promoted + N, c.onodes - c.probation)
      << "promoted at the second later use";
}

TEST(OnodeCache2Q, re_miss_after_the_age_bins_is_a_first_use) {
  const unsigned HOT = 1000, N = 50;
  TwoQFixture f(0.1);
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  f.oc->set_max(HOT);
  f.oc->shift_bins();
  for (unsigned i = HOT; i < HOT + N; i++) f.create(i);
  f.oc->shift_bins();
  // evict the first N: one more arrival than that, since an arrival is
  // trimmed for at the next one
  for (unsigned i = HOT + N; i <= HOT + 2 * N; i++) f.create(i);
  for (int b = 0; b < 64; b++) f.oc->shift_bins();
  unsigned hits = 0;
  for (unsigned i = HOT; i < HOT + N; i++) hits += f.access(i);
  ASSERT_EQ(0u, hits);
  auto c = f.stats();
  const uint64_t promoted = c.onodes - c.probation;
  f.oc->shift_bins();
  for (unsigned i = HOT; i < HOT + N; i++) hits += f.access(i);
  EXPECT_EQ(N, hits);
  c = f.stats();
  EXPECT_EQ(promoted, c.onodes - c.probation) << "one later use: not promoted";
}

TEST(OnodeCache2Q, re_missed_lru_onode_skips_probation) {
  const unsigned HOT = 1000, BUDGET = 500;
  TwoQFixture f(0.1);
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  f.oc->set_max(BUDGET);
  f.oc->trim();
  ASSERT_EQ(BUDGET, f.stats().onodes);
  ASSERT_FALSE(f.cached(0)) << "the least recently used half is gone";

  f.create(0);  // a miss on an onode the LRU evicted
  auto c = f.stats();
  EXPECT_EQ(0u, c.probation) << "back to the LRU, not on probation";
  EXPECT_EQ(BUDGET + 1, c.onodes);
  f.oc->trim();
  EXPECT_TRUE(f.cached(0)) << "the LRU's tail made room, not the newcomer";
  EXPECT_FALSE(f.cached(BUDGET)) << "the LRU's tail made room";

  f.create(HOT + 1);  // a miss on an onode never seen
  c = f.stats();
  EXPECT_EQ(1u, c.probation) << "on probation as before";
}

TEST(OnodeCache2Q, ghost_list_is_bounded_by_the_budget) {
  const unsigned HOT = 1000, BUDGET = 100;
  TwoQFixture f(0.1);
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  f.oc->set_max(BUDGET);
  f.oc->trim();  // evicts onodes 0..899, oldest first; remembers 800..899
  ASSERT_EQ(BUDGET, f.stats().onodes);
  EXPECT_EQ(BUDGET, f.stats().ghosts);

  f.create(HOT - 2 * BUDGET - 1);  // the newest of the forgotten evictions
  EXPECT_EQ(1u, f.stats().probation) << "forgotten: on probation";
  // the next arrival is over budget by that one: its own add evicts the
  // LRU's tail (onode 900) first, and that eviction forgets ghost 800
  f.create(HOT - 2 * BUDGET + 1);  // the oldest remembered one then
  auto c = f.stats();
  EXPECT_EQ(1u, c.probation) << "remembered: back to the LRU";
  EXPECT_EQ(BUDGET + 1, c.onodes);
  EXPECT_TRUE(f.cached(HOT - 2 * BUDGET - 1)) << "the one on probation";
  EXPECT_TRUE(f.cached(HOT - 2 * BUDGET + 1));
  EXPECT_FALSE(f.cached(HOT - BUDGET)) << "the LRU's tail made room";
}

TEST(OnodeCache2Q, flush_remembers_no_evictions) {
  const unsigned HOT = 100;
  TwoQFixture f(0.1);
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < HOT; i++) f.use(i);
  }
  f.oc->set_max(HOT / 2);
  f.oc->trim();
  ASSERT_EQ(HOT / 2, f.stats().ghosts) << "the budget's evictions";
  f.oc->flush();
  auto c = f.stats();
  ASSERT_EQ(0u, c.onodes);
  EXPECT_EQ(0u, c.ghosts);
  f.oc->set_max(HOT);
  for (unsigned i = 0; i < HOT; i++) f.create(i);
  c = f.stats();
  EXPECT_EQ(HOT, c.onodes);
  EXPECT_EQ(HOT, c.probation) << "on probation, not straight back to the LRU";
}

TEST(OnodeCache2Q, admission_off_remembers_no_evictions) {
  TwoQFixture f(0);
  for (unsigned i = 0; i < 10; i++) f.create(i);  // admitted at once
  f.oc->set_max(5);
  f.oc->trim();  // evicts 0..4 from the LRU
  EXPECT_EQ(0u, f.stats().ghosts);
  f.set_ratio(0.1);
  f.create(0);
  EXPECT_EQ(1u, f.stats().probation) << "evicted with admission off: unknown";
}

TEST(OnodeCache2Q, admission_turned_off_forgets_the_evictions) {
  TwoQFixture f(0.1);
  for (unsigned i = 0; i < 10; i++) f.create(i);
  for (int r = 0; r < 2; r++) {
    f.oc->shift_bins();
    for (unsigned i = 0; i < 10; i++) f.use(i);
  }
  f.oc->set_max(5);
  f.oc->trim();  // evicts 0..4: remembered
  EXPECT_EQ(5u, f.stats().ghosts);
  f.set_ratio(0);
  f.oc->trim();  // forgets them
  EXPECT_EQ(0u, f.stats().ghosts);
  f.set_ratio(0.1);
  f.create(0);
  EXPECT_EQ(1u, f.stats().probation) << "forgotten: on probation";
}

int main(int argc, char **argv) {
  auto args = argv_to_vec(argc, argv);
  auto cct =
      global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
                  CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
