// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <random>

#include <boost/iterator/counting_iterator.hpp>

#include "test/crimson/gtest_seastar.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "crimson/os/seastore/random_block_manager/extent_allocator.h"
#include "crimson/os/seastore/random_block_manager/avlallocator.h"
#include "include/interval_set.h"


using namespace crimson;
using namespace crimson::os;
using namespace crimson::os::seastore;

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_test);
  }
}

struct allocator_test_t :
  public seastar_test_suite_t,
  ::testing::WithParamInterface<const char*> {
  std::random_device rd;
  std::mt19937 gen;
  ExtentAllocatorRef allocator;

  allocator_test_t()
    : gen(rd()) {}

  seastar::future<> set_up_fut() final {
    std::string a_type = GetParam();
    if (a_type == "avl") {
      allocator.reset(new AvlAllocator(false));
      return seastar::now();
    } 
    ceph_abort("no support");
  }
  seastar::future<> tear_down_fut() final {
    if (allocator) {
      allocator->close();
    }
    return seastar::now();
  }
  void init_alloc(uint64_t block_size, uint64_t total_size, uint64_t base_addr = 0) {
    assert(allocator);
    allocator->init(base_addr, total_size, block_size);
  }
  void close() {
    assert(allocator);
    allocator->close();
  }
  auto allocate(size_t size) {
    return allocator->alloc_extent(size);
  }
  auto allocates(size_t size) {
    return allocator->alloc_extents(size, 0);
  }
  void free(uint64_t start, uint64_t length) {
    allocator->free_extent(start, length);
  }
  rbm_abs_addr get_random_addr(size_t block_size, size_t capacity) {
    return block_size *
      std::uniform_int_distribution<>(0, (capacity / block_size) - 1)(gen);
  }
};

TEST_P(allocator_test_t, test_alloc_init)
{
  init_alloc(4096, 4096 * 64);
  ASSERT_EQ((4096 * 64), allocator->get_available_size());
  close();
  init_alloc(8192, 8192 * 32);
  allocate(8192);
  ASSERT_EQ(8192 * 32 - 8192, allocator->get_available_size());
  close();
  init_alloc(4096, 4096 * 128);
  allocate(8192);
  ASSERT_EQ(4096 * 128 - 8192, allocator->get_available_size());
}

TEST_P(allocator_test_t, test_init_alloc_free)
{
  uint64_t block_size = 4096;
  uint64_t capacity = 4 * 1024 * block_size;

  {
    init_alloc(block_size, capacity);

    auto free_length = allocator->get_available_size();
    allocate(allocator->get_max_alloc_size());
    ASSERT_EQ(free_length - allocator->get_max_alloc_size(),
      allocator->get_available_size());

    free(0, allocator->get_max_alloc_size());
    ASSERT_EQ(free_length, allocator->get_available_size());
  }
}

TEST_P(allocator_test_t, test_scattered_alloc)
{
  uint64_t block_size = 8192;
  uint64_t capacity = 1024 * block_size;

  {
    init_alloc(block_size, capacity);
    allocator->mark_extent_used(0, block_size * 256);
    allocator->mark_extent_used(block_size * 512, block_size * 256);

    auto result = allocates(block_size * 512);
    ASSERT_EQ(true, result.has_value());

    free(0, block_size * 256);

    result = allocates(block_size * 512);
    ASSERT_EQ(false, result.has_value());
  }
}

TEST_P(allocator_test_t, test_base_addr)
{
  uint64_t block_size = 8192;
  uint64_t capacity = 1024 * block_size;

  auto run_case = [&](uint64_t base_addr) {
    init_alloc(block_size, capacity, base_addr);

    allocator->mark_extent_used(base_addr, block_size * 256);
    allocator->mark_extent_used(base_addr + (block_size * 512), block_size * 256);

    auto result = allocate(block_size * 512);
    ASSERT_EQ(false, result.has_value());

    result = allocates(block_size * 512);
    ASSERT_EQ(true, result.has_value());

    free(base_addr, block_size * 512);

    result = allocate(block_size * 512);
    ASSERT_EQ(true, result.has_value());

    close();
  };

  run_case(0 /* base_addr */);
  run_case(capacity /* base_addr */);
}

TEST_P(allocator_test_t, test_random_alloc_verify)
{
  uint64_t block_size = 4096;
  uint64_t capacity = 64 * 1024 * block_size;
  uint64_t avail = capacity;
  interval_set<rbm_abs_addr> alloc_map;
  init_alloc(block_size, capacity);

  {
    for (int i = 0; i < 256; i++) {
      auto addr = get_random_addr(block_size, capacity);
      auto size = get_random_addr(block_size, capacity) % (4 << 20);
      if (addr + size > capacity || size == 0 ||
	  alloc_map.intersects(addr, size) ) continue;
      allocator->mark_extent_used(addr, size);
      alloc_map.insert(addr, size);
      avail -= size;
    }
    ASSERT_EQ(avail, allocator->get_available_size());

    for (auto p : alloc_map) {
      free(p.first, p.second);
      avail += p.second;
      ASSERT_EQ(avail, allocator->get_available_size());
    }
    alloc_map.clear();
    ASSERT_EQ(capacity, allocator->get_available_size());

    for (int i = 0; i < 100; i++) {
      auto addr = get_random_addr(block_size, capacity);
      auto size = get_random_addr(block_size, capacity) % (4 << 20);
      if (addr + size > capacity || size == 0 ||
	  alloc_map.intersects(addr, size) ) continue;
      allocator->mark_extent_used(addr, size);
      alloc_map.insert(addr, size);
      avail -= size;
    }

    for (int i = 0; i < 50; i++) {
      free((*alloc_map.begin()).first, (*alloc_map.begin()).second);
      avail += (*alloc_map.begin()).second;
      alloc_map.erase((*alloc_map.begin()).first, (*alloc_map.begin()).second);
      ASSERT_EQ(avail, allocator->get_available_size());

      auto addr = get_random_addr(block_size, capacity);
      auto size = get_random_addr(block_size, capacity) % (4 << 20);
      if (addr + size > capacity || size == 0 ||
	  alloc_map.intersects(addr, size) ) continue;
      allocator->mark_extent_used(addr, size);
      alloc_map.insert(addr, size);
      avail -= size;
    }
    ASSERT_EQ(avail, allocator->get_available_size());
  }
}

TEST_P(allocator_test_t, test_window_placement)
{
  constexpr extent_len_t b = 4096;
  constexpr extent_len_t w = 8 * b;
  constexpr rbm_abs_addr base = 7 * b;
  init_alloc(b, 3 * w, base);

  auto first = allocator->alloc_extents(b, 0, {w, 3 * b});
  ASSERT_TRUE(first);
  ASSERT_EQ(first->num_intervals(), 1u);
  EXPECT_EQ(first->begin().get_start(), base + 3 * b);
  EXPECT_EQ(first->size(), b);
  EXPECT_EQ(allocator->get_available_size(), 3 * w - b);

  // Only the actual write consumes space. Both gaps remain free.
  EXPECT_TRUE(allocator->get_extent_state(base, 3 * b) ==
              rbm_extent_state_t::FREE);
  EXPECT_TRUE(allocator->get_extent_state(base + 4 * b, 4 * b) ==
              rbm_extent_state_t::FREE);

  auto second = allocator->alloc_extents(b, 0, {w, 0});
  ASSERT_TRUE(second);
  EXPECT_EQ(second->begin().get_start(), base + w);
  EXPECT_EQ(allocator->get_available_size(), 3 * w - 2 * b);
}

TEST_P(allocator_test_t, test_window_exact_hint)
{
  constexpr extent_len_t b = 4096;
  constexpr extent_len_t w = 8 * b;
  init_alloc(b, 3 * w);

  auto first = allocator->alloc_extents(b, 0, {w, 3 * b});
  ASSERT_TRUE(first);
  ASSERT_EQ(first->begin().get_start(), 3 * b);

  // An exact hit fills the gap without moving the cursor back.
  auto hit = allocator->alloc_extents(b, b);
  ASSERT_TRUE(hit);
  EXPECT_EQ(hit->begin().get_start(), b);

  // The same address is busy now. Resume at the end of the first window.
  auto busy = allocator->alloc_extents(b, b, {w, b});
  ASSERT_TRUE(busy);
  EXPECT_EQ(busy->begin().get_start(), w);

  // A request without a physical hint can use a new window again.
  auto next = allocator->alloc_extents(b, 0, {w, 2 * b});
  ASSERT_TRUE(next);
  EXPECT_EQ(next->begin().get_start(), w + 3 * b);
  EXPECT_EQ(allocator->get_available_size(), 3 * w - 4 * b);
}

TEST_P(allocator_test_t, test_window_wrap_and_fallback)
{
  constexpr extent_len_t b = 4096;
  constexpr extent_len_t w = 8 * b;
  constexpr rbm_abs_addr base = 5 * b;
  init_alloc(b, w, base);

  auto last = allocator->alloc_extents(b, 0, {w, w - b});
  ASSERT_TRUE(last);
  EXPECT_EQ(last->begin().get_start(), base + w - b);

  // The cursor reached the device end. Only a normal write fits now.
  auto wrapped = allocator->alloc_extents(b, 0, {w, 2 * b});
  ASSERT_TRUE(wrapped);
  EXPECT_EQ(wrapped->begin().get_start(), base);
  EXPECT_EQ(allocator->get_available_size(), w - 2 * b);
}

TEST_P(allocator_test_t, test_window_invalid)
{
  constexpr extent_len_t b = 4096;
  constexpr extent_len_t w = 8 * b;
  init_alloc(b, 4 * w);

  constexpr alloc_window_t windows[] = {
    {0, 0},
    {w + 1, b},
    {w, b + 1},
    {w, w},
    {w, w - b}
  };

  rbm_abs_addr expected = 0;
  for (const auto& window : windows) {
    SCOPED_TRACE(expected);
    // The last request crosses the window boundary by one block.
    auto result = allocator->alloc_extents(2 * b, 0, window);
    ASSERT_TRUE(result);
    EXPECT_EQ(result->begin().get_start(), expected);
    EXPECT_EQ(result->size(), 2 * b);
    expected += 2 * b;
  }
  auto next = allocate(b);
  ASSERT_TRUE(next);
  EXPECT_EQ(next->begin().get_start(), expected);
  EXPECT_EQ(allocator->get_available_size(), 4 * w - expected - b);
}

TEST_P(allocator_test_t, test_next_fit_shared_cursor)
{
  constexpr extent_len_t b = 4096;
  init_alloc(b, 8 * b);

  auto first = allocate(2 * b);
  ASSERT_TRUE(first);
  ASSERT_EQ(first->begin().get_start(), 0u);
  free(0, b);

  // The exact fit at block 0 lies behind the cursor.
  auto second = allocates(b);
  ASSERT_TRUE(second);
  ASSERT_EQ(second->begin().get_start(), 2 * b);
  free(2 * b, b);

  // The cursor now lies inside a merged free extent.
  auto third = allocate(b);
  ASSERT_TRUE(third);
  EXPECT_EQ(third->begin().get_start(), 3 * b);
  EXPECT_EQ(allocator->get_available_size(), 6 * b);
}

TEST_P(allocator_test_t, test_next_fit_wrap_before_best_fit)
{
  constexpr extent_len_t b = 4096;
  init_alloc(b, 12 * b);
  auto first = allocate(11 * b);
  ASSERT_TRUE(first);
  ASSERT_EQ(first->begin().get_start(), 0u);
  free(0, 4 * b);
  free(5 * b, 2 * b);

  // Free ranges in blocks are [0,4), [5,7), [11,12). With the cursor
  // at 11, wrap-around picks 0. Going straight to best-fit picks 5.
  auto wrapped = allocates(2 * b);
  ASSERT_TRUE(wrapped);
  ASSERT_EQ(wrapped->num_intervals(), 1u);
  EXPECT_EQ(wrapped->begin().get_start(), 0u);
  EXPECT_EQ(wrapped->size(), 2 * b);
}

TEST_P(allocator_test_t, test_next_fit_best_fit_fallback)
{
  constexpr extent_len_t b = 4096;
  // A four-block range precedes an exact three-block fit. Verify both
  // sides of the eight-probe limit for both find_block overloads.
  for (bool single : {true, false}) {
    SCOPED_TRACE(single);
    for (unsigned gaps : {7u, 8u}) {
      SCOPED_TRACE(gaps);
      const rbm_abs_addr larger = 2 * gaps * b;
      const rbm_abs_addr exact = larger + 5 * b;
      init_alloc(b, exact + 3 * b);
      for (unsigned i = 0; i < gaps; ++i) {
        allocator->mark_extent_used((2 * i + 1) * b, b);
      }
      allocator->mark_extent_used(larger + 4 * b, b);

      auto result = single ? allocate(3 * b) : allocates(3 * b);
      ASSERT_TRUE(result);
      ASSERT_EQ(result->num_intervals(), 1u);
      EXPECT_EQ(result->begin().get_start(), gaps == 7 ? larger : exact);
      EXPECT_EQ(result->size(), 3 * b);
      close();
    }
  }
}

TEST_P(allocator_test_t, test_next_fit_split_at_hint)
{
  constexpr extent_len_t b = 4096;
  init_alloc(b, 7 * b);
  allocator->mark_extent_used(0, b);
  allocator->mark_extent_used(2 * b, 2 * b);
  allocator->mark_extent_used(6 * b, b);

  // Only [1, 2) and [4, 6) are free. The request cannot fit at block 1.
  // Allocate [4, 6) first, then wrap around to [1, 2).
  auto split = allocator->alloc_extents(3 * b, b);
  ASSERT_TRUE(split);
  ASSERT_EQ(split->num_intervals(), 2u);
  EXPECT_TRUE(split->contains(b, b));
  EXPECT_TRUE(split->contains(4 * b, 2 * b));
  ASSERT_EQ(allocator->get_available_size(), 0u);

  // The last fragment starts at the original hint by coincidence.
  // A stale cursor would select block 6 instead of block 2.
  free(2 * b, b);
  free(6 * b, b);
  auto next = allocates(b);
  ASSERT_TRUE(next);
  ASSERT_EQ(next->num_intervals(), 1u);
  EXPECT_EQ(next->begin().get_start(), 2 * b);
}

TEST(object_data_test, test_hint_round_trip)
{
  object_data_le_t stored{};
  auto data = stored.get();
  EXPECT_EQ(data.get_expected_len_blocks(), 0u);
  data.set_expected_len_blocks(1024);
  EXPECT_TRUE(data.must_update());
  EXPECT_EQ(stored.get().get_expected_len_blocks(), 0u);

  stored.update(data);
  auto reloaded = stored.get();
  EXPECT_TRUE(reloaded.is_null());
  EXPECT_EQ(reloaded.get_expected_len_blocks(), 1024u);
  EXPECT_EQ(reloaded.get_reserved_data_len(), 0u);

  reloaded.update_len(laddr_t::UNIT_SIZE);
  stored.update(reloaded);
  EXPECT_EQ(stored.get().get_reserved_data_len(), laddr_t::UNIT_SIZE);
  EXPECT_EQ(stored.get().get_expected_len_blocks(), 1024u);

  auto head = stored.get();
  head.clear();
  stored.update(head);
  EXPECT_TRUE(stored.get().is_null());
  EXPECT_EQ(stored.get().get_reserved_data_len(), 0u);
  EXPECT_EQ(stored.get().get_expected_len_blocks(), 1024u);
}


INSTANTIATE_TEST_SUITE_P(
  allocator_test,
  allocator_test_t,
  ::testing::Values("avl"));
