// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstring>

#include "test/crimson/gtest_seastar.h"

#include "crimson/common/log.h"
#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/segment_manager/ephemeral.h"

#include "test/crimson/seastore/test_block.h"

using namespace crimson;
using namespace crimson::os;
using namespace crimson::os::seastore;

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_test);
  }
}

struct cache_test_t : public seastar_test_suite_t {
  segment_manager::EphemeralSegmentManagerRef segment_manager;
  ExtentPlacementManagerRef epm;
  CacheRef cache;
  paddr_t current;
  journal_seq_t seq = JOURNAL_SEQ_MIN;

  cache_test_t() = default;

  seastar::future<paddr_t> submit_transaction(
    TransactionRef t) {
    auto chksum_func = [](auto &extent) {
      if (!extent->is_valid()) {
	return;
      }
      if (!extent->is_logical() ||
	  !extent->get_last_committed_crc()) {
	auto crc = extent->calc_crc32c();
	extent->set_last_committed_crc(crc);
	extent->update_in_extent_chksum_field(crc);
      }
      assert(extent->calc_crc32c() == extent->get_last_committed_crc());
    };

    t->for_each_finalized_fresh_block(chksum_func);
    t->for_each_existing_block(chksum_func);
    auto pre_allocated_extents = t->get_valid_pre_alloc_list();
    std::for_each(
      pre_allocated_extents.begin(),
      pre_allocated_extents.end(),
      chksum_func);

    auto record = cache->prepare_record(*t, JOURNAL_SEQ_NULL, JOURNAL_SEQ_NULL);

    bufferlist bl;
    for (auto &&block : record.extents) {
      bl.append(block.bl);
    }

    ceph_assert((segment_off_t)bl.length() <
		segment_manager->get_segment_size());
    if (current.as_seg_paddr().get_segment_off() + (segment_off_t)bl.length() >
	segment_manager->get_segment_size())
      current = paddr_t::make_seg_paddr(
	segment_id_t(
	  current.as_seg_paddr().get_segment_id().device_id(),
	  current.as_seg_paddr().get_segment_id().device_segment_id() + 1),
	0);

    auto prev = current;
    current.as_seg_paddr().set_segment_off(
      current.as_seg_paddr().get_segment_off()
      + bl.length());
    return segment_manager->segment_write(
      prev,
      std::move(bl),
      true
    ).safe_then(
      [this, prev, t=std::move(t)]() mutable {
	cache->complete_commit(*t, prev, seq /* TODO */);
        return prev;
      },
      crimson::ct_error::assert_all("failed to submit")
     );
  }

  auto get_transaction() {
    return cache->create_transaction(
      Transaction::src_t::MUTATE,
      "test_cache",
      CACHE_HINT_TOUCH,
      false);
  }

  template <typename T, typename... Args>
  auto get_extent(Transaction &t, Args&&... args) {
    return with_trans_intr(
      t,
      [this](auto &&... args) {
	return cache->get_caching_extent<T>(args...);
      },
      std::forward<Args>(args)...);
  }

  seastar::future<> set_up_fut() final {
    segment_manager = segment_manager::create_test_ephemeral(
      0, device_type_t::EPHEMERAL_MAIN);
    return segment_manager->init(
    ).safe_then([this] {
      return segment_manager->mkfs(
        segment_manager::get_ephemeral_device_config(
          0, device_set_t{}, device_set_t{}, true));
    }).safe_then([this] {
      rewrite_gen_t hot_tier_generations = crimson::common::get_conf<uint64_t>(
	"seastore_cache_device_generations");
      rewrite_gen_t cold_tier_generations = crimson::common::get_conf<uint64_t>(
	"seastore_data_device_generations");
      epm.reset(new ExtentPlacementManager(
	hot_tier_generations, cold_tier_generations, 0));
      cache.reset(new Cache(*epm, 0));
      current = paddr_t::make_seg_paddr(segment_id_t(segment_manager->get_device_id(), 0), 0);
      epm->test_init_no_background(segment_manager.get());
      return seastar::do_with(
          get_transaction(),
          [this](auto &ref_t) {
        cache->init();
        return with_trans_intr(*ref_t, [&](auto &t) {
          return cache->mkfs(t);
        }).safe_then([this, &ref_t] {
          return submit_transaction(std::move(ref_t)
          ).discard_result();
        });
      });
    }).handle_error(
      crimson::ct_error::assert_all("failed to submit")
    );
  }

  seastar::future<> tear_down_fut() final {
    return cache->close(
    ).safe_then([this] {
      segment_manager.reset();
      epm.reset();
      cache.reset();
    }).handle_error(
      Cache::close_ertr::assert_all("unexpected error")
    );
  }
};

TEST_F(cache_test_t, test_addr_fixup)
{
  run_async([this] {
    paddr_t addr;
    int csum = 0;
    {
      auto t = get_transaction();
      auto extent = cache->alloc_new_non_data_extent<TestBlockPhysical>(
	*t,
	TestBlockPhysical::SIZE,
	{placement_hint_t::HOT, 0});
      extent->set_contents('c');
      csum = extent->calc_crc32c();
      submit_transaction(std::move(t)).get();
      addr = extent->get_paddr();
    }
    {
      auto t = get_transaction();
      auto extent = get_extent<TestBlockPhysical>(
	*t,
	addr,
	TestBlockPhysical::SIZE).unsafe_get();
      ASSERT_EQ(extent->get_paddr(), addr);
      ASSERT_EQ(extent->calc_crc32c(), csum);
    }
  });
}

TEST_F(cache_test_t, test_dirty_extent)
{
  run_async([this] {
    paddr_t addr;
    int csum = 0;
    int csum2 = 0;
    {
      // write out initial test block
      auto t = get_transaction();
      auto extent = cache->alloc_new_non_data_extent<TestBlockPhysical>(
	*t,
	TestBlockPhysical::SIZE,
	{placement_hint_t::HOT, 0});
      extent->set_contents('c');
      csum = extent->calc_crc32c();
      auto reladdr = extent->get_paddr();
      ASSERT_TRUE(reladdr.is_relative());
      {
	// test that read with same transaction sees new block though
	// uncommitted
	auto extent = get_extent<TestBlockPhysical>(
	  *t,
	  reladdr,
	  TestBlockPhysical::SIZE).unsafe_get();
	ASSERT_TRUE(extent->is_initial_pending());
	ASSERT_TRUE(extent->get_paddr().is_relative());
	ASSERT_EQ(extent->get_version(), 0);
	ASSERT_EQ(csum, extent->calc_crc32c());
      }
      submit_transaction(std::move(t)).get();
      addr = extent->get_paddr();
    }
    {
      // test that consecutive reads on the same extent get the same ref
      auto t = get_transaction();
      auto extent = get_extent<TestBlockPhysical>(
	*t,
	addr,
	TestBlockPhysical::SIZE).unsafe_get();
      auto t2 = get_transaction();
      auto extent2 = get_extent<TestBlockPhysical>(
	*t2,
	addr,
	TestBlockPhysical::SIZE).unsafe_get();
      ASSERT_EQ(&*extent, &*extent2);
    }
    {
      // read back test block
      auto t = get_transaction();
      auto extent = get_extent<TestBlockPhysical>(
	*t,
	addr,
	TestBlockPhysical::SIZE).unsafe_get();
      // duplicate and reset contents
      extent = cache->duplicate_for_write(*t, extent)->cast<TestBlockPhysical>();
      extent->set_contents('c');
      csum2 = extent->calc_crc32c();
      ASSERT_EQ(extent->get_paddr(), addr);
      {
	// test that concurrent read with fresh transaction sees old
        // block
	auto t2 = get_transaction();
	auto extent = get_extent<TestBlockPhysical>(
	  *t2,
	  addr,
	  TestBlockPhysical::SIZE).unsafe_get();
	ASSERT_FALSE(extent->is_initial_pending());
	ASSERT_EQ(addr, extent->get_paddr());
	ASSERT_EQ(extent->get_version(), 0);
	ASSERT_EQ(csum, extent->calc_crc32c());
      }
      {
	// test that read with same transaction sees new block
	auto extent = get_extent<TestBlockPhysical>(
	  *t,
	  addr,
	  TestBlockPhysical::SIZE).unsafe_get();
	ASSERT_TRUE(extent->is_mutation_pending());
	ASSERT_EQ(addr, extent->get_paddr());
	ASSERT_EQ(extent->get_version(), 1);
	ASSERT_EQ(csum2, extent->calc_crc32c());
      }
      // submit transaction
      submit_transaction(std::move(t)).get();
      ASSERT_TRUE(extent->is_stable_dirty());
      ASSERT_EQ(addr, extent->get_paddr());
      ASSERT_EQ(extent->get_version(), 1);
      ASSERT_EQ(extent->calc_crc32c(), csum2);
    }
    {
      // test that fresh transaction now sees newly dirty block
      auto t = get_transaction();
      auto extent = get_extent<TestBlockPhysical>(
	*t,
	addr,
	TestBlockPhysical::SIZE).unsafe_get();
      ASSERT_TRUE(extent->is_stable_dirty());
      ASSERT_EQ(addr, extent->get_paddr());
      ASSERT_EQ(extent->get_version(), 1);
      ASSERT_EQ(csum2, extent->calc_crc32c());
    }
  });
}

TEST_F(cache_test_t, test_alloc_remapped_extent_shares_aligned_bptr)
{
  run_async([this] {
    constexpr extent_len_t parent_len = 16 << 10;
    constexpr extent_len_t off = 4 << 10;
    constexpr extent_len_t len = 4 << 10;

    auto parent = ceph::bufferptr(buffer::create_page_aligned(parent_len));
    parent.zero();
    std::memset(parent.c_str() + off, 'A', len);

    auto t = get_transaction();
    auto ext = cache->alloc_remapped_extent<TestBlock>(
      *t,
      laddr_t::from_byte_offset(off),
      paddr_t::make_seg_paddr(
	segment_id_t(segment_manager->get_device_id(), 0), off),
      off,
      len,
      parent);

    // Leftover pointer must be page-aligned for DMA.
    ASSERT_TRUE(ext->get_bptr().is_page_aligned());
    // Leftover length must be a multiple of the page size.
    ASSERT_TRUE(ext->get_bptr().is_n_page_sized());
    // Remap created a 4K EXIST_CLEAN extent
    ASSERT_EQ(len, ext->get_length());
    // Skip path: leftover is a slice of the parent raw, not a memcpy.
    ASSERT_EQ(parent.c_str() + off, ext->get_bptr().c_str());
  });
}

TEST_F(cache_test_t, test_alloc_remapped_extent_unaligned_aborts)
{
  // Default death tests clone() this process, which is unsafe once
  // Seastar's reactor is running (main() starts it before RUN_ALL_TESTS).
  // "threadsafe" makes ASSERT_DEATH re-exec the binary in a child instead.
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  // Spawn happens here: parent waits, child runs the statement and must abort.
  ASSERT_DEATH({
    run_async([this] {
      constexpr extent_len_t parent_len = 16 << 10;
      // Not a multiple of CEPH_PAGE_SIZE; alloc_remapped_extent must abort.
      constexpr extent_len_t off = 512;
      constexpr extent_len_t len = 4 << 10;

      auto parent = ceph::bufferptr(buffer::create_page_aligned(parent_len));
      auto t = get_transaction();
      cache->alloc_remapped_extent<TestBlock>(
	*t,
	laddr_t::from_raw_uint(off),
	paddr_t::make_seg_paddr(
	  segment_id_t(segment_manager->get_device_id(), 0), 0),
	off,
	len,
	parent);
    });
  }, "ceph_assert\\(remap_offset");
}

TEST_F(cache_test_t, test_delta_crc_check_option)
{
  run_async([this] {
    auto verify_mode = [this](bool enabled) {
      crimson::common::local_conf().set_val(
        "seastore_delta_crc_check", enabled ? "true" : "false").get();
      cache->close().unsafe_get();
      cache.reset();
      cache = std::make_unique<Cache>(*epm, 0);
      cache->init();
      {
        auto t = get_transaction();
        with_trans_intr(*t, [&](auto &trans) {
          return cache->mkfs(trans);
        }).unsafe_get();
        submit_transaction(std::move(t)).get();
      }

      paddr_t addr;
      checksum_t csum1 = CRC_NULL;
      {
        auto t = get_transaction();
        auto extent = cache->alloc_new_non_data_extent<TestBlockPhysical>(
          *t,
          TestBlockPhysical::SIZE,
          {placement_hint_t::HOT, 0});
        extent->set_contents('a');
        csum1 = extent->calc_crc32c();
        submit_transaction(std::move(t)).get();
        addr = extent->get_paddr();
      }
      {
        auto t = get_transaction();
        auto extent = get_extent<TestBlockPhysical>(
          *t,
          addr,
          TestBlockPhysical::SIZE).unsafe_get();
        extent = cache->duplicate_for_write(*t, extent)->cast<TestBlockPhysical>();
        extent->set_contents('b');
        auto csum2 = extent->calc_crc32c();
        ASSERT_NE(csum1, csum2);

        auto record = cache->prepare_record(*t, JOURNAL_SEQ_NULL, JOURNAL_SEQ_NULL);
        bool found = false;
        for (const auto &d : record.deltas) {
          if (d.type == extent_types_t::TEST_BLOCK_PHYSICAL && d.paddr == addr) {
            found = true;
            if (enabled) {
              ASSERT_EQ(d.prev_crc, csum1);
              ASSERT_EQ(d.final_crc, csum2);
            } else {
              ASSERT_EQ(d.prev_crc, CRC_NULL);
              ASSERT_EQ(d.final_crc, CRC_NULL);
            }
          }
        }
        ASSERT_TRUE(found);
        cache->complete_commit(*t, current, seq);
      }
    };

    auto restore = seastar::defer([] {
      crimson::common::local_conf().set_val(
        "seastore_delta_crc_check", "false").get();
    });
    verify_mode(false);
    verify_mode(true);
  });
}
