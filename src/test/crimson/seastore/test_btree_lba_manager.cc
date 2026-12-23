// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/iterator/counting_iterator.hpp>

#include "test/crimson/gtest_seastar.h"

#include "crimson/common/log.h"

#include "crimson/os/seastore/journal.h"
#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/segment_manager/ephemeral.h"
#include "crimson/os/seastore/lba/btree_lba_manager.h"

#include "test/crimson/seastore/test_block.h"

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_test);
  }
}

using namespace crimson;
using namespace crimson::os;
using namespace crimson::os::seastore;
using namespace crimson::os::seastore::lba;

struct btree_test_base :
  public seastar_test_suite_t, SegmentProvider, JournalTrimmer {

  segment_manager::EphemeralSegmentManagerRef segment_manager;
  SegmentManagerGroupRef sms;
  JournalRef journal;
  ExtentPlacementManagerRef epm;
  CacheRef cache;

  size_t block_size;

  WritePipeline pipeline;

  segment_id_t next;

  std::map<segment_id_t, segment_seq_t> segment_seqs;
  std::map<segment_id_t, segment_type_t> segment_types;

  journal_seq_t dummy_tail;

  mutable segment_info_t tmp_info;

  btree_test_base() : JournalTrimmer(true) {}

  /*
   * JournalTrimmer interfaces
   */
  journal_seq_t get_journal_head() const final { return dummy_tail; }

  void set_journal_head(journal_seq_t) final {}

  segment_seq_t get_journal_head_sequence() const final {
    return NULL_SEG_SEQ;
  }

  void set_journal_head_sequence(segment_seq_t) final {}

  journal_seq_t get_dirty_tail() const final { return dummy_tail; }

  journal_seq_t get_alloc_tail() const final { return dummy_tail; }

  void update_journal_tails(journal_seq_t, journal_seq_t) final {}

  bool try_reserve_inline_usage(std::size_t) final { return true; }

  void release_inline_usage(std::size_t) final {}

  std::size_t get_trim_size_per_cycle() const final {
    return 0;
  }

  /*
   * SegmentProvider interfaces
   */
  const segment_info_t& get_seg_info(segment_id_t id) const final {
    tmp_info = {};
    tmp_info.seq = segment_seqs.at(id);
    tmp_info.type = segment_types.at(id);
    return tmp_info;
  }

  segment_id_t allocate_segment(
    segment_seq_t seq,
    segment_type_t type,
    data_category_t,
    rewrite_gen_t
  ) final {
    auto ret = next;
    next = segment_id_t{
      segment_manager->get_device_id(),
      next.device_segment_id() + 1};
    segment_seqs[ret] = seq;
    segment_types[ret] = type;
    return ret;
  }

  void close_segment(segment_id_t) final {}

  void update_segment_avail_bytes(segment_type_t, paddr_t) final {}

  void update_modify_time(segment_id_t, sea_time_point, std::size_t) final {}

  SegmentManagerGroup* get_segment_manager_group() final { return sms.get(); }

  virtual void complete_commit(Transaction &t) {}
  seastar::future<> submit_transaction(TransactionRef t)
  {
    auto record = cache->prepare_record(*t, JOURNAL_SEQ_NULL, JOURNAL_SEQ_NULL);
    return seastar::do_with(
	std::move(t), [this, record=std::move(record)](auto& _t) mutable {
      auto& t = *_t;
      return journal->submit_record(
        std::move(record),
        t.get_handle(),
        t.get_src(),
        [this, &t](auto submit_result) {
          cache->complete_commit(
            t,
            submit_result.record_block_base,
            submit_result.write_result.start_seq);
          complete_commit(t);
        }
      ).handle_error(crimson::ct_error::assert_all("unexpected error"));
    });
  }

  virtual LBAManager::mkfs_ret test_structure_setup(Transaction &t) = 0;
  seastar::future<> set_up_fut() final {
    segment_manager = segment_manager::create_test_ephemeral(0, device_type_t::EPHEMERAL_MAIN);
    return segment_manager->init(
    ).safe_then([this] {
      return segment_manager->mkfs(
        segment_manager::get_ephemeral_device_config(
          0, device_set_t{}, device_set_t{}, true));
    }).safe_then([this] {
      sms.reset(new SegmentManagerGroup());
      journal = journal::make_segmented(0, *this, *this, false);
      rewrite_gen_t hot_tier_generations = crimson::common::get_conf<uint64_t>(
	"seastore_cache_device_generations");
      rewrite_gen_t cold_tier_generations = crimson::common::get_conf<uint64_t>(
	"seastore_data_device_generations");
      epm.reset(new ExtentPlacementManager(
	hot_tier_generations, cold_tier_generations, 0));
      cache.reset(new Cache(*epm, 0));

      block_size = segment_manager->get_block_size();
      next = segment_id_t{segment_manager->get_device_id(), 0};
      sms->add_segment_manager(segment_manager.get());
      epm->test_init_no_background(segment_manager.get());
      journal->set_write_pipeline(&pipeline);

      return journal->open_for_mkfs().discard_result();
    }).safe_then([this] {
      dummy_tail = journal_seq_t{0,
        paddr_t::make_seg_paddr(segment_id_t(segment_manager->get_device_id(), 0), 0)};
      return epm->open_for_write();
    }).safe_then([this] {
      return seastar::do_with(
	cache->create_transaction(
	  Transaction::src_t::MUTATE,
	  "test_set_up_fut",
	  CACHE_HINT_TOUCH,
	  false),
	[this](auto &ref_t) {
	  return with_trans_intr(*ref_t, [&](auto &t) {
	    cache->init();
	    return cache->mkfs(t
	    ).si_then([this, &t] {
	      return test_structure_setup(t);
	    }).si_then([&t] {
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
	      t.for_each_finalized_fresh_block(chksum_func);
	      t.for_each_existing_block(chksum_func);
	      auto pre_allocated_extents = t.get_valid_pre_alloc_list();
	      std::for_each(
		pre_allocated_extents.begin(),
		pre_allocated_extents.end(),
		chksum_func);
	    });
	  }).safe_then([this, &ref_t] {
	    return submit_transaction(std::move(ref_t));
	  });
	});
    }).handle_error(
      crimson::ct_error::assert_all("error")
    );
  }

  virtual void test_structure_reset() {}
  seastar::future<> tear_down_fut() final {
    return cache->close(
    ).safe_then([this] {
      return journal->close();
    }).safe_then([this] {
      return epm->close();
    }).safe_then([this] {
      test_structure_reset();
      segment_manager.reset();
      sms.reset();
      journal.reset();
      epm.reset();
      cache.reset();
    }).handle_error(
      crimson::ct_error::assert_all("Unable to close")
    );
  }
};

struct lba_btree_test : btree_test_base {
  std::map<laddr_t, lba_map_val_t> check;

  auto get_op_context(Transaction &t) {
    return op_context_t{*cache, t};
  }

  LBAManager::mkfs_ret test_structure_setup(Transaction &t) final {
    return cache->get_root(
      t
    ).si_then([this, &t](RootBlockRef croot) -> LBAManager::mkfs_ret {
      auto mut_croot = cache->duplicate_for_write(
	t, croot
      )->cast<RootBlock>();
      mut_croot->root.lba_root =
	co_await LBABtree::mkfs(mut_croot, get_op_context(t));
    });
  }

  template <typename F>
  auto lba_btree_update(F &&f) {
    auto tref = cache->create_transaction(
      Transaction::src_t::MUTATE,
      "test_btree_update",
      CACHE_HINT_TOUCH,
      false);
    auto &t = *tref;
    with_trans_intr(
      t,
      [this, tref=std::move(tref), f=std::forward<F>(f)](auto &t) mutable {
	return cache->get_root(
	  t
	).si_then([f=std::move(f), &t](RootBlockRef croot) {
	  return seastar::do_with(
	    LBABtree(croot),
	    [f=std::move(f), &t](auto &btree) mutable {
	      return std::invoke(
		std::move(f), btree, t
	      );
	    });
	}).si_then([t=tref.get()]() mutable {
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
	}).si_then([this, tref=std::move(tref)]() mutable {
	  return submit_transaction(std::move(tref));
	});
      }).unsafe_get();
  }

  template <typename F>
  auto lba_btree_read(
    F &&f,
    Transaction::src_t src = Transaction::src_t::READ) {
    auto t = cache->create_transaction(
      src,
      "test_btree_read",
      CACHE_HINT_TOUCH,
      false);
    return with_trans_intr(
      *t,
      [this, f=std::forward<F>(f)](auto &t) mutable {
	return cache->get_root(
	  t
	).si_then([f=std::move(f), &t](RootBlockRef croot) mutable {
	  return seastar::do_with(
	    LBABtree(croot),
	    [f=std::move(f), &t](auto &btree) mutable {
	      return std::invoke(
		std::move(f), btree, t
	      );
	    });
	});
      }).unsafe_get();
  }

  static auto get_map_val(extent_len_t len, extent_types_t type) {
    return lba_map_val_t{0, (pladdr_t)P_ADDR_NULL, P_ADDR_NULL, len, 0, type};
  }

  device_off_t next_off = 0;
  paddr_t get_paddr() {
    next_off += block_size;
    return make_fake_paddr(next_off);
  }

  void insert(laddr_t addr, extent_len_t len) {
    ceph_assert(check.count(addr) == 0);
    check.emplace(addr, get_map_val(len, TestBlock::TYPE));
    lba_btree_update([=, this](auto &btree, auto &t) {
      auto extents = cache->alloc_new_data_extents<TestBlock>(
	  t, TestBlock::SIZE,
	  {placement_hint_t::HOT, 0, false, P_ADDR_NULL,
	   write_policy_t::WRITE_BACK, get_paddr()});
      return seastar::do_with(
	std::move(extents),
	[this, addr, &t, len, &btree](auto &extents) {
	return trans_intr::do_for_each(
	  extents,
	  [this, addr, len, &t, &btree](auto &extent) {
	  return btree.insert(
	    get_op_context(t), addr,
            get_map_val(len, extent->get_type()), extent.get()
	  ).si_then([addr, extent](auto p){
	    // there should be no element at the given addr before insert(),
	    // so the insertion (p.second) should take place here.
	    EXPECT_TRUE(p.second);
	    extent->set_laddr(addr);
	  });
	});
      });
    });
  }

  void remove(laddr_t addr) {
    auto iter = check.find(addr);
    ceph_assert(iter != check.end());
    auto len = iter->second.len;
    check.erase(iter++);
    lba_btree_update([=, this](auto &btree, auto &t) {
      return btree.lower_bound(
	get_op_context(t), addr
      ).si_then([this, len, addr, &btree, &t](auto iter) {
	EXPECT_FALSE(iter.is_end());
	EXPECT_TRUE(iter.get_key() == addr);
	EXPECT_TRUE(iter.get_val().len == len);
	return btree.remove(
	  get_op_context(t), iter 
        ).discard_result();
      });
    });
  }

  void check_lower_bound(laddr_t addr) {
    auto iter = check.lower_bound(addr);
    auto result = lba_btree_read([=, this](auto &btree, auto &t) {
      return btree.lower_bound(
	get_op_context(t), addr
      ).si_then([](auto iter)
		-> std::optional<std::pair<const laddr_t, const lba_map_val_t>> {
	if (iter.is_end()) {
	  return std::nullopt;
	} else {
	  return std::make_optional(
	    std::make_pair(iter.get_key(), iter.get_val()));
	}
      });
    });
    if (iter == check.end()) {
      EXPECT_FALSE(result);
    } else {
      EXPECT_TRUE(result);
      decltype(result) to_check = *iter;
      EXPECT_EQ(to_check, *result);
    }
  }

  // The keys of insert_reserved(). There is one free block after each mapping.
  static laddr_t get_reserved_key(unsigned i) {
    return laddr_t::from_raw_uint(2 * i);
  }

  // Adds num mappings without an extent in one transaction
  void insert_reserved(unsigned first, unsigned num) {
    lba_btree_update([=, this](auto &btree, auto &t) {
      return trans_intr::do_for_each(
	boost::make_counting_iterator(first),
	boost::make_counting_iterator(first + num),
	[this, &btree, &t](auto i) {
	return btree.insert(
	  get_op_context(t),
	  get_reserved_key(i),
	  lba_map_val_t(
	    laddr_t::UNIT_SIZE,
	    pladdr_t(P_ADDR_ZERO),
	    P_ADDR_NULL,
	    EXTENT_DEFAULT_REF_COUNT,
	    0,
	    TestBlock::TYPE),
	  get_reserved_ptr<LBALeafNode, laddr_t>()
	).si_then([](auto p) {
	  EXPECT_TRUE(p.second);
	});
      });
    });
  }

  // The ends of the leaf that has the mapping at addr, and of the inner node
  // above it
  std::pair<laddr_t, laddr_t> get_node_ends(laddr_t addr) {
    return lba_btree_read([=, this](auto &btree, auto &t) {
      return btree.lower_bound(
	get_op_context(t), addr
      ).si_then([](auto iter) {
	auto leaf = iter.get_leaf_node();
	auto parent = leaf->peek_parent_node();
	return std::make_pair(
	  laddr_t(leaf->get_node_meta().end),
	  laddr_t(parent->get_node_meta().end));
      });
    });
  }

  // Each of ends is the end of a leaf. Go there from the last mapping of the
  // leaf without waiting, which only works if the next leaf is in memory.
  void expect_sync_walk(
    LBABtree &btree,
    Transaction &t,
    const std::vector<laddr_t> &ends,
    bool in_memory) {
    auto c = get_op_context(t);
    for (auto &end : ends) {
      auto last = (end - 2 * laddr_t::UNIT_SIZE).checked_to_laddr();
      auto iter = btree.lower_bound_sync(c, last);
      EXPECT_FALSE(iter.is_end());
      EXPECT_EQ(iter.get_key(), last);
      EXPECT_EQ(iter.next_sync(c), in_memory);
      EXPECT_EQ(iter.is_end(), !in_memory);
      if (!iter.is_end()) {
	EXPECT_EQ(iter.get_key(), end);
      }

      // the free block after the last mapping still belongs to the leaf
      auto hole = (last + laddr_t::UNIT_SIZE).checked_to_laddr();
      iter = btree.lower_bound_sync(c, hole);
      EXPECT_EQ(iter.is_end(), !in_memory);
      if (!iter.is_end()) {
	EXPECT_EQ(iter.get_key(), end);
      }
    }
  }

  // With evict, only the leaves before ends and the nodes above them stay in
  // memory.
  void check_sync_walk(const std::vector<laddr_t> &ends, bool evict) {
    lba_btree_read([&ends, evict, this](auto &btree, auto &t) {
      return trans_intr::do_for_each(
	ends,
	[this, &btree, &t](auto &end) {
	return btree.lower_bound(
	  get_op_context(t),
	  (end - 2 * laddr_t::UNIT_SIZE).checked_to_laddr()
	).discard_result();
      }).si_then([&ends, evict, this, &btree, &t] {
	if (evict) {
	  cache->get_extent_pinboard()->clear();
	}
	expect_sync_walk(btree, t, ends, !evict);

	// the same if the transaction has changed the inner nodes
	for (auto &end : ends) {
	  auto iter = btree.lower_bound_sync(
	    get_op_context(t),
	    (end - 2 * laddr_t::UNIT_SIZE).checked_to_laddr());
	  for (depth_t depth = 2; depth <= iter.get_depth(); ++depth) {
	    cache->duplicate_for_write(t, iter.get_internal(depth).node);
	  }
	}
	expect_sync_walk(btree, t, ends, !evict);
      });
    }, Transaction::src_t::MUTATE);
  }
};

TEST_F(lba_btree_test, basic)
{
  run_async([this] {
    constexpr unsigned total = 16<<10;
    for (unsigned i = 0; i < total; i += 16) {
      insert(laddr_t::from_raw_uint(i), 8);
    }

    for (unsigned i = 0; i < total; i += 16) {
      check_lower_bound(laddr_t::from_raw_uint(i));
      check_lower_bound(laddr_t::from_raw_uint(i + 4));
      check_lower_bound(laddr_t::from_raw_uint(i + 8));
      check_lower_bound(laddr_t::from_raw_uint(i + 12));
    }
  });
}

// The transaction commit goes through the LBA tree without waiting, to patch
// the new mappings of an extent that was moved, see update_paddr_sync().
TEST_F(lba_btree_test, sync_walk_to_next_leaf)
{
  run_async([this] {
    // enough for a root with more than two inner nodes
    constexpr unsigned total = 16000;
    constexpr unsigned per_transaction = 100;
    for (unsigned i = 0; i < total; i += per_transaction) {
      insert_reserved(i, per_transaction);
    }

    std::vector<laddr_t> leaf_ends;
    std::vector<laddr_t> inner_ends;
    auto ends = get_node_ends(get_reserved_key(0));
    while (ends.first != L_ADDR_MAX) {
      leaf_ends.push_back(ends.first);
      if (ends.first == ends.second) {
	inner_ends.push_back(ends.first);
      }
      ends = get_node_ends(ends.first);
    }
    ASSERT_GE(inner_ends.size(), 2u);

    check_sync_walk(leaf_ends, false);

    // Only the last leaf and the last inner node are dirty, the others can be
    // evicted.
    check_sync_walk({leaf_ends[10], inner_ends[0]}, true);
  });
}

struct btree_lba_manager_test : btree_test_base {
  BtreeLBAManagerRef lba_manager;

  btree_lba_manager_test() = default;

  void complete_commit(Transaction &t) final {}

  LBAManager::mkfs_ret test_structure_setup(Transaction &t) final {
    lba_manager.reset(new BtreeLBAManager(*cache, 0));
    return lba_manager->mkfs(t);
  }

  void test_structure_reset() final {
    lba_manager.reset();
  }

  struct test_extent_t {
    paddr_t addr;
    size_t len = 0;
    unsigned refcount = 0;
  };
  using test_lba_mapping_t = std::map<laddr_t, test_extent_t>;
  test_lba_mapping_t test_lba_mappings;
  struct test_transaction_t {
    TransactionRef t;
    test_lba_mapping_t mappings;
  };

  auto create_transaction(bool create_fake_extent=true) {
    auto t = test_transaction_t{
      cache->create_transaction(
	Transaction::src_t::MUTATE,
	"test_mutate_lba",
	CACHE_HINT_TOUCH,
	false),
      test_lba_mappings
    };
    if (create_fake_extent) {
      cache->alloc_new_non_data_extent<TestBlockPhysical>(
          *t.t,
          TestBlockPhysical::SIZE,
          {placement_hint_t::HOT, 0});
    };
    return t;
  }

  auto create_weak_transaction() {
    auto t = test_transaction_t{
      cache->create_transaction(
	Transaction::src_t::READ,
	"test_read_weak",
	CACHE_HINT_TOUCH,
	true),
      test_lba_mappings
    };
    return t;
  }

  void submit_test_transaction(test_transaction_t t) {
    with_trans_intr(
      *t.t,
      [this](auto &t) {
	return seastar::do_with(
	  std::list<LogicalChildNodeRef>(),
	  std::list<CachedExtentRef>(),
	  [this, &t](auto &lextents, auto &pextents) {
	  auto chksum_func = [&lextents, &pextents](auto &extent) {
	    if (!extent->is_valid()) {
	      return;
	    }
	    if (extent->is_logical()) {
	      if (!extent->get_last_committed_crc()) {
		auto crc = extent->calc_crc32c();
		extent->set_last_committed_crc(crc);
		extent->update_in_extent_chksum_field(crc);
	      }
	      assert(extent->calc_crc32c() == extent->get_last_committed_crc());
	      lextents.emplace_back(extent->template cast<LogicalChildNode>());
	    } else {
	      pextents.push_back(extent);
	    }
	  };

	  t.for_each_finalized_fresh_block(chksum_func);
	  t.for_each_existing_block(chksum_func);
	  auto pre_allocated_extents = t.get_valid_pre_alloc_list();
	  std::for_each(
	    pre_allocated_extents.begin(),
	    pre_allocated_extents.end(),
	    chksum_func);

	  return lba_manager->update_mappings(
	    t, lextents
	  ).si_then([&pextents] {
	    for (auto &extent : pextents) {
	      assert(!extent->is_logical() && extent->is_valid());
	      auto crc = extent->calc_crc32c();
	      extent->set_last_committed_crc(crc);
	      extent->update_in_extent_chksum_field(crc);
	    }
	  });
	});
      }).unsafe_get();
    submit_transaction(std::move(t.t)).get();
    test_lba_mappings.swap(t.mappings);
  }

  auto get_overlap(test_transaction_t &t, laddr_t addr, size_t len) {
    auto bottom = t.mappings.upper_bound(addr);
    if (bottom != t.mappings.begin())
      --bottom;
    if (bottom != t.mappings.end() &&
	bottom->first + bottom->second.len <= addr)
      ++bottom;

    auto top = t.mappings.lower_bound((addr + len).checked_to_laddr());
    return std::make_pair(
      bottom,
      top
    );
  }

  device_off_t next_off = 0;
  paddr_t get_paddr() {
    next_off += block_size;
    return make_fake_paddr(next_off);
  }

  auto alloc_mappings(
    test_transaction_t &t,
    laddr_hint_t hint,
    size_t len) {
    auto rets = with_trans_intr(
      *t.t,
      [=, this](auto &t) {
	auto extents = cache->alloc_new_data_extents<TestBlock>(
	    t, TestBlock::SIZE,
	    {placement_hint_t::HOT, 0, false, P_ADDR_NULL,
	     write_policy_t::WRITE_BACK, get_paddr()});
	return seastar::do_with(
	  std::vector<LogicalChildNodeRef>(
	    extents.begin(), extents.end()),
	  [this, &t, hint](auto &extents) {
	  return lba_manager->alloc_extents(t, hint, std::move(extents), EXTENT_DEFAULT_REF_COUNT);
	});
      }).unsafe_get();
    for (auto &ret : rets) {
      logger().debug("alloc'd: {}", *ret);
      EXPECT_EQ(len, ret->get_length());
      auto [b, e] = get_overlap(t, ret->get_laddr(), len);
      EXPECT_EQ(b, e);
      t.mappings.emplace(
	std::make_pair(
	  ret->get_laddr(),
	  test_extent_t{
	    ret->get_paddr(),
	    ret->get_length(),
	    1
	  }
	));
    }
    return rets;
  }

  auto alloc_mappings(
    test_transaction_t &t,
    laddr_t addr,
    size_t len) {
    laddr_hint_t hint;
    hint.addr = addr;
    hint.condition = laddr_conflict_condition_t::all_at_object_content;
    hint.policy = laddr_conflict_policy_t::linear_search;
    hint.block_size = laddr_t::UNIT_SIZE;
    return alloc_mappings(t, hint, len);
  }

  auto decref_mapping(
    test_transaction_t &t,
    laddr_t addr) {
    return decref_mapping(t, t.mappings.find(addr));
  }

  void decref_mapping(
    test_transaction_t &t,
    test_lba_mapping_t::iterator target) {
    ceph_assert(target != t.mappings.end());
    ceph_assert(target->second.refcount > 0);
    target->second.refcount--;

    (void) with_trans_intr(
      *t.t,
      seastar::coroutine::lambda([=, this](auto &t)
				 -> LBAManager::ref_iertr::future<> {

	auto cursor = co_await lba_manager->get_cursor(
	  t,
	  target->first);
	auto refcount = cursor->get_refcount() - 1;
	auto paddr = cursor->get_paddr();
	auto length = cursor->get_length();
	if (refcount == 0) {
          auto p = cursor->parent->template cast<LBALeafNode>();
          auto v = p->template get_child<TestBlock>(
            t, cursor->ctx.cache, cursor->get_pos(), cursor->key);
          if (v.has_child()) {
            auto extent = co_await v.template get_child_fut_as<TestBlock>();
            ceph_assert(extent);
            cache->retire_extent(t, std::move(extent));
          } else {
            auto &child_pos = v.get_child_pos();
            cache->retire_absent_extent_addr_by_type(
              t,
              cursor->key,
              paddr,
              length,
              cursor->get_extent_type(),
              [&child_pos, laddr=cursor->key](auto &extent) {
                auto lextent = extent.template cast<LogicalChildNode>();
                ASSERT_TRUE(extent.is_logical());
                ASSERT_FALSE(lextent->has_laddr());
                ASSERT_FALSE(extent.has_been_invalidated());
                child_pos.link_child(lextent.get());
                lextent->set_laddr(laddr);
              });
          }
	}
	co_await lba_manager->update_mapping_refcount(
	  t,
	  cursor,
	  -1
	);
	EXPECT_EQ(refcount, target->second.refcount);
      })).unsafe_get();
    if (target->second.refcount == 0) {
      t.mappings.erase(target);
    }
  }

  std::vector<laddr_t> get_mapped_addresses() {
    std::vector<laddr_t> addresses;
    addresses.reserve(test_lba_mappings.size());
    for (auto &i: test_lba_mappings) {
      addresses.push_back(i.first);
    }
    return addresses;
  }

  std::vector<laddr_t> get_mapped_addresses(test_transaction_t &t) {
    std::vector<laddr_t> addresses;
    addresses.reserve(t.mappings.size());
    for (auto &i: t.mappings) {
      addresses.push_back(i.first);
    }
    return addresses;
  }

  void check_mappings() {
    auto t = create_transaction();
    check_mappings(t);
  }

  void check_mappings(test_transaction_t &t) {
    (void)with_trans_intr(
      *t.t,
      [=, this](auto &t) {
	return lba_manager->check_child_trackers(t);
      }).unsafe_get();
    for (auto &&i: t.mappings) {
      auto laddr = i.first;
      auto len = i.second.len;

      auto ret_list = with_trans_intr(
	*t.t,
	[=, this](auto &t) {
	  return lba_manager->get_cursors(
	    t, laddr, len);
	}).unsafe_get();
      EXPECT_EQ(ret_list.size(), 1);
      auto &ret = *ret_list.begin();
      EXPECT_EQ(i.second.addr, ret->get_paddr());
      EXPECT_EQ(laddr, ret->get_laddr());
      EXPECT_EQ(len, ret->get_length());

      auto ret_pin = with_trans_intr(
	*t.t,
	[=, this](auto &t) {
	  return lba_manager->get_cursor(
	    t, laddr);
	}).unsafe_get();
      EXPECT_EQ(i.second.addr, ret_pin->get_paddr());
      EXPECT_EQ(laddr, ret_pin->get_laddr());
      EXPECT_EQ(len, ret_pin->get_length());
    }
    with_trans_intr(
      *t.t,
      [=, &t, this](auto &) {
	return lba_manager->scan_mappings(
	  *t.t,
	  L_ADDR_MIN,
	  L_ADDR_MAX,
	  [iter=t.mappings.begin(), &t](auto l, auto p, auto s, auto len) mutable {
	    EXPECT_NE(iter, t.mappings.end());
	    EXPECT_EQ(l, iter->first);
	    EXPECT_EQ(p, iter->second.addr);
	    EXPECT_EQ(len, iter->second.len);
	    ++iter;
	  });
      }).unsafe_get();
  }
};

TEST_F(btree_lba_manager_test, basic)
{
  run_async([this] {
    laddr_t laddr = laddr_t::from_byte_offset(0x12345678 * block_size);
    {
      // write initial mapping
      auto t = create_transaction();
      check_mappings(t);  // check in progress transaction sees mapping
      check_mappings();   // check concurrent does not
      alloc_mappings(t, laddr, block_size);
      submit_test_transaction(std::move(t));
    }
    check_mappings();     // check new transaction post commit sees it
  });
}

TEST_F(btree_lba_manager_test, force_split)
{
  run_async([this] {
    for (unsigned i = 0; i < 40; ++i) {
      auto t = create_transaction();
      logger().debug("opened transaction");
      for (unsigned j = 0; j < 5; ++j) {
	alloc_mappings(t, L_ADDR_MIN, block_size);
	if ((i % 10 == 0) && (j == 3)) {
	  check_mappings(t);
	  check_mappings();
	}
      }
      logger().debug("submitting transaction");
      submit_test_transaction(std::move(t));
      check_mappings();
    }
  });
}

TEST_F(btree_lba_manager_test, force_split_merge)
{
  run_async([this] {
    for (unsigned i = 0; i < 80; ++i) {
      auto t = create_transaction();
      logger().debug("opened transaction");
      for (unsigned j = 0; j < 5; ++j) {
	auto rets = alloc_mappings(t, L_ADDR_MIN, block_size);
	// just to speed things up a bit
	if ((i % 100 == 0) && (j == 3)) {
	  check_mappings(t);
	  check_mappings();
	}
      }
      logger().debug("submitting transaction");
      submit_test_transaction(std::move(t));
      if (i % 50 == 0) {
	check_mappings();
      }
    }
    {
      auto addresses = get_mapped_addresses();
      auto t = create_transaction();
      for (unsigned i = 0; i != addresses.size(); ++i) {
	if (i % 2 == 0) {
	  decref_mapping(t, addresses[i]);
	}
	logger().debug("submitting transaction");
	if (i % 7 == 0) {
	  submit_test_transaction(std::move(t));
	  t = create_transaction();
	}
	if (i % 13 == 0) {
	  check_mappings();
	  check_mappings(t);
	}
      }
      submit_test_transaction(std::move(t));
    }
    {
      auto addresses = get_mapped_addresses();
      auto t = create_transaction();
      for (unsigned i = 0; i != addresses.size(); ++i) {
	decref_mapping(t, addresses[i]);
      }
      check_mappings(t);
      submit_test_transaction(std::move(t));
      check_mappings();
    }
  });
}

TEST_F(btree_lba_manager_test, single_transaction_split_merge)
{
  run_async([this] {
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < 400; ++i) {
	alloc_mappings(t, L_ADDR_MIN, block_size);
      }
      check_mappings(t);
      submit_test_transaction(std::move(t));
    }
    check_mappings();

    {
      auto addresses = get_mapped_addresses();
      auto t = create_transaction();
      for (unsigned i = 0; i != addresses.size(); ++i) {
	if (i % 4 != 0) {
	  decref_mapping(t, addresses[i]);
	}
      }
      check_mappings(t);
      submit_test_transaction(std::move(t));
    }
    check_mappings();

    {
      auto t = create_transaction();
      for (unsigned i = 0; i < 600; ++i) {
	alloc_mappings(t, L_ADDR_MIN, block_size);
      }
      auto addresses = get_mapped_addresses(t);
      for (unsigned i = 0; i != addresses.size(); ++i) {
	decref_mapping(t, addresses[i]);
      }
      check_mappings(t);
      submit_test_transaction(std::move(t));
    }
    check_mappings();
  });
}

TEST_F(btree_lba_manager_test, split_merge_multi)
{
  run_async([this] {
    auto iterate = [&](auto f) {
      for (uint64_t i = 0; i < (1<<10); ++i) {
	auto t = create_transaction(false);
	logger().debug("opened transaction");
	for (unsigned j = 0; j < 5; ++j) {
	  f(t, (i * 5) + j);
	}
	logger().debug("submitting transaction");
	submit_test_transaction(std::move(t));
      }
    };
    iterate([&](auto &t, auto idx) {
      alloc_mappings(t, laddr_t::from_byte_offset(idx * block_size), block_size);
    });
    check_mappings();
    iterate([&](auto &t, auto idx) {
      if ((idx % 32) > 0) {
	decref_mapping(t, laddr_t::from_byte_offset(idx * block_size));
      }
    });
    check_mappings();
    iterate([&](auto &t, auto idx) {
      if ((idx % 32) > 0) {
	alloc_mappings(t, laddr_t::from_byte_offset(idx * block_size), block_size);
      }
    });
    check_mappings();
    iterate([&](auto &t, auto idx) {
      decref_mapping(t, laddr_t::from_byte_offset(idx * block_size));
    });
    check_mappings();
  });
}

TEST_F(btree_lba_manager_test, conflict_policy_global_linear)
{
  run_async([this] {
    constexpr auto MAX = std::numeric_limits<uint64_t>::max();
    auto t = create_transaction(false);

    laddr_hint_t hint;
    hint.addr = L_ADDR_MIN.with_object_content(MAX - 1);
    hint.condition = laddr_conflict_condition_t::all_at_never;
    hint.policy = laddr_conflict_policy_t::linear_search;
    hint.block_size = laddr_t::UNIT_SIZE;

    auto alloc = [&]() -> laddr_t {
      std::vector<LBACursorRef> ret = alloc_mappings(t, hint, 4096);
      assert(ret.size() == 1);
      return ret.front()->get_key();
    };

    // 1 base
    auto addr = alloc();
    ASSERT_EQ(addr, hint.addr);

    // 2 global end
    hint.condition = laddr_conflict_condition_t::all_at_object_content;
    addr = alloc();
    ASSERT_EQ(addr, L_ADDR_MIN.with_object_content(MAX));

    // 3 loop back
    addr = alloc();
    ASSERT_EQ(addr, L_ADDR_MIN);

    submit_test_transaction(std::move(t));
    check_mappings();
  });
}

TEST_F(btree_lba_manager_test, conflict_policy_global_random)
{
  run_async([this] {
    auto t = create_transaction(false);

    laddr_hint_t hint = laddr_hint_t::create_global_md_hint();
    hint.addr = L_ADDR_MIN;

    std::set<laddr_t> addrs;
    for (int i = 0; i < 128; i++) {
      std::vector<LBACursorRef> ret = alloc_mappings(t, hint, 4096);
      assert(ret.size() == 1);
      auto addr = ret.front()->get_key();
      ASSERT_EQ(addr.get_object_prefix(), L_ADDR_MIN.get_object_prefix());
      auto p = addrs.insert(addr);
      ASSERT_TRUE(p.second);
    }

    submit_test_transaction(std::move(t));
    check_mappings();
  });
}

TEST_F(btree_lba_manager_test, conflict_policy_object_data)
{
  run_async([this] {
    auto t = create_transaction(false);
    laddr_shard_t shard = 1;
    laddr_pool_t pool = 1;
    laddr_crush_hash_t crush = 1;

    auto alloc = [&](laddr_hint_t hint) -> laddr_t {
      auto ret = alloc_mappings(t, hint, 4096);
      assert(ret.size() == 1);
      return ret.front()->get_key();
    };

    auto hint = laddr_hint_t::create_fresh_object_data_hint(
      shard, pool, crush, laddr_t::UNIT_SHIFT);
    {
      auto object_id = hint.addr.get_local_object_id();
      if (object_id == LOCAL_OBJECT_ID_NULL) {
	hint.addr.set_local_object_id(object_id - 1);
      }
      auto clone_id = hint.addr.get_local_clone_id();
      if (clone_id == LOCAL_CLONE_ID_NULL) {
	hint.addr.set_local_clone_id(clone_id - 1);
      }
    }

    auto base_addr = alloc(hint);
    auto object_id = base_addr.get_local_object_id();
    auto clone_id = base_addr.get_local_clone_id();

    {
      laddr_hint_t hint;
      hint.addr = base_addr;
      // conflict with other object
      hint.condition = laddr_conflict_condition_t::object_prefix_at_object_id;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      auto addr = alloc(hint);
      ASSERT_EQ(base_addr.get_shard(), addr.get_shard());
      ASSERT_EQ(base_addr.get_pool(), addr.get_pool());
      ASSERT_EQ(base_addr.get_reversed_hash(), addr.get_reversed_hash());
      ASSERT_NE(object_id, addr.get_local_object_id());
      ASSERT_EQ(clone_id, addr.get_local_clone_id());
    }

    {
      laddr_hint_t hint;
      hint.addr = base_addr.with_local_clone_id(clone_id + 1);
      // conflict with other object, check prev
      hint.condition = laddr_conflict_condition_t::object_prefix_at_object_id;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      auto addr = alloc(hint);
      ASSERT_EQ(base_addr.get_shard(), addr.get_shard());
      ASSERT_EQ(base_addr.get_pool(), addr.get_pool());
      ASSERT_EQ(base_addr.get_reversed_hash(), addr.get_reversed_hash());
      ASSERT_NE(object_id, addr.get_local_object_id());
      ASSERT_EQ(clone_id + 1, addr.get_local_clone_id());
    }

    {
      laddr_hint_t hint;
      hint.addr = base_addr.with_offset_by_blocks(rand());
      hint.addr.set_metadata(true);
      // allocating metadata for fresh clone conflicts with other clone, check prev
      hint.condition = laddr_conflict_condition_t::clone_prefix_at_clone_id;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      auto addr = alloc(hint);
      ASSERT_EQ(base_addr.get_shard(), addr.get_shard());
      ASSERT_EQ(base_addr.get_pool(), addr.get_pool());
      ASSERT_EQ(base_addr.get_reversed_hash(), addr.get_reversed_hash());
      ASSERT_EQ(object_id, addr.get_local_object_id());
      ASSERT_NE(clone_id, addr.get_local_clone_id());
    }

    {
      laddr_hint_t hint;
      hint.addr = base_addr;
      // conflict with other clone
      hint.condition = laddr_conflict_condition_t::clone_prefix_at_clone_id;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      auto addr = alloc(hint);
      ASSERT_EQ(base_addr.get_shard(), addr.get_shard());
      ASSERT_EQ(base_addr.get_pool(), addr.get_pool());
      ASSERT_EQ(base_addr.get_reversed_hash(), addr.get_reversed_hash());
      ASSERT_EQ(object_id, addr.get_local_object_id());
      ASSERT_NE(clone_id, addr.get_local_clone_id());
    }

    submit_test_transaction(std::move(t));
    check_mappings();
  });
}

TEST_F(btree_lba_manager_test, conflict_policy_object_metadata)
{
  run_async([this] {
    auto t = create_transaction(false);
    laddr_shard_t shard = 1;
    laddr_pool_t pool = 1;
    laddr_crush_hash_t crush = 1;

    auto alloc = [&](laddr_hint_t hint) -> laddr_t {
      auto ret = alloc_mappings(t, hint, 4096);
      assert(ret.size() == 1);
      return ret.front()->get_key();
    };

    auto hint = laddr_hint_t::create_fresh_object_md_hint(
      shard, pool, crush, laddr_t::UNIT_SIZE);
    // set to max - 1 to test the linear_search policy
    hint.addr.set_offset_by_blocks(
      uint64_t(std::numeric_limits<uint32_t>::max() - 1));

    auto base_addr = alloc(hint);
    auto object_id = base_addr.get_local_object_id();
    auto clone_id = base_addr.get_local_clone_id();
    auto block_offset = base_addr.get_offset_bytes();

    {
      laddr_hint_t hint;
      hint.addr = base_addr;
      // conflict with other object
      hint.condition = laddr_conflict_condition_t::object_prefix_at_object_id;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      auto addr = alloc(hint);
      ASSERT_EQ(base_addr.get_shard(), addr.get_shard());
      ASSERT_EQ(base_addr.get_pool(), addr.get_pool());
      ASSERT_EQ(base_addr.get_reversed_hash(), addr.get_reversed_hash());
      ASSERT_NE(object_id, addr.get_local_object_id());
      ASSERT_EQ(clone_id, addr.get_local_clone_id());
      ASSERT_EQ(block_offset, addr.get_offset_bytes());
    }

    {
      laddr_hint_t hint;
      hint.addr = base_addr.with_offset_by_bytes(block_offset + laddr_t::UNIT_SIZE);
      // conflict with other object, check prev
      hint.condition = laddr_conflict_condition_t::object_prefix_at_object_id;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      auto addr = alloc(hint);
      ASSERT_EQ(base_addr.get_shard(), addr.get_shard());
      ASSERT_EQ(base_addr.get_pool(), addr.get_pool());
      ASSERT_EQ(base_addr.get_reversed_hash(), addr.get_reversed_hash());
      ASSERT_NE(object_id, addr.get_local_object_id());
      ASSERT_EQ(clone_id, addr.get_local_clone_id());
      ASSERT_EQ(block_offset + laddr_t::UNIT_SIZE, addr.get_offset_bytes());
    }

    {
      laddr_hint_t hint;
      hint.addr = base_addr;
      // conflict with other clone
      hint.condition = laddr_conflict_condition_t::clone_prefix_at_clone_id;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      auto addr = alloc(hint);
      ASSERT_EQ(base_addr.get_shard(), addr.get_shard());
      ASSERT_EQ(base_addr.get_pool(), addr.get_pool());
      ASSERT_EQ(base_addr.get_reversed_hash(), addr.get_reversed_hash());
      ASSERT_EQ(object_id, addr.get_local_object_id());
      ASSERT_NE(clone_id, addr.get_local_clone_id());
      ASSERT_EQ(block_offset, addr.get_offset_bytes());
    }

    {
      laddr_hint_t hint;
      hint.addr = base_addr.with_offset_by_bytes(block_offset + laddr_t::UNIT_SIZE);
      // conflict with other clone, check prev
      hint.condition = laddr_conflict_condition_t::clone_prefix_at_clone_id;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      auto addr = alloc(hint);
      ASSERT_EQ(base_addr.get_shard(), addr.get_shard());
      ASSERT_EQ(base_addr.get_pool(), addr.get_pool());
      ASSERT_EQ(base_addr.get_reversed_hash(), addr.get_reversed_hash());
      ASSERT_EQ(object_id, addr.get_local_object_id());
      ASSERT_NE(clone_id, addr.get_local_clone_id());
      ASSERT_EQ(block_offset + laddr_t::UNIT_SIZE, addr.get_offset_bytes());
    }

    {
      laddr_hint_t hint;
      hint.addr = base_addr;
      // conflict with other extents
      hint.condition = laddr_conflict_condition_t::all_at_object_content;
      hint.policy = laddr_conflict_policy_t::linear_search;
      hint.block_size = laddr_t::UNIT_SIZE;
      auto addr = alloc(hint);
      ASSERT_EQ(base_addr.get_shard(), addr.get_shard());
      ASSERT_EQ(base_addr.get_pool(), addr.get_pool());
      ASSERT_EQ(base_addr.get_reversed_hash(), addr.get_reversed_hash());
      ASSERT_EQ(object_id, addr.get_local_object_id());
      ASSERT_EQ(clone_id, addr.get_local_clone_id());
      ASSERT_EQ(block_offset + laddr_t::UNIT_SIZE, addr.get_offset_bytes());

      addr = alloc(hint);
      ASSERT_EQ(base_addr.get_shard(), addr.get_shard());
      ASSERT_EQ(base_addr.get_pool(), addr.get_pool());
      ASSERT_EQ(base_addr.get_reversed_hash(), addr.get_reversed_hash());
      ASSERT_EQ(object_id, addr.get_local_object_id());
      ASSERT_EQ(clone_id, addr.get_local_clone_id());
      ASSERT_EQ(0, addr.get_offset_bytes());
    }

    submit_test_transaction(std::move(t));
    check_mappings();
  });
}
