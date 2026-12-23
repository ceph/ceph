// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <limits>
#include <random>

#include <boost/iterator/counting_iterator.hpp>

#include <seastar/core/preempt.hh>
#include <seastar/util/later.hh>

#include "test/crimson/gtest_seastar.h"
#include "test/crimson/seastore/transaction_manager_test_state.h"

#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/object_data_handler.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/segment_manager/ephemeral.h"
#include "crimson/os/seastore/segment_manager.h"

#include "test/crimson/seastore/test_block.h"
#include "crimson/os/seastore/lba/lba_btree_node.h"

using namespace crimson;
using namespace crimson::os;
using namespace crimson::os::seastore;

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_test);
  }
}

laddr_t get_laddr_hint(uint64_t offset) {
  return laddr_t::from_byte_offset(RootMetaBlock::SIZE + offset);
}

struct test_extent_record_t {
  test_extent_desc_t desc;
  unsigned refcount = 0;
  test_extent_record_t() = default;
  test_extent_record_t(
    const test_extent_desc_t &desc,
    unsigned refcount) : desc(desc), refcount(refcount) {}

  void update(const test_extent_desc_t &to) {
    desc = to;
  }

  bool operator==(const test_extent_desc_t &rhs) const {
    return desc == rhs;
  }
  bool operator!=(const test_extent_desc_t &rhs) const {
    return desc != rhs;
  }
};

template<>
struct fmt::formatter<test_extent_record_t> : fmt::formatter<std::string_view> {
  template <typename FormatContext>
  auto format(const test_extent_record_t& r, FormatContext& ctx) const {
    return fmt::format_to(ctx.out(), "test_extent_record_t({}, refcount={})",
			  r.desc, r.refcount);
  }
};

struct transaction_manager_test_t :
  public seastar_test_suite_t,
  TMTestState {

  std::random_device rd;
  std::mt19937 gen;

  transaction_manager_test_t(std::size_t num_main_devices, std::size_t num_cold_devices)
    : TMTestState(num_main_devices, num_cold_devices), gen(rd()) {
  }

  laddr_t get_random_laddr(size_t block_size, size_t limit) {
    auto offset =  block_size *
      std::uniform_int_distribution<>(0, (limit / block_size) - 1)(gen);
    return get_laddr_hint(offset);
  }

  char get_random_contents() {
    return static_cast<char>(std::uniform_int_distribution<>(0, 255)(gen));
  }

  seastar::future<> set_up_fut() final {
    return tm_setup();
  }

  seastar::future<> tear_down_fut() final {
    return tm_teardown();
  }

  struct test_extents_t : std::map<laddr_t, test_extent_record_t> {
    using delta_t = std::map<laddr_t, std::optional<test_extent_record_t>>;
    std::map<laddr_t, uint64_t> laddr_write_seq;

    struct delta_overlay_t {
      const test_extents_t &extents;
      const delta_t &delta;

      delta_overlay_t(
	const test_extents_t &extents,
	const delta_t &delta)
	: extents(extents), delta(delta) {}


      class iterator {
	friend class test_extents_t;

	const delta_overlay_t &parent;
	test_extents_t::const_iterator biter;
	delta_t::const_iterator oiter;
	std::optional<std::pair<laddr_t, test_extent_record_t>> cur;

	iterator(
	  const delta_overlay_t &parent,
	  test_extents_t::const_iterator biter,
	  delta_t::const_iterator oiter)
	  : parent(parent), biter(biter), oiter(oiter) {}

	laddr_t get_bkey() {
	  return biter == parent.extents.end() ? L_ADDR_MAX : biter->first;
	}

	laddr_t get_okey() {
	  return oiter == parent.delta.end() ? L_ADDR_MAX : oiter->first;
	}

	bool is_end() {
	  return oiter == parent.delta.end() && biter == parent.extents.end();
	}

	bool is_valid() {
	  return is_end() ||
	    ((get_okey() < get_bkey()) && (oiter->second)) ||
	    (get_okey() > get_bkey());
	}

	auto get_pair() {
	  assert(is_valid());
	  assert(!is_end());
	  auto okey = get_okey();
	  auto bkey = get_bkey();
	  return (
	    bkey < okey ?
	    std::pair<laddr_t, test_extent_record_t>(*biter) :
	    std::make_pair(okey, *(oiter->second)));
	}

	void adjust() {
	  while (!is_valid()) {
	    if (get_okey() < get_bkey()) {
	      assert(!oiter->second);
	      ++oiter;
	    } else {
	      assert(get_okey() == get_bkey());
	      ++biter;
	    }
	  }
	  assert(is_valid());
	  if (!is_end()) {
	    cur = get_pair();
	  } else {
	    cur = std::nullopt;
	  }
	}

      public:
	iterator(const iterator &) = default;
	iterator(iterator &&) = default;

	iterator &operator++() {
	  assert(is_valid());
	  assert(!is_end());
	  if (get_bkey() < get_okey()) {
	    ++biter;
	  } else {
	    ++oiter;
	  }
	  adjust();
	  return *this;
	}

        bool to_left() {
          assert(is_end() || is_valid());
          do {
            if (biter == parent.extents.begin()
                && oiter == parent.delta.begin()) {
              return false;
            } else if (biter == parent.extents.begin()) {
              --oiter;
            } else if (oiter == parent.delta.begin()) {
              --biter;
            } else {
              auto l_biter = biter;
              auto l_oiter = oiter;
              --l_biter;
              --l_oiter;
              auto l_bkey = l_biter->first;
              auto l_okey = l_oiter->first;
              if (l_bkey > l_okey) {
                biter = l_biter;
              } else { // l_bkey <= l_okey
                oiter = l_oiter;
              }
            }
          } while (!is_valid());
          cur = get_pair();
          return true;
        }

	bool operator==(const iterator &o) const {
	  return o.biter == biter && o.oiter == oiter;
	}
	bool operator!=(const iterator &o) const {
	  return !(*this == o);
	}

	auto operator*() {
	  assert(is_valid());
	  assert(!is_end());
	  return *cur;
	}
	auto operator->() {
	  assert(is_valid());
	  assert(!is_end());
	  return &*cur;
	}
      };

      iterator begin() {
	auto ret = iterator{*this, extents.begin(), delta.begin()};
	ret.adjust();
	return ret;
      }

      iterator end() {
	auto ret = iterator{*this, extents.end(), delta.end()};
	// adjust unnecessary
	return ret;
      }

      iterator lower_bound(laddr_t l) {
	auto ret = iterator{*this, extents.lower_bound(l), delta.lower_bound(l)};
	ret.adjust();
	return ret;
      }

      iterator upper_bound(laddr_t l) {
	auto ret = iterator{*this, extents.upper_bound(l), delta.upper_bound(l)};
	ret.adjust();
	return ret;
      }

      iterator find(laddr_t l) {
	auto ret = lower_bound(l);
	if (ret == end() || ret->first != l) {
	  return end();
	} else {
	  return ret;
	}
      }

      std::optional<iterator> get_left(const iterator &it) {
        iterator left_it(it);
        bool success = left_it.to_left();
        if (success) {
          auto ret = left_it;
          assert(++left_it == it);
          return ret;
        } else {
          assert(begin() == it);
          return std::nullopt;
        }
      }
    };

  private:
    void check_available(
      laddr_t addr, extent_len_t len, const delta_t &delta
    ) const {
      delta_overlay_t overlay(*this, delta);
      auto iter = overlay.lower_bound(addr);
      if (iter != overlay.end()) {
        assert(iter->first >= addr);
        EXPECT_TRUE(iter->first >= addr + len);
      }
      auto maybe_left_it = overlay.get_left(iter);
      if (maybe_left_it.has_value()) {
        auto left_it = *maybe_left_it;
        assert(left_it->first < addr);
        EXPECT_TRUE(left_it->first + left_it->second.desc.len <= addr);
      }
    }

    void check_hint(
      laddr_t hint,
      laddr_t intermediate_hint,
      laddr_t addr,
      extent_len_t len,
      delta_t &delta) const {
      delta_overlay_t overlay(*this, delta);
      auto real_hint = intermediate_hint == L_ADDR_NULL
	? hint : intermediate_hint;
      auto iter = overlay.lower_bound(real_hint);
      laddr_t last = real_hint;
      while (true) {
	if (iter == overlay.end() || iter->first > addr) {
	  EXPECT_EQ(addr, last);
	  break;
	}
	EXPECT_FALSE(iter->first.get_byte_distance<extent_len_t>(last) > len);
	last = (iter->first + iter->second.desc.len).checked_to_laddr();
	++iter;
      }
    }

    std::optional<test_extent_record_t> &populate_delta(
      laddr_t addr, delta_t &delta, const test_extent_desc_t *desc) const {
      auto diter = delta.find(addr);
      if (diter != delta.end())
	return diter->second;

      auto iter = find(addr);
      if (iter == end()) {
	assert(desc);
	auto ret = delta.emplace(
	  std::make_pair(addr, test_extent_record_t{*desc, 0}));
	assert(ret.second);
	return ret.first->second;
      } else {
	auto ret = delta.emplace(*iter);
	assert(ret.second);
	return ret.first->second;
      }
    }
  public:
    delta_overlay_t get_overlay(const delta_t &delta) const {
      return delta_overlay_t{*this, delta};
    }

    void insert(TestBlock &extent, delta_t &delta) const {
      check_available(extent.get_laddr(), extent.get_length(), delta);
      delta[extent.get_laddr()] =
	test_extent_record_t{extent.get_desc(), 1};
    }

    void alloced(
      laddr_t hint,
      TestBlock &extent,
      delta_t &delta,
      laddr_t intermediate_hint = L_ADDR_NULL) const
    {
      check_hint(
	hint,
	intermediate_hint,
	extent.get_laddr(),
	extent.get_length(),
	delta);
      insert(extent, delta);
    }

    bool contains(laddr_t addr, const delta_t &delta) const {
      delta_overlay_t overlay(*this, delta);
      return overlay.find(addr) != overlay.end();
    }

    test_extent_record_t get(laddr_t addr, const delta_t &delta) const {
      delta_overlay_t overlay(*this, delta);
      auto iter = overlay.find(addr);
      assert(iter != overlay.end());
      return iter->second;
    }

    void update(
      laddr_t addr,
      const test_extent_desc_t &desc,
      delta_t &delta) const {
      auto &rec = populate_delta(addr, delta, &desc);
      assert(rec);
      rec->desc = desc;
    }

    int inc_ref(
      laddr_t addr,
      delta_t &delta) const {
      auto &rec = populate_delta(addr, delta, nullptr);
      assert(rec);
      return ++rec->refcount;
    }

    int dec_ref(
      laddr_t addr,
      delta_t &delta) const {
      auto &rec = populate_delta(addr, delta, nullptr);
      assert(rec);
      assert(rec->refcount > 0);
      rec->refcount--;
      if (rec->refcount == 0) {
	delta[addr] = std::nullopt;
	return 0;
      } else {
	return rec->refcount;
      }
    }

    void consume(const delta_t &delta, const uint64_t write_seq = 0) {
      for (const auto &i : delta) {
	if (i.second) {
	  if (laddr_write_seq.find(i.first) == laddr_write_seq.end() ||
	      laddr_write_seq[i.first] <= write_seq) {
	    (*this)[i.first] = *i.second;
	    laddr_write_seq[i.first] = write_seq;
	  }
	} else {
	  erase(i.first);
	}
      }
    }

  } test_mappings;

  struct test_transaction_t {
    TransactionRef t;
    test_extents_t::delta_t mapping_delta;
  };

  void disable_max_extent_size() {
    epm->set_max_extent_size(16777216);
    crimson::common::local_conf().set_val(
      "seastore_max_data_allocation_size", "16777216").get();
  }
  void enable_max_extent_size() {
    epm->set_max_extent_size(8192);
    crimson::common::local_conf().set_val(
      "seastore_max_data_allocation_size", "8192").get();
  }

  test_transaction_t create_transaction() {
    return { create_mutate_transaction(), {} };
  }

  test_transaction_t create_read_test_transaction() {
    return {create_read_transaction(), {} };
  }

  test_transaction_t create_weak_test_transaction() {
    return { create_weak_transaction(), {} };
  }

  TestBlockRef alloc_extent(
    test_transaction_t &t,
    laddr_t addr,
    extent_len_t len,
    char contents) {
    auto extents = with_trans_intr(*(t.t), [&](auto& trans) {
      laddr_hint_t hint;
      hint.addr = addr;
      hint.condition = laddr_conflict_condition_t::all_at_object_content;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      return tm->alloc_data_extents<TestBlock>(trans, hint, len);
    }).unsafe_get();
    assert(extents.size() == 1);
    auto extent = extents.front();
    extent_len_t allocated_len = 0;
    extent->set_contents(contents);
    EXPECT_FALSE(test_mappings.contains(extent->get_laddr(), t.mapping_delta));
    test_mappings.alloced(addr, *extent, t.mapping_delta);
    allocated_len += extent->get_length();
    EXPECT_EQ(len, allocated_len);
    return extent;
  }

  std::vector<TestBlockRef> alloc_extents(
    test_transaction_t &t,
    laddr_t addr,
    extent_len_t len,
    char contents) {
    auto extents = with_trans_intr(*(t.t), [&](auto& trans) {
      laddr_hint_t hint;
      hint.addr = addr;
      hint.condition = laddr_conflict_condition_t::all_at_object_content;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      return tm->alloc_data_extents<TestBlock>(trans, hint, len);
    }).unsafe_get();
    size_t length = 0;
    std::vector<TestBlockRef> exts;
    for (auto &extent : extents) {
      extent->set_contents(contents);
      length += extent->get_length();
      EXPECT_FALSE(test_mappings.contains(extent->get_laddr(), t.mapping_delta));
      test_mappings.alloced(addr, *extent, t.mapping_delta);
      exts.push_back(extent->template cast<TestBlock>());
    }
    EXPECT_EQ(len, length);
    return exts;
  }

  void alloc_extents_deemed_fail(
    test_transaction_t &t,
    laddr_t addr,
    extent_len_t len,
    char contents)
  {
    std::cout << __func__ << std::endl;
    auto fut = with_trans_intr(*(t.t), [&](auto& trans) {
      laddr_hint_t hint;
      hint.addr = addr;
      hint.condition = laddr_conflict_condition_t::all_at_object_content;
      hint.policy = laddr_conflict_policy_t::gen_random;
      hint.block_size = laddr_t::UNIT_SIZE;
      return tm->alloc_data_extents<TestBlock>(trans, hint, len);
    });
    fut.unsafe_wait();
    assert(fut.failed());
    (void)fut.get_exception();
  }

  TestBlockRef alloc_extent(
    test_transaction_t &t,
    laddr_t hint,
    extent_len_t len) {
    return alloc_extent(
      t,
      hint,
      len,
      get_random_contents());
  }

  std::vector<TestBlockRef> alloc_extents(
    test_transaction_t &t,
    laddr_t hint,
    extent_len_t len) {
    return alloc_extents(
      t,
      hint,
      len,
      get_random_contents());
  }

  bool check_usage() {
    return epm->check_usage();
  }

  void replay() {
    EXPECT_TRUE(check_usage());
    restart();
  }

  void check() {
    check_mappings();
    check_usage();
  }

  void check_mappings() {
    auto t = create_weak_test_transaction();
    check_mappings(t);
  }

  TestBlockRef read_pin(
    test_transaction_t &t,
    LBAMapping pin) {
    auto addr = pin.get_intermediate_base();
    auto len = pin.get_intermediate_length();
    ceph_assert(test_mappings.contains(addr, t.mapping_delta));
    ceph_assert(test_mappings.get(addr, t.mapping_delta).desc.len == len);

    auto maybe_indirect_ext = with_trans_intr(*(t.t), [&](auto& trans) {
      return tm->read_pin<TestBlock>(trans, std::move(pin));
    }).unsafe_get();
    auto ext = maybe_indirect_ext.extent;
    EXPECT_EQ(addr, ext->get_laddr());
    return ext;
  }

  TestBlockRef get_extent(
    test_transaction_t &t,
    laddr_t addr,
    extent_len_t len) {
    ceph_assert(test_mappings.contains(addr, t.mapping_delta));
    ceph_assert(test_mappings.get(addr, t.mapping_delta).desc.len == len);

    auto maybe_indirect_ext = with_trans_intr(*(t.t), [&](auto& trans) {
      return tm->read_extent<TestBlock>(trans, addr, len);
    }).unsafe_get();
    auto ext = maybe_indirect_ext.extent;
    EXPECT_EQ(addr, ext->get_laddr());
    return ext;
  }

  TestBlockRef try_get_extent(
    test_transaction_t &t,
    laddr_t addr) {
    ceph_assert(test_mappings.contains(addr, t.mapping_delta));

    using ertr = with_trans_ertr<TransactionManager::read_extent_iertr>;
    auto ext = with_trans_intr(*(t.t), [&](auto& trans) {
      return tm->read_extent<TestBlock>(trans, addr);
    }).safe_then([](auto ret) {
      return ertr::make_ready_future<TestBlockRef>(ret.extent);
    }).handle_error(
      [](const crimson::ct_error::eagain &e) {
	return seastar::make_ready_future<TestBlockRef>();
      },
      [](const crimson::ct_error::enoent &e) {
	return seastar::make_ready_future<TestBlockRef>();
      },
      crimson::ct_error::assert_all(
	"get_extent got invalid error"
      )
    ).get();
    if (t.t->is_conflicted()) {
      return nullptr;
    }
    if (ext) {
      ceph_assert(ext->is_valid());
      EXPECT_EQ(addr, ext->get_laddr());
    }
    return ext;
  }

  TestBlockRef try_get_extent(
    test_transaction_t &t,
    laddr_t addr,
    extent_len_t len) {
    ceph_assert(test_mappings.contains(addr, t.mapping_delta));
    ceph_assert(test_mappings.get(addr, t.mapping_delta).desc.len == len);

    using ertr = with_trans_ertr<TransactionManager::read_extent_iertr>;
    auto ext = with_trans_intr(*(t.t), [&](auto& trans) {
      return tm->read_extent<TestBlock>(trans, addr, len);
    }).safe_then([](auto ret) {
      return ertr::make_ready_future<TestBlockRef>(ret.extent);
    }).handle_error(
      [](const crimson::ct_error::eagain &e) {
	return seastar::make_ready_future<TestBlockRef>();
      },
      [](const crimson::ct_error::enoent &e) {
	return seastar::make_ready_future<TestBlockRef>();
      },
      crimson::ct_error::assert_all(
	"get_extent got invalid error"
      )
    ).get();
    if (t.t->is_conflicted()) {
      return nullptr;
    }
    if (ext) {
      ceph_assert(ext->is_valid());
      EXPECT_EQ(addr, ext->get_laddr());
    }
    return ext;
  }

  TestBlockRef try_read_pin(
    test_transaction_t &t,
    const LBAMapping pin) {
    using ertr = with_trans_ertr<base_iertr>;
    bool indirect = pin.is_indirect();
    auto addr = pin.get_key();
    auto im_addr = pin.get_intermediate_base();
    auto ext = with_trans_intr(*(t.t), [&](auto& trans) {
      return tm->read_pin<TestBlock>(trans, pin);
    }).safe_then([](auto ret) {
      return ertr::make_ready_future<TestBlockRef>(ret.extent);
    }).handle_error(
      [](const crimson::ct_error::eagain &e) {
	return seastar::make_ready_future<TestBlockRef>();
      },
      crimson::ct_error::assert_all(
	"read_pin got invalid error"
      )
    ).get();
    if (ext) {
      if (indirect) {
	EXPECT_EQ(im_addr, ext->get_laddr());
      } else {
	EXPECT_EQ(addr, ext->get_laddr());
      }
    }
    if (t.t->is_conflicted()) {
      return nullptr;
    }
    return ext;
  }

  test_block_mutator_t mutator;
  TestBlockRef mutate_extent(
    test_transaction_t &t,
    TestBlockRef ref) {
    ceph_assert(test_mappings.contains(ref->get_laddr(), t.mapping_delta));
    ceph_assert(
      test_mappings.get(ref->get_laddr(), t.mapping_delta).desc.len ==
      ref->get_length());

    auto ext = tm->get_mutable_extent(*t.t, ref)->cast<TestBlock>();
    EXPECT_EQ(ext->get_laddr(), ref->get_laddr());
    EXPECT_EQ(ext->get_desc(), ref->get_desc());
    mutator.mutate(*ext, gen);

    test_mappings.update(ext->get_laddr(), ext->get_desc(), t.mapping_delta);
    return ext;
  }

  TestBlockRef mutate_addr(
    test_transaction_t &t,
    laddr_t offset,
    size_t length) {
    auto ext = get_extent(t, offset, length);
    mutate_extent(t, ext);
    return ext;
  }

  // mutate_addr() may write what is there already, this always changes the
  // checksum
  void change_addr(
    test_transaction_t &t,
    laddr_t offset,
    size_t length) {
    auto ext = get_extent(t, offset, length);
    auto old_desc = ext->get_desc();
    do {
      ext = mutate_extent(t, ext);
    } while (ext->get_desc() == old_desc);
  }

  LBAMapping get_pin(
    test_transaction_t &t,
    laddr_t offset) {
    ceph_assert(test_mappings.contains(offset, t.mapping_delta));
    auto pin = with_trans_intr(*(t.t), [&](auto& trans) {
      return tm->get_pin(trans, offset);
    }).unsafe_get();
    EXPECT_EQ(offset, pin.get_key());
    return pin;
  }

  LBAMapping clone_pin(
    test_transaction_t &t,
    LBAMapping pos,
    LBAMapping mapping,
    laddr_t offset) {
    auto key = mapping.get_key();
    auto pin = with_trans_intr(*(t.t), [&](auto &trans) {
      auto len = mapping.get_length();
      return tm->clone_pin(
	trans,
	std::move(pos),
	std::move(mapping),
	offset,
	0,
	len,
	true);
    }).unsafe_get().cloned_mapping;
    EXPECT_EQ(offset, pin.get_key());
    EXPECT_EQ(key, pin.get_intermediate_key());
    EXPECT_EQ(key, pin.get_intermediate_base());
    test_mappings.inc_ref(pin.get_intermediate_key(), t.mapping_delta);
    return pin;
  }

  LBAMapping get_end(test_transaction_t &t) {
    return LBAMapping::create_direct(with_trans_intr(*(t.t), [&](auto &trans) {
      return lba_manager->get_end_mapping(trans);
    }).unsafe_get());
  }

  std::optional<LBAMapping> try_get_pin(
    test_transaction_t &t,
    laddr_t offset) {
    ceph_assert(test_mappings.contains(offset, t.mapping_delta));
    using ertr = with_trans_ertr<TransactionManager::get_pin_iertr>;
    using ret = ertr::future<std::optional<LBAMapping>>;
    auto pin = with_trans_intr(*(t.t), [&](auto& trans) {
      return tm->get_pin(trans, offset);
    }).safe_then([](auto pin) -> ret {
      return ertr::make_ready_future<std::optional<LBAMapping>>(std::move(pin));
    }).handle_error(
      [](const crimson::ct_error::eagain &e) {
	return seastar::make_ready_future<std::optional<LBAMapping>>();
      },
      [](const crimson::ct_error::enoent &e) {
	return seastar::make_ready_future<std::optional<LBAMapping>>();
      },
      crimson::ct_error::assert_all(
	"get_extent got invalid error"
      )
    ).get();
    // another transaction may have committed before this thread went on
    if (t.t->is_conflicted()) {
      return std::nullopt;
    }
    if (pin) {
      EXPECT_EQ(offset, pin->get_key());
    }
    return pin;
  }

  void remove(test_transaction_t &t, laddr_t offset) {
    ceph_assert(test_mappings.contains(offset, t.mapping_delta));
    ceph_assert(test_mappings.get(offset, t.mapping_delta).refcount > 0);

    auto refcnt = with_trans_intr(*(t.t), [&](auto& trans) {
      return tm->remove(trans, offset);
    }).unsafe_get();
    auto check_refcnt = test_mappings.dec_ref(offset, t.mapping_delta);
    EXPECT_EQ(refcnt, check_refcnt);
    if (refcnt == 0)
      logger().debug("dec_ref: {} at refcount 0", offset);
  }

  JournalTrimmer &get_journal_trimmer() {
    return *epm->background_process.trimmer;
  }

  // Updates the backref tree like the trimmer does, in a transaction that is
  // not committed. It aborts if one of the previous transactions has taken space
  // that was in use, which check_usage() doesn't see.
  void check_backrefs() {
    auto t = tm->create_transaction(
      Transaction::src_t::TRIM_ALLOC,
      "test_check_backrefs",
      CACHE_HINT_NOCACHE);
    std::ignore = with_trans_intr(*t, [&](auto& trans) {
      return tm->get_backref_manager()->merge_cached_backrefs(
	trans,
	get_journal_trimmer().get_journal_head(),
	std::numeric_limits<uint64_t>::max());
    }).unsafe_get();
  }

  segment_seq_t get_segment_seq(paddr_t paddr) {
    auto &cleaner = static_cast<SegmentCleaner&>(
      *epm->background_process.main_cleaner);
    return cleaner.get_seg_info(
      paddr.as_seg_paddr().get_segment_id()).seq;
  }

  // Moves the mapping at src to dst like move_region() does. next is the
  // mapping after dst.
  void move_extent(
    test_transaction_t &t,
    laddr_t src,
    laddr_t dst,
    laddr_t next) {
    auto src_pin = get_pin(t, src);
    auto next_pin = get_pin(t, next);
    auto ret = with_trans_intr(*(t.t), [&](auto& trans) {
      return tm->relocate_logical_extent(trans, src_pin, dst
      ).si_then([this, &trans, &src_pin, &next_pin, dst](auto extent) {
	EXPECT_EQ(extent->get_laddr(), dst);
	return lba_manager->move_direct_mapping(
	  trans,
	  src_pin.get_effective_cursor_ref(),
	  dst,
	  next_pin.get_effective_cursor_ref(),
	  *extent);
      });
    }).unsafe_get();
    EXPECT_EQ(ret.dest->get_laddr(), next);

    auto record = test_mappings.get(src, t.mapping_delta);
    t.mapping_delta[src] = std::nullopt;
    t.mapping_delta[dst] = record;
  }

  // Rewrites stable extents like the cleaner does
  void rewrite_extents(
    std::vector<CachedExtentRef> extents,
    Transaction::src_t src = Transaction::src_t::CLEANER_MAIN) {
    auto t = tm->create_transaction(
      src,
      "test_rewrite_extents",
      CACHE_HINT_NOCACHE);
    with_trans_intr(*t, [&](auto& trans) {
      return tm->rewrite_extents(
	trans,
	extents,
	MIN_REWRITE_GENERATION,
	PLACEMENT_HINT_NULL,
	seastar::lowres_system_clock::now()
      ).si_then([this, &trans] {
	return tm->submit_transaction_direct(trans);
      });
    }).unsafe_get();
  }

  void rewrite_extent(
    laddr_t addr,
    extent_len_t len,
    Transaction::src_t src = Transaction::src_t::CLEANER_MAIN) {
    std::vector<CachedExtentRef> extents;
    {
      auto t = create_read_test_transaction();
      extents.emplace_back(get_extent(t, addr, len));
    }
    rewrite_extents(std::move(extents), src);
  }

  // Rewrites an extent like the cleaner does, but leaves the transaction open
  TransactionRef start_rewrite(
    laddr_t addr,
    extent_len_t len,
    Transaction::src_t src = Transaction::src_t::CLEANER_MAIN) {
    std::vector<CachedExtentRef> extents;
    {
      auto t = create_read_test_transaction();
      extents.emplace_back(get_extent(t, addr, len));
    }
    auto t = tm->create_transaction(
      src,
      "test_start_rewrite",
      CACHE_HINT_NOCACHE);
    with_trans_intr(*t, [&](auto& trans) {
      return tm->rewrite_extents(
	trans,
	extents,
	MIN_REWRITE_GENERATION,
	PLACEMENT_HINT_NULL,
	seastar::lowres_system_clock::now());
    }).unsafe_get();
    return t;
  }

  // Changes the LBA tree like submit_transaction() does, before it waits for
  // its turn to commit
  void update_lba_mappings(Transaction &t) {
    auto extents = t.get_valid_pre_alloc_list();
    with_trans_intr(t, [&](auto& trans) {
      return tm->update_lba_mappings(trans, extents);
    }).unsafe_get();
  }

  // Gives the extent at addr, which is on the cold tier, a copy on the hot tier
  // like ExtentPromoter does
  void promote_extent(laddr_t addr, extent_len_t len) {
    CachedExtentRef extent;
    {
      auto t = create_read_test_transaction();
      extent = get_extent(t, addr, len);
    }
    cache->get_extent_pinboard()->remove(*extent);
    extent->set_pin_state(extent_pin_state_t::Promoting);
    auto t = tm->create_transaction(
      Transaction::src_t::PROMOTE,
      "test_promote_extent",
      CACHE_HINT_NOCACHE);
    with_trans_intr(*t, [&](auto& trans) {
      trans.add_to_read_set(extent);
      return tm->promote_extent(trans, extent
      ).si_then([this, &trans] {
	return tm->submit_transaction_direct(trans);
      });
    }).unsafe_get();
    expect_promoted(addr);
  }

  using demote_kind_t = TransactionManager::demote_kind_t;
  using demote_region_res_t = TransactionManager::demote_region_res_t;

  // Moves extents of the object at addr to the cold tier in one transaction,
  // like LogicalBucket::demote() does
  demote_region_res_t demote_region(laddr_t addr) {
    demote_region_res_t ret;
    auto t = tm->create_transaction(
      Transaction::src_t::DEMOTE,
      "test_demote_region",
      CACHE_HINT_NOCACHE);
    with_trans_intr(*t, [&](auto& trans) {
      return tm->demote_region(
	trans,
	// the root meta block has the same prefix as the first object
	std::max(addr.get_object_prefix(), get_laddr_hint(0)),
	std::numeric_limits<std::size_t>::max(),
	demote_kind_t::ANY
      ).si_then([this, &trans, &ret](auto res) {
	ret = res;
	return tm->submit_transaction_direct(trans);
      });
    }).unsafe_get();
    return ret;
  }

  // Allocates extents in one object and moves them to the cold tier
  void alloc_cold_extents(
    const std::vector<laddr_t> &addrs, extent_len_t len) {
    {
      auto t = create_transaction();
      for (auto &addr : addrs) {
	alloc_extent(t, addr, len);
      }
      submit_transaction(std::move(t));
    }
    auto res = demote_region(addrs.front());
    EXPECT_EQ(res.evicted_size, len * addrs.size());
    EXPECT_TRUE(res.complete);
  }

  void expect_promoted(laddr_t addr) {
    auto t = create_read_test_transaction();
    expect_promoted(t, addr);
  }

  void expect_promoted(test_transaction_t &t, laddr_t addr) {
    auto pin = get_pin(t, addr);
    EXPECT_FALSE(tm->is_cold_device(pin.get_val().get_device_id()));
    ASSERT_TRUE(pin.has_shadow_val());
    EXPECT_TRUE(tm->is_cold_device(pin.get_shadow_val().get_device_id()));
  }

  void expect_cold(test_transaction_t &t, laddr_t addr) {
    auto pin = get_pin(t, addr);
    EXPECT_TRUE(tm->is_cold_device(pin.get_val().get_device_id()));
    EXPECT_FALSE(pin.has_shadow_val());
  }

  paddr_t get_mapping_paddr(test_transaction_t &t, laddr_t addr) {
    return get_pin(t, addr).get_val();
  }

  // Allocates an extent whose pieces all have different contents
  void alloc_extent_of_pieces(
    laddr_t addr, extent_len_t piece_size, unsigned num_pieces) {
    auto t = create_transaction();
    auto extent = alloc_extent(t, addr, piece_size * num_pieces);
    for (unsigned i = 0; i < num_pieces; ++i) {
      extent->set_contents('a' + i, i * piece_size, piece_size);
    }
    test_mappings.update(addr, extent->get_desc(), t.mapping_delta);
    submit_transaction(std::move(t));
  }

  // A rewrite has split that extent into its pieces
  void expect_split_into_pieces(
    laddr_t addr, extent_len_t piece_size, unsigned num_pieces) {
    test_mappings.erase(addr);
    for (unsigned i = 0; i < num_pieces; ++i) {
      std::string contents(piece_size, static_cast<char>('a' + i));
      auto piece_addr = (addr + i * piece_size).checked_to_laddr();
      test_mappings[piece_addr] = test_extent_record_t{
	test_extent_desc_t{
	  piece_size,
	  ceph_crc32c(
	    1,
	    reinterpret_cast<const unsigned char*>(contents.data()),
	    contents.size())},
	1};
      auto t = create_read_test_transaction();
      auto piece = get_extent(t, piece_addr, piece_size);
      EXPECT_EQ(piece->get_desc(), test_mappings[piece_addr].desc);
    }
  }

  // The LBA leaf that has the mapping at addr
  lba::LBALeafNodeRef get_lba_leaf(test_transaction_t &t, laddr_t addr) {
    return get_pin(t, addr).direct_cursor->parent;
  }

  void check_mappings(test_transaction_t &t) {
    auto overlay = test_mappings.get_overlay(t.mapping_delta);
    for (const auto &i: overlay) {
      logger().debug("check_mappings: {}->{}", i.first, i.second);
      auto ext = get_extent(t, i.first, i.second.desc.len);
      assert(i.second == ext->get_desc());
    }
    with_trans_intr(
      *t.t,
      [this, &overlay](auto &t) {
	return lba_manager->scan_mappings(
	  t,
	  get_laddr_hint(0),
	  L_ADDR_MAX,
	  [iter=overlay.begin(), &overlay](auto l, auto p, auto s, auto len) mutable {
	    EXPECT_NE(iter, overlay.end());
	    logger().debug(
	      "check_mappings: scan {}",
	      l);
	    EXPECT_EQ(l, iter->first);
	    ++iter;
	  });
      }).unsafe_get();
    (void)with_trans_intr(
      *t.t,
      [=, this](auto &t) {
	return lba_manager->check_child_trackers(t);
      }).unsafe_get();
  }

  std::optional<LBAMapping> refresh_lba_mapping(
    test_transaction_t &t, LBAMapping mapping)
  {
    std::optional<LBAMapping> pin = with_trans_intr(
      *t.t,
      [mapping=std::move(mapping)](auto &t) mutable {
        return mapping.refresh().si_then([](auto m) {
          return std::make_optional<LBAMapping>(std::move(m));
        });
      }
    ).handle_error(crimson::ct_error::eagain::handle([] {
      return base_iertr::make_ready_future<
	std::optional<LBAMapping>>();
    }), crimson::ct_error::pass_further_all{}).unsafe_get();
    if (t.t->is_conflicted()) {
      return std::nullopt;
    }
    return pin;
  }

  bool try_submit_transaction(test_transaction_t t) {
    using ertr = with_trans_ertr<TransactionManager::submit_transaction_iertr>;
    using ret = ertr::future<bool>;
    uint64_t write_seq = 0;
    bool success = submit_transaction_fut_with_seq(*t.t
    ).safe_then([&write_seq](auto seq) -> ret {
      write_seq = seq;
      return ertr::make_ready_future<bool>(true);
    }).handle_error(
      [](const crimson::ct_error::eagain &e) {
	return seastar::make_ready_future<bool>(false);
      },
      crimson::ct_error::assert_all(
	"try_submit_transaction hit invalid error"
      )
    ).then([this](auto ret) {
      return epm->run_background_work_until_halt(
      ).then([ret] { return ret; });
    }).get();

    if (success) {
      test_mappings.consume(t.mapping_delta, write_seq);
    }

    return success;
  }

  void submit_transaction(test_transaction_t &&t) {
    bool success = try_submit_transaction(std::move(t));
    EXPECT_TRUE(success);
  }

  void submit_transaction_expect_conflict(test_transaction_t &&t) {
    bool success = try_submit_transaction(std::move(t));
    EXPECT_FALSE(success);
  }

  auto allocate_sequentially(const size_t size, const int num, bool run_clean = true) {
    return repeat_eagain([this, size, num] {
      return seastar::do_with(
	create_transaction(),
	[this, size, num](auto &t) {
	  return with_trans_intr(
	    *t.t,
	    [&t, this, size, num](auto &) {
	      return trans_intr::do_for_each(
		boost::make_counting_iterator(0),
		boost::make_counting_iterator(num),
		[&t, this, size](auto) {
		  laddr_hint_t hint;
		  hint.addr = L_ADDR_MIN;
		  hint.condition = laddr_conflict_condition_t::all_at_object_content;
		  hint.policy = laddr_conflict_policy_t::gen_random;
		  hint.block_size = laddr_t::UNIT_SIZE;
		  return tm->alloc_data_extents<TestBlock>(
		    *(t.t), hint, size
		  ).si_then([&t, this, size](auto extents) {
		    extent_len_t length = 0;
		    for (auto &extent : extents) {
		      extent->set_contents(get_random_contents());
		      EXPECT_FALSE(
			test_mappings.contains(extent->get_laddr(), t.mapping_delta));
		      test_mappings.alloced(
			extent->get_laddr(), *extent, t.mapping_delta);
		      length += extent->get_length();
		    }
		    EXPECT_EQ(size, length);
		    return seastar::now();
		  });
		}).si_then([&t, this] {
		  return tm->submit_transaction(*t.t);
		});
	    }).safe_then([&t, this] {
	      test_mappings.consume(t.mapping_delta);
	    });
	});
    }).safe_then([this, run_clean]() {
      if (run_clean) {
        return epm->run_background_work_until_halt();
      } else {
        return epm->background_process.trimmer->trim(false);
      }
    }).handle_error(
      crimson::ct_error::assert_all(
	"Invalid error in SeaStore::list_collections"
      )
    );
  }

  void test_parallel_extent_read() {
    constexpr size_t TOTAL = 4<<20;
    constexpr size_t BSIZE = 4<<10;
    constexpr size_t BLOCKS = TOTAL / BSIZE;
    run_async([this] {
      for (unsigned i = 0; i < BLOCKS; ++i) {
	auto t = create_transaction();
	auto extent = alloc_extent(
	  t,
	  get_laddr_hint(i * BSIZE),
	  BSIZE);
	ASSERT_EQ(get_laddr_hint(i * BSIZE), extent->get_laddr());
	submit_transaction(std::move(t));
      }

      seastar::do_with(
	create_read_test_transaction(),
	[this](auto &t) {
	return with_trans_intr(*(t.t), [this](auto &t) {
	  return trans_intr::parallel_for_each(
	    boost::make_counting_iterator(0lu),
	    boost::make_counting_iterator(BLOCKS),
	    [this, &t](auto i) {
	    return tm->read_extent<TestBlock>(t, get_laddr_hint(i * BSIZE), BSIZE
	    ).si_then([](auto) {
	      return seastar::now();
	    });
	  });
	});
      }).unsafe_get();
    });
  }

  void test_random_writes_concurrent() {
    constexpr unsigned WRITE_STREAMS = 256;

    constexpr size_t TOTAL = 4<<20;
    constexpr size_t BSIZE = 4<<10;
    constexpr size_t BLOCKS = TOTAL / BSIZE;
    run_async([this] {
      std::for_each(
        boost::make_counting_iterator(0u),
        boost::make_counting_iterator(WRITE_STREAMS),
        [&](auto idx) {
          for (unsigned i = idx; i < BLOCKS; i += WRITE_STREAMS) {
            while (true) {
              auto t = create_transaction();
              auto extent = alloc_extent(
                t,
                get_laddr_hint(i * BSIZE),
                BSIZE);
              ASSERT_EQ(get_laddr_hint(i * BSIZE), extent->get_laddr());
              if (try_submit_transaction(std::move(t)))
                break;
            }
          }
        });

      int writes = 0;
      unsigned failures = 0;
      seastar::parallel_for_each(
        boost::make_counting_iterator(0u),
        boost::make_counting_iterator(WRITE_STREAMS),
        [&](auto) {
          return seastar::async([&] {
            while (writes < 300) {
              auto t = create_transaction();
              auto ext = try_get_extent(
                t,
                get_random_laddr(BSIZE, TOTAL),
                BSIZE);
              if (!ext){
                failures++;
                continue;
              }
              auto mut = mutate_extent(t, ext);
              auto success = try_submit_transaction(std::move(t));
              writes += success;
              failures += !success;
            }
          });
        }).get();
      replay();
      logger().info("random_writes_concurrent: checking");
      check();
      logger().info(
        "random_writes_concurrent: {} suceeded, {} failed",
        writes,
        failures
      );
    });
  }

  void test_evict() {
    // only support segmented backend currently
    ASSERT_EQ(epm->get_main_backend_type(), backend_type_t::SEGMENTED);
    ASSERT_TRUE(epm->background_process.has_cold_tier());
    constexpr size_t device_size =
      segment_manager::DEFAULT_TEST_EPHEMERAL.size;
    constexpr size_t block_size =
      segment_manager::DEFAULT_TEST_EPHEMERAL.block_size;
    constexpr size_t segment_size =
      segment_manager::DEFAULT_TEST_EPHEMERAL.segment_size;
    ASSERT_GE(segment_size, block_size * 20);

    run_async([this] {
      // indicates there is no available segments to reclaim
      double stop_ratio = (double)segment_size / (double)device_size / 2;
      // 1 segment
      double default_ratio = stop_ratio * 2;
      // 1.25 segment
      double fast_ratio = stop_ratio * 2.5;

      epm->background_process
        .eviction_state
        .init(stop_ratio, default_ratio, fast_ratio, epm->hot_tier_generations);

      // these variables are described in
      // EPM::BackgroundProcess::eviction_state_t::maybe_update_eviction_mode
      size_t ratio_A_size = segment_size / 2 - block_size * 10;
      size_t ratio_B_size = segment_size / 2 + block_size * 10;
      size_t ratio_C_size = segment_size + block_size;
      size_t ratio_D_size = segment_size * 1.25 + block_size;

      auto run_until = [this](size_t size) -> seastar::future<> {
        return seastar::repeat([this, size] {
          size_t current_size = epm->background_process
                                    .main_cleaner->get_stat().data_stored;
          if (current_size >= size) {
            return seastar::futurize_invoke([] {
              return seastar::stop_iteration::yes;
            });
          } else {
            int num = (size - current_size) / block_size;
            return seastar::do_for_each(
              boost::make_counting_iterator(0),
              boost::make_counting_iterator(num),
              [this](auto) {
	        // don't start background process to test the behavior
                // of generation changes during alloc new extents
                return allocate_sequentially(block_size, 1, false);
              }).then([] {
                return seastar::stop_iteration::no;
              });
          }
        });
      };

      std::vector<extent_types_t> all_extent_types{
        extent_types_t::ROOT,
        extent_types_t::LADDR_INTERNAL,
        extent_types_t::LADDR_LEAF,
	extent_types_t::ROOT_META,
        extent_types_t::OMAP_INNER,
        extent_types_t::OMAP_LEAF,
        extent_types_t::ONODE_BLOCK_STAGED,
        extent_types_t::COLL_BLOCK,
        extent_types_t::OBJECT_DATA_BLOCK,
        extent_types_t::TEST_BLOCK,
        extent_types_t::TEST_BLOCK_PHYSICAL,
        extent_types_t::BACKREF_INTERNAL,
        extent_types_t::BACKREF_LEAF,
	extent_types_t::LOG_NODE
      };
      // exclude DINK_LADDR_LEAF, ALLOC_INFO, JOURNAL_TAIL
      assert(all_extent_types.size() == EXTENT_TYPES_MAX - 3);

      std::vector<rewrite_gen_t> all_generations;
      for (auto i = INIT_GENERATION; i <= epm->dynamic_max_rewrite_generation; i++) {
        all_generations.push_back(i);
      }

      // input target-generation -> expected generation after the adjustment
      using generation_mapping_t = std::map<rewrite_gen_t, rewrite_gen_t>;
      std::map<extent_types_t, generation_mapping_t> expected_generations;

      // this loop should be consistent with EPM::adjust_generation
      for (auto t : all_extent_types) {
        assert(is_real_type(t));
        expected_generations[t] = {};
        if (is_root_type(t) || is_lba_backref_node(t)) {
          for (auto gen : all_generations) {
            expected_generations[t][gen] = INLINE_GENERATION;
          }
        } else {
	  if (get_extent_category(t) == data_category_t::METADATA) {
	    expected_generations[t][INIT_GENERATION] = INLINE_GENERATION;
	  } else {
	    expected_generations[t][INIT_GENERATION] = OOL_GENERATION;
	  }

          for (auto i = INIT_GENERATION + 1; i <= epm->dynamic_max_rewrite_generation; i++) {
	    expected_generations[t][i] = i;
          }
        }
      }

      auto update_data_gen_mapping = [&](std::function<rewrite_gen_t(rewrite_gen_t)> func) {
        for (auto t : all_extent_types) {
          if (is_root_type(t) || is_lba_backref_node(t)) {
            continue;
          }
          for (auto i = INIT_GENERATION + 1; i <= epm->dynamic_max_rewrite_generation; i++) {
            expected_generations[t][i] = func(i);
          }
        }
        // since background process didn't start in allocate_sequentially
        // we update eviction mode manually.
        epm->background_process.maybe_update_eviction_mode();
      };

      auto test_gen = [&](const char *caller) {
        for (auto t : all_extent_types) {
          for (auto gen : all_generations) {
            auto epm_gen = epm->adjust_generation(
              get_extent_category(t),
              t,
              placement_hint_t::HOT,
              gen,
	      write_policy_t::WRITE_BACK,
	      false);
            if (expected_generations[t][gen] != epm_gen) {
              logger().error("caller: {}, extent type: {}, input generation: {}, "
			     "expected generation : {}, adjust result from EPM: {}",
			     caller, t, gen, expected_generations[t][gen], epm_gen);
            }
            EXPECT_EQ(expected_generations[t][gen], epm_gen);
          }
        }
      };

      // verify that no data should go to the cold tier
      update_data_gen_mapping([this](rewrite_gen_t gen) -> rewrite_gen_t {
        if (gen == epm->hot_tier_generations) {
          return epm->hot_tier_generations - 1;
        } else {
          return gen;
        }
      });
      test_gen("init");

      run_until(ratio_A_size).get();
      EXPECT_TRUE(epm->background_process.eviction_state.is_stop_mode());
      test_gen("exceed ratio A");
      epm->run_background_work_until_halt().get();

      run_until(ratio_B_size).get();
      EXPECT_TRUE(epm->background_process.eviction_state.is_stop_mode());
      test_gen("exceed ratio B");
      epm->run_background_work_until_halt().get();

      // verify that data may go to the cold tier
      run_until(ratio_C_size).get();
      update_data_gen_mapping([](rewrite_gen_t gen) { return gen; });
      EXPECT_TRUE(epm->background_process.eviction_state.is_default_mode());
      test_gen("exceed ratio C");
      epm->run_background_work_until_halt().get();

      // verify that data must go to the cold tier
      run_until(ratio_D_size).get();
      update_data_gen_mapping([this](rewrite_gen_t gen) {
        if (gen >= MIN_REWRITE_GENERATION && gen < epm->hot_tier_generations) {
          return epm->hot_tier_generations;
        } else {
          return gen;
        }
      });
      EXPECT_TRUE(epm->background_process.eviction_state.is_fast_mode());
      test_gen("exceed ratio D");

      auto main_size = epm->background_process.main_cleaner->get_stat().data_stored;
      auto cold_size = epm->background_process.cold_cleaner->get_stat().data_stored;
      EXPECT_EQ(cold_size, 0);
      epm->run_background_work_until_halt().get();
      auto new_main_size = epm->background_process.main_cleaner->get_stat().data_stored;
      auto new_cold_size = epm->background_process.cold_cleaner->get_stat().data_stored;
      EXPECT_GE(main_size, new_main_size);
      EXPECT_NE(new_cold_size, 0);

      update_data_gen_mapping([](rewrite_gen_t gen) { return gen; });
      EXPECT_TRUE(epm->background_process.eviction_state.is_default_mode());
      test_gen("finish evict");
    });
  }

  using remap_entry_t = TransactionManager::remap_entry_t;
  std::optional<LBAMapping> remap_pin(
    test_transaction_t &t,
    LBAMapping &&opin,
    extent_len_t new_offset,
    extent_len_t new_len) {
    if (t.t->is_conflicted()) {
      return std::nullopt;
    }
    auto o_laddr = opin.get_key();
    bool indirect_opin = opin.is_indirect();
    auto data_laddr = opin.get_intermediate_base();
    auto pin = with_trans_intr(*(t.t), [&](auto& trans) {
      return tm->remap_pin<TestBlock>(
        trans, std::move(opin), std::array{
          remap_entry_t(new_offset, new_len)}
      ).si_then([](auto ret) {
        return base_iertr::make_ready_future<
	  std::optional<LBAMapping>>(std::move(ret[0]));
      });
    }).handle_error(crimson::ct_error::eagain::handle([] {
      return base_iertr::make_ready_future<
	std::optional<LBAMapping>>();
    }), crimson::ct_error::pass_further_all{}).unsafe_get();
    if (t.t->is_conflicted()) {
      return {};
    }
    if (indirect_opin) {
      test_mappings.inc_ref(data_laddr, t.mapping_delta);
    } else {
      test_mappings.dec_ref(data_laddr, t.mapping_delta);
      EXPECT_FALSE(test_mappings.contains(data_laddr, t.mapping_delta));
    }
    EXPECT_TRUE(pin);
    EXPECT_EQ(pin->get_length(), new_len);
    EXPECT_EQ(pin->get_key(), o_laddr + new_offset);

    auto extent = try_read_pin(t, *pin);
    if (extent) {
      if (!pin->is_indirect()) {
	test_mappings.alloced(pin->get_key(), *extent, t.mapping_delta);
	EXPECT_TRUE(extent->is_exist_clean());
      } else {
	EXPECT_TRUE(extent->is_stable_ready());
      }
    } else {
      ceph_assert(t.t->is_conflicted());
      return {};
    }
    return pin;
  }

  struct overwrite_pin_ret_bare_t {
    std::optional<LBAMapping> lpin;
    TestBlockRef extent;
    std::optional<LBAMapping> rpin;
  };

  using _overwrite_pin_iertr = TransactionManager::get_pin_iertr;
  using _overwrite_pin_ret = _overwrite_pin_iertr::future<overwrite_pin_ret_bare_t>;
  _overwrite_pin_ret _overwrite_pin(
    Transaction &t,
    LBAMapping &&opin,
    extent_len_t new_offset,
    extent_len_t new_len,
    ceph::bufferlist &bl) {
    auto o_laddr = opin.get_key();
    auto o_len = opin.get_length();
    if (new_offset != 0 && o_len != new_offset + new_len) {
      return tm->remap_pin<TestBlock, 2>(
        t,
        std::move(opin),
        std::array{
          remap_entry_t(
            0,
            new_offset),
          remap_entry_t(
            new_offset + new_len,
            o_len - new_offset - new_len)
        }
      ).si_then([this, new_offset, new_len, o_laddr, &t, &bl](auto ret) {
        return tm->alloc_data_extents<TestBlock>(
	  t,
	  laddr_hint_t::create_as_fixed(
	    (o_laddr + new_offset).checked_to_laddr()),
	  new_len
        ).si_then([this, ret = std::move(ret), new_len,
                   new_offset, o_laddr, &t, &bl](auto extents) mutable {
	  assert(extents.size() == 1);
	  auto ext = extents.front();
          ceph_assert(ret.size() == 2);
          auto iter = bl.cbegin();
          iter.copy(new_len, ext->get_bptr().c_str());
          auto r_laddr = (o_laddr + new_offset + new_len).checked_to_laddr();
          // old pins expired after alloc new extent, need to get it.
          return tm->get_pin(t, o_laddr
          ).si_then([this, &t, ext = std::move(ext), r_laddr](auto lpin) mutable {
            return tm->get_pin(t, r_laddr
            ).si_then([lpin = std::move(lpin), ext = std::move(ext)]
            (auto rpin) mutable {
              return _overwrite_pin_iertr::make_ready_future<overwrite_pin_ret_bare_t>(
		std::move(lpin), std::move(ext), std::move(rpin));
            });
          });
        }).handle_error_interruptible(
	  crimson::ct_error::enospc::assert_failure("unexpected enospc"),
	  crimson::ct_error::pass_further_all{}
	);
      });
    } else if (new_offset == 0 && o_len != new_offset + new_len) {
      return tm->remap_pin<TestBlock, 1>(
        t,
        std::move(opin),
        std::array{
          remap_entry_t(
            new_offset + new_len,
            o_len - new_offset - new_len)
        }
      ).si_then([this, new_offset, new_len, o_laddr, &t, &bl](auto ret) {
        return tm->alloc_data_extents<TestBlock>(
	  t,
	  laddr_hint_t::create_as_fixed(
	    (o_laddr + new_offset).checked_to_laddr()),
	  new_len
        ).si_then([this, ret = std::move(ret), new_offset, new_len,
                   o_laddr, &t, &bl](auto extents) mutable {
	  assert(extents.size() == 1);
	  auto ext = extents.front();
          ceph_assert(ret.size() == 1);
          auto iter = bl.cbegin();
          iter.copy(new_len, ext->get_bptr().c_str());
          auto r_laddr = (o_laddr + new_offset + new_len).checked_to_laddr();
          return tm->get_pin(t, r_laddr
          ).si_then([ext = std::move(ext)](auto rpin) mutable {
            return _overwrite_pin_iertr::make_ready_future<overwrite_pin_ret_bare_t>(
	      std::nullopt, std::move(ext), std::move(rpin));
          });
        });
      }).handle_error_interruptible(
	crimson::ct_error::enospc::assert_failure("unexpected enospc"),
	crimson::ct_error::pass_further_all{}
      );
    } else if (new_offset != 0 && o_len == new_offset + new_len) {
      return tm->remap_pin<TestBlock, 1>(
        t,
        std::move(opin),
        std::array{
          remap_entry_t(
            0,
            new_offset)
        }
      ).si_then([this, new_offset, new_len, o_laddr, &t, &bl](auto ret) {
        return tm->alloc_data_extents<TestBlock>(
	  t,
	  laddr_hint_t::create_as_fixed(
	    (o_laddr + new_offset).checked_to_laddr()),
	  new_len
        ).si_then([this, ret = std::move(ret), new_len, o_laddr, &t, &bl]
          (auto extents) mutable {
	  assert(extents.size() == 1);
	  auto ext = extents.front();
          ceph_assert(ret.size() == 1);
          auto iter = bl.cbegin();
          iter.copy(new_len, ext->get_bptr().c_str());
          return tm->get_pin(t, o_laddr
          ).si_then([ext = std::move(ext)](auto lpin) mutable {
            return _overwrite_pin_iertr::make_ready_future<overwrite_pin_ret_bare_t>(
	      std::move(lpin), std::move(ext), std::nullopt);
          });
        });
      }).handle_error_interruptible(
	crimson::ct_error::enospc::assert_failure("unexpected enospc"),
	crimson::ct_error::pass_further_all{}
      );
    } else {
      ceph_abort("impossible");
        return _overwrite_pin_iertr::make_ready_future<overwrite_pin_ret_bare_t>();
    }
  }

  overwrite_pin_ret_bare_t overwrite_pin(
    test_transaction_t &t,
    LBAMapping &&opin,
    extent_len_t new_offset,
    extent_len_t new_len,
    ceph::bufferlist &bl) {
    if (t.t->is_conflicted()) {
      return {};
    }
    auto o_laddr = opin.get_key();
    auto o_paddr = opin.get_val();
    auto o_len = opin.get_length();
    auto res = with_trans_intr(*(t.t), [&](auto& trans) {
      return _overwrite_pin(
        trans, std::move(opin), new_offset, new_len, bl);
    }).handle_error(crimson::ct_error::eagain::handle([] {
      return _overwrite_pin_iertr::make_ready_future<overwrite_pin_ret_bare_t>();
    }), crimson::ct_error::pass_further_all{}).unsafe_get();
    if (t.t->is_conflicted()) {
      return {};
    }
    test_mappings.dec_ref(o_laddr, t.mapping_delta);
    EXPECT_FALSE(test_mappings.contains(o_laddr, t.mapping_delta));
    auto &[lpin, ext, rpin] = res;

    EXPECT_TRUE(ext);
    EXPECT_TRUE(lpin || rpin);
    EXPECT_TRUE(o_len > ext->get_length());
    if (lpin) {
      EXPECT_EQ(lpin->get_key(), o_laddr);
      EXPECT_EQ(lpin->get_val(), o_paddr);
      EXPECT_EQ(lpin->get_length(), new_offset);
      auto lext = try_read_pin(t, *lpin);
      if (lext) {
        test_mappings.alloced(lpin->get_key(), *lext, t.mapping_delta);
        EXPECT_TRUE(lext->is_exist_clean());
      } else {
        ceph_assert(t.t->is_conflicted());
	return {};
      }
    }
    EXPECT_EQ(ext->get_laddr(), o_laddr + new_offset);
    EXPECT_EQ(ext->get_length(), new_len);
    test_mappings.alloced(ext->get_laddr(), *ext, t.mapping_delta);
    if (rpin) {
      EXPECT_EQ(rpin->get_key(), o_laddr + new_offset + new_len);
      EXPECT_EQ(rpin->get_val(), o_paddr.add_offset(new_offset)
        .add_offset(new_len));
      EXPECT_EQ(rpin->get_length(), o_len - new_offset - new_len);
      auto rext = try_read_pin(t, *rpin);
      if (rext) {
        test_mappings.alloced(rpin->get_key(), *rext, t.mapping_delta);
        EXPECT_TRUE(rext->is_exist_clean());
      } else {
        ceph_assert(t.t->is_conflicted());
	return {};
      }
    }
    return res;
  }

  void test_remap_pin() {
    run_async([this] {
      disable_max_extent_size();
      laddr_t l_offset = get_laddr_hint(32 << 10);
      size_t l_len = 32 << 10;
      laddr_t r_offset = get_laddr_hint(64 << 10);
      size_t r_len = 32 << 10;
      {
	auto t = create_transaction();
	auto lext = alloc_extent(t, l_offset, l_len);
        lext->set_contents('l', 0, 16 << 10);
        auto rext = alloc_extent(t, r_offset, r_len);
        rext->set_contents('r', 16 << 10, 16 << 10);
	submit_transaction(std::move(t));
      }
      {
	auto t = create_transaction();
        auto lpin = get_pin(t, l_offset);
        //split left
        auto pin1 = remap_pin(t, std::move(lpin), 0, 16 << 10);
        ASSERT_TRUE(pin1);
        auto pin2 = remap_pin(t, std::move(*pin1), 0, 8 << 10);
        ASSERT_TRUE(pin2);
        auto pin3 = remap_pin(t, std::move(*pin2), 0, 4 << 10);
        ASSERT_TRUE(pin3);
        auto lext = read_pin(t, std::move(*pin3));
        EXPECT_EQ('l', lext->get_bptr().c_str()[0]);
	auto mlext = mutate_extent(t, lext);
	ASSERT_TRUE(mlext->is_exist_mutation_pending());
	ASSERT_TRUE(mlext.get() == lext.get());

        auto rpin = get_pin(t, r_offset);
        //split right
        auto pin4 = remap_pin(t, std::move(rpin), 16 << 10, 16 << 10);
        ASSERT_TRUE(pin4);
        auto pin5 = remap_pin(t, std::move(*pin4), 8 << 10, 8 << 10);
        ASSERT_TRUE(pin5);
        auto pin6 = remap_pin(t, std::move(*pin5), 4 << 10, 4 << 10);
        ASSERT_TRUE(pin6);
        auto rext = read_pin(t, std::move(*pin6));
        EXPECT_EQ('r', rext->get_bptr().c_str()[0]);
	auto mrext = mutate_extent(t, rext);
	ASSERT_TRUE(mrext->is_exist_mutation_pending());
	ASSERT_TRUE(mrext.get() == rext.get());

	submit_transaction(std::move(t));
	check();
      }
      replay();
      check();
      enable_max_extent_size();
    });
  }

  void test_clone_and_remap_pin() {
    run_async([this] {
      disable_max_extent_size();
      laddr_t l_offset = L_ADDR_MIN.with_local_clone_id(10);
      size_t l_len = 32 << 10;
      laddr_t r_offset = L_ADDR_MIN.with_local_clone_id(20);
      size_t r_len = 32 << 10;
      laddr_t l_clone_offset = L_ADDR_MIN.with_local_clone_id(30);
      laddr_t r_clone_offset = L_ADDR_MIN.with_local_clone_id(40);
      {
	auto t = create_transaction();
	auto lext = alloc_extent(t, l_offset, l_len);
        lext->set_contents('l', 0, 16 << 10);
	test_mappings.update(l_offset, lext->get_desc(), t.mapping_delta);
        auto rext = alloc_extent(t, r_offset, r_len);
        rext->set_contents('r', 16 << 10, 16 << 10);
	test_mappings.update(r_offset, rext->get_desc(), t.mapping_delta);
	submit_transaction(std::move(t));
      }
      {
	auto t = create_transaction();
        auto lpin = get_pin(t, l_offset);
	auto l_clone_pos = get_end(t);
	auto l_clone_pin = clone_pin(
	  t, std::move(l_clone_pos), std::move(lpin), l_clone_offset);
        //split left
	l_clone_pin = *refresh_lba_mapping(t, std::move(l_clone_pin));
        auto pin1 = remap_pin(t, std::move(l_clone_pin), 0, 16 << 10);
        ASSERT_TRUE(pin1);
        auto pin2 = remap_pin(t, std::move(*pin1), 0, 8 << 10);
        ASSERT_TRUE(pin2);
        auto pin3 = remap_pin(t, std::move(*pin2), 0, 4 << 10);
        ASSERT_TRUE(pin3);
        auto lext = read_pin(t, std::move(*pin3));
        EXPECT_EQ('l', lext->get_bptr().c_str()[0]);

        auto rpin = get_pin(t, r_offset);
	auto r_clone_pos = get_end(t);
	auto r_clone_pin = clone_pin(
	  t, std::move(r_clone_pos), std::move(rpin), r_clone_offset);
        //split right
	r_clone_pin = *refresh_lba_mapping(t, std::move(r_clone_pin));
        auto pin4 = remap_pin(t, std::move(r_clone_pin), 16 << 10, 16 << 10);
        ASSERT_TRUE(pin4);
        auto pin5 = remap_pin(t, std::move(*pin4), 8 << 10, 8 << 10);
        ASSERT_TRUE(pin5);
        auto pin6 = remap_pin(t, std::move(*pin5), 4 << 10, 4 << 10);
        ASSERT_TRUE(pin6);
	auto int_offset = pin6->get_intermediate_offset();
        auto rext = read_pin(t, std::move(*pin6));
        EXPECT_EQ('r', rext->get_bptr().c_str()[int_offset]);

	submit_transaction(std::move(t));
	check();
      }
      replay();
      check();
      enable_max_extent_size();
    });
  }

  void test_overwrite_pin() {
    run_async([this] {
      disable_max_extent_size();
      laddr_t m_offset = get_laddr_hint(8 << 10);
      size_t m_len = 56 << 10;
      laddr_t l_offset = get_laddr_hint(64 << 10);
      size_t l_len = 64 << 10;
      laddr_t r_offset = get_laddr_hint(128 << 10);
      size_t r_len = 64 << 10;
      {
	auto t = create_transaction();
	auto m_ext = alloc_extent(t, m_offset, m_len);
        m_ext->set_contents('a', 0 << 10, 8 << 10);
        m_ext->set_contents('b', 16 << 10, 4 << 10);
        m_ext->set_contents('c', 36 << 10, 4 << 10);
        m_ext->set_contents('d', 52 << 10, 4 << 10);

        auto l_ext = alloc_extent(t, l_offset, l_len);
        auto r_ext = alloc_extent(t, r_offset, r_len);
	submit_transaction(std::move(t));
      }
      {
	auto t = create_transaction();
        auto mpin = get_pin(t, m_offset);
        auto lpin = get_pin(t, l_offset);
        auto rpin = get_pin(t, r_offset);

        bufferlist mbl1, mbl2, mbl3;
        mbl1.append(ceph::bufferptr(ceph::buffer::create(8 << 10, 0)));
        mbl2.append(ceph::bufferptr(ceph::buffer::create(16 << 10, 0)));
        mbl3.append(ceph::bufferptr(ceph::buffer::create(12 << 10, 0)));
        auto [mlp1, mext1, mrp1] = overwrite_pin(
          t, std::move(mpin), 8 << 10 , 8 << 10, mbl1);
	auto mlp1_key = mlp1->get_key();
	auto mlp1_length = mlp1->get_length();
        auto [mlp2, mext2, mrp2] = overwrite_pin(
          t, std::move(*mrp1), 4 << 10 , 16 << 10, mbl2);
	auto mlp2_key = mlp2->get_key();
	auto mlp2_length = mlp2->get_length();
        auto [mlpin3, me3, mrpin3] = overwrite_pin(
          t, std::move(*mrp2), 4 << 10 , 12 << 10, mbl3);
        auto mlext1 = get_extent(t, mlp1_key, mlp1_length);
        auto mlext2 = get_extent(t, mlp2_key, mlp2_length);
        auto mlext3 = get_extent(t, mlpin3->get_key(), mlpin3->get_length());
        auto mrext3 = get_extent(t, mrpin3->get_key(), mrpin3->get_length());
        EXPECT_EQ('a', mlext1->get_bptr().c_str()[0]);
        EXPECT_EQ('b', mlext2->get_bptr().c_str()[0]);
        EXPECT_EQ('c', mlext3->get_bptr().c_str()[0]);
        EXPECT_EQ('d', mrext3->get_bptr().c_str()[0]);
        auto mutate_mlext1 = mutate_extent(t, mlext1);
        auto mutate_mlext2 = mutate_extent(t, mlext2);
        auto mutate_mlext3 = mutate_extent(t, mlext3);
	auto mutate_mrext3 = mutate_extent(t, mrext3);
        ASSERT_TRUE(mutate_mlext1->is_exist_mutation_pending());
        ASSERT_TRUE(mutate_mlext2->is_exist_mutation_pending());
	ASSERT_TRUE(mutate_mlext3->is_exist_mutation_pending());
        ASSERT_TRUE(mutate_mrext3->is_exist_mutation_pending());
        ASSERT_TRUE(mutate_mlext1.get() == mlext1.get());
        ASSERT_TRUE(mutate_mlext2.get() == mlext2.get());
	ASSERT_TRUE(mutate_mlext3.get() == mlext3.get());
        ASSERT_TRUE(mutate_mrext3.get() == mrext3.get());

        bufferlist lbl1, rbl1;
        lbl1.append(ceph::bufferptr(ceph::buffer::create(32 << 10, 0)));
	lpin = *refresh_lba_mapping(t, lpin);
        auto [llp1, lext1, lrp1] = overwrite_pin(
          t, std::move(lpin), 0 , 32 << 10, lbl1);
        EXPECT_FALSE(llp1);
        EXPECT_TRUE(lrp1);
        EXPECT_TRUE(lext1);

        rbl1.append(ceph::bufferptr(ceph::buffer::create(32 << 10, 0)));
	rpin = *refresh_lba_mapping(t, rpin);
        auto [rlp1, rext1, rrp1] = overwrite_pin(
          t, std::move(rpin), 32 << 10 , 32 << 10, rbl1);
        EXPECT_TRUE(rlp1);
        EXPECT_TRUE(rext1);
        EXPECT_FALSE(rrp1);

	submit_transaction(std::move(t));
	check();
      }
      replay();
      check();
      enable_max_extent_size();
    });
  }

  void test_remap_pin_concurrent() {
    run_async([this] {
      disable_max_extent_size();
      constexpr unsigned REMAP_NUM = 32;
      laddr_t offset = get_laddr_hint(0);
      constexpr size_t length = 256 << 10;
      {
	auto t = create_transaction();
	auto extent = alloc_extent(t, offset, length);
	ASSERT_EQ(length, extent->get_length());
	submit_transaction(std::move(t));
      }
      int success = 0;
      int early_exit = 0;
      int conflicted = 0;

      seastar::parallel_for_each(
        boost::make_counting_iterator(0u),
	boost::make_counting_iterator(REMAP_NUM),
	[&](auto) {
	  return seastar::async([&] {
	    uint32_t pieces = std::uniform_int_distribution<>(6, 31)(gen);
	    std::set<uint32_t> split_points;
	    for (uint32_t i = 0; i < pieces; i++) {
	      auto p = std::uniform_int_distribution<>(1, 256)(gen);
	      split_points.insert(p - p % 4);
	    }

	    auto t = create_transaction();
	    if (!test_mappings.contains(offset, t.mapping_delta)) {
	      early_exit++;
	      return;
	    }
            auto last_pin = try_get_pin(t, offset);
	    if (!last_pin || last_pin->get_length() != length) {
	      early_exit++;
	      return;
	    }

	    ASSERT_TRUE(!split_points.empty());
	    for (auto off : split_points) {
	      if (off == 0 || off >= 255) {
		continue;
	      }
              auto new_off = get_laddr_hint(off << 10)
		  .get_byte_distance<extent_len_t>(last_pin->get_key());
              auto new_len = last_pin->get_length() - new_off;
              //always remap right extent at new split_point
	      auto pin = remap_pin(t, std::move(*last_pin), new_off, new_len);
              if (!pin) {
		conflicted++;
		return;
	      }
              last_pin = std::move(pin);
	    }
            auto last_ext = try_get_extent(t, last_pin->get_key());
            if (!last_ext) {
              conflicted++;
              return;
            }
            auto last_ext1 = mutate_extent(t, last_ext);
            ASSERT_TRUE(last_ext1->is_exist_mutation_pending());
	    if (try_submit_transaction(std::move(t))) {
	      success++;
	      logger().info("transaction {} submit the transction",
                static_cast<void*>(t.t.get()));
	    } else {
	      conflicted++;
	    }
	  });
	}).handle_exception([](std::exception_ptr e) {
	  logger().info("{}", e);
	}).get();
      logger().info("test_remap_pin_concurrent: "
        "early_exit {} conflicted {} success {}",
        early_exit, conflicted, success);
      ASSERT_TRUE(success == 1);
      ASSERT_EQ(success + conflicted + early_exit, REMAP_NUM);
      replay();
      check();
      enable_max_extent_size();
    });
  }

  // As long as this exists, every wait lets the other tasks run first, even if
  // its future is ready, like a task that has used up its time. With
  // SEASTAR_DEBUG it's always like that.
  struct always_preempt_t {
    seastar::internal::preemption_monitor monitor;
    const seastar::internal::preemption_monitor *prev;
    always_preempt_t()
      : prev(seastar::internal::get_need_preempt_var()) {
      monitor.head = 1;
      monitor.tail = 0;
      seastar::internal::set_need_preempt_var(&monitor);
    }
    ~always_preempt_t() {
      seastar::internal::set_need_preempt_var(prev);
    }
  };

  // Starts first(), and second() the given number of steps later, and waits for
  // both. Returns false if first() had already finished before second().
  template <typename First, typename Second>
  bool run_overlapped(unsigned steps, First &&first, Second &&second) {
    always_preempt_t always_preempt;
    seastar::future<> first_fut = first();
    for (unsigned i = 0; i < steps; ++i) {
      seastar::yield().get();
    }
    const bool overlap = !first_fut.available();
    seastar::future<> second_fut = second();
    first_fut.get();
    second_fut.get();
    return overlap;
  }

  // Commits a rewrite transaction
  seastar::future<> start_submit(Transaction &t) {
    return with_trans_intr(t, [this](auto &trans) {
      return tm->submit_transaction_direct(trans);
    }).handle_error(
      crimson::ct_error::assert_all("the rewrite hit invalid error"));
  }

  // The commit of a rewrite transaction corrects the addresses in the LBA leaf
  // nodes of the other open transactions, it doesn't restart them. Let the
  // rewrite of the extent at addr commit at each step of change(), and compare
  // the result with the new address of the extent. The LBA leaf node is full,
  // so change() has to split it before it adds a mapping. gap is left unused.
  template <typename Change, typename Check>
  void test_change_during_rewrite(
    laddr_t addr,
    extent_len_t len,
    extent_len_t gap,
    Change &&change,
    Check &&check_change) {
    constexpr extent_len_t BSIZE = 4096;
    {
      auto t = create_transaction();
      alloc_extent(t, addr, len);
      submit_transaction(std::move(t));
    }
    auto start_change = [&](Transaction &t) -> seastar::future<bool> {
      using ertr = with_trans_ertr<base_iertr>;
      auto pin = lookup_pin(t, addr);
      return with_trans_intr(t, [&](auto &trans) {
	return change(trans, std::move(pin));
      }).safe_then([] {
	return ertr::make_ready_future<bool>(true);
      }).handle_error(
	[](const crimson::ct_error::eagain &e) {
	  return seastar::make_ready_future<bool>(false);
	},
	crimson::ct_error::assert_all("the change hit invalid error"));
    };

    bool leaf_full = false;
    for (unsigned i = 0; !leaf_full; ++i) {
      ASSERT_LT(i, crimson::os::seastore::lba::LEAF_NODE_CAPACITY);
      {
	auto t = create_transaction();
	alloc_extent(
	  t, (addr + (len + gap + i * BSIZE)).checked_to_laddr(), BSIZE);
	submit_transaction(std::move(t));
      }
      auto t = create_mutate_transaction();
      ASSERT_TRUE(start_change(*t).get());
      leaf_full = t->get_lba_tree_stats().extents_num_delta > 0;
    }

    unsigned checked = 0;
    auto run_both = [&](bool change_first, unsigned steps) {
      std::vector<CachedExtentRef> extents;
      {
	auto t = create_read_test_transaction();
	extents.emplace_back(get_extent(t, addr, len));
      }
      auto rewrite = tm->create_transaction(
	Transaction::src_t::CLEANER_MAIN,
	"test_change_during_rewrite",
	CACHE_HINT_NOCACHE);
      with_trans_intr(*rewrite, [&](auto &trans) {
	return tm->rewrite_extents(
	  trans,
	  extents,
	  MIN_REWRITE_GENERATION,
	  PLACEMENT_HINT_NULL,
	  seastar::lowres_system_clock::now());
      }).unsafe_get();

      auto t = create_mutate_transaction();
      bool changed = false;
      auto run_change = [&] {
	return start_change(*t).then([&changed](bool ret) { changed = ret; });
      };
      auto run_submit = [&] { return start_submit(*rewrite); };
      const bool overlap = change_first
	? run_overlapped(steps, run_change, run_submit)
	: run_overlapped(steps, run_submit, run_change);

      if (changed && !t->is_conflicted()) {
	SCOPED_TRACE(fmt::format(
	  "change_first={}, steps={}", change_first, steps));
	EXPECT_GT(t->get_lba_tree_stats().extents_num_delta, 0);
	auto read_t = create_read_transaction();
	check_change(*t, lookup_pin(*read_t, addr).get_val());
	++checked;
      }
      t.reset();
      rewrite.reset();
      epm->run_background_work_until_halt().get();
      return overlap;
    };
    for (unsigned steps = 0; run_both(true, steps); ++steps) {}
    for (unsigned steps = 0; run_both(false, steps); ++steps) {}
    EXPECT_GT(checked, 0U);
    check();
  }

  LBAMapping lookup_pin(Transaction &t, laddr_t laddr) {
    return with_trans_intr(t, [&](auto &trans) {
      return tm->get_pin(trans, laddr);
    }).unsafe_get();
  }

  void test_remap_pin_during_rewrite() {
    run_async([this] {
      disable_max_extent_size();
      constexpr extent_len_t LEN = 12 << 10;
      constexpr extent_len_t PIECE = 4 << 10;
      constexpr extent_len_t RIGHT = LEN - PIECE;
      const laddr_t addr = get_laddr_hint(0);
      test_change_during_rewrite(
	addr, LEN, 0,
	[this](Transaction &t, LBAMapping pin) {
	  return tm->remap_pin<TestBlock>(
	    t, std::move(pin), std::array{
	      remap_entry_t(0, PIECE),
	      remap_entry_t(RIGHT, PIECE)}
	  ).discard_result();
	},
	[this, addr](Transaction &t, paddr_t paddr) {
	  EXPECT_EQ(lookup_pin(t, addr).get_val(), paddr);
	  EXPECT_EQ(
	    lookup_pin(t, get_laddr_hint(RIGHT)).get_val(),
	    paddr.add_offset(RIGHT));
	});
      enable_max_extent_size();
    });
  }

  // The mapping behind pin, or the end of the tree
  base_iertr::future<LBAMapping> get_next_pin(
    Transaction &t, LBAMapping &pin, bool end) {
    if (!end) {
      return pin.next();
    }
    return lba_manager->get_end_mapping(t
    ).si_then([](auto cursor) {
      return base_iertr::make_ready_future<LBAMapping>(
	LBAMapping::create_direct(std::move(cursor)));
    });
  }

  // to_end: the moved mapping is the last one of its LBA leaf node
  void test_move_pin_during_rewrite(bool to_end) {
    run_async([this, to_end] {
      constexpr extent_len_t LEN = 4 << 10;
      // behind all that test_change_during_rewrite() allocates
      constexpr extent_len_t END =
	(crimson::os::seastore::lba::LEAF_NODE_CAPACITY + 2) * LEN;
      const laddr_t src = get_laddr_hint(0);
      const laddr_t dst = get_laddr_hint(to_end ? END : LEN);
      // moves the mapping like move_region() does
      test_change_during_rewrite(
	src, LEN, LEN,
	[this, dst, to_end](Transaction &t, LBAMapping pin) {
	  return seastar::do_with(
	    std::move(pin),
	    [this, dst, to_end, &t](auto &pin) {
	    return get_next_pin(t, pin, to_end
	    ).si_then([this, dst, &t, &pin](auto next) {
	      return seastar::do_with(
		std::move(next),
		[this, dst, &t, &pin](auto &next) {
		return tm->relocate_logical_extent(t, pin, dst
		).si_then([this, dst, &t, &pin, &next](auto extent) {
		  return lba_manager->move_direct_mapping(
		    t,
		    pin.get_effective_cursor_ref(),
		    dst,
		    next.get_effective_cursor_ref(),
		    *extent);
		});
	      });
	    }).discard_result();
	  });
	},
	[this, dst](Transaction &t, paddr_t paddr) {
	  EXPECT_EQ(lookup_pin(t, dst).get_val(), paddr);
	});
    });
  }

  // Rewrites an extent like the cleaner, an eviction or ExtentPromoter does.
  // Leaves the transaction open.
  TransactionRef start_rewrite(CachedExtentRef extent, Transaction::src_t src) {
    auto t = tm->create_transaction(
      src, "test_start_rewrite", CACHE_HINT_NOCACHE);
    if (src == Transaction::src_t::PROMOTE) {
      cache->get_extent_pinboard()->remove(*extent);
      extent->set_pin_state(extent_pin_state_t::Promoting);
      with_trans_intr(*t, [&](auto &trans) {
	trans.add_to_read_set(extent);
	return tm->promote_extent(trans, extent);
      }).unsafe_get();
      return t;
    }
    const bool evict = (src == Transaction::src_t::DEMOTE);
    std::vector<CachedExtentRef> extents{extent};
    with_trans_intr(*t, [&](auto &trans) {
      return tm->rewrite_extents(
	trans,
	extents,
	evict ? epm->get_max_hot_gen() + 1 : MIN_REWRITE_GENERATION,
	evict ? placement_hint_t::COLD : PLACEMENT_HINT_NULL,
	seastar::lowres_system_clock::now());
    }).unsafe_get();
    return t;
  }

  // These are for extents with object data, which test_mappings doesn't know.
  // Only such extents can be loaded in part.

  void alloc_data_extent(laddr_t addr, extent_len_t len, char contents) {
    auto t = create_transaction();
    auto extents = with_trans_intr(*t.t, [&](auto &trans) {
      return tm->alloc_data_extents<ObjectDataBlock>(
	trans, laddr_hint_t::create_as_fixed(addr), len);
    }).unsafe_get();
    ASSERT_EQ(extents.size(), 1U);
    auto &bptr = extents.front()->get_bptr();
    std::fill_n(bptr.c_str(), bptr.length(), contents);
    submit_transaction(std::move(t));
  }

  ObjectDataBlockRef load_data_extent(
    Transaction &t, laddr_t addr, extent_len_t offset, extent_len_t len) {
    auto pin = lookup_pin(t, addr);
    return with_trans_intr(t, [&](auto &trans) {
      return tm->read_pin_maybe_damaged<ObjectDataBlock>(
	trans, std::move(pin), offset, len);
    }).unsafe_get().extent;
  }

  ObjectDataBlockRef load_data_extent(
    laddr_t addr, extent_len_t offset, extent_len_t len) {
    auto t = create_read_transaction();
    return load_data_extent(*t, addr, offset, len);
  }

  std::string read_data_extent(laddr_t addr, extent_len_t len) {
    auto extent = load_data_extent(addr, 0, len);
    EXPECT_FALSE(extent->is_damaged());
    EXPECT_EQ(extent->get_length(), len);
    return std::string(extent->get_bptr().c_str(), extent->get_length());
  }

  // Changes an extent without a new place on disk
  void change_data_extent(
    laddr_t addr, extent_len_t len, extent_len_t offset,
    const std::string &contents) {
    auto t = create_transaction();
    auto extent = load_data_extent(*t.t, addr, 0, len);
    bufferlist bl;
    bl.append(contents);
    tm->get_mutable_extent(*t.t, extent)->cast<ObjectDataBlock>()->overwrite(
      offset, std::move(bl));
    submit_transaction(std::move(t));
  }

  void promote_data_extent(ObjectDataBlockRef extent) {
    auto t = start_rewrite(extent, Transaction::src_t::PROMOTE);
    start_submit(*t).get();
  }

  // Moves all extents of the clone of src to the clone of dst, like a rename
  // does. next is the mapping after dst.
  void move_clone(laddr_t src, laddr_t dst, laddr_t next) {
    auto t = create_transaction();
    auto src_pin = lookup_pin(*t.t, src);
    auto next_pin = lookup_pin(*t.t, next);
    with_trans_intr(*t.t, [&](auto &trans) {
      return tm->move_region(
	trans, std::move(src_pin), std::move(next_pin),
	dst.get_metadata_prefix(), true);
    }).unsafe_get();
    submit_transaction(std::move(t));
  }

  paddr_t get_data_paddr(laddr_t addr) {
    auto t = create_read_transaction();
    return lookup_pin(*t, addr).get_val();
  }

  bool is_on_cold_tier(laddr_t addr) {
    return tm->is_cold_device(get_data_paddr(addr).get_device_id());
  }

  bool has_shadow(laddr_t addr) {
    auto t = create_read_transaction();
    return lookup_pin(*t, addr).has_shadow_val();
  }

  // Damages a byte on one of the segmented data devices, or repairs it if it
  // is damaged
  void flip_byte(paddr_t paddr) {
    for (auto dev : devices->get_data_devices()) {
      if (dev->get_device_id() != paddr.get_device_id()) {
	continue;
      }
      auto bptr = dev->read(paddr, dev->get_block_size()).unsafe_get();
      bptr.c_str()[0] ^= 1;
      bufferlist bl;
      bl.append(bptr);
      static_cast<segment_manager::EphemeralSegmentManager*>(dev)
	->segment_write(paddr, std::move(bl), true).unsafe_get();
      return;
    }
    FAIL() << "no data device has " << paddr;
  }

  // Two rewrite transactions can have the same extent. The commit of one of
  // them doesn't restart the other one, it corrects the address of the extent
  // and the mapping. Let first commit at each step of update_mapping() in
  // second.
  void test_update_mapping_during_commit(
    Transaction::src_t first, Transaction::src_t second, laddr_t begin) {
    using src_t = Transaction::src_t;
    constexpr extent_len_t LEN = 4 << 10;
    auto run_both = [&](laddr_t addr, unsigned steps) {
      {
	auto t = create_transaction();
	alloc_extent(t, addr, LEN);
	submit_transaction(std::move(t));
      }
      CachedExtentRef extent;
      {
	auto t = create_read_test_transaction();
	extent = get_extent(t, addr, LEN);
      }
      if (first == src_t::PROMOTE) {
	auto t = start_rewrite(extent, src_t::DEMOTE);
	start_submit(*t).get();
      }
      auto t = start_rewrite(extent, first);

      // the same as rewrite_logical_extent()
      auto t2 = tm->create_transaction(
	second, "test_update_mapping_during_commit", CACHE_HINT_NOCACHE);
      auto lextent = cache->update_extent_from_transaction(
	*t2, extent)->cast<LogicalChildNode>();
      cache->retire_extent(*t2, lextent);
      const bool to_cold = (second != src_t::CLEANER_MAIN);
      const rewrite_gen_t gen =
	to_cold ? epm->get_max_hot_gen() + 1 : MIN_REWRITE_GENERATION;
      auto nextents = cache->alloc_new_data_extents<TestBlock>(
	*t2, LEN,
	{to_cold ? placement_hint_t::COLD : placement_hint_t::REWRITE,
	 gen, false});
      ceph_assert(nextents.size() == 1);
      auto nextent = nextents.front();
      nextent->rewrite(*t2, *lextent, 0, false);
      auto cursor = with_trans_intr(*t2, [&](auto &trans) {
	return lba_manager->get_cursor(trans, *lextent);
      }).unsafe_get();

      const bool overlap = run_overlapped(
	steps,
	[&] { return start_submit(*t); },
	[&] {
	  return with_trans_intr(*t2, [&](auto &trans) {
	    return lba_manager->update_mapping(
	      trans, cursor, *lextent, *nextent
	    ).discard_result();
	  }).handle_error(
	    crimson::ct_error::assert_all("update_mapping hit invalid error"));
	});

      SCOPED_TRACE(fmt::format(
	"first={}, second={}, steps={}", first, second, steps));
      EXPECT_FALSE(t2->is_conflicted());
      {
	auto pin = lookup_pin(*t2, addr);
	EXPECT_EQ(pin.get_val(), nextent->get_paddr());
	EXPECT_FALSE(pin.has_shadow_val());
      }
      if (first != src_t::PROMOTE) {
	start_submit(*t2).get();
	auto read_t = create_read_transaction();
	EXPECT_EQ(lookup_pin(*read_t, addr).get_val(), extent->get_paddr());
      }
      t.reset();
      t2.reset();
      epm->run_background_work_until_halt().get();
      return overlap;
    };
    for (unsigned steps = 0; run_both(begin, steps); ++steps) {
      begin = (begin + LEN).checked_to_laddr();
    }
  }

  void test_update_mapping_during_commit() {
    run_async([this] {
      using src_t = Transaction::src_t;
      constexpr extent_len_t SPACE = 4 << 20;
      test_update_mapping_during_commit(
	src_t::DEMOTE, src_t::CLEANER_MAIN, get_laddr_hint(0));
      test_update_mapping_during_commit(
	src_t::CLEANER_MAIN, src_t::DEMOTE, get_laddr_hint(SPACE));
      check();
      test_update_mapping_during_commit(
	src_t::PROMOTE, src_t::CLEANER_COLD, get_laddr_hint(2 * SPACE));
      check_mappings();
    });
  }

  // The cleaner moves an extent while a client remaps it. Let the cleaner
  // commit at each step of update_mappings(), which the submit of the client
  // calls with the remaining piece.
  void test_update_mappings_during_commit() {
    run_async([this] {
      disable_max_extent_size();
      constexpr extent_len_t LEN = 12 << 10;
      constexpr extent_len_t PIECE = 4 << 10;
      auto run_both = [&](laddr_t addr, unsigned steps) {
	{
	  auto t = create_transaction();
	  alloc_extent(t, addr, LEN);
	  submit_transaction(std::move(t));
	}
	CachedExtentRef extent;
	{
	  auto t = create_read_test_transaction();
	  extent = get_extent(t, addr, LEN);
	}
	auto rewrite = start_rewrite(
	  extent, Transaction::src_t::CLEANER_MAIN);

	const laddr_t piece_addr = (addr + PIECE).checked_to_laddr();
	auto t = create_transaction();
	std::ignore = remap_pin(t, get_pin(t, addr), PIECE, PIECE);
	auto piece = get_extent(t, piece_addr, PIECE);
	std::list<LogicalChildNodeRef> pieces{piece};
	const bool overlap = run_overlapped(
	  steps,
	  [&] { return start_submit(*rewrite); },
	  [&] {
	    return with_trans_intr(*t.t, [&](auto &trans) {
	      return lba_manager->update_mappings(trans, pieces);
	    }).handle_error(
	      crimson::ct_error::assert_all(
		"update_mappings hit invalid error"));
	  });

	SCOPED_TRACE(fmt::format("steps={}", steps));
	EXPECT_EQ(piece->get_paddr(), extent->get_paddr().add_offset(PIECE));
	EXPECT_EQ(
	  lookup_pin(*t.t, piece_addr).get_val(), piece->get_paddr());
	rewrite.reset();
	submit_transaction(std::move(t));
	return overlap;
      };
      laddr_t addr = get_laddr_hint(0);
      for (unsigned steps = 0; run_both(addr, steps); ++steps) {
	addr = (addr + LEN).checked_to_laddr();
      }
      enable_max_extent_size();
      check();
    });
  }

  void test_overwrite_pin_concurrent() {
    run_async([this] {
      disable_max_extent_size();
      constexpr unsigned REMAP_NUM = 32;
      laddr_t offset = get_laddr_hint(0);
      constexpr size_t length = 256 << 10;
      {
	auto t = create_transaction();
	auto extent = alloc_extent(t, offset, length);
	ASSERT_EQ(length, extent->get_length());
	submit_transaction(std::move(t));
      }
      int success = 0;
      int early_exit = 0;
      int conflicted = 0;

      seastar::parallel_for_each(
        boost::make_counting_iterator(0u),
	boost::make_counting_iterator(REMAP_NUM),
	[&](auto) {
	  return seastar::async([&] {
	    uint32_t pieces = std::uniform_int_distribution<>(6, 31)(gen);
            if (pieces % 2 == 1) {
              pieces++;
            }
	    std::list<uint32_t> split_points;
	    for (uint32_t i = 0; i < pieces; i++) {
	      auto p = std::uniform_int_distribution<>(1, 120)(gen);
	      split_points.push_back(p - p % 4);
	    }
            split_points.sort();

	    auto t = create_transaction();
            auto pin0 = try_get_pin(t, offset);
	    if (!pin0 || pin0->get_length() != length) {
	      early_exit++;
	      return;
	    }

            auto empty_transaction = true;
            auto last_rpin = *pin0;
	    ASSERT_TRUE(!split_points.empty());
            while(!split_points.empty()) {
	      pin0 = refresh_lba_mapping(t, *pin0);
	      if (!pin0) {
		conflicted++;
		return;
	      }
              // new overwrite area: start_off ~ end_off
              auto start_off = split_points.front() + 4 /*RootMetaBlock*/;
              split_points.pop_front();
              auto end_off = split_points.front() + 4 /*RootMetaBlock*/;
              split_points.pop_front();
              ASSERT_TRUE(start_off <= end_off);
              if ((get_laddr_hint(end_off << 10) == pin0->get_key() + pin0->get_length())
                || (start_off == end_off)) {
                if (split_points.empty() && empty_transaction) {
                  early_exit++;
                  return;
                }
                continue;
              }
              empty_transaction = false;
              auto new_off = get_laddr_hint(start_off << 10)
		  .get_byte_distance<extent_len_t>(last_rpin.get_key());
              auto new_len = (end_off - start_off) << 10;
              bufferlist bl;
              bl.append(ceph::bufferptr(ceph::buffer::create(new_len, 0)));
              auto [lpin, ext, rpin] = overwrite_pin(
                t, std::move(last_rpin), new_off, new_len, bl);
	      if (!ext) {
		conflicted++;
		return;
	      }
              // lpin is nullptr might not cause by confliction,
              // it might just not exist.
              if (lpin) {
                auto lext = try_get_extent(t, lpin->get_key());
                if (!lext) {
		  conflicted++;
		  return;
                }
                if (get_random_contents() % 2 == 0) {
		  auto lext1 = mutate_extent(t, lext);
		  ASSERT_TRUE(lext1->is_exist_mutation_pending());
	        }
              }
              ASSERT_TRUE(rpin);
              last_rpin = std::move(*rpin);
	    }
            auto last_rext = try_get_extent(t, last_rpin.get_key());
            if (!last_rext) {
	      conflicted++;
	      return;
            }
	    if (get_random_contents() % 2 == 0) {
              auto last_rext1 = mutate_extent(t, last_rext);
              ASSERT_TRUE(last_rext1->is_exist_mutation_pending());
	    }

	    if (try_submit_transaction(std::move(t))) {
	      success++;
	      logger().info("transaction {} submit the transction",
                static_cast<void*>(t.t.get()));
	    } else {
	      conflicted++;
	    }
	  });
	}).handle_exception([](std::exception_ptr e) {
	  logger().info("{}", e);
	}).get();
      logger().info("test_overwrite_pin_concurrent: "
        "early_exit {} conflicted {} success {}",
        early_exit, conflicted, success);
      ASSERT_TRUE(success == 1 || early_exit == REMAP_NUM);
      ASSERT_EQ(success + conflicted + early_exit, REMAP_NUM);
      replay();
      check();
      enable_max_extent_size();
    });
  }
};

struct tm_single_device_test_t :
  public transaction_manager_test_t {

  tm_single_device_test_t() : transaction_manager_test_t(0, 1) {}
};

struct tm_single_device_intergrity_check_test_t :
  public transaction_manager_test_t {

  tm_single_device_intergrity_check_test_t() : transaction_manager_test_t(0, 1) {}
};

struct tm_multi_device_test_t :
  public transaction_manager_test_t {

  tm_multi_device_test_t() : transaction_manager_test_t(0, 3) {}
};

struct tm_multi_tier_device_test_t :
  public transaction_manager_test_t {

  tm_multi_tier_device_test_t() : transaction_manager_test_t(1, 2) {}
};

struct tm_random_block_device_test_t :
  public transaction_manager_test_t {

  tm_random_block_device_test_t() : transaction_manager_test_t(0, 1) {}
};

TEST_P(tm_random_block_device_test_t, scatter_allocation)
{
  run_async([this] {
    laddr_t ADDR = get_laddr_hint(0xFF * 4096);
    epm->prefill_fragmented_devices();
    auto t = create_transaction();
    for (int i = 0; i < 1958; i++) {
      logger().info("scatter_allocation: {}", i);
      auto extents = alloc_extents(t, (ADDR + i * 16384).checked_to_laddr(), 16384, 'a');
    }
    alloc_extents_deemed_fail(t, (ADDR + 1958 * 16384).checked_to_laddr(), 16384, 'a');
    check_mappings(t);
    check();
  });
}

TEST_P(tm_random_block_device_test_t, storage_full_failsafe_threshold)
{
  run_async([this] {
    // A fresh store is far below the default failsafe ratio (0.97).
    EXPECT_FALSE(tm->is_storage_full());

    auto st = tm->store_stat();
    ASSERT_GT(st.total, 0);
    ASSERT_GE(st.total, st.available);

    // Lower the ratio to just above the current used fraction, leaving half
    // of the upcoming allocation as margin on each side of the threshold, so
    // the allocation below is what crosses it.
    constexpr extent_len_t EXTENT_SIZE = 16384;
    constexpr unsigned NUM_EXTENTS = 64;
    constexpr uint64_t alloc_bytes = uint64_t(EXTENT_SIZE) * NUM_EXTENTS;
    const double used_fraction =
      double(st.total - st.available) / double(st.total);
    const double ratio =
      used_fraction + double(alloc_bytes) / (2.0 * double(st.total));
    crimson::common::local_conf().set_val(
      "osd_failsafe_full_ratio", std::to_string(ratio)).get();
    EXPECT_FALSE(tm->is_storage_full());

    laddr_t ADDR = get_laddr_hint(0xFF * 4096);
    auto t = create_transaction();
    for (unsigned i = 0; i < NUM_EXTENTS; i++) {
      alloc_extents(
	t, (ADDR + i * EXTENT_SIZE).checked_to_laddr(), EXTENT_SIZE, 'a');
    }
    submit_transaction(std::move(t));
    EXPECT_TRUE(tm->is_storage_full());

    // The threshold tracks the config knob: restoring the default clears it.
    crimson::common::local_conf().set_val(
      "osd_failsafe_full_ratio", "0.97").get();
    EXPECT_FALSE(tm->is_storage_full());
  });
}

TEST_P(tm_single_device_test_t, basic)
{
  constexpr size_t SIZE = 4096;
  run_async([this] {
    laddr_t ADDR = get_laddr_hint(0xFF * SIZE);
    {
      auto t = create_transaction();
      auto extent = alloc_extent(
	t,
	ADDR,
	SIZE,
	'a');
      ASSERT_EQ(ADDR, extent->get_laddr());
      check_mappings(t);
      check();
      submit_transaction(std::move(t));
      check();
    }
  });
}

TEST_P(tm_single_device_test_t, mutate)
{
  constexpr size_t SIZE = 4096;
  run_async([this] {
    laddr_t ADDR = get_laddr_hint(0xFF * SIZE);
    {
      auto t = create_transaction();
      auto extent = alloc_extent(
	t,
	ADDR,
	SIZE,
	'a');
      ASSERT_EQ(ADDR, extent->get_laddr());
      check_mappings(t);
      check();
      submit_transaction(std::move(t));
      check();
    }
    ASSERT_TRUE(check_usage());
    replay();
    {
      auto t = create_transaction();
      auto ext = get_extent(
	t,
	ADDR,
	SIZE);
      auto mut = mutate_extent(t, ext);
      check_mappings(t);
      check();
      submit_transaction(std::move(t));
      check();
    }
    ASSERT_TRUE(check_usage());
    replay();
    check();
  });
}

TEST_P(tm_single_device_test_t, allocate_lba_conflict)
{
  constexpr size_t SIZE = 4096;
  run_async([this] {
    laddr_t ADDR = get_laddr_hint(0xFF * SIZE);
    laddr_t ADDR2 = get_laddr_hint(0xFE * SIZE);
    auto t = create_transaction();
    auto t2 = create_transaction();

    // These should conflict as they should both modify the lba root
    auto extent = alloc_extent(
      t,
      ADDR,
      SIZE,
      'a');
    ASSERT_EQ(ADDR, extent->get_laddr());
    check_mappings(t);
    check();

    auto extent2 = alloc_extent(
      t2,
      ADDR2,
      SIZE,
      'a');
    ASSERT_EQ(ADDR2, extent2->get_laddr());
    check_mappings(t2);
    extent2.reset();

    submit_transaction(std::move(t2));
    submit_transaction_expect_conflict(std::move(t));
  });
}

TEST_P(tm_single_device_test_t, mutate_lba_conflict)
{
  constexpr size_t SIZE = 4096;
  run_async([this] {
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < 300; ++i) {
	auto extent = alloc_extent(
	  t,
	  get_laddr_hint(i * SIZE),
	  SIZE);
      }
      check_mappings(t);
      submit_transaction(std::move(t));
      check();
    }

    laddr_t ADDR = get_laddr_hint(150 * SIZE);
    {
      auto t = create_transaction();
      auto t2 = create_transaction();

      mutate_addr(t, ADDR, SIZE);
      mutate_addr(t2, ADDR, SIZE);

      submit_transaction(std::move(t));
      submit_transaction_expect_conflict(std::move(t2));
    }
    check();

    {
      auto t = create_transaction();
      mutate_addr(t, ADDR, SIZE);
      submit_transaction(std::move(t));
    }
    check();
  });
}

TEST_P(tm_single_device_test_t, concurrent_mutate_lba_no_conflict)
{
  constexpr size_t SIZE = 4096;
  constexpr size_t NUM = 500;
  laddr_t addr = get_laddr_hint(0);
  laddr_t addr2 = get_laddr_hint(SIZE * (NUM - 1));
  run_async([this, addr, addr2] {
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < NUM; ++i) {
	auto extent = alloc_extent(
	  t,
	  get_laddr_hint(i * SIZE),
	  SIZE);
      }
      submit_transaction(std::move(t));
    }

    {
      auto t = create_transaction();
      auto t2 = create_transaction();

      mutate_addr(t, addr, SIZE);
      mutate_addr(t2, addr2, SIZE);

      submit_transaction(std::move(t));
      submit_transaction(std::move(t2));
    }
    check();
  });
}

TEST_P(tm_single_device_test_t, create_remove_same_transaction)
{
  constexpr size_t SIZE = 4096;
  run_async([this] {
    laddr_t ADDR = get_laddr_hint(0xFF * SIZE);
    {
      auto t = create_transaction();
      auto extent = alloc_extent(
	t,
	ADDR,
	SIZE,
	'a');
      ASSERT_EQ(ADDR, extent->get_laddr());
      check_mappings(t);
      remove(t, ADDR);
      check_mappings(t);

      extent = alloc_extent(
	t,
	ADDR,
	SIZE,
	'a');

      submit_transaction(std::move(t));
      check();
    }
    replay();
    check();
  });
}

TEST_P(tm_single_device_test_t, split_merge_read_same_transaction)
{
  constexpr size_t SIZE = 4096;
  run_async([this] {
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < 300; ++i) {
	auto extent = alloc_extent(
	  t,
	  get_laddr_hint(i * SIZE),
	  SIZE);
      }
      check_mappings(t);
      submit_transaction(std::move(t));
      check();
    }
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < 240; ++i) {
	remove(
	  t,
	  get_laddr_hint(i * SIZE));
      }
      check_mappings(t);
      submit_transaction(std::move(t));
      check();
    }
  });
}

TEST_P(tm_single_device_test_t, cause_lba_split)
{
  constexpr size_t SIZE = 4096;
  run_async([this] {
    for (unsigned i = 0; i < 200; ++i) {
      auto t = create_transaction();
      auto extent = alloc_extent(
	t,
	get_laddr_hint(i * SIZE),
	SIZE,
	(char)(i & 0xFF));
      ASSERT_EQ(get_laddr_hint(i * SIZE), extent->get_laddr());
      submit_transaction(std::move(t));
    }
    check();
  });
}

TEST_P(tm_single_device_test_t, random_writes)
{
  constexpr size_t TOTAL = 4<<20;
  constexpr size_t BSIZE = 4<<10;
  constexpr size_t PADDING_SIZE = 256<<10;
  constexpr size_t BLOCKS = TOTAL / BSIZE;
  run_async([this] {
    for (unsigned i = 0; i < BLOCKS; ++i) {
      auto t = create_transaction();
      auto extent = alloc_extent(
	t,
	get_laddr_hint(i * BSIZE),
	BSIZE);
      ASSERT_EQ(get_laddr_hint(i * BSIZE), extent->get_laddr());
      submit_transaction(std::move(t));
    }

    for (unsigned i = 0; i < 4; ++i) {
      for (unsigned j = 0; j < 65; ++j) {
	auto t = create_transaction();
	for (unsigned k = 0; k < 2; ++k) {
	  auto ext = get_extent(
	    t,
	    get_random_laddr(BSIZE, TOTAL),
	    BSIZE);
	  auto mut = mutate_extent(t, ext);
	  // pad out transaction
	  auto paddings = alloc_extents(
	    t,
	    get_laddr_hint(TOTAL + (k * PADDING_SIZE)),
	    PADDING_SIZE);
	  for (auto &padding : paddings) {
	    remove(t, padding->get_laddr());
	  }
	}
	submit_transaction(std::move(t));
      }
      replay();
      logger().info("random_writes: {} checking", i);
      check();
      logger().info("random_writes: {} done replaying/checking", i);
    }
  });
}

TEST_P(tm_single_device_test_t, find_hole_assert_trigger)
{
  constexpr unsigned max = 10;
  constexpr size_t BSIZE = 4<<10;
  int num = 40;
  run([&, this] {
    return seastar::parallel_for_each(
      boost::make_counting_iterator(0u),
      boost::make_counting_iterator(max),
      [&, this](auto idx) {
        return allocate_sequentially(BSIZE, num);
    });
  });
}

TEST_P(tm_single_device_intergrity_check_test_t, remap_lazy_read)
{
  laddr_t offset = get_laddr_hint(0);
  constexpr size_t length = 256 << 10;
   run_async([this, offset] {
    disable_max_extent_size();
    {
      auto t = create_transaction();
      auto extents = alloc_extents(
	t,
	offset,
	length,
	'a');
      for (auto &extent : extents) {
	ASSERT_EQ(offset, extent->get_laddr());
      }
      check_mappings(t);
      submit_transaction(std::move(t));
      check();
    }
    replay();
    {
      auto t = create_transaction();
      auto pin = get_pin(t, offset);
      auto rpin = remap_pin(t, std::move(pin), 0, 128 << 10);
      check_mappings(t);
      submit_transaction(std::move(t));
      check();
    }
    replay();
    {
      auto t = create_transaction();
      auto pin = get_pin(t, offset);
      bufferlist bl;
      bl.append(ceph::bufferptr(ceph::buffer::create(64 << 10, 0)));
      auto [lpin, ext, rpin] = overwrite_pin(
        t, std::move(pin), 4 << 10 , 64 << 10, bl);
      check_mappings(t);
      submit_transaction(std::move(t));
      check();
    }
    replay();
    enable_max_extent_size();
   });
}

TEST_P(tm_single_device_test_t, invalid_lba_mapping_detect)
{
  run_async([this] {
    using namespace crimson::os::seastore::lba;
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < LEAF_NODE_CAPACITY; i++) {
	auto extent = alloc_extent(
	  t,
	  get_laddr_hint(i * 4096),
	  4096,
	  'a');
      }
      submit_transaction(std::move(t));
    }

    {
      auto t = create_transaction();
      auto pin = get_pin(t, get_laddr_hint((LEAF_NODE_CAPACITY - 1) * 4096));
      assert(pin.is_viewable());
      auto extent = alloc_extent(t, get_laddr_hint(LEAF_NODE_CAPACITY * 4096), 4096, 'a');
      assert(!pin.is_viewable());
      pin = get_pin(t, get_laddr_hint(LEAF_NODE_CAPACITY * 4096));
      assert(pin.is_viewable());
      std::ignore = alloc_extent(t, get_laddr_hint((LEAF_NODE_CAPACITY + 1) * 4096), 4096, 'a');
      assert(!pin.is_viewable());
      pin = *refresh_lba_mapping(t, pin);
      auto extent2 = with_trans_intr(*(t.t), [&pin](auto& trans) {
        auto v = pin.get_logical_extent(trans);
        assert(v.has_child());
        return std::move(v.get_child_fut());
      }).unsafe_get();
      assert(extent.get() == extent2.get());
      submit_transaction(std::move(t));
    }
  });
}

// An extent is rewritten while another transaction that has moved its mapping
// is still open.
TEST_P(tm_single_device_test_t, rewrite_moved_extent)
{
  run_async([this] {
    using namespace crimson::os::seastore::lba;
    constexpr extent_len_t SIZE = 4096;
    // Several LBA leaves, the last one three quarters full. There is a free
    // block after each extent.
    constexpr unsigned NUM =
      LEAF_NODE_CAPACITY / 2 * 7 + LEAF_NODE_CAPACITY / 4 * 3;
    auto get_addr = [](unsigned i) {
      return get_laddr_hint(uint64_t(i) * SIZE * 2);
    };
    for (unsigned i = 0; i < NUM;) {
      auto t = create_transaction();
      for (unsigned j = 0; j < 100 && i < NUM; ++i, ++j) {
	alloc_extent(t, get_addr(i), SIZE);
      }
      submit_transaction(std::move(t));
    }

    // Returns another leaf end each time, it is also the first mapping of the
    // next leaf. The extents to move are taken from the last leaf.
    auto leaf_end = get_addr(0);
    auto get_next_leaf_end = [this, &leaf_end] {
      auto t = create_read_test_transaction();
      leaf_end = get_lba_leaf(t, leaf_end)->get_node_meta().end;
      return leaf_end;
    };
    // Rewrites the extent at src, which t has moved, and returns its new paddr
    auto rewrite_moved = [this](test_transaction_t &t, laddr_t src) {
      auto old_paddr = [this, src] {
	auto t = create_read_test_transaction();
	return get_mapping_paddr(t, src);
      }();
      rewrite_extent(src, SIZE);
      EXPECT_FALSE(t.t->is_conflicted());
      auto t2 = create_read_test_transaction();
      auto new_paddr = get_mapping_paddr(t2, src);
      EXPECT_NE(old_paddr, new_paddr);
      return new_paddr;
    };

    {
      // the new mapping is the last one of its leaf
      auto src = get_addr(NUM - 2);
      auto next = get_next_leaf_end();
      auto dst = (next - SIZE).checked_to_laddr();
      auto t = create_transaction();
      move_extent(t, src, dst, next);
      EXPECT_EQ(get_lba_leaf(t, dst)->get_node_meta().end, next);
      auto paddr = rewrite_moved(t, src);
      EXPECT_EQ(get_mapping_paddr(t, dst), paddr);
      submit_transaction(std::move(t));
      check();
    }
    {
      // the same, but the new mapping is gone again
      auto src = get_addr(NUM - 4);
      auto next = get_next_leaf_end();
      auto dst = (next - SIZE).checked_to_laddr();
      auto t = create_transaction();
      move_extent(t, src, dst, next);
      remove(t, dst);
      rewrite_moved(t, src);
      submit_transaction(std::move(t));
      check();
    }
    {
      // the extent is changed after the move
      auto src = get_addr(NUM - 6);
      auto next = get_next_leaf_end();
      auto dst = (next - SIZE).checked_to_laddr();
      auto t = create_transaction();
      move_extent(t, src, dst, next);
      mutate_addr(t, dst, SIZE);
      auto paddr = rewrite_moved(t, src);
      EXPECT_EQ(get_mapping_paddr(t, dst), paddr);
      submit_transaction(std::move(t));
      check();
    }
    {
      // the extent is moved again, and another one takes its first new place
      auto src = get_addr(NUM - 8);
      auto src2 = get_addr(NUM - 10);
      auto dst = (get_addr(20) + SIZE).checked_to_laddr();
      auto dst2 = (get_addr(30) + SIZE).checked_to_laddr();
      auto t = create_transaction();
      move_extent(t, src, dst, get_addr(21));
      move_extent(t, dst, dst2, get_addr(31));
      move_extent(t, src2, dst, get_addr(21));
      auto paddr2 = get_mapping_paddr(t, dst);
      auto paddr = rewrite_moved(t, src);
      EXPECT_EQ(get_mapping_paddr(t, dst), paddr2);
      EXPECT_EQ(get_mapping_paddr(t, dst2), paddr);
      submit_transaction(std::move(t));
      check();
    }
    replay();
    check();
  });
}

// The cleaner changes an LBA leaf in which an open transaction has given the
// place of an extent to another one
TEST_P(tm_single_device_test_t, rewrite_replaced_extent)
{
  run_async([this] {
    using namespace crimson::os::seastore::lba;
    constexpr extent_len_t SIZE = 4096;
    // enough for more than one LBA leaf
    constexpr unsigned NUM = LEAF_NODE_CAPACITY * 2;
    auto get_addr = [](unsigned i) {
      return get_laddr_hint(uint64_t(i) * SIZE);
    };
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < NUM; ++i) {
	alloc_extent(t, get_addr(i), SIZE);
      }
      submit_transaction(std::move(t));
    }
    {
      // the leaf and the moved extent are rewritten
      auto t = create_transaction();
      remove(t, get_addr(0));
      move_extent(t, get_addr(2), get_addr(0), get_addr(1));
      {
	std::vector<CachedExtentRef> extents;
	{
	  auto t2 = create_read_test_transaction();
	  extents.emplace_back(get_lba_leaf(t2, get_addr(2)));
	  EXPECT_TRUE(extents.back()->is_stable_clean());
	  extents.emplace_back(get_extent(t2, get_addr(2), SIZE));
	}
	rewrite_extents(std::move(extents));
      }
      EXPECT_FALSE(t.t->is_conflicted());
      {
	auto t2 = create_read_test_transaction();
	EXPECT_EQ(
	  get_mapping_paddr(t, get_addr(0)),
	  get_mapping_paddr(t2, get_addr(2)));
      }
      submit_transaction(std::move(t));
      check();
    }
    {
      // another extent of the leaf is rewritten
      auto t = create_transaction();
      remove(t, get_addr(4));
      move_extent(t, get_addr(6), get_addr(4), get_addr(5));
      auto paddr = get_mapping_paddr(t, get_addr(4));
      rewrite_extent(get_addr(7), SIZE);
      EXPECT_FALSE(t.t->is_conflicted());
      EXPECT_EQ(get_mapping_paddr(t, get_addr(4)), paddr);
      submit_transaction(std::move(t));
      check();
    }
    {
      // the extent whose place was taken is rewritten
      auto t = create_transaction();
      remove(t, get_addr(8));
      move_extent(t, get_addr(10), get_addr(8), get_addr(9));
      auto paddr = get_mapping_paddr(t, get_addr(8));
      rewrite_extent(get_addr(8), SIZE);
      EXPECT_FALSE(t.t->is_conflicted());
      EXPECT_EQ(get_mapping_paddr(t, get_addr(8)), paddr);
      submit_transaction(std::move(t));
      check();
    }
    replay();
    check();
  });
}

// The cleaner rewrites an extent of which an open transaction keeps only a
// piece, and that piece is changed
TEST_P(tm_single_device_test_t, rewrite_split_and_changed_extent)
{
  run_async([this] {
    constexpr extent_len_t SIZE = 16 << 10;
    constexpr extent_len_t PIECE_SIZE = 4096;
    auto addr = get_laddr_hint(0);
    auto piece_addr = (addr + PIECE_SIZE).checked_to_laddr();
    disable_max_extent_size();
    {
      auto t = create_transaction();
      alloc_extent(t, addr, SIZE);
      submit_transaction(std::move(t));
    }
    {
      auto t = create_transaction();
      EXPECT_TRUE(remap_pin(t, get_pin(t, addr), PIECE_SIZE, PIECE_SIZE));
      mutate_addr(t, piece_addr, PIECE_SIZE);
      auto old_paddr = get_mapping_paddr(t, piece_addr);
      rewrite_extent(addr, SIZE);
      EXPECT_FALSE(t.t->is_conflicted());
      auto paddr = get_mapping_paddr(t, piece_addr);
      EXPECT_NE(paddr, old_paddr);
      {
	auto t2 = create_read_test_transaction();
	EXPECT_EQ(paddr, get_mapping_paddr(t2, addr).add_offset(PIECE_SIZE));
      }
      submit_transaction(std::move(t));
    }
    check();
    replay();
    check();
    enable_max_extent_size();
  });
}

// Like above, but the piece that is left of the extent is not changed, it is
// moved to another address
TEST_P(tm_single_device_test_t, rewrite_split_and_moved_extent)
{
  run_async([this] {
    constexpr extent_len_t SIZE = 16 << 10;
    constexpr extent_len_t PIECE_SIZE = 4096;
    auto addr = get_laddr_hint(0);
    auto piece_addr = (addr + PIECE_SIZE).checked_to_laddr();
    auto dst = get_laddr_hint(SIZE);
    auto next = get_laddr_hint(SIZE * 2);
    disable_max_extent_size();
    {
      auto t = create_transaction();
      alloc_extent(t, addr, SIZE);
      alloc_extent(t, next, SIZE);
      submit_transaction(std::move(t));
    }
    {
      auto t = create_transaction();
      EXPECT_TRUE(remap_pin(t, get_pin(t, addr), PIECE_SIZE, PIECE_SIZE));
      move_extent(t, piece_addr, dst, next);
      auto old_paddr = get_mapping_paddr(t, dst);
      rewrite_extent(addr, SIZE);
      EXPECT_FALSE(t.t->is_conflicted());
      auto paddr = get_mapping_paddr(t, dst);
      EXPECT_NE(paddr, old_paddr);
      {
	auto t2 = create_read_test_transaction();
	EXPECT_EQ(paddr, get_mapping_paddr(t2, addr).add_offset(PIECE_SIZE));
      }
      submit_transaction(std::move(t));
    }
    check();
    replay();
    check();
    enable_max_extent_size();
  });
}

// The trimmer writes back a changed extent, of which an open transaction
// changes only the mapping. With an RBM, the extent stays where it is.
TEST_P(tm_single_device_test_t, trim_cloned_extent)
{
  run_async([this] {
    constexpr extent_len_t SIZE = 4096;
    auto src = get_laddr_hint(0).with_local_clone_id(10);
    auto dst = get_laddr_hint(0).with_local_clone_id(20);
    {
      auto t = create_transaction();
      alloc_extent(t, src, SIZE);
      submit_transaction(std::move(t));
    }
    {
      auto t = create_transaction();
      change_addr(t, src, SIZE);
      submit_transaction(std::move(t));
    }
    {
      auto t = create_transaction();
      auto src_pin = get_pin(t, src);
      auto pos = get_end(t);
      clone_pin(t, std::move(pos), std::move(src_pin), dst);
      auto old_checksum = get_pin(t, src).get_checksum();
      rewrite_extent(src, SIZE, Transaction::src_t::TRIM_DIRTY);
      EXPECT_FALSE(t.t->is_conflicted());
      {
	auto t2 = create_read_test_transaction();
	auto pin = get_pin(t, src);
	auto new_pin = get_pin(t2, src);
	EXPECT_NE(new_pin.get_checksum(), old_checksum);
	EXPECT_EQ(pin.get_checksum(), new_pin.get_checksum());
	EXPECT_EQ(get_mapping_paddr(t, src), get_mapping_paddr(t2, src));
      }
      submit_transaction(std::move(t));
    }
    check();
    replay();
    check();
  });
}

// The trimmer is about to write back a changed extent inplace, and has put the
// new checksum into the LBA leaf, when another rewrite changes that leaf
TEST_P(tm_random_block_device_test_t, rewrite_during_inplace_trim)
{
  run_async([this] {
    constexpr extent_len_t SIZE = 4096;
    auto changed = get_laddr_hint(0);
    auto other = get_laddr_hint(SIZE);
    {
      auto t = create_transaction();
      alloc_extent(t, changed, SIZE);
      alloc_extent(t, other, SIZE);
      submit_transaction(std::move(t));
    }
    {
      auto t = create_transaction();
      change_addr(t, changed, SIZE);
      submit_transaction(std::move(t));
    }
    {
      test_transaction_t t{
	start_rewrite(changed, SIZE, Transaction::src_t::TRIM_DIRTY), {}};
      auto paddr = get_mapping_paddr(t, changed);
      auto old_checksum = get_pin(t, changed).get_checksum();
      update_lba_mappings(*t.t);
      auto checksum = get_pin(t, changed).get_checksum();
      EXPECT_NE(checksum, old_checksum);

      rewrite_extent(other, SIZE);
      EXPECT_FALSE(t.t->is_conflicted());
      EXPECT_EQ(get_pin(t, changed).get_checksum(), checksum);
      with_trans_intr(*t.t, [this](auto& trans) {
	return tm->submit_transaction_direct(trans);
      }).unsafe_get();

      auto t2 = create_read_test_transaction();
      EXPECT_EQ(get_mapping_paddr(t2, changed), paddr);
      EXPECT_EQ(get_pin(t2, changed).get_checksum(), checksum);
    }
    check();
    replay();
    check();
  });
}

// The cleaner changes an LBA leaf from which an open transaction has removed
// mappings
TEST_P(tm_single_device_test_t, replay_removal_after_rewrite)
{
  run_async([this] {
    constexpr extent_len_t SIZE = 4096;
    constexpr unsigned NUM = 3;
    auto get_addr = [](unsigned i) {
      return get_laddr_hint(uint64_t(i) * SIZE);
    };
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < NUM; ++i) {
	alloc_extent(t, get_addr(i), SIZE);
      }
      submit_transaction(std::move(t));
    }
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < NUM - 1; ++i) {
	remove(t, get_addr(i));
      }
      rewrite_extent(get_addr(NUM - 1), SIZE);
      EXPECT_FALSE(t.t->is_conflicted());
      submit_transaction(std::move(t));
    }
    check();
    replay();
    check();
  });
}

// If a rewrite splits a data extent, all of its extents replace the old ones
// in the cache.
TEST_P(tm_single_device_test_t, rewrite_and_split_extent)
{
  run_async([this] {
    using namespace crimson::os::seastore::lba;
    constexpr extent_len_t SIZE = 64 << 10;
    constexpr extent_len_t PIECE_SIZE = 8192; // see enable_max_extent_size()
    constexpr extent_len_t SMALL_SIZE = 4096;
    constexpr unsigned NUM_PIECES = SIZE / PIECE_SIZE;
    // enough for more than one LBA leaf
    constexpr unsigned NUM_SMALL = LEAF_NODE_CAPACITY * 2;

    auto addr = get_laddr_hint(0);
    disable_max_extent_size();
    alloc_extent_of_pieces(addr, PIECE_SIZE, NUM_PIECES);
    enable_max_extent_size();
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < NUM_SMALL; ++i) {
	alloc_extent(t, get_laddr_hint(SIZE + i * SMALL_SIZE), SMALL_SIZE);
      }
      submit_transaction(std::move(t));
    }

    // Rewrite the large extent, and the second LBA leaf with one of its
    // extents.
    laddr_t small_addr = L_ADDR_NULL;
    {
      LBALeafNodeRef leaf;
      std::vector<CachedExtentRef> extents;
      {
	auto t = create_read_test_transaction();
	small_addr = get_lba_leaf(t, addr)->get_node_meta().end;
	leaf = get_lba_leaf(t, small_addr);
	EXPECT_TRUE(leaf->is_stable_clean());
	extents.emplace_back(leaf);
	extents.emplace_back(get_extent(t, small_addr, SMALL_SIZE));
	extents.emplace_back(get_extent(t, addr, SIZE));
      }
      rewrite_extents(std::move(extents));

      auto t = create_read_test_transaction();
      EXPECT_FALSE(leaf->is_valid());
      EXPECT_NE(get_lba_leaf(t, small_addr).get(), leaf.get());
    }

    expect_split_into_pieces(addr, PIECE_SIZE, NUM_PIECES);
    check();

    {
      auto t = create_transaction();
      mutate_addr(t, (addr + PIECE_SIZE).checked_to_laddr(), PIECE_SIZE);
      mutate_addr(t, small_addr, SMALL_SIZE);
      submit_transaction(std::move(t));
      check();
    }
    replay();
    check();
  });
}

// The journal may still have a change of an extent that is gone, and whose
// segment is released and used again. Here, the journal was written by a version
// that didn't record the segments.
TEST_P(tm_single_device_test_t, replay_change_without_segment)
{
  if (epm->get_main_backend_type() != backend_type_t::SEGMENTED) {
    GTEST_SKIP() << "only segments are released";
  }
  run_async([this] {
    constexpr extent_len_t SIZE = 4096;
    // enough for the cleaner to have work at each restart
    constexpr int NUM_RESTARTS = 16;
    struct change_t {
      paddr_t paddr;
      segment_seq_t segment_seq;
      journal_seq_t journal_head; // before the change
    };
    std::vector<change_t> changes;
    auto addr = get_laddr_hint(0);
    int num_reused = 0;
    for (int i = 0; i < NUM_RESTARTS; ++i) {
      // each restart sets them again
      cache->set_segment_providers(
        std::vector<SegmentProvider*>(DEVICE_ID_MAX, nullptr));
      {
        auto t = create_transaction();
        alloc_extent(t, addr, SIZE);
        submit_transaction(std::move(t));
      }
      {
        auto t = create_transaction();
        mutate_addr(t, addr, SIZE);
        auto paddr = get_mapping_paddr(t, addr);
        changes.push_back({
          paddr,
          get_segment_seq(paddr),
          get_journal_trimmer().get_journal_head()});
        submit_transaction(std::move(t));
      }
      {
        auto t = create_transaction();
        remove(t, addr);
        submit_transaction(std::move(t));
      }
      for (auto &change : changes) {
        auto seq = get_segment_seq(change.paddr);
        if (seq != NULL_SEG_SEQ && seq != change.segment_seq &&
            change.journal_head >= get_journal_trimmer().get_dirty_tail()) {
          // the restart finds the change, and other content on the disk
          ++num_reused;
        }
      }
      replay();
      check();
    }
    EXPECT_GT(num_reused, 0);
  });
}

// The journal may still have a change of an extent that is gone, and whose
// segment is released
TEST_P(tm_single_device_test_t, replay_change_in_released_segment)
{
  if (epm->get_main_backend_type() != backend_type_t::SEGMENTED) {
    GTEST_SKIP() << "only segments are released";
  }
  run_async([this] {
    constexpr extent_len_t SIZE = 4096;
    // enough for the cleaner to have work at each restart
    constexpr int NUM_RESTARTS = 16;
    auto addr = get_laddr_hint(0);
    int num_released = 0;
    for (int i = 0; i < NUM_RESTARTS; ++i) {
      {
        auto t = create_transaction();
        alloc_extent(t, addr, SIZE);
        submit_transaction(std::move(t));
      }
      auto paddr = P_ADDR_NULL;
      {
        auto t = create_transaction();
        mutate_addr(t, addr, SIZE);
        paddr = get_mapping_paddr(t, addr);
        submit_transaction(std::move(t));
      }
      auto seq = get_segment_seq(paddr);
      EXPECT_NE(seq, NULL_SEG_SEQ);
      {
        auto t = create_transaction();
        remove(t, addr);
        submit_transaction(std::move(t));
      }
      replay();
      check();
      if (get_segment_seq(paddr) != seq) {
        // too early for the journal to be trimmed, the next restart finds the
        // change
        ++num_released;
      }
    }
    replay();
    check();
    EXPECT_GT(num_released, 0);
  });
}

// The cleaner may still find the backref of an extent after a clone has taken
// its laddr
TEST_P(tm_single_device_test_t, reclaim_extent_replaced_by_clone)
{
  if (epm->get_main_backend_type() != backend_type_t::SEGMENTED) {
    GTEST_SKIP() << "only segments are reclaimed";
  }
  run_async([this] {
    constexpr extent_len_t SIZE = 16 << 10;
    auto src = get_laddr_hint(0).with_local_clone_id(10);
    auto dst = get_laddr_hint(0).with_local_clone_id(20);
    disable_max_extent_size();
    {
      auto t = create_transaction();
      alloc_extent(t, src, SIZE);
      alloc_extent(t, dst, SIZE);
      submit_transaction(std::move(t));
    }
    auto old_paddr = P_ADDR_NULL;
    {
      auto t = create_transaction();
      old_paddr = get_mapping_paddr(t, dst);
      remove(t, dst);
      auto src_pin = get_pin(t, src);
      auto pos = get_end(t);
      clone_pin(t, std::move(pos), std::move(src_pin), dst);
      submit_transaction(std::move(t));
    }
    {
      auto t = tm->create_transaction(
	Transaction::src_t::CLEANER_MAIN,
	"test_reclaim_replaced_extent",
	CACHE_HINT_NOCACHE);
      auto extents = with_trans_intr(*t, [&](auto& trans) {
	return tm->get_extents_if_live(
	  trans, extent_types_t::TEST_BLOCK, old_paddr, dst, SIZE);
      }).unsafe_get();
      EXPECT_TRUE(extents.empty());
    }
    check();
    replay();
    check();
    enable_max_extent_size();
  });
}

// The cleaner may still have the old laddr of an extent that was moved
TEST_P(tm_single_device_test_t, reclaim_moved_extent)
{
  if (epm->get_main_backend_type() != backend_type_t::SEGMENTED) {
    GTEST_SKIP() << "only segments are reclaimed";
  }
  run_async([this] {
    static constexpr extent_len_t SIZE = 16 << 10;
    static constexpr extent_len_t BLOCK = 4 << 10;
    static constexpr unsigned NUM = 5;
    // there is room for another extent after each of them
    auto get_addr = [](unsigned i) {
      return get_laddr_hint(uint64_t(i) * SIZE * 2);
    };
    auto get_free_addr = [&get_addr](unsigned i) {
      return (get_addr(i) + SIZE).checked_to_laddr();
    };
    auto expect_live = [this](
      paddr_t paddr, laddr_t old_laddr, paddr_t new_paddr, laddr_t new_laddr) {
      auto t = tm->create_transaction(
	Transaction::src_t::CLEANER_MAIN,
	"test_reclaim_moved_extent",
	CACHE_HINT_NOCACHE);
      auto extents = with_trans_intr(*t, [&](auto& trans) {
	return tm->get_extents_if_live(
	  trans, extent_types_t::TEST_BLOCK, paddr, old_laddr, SIZE);
      }).unsafe_get();
      auto it = std::ranges::find_if(extents, [&](auto &extent) {
	return extent->get_paddr() == new_paddr;
      });
      ASSERT_TRUE(it != extents.end());
      auto extent = (*it)->cast<TestBlock>();
      EXPECT_EQ(extent->get_laddr(), new_laddr);
      EXPECT_EQ(extent->get_desc(), test_mappings[new_laddr].desc);
    };
    disable_max_extent_size();
    std::vector<paddr_t> paddrs;
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < NUM; ++i) {
	alloc_extent(t, get_addr(i), SIZE);
      }
      submit_transaction(std::move(t));
    }
    {
      auto t = create_read_test_transaction();
      for (unsigned i = 0; i < NUM; ++i) {
	paddrs.push_back(get_mapping_paddr(t, get_addr(i)));
      }
    }
    {
      auto t = create_transaction();
      move_extent(t, get_addr(0), get_free_addr(0), get_addr(1));
      submit_transaction(std::move(t));
    }
    expect_live(paddrs[0], get_addr(0), paddrs[0], get_free_addr(0));
    {
      // once more
      auto t = create_transaction();
      move_extent(t, get_free_addr(0), get_free_addr(1), get_addr(2));
      submit_transaction(std::move(t));
    }
    expect_live(paddrs[0], get_addr(0), paddrs[0], get_free_addr(1));
    {
      // another one takes its first place
      auto t = create_transaction();
      move_extent(t, get_addr(3), get_addr(0), get_addr(1));
      submit_transaction(std::move(t));
    }
    expect_live(paddrs[0], get_addr(0), paddrs[0], get_free_addr(1));
    expect_live(paddrs[3], get_addr(3), paddrs[3], get_addr(0));
    {
      // only a part of it is left, and that is moved
      auto src = (get_addr(2) + BLOCK).checked_to_laddr();
      auto t = create_transaction();
      ASSERT_TRUE(remap_pin(t, get_pin(t, get_addr(2)), BLOCK, BLOCK * 2));
      move_extent(t, src, get_free_addr(2), get_addr(4));
      submit_transaction(std::move(t));
    }
    expect_live(
      paddrs[2], get_addr(2), paddrs[2].add_offset(BLOCK), get_free_addr(2));
    check();
    replay();
    check();
    enable_max_extent_size();
  });
}

TEST_P(tm_single_device_test_t, random_writes_concurrent)
{
  test_random_writes_concurrent();
}

TEST_P(tm_multi_device_test_t, random_writes_concurrent)
{
  test_random_writes_concurrent();
}

TEST_P(tm_multi_tier_device_test_t, evict)
{
  test_evict();
}

// A transaction moves or splits the mapping of a promoted extent. The extent
// may be demoted while the transaction is still open.
TEST_P(tm_multi_tier_device_test_t, move_promoted_extent)
{
  run_async([this] {
    static constexpr extent_len_t SIZE = 16 << 10;
    static constexpr extent_len_t BLOCK = 4 << 10;
    static constexpr unsigned NUM = 4;
    // there is room for another extent after each of them
    auto get_addr = [](unsigned i) {
      return get_laddr_hint(uint64_t(i) * SIZE * 2);
    };
    auto get_free_addr = [&get_addr](unsigned i) {
      return (get_addr(i) + SIZE).checked_to_laddr();
    };
    disable_max_extent_size();
    {
      auto t = create_transaction();
      for (unsigned i = 0; i < NUM; ++i) {
	alloc_extent(t, get_addr(i), SIZE);
      }
      submit_transaction(std::move(t));
    }
    {
      auto res = demote_region(get_addr(0));
      EXPECT_EQ(res.demoted_size, 0U);
      EXPECT_EQ(res.evicted_size, SIZE * NUM);
      EXPECT_TRUE(res.complete);
    }

    // Demotes the extent that is at addr for all but t, and returns its paddr
    auto demote = [this](test_transaction_t &t, laddr_t addr) {
      auto res = demote_region(addr);
      EXPECT_EQ(res.demoted_size, SIZE);
      EXPECT_EQ(res.evicted_size, 0U);
      EXPECT_TRUE(res.complete);
      EXPECT_FALSE(t.t->is_conflicted());
      auto t2 = create_read_test_transaction();
      expect_cold(t2, addr);
      return get_mapping_paddr(t2, addr);
    };

    {
      // not demoted before the commit
      auto src = get_addr(0);
      auto dst = get_free_addr(0);
      promote_extent(src, SIZE);
      auto t = create_transaction();
      move_extent(t, src, dst, get_addr(1));
      submit_transaction(std::move(t));
      expect_promoted(dst);
      check();
      EXPECT_TRUE(check_usage());
      check_backrefs();

      auto t2 = create_transaction();
      demote(t2, dst);
      check();
      EXPECT_TRUE(check_usage());
      check_backrefs();
    }
    {
      auto src = get_addr(1);
      auto dst = get_free_addr(1);
      promote_extent(src, SIZE);
      auto t = create_transaction();
      move_extent(t, src, dst, get_addr(2));
      auto paddr = demote(t, src);
      expect_cold(t, dst);
      EXPECT_EQ(get_mapping_paddr(t, dst), paddr);
      submit_transaction(std::move(t));
      check();
      EXPECT_TRUE(check_usage());
      check_backrefs();
    }
    {
      // removed again after it was moved and demoted
      auto src = get_addr(2);
      auto dst = get_free_addr(2);
      promote_extent(src, SIZE);
      auto t = create_transaction();
      move_extent(t, src, dst, get_addr(3));
      demote(t, src);
      remove(t, dst);
      submit_transaction(std::move(t));
      check();
      EXPECT_TRUE(check_usage());
      check_backrefs();
    }
    {
      // only a part of the extent stays mapped
      auto src = get_addr(3);
      auto dst = (src + BLOCK).checked_to_laddr();
      promote_extent(src, SIZE);
      auto t = create_transaction();
      ASSERT_TRUE(remap_pin(t, get_pin(t, src), BLOCK, BLOCK * 2));
      auto paddr = demote(t, src);
      expect_cold(t, dst);
      EXPECT_EQ(get_mapping_paddr(t, dst), paddr.add_offset(BLOCK));
      submit_transaction(std::move(t));
      check();
      EXPECT_TRUE(check_usage());
      check_backrefs();
    }
    replay();
    check();
    enable_max_extent_size();
  });
}

// A transaction moves or splits the mapping of an extent on the cold tier, and
// the extent is promoted while the transaction is still open.
TEST_P(tm_multi_tier_device_test_t, promote_moved_extent)
{
  run_async([this] {
    static constexpr extent_len_t SIZE = 16 << 10;
    static constexpr extent_len_t BLOCK = 4 << 10;
    static constexpr unsigned NUM = 5;
    // there is room for two more extents after each of them
    auto get_addr = [](unsigned i, unsigned pos) {
      return get_laddr_hint(uint64_t(i * 3 + pos) * SIZE);
    };
    disable_max_extent_size();
    {
      std::vector<laddr_t> addrs;
      for (unsigned i = 0; i < NUM; ++i) {
	addrs.push_back(get_addr(i, 0));
      }
      alloc_cold_extents(addrs, SIZE);
    }

    // Promotes the extent that is at src for all but t, which has it at dst
    auto promote = [this](test_transaction_t &t, laddr_t src, laddr_t dst) {
      promote_extent(src, SIZE);
      EXPECT_FALSE(t.t->is_conflicted());
      expect_promoted(t, dst);
    };
    // Commits t, and demotes the extent that it has left at addr
    auto submit_and_demote = [this](
      test_transaction_t &&t, laddr_t addr, extent_len_t len) {
      submit_transaction(std::move(t));
      expect_promoted(addr);
      check();
      EXPECT_TRUE(check_usage());

      auto res = demote_region(addr);
      EXPECT_EQ(res.demoted_size, len);
      EXPECT_TRUE(res.complete);
      {
	auto t2 = create_read_test_transaction();
	expect_cold(t2, addr);
      }
      check();
      EXPECT_TRUE(check_usage());
    };

    {
      auto src = get_addr(0, 0);
      auto dst = get_addr(0, 1);
      auto t = create_transaction();
      move_extent(t, src, dst, get_addr(1, 0));
      promote(t, src, dst);
      submit_and_demote(std::move(t), dst, SIZE);
    }
    {
      // only a part of the extent stays mapped
      auto src = get_addr(1, 0);
      auto dst = (src + BLOCK).checked_to_laddr();
      auto t = create_transaction();
      ASSERT_TRUE(remap_pin(t, get_pin(t, src), BLOCK, BLOCK * 2));
      promote(t, src, dst);
      submit_and_demote(std::move(t), dst, BLOCK * 2);
    }
    {
      // moved again after the promotion
      auto src = get_addr(2, 0);
      auto dst = get_addr(2, 1);
      auto dst2 = get_addr(2, 2);
      auto t = create_transaction();
      move_extent(t, src, dst, get_addr(3, 0));
      promote(t, src, dst);
      move_extent(t, dst, dst2, get_addr(3, 0));
      expect_promoted(t, dst2);
      submit_and_demote(std::move(t), dst2, SIZE);
    }
    {
      // removed after the promotion
      auto src = get_addr(3, 0);
      auto dst = get_addr(3, 1);
      auto t = create_transaction();
      move_extent(t, src, dst, get_addr(4, 0));
      promote(t, src, dst);
      remove(t, dst);
      submit_transaction(std::move(t));
      check();
      EXPECT_TRUE(check_usage());
    }
    {
      // demoted and promoted again
      auto src = get_addr(4, 0);
      auto dst = (src + BLOCK).checked_to_laddr();
      promote_extent(src, SIZE);
      auto t = create_transaction();
      ASSERT_TRUE(remap_pin(t, get_pin(t, src), BLOCK, BLOCK * 2));
      EXPECT_EQ(demote_region(src).demoted_size, SIZE);
      expect_cold(t, dst);
      promote(t, src, dst);
      submit_and_demote(std::move(t), dst, BLOCK * 2);
    }
    check_backrefs();
    replay();
    check();
    enable_max_extent_size();
  });
}

// Transactions have read promoted extents, or have already removed them, when
// the extents are demoted.
TEST_P(tm_multi_tier_device_test_t, remove_demoted_extents)
{
  run_async([this] {
    static constexpr extent_len_t SIZE = 16 << 10;
    static constexpr unsigned NUM = 8;
    std::vector<laddr_t> addrs;
    for (unsigned i = 0; i < NUM; ++i) {
      addrs.push_back(get_laddr_hint(uint64_t(i) * SIZE));
    }
    disable_max_extent_size();
    alloc_cold_extents(addrs, SIZE);

    // The copies on the hot tier are in another order than the extents.
    auto promote = [this, &addrs](unsigned begin) {
      for (unsigned i = begin; i < NUM; ++i) {
	promote_extent(addrs[(i * 3) % NUM], SIZE);
      }
    };
    auto demote = [this, &addrs](unsigned num) {
      auto res = demote_region(addrs.front());
      EXPECT_EQ(res.demoted_size, SIZE * num);
      EXPECT_TRUE(res.complete);
    };

    promote(0);
    {
      auto t = create_transaction();
      for (auto &addr : addrs) {
	get_extent(t, addr, SIZE);
      }
      demote(NUM);
      EXPECT_FALSE(t.t->is_conflicted());
      remove(t, addrs.front());
      submit_transaction(std::move(t));
    }
    check();
    EXPECT_TRUE(check_usage());

    // all but the first one
    promote(1);
    {
      // An extent has its transactions sorted by their addresses, so at least
      // one of these isn't the first.
      auto t = create_transaction();
      auto t2 = create_transaction();
      for (unsigned i = 1; i < NUM - 1; ++i) {
	remove(t, addrs[i]);
	remove(t2, addrs[i]);
      }
      demote(NUM - 1);
      EXPECT_FALSE(t.t->is_conflicted());
      EXPECT_FALSE(t2.t->is_conflicted());
      submit_transaction(std::move(t));
    }
    {
      auto t = create_read_test_transaction();
      expect_cold(t, addrs.back());
    }
    check();
    EXPECT_TRUE(check_usage());
    check_backrefs();
    replay();
    check();
    enable_max_extent_size();
  });
}

// The cleaner is rewriting a promoted extent while it is demoted.
TEST_P(tm_multi_tier_device_test_t, demote_rewritten_extent)
{
  run_async([this] {
    static constexpr extent_len_t SIZE = 16 << 10;
    auto addr = get_laddr_hint(0);
    disable_max_extent_size();
    alloc_cold_extents({addr}, SIZE);
    auto demote = [this, addr] {
      EXPECT_EQ(demote_region(addr).demoted_size, SIZE);
      auto t = create_read_test_transaction();
      expect_cold(t, addr);
    };

    promote_extent(addr, SIZE);
    {
      auto t = start_rewrite(addr, SIZE);
      EXPECT_FALSE(t->is_conflicted());
      demote();
      EXPECT_TRUE(t->is_conflicted());
    }
    check();
    EXPECT_TRUE(check_usage());

    // the extent stays promoted if the cleaner is first
    promote_extent(addr, SIZE);
    rewrite_extent(addr, SIZE);
    expect_promoted(addr);
    check();
    EXPECT_TRUE(check_usage());
    demote();
    check();
    EXPECT_TRUE(check_usage());
    check_backrefs();
    replay();
    check();
    enable_max_extent_size();
  });
}

// An object has a promoted extent, and another one that is split when it is
// rewritten to the cold tier.
TEST_P(tm_multi_tier_device_test_t, demote_and_split_extent)
{
  run_async([this] {
    constexpr extent_len_t PIECE_SIZE = 8192; // see enable_max_extent_size()
    constexpr unsigned NUM_PIECES = 8;
    constexpr extent_len_t SIZE = PIECE_SIZE * NUM_PIECES;

    auto promoted = get_laddr_hint(0);
    auto hot = get_laddr_hint(SIZE);
    disable_max_extent_size();
    {
      auto t = create_transaction();
      alloc_extent(t, promoted, SIZE);
      submit_transaction(std::move(t));
    }
    demote_region(promoted);
    promote_extent(promoted, SIZE);
    alloc_extent_of_pieces(hot, PIECE_SIZE, NUM_PIECES);
    enable_max_extent_size();

    // it takes one transaction for each of them
    auto bucket = epm->get_logical_bucket();
    auto prefix = promoted.get_object_prefix();
    unsigned rounds = 0;
    while (bucket->is_cached(prefix)) {
      ASSERT_LT(rounds, 5U);
      bucket->demote().get();
      ++rounds;
    }
    EXPECT_GE(rounds, 2U);

    expect_split_into_pieces(hot, PIECE_SIZE, NUM_PIECES);
    {
      auto t = create_read_test_transaction();
      expect_cold(t, promoted);
      for (unsigned i = 0; i < NUM_PIECES; ++i) {
	expect_cold(t, (hot + i * PIECE_SIZE).checked_to_laddr());
      }
    }
    check();
    check_backrefs();
    replay();
    check();
  });
}

// Small objects that were never promoted are only evicted. The first cycle does
// not know their size. The next ones take as many of them as fit in a cycle.
TEST_P(tm_multi_tier_device_test_t, evict_many_small_objects)
{
  run_async([this] {
    constexpr extent_len_t SIZE = 4 << 10;
    constexpr unsigned NUM = 100;
    const uint64_t cycle_size = crimson::common::get_conf<Option::size_t>(
      "seastore_lbc_demote_size_per_cycle");
    ASSERT_GT(cycle_size, SIZE * NUM);
    auto get_addr = [](unsigned i) {
      return get_laddr_hint(0).with_local_object_id(100 + i);
    };
    for (unsigned i = 0; i < NUM; ++i) {
      auto t = create_transaction();
      alloc_extent(t, get_addr(i), SIZE);
      submit_transaction(std::move(t));
    }

    auto bucket = epm->get_logical_bucket();
    auto count_cached = [&] {
      unsigned count = 0;
      for (unsigned i = 0; i < NUM; ++i) {
	count += bucket->is_cached(get_addr(i).get_object_prefix());
      }
      return count;
    };
    EXPECT_EQ(count_cached(), NUM);
    bucket->demote().get();
    const auto left = count_cached();
    EXPECT_LT(left, NUM);
    // else this shows nothing
    ASSERT_GT(left, NUM / 2);
    bucket->demote().get();
    EXPECT_EQ(count_cached(), 0U);

    {
      auto t = create_read_test_transaction();
      for (unsigned i = 0; i < NUM; ++i) {
	expect_cold(t, get_addr(i));
      }
    }
    check();
    replay();
    check();
  });
}

// A block of an extent on the cold tier is damaged, and only another block of
// it has been read when the extent is promoted. The copy on the hot tier would
// get a checksum that matches, so there must not be one.
TEST_P(tm_multi_tier_device_test_t, promote_damaged_extent)
{
  run_async([this] {
    constexpr extent_len_t SIZE = 16 << 10;
    constexpr extent_len_t BLOCK = 4 << 10;
    auto addr = get_laddr_hint(0);
    const std::string contents(SIZE, 'a');
    disable_max_extent_size();
    alloc_data_extent(addr, SIZE, 'a');
    EXPECT_EQ(demote_region(addr).evicted_size, SIZE);
    ASSERT_TRUE(is_on_cold_tier(addr));
    replay();

    auto damaged = get_data_paddr(addr) + BLOCK * 2;
    flip_byte(damaged);
    {
      auto extent = load_data_extent(addr, 0, BLOCK);
      EXPECT_FALSE(extent->is_fully_loaded());
      EXPECT_FALSE(extent->is_damaged());
      promote_data_extent(extent);
    }
    EXPECT_TRUE(load_data_extent(addr, 0, SIZE)->is_damaged());
    ASSERT_TRUE(is_on_cold_tier(addr));
    EXPECT_FALSE(has_shadow(addr));
    EXPECT_TRUE(check_usage());

    // the same without the damage
    flip_byte(damaged);
    replay();
    {
      auto extent = load_data_extent(addr, 0, BLOCK);
      EXPECT_FALSE(extent->is_fully_loaded());
      promote_data_extent(extent);
    }
    EXPECT_FALSE(is_on_cold_tier(addr));
    EXPECT_TRUE(has_shadow(addr));
    EXPECT_TRUE(read_data_extent(addr, SIZE) == contents);
    replay();
    EXPECT_TRUE(read_data_extent(addr, SIZE) == contents);
    enable_max_extent_size();
  });
}

// A promoted extent is changed and then moved to another object. It still has
// its old copy on the cold tier, the new extent has none.
TEST_P(tm_multi_tier_device_test_t, move_changed_promoted_extent)
{
  run_async([this] {
    static constexpr extent_len_t SIZE = 16 << 10;
    constexpr extent_len_t OFFSET = 5000;
    const std::string change(100, 'b');
    auto contents = std::string(SIZE, 'a').replace(
      OFFSET, change.size(), change);
    auto get_addr = [](unsigned i) {
      return get_laddr_hint(0).with_local_clone_id((i + 1) * 10);
    };
    disable_max_extent_size();
    // clones 1 and 3 are free
    for (unsigned i : {0, 2, 4}) {
      alloc_data_extent(get_addr(i), SIZE, 'a');
    }
    EXPECT_EQ(demote_region(get_addr(0)).evicted_size, SIZE * 3);

    for (unsigned i : {0, 2}) {
      auto src = get_addr(i);
      auto dst = get_addr(i + 1);
      promote_data_extent(load_data_extent(src, 0, SIZE));
      change_data_extent(src, SIZE, OFFSET, change);
      if (i > 0) {
	// the copy on the cold tier is not in the cache
	replay();
      }
      EXPECT_TRUE(load_data_extent(src, 0, SIZE)->is_stable_dirty());
      ASSERT_FALSE(is_on_cold_tier(src));
      ASSERT_TRUE(has_shadow(src));

      move_clone(src, dst, get_addr(i + 2));
      EXPECT_FALSE(is_on_cold_tier(dst));
      EXPECT_FALSE(has_shadow(dst));
      EXPECT_TRUE(read_data_extent(dst, SIZE) == contents);
      EXPECT_TRUE(check_usage());
      check_backrefs();
    }
    replay();
    for (unsigned i : {0, 2}) {
      EXPECT_TRUE(read_data_extent(get_addr(i + 1), SIZE) == contents);
    }
    enable_max_extent_size();
  });
}

TEST_P(tm_multi_tier_device_test_t, test_update_mapping_during_commit)
{
  test_update_mapping_during_commit();
}

TEST_P(tm_single_device_test_t, parallel_extent_read)
{
  test_parallel_extent_read();
}

TEST_P(tm_single_device_intergrity_check_test_t, test_remap_pin)
{
  test_remap_pin();
}

TEST_P(tm_single_device_intergrity_check_test_t, test_clone_and_remap_pin)
{
  test_clone_and_remap_pin();
}

TEST_P(tm_single_device_test_t, test_overwrite_pin)
{
  test_overwrite_pin();
}

TEST_P(tm_single_device_intergrity_check_test_t, test_remap_pin_concurrent)
{
  test_remap_pin_concurrent();
}

TEST_P(tm_single_device_test_t, test_remap_pin_during_rewrite)
{
  test_remap_pin_during_rewrite();
}

TEST_P(tm_single_device_test_t, test_move_pin_during_rewrite)
{
  test_move_pin_during_rewrite(/* to_end: */ false);
}

TEST_P(tm_single_device_test_t, test_move_pin_to_end_during_rewrite)
{
  test_move_pin_during_rewrite(/* to_end: */ true);
}

TEST_P(tm_single_device_test_t, test_update_mappings_during_commit)
{
  test_update_mappings_during_commit();
}

TEST_P(tm_single_device_test_t, test_overwrite_pin_concurrent)
{
  test_overwrite_pin_concurrent();
}

INSTANTIATE_TEST_SUITE_P(
  transaction_manager_test,
  tm_single_device_test_t,
  ::testing::Combine(
    ::testing::Values (
      "segmented",
      "circularbounded"
    ),
    ::testing::Values(
      integrity_check_t::NONFULL_CHECK)
  )
);

INSTANTIATE_TEST_SUITE_P(
  transaction_manager_test,
  tm_single_device_intergrity_check_test_t,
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

INSTANTIATE_TEST_SUITE_P(
  transaction_manager_test,
  tm_multi_device_test_t,
  ::testing::Combine(
    ::testing::Values (
      "segmented"
    ),
    ::testing::Values(
      integrity_check_t::NONFULL_CHECK)
  )
);

INSTANTIATE_TEST_SUITE_P(
  transaction_manager_test,
  tm_multi_tier_device_test_t,
  ::testing::Combine(
    ::testing::Values (
      "segmented"
    ),
    ::testing::Values(
      integrity_check_t::NONFULL_CHECK)
  )
);

INSTANTIATE_TEST_SUITE_P(
  transaction_manager_test,
  tm_random_block_device_test_t,
  ::testing::Combine(
    ::testing::Values (
      "circularbounded"
    ),
    ::testing::Values(
      integrity_check_t::NONFULL_CHECK)
  )
);

#include "crimson/os/seastore/block_io_driver.h"
#ifdef HAVE_ZNS
#include "crimson/os/seastore/segment_manager/zbd.h"
#endif

TEST(transaction_manager_test, spdk_zbd_negative_test) {
  seastar_test_suite_t::seastar_env.run([] {
    return crimson::common::local_conf().set_val(
      "seastore_spdk_transport_id", "0000:01:00.0"
    ).then([] {
      EXPECT_THROW(
        make_block_io_driver("some_path", device_type_t::ZBD),
        std::invalid_argument
      );
#ifdef HAVE_ZNS
      // ZBDSegmentManager is only built with WITH_ZNS; its mount()/mkfs()
      // refuse the SPDK transport before touching the device.
      auto zbd_manager = std::make_unique<segment_manager::zbd::ZBDSegmentManager>(
        "some_path", device_type_t::ZBD, 0);
      return zbd_manager->mount().safe_then([] {
        ADD_FAILURE() << "ZBD mount() succeeded with the SPDK transport set";
      }).handle_error(
        [](const crimson::ct_error::input_output_error& e) {
          return seastar::now();
        },
        crimson::ct_error::assert_all("Unexpected error in ZBD mount test")
      ).then([zbd_manager = std::move(zbd_manager)]() mutable {
        device_config_t config;
        return zbd_manager->mkfs(config).safe_then([] {
          ADD_FAILURE() << "ZBD mkfs() succeeded with the SPDK transport set";
        }).handle_error(
          [](const crimson::ct_error::input_output_error& e) {
            return seastar::now();
          },
          crimson::ct_error::assert_all("Unexpected error in ZBD mkfs test")
        );
      });
#else
      return seastar::now();
#endif
    }).finally([] {
      // Restore the option on every path so later tests see the default.
      return crimson::common::local_conf().set_val(
        "seastore_spdk_transport_id", "");
    });
  });
}
