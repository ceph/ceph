// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <random>

#include <boost/iterator/counting_iterator.hpp>

#include "test/crimson/gtest_seastar.h"
#include "test/crimson/seastore/transaction_manager_test_state.h"

#include "crimson/os/seastore/cache.h"
#include "crimson/os/seastore/transaction_manager.h"
#include "crimson/os/seastore/onode_manager/staged-fltree/node_extent_manager/seastore.h"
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
    /// held by writers that run concurrently with others, released on
    /// submit so that the background work that follows can take the gate
    std::optional<writer_gate_t::units_t> writer_units;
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

  /// A writer holds the writer gate from creation to commit, tests that run
  /// writers concurrently must take it. Must run in a seastar thread.
  test_transaction_t create_gated_transaction() {
    auto units = tm->get_writer_gate().acquire().get();
    auto t = create_transaction();
    tm->get_writer_gate().set_holder(*t.t);
    t.writer_units = std::move(units);
    return t;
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
    return pin;
  }

  bool try_submit_transaction(test_transaction_t t) {
    using ertr = with_trans_ertr<TransactionManager::submit_transaction_iertr>;
    using ret = ertr::future<bool>;
    uint64_t write_seq = 0;
    bool success = submit_transaction_fut_with_seq(*t.t
    ).safe_then([&write_seq, &t](auto seq) -> ret {
      write_seq = seq;
      t.writer_units.reset();
      return ertr::make_ready_future<bool>(true);
    }).handle_error(
      [&t](const crimson::ct_error::eagain &e) {
	t.writer_units.reset();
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
              auto t = create_gated_transaction();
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
      ceph_abort_msg("try_read_pin returned null");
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
    auto o_laddr = opin.get_key();
    auto o_paddr = opin.get_val();
    auto o_len = opin.get_length();
    auto res = with_trans_intr(*(t.t), [&](auto& trans) {
      return _overwrite_pin(
        trans, std::move(opin), new_offset, new_len, bl);
    }).handle_error(crimson::ct_error::eagain::handle([] {
      return _overwrite_pin_iertr::make_ready_future<overwrite_pin_ret_bare_t>();
    }), crimson::ct_error::pass_further_all{}).unsafe_get();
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
        ceph_abort_msg("try_read_pin returned null");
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
        ceph_abort_msg("try_read_pin returned null");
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

	    auto t = create_gated_transaction();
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

  TestBlockRef replace_data_extent(
    test_transaction_t &t,
    LBAMapping &&pin,
    const ceph::bufferlist &bl) {
    auto laddr = pin.get_key();
    auto len = pin.get_length();
    auto ext = with_trans_intr(*(t.t), [&](auto &trans) {
      return tm->replace_data_extent<TestBlock>(trans, std::move(pin), bl);
    }).unsafe_get();
    EXPECT_TRUE(ext);
    EXPECT_EQ(ext->get_laddr(), laddr);
    EXPECT_EQ(ext->get_length(), len);
    test_mappings.update(laddr, ext->get_desc(), t.mapping_delta);
    return ext;
  }

  void test_replace_data_extent() {
    run_async([this] {
      constexpr extent_len_t BSIZE = 4 << 10;
      const std::array<laddr_t, 3> addrs = {
        get_laddr_hint(0),
        get_laddr_hint(BSIZE),
        get_laddr_hint(BSIZE * 2),
      };

      // Allocate 3 adjacent 4 KiB direct, unshared data extents.
      {
        auto t = create_transaction();
        for (size_t i = 0; i < addrs.size(); ++i) {
          auto ext = alloc_extent(t, addrs[i], BSIZE, static_cast<char>('a' + i));
          ASSERT_EQ(ext->get_laddr(), addrs[i]);
          ASSERT_EQ(ext->get_length(), BSIZE);
        }
        submit_transaction(std::move(t));
      }
      check();

      // Record initial paddrs.
      std::array<paddr_t, 3> paddrs;
      {
        auto t = create_transaction();
        for (size_t i = 0; i < addrs.size(); ++i) {
          paddrs[i] = get_pin(t, addrs[i]).get_val();
        }
      }

      // 1. Cached replacement of the middle extent.
      {
        auto t = create_transaction();
        auto pin = get_pin(t, addrs[1]);
        ASSERT_TRUE(pin.is_real());
        ASSERT_FALSE(pin.is_pending());
        ASSERT_FALSE(pin.is_clone());
        ASSERT_FALSE(pin.has_shadow_val());
        ceph::bufferlist bl;
        bl.append(ceph::bufferptr(ceph::buffer::create_small_page_aligned(BSIZE)));
        memset(bl.c_str(), 'x', BSIZE);
        replace_data_extent(t, std::move(pin), bl);
        submit_transaction(std::move(t));
      }
      {
        auto t = create_transaction();
        EXPECT_EQ(get_pin(t, addrs[0]).get_val(), paddrs[0]);
        auto new_paddr = get_pin(t, addrs[1]).get_val();
        EXPECT_NE(new_paddr, paddrs[1]);
        paddrs[1] = new_paddr;
        EXPECT_EQ(get_pin(t, addrs[2]).get_val(), paddrs[2]);
      }
      check();

      // 2. Restart to clear cache, verify replay + usage, then replace the
      //    middle extent while it is absent from cache (cold retire path).
      replay();
      {
        auto t = create_transaction();
        auto pin = get_pin(t, addrs[1]);
        ASSERT_EQ(pin.get_val(), paddrs[1]);
        ceph::bufferlist bl;
        bl.append(ceph::bufferptr(ceph::buffer::create_small_page_aligned(BSIZE)));
        memset(bl.c_str(), 'y', BSIZE);
        replace_data_extent(t, std::move(pin), bl);
        submit_transaction(std::move(t));
      }
      {
        auto t = create_transaction();
        EXPECT_EQ(get_pin(t, addrs[0]).get_val(), paddrs[0]);
        auto new_paddr = get_pin(t, addrs[1]).get_val();
        EXPECT_NE(new_paddr, paddrs[1]);
        paddrs[1] = new_paddr;
        EXPECT_EQ(get_pin(t, addrs[2]).get_val(), paddrs[2]);
      }
      check();
      replay();
      check();

      // 3. Repeated replacements across all 3 slots, alternating cached and
      //    post-replay cold replacements to verify LBA deltas & backref usage.
      for (unsigned iter = 0; iter < 12; ++iter) {
        auto idx = iter % addrs.size();
        {
          auto t = create_transaction();
          auto pin = get_pin(t, addrs[idx]);
          auto prev = pin.get_val();
          ceph::bufferlist bl;
          bl.append(ceph::bufferptr(ceph::buffer::create_small_page_aligned(BSIZE)));
          memset(bl.c_str(), static_cast<char>('0' + iter), BSIZE);
          replace_data_extent(t, std::move(pin), bl);
          submit_transaction(std::move(t));
          auto rt = create_transaction();
          EXPECT_NE(get_pin(rt, addrs[idx]).get_val(), prev);
        }
        if (iter % 4 == 3) {
          replay();
          check();
        }
      }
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

	    auto t = create_gated_transaction();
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

// A READ transaction runs next to the writer. Once a writer commits over an
// extent the reader accessed, the reader has to see that it is stale.
TEST_P(tm_single_device_test_t, reader_stale_after_writer_mutates_extent)
{
  constexpr size_t SIZE = 4096;
  run_async([this] {
    laddr_t ADDR = get_laddr_hint(0xFF * SIZE);
    {
      auto t = create_transaction();
      alloc_extent(t, ADDR, SIZE, 'a');
      submit_transaction(std::move(t));
    }

    auto reader = create_read_test_transaction();
    auto ext = get_extent(reader, ADDR, SIZE);
    ASSERT_TRUE(ext->is_valid());
    EXPECT_FALSE(reader.t->is_reader_stale());

    {
      auto t = create_transaction();
      mutate_addr(t, ADDR, SIZE);
      submit_transaction(std::move(t));
    }

    EXPECT_FALSE(ext->is_valid());
    EXPECT_TRUE(reader.t->is_reader_stale());

    // a reader that starts after the commit is not affected
    auto reader2 = create_read_test_transaction();
    auto ext2 = get_extent(reader2, ADDR, SIZE);
    EXPECT_TRUE(ext2->is_valid());
    EXPECT_FALSE(reader2.t->is_reader_stale());
  });
}

// Same, for the RootBlock: it is reached through Cache::get_root(), which
// must put it in the reader's set.
TEST_P(tm_single_device_test_t, reader_stale_after_writer_mutates_root)
{
  run_async([this] {
    auto reader = create_read_test_transaction();
    with_trans_intr(*reader.t, [this](auto &trans) {
      return tm->read_meta_onode_root(trans);
    }).unsafe_get();
    auto root = reader.t->peek_root();
    ASSERT_TRUE(root);
    ASSERT_TRUE(root->is_valid());
    EXPECT_FALSE(reader.t->is_reader_stale());

    {
      auto t = create_transaction();
      with_trans_intr(*t.t, [this](auto &trans) {
        return tm->read_meta_onode_root(trans);
      }).unsafe_get();
      tm->write_meta_onode_root(*t.t, get_laddr_hint(0));
      submit_transaction(std::move(t));
    }

    EXPECT_FALSE(root->is_valid());
    EXPECT_TRUE(reader.t->is_reader_stale());

    auto reader2 = create_read_test_transaction();
    with_trans_intr(*reader2.t, [this](auto &trans) {
      return tm->read_meta_onode_root(trans);
    }).unsafe_get();
    EXPECT_FALSE(reader2.t->is_reader_stale());
  });
}

// Going stale has to interrupt the reader, not just be observable: the next
// access returns eagain so that repeat_eagain runs the read again, and the
// retry reads the committed value instead of the stale one.
TEST_P(tm_single_device_test_t, stale_reader_is_retried)
{
  constexpr size_t SIZE = 4096;
  run_async([this] {
    laddr_t ADDR = get_laddr_hint(0xFE * SIZE);
    {
      auto t = create_transaction();
      alloc_extent(t, ADDR, SIZE, 'a');
      submit_transaction(std::move(t));
    }

    unsigned attempts = 0;
    seastar::promise<> tracked;
    seastar::promise<> mutated;
    auto reader = repeat_eagain([this, ADDR, &attempts, &tracked, &mutated] {
      ++attempts;
      return seastar::do_with(
        create_read_test_transaction(),
        [this, ADDR, &attempts, &tracked, &mutated](auto &t) {
          return with_trans_intr(
            *t.t,
            [this, ADDR, &attempts, &tracked, &mutated](auto &trans) {
              return tm->read_extent<TestBlock>(trans, ADDR, SIZE
              ).si_then([&attempts, &tracked, &mutated](auto) {
                // suspend the first attempt while the writer commits
                if (attempts == 1) {
                  tracked.set_value();
                  return trans_intr::make_interruptible(
                    mutated.get_future());
                }
                return trans_intr::make_interruptible(seastar::now());
              }).si_then([this, ADDR, &trans] {
                return tm->read_extent<TestBlock>(trans, ADDR, SIZE
                ).discard_result();
              });
            });
        });
    }).handle_error(
      crimson::ct_error::assert_all("reader should have been retried")
    );

    // the reader tracked the extent, now invalidate it under its feet
    tracked.get_future().get();
    {
      auto t = create_transaction();
      mutate_addr(t, ADDR, SIZE);
      submit_transaction(std::move(t));
    }
    mutated.set_value();
    std::move(reader).get();

    EXPECT_EQ(attempts, 2u);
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
  run_async([&, this] {
    seastar::parallel_for_each(
      boost::make_counting_iterator(0u),
      boost::make_counting_iterator(max),
      [&, this](auto idx) {
        return seastar::async([&, this] {
          // a writer holds the gate from creation to commit, background
          // work would need it too
          auto units = tm->get_writer_gate().acquire().get();
          allocate_sequentially(BSIZE, num, false).get();
        });
    }).get();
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

TEST_P(tm_single_device_test_t, test_overwrite_pin_concurrent)
{
  test_overwrite_pin_concurrent();
}

TEST_P(tm_single_device_test_t, delta_crc_check_replay)
{
  constexpr size_t SIZE = 4096;
  run_async([this] {
    auto restore = seastar::defer([] {
      crimson::common::local_conf().set_val(
        "seastore_delta_crc_check", "false").get();
    });
    crimson::common::local_conf().set_val(
      "seastore_delta_crc_check", "true").get();
    replay();

    for (int i = 0; i < 8; ++i) {
      laddr_t addr = get_laddr_hint((0x100 + i) * SIZE);
      auto t = create_transaction();
      auto extent = alloc_extent(t, addr, SIZE, static_cast<char>('a' + i));
      ASSERT_EQ(addr, extent->get_laddr());
      submit_transaction(std::move(t));
    }
    for (int i = 0; i < 8; ++i) {
      laddr_t addr = get_laddr_hint((0x100 + i) * SIZE);
      auto t = create_transaction();
      auto ext = get_extent(t, addr, SIZE);
      mutate_extent(t, ext);
      submit_transaction(std::move(t));
    }
    replay();
    check();
  });
}

TEST_P(tm_single_device_intergrity_check_test_t, test_replace_data_extent)
{
  test_replace_data_extent();
}

TEST_P(tm_single_device_test_t, zero_cow_onode_and_lba)
{
  using onode::SeastoreNodeExtent;
  run_async([this] {
    // 1. Allocate & commit a 16 KiB SeastoreNodeExtent
    laddr_t onode_laddr = get_laddr_hint(0x200 * 4096);
    std::vector<char> orig_onode;
    checksum_t orig_onode_crc = 0;
    {
      auto t = create_transaction();
      auto ext = with_trans_intr(*t.t, [&](auto &trans) {
        return tm->alloc_non_data_extent<SeastoreNodeExtent>(trans, laddr_hint_t{onode_laddr}, 16384);
      }).unsafe_get();
      onode_laddr = ext->get_laddr();
      std::memset(ext->get_bptr().c_str(), 'A', 16384);
      orig_onode.assign(ext->get_bptr().c_str(), ext->get_bptr().c_str() + 16384);
      orig_onode_crc = ext->calc_crc32c();
      submit_transaction(std::move(t));
    }

    // 2. Solo MUTATE borrows SeastoreNodeExtent buffer; abort restores bit-for-bit
    {
      auto t = create_transaction();
      auto prior = with_trans_intr(*t.t, [&](auto &trans) {
        return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
      }).unsafe_get().extent;
      auto mut = cache->duplicate_for_write(*t.t, prior)->cast<SeastoreNodeExtent>();
      ASSERT_TRUE(mut->is_borrowed_buffer());
      ASSERT_EQ(mut->get_bptr().c_str(), prior->get_bptr().c_str());

      auto nem = mut->get_mutable();
      auto sub = nem.get_mutable_relative(512, 432);
      std::memset(sub.get_write(), 'B', 432);
      std::memset(sub.get_write(), 'C', 128);
      char patch[64];
      std::memset(patch, 'D', sizeof(patch));
      nem.copy_in_relative(2048, patch, sizeof(patch));
      nem.shift_relative(2048, 64, 32);
      nem.set_relative(4096, 'E', 100);
      // Drop t without committing
    }
    {
      auto tr = create_read_test_transaction();
      auto ext = with_trans_intr(*tr.t, [&](auto &trans) {
        return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
      }).unsafe_get().extent;
      ASSERT_EQ(std::memcmp(orig_onode.data(), ext->get_bptr().c_str(), 16384), 0);
      ASSERT_EQ(ext->calc_crc32c(), orig_onode_crc);
    }

    // 3. Concurrent READ materializes SeastoreNodeExtent prior bit-for-bit while writer retains buffer
    {
      auto tw = create_transaction();
      auto prior = with_trans_intr(*tw.t, [&](auto &trans) {
        return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
      }).unsafe_get().extent;
      auto mut = cache->duplicate_for_write(*tw.t, prior)->cast<SeastoreNodeExtent>();
      ASSERT_TRUE(mut->is_borrowed_buffer());
      const char *borrowed_ptr = mut->get_bptr().c_str();
      ASSERT_EQ(borrowed_ptr, prior->get_bptr().c_str());

      auto nem = mut->get_mutable();
      nem.set_relative(1024, 'Z', 256);

      // Creating an unrelated READ transaction must NOT eagerly materialize
      auto tr = create_read_test_transaction();
      ASSERT_TRUE(mut->is_borrowed_buffer());
      ASSERT_EQ(prior->get_bptr().c_str(), borrowed_ptr);

      // Reading the borrowed extent lazily materializes prior bit-for-bit
      auto read_ext = with_trans_intr(*tr.t, [&](auto &trans) {
        return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
      }).unsafe_get().extent;
      ASSERT_EQ(read_ext.get(), prior.get());
      ASSERT_FALSE(mut->is_borrowed_buffer());
      ASSERT_EQ(mut->get_bptr().c_str(), borrowed_ptr);
      ASSERT_NE(prior->get_bptr().c_str(), borrowed_ptr);
      ASSERT_EQ(std::memcmp(orig_onode.data(), prior->get_bptr().c_str(), 16384), 0);
      ASSERT_EQ(prior->calc_crc32c(), orig_onode_crc);
      ASSERT_EQ(mut->get_bptr().c_str()[1024], 'Z');

      // While tr holds prior (active_readers > 0), a new writer cannot borrow prior
      tw.t.reset();
      ASSERT_GT(prior->get_active_readers(), 0u);
      {
        auto tw2 = create_transaction();
        auto mut2 = cache->duplicate_for_write(*tw2.t, prior)->cast<SeastoreNodeExtent>();
        ASSERT_FALSE(mut2->is_borrowed_buffer());
        ASSERT_NE(mut2->get_bptr().c_str(), prior->get_bptr().c_str());
      }
      // Once tr destructs, active_readers returns to 0 and borrowing works again
      tr.t.reset();
      ASSERT_EQ(prior->get_active_readers(), 0u);
    }

    // 4. Retire after borrow + abort restores prior bit-for-bit
    {
      auto t = create_transaction();
      auto prior = with_trans_intr(*t.t, [&](auto &trans) {
        return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
      }).unsafe_get().extent;
      auto mut = cache->duplicate_for_write(*t.t, prior)->cast<SeastoreNodeExtent>();
      ASSERT_TRUE(mut->is_borrowed_buffer());
      auto nem = mut->get_mutable();
      nem.set_relative(256, 'Q', 128);
      cache->retire_extent(*t.t, mut);
      ASSERT_FALSE(mut->is_borrowed_buffer());
      // Drop t without committing
    }
    {
      auto tr = create_read_test_transaction();
      auto ext = with_trans_intr(*tr.t, [&](auto &trans) {
        return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
      }).unsafe_get().extent;
      ASSERT_EQ(std::memcmp(orig_onode.data(), ext->get_bptr().c_str(), 16384), 0);
      ASSERT_EQ(ext->calc_crc32c(), orig_onode_crc);
    }

    // 5. Weak READ and concurrent second write eagerly materialize borrowed extents
    {
      auto tw = create_transaction();
      auto prior = with_trans_intr(*tw.t, [&](auto &trans) {
        return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
      }).unsafe_get().extent;
      auto mut = cache->duplicate_for_write(*tw.t, prior)->cast<SeastoreNodeExtent>();
      ASSERT_TRUE(mut->is_borrowed_buffer());
      mut->get_mutable().set_relative(512, 'W', 64);

      auto tw_weak = tm->create_transaction(
        Transaction::src_t::READ, "test_weak_read", CACHE_HINT_TOUCH, true);
      ASSERT_FALSE(mut->is_borrowed_buffer());
      ASSERT_EQ(std::memcmp(orig_onode.data(), prior->get_bptr().c_str(), 16384), 0);
      ASSERT_EQ(mut->get_bptr().c_str()[512], 'W');

      // While weak read is active, a new writer cannot borrow
      tw.t.reset();
      {
        auto tw2 = create_transaction();
        auto mut2 = cache->duplicate_for_write(*tw2.t, prior)->cast<SeastoreNodeExtent>();
        ASSERT_FALSE(mut2->is_borrowed_buffer());
      }
      tw_weak.reset();

      // Second write transaction also eagerly materializes and suppresses borrowing
      auto tw3 = create_transaction();
      auto mut3 = cache->duplicate_for_write(*tw3.t, prior)->cast<SeastoreNodeExtent>();
      ASSERT_TRUE(mut3->is_borrowed_buffer());
      mut3->get_mutable().set_relative(768, 'X', 64);
      auto tw4 = create_transaction();
      ASSERT_FALSE(mut3->is_borrowed_buffer());
      ASSERT_EQ(std::memcmp(orig_onode.data(), prior->get_bptr().c_str(), 16384), 0);
      ASSERT_EQ(mut3->get_bptr().c_str()[768], 'X');
    }

    // 6. Direct UndoArena overflow, pointer stability, alignment, and reset
    {
      crimson::common::UndoArena arena(4096);
      struct rec_t {
        uint64_t a;
        uint32_t b;
      };
      std::vector<rec_t*> ptrs;
      for (uint64_t i = 0; i < 600; ++i) {
        auto *p = arena.make<rec_t>(rec_t{i * 17, static_cast<uint32_t>(i)});
        ASSERT_EQ(reinterpret_cast<uintptr_t>(p) % alignof(rec_t), 0u);
        ptrs.push_back(p);
      }
      // Single allocation larger than initial_cap
      void *big = arena.alloc(16384, 16);
      ASSERT_EQ(reinterpret_cast<uintptr_t>(big) % 16, 0u);
      std::memset(big, 0x5a, 16384);
      // Earlier pointers must remain intact across overflow chunks
      for (uint64_t i = 0; i < 600; ++i) {
        ASSERT_EQ(ptrs[i]->a, i * 17);
        ASSERT_EQ(ptrs[i]->b, static_cast<uint32_t>(i));
      }
      ASSERT_GT(arena.used_bytes(), 16384u);
      arena.reset();
      ASSERT_EQ(arena.used_bytes(), 0u);
    }
  });
}

TEST_P(tm_single_device_test_t, zero_cow_undo_cap_and_metrics)
{
  using onode::SeastoreNodeExtent;
  run_async([this] {
    laddr_t onode_laddr = get_laddr_hint(0x300 * 4096);
    std::vector<char> orig_onode;
    checksum_t orig_crc = 0;
    {
      auto t = create_transaction();
      auto ext = with_trans_intr(*t.t, [&](auto &trans) {
        return tm->alloc_non_data_extent<SeastoreNodeExtent>(
          trans, laddr_hint_t{onode_laddr}, 16384);
      }).unsafe_get();
      onode_laddr = ext->get_laddr();
      for (size_t i = 0; i < 16384; ++i) {
        ext->get_bptr().c_str()[i] = static_cast<char>('A' + (i % 26));
      }
      orig_onode.assign(ext->get_bptr().c_str(), ext->get_bptr().c_str() + 16384);
      orig_crc = ext->calc_crc32c();
      submit_transaction(std::move(t));
    }

    // 1. Incremental mutations exceeding extent_len / 2 trigger UNDO_CAP detach
    {
      auto before = cache->get_zero_cow_stats();
      auto tw = create_transaction();
      auto prior = with_trans_intr(*tw.t, [&](auto &trans) {
        return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
      }).unsafe_get().extent;
      auto mut = cache->duplicate_for_write(*tw.t, prior)->cast<SeastoreNodeExtent>();
      ASSERT_TRUE(mut->is_borrowed_buffer());
      const char *borrowed_ptr = mut->get_bptr().c_str();
      ASSERT_EQ(borrowed_ptr, prior->get_bptr().c_str());
      ASSERT_EQ(cache->get_zero_cow_stats().borrowed, before.borrowed + 1);

      auto nem = mut->get_mutable();
      // First 4096B mutation is below 8192B cap -> stays borrowed
      nem.set_relative(0, 'X', 4096);
      ASSERT_TRUE(mut->is_borrowed_buffer());
      ASSERT_GT(cache->get_undo_arena_used_bytes(), 0u);
      ASSERT_EQ(cache->get_zero_cow_stats().detached_undo_cap,
                before.detached_undo_cap);

      // Next 4096B mutation pushes recorded_bytes + sizeof(node_t) + 4096 > 8192
      // -> detaches prior with undo replayed, keeps mut buffer at same address
      nem.set_relative(4096, 'Y', 4096);
      ASSERT_FALSE(mut->is_borrowed_buffer());
      ASSERT_EQ(mut->get_bptr().c_str(), borrowed_ptr);
      ASSERT_NE(prior->get_bptr().c_str(), borrowed_ptr);
      ASSERT_EQ(cache->get_zero_cow_stats().detached_undo_cap,
                before.detached_undo_cap + 1);
      // UndoArena must reclaim immediately while tw is still open
      ASSERT_EQ(cache->get_undo_arena_used_bytes(), 0u);

      // Prior must be bit-for-bit restored; mut must contain both 'X' and 'Y'
      ASSERT_EQ(std::memcmp(orig_onode.data(), prior->get_bptr().c_str(), 16384), 0);
      ASSERT_EQ(prior->calc_crc32c(), orig_crc);
      ASSERT_EQ(mut->get_bptr().c_str()[0], 'X');
      ASSERT_EQ(mut->get_bptr().c_str()[4095], 'X');
      ASSERT_EQ(mut->get_bptr().c_str()[4096], 'Y');
      ASSERT_EQ(mut->get_bptr().c_str()[8191], 'Y');
      ASSERT_EQ(mut->get_bptr().c_str()[8192], orig_onode[8192]);

      // Further mutations after detach proceed cleanly on mut without affecting prior
      nem.set_relative(8192, 'Z', 4096);
      ASSERT_EQ(std::memcmp(orig_onode.data(), prior->get_bptr().c_str(), 16384), 0);
      ASSERT_EQ(mut->get_bptr().c_str()[8192], 'Z');
      // Drop tw without committing -> undo_arena must reset cleanly
    }
    ASSERT_EQ(cache->get_undo_arena_used_bytes(), 0u);

    // 2. Full-extent get_write() immediately detaches via UNDO_CAP with 0 arena alloc
    {
      auto before = cache->get_zero_cow_stats();
      auto tw = create_transaction();
      auto prior = with_trans_intr(*tw.t, [&](auto &trans) {
        return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
      }).unsafe_get().extent;
      auto mut = cache->duplicate_for_write(*tw.t, prior)->cast<SeastoreNodeExtent>();
      ASSERT_TRUE(mut->is_borrowed_buffer());
      auto nem = mut->get_mutable();
      char *w = nem.get_write();
      ASSERT_FALSE(mut->is_borrowed_buffer());
      ASSERT_EQ(cache->get_zero_cow_stats().detached_undo_cap,
                before.detached_undo_cap + 1);
      ASSERT_EQ(cache->get_undo_arena_used_bytes(), 0u);
      std::memset(w, 'F', 16384);
      ASSERT_EQ(std::memcmp(orig_onode.data(), prior->get_bptr().c_str(), 16384), 0);
      ASSERT_EQ(prior->calc_crc32c(), orig_crc);
    }
    ASSERT_EQ(cache->get_undo_arena_used_bytes(), 0u);

    // 3. Verify reader, concurrent-txn, and abort/retire counters
    {
      auto before = cache->get_zero_cow_stats();
      // Reader materialization counter
      {
        auto tw = create_transaction();
        auto prior = with_trans_intr(*tw.t, [&](auto &trans) {
          return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
        }).unsafe_get().extent;
        auto mut = cache->duplicate_for_write(*tw.t, prior)->cast<SeastoreNodeExtent>();
        mut->get_mutable().set_relative(128, 'R', 64);
        auto tr = create_read_test_transaction();
        (void)with_trans_intr(*tr.t, [&](auto &trans) {
          return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
        }).unsafe_get();
        ASSERT_FALSE(mut->is_borrowed_buffer());
        ASSERT_EQ(cache->get_zero_cow_stats().materialized_reader,
                  before.materialized_reader + 1);
        // UndoArena must reclaim immediately while tw is still open
        ASSERT_EQ(cache->get_undo_arena_used_bytes(), 0u);
      }
      ASSERT_EQ(cache->get_undo_arena_used_bytes(), 0u);

      // Retire counter + no double-count on subsequent abort
      {
        auto b_ret = cache->get_zero_cow_stats();
        auto tw = create_transaction();
        auto prior = with_trans_intr(*tw.t, [&](auto &trans) {
          return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
        }).unsafe_get().extent;
        auto mut = cache->duplicate_for_write(*tw.t, prior)->cast<SeastoreNodeExtent>();
        mut->get_mutable().set_relative(64, 'T', 64);
        cache->retire_extent(*tw.t, mut);
        ASSERT_FALSE(mut->is_borrowed_buffer());
        ASSERT_EQ(cache->get_undo_arena_used_bytes(), 0u);
        ASSERT_EQ(cache->get_zero_cow_stats().undone_abort_retire,
                  b_ret.undone_abort_retire + 1);
        // Abort tw -> must NOT double-count undone_abort_retire
        tw.t.reset();
        ASSERT_EQ(cache->get_zero_cow_stats().undone_abort_retire,
                  b_ret.undone_abort_retire + 1);
      }

      // Multi-extent borrow: detaching one must NOT reset arena while another is still borrowed
      {
        laddr_t onode_laddr2 = L_ADDR_NULL;
        std::vector<char> orig_onode2;
        {
          auto t = create_transaction();
          auto ext2 = with_trans_intr(*t.t, [&](auto &trans) {
            return tm->alloc_non_data_extent<SeastoreNodeExtent>(
              trans, laddr_hint_t::create_global_md_hint(), 16384);
          }).unsafe_get();
          onode_laddr2 = ext2->get_laddr();
          std::memset(ext2->get_bptr().c_str(), 'M', 16384);
          orig_onode2.assign(ext2->get_bptr().c_str(), ext2->get_bptr().c_str() + 16384);
          submit_transaction(std::move(t));
        }
        {
          auto tw = create_transaction();
          auto p1 = with_trans_intr(*tw.t, [&](auto &trans) {
            return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
          }).unsafe_get().extent;
          auto p2 = with_trans_intr(*tw.t, [&](auto &trans) {
            return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr2, 16384);
          }).unsafe_get().extent;
          auto m1 = cache->duplicate_for_write(*tw.t, p1)->cast<SeastoreNodeExtent>();
          auto m2 = cache->duplicate_for_write(*tw.t, p2)->cast<SeastoreNodeExtent>();
          ASSERT_TRUE(m1->is_borrowed_buffer());
          ASSERT_TRUE(m2->is_borrowed_buffer());
          m1->get_mutable().set_relative(0, '1', 4096);
          m2->get_mutable().set_relative(0, '2', 128);
          // Detach m1 via UNDO_CAP while m2 stays borrowed
          m1->get_mutable().set_relative(4096, '3', 4096);
          ASSERT_FALSE(m1->is_borrowed_buffer());
          ASSERT_TRUE(m2->is_borrowed_buffer());
          ASSERT_GT(cache->get_undo_arena_used_bytes(), 0u);
          // Abort tw -> m2 must still undo cleanly from the surviving arena
        }
        ASSERT_EQ(cache->get_undo_arena_used_bytes(), 0u);
        auto tr = create_read_test_transaction();
        auto e2 = with_trans_intr(*tr.t, [&](auto &trans) {
          return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr2, 16384);
        }).unsafe_get().extent;
        ASSERT_EQ(std::memcmp(orig_onode2.data(), e2->get_bptr().c_str(), 16384), 0);
      }

      // Concurrent weak READ counter
      {
        auto tw = create_transaction();
        auto prior = with_trans_intr(*tw.t, [&](auto &trans) {
          return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
        }).unsafe_get().extent;
        auto mut = cache->duplicate_for_write(*tw.t, prior)->cast<SeastoreNodeExtent>();
        mut->get_mutable().set_relative(256, 'C', 64);
        auto tw_weak = tm->create_transaction(
          Transaction::src_t::READ, "test_weak_metric", CACHE_HINT_TOUCH, true);
        ASSERT_FALSE(mut->is_borrowed_buffer());
        ASSERT_EQ(cache->get_zero_cow_stats().materialized_concurrent,
                  before.materialized_concurrent + 1);
      }
      ASSERT_EQ(cache->get_undo_arena_used_bytes(), 0u);

      // Abort counter
      {
        auto b_abort = cache->get_zero_cow_stats();
        {
          auto tw = create_transaction();
          auto prior = with_trans_intr(*tw.t, [&](auto &trans) {
            return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
          }).unsafe_get().extent;
          auto mut = cache->duplicate_for_write(*tw.t, prior)->cast<SeastoreNodeExtent>();
          mut->get_mutable().set_relative(384, 'U', 64);
        }
        ASSERT_EQ(cache->get_zero_cow_stats().undone_abort_retire,
                  b_abort.undone_abort_retire + 1);
      }
      ASSERT_EQ(cache->get_undo_arena_used_bytes(), 0u);
    }

    // 4. Verify prior remained bit-for-bit intact across all tests
    {
      auto tr = create_read_test_transaction();
      auto ext = with_trans_intr(*tr.t, [&](auto &trans) {
        return tm->read_extent<SeastoreNodeExtent>(trans, onode_laddr, 16384);
      }).unsafe_get().extent;
      ASSERT_EQ(std::memcmp(orig_onode.data(), ext->get_bptr().c_str(), 16384), 0);
      ASSERT_EQ(ext->calc_crc32c(), orig_crc);
    }
  });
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
