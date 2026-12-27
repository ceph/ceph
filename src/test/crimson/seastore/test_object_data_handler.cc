// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/deleter.h"
#include "test/crimson/gtest_seastar.h"
#include "test/crimson/seastore/transaction_manager_test_state.h"

#include "crimson/os/seastore/onode.h"
#include "crimson/os/seastore/object_data_handler.h"

using namespace crimson;
using namespace crimson::os;
using namespace crimson::os::seastore;

#define MAX_OBJECT_SIZE (16<<20)

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_test);
  }
}

class TestOnode final : public Onode {
  onode_layout_t layout;

public:
  TestOnode() : Onode(hobject_t()) {}
  const onode_layout_t &get_layout() const final {
    return layout;
  }
  template <typename Func>
  void with_mutable_layout(Transaction &t, Func&& f) {
    f(layout);
  }
  bool is_alive() const final {
    return true;
  }
  void swap_layout(Transaction &t, Onode& other) final {
    static_cast<TestOnode&>(other).with_mutable_layout(
      t,
      [this](auto &o_mlayout) {
      std::swap(layout.object_data, o_mlayout.object_data);
      std::swap(layout.omap_root, o_mlayout.omap_root);
      std::swap(layout.xattr_root, o_mlayout.xattr_root);
    });
  }
  laddr_hint_t init_hint(
    extent_len_t block_size,
    bool is_metadata) const final {
    laddr_hint_t hint;
    hint.addr = laddr_t::from_byte_offset(0);
    hint.addr.set_pool(1);
    hint.condition = laddr_conflict_condition_t::all_at_object_content;
    hint.policy = laddr_conflict_policy_t::linear_search;
    hint.block_size = laddr_t::UNIT_SIZE;
    return hint;
  }
  laddr_hint_t generate_temp_hint(
    local_object_id_t object_id,
    extent_len_t block_size,
    bool is_metadata) const final {
    ceph_abort("impossible for now");
    return laddr_hint_t{};
  }
  laddr_hint_t generate_clone_hint(
    local_object_id_t object_id,
    extent_len_t block_size,
    bool is_metadata) const final {
    laddr_hint_t hint;
    hint.addr = laddr_t::from_byte_offset(0);
    hint.addr.set_pool(1);
    hint.condition = laddr_conflict_condition_t::clone_prefix_at_clone_id;
    hint.policy = laddr_conflict_policy_t::gen_random;
    hint.block_size = laddr_t::UNIT_SIZE;
    return hint;
  }
  ~TestOnode() final = default;

  void set_need_cow(Transaction &t) final {
    with_mutable_layout(t, [](onode_layout_t &mlayout) {
      mlayout.need_cow = true;
    });
  }

  void unset_need_cow(Transaction &t) final {
    with_mutable_layout(t, [](onode_layout_t &mlayout) {
      mlayout.need_cow = false;
    });
  }

  void update_onode_size(Transaction &t, uint32_t size) final {
    with_mutable_layout(t, [size](onode_layout_t &mlayout) {
      mlayout.size = size;
    });
  }

  void update_omap_root(Transaction &t, omap_root_t &oroot) final {
    with_mutable_layout(t, [&oroot](onode_layout_t &mlayout) {
      mlayout.omap_root.update(oroot);
    });
  }

  void update_xattr_root(Transaction &t, omap_root_t &xroot) final {
    with_mutable_layout(t, [&xroot](onode_layout_t &mlayout) {
      mlayout.xattr_root.update(xroot);
    });
  }

  void update_object_data(Transaction &t, object_data_t &odata) final {
    with_mutable_layout(t, [&odata](onode_layout_t &mlayout) {
      mlayout.object_data.update(odata);
    });
  }

  void update_object_info(Transaction &t, ceph::bufferlist &oi_bl) final {
    with_mutable_layout(t, [&oi_bl](onode_layout_t &mlayout) {
      maybe_inline_memcpy(
	&mlayout.oi[0],
	oi_bl.c_str(),
	oi_bl.length(),
	onode_layout_t::MAX_OI_LENGTH);
      mlayout.oi_size = oi_bl.length();
    });
  }

  void clear_object_info(Transaction &t) final {
    with_mutable_layout(t, [](onode_layout_t &mlayout) {
      memset(&mlayout.oi[0], 0, mlayout.oi_size);
      mlayout.oi_size = 0;
    });
  }

  void update_snapset(Transaction &t, ceph::bufferlist &ss_bl) final {
    with_mutable_layout(t, [&ss_bl](onode_layout_t &mlayout) {
      maybe_inline_memcpy(
	&mlayout.ss[0],
	ss_bl.c_str(),
	ss_bl.length(),
	onode_layout_t::MAX_OI_LENGTH);
      mlayout.ss_size = ss_bl.length();
    });
  }

  void clear_snapset(Transaction &t) final {
    with_mutable_layout(t, [](onode_layout_t &mlayout) {
      memset(&mlayout.ss[0], 0, mlayout.ss_size);
      mlayout.ss_size = 0;
    });
  }
  boost::intrusive_ptr<Onode> offload_data_and_md(Transaction& t) final {
    auto ret = new TestOnode();
    {
      auto data = layout.object_data.get();
      ret->update_object_data(t, data);
      auto root = layout.omap_root.get(LADDR_HINT_NULL);
      ret->update_omap_root(t, root);
      root = layout.xattr_root.get(LADDR_HINT_NULL);
      ret->update_xattr_root(t, root);
    }
    {
      auto data = object_data_t{L_ADDR_NULL, 0};
      update_object_data(t, data);
      auto root = omap_root_t{};
      root.type = omap_type_t::OMAP;
      update_omap_root(t, root);
      root.type = omap_type_t::XATTR;
      update_xattr_root(t, root);
    }
    return ret;
  }
};

struct object_data_handler_test_t:
  public seastar_test_suite_t,
  TMTestState {
  struct test_object_t {
    OnodeRef onode;
    bufferptr known_contents;
    extent_len_t size = 0;

    void reset() {
      onode = new TestOnode();
      size = 0;
      known_contents = buffer::create(4<<20 /* 4MB */);
      known_contents.zero(true);
    }

    void clear() {
      onode.reset();
      size = 0;
      known_contents = bufferptr();
    }

    void clone_from(const test_object_t &other) {
      size = other.size;
      known_contents = bufferptr(
	other.known_contents.c_str(), other.known_contents.length()
      );
    }
  };

  test_object_t head;
  std::map<snapid_t, test_object_t> snaps;
  test_object_t &get_object(snapid_t snap) {
    if (snap == CEPH_NOSNAP) {
      return head;
    }
    auto iter = snaps.find(snap);
    if (iter == snaps.end()) {
      iter = snaps.emplace(std::make_pair(snap, test_object_t{})).first;
      iter->second.reset();
    }
    return iter->second;
  }

  std::random_device rd;
  std::mt19937 gen;

  object_data_handler_test_t() : gen(rd()) {}

  void clone(Transaction &t, snapid_t target_snap) {
    with_trans_intr(
      t, seastar::coroutine::lambda([&](auto &t)
				    -> ObjectDataHandler::clone_ret {
	ObjectDataHandler objhandler(MAX_OBJECT_SIZE);
	auto &target = get_object(target_snap);
	target.clone_from(head);
        auto id = head.onode->get_layout()
            .object_data
            .get()
            .get_reserved_data_base()
            .get_local_object_id();
	head.onode->swap_layout(t, *(target.onode));
        head.onode->reset_sibling_object_id();
        head.onode->set_sibling_object_id(id);
	co_await objhandler.clone(
	  ObjectDataHandler::context_t{
	    *tm, t, *(target.onode), &*(head.onode)
	  });
      })).unsafe_get();
  }

  void write(
    Transaction &t, objaddr_t offset, extent_len_t len,
    char fill, snapid_t snap = CEPH_NOSNAP) {
    auto &obj = get_object(snap);
    ceph_assert(offset + len <= obj.known_contents.length());
    obj.size = std::max<extent_len_t>(obj.size, offset + len);
    Option::size_t olen = crimson::common::local_conf().get_val<Option::size_t>(
      "seastore_data_delta_based_overwrite");
    ceph_assert(olen == 0 || len <= olen);
    memset(
      obj.known_contents.c_str() + offset,
      fill,
      len);
    bufferlist bl;
    bl.append(
      ceph::buffer::copy(
	obj.known_contents.c_str() + offset,
	len));
    with_trans_intr(t, [&](auto &t) {
      return seastar::do_with(
	std::move(bl),
	ObjectDataHandler(MAX_OBJECT_SIZE),
	[=, this, &t](auto &bl, auto &objhandler) {
	  return objhandler.write(
	    ObjectDataHandler::context_t{
	      *tm,
	      t,
	      *obj.onode,
	    },
	    offset,
	    bl);
	});
    }).unsafe_get();
  }
  void write(objaddr_t offset, extent_len_t len, char fill, snapid_t snap = CEPH_NOSNAP) {
    auto t = create_mutate_transaction();
    write(*t, offset, len, fill, snap);
    return submit_transaction(std::move(t));
  }

  void truncate(Transaction &t, objaddr_t offset, snapid_t snap = CEPH_NOSNAP) {
    auto &obj = get_object(snap);
    if (obj.size > offset) {
      memset(
	obj.known_contents.c_str() + offset,
	0,
	obj.size - offset);
      with_trans_intr(t, [&](auto &t) {
      return seastar::do_with(
	ObjectDataHandler(MAX_OBJECT_SIZE),
	[=, this, &t](auto &objhandler) {
	  return objhandler.truncate(
	    ObjectDataHandler::context_t{
	      *tm,
	      t,
	      *obj.onode
	    },
	    offset);
	});
      }).unsafe_get();
    }
    obj.size = offset;
  }
  void truncate(objaddr_t offset, snapid_t snap = CEPH_NOSNAP) {
    auto t = create_mutate_transaction();
    truncate(*t, offset, snap);
    return submit_transaction(std::move(t));
  }

  void read(
    Transaction &t, objaddr_t offset, extent_len_t len,
    snapid_t snap = CEPH_NOSNAP) {
    auto &obj = get_object(snap);
    bufferlist bl = with_trans_intr(t, [&](auto &t) {
      return ObjectDataHandler(MAX_OBJECT_SIZE).read(
        ObjectDataHandler::context_t{
          *tm,
          t,
          *obj.onode
        },
        offset,
        len);
    }).unsafe_get();
    bufferlist known;
    known.append(
      bufferptr(
	obj.known_contents,
	offset,
	len));
    EXPECT_EQ(bl.length(), known.length());
    EXPECT_EQ(bl, known);
  }
  void read(objaddr_t offset, extent_len_t len, snapid_t snap = CEPH_NOSNAP) {
    auto t = create_read_transaction();
    read(*t, offset, len, snap);
  }
  void read_near(
    objaddr_t offset, extent_len_t len, extent_len_t fuzz,
    snapid_t snap = CEPH_NOSNAP) {
    auto fuzzes = std::vector<int32_t>{-1 * (int32_t)fuzz, 0, (int32_t)fuzz};
    for (auto left_fuzz : fuzzes) {
      for (auto right_fuzz : fuzzes) {
	read(offset + left_fuzz, len - left_fuzz + right_fuzz, snap);
      }
    }
  }
  std::list<LBAMapping> get_mappings(
    Transaction &t,
    objaddr_t offset,
    extent_len_t length) {
    auto ret = with_trans_intr(t, [&](auto &t) {
      auto &layout = head.onode->get_layout();
      auto odata = layout.object_data.get();
      auto obase = odata.get_reserved_data_base();
      return tm->get_pins(t, (obase + offset).checked_to_laddr(), length);
    }).unsafe_get();
    return ret;
  }
  std::list<LBAMapping> get_mappings(objaddr_t offset, extent_len_t length) {
    auto t = create_mutate_transaction();
    auto ret = with_trans_intr(*t, [&](auto &t) {
      auto &layout = head.onode->get_layout();
      auto odata = layout.object_data.get();
      auto obase = odata.get_reserved_data_base();
      return tm->get_pins(t, (obase + offset).checked_to_laddr(), length);
    }).unsafe_get();
    return ret;
  }

  using remap_entry_t = TransactionManager::remap_entry_t;
  std::optional<LBAMapping> remap_pin(
    Transaction &t,
    LBAMapping &&opin,
    extent_len_t new_offset,
    extent_len_t new_len) {
    auto pin = with_trans_intr(t, [&](auto& trans) {
      return tm->remap_pin<ObjectDataBlock>(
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
    EXPECT_TRUE(pin);
    return pin;
  }

  ObjectDataBlockRef get_extent(
    Transaction &t,
    loffset_t addr,
    extent_len_t len) {
    auto &layout = head.onode->get_layout();
    auto odata = layout.object_data.get();
    auto obase = odata.get_reserved_data_base();
    auto maybe_indirect_ext = with_trans_intr(t, [&](auto& trans) {
      return tm->read_extent<ObjectDataBlock>(
	trans, (obase + addr).checked_to_laddr(), len);
    }).unsafe_get();
    EXPECT_FALSE(maybe_indirect_ext.is_clone);
    EXPECT_FALSE(maybe_indirect_ext.is_indirect());
    auto ext = maybe_indirect_ext.extent;
    EXPECT_EQ((obase + addr).checked_to_laddr(), ext->get_laddr());
    return ext;
  }

  seastar::future<> set_up_fut() final {
    head.reset();
    return tm_setup();
  }

  seastar::future<> tear_down_fut() final {
    head.clear();
    for (auto &[snap, obj]: snaps) {
      obj.clear();
    }
    snaps.clear();
    return tm_teardown();
  }

  void enable_delta_based_overwrite() {
    crimson::common::local_conf().set_val("seastore_data_delta_based_overwrite",
      "16777216").get();
  }
  void disable_delta_based_overwrite() {
    crimson::common::local_conf().set_val("seastore_data_delta_based_overwrite", "0").get();
  }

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

  objaddr_t get_random_write_offset(size_t block_size, objaddr_t limit) {
    return block_size *
      std::uniform_int_distribution<>(0, (limit / block_size) - 1)(gen);
  }

  void test_multi_write() {
    write((1<<20) - (4<<10), 4<<10, 'a');
    write(1<<20, 4<<10, 'b');
    write((1<<20) + (4<<10), 4<<10, 'c');

    read_near(1<<20, 4<<10, 1);
    read_near(1<<20, 4<<10, 512);

    read_near((1<<20)-(4<<10), 12<<10, 1);
    read_near((1<<20)-(4<<10), 12<<10, 512);
  }

  void test_write_hole() {
    write((1<<20) - (4<<10), 4<<10, 'a');
    // hole at 1<<20
    write((1<<20) + (4<<10), 4<<10, 'c');

    read_near(1<<20, 4<<10, 1);
    read_near(1<<20, 4<<10, 512);

    read_near((1<<20)-(4<<10), 12<<10, 1);
    read_near((1<<20)-(4<<10), 12<<10, 512);
  }

  void test_overwrite_single() {
    write((1<<20), 4<<10, 'a');
    write((1<<20), 4<<10, 'c');

    read_near(1<<20, 4<<10, 1);
    read_near(1<<20, 4<<10, 512);
  }

  void test_overwrite_double() {
    write((1<<20), 4<<10, 'a');
    write((1<<20)+(4<<10), 4<<10, 'c');
    write((1<<20), 8<<10, 'b');

    read_near(1<<20, 8<<10, 1);
    read_near(1<<20, 8<<10, 512);

    read_near(1<<20, 4<<10, 1);
    read_near(1<<20, 4<<10, 512);

    read_near((1<<20) + (4<<10), 4<<10, 1);
    read_near((1<<20) + (4<<10), 4<<10, 512);
  }

  void test_overwrite_partial() {
    write((1<<20), 12<<10, 'a');
    read_near(1<<20, 12<<10, 1);

    write((1<<20)+(8<<10), 4<<10, 'b');
    read_near(1<<20, 12<<10, 1);

    write((1<<20)+(4<<10), 4<<10, 'c');
    read_near(1<<20, 12<<10, 1);

    write((1<<20), 4<<10, 'd');

    read_near(1<<20, 12<<10, 1);
    read_near(1<<20, 12<<10, 512);

    read_near(1<<20, 4<<10, 1);
    read_near(1<<20, 4<<10, 512);

    read_near((1<<20) + (4<<10), 4<<10, 1);
    read_near((1<<20) + (4<<10), 4<<10, 512);
  }

  void test_unaligned_write() {
    objaddr_t base = 1<<20;
    write(base, (4<<10)+(1<<10), 'a');
    read_near(base-(4<<10), 12<<10, 512);

    base = (1<<20) + (64<<10);
    write(base+(1<<10), (4<<10)+(1<<10), 'b');
    read_near(base-(4<<10), 12<<10, 512);

    base = (1<<20) + (128<<10);
    write(base-(1<<10), (4<<10)+(2<<20), 'c');
    read_near(base-(4<<10), 12<<10, 512);
  }

  void test_unaligned_overwrite() {
    objaddr_t base = 1<<20;
    write(base, (128<<10) + (16<<10), 'x');

    write(base, (4<<10)+(1<<10), 'a');
    read_near(base-(4<<10), 12<<10, 2<<10);

    base = (1<<20) + (64<<10);
    write(base+(1<<10), (4<<10)+(1<<10), 'b');
    read_near(base-(4<<10), 12<<10, 2<<10);

    base = (1<<20) + (128<<10);
    write(base-(1<<10), (4<<10)+(2<<20), 'c');
    read_near(base-(4<<10), 12<<10, 2<<10);

    read(base, (128<<10) + (16<<10));
  }

  void test_truncate() {
    objaddr_t base = 1<<20;
    write(base, 8<<10, 'a');
    write(base+(8<<10), 8<<10, 'b');
    write(base+(16<<10), 8<<10, 'c');

    truncate(base + (32<<10));
    read(base, 64<<10);

    truncate(base + (24<<10));
    read(base, 64<<10);

    truncate(base + (12<<10));
    read(base, 64<<10);

    truncate(base - (12<<10));
    read(base, 64<<10);
  }

  void write_same() {
    write(0, 8<<10, 'x');
    write(0, 8<<10, 'a');

    auto pins = get_mappings(0, 8<<10);
    EXPECT_EQ(pins.size(), 1);

    read(0, 8<<10);
  }

  void write_right() {
    write(0, 128<<10, 'x');
    write(64<<10, 64<<10, 'a');
  }

  void write_left() {
    write(0, 128<<10, 'x');
    write(0, 64<<10, 'a');
  }

  void write_right_left() {
    write(0, 128<<10, 'x');
    write(48<<10, 32<<10, 'a');
  }

  void multiple_write() {
    write(0, 128<<10, 'x');

    auto t = create_mutate_transaction();
    write(*t, 120<<10, 4<<10, 'a');
    write(*t, 4<<10, 5<<10, 'b');
    write(*t, 32<<10, 4<<10, 'c');
    write(*t, 13<<10, 4<<10, 'd');
    write(*t, 64<<10, 32<<10, 'e');
    write(*t, 60<<10, 8<<10, 'f');

    submit_transaction(std::move(t));
  }
};

TEST_P(object_data_handler_test_t, single_write)
{
  run_async([this] {
    write(1<<20, 8<<10, 'c');

    read_near(1<<20, 8<<10, 1);
    read_near(1<<20, 8<<10, 512);
  });
}

TEST_P(object_data_handler_test_t, multi_write)
{
  run_async([this] {
    test_multi_write();
  });
}

TEST_P(object_data_handler_test_t, delta_over_multi_write)
{
  run_async([this] {
    enable_delta_based_overwrite();
    test_multi_write();
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, write_hole)
{
  run_async([this] {
    test_write_hole();
  });
}

TEST_P(object_data_handler_test_t, delta_over_write_hole)
{
  run_async([this] {
    enable_delta_based_overwrite();
    test_write_hole();
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, overwrite_single)
{
  run_async([this] {
    test_overwrite_single();
  });
}

TEST_P(object_data_handler_test_t, delta_over_overwrite_single)
{
  run_async([this] {
    enable_delta_based_overwrite();
    test_overwrite_single();
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, overwrite_double)
{
  run_async([this] {
    test_overwrite_double();
  });
}

TEST_P(object_data_handler_test_t, delta_over_overwrite_double)
{
  run_async([this] {
    enable_delta_based_overwrite();
    test_overwrite_double();
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, overwrite_partial)
{
  run_async([this] {
    test_overwrite_partial();
  });
}

TEST_P(object_data_handler_test_t, delta_over_overwrite_partial)
{
  run_async([this] {
    enable_delta_based_overwrite();
    test_overwrite_partial();
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, unaligned_write)
{
  run_async([this] {
    test_unaligned_write();
  });
}

TEST_P(object_data_handler_test_t, delta_over_unaligned_write)
{
  run_async([this] {
    enable_delta_based_overwrite();
    test_unaligned_write();
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, unaligned_overwrite)
{
  run_async([this] {
    test_unaligned_overwrite();
  });
}

TEST_P(object_data_handler_test_t, delta_over_unaligned_overwrite)
{
  run_async([this] {
    enable_delta_based_overwrite();
    test_unaligned_overwrite();
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, truncate)
{
  run_async([this] {
    test_truncate();
  });
}

TEST_P(object_data_handler_test_t, delta_over_truncate)
{
  run_async([this] {
    enable_delta_based_overwrite();
    test_truncate();
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, no_remap) {
  run_async([this] {
    write_same();
  });
}

TEST_P(object_data_handler_test_t, no_overwrite) {
  run_async([this] {
    enable_delta_based_overwrite();
    write_same();
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, remap_left) {
  run_async([this] {
    disable_max_extent_size();
    write_right();

    auto pins = get_mappings(0, 128<<10);
    EXPECT_EQ(pins.size(), 2);

    size_t res[2] = {0, 64<<10};
    auto base = pins.front().get_key();
    int i = 0;
    for (auto &pin : pins) {
      EXPECT_EQ(pin.get_key().get_byte_distance<size_t>(base), res[i]);
      i++;
    }
    read(0, 128<<10);
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, overwrite_right) {
  run_async([this] {
    disable_max_extent_size();
    enable_delta_based_overwrite();
    write_right();

    auto pins = get_mappings(0, 128<<10);
    EXPECT_EQ(pins.size(), 1);
    read(0, 128<<10);
    disable_delta_based_overwrite();
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, remap_right) {
  run_async([this] {
    disable_max_extent_size();
    write_left();

    auto pins = get_mappings(0, 128<<10);
    EXPECT_EQ(pins.size(), 2);

    size_t res[2] = {0, 64<<10};
    auto base = pins.front().get_key();
    int i = 0;
    for (auto &pin : pins) {
      EXPECT_EQ(pin.get_key().get_byte_distance<size_t>(base), res[i]);
      i++;
    }
    read(0, 128<<10);
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, overwrite_left) {
  run_async([this] {
    disable_max_extent_size();
    enable_delta_based_overwrite();
    write_left();
    auto pins = get_mappings(0, 128<<10);
    EXPECT_EQ(pins.size(), 1);
    read(0, 128<<10);
    disable_delta_based_overwrite();
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, remap_right_left) {
  run_async([this] {
    disable_max_extent_size();
    write_right_left();

    auto pins = get_mappings(0, 128<<10);
    EXPECT_EQ(pins.size(), 3);

    size_t res[3] = {0, 48<<10, 80<<10};
    auto base = pins.front().get_key();
    int i = 0;
    for (auto &pin : pins) {
      EXPECT_EQ(pin.get_key().get_byte_distance<size_t>(base), res[i]);
      i++;
    }
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, overwrite_right_left) {
  run_async([this] {
    disable_max_extent_size();
    enable_delta_based_overwrite();
    write_right_left();
    auto pins = get_mappings(0, 128<<10);
    EXPECT_EQ(pins.size(), 1);
    read(0, 128<<10);
    disable_delta_based_overwrite();
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, multiple_remap) {
  run_async([this] {
    disable_max_extent_size();
    multiple_write();
    auto pins = get_mappings(0, 128<<10);
    EXPECT_EQ(pins.size(), 11);

    size_t res[11] = {0, 4<<10, 12<<10, 20<<10, 32<<10, 36<<10, 60<<10, 64<<10, 96<<10, 120<<10, 124<<10};
    auto base = pins.front().get_key();
    int i = 0;
    for (auto &pin : pins) {
      ASSERT_EQ(pin.get_key().get_byte_distance<size_t>(base), res[i]);
      i++;
    }
    read(0, 128<<10);
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, multiple_overwrite) {
  run_async([this] {
    disable_max_extent_size();
    enable_delta_based_overwrite();
    multiple_write();
    auto pins = get_mappings(0, 128<<10);
    EXPECT_EQ(pins.size(), 1);
    read(0, 128<<10);
    disable_delta_based_overwrite();
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, random_overwrite) {
  constexpr size_t TOTAL = 4<<20;
  constexpr size_t BSIZE = 4<<10;
  constexpr size_t BLOCKS = TOTAL / BSIZE;
  run_async([this] {
    enable_delta_based_overwrite();
    size_t wsize = std::uniform_int_distribution<>(10, BSIZE - 1)(gen);
    uint8_t div[3] = {1, 2, 4};
    uint8_t block_num = div[std::uniform_int_distribution<>(0, 2)(gen)];
    for (unsigned i = 0; i < BLOCKS / block_num; ++i) {
      auto t = create_mutate_transaction();
      write(i * (BSIZE * block_num), BSIZE * block_num, 'a');
    }

    for (unsigned i = 0; i < 4; ++i) {
      for (unsigned j = 0; j < 100; ++j) {
	auto t = create_mutate_transaction();
	for (unsigned k = 0; k < 2; ++k) {
	  write(*t, get_random_write_offset(BSIZE, TOTAL), wsize,
	    (char)((j*k) % std::numeric_limits<char>::max()));
	}
	submit_transaction(std::move(t));
      }
      restart();
      epm->check_usage();
      logger().info("random_writes: {} done replaying/checking", i);
    }
    read(0, 4<<20);
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, overwrite_then_read_within_transaction) {
  run_async([this] {
    disable_max_extent_size();
    enable_delta_based_overwrite();
    auto t = create_mutate_transaction();
    auto base = 4096 * 4;
    auto len = 4096 * 6;
    write(*t, base, len, 'a');
    submit_transaction(std::move(t));

    t = create_mutate_transaction();
    { 
      auto pins = get_mappings(*t, base, len);
      ASSERT_EQ(pins.size(), 1);
      auto pin1 = remap_pin(*t, std::move(pins.front()), 4096, 8192);
      auto ext = get_extent(*t, base + 4096, 4096 * 2);
      ASSERT_TRUE(ext->is_exist_clean());
      write(*t, base + 4096, 4096, 'y');
      ASSERT_TRUE(ext->is_exist_mutation_pending());
      write(*t, base + 8092, 4096, 'z');
    }
    submit_transaction(std::move(t));
    read(base + 4096, 4096);
    read(base + 4096, 8192);
    restart();
    epm->check_usage();
    read(base + 4096, 8192);

    t = create_mutate_transaction();
    base = 0;
    len = 4096 * 3;
    write(*t, base, len, 'a');
    submit_transaction(std::move(t));

    t = create_mutate_transaction();
    write(*t, base + 4096, 4096, 'b');
    read(*t, base + 1024, 4096 + 1024);
    write(*t, base + 8192, 4096, 'c');
    read(*t, base + 2048, 8192);
    write(*t, base, 4096, 'd');
    write(*t, base + 4096, 4096, 'x');
    submit_transaction(std::move(t));
    read(base + 1024, 8192 - 1024);
    read(base, 4096 * 3);
    restart();
    epm->check_usage();
    read(base, 4096 * 3);

    auto t1 = create_mutate_transaction();
    write(*t1, base + 4096, 4096, 'e');
    read(*t1, base + 4096, 4096);
    auto t2 = create_read_transaction();
    bufferlist committed = with_trans_intr(*t2, [&](auto &t) {
      return ObjectDataHandler(MAX_OBJECT_SIZE).read(
        ObjectDataHandler::context_t{
          *tm,
          t,
          *head.onode
        },
        base + 4096,
        4096);
    }).unsafe_get();
    bufferlist pending;
    pending.append(
      bufferptr(
	head.known_contents,
	base + 4096,
	4096));
    EXPECT_EQ(committed.length(), pending.length());
    EXPECT_NE(committed, pending);
    disable_delta_based_overwrite();
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, parallel_partial_read) {
  run_async([this] {
    disable_max_extent_size();
    enable_delta_based_overwrite();
    auto t = create_mutate_transaction();
    auto base = 0;
    auto len = 4096 * 10;
    write(*t, base, len, 'a');
    submit_transaction(std::move(t));

    restart();
    epm->check_usage();
    seastar::parallel_for_each(
      boost::make_counting_iterator(0lu),
      boost::make_counting_iterator(8lu),
      [&](auto i) {
        return seastar::async([&] {
          read(i * 4096, 8192);
        });
      }).get();
    disable_delta_based_overwrite();
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, basic_clone_write_read) {
  run_async([this] {
    {
      auto t = create_mutate_transaction();
      write(*t, 0, 4<<10, 'a');
      submit_transaction(std::move(t));
    }
    std::vector<std::vector<std::pair<uint64_t, uint64_t>>> writes {
      {{551263, 793594}},
      {{568070, 468843}},
      {{584877, 544092}},
    };
    {
      auto t = create_mutate_transaction();
      write(*t, 0, 4<<10, 'a');
      submit_transaction(std::move(t));
    }
    unsigned next_snap = 0;
    for (auto &snap_writes: writes) {
      auto snap = next_snap++;
      {
	auto t = create_mutate_transaction();
	clone(*t, snap);
	submit_transaction(std::move(t));
      }
      for (auto &[off, len]: snap_writes) {
	auto t = create_mutate_transaction();
	write(*t, off, len, 'a' + snap);
	submit_transaction(std::move(t));
      }
    }
    {
      auto t = create_mutate_transaction();
      read(*t, 0, 4<<20);
      for (unsigned i = 0; i < next_snap; ++i) {
	read(*t, 0, 4<<20, i);
      }
    }
  });
}

TEST_P(object_data_handler_test_t, aggregate_read) {
  run_async([this] {
    auto t = create_mutate_transaction();
    write(*t, 4096, 4096, 'a');
    write(*t, 4096 * 10, 65536, 'b');
    write(*t, 4096 * 12, 12288, 'c');
    write(*t, 1024 * 1024, 2048, 'd');
    submit_transaction(std::move(t));
    read(0, 2048 * 1024);
  });
}

TEST_P(object_data_handler_test_t, replace_data_extent_exact_match) {
  run_async([this] {
    constexpr extent_len_t BSIZE = 4 << 10;
    disable_delta_based_overwrite();

    // Create 3 separate adjacent 4 KiB mappings so each is a direct,
    // unshared exact-match block mapping.
    write(0, BSIZE, 'a');
    write(BSIZE, BSIZE, 'b');
    write(BSIZE * 2, BSIZE, 'c');

    auto initial_pins = get_mappings(0, BSIZE * 3);
    ASSERT_EQ(initial_pins.size(), 3u);
    std::array<paddr_t, 3> paddrs;
    {
      auto t = create_read_transaction();
      for (size_t i = 0; i < 3; ++i) {
        paddrs[i] = get_extent(*t, i * BSIZE, BSIZE)->get_paddr();
      }
    }

    // 1. Cached exact-match 4 KiB overwrite of the middle block.
    write(BSIZE, BSIZE, 'x');
    {
      auto pins = get_mappings(0, BSIZE * 3);
      ASSERT_EQ(pins.size(), 3u);
      auto t = create_read_transaction();
      EXPECT_EQ(get_extent(*t, 0, BSIZE)->get_paddr(), paddrs[0]);
      auto mid_paddr = get_extent(*t, BSIZE, BSIZE)->get_paddr();
      EXPECT_NE(mid_paddr, paddrs[1]);
      paddrs[1] = mid_paddr;
      EXPECT_EQ(get_extent(*t, BSIZE * 2, BSIZE)->get_paddr(), paddrs[2]);
    }
    read(0, BSIZE * 3);

    // 2. Restart (evict cache), check usage, then overwrite the middle block
    //    cold without reading it first (exercises retire_absent_extent path).
    restart();
    epm->check_usage();
    write(BSIZE, BSIZE, 'y');
    {
      auto pins = get_mappings(0, BSIZE * 3);
      ASSERT_EQ(pins.size(), 3u);
      auto t = create_read_transaction();
      EXPECT_EQ(get_extent(*t, 0, BSIZE)->get_paddr(), paddrs[0]);
      EXPECT_NE(get_extent(*t, BSIZE, BSIZE)->get_paddr(), paddrs[1]);
      EXPECT_EQ(get_extent(*t, BSIZE * 2, BSIZE)->get_paddr(), paddrs[2]);
    }
    read(0, BSIZE * 3);
    restart();
    epm->check_usage();
    read(0, BSIZE * 3);

    // 3. Double overwrite of the same exact-match block in a single
    //    transaction: first write hits replace_data_extent, second sees a
    //    pending mapping and must fall back cleanly.
    {
      auto t = create_mutate_transaction();
      write(*t, BSIZE, BSIZE, 'z');
      write(*t, BSIZE, BSIZE, 'w');
      submit_transaction(std::move(t));
    }
    read(0, BSIZE * 3);
    restart();
    epm->check_usage();
    read(0, BSIZE * 3);
  });
}

TEST_P(object_data_handler_test_t, replace_data_extent_cloned_mapping) {
  run_async([this] {
    constexpr extent_len_t BSIZE = 4 << 10;
    disable_delta_based_overwrite();

    write(0, BSIZE, 'a');
    {
      auto t = create_mutate_transaction();
      clone(*t, 0);
      submit_transaction(std::move(t));
    }
    // Overwriting an exact-match 4 KiB block on a cloned object must not
    // replace the shared mapping in place and corrupt the snapshot.
    write(0, BSIZE, 'b');
    read(0, BSIZE, CEPH_NOSNAP);
    read(0, BSIZE, 0);

    restart();
    epm->check_usage();
    read(0, BSIZE, CEPH_NOSNAP);
    read(0, BSIZE, 0);
  });
}

// Verify uninitialized OBJECT_DATA_BLOCK allocations are fully initialized across
// large aligned writes, unaligned partial writes, zeroing, cloning, and replay.
TEST_P(object_data_handler_test_t, uninitialized_data_extents_full_coverage) {
  run_async([this] {
    {
      auto t = create_mutate_transaction();
      write(*t, 0, 128 << 10, 'a');
      submit_transaction(std::move(t));
    }
    {
      auto t = create_mutate_transaction();
      // Unaligned head, middle, and tail overwrites + partial zeroing
      write(*t, 123, 3000, 'b');
      write(*t, (64 << 10) - 511, 2048, 'c');
      write(*t, (128 << 10) + 777, 5000, 'd');
      submit_transaction(std::move(t));
    }
    {
      auto t = create_mutate_transaction();
      truncate(*t, (132 << 10) + 100);
      submit_transaction(std::move(t));
    }
    {
      auto t = create_mutate_transaction();
      clone(*t, 0);
      submit_transaction(std::move(t));
    }
    {
      auto t = create_mutate_transaction();
      write(*t, 4096 + 500, 16384 + 300, 'e');
      submit_transaction(std::move(t));
    }
    restart();
    epm->check_usage();
    read(0, 140 << 10);
    read(0, 140 << 10, 0);
  });
}

// Verify zero-copy page-aligned buffer adoption, CoW protection when an external
// reference is held during delta overwrite, CRC cache invalidation on in-place
// delta overwrite, non-adoption of raw_static, and slack guard against pinning
// oversized raw allocations.
TEST_P(object_data_handler_test_t, zero_copy_adopt_and_cow_overwrite) {
  run_async([this] {
    disable_max_extent_size();
    enable_delta_based_overwrite();

    auto raw_write = [this](objaddr_t off, bufferlist bl) {
      auto t = create_mutate_transaction();
      with_trans_intr(*t, [&](auto &t) {
        return seastar::do_with(
          std::move(bl),
          ObjectDataHandler(MAX_OBJECT_SIZE),
          [off, this, &t](auto &bl, auto &objhandler) {
            return objhandler.write(
              ObjectDataHandler::context_t{*tm, t, *head.onode},
              off,
              bl);
          });
      }).unsafe_get();
      submit_transaction(std::move(t));
    };

    auto raw_read = [this](objaddr_t off, extent_len_t len) {
      auto t = create_read_transaction();
      return with_trans_intr(*t, [&](auto &t) {
        return ObjectDataHandler(MAX_OBJECT_SIZE).read(
          ObjectDataHandler::context_t{*tm, t, *head.onode},
          off,
          len);
      }).unsafe_get();
    };

    // 1. Page-aligned 64 KiB write adopted zero-copy while caller retains a ref
    constexpr extent_len_t SZ = 64 << 10;
    auto shared_bp = bufferptr(ceph::buffer::create_page_aligned(SZ));
    memset(shared_bp.c_str(), 'A', SZ);
    {
      bufferlist bl;
      bl.append(shared_bp);
      // Pre-populate raw CRC cache (just like msgr2 RX check_segment_crc)
      (void)bl.crc32c(-1);
      raw_write(0, std::move(bl));
    }
    if (!is_spdk_dma_active()) {
      // Adopted into SeaStore cache, so raw_nref > 1
      EXPECT_GT(shared_bp.raw_nref(), 1);
    }

    // Delta-based overwrite while shared_bp is still externally referenced:
    // must CoW and leave shared_bp untouched.
    {
      bufferlist delta_bl;
      delta_bl.append(std::string(4096, 'B'));
      raw_write(4096, std::move(delta_bl));
    }
    for (extent_len_t i = 0; i < SZ; ++i) {
      ASSERT_EQ(shared_bp[i], 'A');
    }
    {
      auto got = raw_read(0, SZ);
      std::string s = got.to_str();
      ASSERT_EQ(s.size(), SZ);
      for (extent_len_t i = 0; i < 4096; ++i) ASSERT_EQ(s[i], 'A');
      for (extent_len_t i = 4096; i < 8192; ++i) ASSERT_EQ(s[i], 'B');
      for (extent_len_t i = 8192; i < SZ; ++i) ASSERT_EQ(s[i], 'A');
    }

    // 2. Adopted buffer with cached CRC + no external ref: in-place delta
    // overwrite MUST invalidate raw CRC cache so subsequent read().crc32c()
    // returns the updated CRC (not the stale pre-overwrite CRC).
    {
      auto unique_bp = bufferptr(ceph::buffer::create_page_aligned(SZ));
      memset(unique_bp.c_str(), 'C', SZ);
      bufferlist bl;
      bl.append(unique_bp);
      uint32_t old_crc = bl.crc32c(-1);
      unique_bp = bufferptr(); // drop external ref so raw_nref == 1 after write
      raw_write(SZ, std::move(bl));

      bufferlist delta_bl;
      delta_bl.append(std::string(4096, 'D'));
      raw_write(SZ, std::move(delta_bl));

      auto got = raw_read(SZ, SZ);
      uint32_t got_crc = got.crc32c(-1);
      bufferlist fresh;
      fresh.append(got.to_str());
      uint32_t expected_crc = fresh.crc32c(-1);
      EXPECT_NE(got_crc, old_crc);
      EXPECT_EQ(got_crc, expected_crc);
    }

    // 3. Non-owning raw_static page-aligned buffer must NOT be adopted
    {
      alignas(4096) char static_buf[8192];
      memset(static_buf, 'S', sizeof(static_buf));
      bufferlist bl;
      bl.append(bufferptr(ceph::buffer::create_static(sizeof(static_buf), static_buf)));
      raw_write(2 * SZ, std::move(bl));
      // Mutate caller's static storage: SeaStore's copy must be unaffected
      memset(static_buf, 'X', sizeof(static_buf));
      auto got = raw_read(2 * SZ, sizeof(static_buf));
      std::string s = got.to_str();
      for (char c : s) ASSERT_EQ(c, 'S');
    }

    // 4. Memory-amplification guards:
    //  a) 4 KiB slice of a 1 MiB raw must NOT be adopted
    //  b) 4 KiB slice of an 8 KiB raw must NOT be adopted (small_pool 2x guard)
    //  c) 64 KiB slice of a 68 KiB raw must NOT be adopted (buddy 128 KiB > 64 KiB)
    {
      auto huge_bp = bufferptr(ceph::buffer::create_page_aligned(1 << 20));
      memset(huge_bp.c_str(), 'H', 4096);
      bufferlist bl;
      bl.append(bufferptr(huge_bp, 0, 4096));
      raw_write(3 * SZ, std::move(bl));
      EXPECT_EQ(huge_bp.raw_nref(), 1);
      auto got = raw_read(3 * SZ, 4096);
      std::string s = got.to_str();
      for (char c : s) ASSERT_EQ(c, 'H');

      auto bp8k = bufferptr(ceph::buffer::create_page_aligned(8192));
      memset(bp8k.c_str(), 'E', 4096);
      bufferlist bl8k;
      bl8k.append(bufferptr(bp8k, 0, 4096));
      raw_write(3 * SZ + 4096, std::move(bl8k));
      EXPECT_EQ(bp8k.raw_nref(), 1);
      auto got8k = raw_read(3 * SZ + 4096, 4096).to_str();
      for (char c : got8k) ASSERT_EQ(c, 'E');

      constexpr extent_len_t K64 = 65536;
      auto bp68k = bufferptr(ceph::buffer::create_page_aligned(K64 + 4096));
      memset(bp68k.c_str(), 'B', K64);
      bufferlist bl68k;
      bl68k.append(bufferptr(bp68k, 0, K64));
      raw_write(4 * SZ, std::move(bl68k));
      EXPECT_EQ(bp68k.raw_nref(), 1);
      auto got68k = raw_read(4 * SZ, K64).to_str();
      ASSERT_EQ(got68k.size(), K64);
      for (char c : got68k) ASSERT_EQ(c, 'B');

      // Exact 64 KiB raw IS adopted zero-copy
      auto bp64k = bufferptr(ceph::buffer::create_page_aligned(K64));
      memset(bp64k.c_str(), 'Z', K64);
      bufferlist bl64k;
      bl64k.append(bp64k);
      raw_write(4 * SZ + K64, std::move(bl64k));
      EXPECT_GT(bp64k.raw_nref(), 1);
      auto got64k = raw_read(4 * SZ + K64, K64).to_str();
      ASSERT_EQ(got64k.size(), K64);
      for (char c : got64k) ASSERT_EQ(c, 'Z');
    }

    // 5. Verify replay/restart (exercises ObjectDataBlock::apply_delta and
    // record data_crc validation on disk)
    restart();
    {
      auto got0 = raw_read(0, SZ).to_str();
      for (extent_len_t i = 0; i < 4096; ++i) ASSERT_EQ(got0[i], 'A');
      for (extent_len_t i = 4096; i < 8192; ++i) ASSERT_EQ(got0[i], 'B');
      for (extent_len_t i = 8192; i < SZ; ++i) ASSERT_EQ(got0[i], 'A');
      auto got1 = raw_read(SZ, SZ).to_str();
      for (extent_len_t i = 0; i < 4096; ++i) ASSERT_EQ(got1[i], 'D');
      for (extent_len_t i = 4096; i < SZ; ++i) ASSERT_EQ(got1[i], 'C');
    }

    disable_delta_based_overwrite();
    enable_max_extent_size();
  });
}

// Verify zero-copy adoption edge cases: seastar_alloc_bytes boundary matrix,
// multi-extent splitting from single and multi-buffer inputs, unaligned edge
// writes, custom-deleter raw_claim_buffer rejection, successive delta
// overwrites with cached CRC invalidation, and restart/replay integrity.
TEST_P(object_data_handler_test_t, zero_copy_adopt_edge_cases) {
  run_async([this] {
    disable_max_extent_size();
    enable_delta_based_overwrite();

    auto raw_write = [this](objaddr_t off, bufferlist bl) {
      auto t = create_mutate_transaction();
      with_trans_intr(*t, [&](auto &t) {
        return seastar::do_with(
          std::move(bl),
          ObjectDataHandler(MAX_OBJECT_SIZE),
          [off, this, &t](auto &bl, auto &objhandler) {
            return objhandler.write(
              ObjectDataHandler::context_t{*tm, t, *head.onode},
              off,
              bl);
          });
      }).unsafe_get();
      submit_transaction(std::move(t));
    };

    auto raw_read = [this](objaddr_t off, extent_len_t len) {
      auto t = create_read_transaction();
      return with_trans_intr(*t, [&](auto &t) {
        return ObjectDataHandler(MAX_OBJECT_SIZE).read(
          ObjectDataHandler::context_t{*tm, t, *head.onode},
          off,
          len);
      }).unsafe_get();
    };

    // 1. Complete seastar_alloc_bytes boundary matrix
    struct alloc_case_t {
      extent_len_t raw_len;
      extent_len_t write_len;
      bool expect_adopt;
      char fill;
    };
    const alloc_case_t matrix[] = {
      {4096,  4096,  true,  '1'}, // small_pool exact
      {8192,  4096,  false, '2'}, // small_pool 8K > 4K
      {16384, 16384, true,  '3'}, // small_pool max exact
      {20480, 16384, false, '4'}, // buddy 32K > small_pool 16K
      {32768, 20480, true,  '5'}, // both round to 32K buddy span
      {36864, 20480, false, '6'}, // 64K buddy > 32K buddy
      {65536, 65536, true,  '7'}, // 64K exact
      {69632, 65536, false, '8'}, // 128K buddy > 64K buddy
    };
    objaddr_t cur_off = 0;
    for (const auto &c : matrix) {
      auto bp = bufferptr(ceph::buffer::create_page_aligned(c.raw_len));
      memset(bp.c_str(), c.fill, c.raw_len);
      bufferlist bl;
      bl.append(bufferptr(bp, 0, c.write_len));
      raw_write(cur_off, std::move(bl));
      if (!is_spdk_dma_active()) {
        if (c.expect_adopt) {
          EXPECT_GT(bp.raw_nref(), 1)
            << "raw=" << c.raw_len << " len=" << c.write_len;
        } else {
          EXPECT_EQ(bp.raw_nref(), 1)
            << "raw=" << c.raw_len << " len=" << c.write_len;
        }
      }
      auto got = raw_read(cur_off, c.write_len).to_str();
      ASSERT_EQ(got.size(), c.write_len);
      for (char ch : got) {
        ASSERT_EQ(ch, c.fill);
      }
      cur_off += c.write_len;
    }

    // 2. raw_claim_buffer (custom deleter) must NOT be adopted
    {
      alignas(4096) char ext_buf[8192];
      memset(ext_buf, 'R', sizeof(ext_buf));
      bufferlist bl;
      bl.append(bufferptr(ceph::buffer::claim_buffer(
        sizeof(ext_buf), ext_buf, deleter())));
      raw_write(cur_off, std::move(bl));
      memset(ext_buf, 'X', sizeof(ext_buf));
      auto got = raw_read(cur_off, sizeof(ext_buf)).to_str();
      ASSERT_EQ(got.size(), sizeof(ext_buf));
      for (char ch : got) {
        ASSERT_EQ(ch, 'R');
      }
      cur_off += sizeof(ext_buf);
    }

    // 3. Successive delta overwrites on an adopted extent: verify cached CRC
    //    coherency after EVERY overwrite and after restart/replay.
    {
      constexpr extent_len_t SZ = 64 << 10;
      const objaddr_t base = cur_off;
      auto bp = bufferptr(ceph::buffer::create_page_aligned(SZ));
      memset(bp.c_str(), 'M', SZ);
      std::string expected(SZ, 'M');
      bufferlist init_bl;
      init_bl.append(bp);
      (void)init_bl.crc32c(-1);
      bp = bufferptr(); // release external ref for in-place mutation
      raw_write(base, std::move(init_bl));

      for (int step = 0; step < 3; ++step) {
        const extent_len_t delta_off = step * 8192 + 512;
        const extent_len_t delta_len = 2048;
        const char ch = static_cast<char>('a' + step);
        bufferlist d;
        d.append(std::string(delta_len, ch));
        raw_write(base + delta_off, std::move(d));
        expected.replace(delta_off, delta_len, delta_len, ch);

        auto got = raw_read(base, SZ);
        EXPECT_EQ(got.to_str(), expected);
        bufferlist fresh;
        fresh.append(expected);
        EXPECT_EQ(got.crc32c(-1), fresh.crc32c(-1));
      }
      cur_off += SZ;

      // Also test unaligned head + aligned middle + unaligned tail overwrite
      {
        const objaddr_t uoff = base + 333;
        const extent_len_t ulen = 12345;
        auto ubp = bufferptr(ceph::buffer::create_page_aligned(16384));
        memset(ubp.c_str(), 'U', 16384);
        bufferlist ubl;
        ubl.append(bufferptr(ubp, 0, ulen));
        raw_write(uoff, std::move(ubl));
        expected.replace(333, ulen, ulen, 'U');
        EXPECT_EQ(raw_read(base, SZ).to_str(), expected);
      }

      restart();
      EXPECT_EQ(raw_read(base, SZ).to_str(), expected);
    }

    // 4. Multi-extent splitting (with max_extent_size enabled): verify both a
    //    single large bufferptr split across extents and multiple exact-sized
    //    page-aligned bufferptrs.
    enable_max_extent_size();
    {
      constexpr extent_len_t BIG = 64 << 10;
      const objaddr_t big_off = cur_off;
      auto big_bp = bufferptr(ceph::buffer::create_page_aligned(BIG));
      std::string big_exp(BIG, '\0');
      for (extent_len_t i = 0; i < BIG; ++i) {
        char ch = static_cast<char>((i * 29 + 5) & 0xff);
        big_bp.c_str()[i] = ch;
        big_exp[i] = ch;
      }
      bufferlist big_bl;
      big_bl.append(big_bp);
      raw_write(big_off, std::move(big_bl));
      EXPECT_EQ(raw_read(big_off, BIG).to_str(), big_exp);

      // Multi-ptr write of 4 x 8 KiB exact page-aligned buffers
      const objaddr_t multi_off = big_off + BIG;
      bufferlist multi_bl;
      std::string multi_exp;
      for (int p = 0; p < 4; ++p) {
        auto part = bufferptr(ceph::buffer::create_page_aligned(8192));
        char ch = static_cast<char>('K' + p);
        memset(part.c_str(), ch, 8192);
        multi_bl.append(part);
        multi_exp.append(8192, ch);
      }
      raw_write(multi_off, std::move(multi_bl));
      EXPECT_EQ(raw_read(multi_off, 4 * 8192).to_str(), multi_exp);

      restart();
      EXPECT_EQ(raw_read(big_off, BIG).to_str(), big_exp);
      EXPECT_EQ(raw_read(multi_off, 4 * 8192).to_str(), multi_exp);
    }

    // 5. Aborted/conflicted transaction with adopted bufferlist must leave
    //    source bufferlist intact and allow clean retry.
    //    Use an already-reserved offset (0) so TestOnode's non-transactional
    //    object_data reservation is unchanged by the aborted transaction.
    disable_max_extent_size();
    {
      constexpr extent_len_t SZ = 16 << 10;
      const objaddr_t retry_off = 0;
      auto retry_bp = bufferptr(ceph::buffer::create_page_aligned(SZ));
      memset(retry_bp.c_str(), 'T', SZ);
      bufferlist retry_bl;
      retry_bl.append(retry_bp);

      {
        auto aborted_t = create_mutate_transaction();
        with_trans_intr(*aborted_t, [&](auto &t) {
          return ObjectDataHandler(MAX_OBJECT_SIZE).write(
            ObjectDataHandler::context_t{*tm, t, *head.onode},
            retry_off,
            retry_bl);
        }).unsafe_get();
        // Drop aborted_t without committing (simulating conflict/eagain)
      }
      EXPECT_EQ(retry_bl.length(), SZ);
      raw_write(retry_off, retry_bl);
      EXPECT_EQ(raw_read(retry_off, SZ).to_str(), std::string(SZ, 'T'));
      restart();
      EXPECT_EQ(raw_read(retry_off, SZ).to_str(), std::string(SZ, 'T'));
    }

    // 6. Same-transaction overwrites (merge_into_mapping &
    //    merge_into_pending_edge) on an initial_pending adopted extent:
    //    (a) when externally shared (raw_nref > 1), must CoW and leave the
    //        external holder untouched;
    //    (b) when exclusively owned (raw_nref == 1) with a pre-warmed CRC,
    //        must invalidate the cached buffer::raw CRC.
    {
      constexpr extent_len_t SZ = 64 << 10;
      const objaddr_t shared_off = cur_off;
      cur_off += SZ + (8 << 10);

      auto ext_bp = bufferptr(ceph::buffer::create_page_aligned(SZ));
      memset(ext_bp.c_str(), 'I', SZ);
      bufferlist ext_bl;
      ext_bl.append(ext_bp);
      (void)ext_bl.crc32c(-1); // pre-warm cached CRC

      bufferlist mid_bl;
      mid_bl.append(std::string(256, 'M'));
      bufferlist edge_bl;
      edge_bl.append(std::string(1024 + 4096, 'E'));

      {
        auto t = create_mutate_transaction();
        with_trans_intr(*t, [&](auto &tx) {
          ObjectDataHandler handler(MAX_OBJECT_SIZE);
          ObjectDataHandler::context_t ctx{*tm, tx, *head.onode};
          return handler.write(ctx, shared_off, ext_bl
          ).si_then([=, this, &tx, mid_bl = std::move(mid_bl)]() mutable {
            return ObjectDataHandler(MAX_OBJECT_SIZE).write(
              ObjectDataHandler::context_t{*tm, tx, *head.onode},
              shared_off + 4096 + 100,
              std::move(mid_bl));
          }).si_then([=, this, &tx, edge_bl = std::move(edge_bl)]() mutable {
            return ObjectDataHandler(MAX_OBJECT_SIZE).write(
              ObjectDataHandler::context_t{*tm, tx, *head.onode},
              shared_off + SZ - 1024,
              std::move(edge_bl));
          });
        }).unsafe_get();
        submit_transaction(std::move(t));
      }

      // External holder (simulating in-flight MOSDRepOp) must be untouched.
      for (extent_len_t i = 0; i < SZ; ++i) {
        ASSERT_EQ(ext_bp.c_str()[i], 'I') << "shared adopted buffer mutated at " << i;
      }
      std::string expected(SZ + 4096, 'I');
      expected.replace(4096 + 100, 256, 256, 'M');
      expected.replace(SZ - 1024, 1024 + 4096, 1024 + 4096, 'E');
      auto got = raw_read(shared_off, SZ + 4096);
      EXPECT_EQ(got.to_str(), expected);
      bufferlist ref_bl;
      ref_bl.append(expected);
      EXPECT_EQ(got.crc32c(-1), ref_bl.crc32c(-1));

      // (b) Exclusive (raw_nref == 1) initial_pending merge must invalidate
      //     any pre-warmed CRC cache on the adopted buffer::raw.
      const objaddr_t excl_off = cur_off;
      cur_off += SZ;
      {
        auto excl_bp = bufferptr(ceph::buffer::create_page_aligned(SZ));
        memset(excl_bp.c_str(), 'U', SZ);
        bufferlist excl_bl;
        excl_bl.append(std::move(excl_bp));
        (void)excl_bl.crc32c(-1); // pre-warm CRC while exclusively owned

        bufferlist patch_bl;
        patch_bl.append(std::string(512, 'V'));

        auto t = create_mutate_transaction();
        with_trans_intr(*t, [&](auto &tx) {
          return ObjectDataHandler(MAX_OBJECT_SIZE).write(
            ObjectDataHandler::context_t{*tm, tx, *head.onode},
            excl_off,
            std::move(excl_bl)
          ).si_then([=, this, &tx, patch_bl = std::move(patch_bl)]() mutable {
            return ObjectDataHandler(MAX_OBJECT_SIZE).write(
              ObjectDataHandler::context_t{*tm, tx, *head.onode},
              excl_off + 8192 + 64,
              std::move(patch_bl));
          });
        }).unsafe_get();
        submit_transaction(std::move(t));
      }
      std::string excl_exp(SZ, 'U');
      excl_exp.replace(8192 + 64, 512, 512, 'V');
      auto excl_got = raw_read(excl_off, SZ);
      EXPECT_EQ(excl_got.to_str(), excl_exp);
      bufferlist excl_ref;
      excl_ref.append(excl_exp);
      EXPECT_EQ(excl_got.crc32c(-1), excl_ref.crc32c(-1));

      restart();
      EXPECT_EQ(raw_read(shared_off, SZ + 4096).to_str(), expected);
      EXPECT_EQ(raw_read(excl_off, SZ).to_str(), excl_exp);
    }

    disable_delta_based_overwrite();
    enable_max_extent_size();
  });
}

INSTANTIATE_TEST_SUITE_P(
  object_data_handler_test,
  object_data_handler_test_t,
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
