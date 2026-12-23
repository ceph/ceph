// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <seastar/util/later.hh>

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
    // The first object gets this address, any other one a random address, as
    // laddr_hint_t::create_fresh_object_data_hint() does it.
    hint.condition = laddr_conflict_condition_t::object_prefix_at_object_id;
    hint.policy = laddr_conflict_policy_t::gen_random;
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

  // clone_range() from the object of snap to head
  void clone_range(
    Transaction &t, objaddr_t offset, extent_len_t len, snapid_t snap) {
    auto &src = get_object(snap);
    memcpy(
      head.known_contents.c_str() + offset,
      src.known_contents.c_str() + offset,
      len);
    head.size = std::max<extent_len_t>(head.size, offset + len);
    with_trans_intr(
      t, seastar::coroutine::lambda([&](auto &t)
				    -> ObjectDataHandler::clone_ret {
	ObjectDataHandler objhandler(MAX_OBJECT_SIZE);
	co_await objhandler.clone_range(
	  ObjectDataHandler::context_t{
	    *tm, t, *src.onode, &*head.onode
	  },
	  offset, len, offset);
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
      bufferptr(
	obj.known_contents,
	offset,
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

  laddr_t get_laddr(objaddr_t offset, snapid_t snap = CEPH_NOSNAP) {
    auto odata = get_object(snap).onode->get_layout().object_data.get();
    return (odata.get_reserved_data_base() + offset).checked_to_laddr();
  }

  // offset is the start of an extent
  paddr_t get_paddr(objaddr_t offset, snapid_t snap = CEPH_NOSNAP) {
    auto t = create_read_transaction();
    auto pins = get_mappings(*t, offset, epm->get_block_size(), snap);
    EXPECT_EQ(pins.size(), 1);
    EXPECT_EQ(pins.front().get_key(), get_laddr(offset, snap));
    return pins.front().get_val();
  }

  // Damages a byte on the device, or repairs it if it is damaged
  void flip_byte(paddr_t paddr) {
    auto dev = devices->get_primary_device();
    auto bptr = dev->read(paddr, dev->get_block_size()).unsafe_get();
    bptr.c_str()[0] ^= 1;
    if (paddr.is_absolute_segmented()) {
      bufferlist bl;
      bl.append(bptr);
      static_cast<segment_manager::EphemeralSegmentManager*>(dev)
	->segment_write(paddr, std::move(bl), true).unsafe_get();
    } else {
      static_cast<random_block_device::RBMDevice*>(dev)
	->write(convert_paddr_to_abs_addr(paddr), bptr).unsafe_get();
    }
  }

  segment_manager::EphemeralSegmentManager *get_segment_device() {
    return static_cast<segment_manager::EphemeralSegmentManager*>(
      devices->get_primary_device());
  }

  // Returns true if the read fails with EIO. The object data handler reads the
  // extents in one batch.
  seastar::future<bool> batch_is_eio(
    Transaction &t, objaddr_t offset, extent_len_t len,
    snapid_t snap = CEPH_NOSNAP) {
    auto &onode = *get_object(snap).onode;
    return with_trans_intr(t, [this, offset, len, &onode](auto &t) {
      return ObjectDataHandler(MAX_OBJECT_SIZE).read(
	ObjectDataHandler::context_t{*tm, t, onode}, offset, len);
    }).safe_then([](auto) {
      return seastar::make_ready_future<bool>(false);
    }).handle_error(
      crimson::ct_error::input_output_error::handle([] {
	return seastar::make_ready_future<bool>(true);
      }),
      crimson::ct_error::assert_all("unexpected error")
    );
  }
  bool batch_is_eio(objaddr_t offset, extent_len_t len) {
    auto t = create_read_transaction();
    return batch_is_eio(*t, offset, len).get();
  }

  // The same for an extent that is read alone, by its address
  bool single_is_eio(objaddr_t offset, extent_len_t len) {
    auto t = create_read_transaction();
    return with_trans_intr(*t, [this, offset, len](auto &t) {
      return tm->read_extent<ObjectDataBlock>(t, get_laddr(offset), len);
    }).safe_then([](auto) {
      return seastar::make_ready_future<bool>(false);
    }).handle_error(
      crimson::ct_error::input_output_error::handle([] {
	return seastar::make_ready_future<bool>(true);
      }),
      crimson::ct_error::assert_all("unexpected error")
    ).get();
  }

  // Returns true if a step of a transaction fails with EIO. The transaction must
  // not be submitted then.
  template <typename Func>
  bool step_is_eio(Transaction &t, Func &&func) {
    return with_trans_intr(t, std::forward<Func>(func)
    ).safe_then([] {
      return seastar::make_ready_future<bool>(false);
    }).handle_error(
      crimson::ct_error::input_output_error::handle([] {
	return seastar::make_ready_future<bool>(true);
      }),
      crimson::ct_error::assert_all("unexpected error")
    ).get();
  }
  bool write_is_eio(Transaction &t, objaddr_t offset, extent_len_t len) {
    bufferlist bl;
    bl.append_zero(len);
    ObjectDataHandler objhandler(MAX_OBJECT_SIZE);
    return step_is_eio(t, [&, this](auto &t) {
      return objhandler.write(
	ObjectDataHandler::context_t{*tm, t, *head.onode}, offset, bl);
    });
  }
  bool clone_range_is_eio(
    Transaction &t, objaddr_t offset, extent_len_t len, snapid_t snap) {
    auto &src = get_object(snap);
    ObjectDataHandler objhandler(MAX_OBJECT_SIZE);
    return step_is_eio(t, [&, this](auto &t) {
      return objhandler.clone_range(
	ObjectDataHandler::context_t{*tm, t, *src.onode, &*head.onode},
	offset, len, offset);
    });
  }

  // Several transactions wait for the same extent, all of them must get EIO
  void check_parallel_eio(objaddr_t offset, extent_len_t len) {
    auto t1 = create_read_transaction();
    auto t2 = create_read_transaction();
    auto t3 = create_read_transaction();
    auto [eio1, eio2, eio3] = seastar::when_all_succeed(
      batch_is_eio(*t1, offset, len),
      batch_is_eio(*t2, offset, len),
      batch_is_eio(*t3, offset, len)).get();
    EXPECT_TRUE(eio1);
    EXPECT_TRUE(eio2);
    EXPECT_TRUE(eio3);
  }

  // Rewrites the extent at offset like the cleaner does
  void rewrite_extent(
    objaddr_t offset,
    Transaction::src_t src = Transaction::src_t::CLEANER_MAIN) {
    auto t = tm->create_transaction(
      src,
      "test_rewrite_extent",
      CACHE_HINT_NOCACHE);
    std::vector<CachedExtentRef> extents;
    with_trans_intr(*t, [&, this](auto &t) {
      return lba_manager->get_cursor(t, get_laddr(offset)
      ).si_then([&, this](auto cursor) {
	return tm->read_cursor_by_type(
	  t, std::move(cursor), extent_types_t::OBJECT_DATA_BLOCK);
      }).si_then([&, this](auto extent) {
	extents.emplace_back(std::move(extent));
	return tm->rewrite_extents(
	  t,
	  extents,
	  MIN_REWRITE_GENERATION,
	  PLACEMENT_HINT_NULL,
	  seastar::lowres_system_clock::now());
      }).si_then([&, this] {
	return tm->submit_transaction_direct(t);
      });
    }).unsafe_get();
  }

  bool scrub_is_eio(objaddr_t offset, extent_len_t len) {
    auto t = tm->create_transaction(
      Transaction::src_t::READ,
      "test_scrub",
      cache_hint_t(CEPH_OSD_OP_FLAG_FADVISE_DONTNEED |
		   CEPH_OSD_OP_FLAG_SCRUB));
    return batch_is_eio(*t, offset, len).get();
  }

  // Unaligned writes to a damaged extent: they must not fail, and they must
  // not give the bytes that they keep of it a good checksum.
  void test_unaligned_overwrite_bad_checksum() {
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    write(base, len, 'a');
    restart();
    // far away from what is written
    flip_byte(get_paddr(base) + (8 << 10));

    // see overwrite_bad_checksum
    auto reader = create_read_transaction();
    if (!is_full_check()) {
      EXPECT_TRUE(batch_is_eio(*reader, base, len).get());
    }
    {
      auto t = create_mutate_transaction();
      write(*t, base + (32 << 10) + 512, 1 << 10, 'b');
      // goes into the new block of the first write
      write(*t, base + (32 << 10) + (2 << 10), 1 << 10, 'c');
      submit_transaction(std::move(t));
    }
    reader.reset();

    auto check = [&, this] {
      EXPECT_EQ(get_mappings(base, len).size(), 3);
      EXPECT_TRUE(batch_is_eio(base, 32 << 10));
      EXPECT_TRUE(batch_is_eio(base + (32 << 10), 4 << 10));
      EXPECT_TRUE(batch_is_eio(base + (36 << 10), 28 << 10));
    };
    check();
    restart();
    check();

    // new data is good
    write(base, len, 'd');
    read(base, len);
    restart();
    read(base, len);
    enable_max_extent_size();
  }

  // An unaligned clone_range() from an object with one damaged extent: only
  // what comes from that extent is damaged in the destination.
  void test_clone_range_bad_source(bool device_error, bool onto_pending) {
    enable_max_extent_size();
    const snapid_t src = 1;
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    const extent_len_t piece = 8 << 10;
    write(base, len, 'a', src);
    // like a snapshot or a rollback object of the source
    head.onode->set_sibling_object_id(get_laddr(0, src).get_local_object_id());
    write(base, len, 'b');
    restart();
    const auto damaged = get_paddr(base + piece, src);
    auto reader = create_read_transaction();
    if (device_error) {
      get_segment_device()->set_unreadable(damaged);
    } else {
      flip_byte(damaged);
      // see overwrite_bad_checksum
      if (!is_full_check()) {
	EXPECT_TRUE(batch_is_eio(*reader, base, len, src).get());
      }
    }
    {
      auto t = create_mutate_transaction();
      if (onto_pending) {
	write(*t, base + piece, 4 << 10, 'c');
      }
      if (device_error && !is_full_check()) {
	// a read of a part of the copy would not find the damage
	EXPECT_TRUE(
	  clone_range_is_eio(*t, base + piece + 512, 2 * piece, src));
	return;
      }
      clone_range(*t, base + piece + 512, 2 * piece, src);
      submit_transaction(std::move(t));
    }
    reader.reset();

    auto check = [&, this] {
      read(base, piece);
      EXPECT_TRUE(batch_is_eio(base + (8 << 10), 4 << 10));
      if (onto_pending) {
	EXPECT_TRUE(batch_is_eio(base + (12 << 10), 4 << 10));
      } // else it shares the extent of the source
      read(base + (16 << 10), len - (16 << 10));
    };
    check();
    if (device_error) {
      get_segment_device()->clear_unreadable();
    }
    restart();
    check();
  }

  bool is_full_check() const {
    return std::get<1>(GetParam()) == integrity_check_t::FULL_CHECK;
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
    extent_len_t length,
    snapid_t snap = CEPH_NOSNAP) {
    auto ret = with_trans_intr(t, [&](auto &t) {
      auto &layout = get_object(snap).onode->get_layout();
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

TEST_P(object_data_handler_test_t, read_bad_checksum) {
  run_async([this] {
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    write(base, len, 'a');
    // the cache is empty after a restart
    restart();
    const auto damaged = get_paddr(base) + (8 << 10);
    flip_byte(damaged);

    EXPECT_TRUE(batch_is_eio(base, len));
    EXPECT_TRUE(single_is_eio(base, len));
    check_parallel_eio(base, len);
    // the checksum is that of the whole extent
    EXPECT_EQ(batch_is_eio(base, 4 << 10), is_full_check());

    // the damaged content did not stay in the cache
    flip_byte(damaged);
    EXPECT_FALSE(single_is_eio(base, len));
    read(base, len);
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, read_device_error) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // the other device cannot fail
    }
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    write(base, len, 'a');
    restart();
    auto dev = static_cast<segment_manager::EphemeralSegmentManager*>(
      devices->get_primary_device());
    dev->set_unreadable(get_paddr(base) + (8 << 10));

    EXPECT_TRUE(batch_is_eio(base, len));
    EXPECT_TRUE(single_is_eio(base, len));
    check_parallel_eio(base, len);
    check_parallel_eio(base + (8 << 10), 4 << 10);

    dev->clear_unreadable();
    EXPECT_FALSE(single_is_eio(base, len));
    read(base, len);
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, read_next_to_device_error) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // the other device cannot fail
    }
    enable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t piece = 8 << 10;
    write(base, 2 * piece, 'a');
    restart();
    // both are read by one readv()
    EXPECT_EQ(get_paddr(base + piece), get_paddr(base) + piece);
    auto dev = static_cast<segment_manager::EphemeralSegmentManager*>(
      devices->get_primary_device());
    dev->set_unreadable(get_paddr(base));

    // the second transaction waits for the read of the first one
    auto t1 = create_read_transaction();
    auto t2 = create_read_transaction();
    auto [both, good] = seastar::when_all_succeed(
      batch_is_eio(*t1, base, 2 * piece),
      batch_is_eio(*t2, base + piece, piece)).get();
    EXPECT_TRUE(both);
    EXPECT_FALSE(good);
    read(base + piece, piece);

    // they keep the unreadable extent in the cache
    t1.reset();
    t2.reset();
    dev->clear_unreadable();
    read(base, 2 * piece);
  });
}

TEST_P(object_data_handler_test_t, read_wrong_once) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // the other device cannot do that
    }
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    write(base, len, 'a');
    restart();
    // the device is good, only one read of it is wrong
    get_segment_device()->set_misread(get_paddr(base) + (8 << 10), 1);
    EXPECT_FALSE(batch_is_eio(base, len));
    read(base, len);

    restart();
    get_segment_device()->set_misread(get_paddr(base) + (8 << 10), 1);
    EXPECT_FALSE(single_is_eio(base, len));
    read(base, len);

    restart();
    get_segment_device()->set_misread(get_paddr(base) + (8 << 10), 2);
    EXPECT_TRUE(batch_is_eio(base, len));
    read(base, len);
    enable_max_extent_size();
  });
}

// An extent can be in a batch twice, with another one in between. When the
// batch reads the other one again, a client may already load the rest of the
// first. The batch must not take that read for its own.
TEST_P(object_data_handler_test_t, read_wrong_once_shared_extent) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // the other device cannot do that
    }
    disable_max_extent_size();
    const snapid_t snap = 1;
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 144 << 10;
    const extent_len_t edge = 8 << 10;
    const extent_len_t block = 4 << 10;
    write(base, len, 'a');
    {
      auto t = create_mutate_transaction();
      clone(*t, snap);
      submit_transaction(std::move(t));
    }
    // the head shares both ends of the clone's extent, this goes in between
    write(base + edge, len - 2 * edge, 'b');
    EXPECT_EQ(get_mappings(base, len).size(), 3);

    for (int round = 0; round < 4; ++round) {
      restart();
      // This also loads the LBA nodes, so the reads below start with the data.
      const auto paddr = get_paddr(base + edge);
      EXPECT_NE(paddr, get_paddr(base, snap));
      get_segment_device()->set_misread(paddr, 1);

      auto batch = create_read_transaction();
      auto batch_eio = batch_is_eio(*batch, base, len);
      // These load the rest of the clone's extent, without the full check. They
      // start one after the other, so that some of them do that between the
      // first and the last read of the batch.
      std::vector<TransactionRef> readers;
      std::vector<seastar::future<bool>> reader_eios;
      for (extent_len_t off = edge; off < len - edge; off += block) {
	readers.push_back(create_read_transaction());
	reader_eios.push_back(
	  batch_is_eio(*readers.back(), base + off, block, snap));
	seastar::yield().get();
      }
      EXPECT_FALSE(std::move(batch_eio).get());
      for (auto &eio : reader_eios) {
	EXPECT_FALSE(std::move(eio).get());
      }
      read(base, len);
      read(base, len, snap);
    }
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, scrub_bad_checksum) {
  run_async([this] {
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    write(base, len, 'a');
    read(base, len);
    EXPECT_FALSE(scrub_is_eio(base, len));

    const auto damaged = get_paddr(base) + (8 << 10);
    flip_byte(damaged);
    // the data in the cache is good, only scrub must look at the device
    read(base, len);
    EXPECT_TRUE(scrub_is_eio(base, len));
    read(base, len);

    flip_byte(damaged);
    EXPECT_FALSE(scrub_is_eio(base, len));
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, scrub_bad_checksum_partly_cached) {
  run_async([this] {
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    write(base, len, 'a');
    restart();
    // without the full check, this loads only a part of the extent
    read(base, 4 << 10);
    const auto damaged = get_paddr(base);
    flip_byte(damaged);

    // the rest comes from the device, the damaged part from the cache
    EXPECT_TRUE(scrub_is_eio(base, len));
    flip_byte(damaged);
    EXPECT_FALSE(scrub_is_eio(base, len));
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, scrub_wrong_once) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // the other device cannot do that
    }
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    write(base, len, 'a');
    read(base, len);
    const auto paddr = get_paddr(base) + (8 << 10);
    get_segment_device()->set_misread(paddr, 1);
    EXPECT_FALSE(scrub_is_eio(base, len));
    get_segment_device()->set_misread(paddr, 2);
    EXPECT_TRUE(scrub_is_eio(base, len));
    EXPECT_FALSE(scrub_is_eio(base, len));
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, scrub_moved_extent) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // there, the extent is written to where it was
    }
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    auto get_crc = [&, this] {
      auto t = create_read_transaction();
      return get_extent(*t, base, len)->get_last_committed_crc();
    };
    write(base, len, 'a');
    const auto old_paddr = get_paddr(base);
    const auto old_crc = get_crc();

    // scrub looked the extent up when it was dirty, before it was moved
    enable_delta_based_overwrite();
    write(base + (8 << 10), 4 << 10, 'b');
    disable_delta_based_overwrite();
    EXPECT_EQ(get_paddr(base), old_paddr);
    rewrite_extent(base);
    const auto new_paddr = get_paddr(base);
    EXPECT_NE(new_paddr, old_paddr);
    const auto new_crc = get_crc();
    EXPECT_NE(new_crc, old_crc);

    auto check_is_eio = [&, this](paddr_t paddr, checksum_t crc) {
      auto t = create_read_transaction();
      return cache->check_on_device(
	get_extent(*t, base, len), paddr, crc
      ).safe_then([] {
	return seastar::make_ready_future<bool>(false);
      }).handle_error(
	crimson::ct_error::input_output_error::handle([] {
	  return seastar::make_ready_future<bool>(true);
	}),
	crimson::ct_error::assert_all("unexpected error")
      ).get();
    };
    EXPECT_FALSE(check_is_eio(old_paddr, old_crc));
    EXPECT_FALSE(check_is_eio(new_paddr, new_crc));
    EXPECT_TRUE(check_is_eio(new_paddr, old_crc));
    EXPECT_FALSE(scrub_is_eio(base, len));
    read(base, len);
    enable_max_extent_size();
  });
}

// Scrub has looked up the mapping of a dirty extent when it is written back
// inplace: then only the checksum changes, not the address.
TEST_P(object_data_handler_test_t, scrub_inplace_rewritten_extent) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) == "segmented") {
      return; // there, the extent moves, see scrub_moved_extent
    }
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    auto get_crc = [&, this] {
      auto t = create_read_transaction();
      return get_extent(*t, base, len)->get_last_committed_crc();
    };
    write(base, len, 'a');
    const auto paddr = get_paddr(base);
    const auto old_crc = get_crc();

    enable_delta_based_overwrite();
    write(base + (8 << 10), 4 << 10, 'b');
    disable_delta_based_overwrite();
    rewrite_extent(base, Transaction::src_t::TRIM_DIRTY);
    EXPECT_EQ(get_paddr(base), paddr);
    const auto new_crc = get_crc();
    EXPECT_NE(new_crc, old_crc);

    auto check_is_eio = [&, this](checksum_t crc) {
      auto t = create_read_transaction();
      return cache->check_on_device(
	get_extent(*t, base, len), paddr, crc
      ).safe_then([] {
	return seastar::make_ready_future<bool>(false);
      }).handle_error(
	crimson::ct_error::input_output_error::handle([] {
	  return seastar::make_ready_future<bool>(true);
	}),
	crimson::ct_error::assert_all("unexpected error")
      ).get();
    };
    // the object is good
    EXPECT_FALSE(check_is_eio(old_crc));
    EXPECT_FALSE(check_is_eio(new_crc));
    EXPECT_FALSE(scrub_is_eio(base, len));
    // the check does look at the device
    flip_byte(paddr + (8 << 10));
    EXPECT_TRUE(check_is_eio(new_crc));
    EXPECT_TRUE(scrub_is_eio(base, len));
    flip_byte(paddr + (8 << 10));
    read(base, len);
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, rewrite_bad_checksum) {
  run_async([this] {
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    const extent_len_t piece = 8 << 10;
    write(base, len, 'a');
    restart();
    const auto paddr = get_paddr(base);
    flip_byte(paddr + (8 << 10));

    // the damage must be found at the new place, too
    rewrite_extent(base);
    EXPECT_NE(get_paddr(base), paddr);
    EXPECT_TRUE(batch_is_eio(base, len));
    restart();
    EXPECT_TRUE(batch_is_eio(base, len));

    // It is not known which piece has the damage. The size of the extents
    // is limited to that of a piece from here on.
    enable_max_extent_size();
    rewrite_extent(base);
    restart();
    for (extent_len_t off = 0; off < len; off += piece) {
      EXPECT_TRUE(batch_is_eio(base + off, piece));
    }

    // new data is good
    write(base, len, 'b');
    read(base, len);
  });
}

TEST_P(object_data_handler_test_t, overwrite_bad_checksum) {
  run_async([this] {
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    write(base, len, 'a');
    restart();
    flip_byte(get_paddr(base) + (8 << 10));

    // Without the full check, the overwrite does not load the extent. It only
    // knows of the damage if another transaction has the extent.
    auto reader = create_read_transaction();
    if (!is_full_check()) {
      EXPECT_TRUE(batch_is_eio(*reader, base, len).get());
    }
    write(base + (32 << 10), 4 << 10, 'b');
    reader.reset();

    // what is left of the old extent is still bad
    auto check = [&, this] {
      EXPECT_EQ(get_mappings(base, len).size(), 3);
      EXPECT_TRUE(batch_is_eio(base, 32 << 10));
      EXPECT_TRUE(batch_is_eio(base + (36 << 10), 28 << 10));
      read(base + (32 << 10), 4 << 10);
    };
    check();
    restart();
    check();
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, unaligned_overwrite_bad_checksum) {
  run_async([this] {
    test_unaligned_overwrite_bad_checksum();
  });
}

TEST_P(object_data_handler_test_t, delta_unaligned_overwrite_bad_checksum) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // there, the data has no checksum with delta based overwrites
    }
    enable_delta_based_overwrite();
    test_unaligned_overwrite_bad_checksum();
    disable_delta_based_overwrite();
  });
}

TEST_P(object_data_handler_test_t, unaligned_overwrite_bad_edges) {
  run_async([this] {
    enable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    const extent_len_t piece = 8 << 10;
    write(base, len, 'a');
    restart();
    flip_byte(get_paddr(base + (8 << 10)));
    flip_byte(get_paddr(base + (48 << 10)));

    // see overwrite_bad_checksum
    auto reader = create_read_transaction();
    if (!is_full_check()) {
      EXPECT_TRUE(batch_is_eio(*reader, base, len).get());
    }
    write(base + (8 << 10) + 512, 40 << 10, 'b');
    reader.reset();

    // only the first and the last new block have bytes of a damaged extent
    auto check = [&, this] {
      read(base, piece);
      EXPECT_TRUE(batch_is_eio(base + (8 << 10), 4 << 10));
      read(base + (12 << 10), 36 << 10);
      EXPECT_TRUE(batch_is_eio(base + (48 << 10), 4 << 10));
      EXPECT_TRUE(batch_is_eio(base + (52 << 10), 4 << 10));
      read(base + (56 << 10), piece);
    };
    check();
    restart();
    check();
  });
}

TEST_P(object_data_handler_test_t, unaligned_append_bad_checksum) {
  run_async([this] {
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    write(base, 62 << 10, 'a');
    restart();
    flip_byte(get_paddr(base) + (8 << 10));

    // see overwrite_bad_checksum
    auto reader = create_read_transaction();
    if (!is_full_check()) {
      EXPECT_TRUE(batch_is_eio(*reader, base, 64 << 10).get());
    }
    write(base + (62 << 10), 5 << 10, 'b');
    write(base + (67 << 10), 8 << 10, 'c');
    reader.reset();

    // the damage does not go on with the appends
    auto check = [&, this] {
      EXPECT_TRUE(batch_is_eio(base, 60 << 10));
      EXPECT_TRUE(batch_is_eio(base + (60 << 10), 4 << 10));
      read(base + (64 << 10), 12 << 10);
    };
    check();
    restart();
    check();
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, unaligned_overwrite_device_error) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // the other device cannot fail
    }
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    write(base, len, 'a');
    restart();
    // in the block that is written, so that it is read without the full check
    get_segment_device()->set_unreadable(get_paddr(base) + (32 << 10));
    if (!is_full_check()) {
      // a read of a part of the new data would not find the damage
      auto t = create_mutate_transaction();
      EXPECT_TRUE(write_is_eio(*t, base + (32 << 10) + 512, 1 << 10));
      enable_max_extent_size();
      return;
    }
    write(base + (32 << 10) + 512, 1 << 10, 'b');

    auto check = [&, this] {
      EXPECT_TRUE(batch_is_eio(base, 32 << 10));
      EXPECT_TRUE(batch_is_eio(base + (32 << 10), 4 << 10));
      EXPECT_TRUE(batch_is_eio(base + (36 << 10), 28 << 10));
    };
    check();
    // the new block has zeros where the old bytes could not be read
    get_segment_device()->clear_unreadable();
    restart();
    check();

    // new data is good
    write(base, len, 'c');
    read(base, len);
    enable_max_extent_size();
  });
}

TEST_P(object_data_handler_test_t, clone_range_bad_checksum) {
  run_async([this] {
    test_clone_range_bad_source(false, false);
  });
}

TEST_P(object_data_handler_test_t, clone_range_bad_checksum_onto_pending) {
  run_async([this] {
    test_clone_range_bad_source(false, true);
  });
}

TEST_P(object_data_handler_test_t, clone_range_device_error) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // the other device cannot fail
    }
    test_clone_range_bad_source(true, false);
  });
}

TEST_P(object_data_handler_test_t, clone_range_device_error_onto_pending) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // the other device cannot fail
    }
    test_clone_range_bad_source(true, true);
  });
}

// Two different objects do not share extents, so all of the data is copied.
TEST_P(object_data_handler_test_t, clone_range_device_error_other_object) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // the other device cannot fail
    }
    enable_max_extent_size();
    const snapid_t src = 1;
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 32 << 10;
    const extent_len_t piece = 8 << 10;
    write(base, len, 'a', src);
    write(base, len, 'b');
    EXPECT_NE(get_laddr(0, src).get_object_prefix(),
	      get_laddr(0).get_object_prefix());
    restart();
    get_segment_device()->set_unreadable(get_paddr(base + piece, src));
    {
      auto t = create_mutate_transaction();
      if (!is_full_check()) {
	// a read of a part of the copy would not find the damage
	EXPECT_TRUE(clone_range_is_eio(*t, base, 2 * piece, src));
	return;
      }
      clone_range(*t, base, 2 * piece, src);
      submit_transaction(std::move(t));
    }

    auto check = [&, this] {
      read(base, piece);
      EXPECT_TRUE(batch_is_eio(base + piece, piece));
      read(base + 2 * piece, len - 2 * piece);
    };
    check();
    // the copy has zeros
    get_segment_device()->clear_unreadable();
    restart();
    check();
    read(base, len, src);
  });
}

// A rename to another object copies what the object shares with its clones
TEST_P(object_data_handler_test_t, rename_device_error) {
  run_async([this] {
    if (std::string(std::get<0>(GetParam())) != "segmented") {
      return; // the other device cannot fail
    }
    enable_max_extent_size();
    const snapid_t snap = 1;
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 32 << 10;
    const extent_len_t piece = 8 << 10;
    write(base, len, 'a');
    {
      auto t = create_mutate_transaction();
      clone(*t, snap);
      submit_transaction(std::move(t));
    }
    restart();
    get_segment_device()->set_unreadable(get_paddr(base + piece, snap));

    test_object_t dst;
    dst.reset();
    {
      auto t = create_mutate_transaction();
      ObjectDataHandler objhandler(MAX_OBJECT_SIZE);
      const bool eio = step_is_eio(*t, [&, this](auto &t) {
	return objhandler.rename(
	  ObjectDataHandler::context_t{*tm, t, *head.onode, &*dst.onode});
      });
      // a read of a part of the copy would not find the damage
      EXPECT_EQ(eio, !is_full_check());
      if (eio) {
	return;
      }
      submit_transaction(std::move(t));
    }
    head.onode = dst.onode;
    EXPECT_NE(get_laddr(0, snap).get_object_prefix(),
	      get_laddr(0).get_object_prefix());

    auto check = [&, this] {
      read(base, piece);
      EXPECT_TRUE(batch_is_eio(base + piece, piece));
      read(base + 2 * piece, len - 2 * piece);
    };
    check();
    // the copy has zeros
    get_segment_device()->clear_unreadable();
    restart();
    check();
    read(base, len, snap);
  });
}

TEST_P(object_data_handler_test_t, truncate_bad_checksum) {
  run_async([this] {
    disable_max_extent_size();
    const objaddr_t base = 1 << 20;
    const extent_len_t len = 64 << 10;
    write(base, len, 'a');
    restart();
    flip_byte(get_paddr(base) + (8 << 10));

    // see overwrite_bad_checksum
    auto reader = create_read_transaction();
    if (!is_full_check()) {
      EXPECT_TRUE(batch_is_eio(*reader, base, len).get());
    }
    truncate(base + (32 << 10) + 512);
    reader.reset();

    auto check = [&, this] {
      EXPECT_TRUE(batch_is_eio(base, 32 << 10));
      EXPECT_TRUE(batch_is_eio(base + (32 << 10), 4 << 10));
      read(base + (36 << 10), 28 << 10);
    };
    check();
    restart();
    check();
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
