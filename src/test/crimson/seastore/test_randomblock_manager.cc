// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/crimson/gtest_seastar.h"

#include <climits>
#include <limits>
#include <random>

#include "crimson/common/log.h"
#include "crimson/os/seastore/random_block_manager/block_rb_manager.h"
#include "crimson/os/seastore/random_block_manager/rbm_device.h"

using namespace crimson;
using namespace crimson::os;
using namespace crimson::os::seastore;

namespace {
  [[maybe_unused]] seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_test);
  }
}

constexpr uint64_t DEFAULT_TEST_SIZE = 1 << 20;

struct rbm_test_t :
  public seastar_test_suite_t {
  std::unique_ptr<BlockRBManager> rbm_manager;
  std::unique_ptr<random_block_device::RBMDevice> device;

  struct rbm_transaction {
    void add_rbm_allocated_blocks(alloc_delta_t &d) {
      allocated_blocks.push_back(d);
    }
    void clear_rbm_allocated_blocks() {
      if (!allocated_blocks.empty()) {
	allocated_blocks.clear();
      }
    }
    const auto &get_rbm_allocated_blocks() {
      return allocated_blocks;
    }
    std::vector<alloc_delta_t> allocated_blocks;
  };

  std::default_random_engine generator;

  uint64_t block_size = 0;
  uint64_t size = 0;

  device_config_t config;

  rbm_test_t() = default;

  seastar::future<> set_up_fut() final {
    device = random_block_device::create_test_ephemeral(
      0, random_block_device::DEFAULT_TEST_CBJOURNAL_SIZE, DEFAULT_TEST_SIZE);
    block_size = device->get_block_size();
    size = device->get_available_size();
    rbm_manager.reset(new BlockRBManager(device.get(), std::string(), false));
    config = get_rbm_ephemeral_device_config(
      DEVICE_ID_RANDOM_BLOCK_MIN, device_set_t{}, device_set_t{}, true);
    return device->mkfs(config).handle_error(crimson::ct_error::assert_all("unexpected error")
    ).then([this] {
      return device->mount().handle_error(crimson::ct_error::assert_all("unexpected error")
      ).then([this] {
	return rbm_manager->open().handle_error(crimson::ct_error::assert_all("unexpected error"));
      });
    });
  }

  seastar::future<> tear_down_fut() final {
    co_await rbm_manager->close().handle_error(
      crimson::ct_error::assert_all("unexpected error"));
    co_await device->close().handle_error(
      crimson::ct_error::assert_all("unexpected error"));
    rbm_manager.reset();
    device.reset();
    co_return;
  }

  void set_device_id(device_id_t id) {
    device->set_device_id(id);
  }

  auto mkfs() {
    return device->mkfs(config).unsafe_get();
  }

  auto read_rbm_superblock() {
    return device->read_rbm_superblock(RBM_START_ADDRESS).unsafe_get();
  }

  auto open() {
    device->mount().unsafe_get();
    return rbm_manager->open().unsafe_get();
  }

  auto write(uint64_t addr, bufferptr &ptr) {
    paddr_t paddr = convert_abs_addr_to_paddr(
      addr,
      rbm_manager->get_device_id());
    return rbm_manager->write(paddr, ptr).unsafe_get();
  }

  auto read(uint64_t addr, bufferptr &ptr) {
    paddr_t paddr = convert_abs_addr_to_paddr(
      addr,
      rbm_manager->get_device_id());
    return rbm_manager->read(paddr, ptr).unsafe_get();
  }

  bufferptr generate_extent(size_t blocks) {
    std::uniform_int_distribution<char> distribution(
      std::numeric_limits<char>::min(),
      std::numeric_limits<char>::max()
    );
    char contents = distribution(generator);
    auto bp = bufferptr(ceph::buffer::create_page_aligned(blocks * block_size));
    memset(bp.c_str(), contents, bp.length());
    return bp;
  }

  void close() {
    rbm_manager->close().unsafe_get();
    return;
  }

};

TEST_F(rbm_test_t, mkfs_test)
{
 run_async([this] {
   auto super = read_rbm_superblock();
   ASSERT_TRUE(
       super.block_size == block_size &&
       super.total_size == size
   );
   set_device_id(DEVICE_ID_NULL);
   config.spec.id = DEVICE_ID_NULL;
   mkfs();
   super = read_rbm_superblock();
   ASSERT_TRUE(
       super.config.spec.id == DEVICE_ID_NULL &&
       super.total_size == size
   );
 });
}

TEST_F(rbm_test_t, open_read_write_test)
{
 run_async([this] {
   auto content = generate_extent(1);
   {
     write(
	 block_size,
	 content
	 );
     auto bp = bufferptr(ceph::buffer::create_page_aligned(block_size));
     read(
	 block_size,
	 bp
	 );
     bufferlist bl;
     bufferlist block;
     bl.append(bp);
     block.append(content);
     ASSERT_EQ(
	  bl.begin().crc32c(bl.length(), 1),
	  block.begin().crc32c(block.length(), 1));
   }
   close();
   open();
   {
     auto bp = bufferptr(ceph::buffer::create_page_aligned(block_size));
     read(
	 block_size,
	 bp
	 );
     bufferlist bl;
     bufferlist block;
     bl.append(bp);
     block.append(content);
     ASSERT_EQ(
	  bl.begin().crc32c(bl.length(), 1),
	  block.begin().crc32c(block.length(), 1));
   }
 });
}

TEST_F(rbm_test_t, writev_test)
{
 run_async([this] {
   // Multi-buffer scatter-gather writev across 4 contiguous blocks
   auto b0 = generate_extent(1);
   auto b1 = generate_extent(2);
   auto b2 = generate_extent(1);
   bufferlist expected;
   expected.append(b0);
   expected.append(b1);
   expected.append(b2);
   ASSERT_EQ(expected.length(), 4 * block_size);

   bufferlist to_write = expected;
   paddr_t paddr = convert_abs_addr_to_paddr(
     block_size, rbm_manager->get_device_id());
   rbm_manager->writev(paddr, std::move(to_write)).unsafe_get();

   auto read_back = bufferptr(ceph::buffer::create_page_aligned(4 * block_size));
   read(block_size, read_back);
   bufferlist got;
   got.append(read_back);
   ASSERT_EQ(got, expected);

   // Persistence across close/reopen
   close();
   open();
   auto read_back2 = bufferptr(ceph::buffer::create_page_aligned(4 * block_size));
   read(block_size, read_back2);
   bufferlist got2;
   got2.append(read_back2);
   ASSERT_EQ(got2, expected);

   // Empty bufferlist writev must succeed cleanly as a no-op
   bufferlist empty;
   rbm_manager->writev(paddr, std::move(empty)).unsafe_get();

   // Multi-fragment writev crossing IOV_MAX (1024 x 64B + 1 x 4096B = 17 blocks)
   // exercises both >IOV_MAX buffer counts and sub-block unaligned input ptrs.
   {
     bufferlist many_bl;
     for (int i = 0; i < IOV_MAX; ++i) {
       std::string chunk(64, static_cast<char>((i * 19 + 3) & 0xff));
       many_bl.push_back(ceph::buffer::copy(chunk.data(), chunk.size()));
     }
     many_bl.push_back(generate_extent(1));
     ASSERT_EQ(many_bl.get_num_buffers(), static_cast<unsigned>(IOV_MAX + 1));
     ASSERT_EQ(many_bl.length() % block_size, 0u);
     const size_t total_len = many_bl.length();
     bufferlist many_expected = many_bl;

     paddr_t many_paddr = convert_abs_addr_to_paddr(
       8 * block_size, rbm_manager->get_device_id());
     rbm_manager->writev(many_paddr, std::move(many_bl)).unsafe_get();

     auto many_read = bufferptr(ceph::buffer::create_page_aligned(total_len));
     read(8 * block_size, many_read);
     bufferlist many_got;
     many_got.append(many_read);
     ASSERT_EQ(many_got, many_expected);
   }

   // check_valid_range() overflow and boundary checks
   {
     const auto shard_start = device->get_shard_start();
     const auto shard_end = device->get_shard_end();
     EXPECT_TRUE(rbm_manager->check_valid_range(shard_start, block_size));
     EXPECT_TRUE(rbm_manager->check_valid_range(shard_end - block_size, block_size));
     EXPECT_FALSE(rbm_manager->check_valid_range(shard_end, block_size));
     EXPECT_FALSE(rbm_manager->check_valid_range(
       std::numeric_limits<rbm_abs_addr>::max() - block_size + 1, block_size));
     EXPECT_FALSE(rbm_manager->check_valid_range(
       shard_start, std::numeric_limits<size_t>::max()));
   }

   // Out-of-range writev must fail with erange
   paddr_t oob = convert_abs_addr_to_paddr(
     size - block_size, rbm_manager->get_device_id());
   bufferlist oob_bl;
   oob_bl.append(generate_extent(2));
   bool got_erange = false;
   rbm_manager->writev(oob, std::move(oob_bl)).handle_error(
     crimson::ct_error::erange::handle([&got_erange] {
       got_erange = true;
       return seastar::now();
     }),
     crimson::ct_error::assert_all("expected erange")
   ).get();
   ASSERT_TRUE(got_erange);
 });
}
