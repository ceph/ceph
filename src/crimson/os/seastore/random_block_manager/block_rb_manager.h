// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iosfwd>

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <seastar/core/future.hh>

#include "include/ceph_assert.h"
#include "crimson/os/seastore/seastore_types.h"
#include "include/buffer_fwd.h"
#include "crimson/osd/exceptions.h"

#include "crimson/os/seastore/transaction.h"
#include "rbm_device.h"
#include "crimson/os/seastore/random_block_manager.h"

#include "crimson/common/layout.h"
#include "include/buffer.h"
#include "include/uuid.h"
#include "avlallocator.h"
#include "crimson/os/seastore/discard_queue.h"


namespace crimson::os::seastore {

using RBMDevice = random_block_device::RBMDevice;
using RBMDeviceRef = std::unique_ptr<RBMDevice>;

device_spec_t get_rbm_ephemeral_device_spec(device_id_t);
device_config_t get_rbm_ephemeral_device_config(
  device_id_t id,
  device_set_t cache_devices,
  device_set_t data_devices,
  bool is_major_device);

class BlockRBManager final : public RandomBlockManager {
public:
  /*
   * Ondisk layout (TODO)
   *
   * -------------------------------------------------------------------------------
   * | 23B magic | 37B null padding | DENC-encoded superblock header | data blocks |
   * |           |                  | header (device_superblock_t)   |             |
   * -------------------------------------------------------------------------------
   */

  read_ertr::future<> read(paddr_t addr, bufferptr &buffer) override;
  write_ertr::future<> write(paddr_t addr, bufferptr buf) override;
  open_ertr::future<> open() override;
  close_ertr::future<> close() override;

  /*
   * alloc_extent
   *
   * The role of this function is to find out free blocks the transaction requires.
   * To do so, alloc_extent() looks into both in-memory allocator
   * and freebitmap blocks.
   *
   */
  paddr_t alloc_extent(size_t size) override; // allocator, return blocks

  allocate_ret_bare alloc_extents(
    size_t size, paddr_t hint) override; // allocator, return blocks

  void complete_allocation(paddr_t addr, size_t size) override;

  size_t get_start_rbm_addr() const {
    return device->get_shard_journal_start() + device->get_journal_size();
  }
  size_t get_size() const override {
    return device->get_shard_end() - get_start_rbm_addr();
  };
  extent_len_t get_block_size() const override { return device->get_block_size(); }

  BlockRBManager(RBMDevice * device, std::string path, bool detailed)
    : device(device), path(path) {
    allocator.reset(new AvlAllocator(detailed));
  }

  write_ertr::future<> write(rbm_abs_addr addr, bufferlist &bl);

  device_id_t get_device_id() const override {
    assert(device);
    return device->get_device_id();
  }

  // Allocator view; 0 until the allocator is initialized.
  uint64_t get_free_blocks() const override { 
    assert(device);
    return allocator ? (allocator->get_available_size() / get_block_size()) : 0;
  }
  const seastore_meta_t &get_meta() const override {
    return device->get_meta();
  }
  RBMDevice* get_device() {
    return device;
  }

  void mark_space_used(paddr_t paddr, size_t len) override {
    assert(allocator);
    rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
    assert(addr >= get_start_rbm_addr() &&
	   addr + len <= device->get_shard_end());
    allocator->mark_extent_used(addr, len);
  }

  /**
   * Return a freed region to the allocator, discarding it first if we can.
   *
   * When the discard queue accepts the region it also takes responsibility
   * for returning it: the extent stays out of the allocator until the device
   * has acknowledged the discard, which is what makes it impossible for a
   * discard in flight to land on an extent that has since been reallocated.
   * See the ordering invariant in discard_queue.h.
   *
   * When the queue refuses -- discard disabled, unsupported, or backlogged --
   * the region is released straight away and the reconciliation sweep picks
   * up the missed discard later. Correctness never depends on the queue.
   */
  void mark_space_free(paddr_t paddr, size_t len) override {
    assert(allocator);
    rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
    assert(addr >= get_start_rbm_addr() &&
	   addr + len <= device->get_shard_end());
    if (discard_queue && discard_queue->enqueue(addr, len, /*hold=*/true)) {
      return;
    }
    allocator->free_extent(addr, len);
  }

  DiscardQueue* get_discard_queue() { return discard_queue.get(); }

  /// Discard every region the allocator currently reports as free.
  ///
  /// Run after an unclean shutdown: the allocator has just been rebuilt from
  /// authoritative metadata, so anything it calls free is by definition
  /// unreferenced and safe to discard, which is what lets SeaStore recover
  /// discards lost to a crash without persisting an intent log.
  seastar::future<> reconcile_discards();

  paddr_t get_start() override {
    return convert_abs_addr_to_paddr(
      get_start_rbm_addr(),
      device->get_device_id());
  }

  rbm_extent_state_t get_extent_state(paddr_t paddr, size_t size) override {
    assert(allocator);
    rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
    assert(addr >= get_start_rbm_addr() &&
	   addr + size <= device->get_shard_end());
    return allocator->get_extent_state(addr, size);
  }

  size_t get_journal_size() const override {
    return device->get_journal_size();
  }

  bool check_valid_range(rbm_abs_addr paddr, bufferptr &bptr);

  /// Create the discard queue. Called from open(), once the device is up.
  void init_discard_queue();

#ifdef UNIT_TESTS_BUILT
  void prefill_fragmented_device() override;
#endif

private:
  /*
   * this contains the number of bitmap blocks, free blocks and
   * rbm specific information
   */
  ExtentAllocatorRef allocator;
  RBMDevice * device;
  std::string path;
  int stream_id; // for multi-stream
  DiscardQueueRef discard_queue;
};
using BlockRBManagerRef = std::unique_ptr<BlockRBManager>;

}
