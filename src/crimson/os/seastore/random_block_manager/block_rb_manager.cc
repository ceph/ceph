// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

#include <seastar/core/sleep.hh>

#include "crimson/common/config_proxy.h"

#include "crimson/os/seastore/logging.h"

#include "include/buffer.h"
#include "rbm_device.h"
#include "include/interval_set.h"
#include "include/intarith.h"
#include "block_rb_manager.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

device_spec_t get_rbm_ephemeral_device_spec(
  device_id_t id)
{
  magic_t magic = 0xfffa;
  return device_spec_t{
    magic,
    device_type_t::EPHEMERAL_MAIN,
    backend_type_t::RANDOM_BLOCK,
    id};
}

device_config_t get_rbm_ephemeral_device_config(
  device_id_t id,
  device_set_t cache_devices,
  device_set_t data_devices,
  bool is_major_device)
{
  seastore_meta_t meta = {};
  return {is_major_device,
          get_rbm_ephemeral_device_spec(id),
          meta,
          cache_devices,
          data_devices};
}

paddr_t BlockRBManager::alloc_extent(size_t size)
{
  LOG_PREFIX(BlockRBManager::alloc_extent);
  assert(allocator);
  auto alloc = allocator->alloc_extent(size);
  if (!alloc) {
    return P_ADDR_NULL;
  }
  ceph_assert((*alloc).num_intervals() == 1);
  auto extent = (*alloc).begin();
  ceph_assert(size == extent.get_len());
  paddr_t paddr = convert_abs_addr_to_paddr(
    extent.get_start(),
    device->get_device_id());
  DEBUG("allocated addr: {}, size: {}, requested size: {}",
	paddr, extent.get_len(), size);
  return paddr;
}

BlockRBManager::allocate_ret_bare
BlockRBManager::alloc_extents(size_t size, paddr_t hint)
{
  LOG_PREFIX(BlockRBManager::alloc_extents);
  assert(allocator);
  rbm_abs_addr rbm_hint =
    (hint == P_ADDR_NULL ? 0 : convert_paddr_to_abs_addr(hint));
  auto alloc = allocator->alloc_extents(size, rbm_hint);
  if (!alloc) {
    return {};
  }
  allocate_ret_bare ret;
  size_t len = 0;
  for (auto extent = (*alloc).begin();
       extent != (*alloc).end();
       extent++) {
    len += extent.get_len();
    paddr_t paddr = convert_abs_addr_to_paddr(
      extent.get_start(),
      device->get_device_id());
    DEBUG("allocated addr: {}, size: {}, requested size: {}",
         paddr, extent.get_len(), size);
    ret.push_back(
      {std::move(paddr),
      static_cast<extent_len_t>(extent.get_len())});
  }
  ceph_assert(size == len);
  return ret;
}

void BlockRBManager::complete_allocation(
    paddr_t paddr, size_t size)
{
  assert(allocator);
  rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
  allocator->complete_allocation(addr, size);
}

BlockRBManager::open_ertr::future<> BlockRBManager::open()
{
  assert(device);
  assert(device->get_available_size() > 0);
  assert(device->get_block_size() > 0);
  auto ool_start = get_start_rbm_addr();
  allocator->init(
    ool_start,
    device->get_shard_end() -
    ool_start,
    device->get_block_size());
  init_discard_queue();
  return open_ertr::now();
}

void BlockRBManager::init_discard_queue()
{
  discard_queue = std::make_unique<DiscardQueue>(
    device->get_device_id(),
    [this](uint64_t off, uint64_t len) -> seastar::future<int> {
      return device->discard(off, len
      ).safe_then([] { return seastar::make_ready_future<int>(0); }
      ).handle_error(
        crimson::ct_error::operation_not_supported::handle([] {
          return seastar::make_ready_future<int>(-EOPNOTSUPP);
        }),
        crimson::ct_error::input_output_error::handle([] {
          return seastar::make_ready_future<int>(-EIO);
        })
      );
    },
    [this] { return device->is_discard_supported(); },
    [this](uint64_t off, uint64_t len) {
      // Invoked by the queue once the device has acknowledged, or given up
      // on, the discard. Only now may the region be reallocated.
      allocator->free_extent(off, len);
    });

  if (crimson::common::local_conf().get_val<bool>(
        "seastore_discard_validate_free")) {
    discard_queue->set_validate_fn([this](uint64_t off, uint64_t len) {
      return static_cast<AvlAllocator*>(allocator.get())->is_free_extent(off, len);
    });
  }
}

seastar::future<> BlockRBManager::reconcile_discards()
{
  LOG_PREFIX(BlockRBManager::reconcile_discards);
  if (!discard_queue || !device->is_discard_supported() ||
      !crimson::common::local_conf().get_val<bool>("seastore_enable_discard")) {
    co_return;
  }
  const uint64_t rate = crimson::common::local_conf().get_val<Option::size_t>(
    "seastore_discard_sweep_bytes_per_second").value;
  const uint64_t max_len = crimson::common::local_conf().get_val<Option::size_t>(
    "seastore_discard_max_length").value;

  // Snapshot the free set first. Issuing discards yields, and the allocator
  // can hand regions out while we do; a snapshot plus a re-check at issue
  // time keeps us from discarding something that was reallocated meanwhile.
  std::vector<std::pair<uint64_t, uint64_t>> free_extents;
  auto *avl = static_cast<AvlAllocator*>(allocator.get());
  avl->for_each_free_extent([&free_extents](uint64_t off, uint64_t len) {
    free_extents.emplace_back(off, len);
  });

  uint64_t total = 0;
  for (const auto &[off, len] : free_extents) {
    total += len;
  }
  INFO("{} starting discard reconciliation sweep over 0x{:x} bytes "
       "in {} extents",
       device_id_printer_t{device->get_device_id()}, total, free_extents.size());

  uint64_t swept = 0;
  for (const auto &[off, len] : free_extents) {
    for (uint64_t pos = off; pos < off + len; ) {
      uint64_t chunk = std::min<uint64_t>(max_len, off + len - pos);
      // Re-check: the sweep runs concurrently with client I/O, so a region
      // that was free when we snapshotted may have been allocated since.
      if (!avl->is_free_extent(pos, chunk)) {
        pos += chunk;
        continue;
      }
      int r = co_await discard_queue->discard_now(pos, chunk);
      if (r == -EOPNOTSUPP) {
        WARN("{} device stopped supporting discard, abandoning sweep",
             device_id_printer_t{device->get_device_id()});
        co_return;
      }
      swept += chunk;
      discard_queue->account_sweep_bytes(chunk);
      pos += chunk;
      if (rate > 0) {
        // Pace the sweep so it does not displace client I/O.
        co_await seastar::sleep(
          std::chrono::microseconds(chunk * 1000000 / rate));
      }
    }
  }
  INFO("{} discard reconciliation sweep complete, 0x{:x} bytes",
       device_id_printer_t{device->get_device_id()}, swept);
}

bool BlockRBManager::check_valid_range(rbm_abs_addr addr, bufferptr &bptr) {
  LOG_PREFIX(BlockRBManager::check_valid_range);
  rbm_abs_addr start = device->get_shard_start();
  rbm_abs_addr end = device->get_shard_end();
  if (addr < start || addr + bptr.length() > end) {
    ERROR("out of range: start {}, end {}, addr {}, length {}",
      start, end, addr, bptr.length());
    return false;
  }
  return true;
}

BlockRBManager::write_ertr::future<> BlockRBManager::write(
  paddr_t paddr,
  bufferptr bptr)
{
  ceph_assert(device);
  ceph_assert(bptr.is_page_aligned());
  rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
  if (!check_valid_range(addr, bptr)) {
    co_return co_await write_ertr::future<>(
      crimson::ct_error::erange::make());
  }
  co_return co_await device->write(
    addr,
    std::move(bptr));
}

BlockRBManager::read_ertr::future<> BlockRBManager::read(
  paddr_t paddr,
  bufferptr &bptr)
{
  ceph_assert(device);
  ceph_assert(bptr.is_page_aligned());
  rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
  if (!check_valid_range(addr, bptr)) {
    co_return co_await read_ertr::future<>(
      crimson::ct_error::erange::make());
  }
  co_return co_await device->read(
    addr,
    bptr);
}

BlockRBManager::close_ertr::future<> BlockRBManager::close()
{
  ceph_assert(device);
  if (discard_queue) {
    // Drains before stopping, so that on a clean unmount nothing is left
    // freed-but-undiscarded and the next mount can skip the sweep.
    co_await discard_queue->stop();
    discard_queue.reset();
  }
  allocator->close();
  co_return co_await device->close();
}

BlockRBManager::write_ertr::future<> BlockRBManager::write(
  rbm_abs_addr addr,
  bufferlist &bl)
{
  LOG_PREFIX(BlockRBManager::write);
  ceph_assert(device);
  bufferptr bptr;
  try {
    bptr = bufferptr(device->alloc_io_buffer(bl.length()));
    auto iter = bl.cbegin();
    iter.copy(bl.length(), bptr.c_str());
  } catch (const std::exception &e) {
    DEBUG("write: exception creating aligned buffer {}", e);
    ceph_assert(0 == "unhandled exception");
  }
  co_return co_await device->write(
    addr,
    std::move(bptr));
}

#ifdef UNIT_TESTS_BUILT
void BlockRBManager::prefill_fragmented_device()
{
  LOG_PREFIX(BlockRBManager::prefill_fragmented_device);
  // the first 3 blocks must be allocated to lba root
  // and backref root during mkfs
  for (size_t block = get_block_size() * 3;
      block <= get_size() - get_block_size() * 3;
      block += get_block_size() * 2) {
    DEBUG("marking {}~{} used",
      get_start_rbm_addr() + block,
      get_block_size());
    allocator->mark_extent_used(
      get_start_rbm_addr() + block,
      get_block_size());
  }
}
#endif

}
