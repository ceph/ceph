// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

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
  return open_ertr::now();
}

bool BlockRBManager::check_valid_range(rbm_abs_addr addr, size_t len) {
  LOG_PREFIX(BlockRBManager::check_valid_range);
  rbm_abs_addr start = device->get_shard_start();
  rbm_abs_addr end = device->get_shard_end();
  if (addr < start || len > end - start || addr > end - len) {
    ERROR("out of range: start {}, end {}, addr {}, length {}",
      start, end, addr, len);
    return false;
  }
  return true;
}

bool BlockRBManager::check_valid_range(rbm_abs_addr addr, bufferptr &bptr) {
  return check_valid_range(addr, bptr.length());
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

BlockRBManager::write_ertr::future<> BlockRBManager::writev(
  paddr_t paddr,
  bufferlist bl)
{
  ceph_assert(device);
  if (bl.length() == 0) {
    co_return;
  }
  ceph_assert((bl.length() % get_block_size()) == 0);
  rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
  if (!check_valid_range(addr, bl.length())) {
    co_return co_await write_ertr::future<>(
      crimson::ct_error::erange::make());
  }
  co_return co_await device->writev(
    addr,
    std::move(bl));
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
