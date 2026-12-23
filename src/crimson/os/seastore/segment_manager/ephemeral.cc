// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

#include "crimson/common/log.h"

#include "include/buffer.h"
#include "crimson/os/seastore/segment_manager/ephemeral.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_seastore_device);
  }
}

namespace crimson::os::seastore::segment_manager {

std::ostream &operator<<(std::ostream &lhs, const ephemeral_config_t &c) {
  return lhs << "ephemeral_config_t(size=0x"
             << std::hex << c.size
             << ", block_size=0x" << c.block_size
             << ", segment_size=0x" << c.segment_size
             << std::dec << ")";
}

EphemeralSegmentManagerRef create_test_ephemeral(
  device_id_t id,
  device_type_t dtype)
{
  return EphemeralSegmentManagerRef(
    new EphemeralSegmentManager(id, dtype, DEFAULT_TEST_EPHEMERAL));
}

device_spec_t get_ephemeral_device_spec(
  device_id_t id,
  bool is_cache,
  bool is_cold)
{
  magic_t magic = 0xabcd;
  return device_spec_t{
    magic,
    is_cache
      ? device_type_t::EPHEMERAL_MAIN
      : (is_cold
         ? device_type_t::EPHEMERAL_COLD
         : device_type_t::EPHEMERAL_MAIN),
    backend_type_t::SEGMENTED,
    id};
}

device_config_t get_ephemeral_device_config(
  device_id_t id,
  device_set_t cache_devices,
  device_set_t data_devices,
  bool is_major_device)
{
  seastore_meta_t meta = {};
  return {is_major_device,
          get_ephemeral_device_spec(
            id,
            !is_major_device,
            is_major_device && !cache_devices.empty()),
          meta,
          cache_devices,
          data_devices};
}

EphemeralSegment::EphemeralSegment(
  EphemeralSegmentManager &manager, segment_id_t id)
  : manager(manager), id(id) {}

segment_off_t EphemeralSegment::get_write_capacity() const
{
  return manager.get_segment_size();
}

Segment::close_ertr::future<> EphemeralSegment::close()
{
  return manager.segment_close(id).safe_then([] {
    return seastar::yield();
  });
}

Segment::write_ertr::future<> EphemeralSegment::write(
  segment_off_t offset, ceph::bufferlist bl)
{
  if (offset < write_pointer || offset % manager.config.block_size != 0)
    return crimson::ct_error::invarg::make();

  if (offset + bl.length() > (size_t)manager.get_segment_size())
    return crimson::ct_error::enospc::make();

  return manager.segment_write(paddr_t::make_seg_paddr(id, offset), bl);
}

Segment::write_ertr::future<> EphemeralSegment::advance_wp(
  segment_off_t offset)
{
  return write_ertr::now();
}

Segment::close_ertr::future<> EphemeralSegmentManager::segment_close(segment_id_t id)
{
  auto s_id = id.device_segment_id();
  if (segment_state[s_id] != segment_state_t::OPEN)
    return crimson::ct_error::invarg::make();

  segment_state[s_id] = segment_state_t::CLOSED;
  return Segment::close_ertr::now().safe_then([] {
    return seastar::yield();
  });
}

EphemeralSegmentManager::mkfs_ret
EphemeralSegmentManager::mkfs(device_config_t _config)
{
  logger().info(
    "Mkfs ephemeral segment manager with {}",
    _config);
  ceph_assert(_config.spec.id == device_id);
  ceph_assert(_config.spec.dtype == dtype);
  device_config = _config;
  return mkfs_ertr::now();
}

Segment::write_ertr::future<> EphemeralSegmentManager::segment_write(
  paddr_t addr,
  ceph::bufferlist bl,
  bool ignore_check)
{
  auto& seg_addr = addr.as_seg_paddr();
  logger().debug(
    "segment_write to segment {} at offset 0x{:x}, "
    "physical offset 0x{:x}, len 0x{:x}, crc 0x{:x}",
    seg_addr.get_segment_id(),
    seg_addr.get_segment_off(),
    get_offset(addr),
    bl.length(),
    bl.crc32c(1));
  if (!ignore_check && segment_state[seg_addr.get_segment_id().device_segment_id()] 
      != segment_state_t::OPEN)
    return crimson::ct_error::invarg::make();

  bl.begin().copy(bl.length(), buffer + get_offset(addr));
  return Segment::write_ertr::now().safe_then([] {
    return seastar::yield();
  });
}

EphemeralSegmentManager::init_ertr::future<> EphemeralSegmentManager::init()
{
  logger().info(
    "Initing ephemeral segment manager with config {}",
    config);

  if (config.block_size % (4<<10) != 0) {
    return crimson::ct_error::invarg::make();
  }
  if (config.segment_size % config.block_size != 0) {
    return crimson::ct_error::invarg::make();
  }
  if (config.size % config.segment_size != 0) {
    return crimson::ct_error::invarg::make();
  }

  // memset 0 is not needed: anonymous mapping is zero-filled
  void* addr = ::mmap(nullptr, config.size, PROT_READ | PROT_WRITE,
                      MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);

  segment_state.resize(config.size / config.segment_size, segment_state_t::EMPTY);

  if (addr == MAP_FAILED)
    return crimson::ct_error::enospc::make();

  buffer = (char*)addr;

  return init_ertr::now().safe_then([] {
    return seastar::yield();
  });
}

EphemeralSegmentManager::~EphemeralSegmentManager()
{
  if (buffer) {
    ::munmap(buffer, config.size);
  }
}

void EphemeralSegmentManager::remount()
{
  for (auto &i : segment_state) {
    if (i == Segment::segment_state_t::OPEN)
      i = Segment::segment_state_t::CLOSED;
  }
}

SegmentManager::open_ertr::future<SegmentRef> EphemeralSegmentManager::open(
  segment_id_t id)
{
  auto s_id = id.device_segment_id();
  if (s_id >= get_num_segments()) {
    logger().error("EphemeralSegmentManager::open: invalid segment {}", id);
    return crimson::ct_error::invarg::make();
  }

  if (segment_state[s_id] != segment_state_t::EMPTY) {
    logger().error("EphemeralSegmentManager::open: segment {} not empty", id);
    return crimson::ct_error::invarg::make();
  }

  segment_state[s_id] = segment_state_t::OPEN;
  return open_ertr::make_ready_future<SegmentRef>(new EphemeralSegment(*this, id));
}

SegmentManager::release_ertr::future<> EphemeralSegmentManager::release(
  segment_id_t id)
{
  auto s_id = id.device_segment_id();
  logger().debug("EphemeralSegmentManager::release: {}", id);

  if (s_id >= get_num_segments()) {
    logger().error(
      "EphemeralSegmentManager::release: invalid segment {}",
      id);
    return crimson::ct_error::invarg::make();
  }

  if (segment_state[s_id] != segment_state_t::CLOSED) {
    logger().error(
      "EphemeralSegmentManager::release: segment id {} not closed",
      id);
    return crimson::ct_error::invarg::make();
  }

  ::memset(buffer + get_offset(paddr_t::make_seg_paddr(id, 0)), 0, config.segment_size);
  segment_state[s_id] = segment_state_t::EMPTY;
  return release_ertr::now().safe_then([] {
    return seastar::yield();
  });
}

SegmentManager::read_ertr::future<> EphemeralSegmentManager::read(
  paddr_t addr,
  size_t len,
  ceph::bufferptr &out)
{
  auto& seg_addr = addr.as_seg_paddr();
  if (seg_addr.get_segment_id().device_segment_id() >= get_num_segments()) {
    logger().error(
      "EphemeralSegmentManager::read: invalid segment {}",
      addr);
    return crimson::ct_error::invarg::make();
  }

  if (seg_addr.get_segment_off() + len > config.segment_size) {
    logger().error(
      "EphemeralSegmentManager::read: invalid offset {}~0x{:x}!",
      addr,
      len);
    return crimson::ct_error::invarg::make();
  }

  out.copy_in(0, len, buffer + get_offset(addr));
  maybe_misread(get_offset(addr), out);

  bufferlist bl;
  bl.push_back(out);
  logger().debug(
    "segment_read to segment {} at offset 0x{:x}, "
    "physical offset 0x{:x}, length 0x{:x}, crc 0x{:x}",
    seg_addr.get_segment_id().device_segment_id(),
    seg_addr.get_segment_off(),
    get_offset(addr),
    len,
    bl.begin().crc32c(len, 1));

  return finish_read(get_offset(addr), len);
}

void EphemeralSegmentManager::maybe_misread(
  size_t offset,
  ceph::bufferptr &out)
{
  if (misreads > 0 &&
      misread_offset >= offset && misread_offset < offset + out.length()) {
    out.c_str()[misread_offset - offset] ^= 1;
    --misreads;
  }
}

SegmentManager::read_ertr::future<> EphemeralSegmentManager::finish_read(
  size_t offset,
  size_t len)
{
  const bool unreadable = unreadable_offset &&
    *unreadable_offset >= offset && *unreadable_offset < offset + len;
  return read_ertr::now().safe_then([] {
    return seastar::yield();
  }).safe_then([unreadable]() -> read_ertr::future<> {
    if (unreadable) {
      return crimson::ct_error::input_output_error::make();
    }
    return read_ertr::now();
  });
}

SegmentManager::read_ertr::future<> EphemeralSegmentManager::readv(
  paddr_t addr,
  std::vector<bufferptr> ptrs)
{
  size_t len = 0;
  for (auto &ptr : ptrs) {
    len += ptr.length();
  }
  auto& seg_addr = addr.as_seg_paddr();
  if (seg_addr.get_segment_id().device_segment_id() >= get_num_segments()) {
    logger().error(
      "EphemeralSegmentManager::readv: invalid segment {}",
      addr);
    return crimson::ct_error::invarg::make();
  }

  if (seg_addr.get_segment_off() + len > config.segment_size) {
    logger().error(
      "EphemeralSegmentManager::read: invalid offset {}~0x{:x}!",
      addr,
      len);
    return crimson::ct_error::invarg::make();
  }

  auto offset = get_offset(addr);
  for (auto &ptr : ptrs) {
    ptr.copy_in(0, ptr.length(), buffer + offset);
    maybe_misread(offset, ptr);
    offset += ptr.length();
  }

  logger().debug(
    "segment_read to segment {} at offset 0x{:x}, "
    "physical offset 0x{:x}, length 0x{:x}",
    seg_addr.get_segment_id().device_segment_id(),
    seg_addr.get_segment_off(),
    get_offset(addr),
    len);

  return finish_read(get_offset(addr), len);
}

}
