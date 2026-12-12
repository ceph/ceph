// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

#include <fcntl.h>

#include "crimson/common/log.h"
#include "crimson/common/errorator-utils.h"
#include "crimson/os/seastore/logging.h"

#include "include/buffer.h"
#include "rbm_device.h"
#include "nvme_block_device.h"
#include "block_rb_manager.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore::random_block_device {

RBMDevice::mkfs_ret RBMDevice::do_primary_mkfs(device_config_t config,
  int shard_num, size_t journal_size) {
  LOG_PREFIX(RBMDevice::do_primary_mkfs);
  check_create_device_ret maybe_create = check_create_device_ertr::now();
  using crimson::common::get_conf;
  if (get_conf<bool>("seastore_block_create") && !get_device_path().empty()) {
    auto size = get_conf<Option::size_t>("seastore_device_size");
    maybe_create = check_create_device(get_device_path(), size);
  }

  co_await std::move(maybe_create);
  auto st = co_await stat_device(
  ).safe_then([] (auto st) mutable {
    return std::optional<seastar::stat_data>(st);
  }).handle_error(crimson::ct_error::all_same_way([]{
    return std::nullopt;
  }));

  if (!st) {
    co_return co_await mkfs_ertr::future<>(
      crimson::ct_error::input_output_error::make()
    );
  }

  config.spec.id |= 0x80;
  const size_t cur_block_size = (*st).block_size;
  const size_t cur_total_size = (*st).size;
  ceph_assert_always(journal_size > 0 ||
                     config.spec.dtype == device_type_t::HDD);
  ceph_assert_always(cur_total_size >= journal_size);
  ceph_assert_always(shard_num > 0);

  const size_t aligned_size =
    (cur_total_size / shard_num) -
    ((cur_total_size / shard_num) % cur_block_size);

  std::vector<device_shard_info_t> shard_infos(shard_num);
  for (int i = 0; i < shard_num; i++) {
    shard_infos[i].size = aligned_size;
    shard_infos[i].start_offset = i * aligned_size;
    assert(shard_infos[i].size > journal_size);
  }
  shard_info = shard_infos[seastar::this_shard_id()];
  super = device_superblock_t::make_rbm(
    shard_num,
    cur_block_size,
    cur_total_size,
    journal_size,
    std::move(config),
    std::move(shard_infos));
  DEBUG("super {} ", super);
  ceph_assert(super.config.spec.id == device_id);

  // write super block
  co_await open(get_device_path(),
    seastar::open_flags::rw | seastar::open_flags::dsync
  ).handle_error(
    mkfs_ertr::pass_further{},
    crimson::ct_error::assert_all(
    "Invalid error open in RBMDevice::do_primary_mkfs")
  );
  co_await initialize_nvme_features();

  // Discard the whole device before laying down the superblock. Without
  // this, redeploying an OSD on a compressing drive leaves the previous
  // tenant's data occupying physical media even though the store is
  // logically empty -- the drive has no idea the host threw the data away.
  if (crimson::common::get_conf<bool>("seastore_discard_on_mkfs") &&
      is_discard_supported()) {
    const uint64_t max_len = crimson::common::get_conf<Option::size_t>(
      "seastore_discard_max_length").value;
    const uint64_t total = (*st).size;
    LOG_PREFIX(RBMDevice::do_primary_mkfs);
    INFO("{} discarding whole device, 0x{:x} bytes",
         device_id_printer_t{get_device_id()}, total);
    for (uint64_t pos = 0; pos < total; pos += max_len) {
      uint64_t chunk = std::min<uint64_t>(max_len, total - pos);
      bool ok = co_await discard(pos, chunk
      ).safe_then([] {
        return seastar::make_ready_future<bool>(true);
      }).handle_error(crimson::ct_error::all_same_way([] {
        return seastar::make_ready_future<bool>(false);
      }));
      if (!ok) {
        // Not fatal: mkfs still produces a usable store, the drive just
        // starts out holding stale data.
        WARN("{} whole-device discard failed at 0x{:x}, continuing",
             device_id_printer_t{get_device_id()}, pos);
        break;
      }
    }
  }

  co_await write_rbm_superblock(
  ).handle_error(
    mkfs_ertr::pass_further{},
    crimson::ct_error::assert_all(
    "Invalid error write_rbm_superblock in RBMDevice::do_primary_mkfs"
  ));
  co_await close();
}

write_ertr::future<> RBMDevice::write_rbm_superblock()
{
  bufferlist meta_b_header;
  super.crc = 0;
  encode(super, meta_b_header);
  // If NVMeDevice supports data protection, CRC for checksum is not required
  // NVMeDevice is expected to generate and store checksum internally.
  // CPU overhead for CRC might be saved.
  if (is_end_to_end_data_protection()) {
    super.crc = -1;
  } else {
    super.crc = meta_b_header.crc32c(-1);
  }

  bufferlist bl;
  encode(super, bl);
  auto bp = bufferptr(alloc_io_buffer(super.block_size));
  bp.zero();
  // magic at offset 0, followed by 37 bytes of null padding (just zeroed)
  std::memcpy(bp.c_str(),
	      CRIMSON_DEVICE_SUPERBLOCK_MAGIC.data(), SUPERBLOCK_MAGIC_SIZE);
  // DENC-encoded superblock at offset 60
  assert(SUPERBLOCK_HEADER_PREFIX + bl.length() < super.block_size);
  auto iter = bl.begin();
  iter.copy(bl.length(), bp.c_str() + SUPERBLOCK_HEADER_PREFIX);
  co_return co_await write(RBM_START_ADDRESS, bp);
}

read_ertr::future<device_superblock_t> RBMDevice::read_rbm_superblock(
  rbm_abs_addr addr)
{
  LOG_PREFIX(RBMDevice::read_rbm_superblock);
  assert(super.block_size > 0);
  auto bptr = bufferptr(alloc_io_buffer(super.block_size));
  co_await read(addr, bptr);

  // verify magic at offset 0
  superblock_magic_t disk_magic;
  std::memcpy(disk_magic.data(), bptr.c_str(), SUPERBLOCK_MAGIC_SIZE);
  if (disk_magic != CRIMSON_DEVICE_SUPERBLOCK_MAGIC) {
    ERROR("invalid superblock magic in read_rbm_superblock, got: {:02x}",
      fmt::join(
        std::views::transform(disk_magic,
          [](std::byte b) { return std::to_integer<uint8_t>(b); }),
        " "));
    co_return co_await read_ertr::future<device_superblock_t>(
      crimson::ct_error::input_output_error::make()
    );
  }

  // decode DENC superblock from offset 60
  bufferlist bl;
  bl.append(bptr.c_str() + SUPERBLOCK_HEADER_PREFIX,
	    bptr.length() - SUPERBLOCK_HEADER_PREFIX);
  auto p = bl.cbegin();
  device_superblock_t super_block;
  bool err = false;
  try {
    decode(super_block, p);
  } catch (ceph::buffer::error& e) {
    DEBUG("read_rbm_superblock: unable to decode rbm super block {}",
	  e.what());
    err = true;
  }
  if (err) {
    co_return co_await read_ertr::future<device_superblock_t>(
      crimson::ct_error::input_output_error::make()
    );
  }
  checksum_t crc = super_block.crc;
  bufferlist meta_b_header;
  super_block.crc = 0;
  encode(super_block, meta_b_header);
  assert(SUPERBLOCK_HEADER_PREFIX +
	 ceph::encoded_sizeof<device_superblock_t>(super_block) <
	 super_block.block_size);

  // Do CRC verification only if data protection is not supported.
  if (super_block.is_end_to_end_data_protection() == false) {
    if (meta_b_header.crc32c(-1) != crc) {
      DEBUG("bad crc on super block, expected {} != actual {} ",
	    meta_b_header.crc32c(-1), crc);
      co_return co_await read_ertr::future<device_superblock_t>(
	crimson::ct_error::input_output_error::make()
      );
    }
  } else {
    ceph_assert_always(crc == (checksum_t)-1);
  }
  super_block.crc = crc;
  ceph_assert(super_block.config.spec.id == device_id);
  super = super_block;
  DEBUG("got {} ", super);
  co_return co_await read_ertr::future<device_superblock_t>(
    read_ertr::ready_future_marker{},
    super_block
  );
}

RBMDevice::mount_ret RBMDevice::do_shard_mount()
{
  co_await open(get_device_path(),
    seastar::open_flags::rw | seastar::open_flags::dsync
  ).handle_error(
    mkfs_ertr::pass_further{},
    crimson::ct_error::assert_all(
    "Invalid error open in RBMDevice::do_shard_mount")
  );

  auto st = co_await stat_device(
  ).safe_then([] (auto st) mutable {
    return std::optional<seastar::stat_data>(st);
  }).handle_error(crimson::ct_error::all_same_way([]{
    return std::nullopt;
  }));
  if (!st) {
    co_return co_await mount_ertr::future<>(
      crimson::ct_error::input_output_error::make()
    );

  }
  assert((*st).block_size > 0);
  super.block_size = (*st).block_size;
  auto s = co_await read_rbm_superblock(RBM_START_ADDRESS
  ).handle_error(
    mount_ertr::pass_further{},
    crimson::ct_error::assert_all(
    "Invalid error read_rbm_superblock in RBMDevice::do_shard_mount")
  );
  LOG_PREFIX(RBMDevice::do_shard_mount);
  if(seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index >= s.shard_num) {
    INFO("{} shard_id {} out of range {}",
         device_id_printer_t{get_device_id()},
         seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index,
         s.shard_num);
    shard_status = false;
    co_return;
  }
  shard_info = s.shard_infos[seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index];
  INFO("{} read {}", device_id_printer_t{get_device_id()}, shard_info);
  s.validate();

  co_await attach_capability_provider();
}

double RBMDevice::get_partition_frac() const
{
  // Every shard carves its slice out of one logical address space, and the
  // drive compresses uniformly across that space, so a shard's expected
  // share of the physical media is its share of the logical space. Summing
  // the scaled figures across shards reproduces the device total exactly,
  // because the fractions sum to 1 by construction.
  uint64_t total = 0;
  for (const auto &si : super.shard_infos) {
    total += si.size;
  }
  if (total == 0 || shard_info.size == 0) {
    return 1.0;
  }
  return static_cast<double>(shard_info.size) / static_cast<double>(total);
}

seastar::future<> RBMDevice::record_mount_state(bool clean)
{
  LOG_PREFIX(RBMDevice::record_mount_state);
  // Runs on the root device object, which holds no open handle outside
  // mkfs, so open around the write. Three small I/Os at mount and unmount
  // is a cheap price for not having N shards race on one superblock.
  //
  // Every failure here is non-fatal and deliberately so: the worst outcome
  // is that the next mount runs a reconciliation sweep it did not need, or
  // skips one it did -- and the latter cannot happen, because a failure to
  // write `true` leaves the flag at `false`.
  bool opened = co_await open(get_device_path(),
    seastar::open_flags::rw | seastar::open_flags::dsync
  ).safe_then([] {
    return seastar::make_ready_future<bool>(true);
  }).handle_error(crimson::ct_error::all_same_way([] {
    return seastar::make_ready_future<bool>(false);
  }));
  if (!opened) {
    WARN("{} cannot open device to record mount state",
         device_id_printer_t{get_device_id()});
    co_return;
  }

  auto st = co_await stat_device(
  ).safe_then([](auto st) {
    return seastar::make_ready_future<std::optional<seastar::stat_data>>(st);
  }).handle_error(crimson::ct_error::all_same_way([] {
    return seastar::make_ready_future<std::optional<seastar::stat_data>>();
  }));

  if (st) {
    super.block_size = (*st).block_size;
    auto sb = co_await read_rbm_superblock(RBM_START_ADDRESS
    ).safe_then([](auto sb) {
      return seastar::make_ready_future<std::optional<device_superblock_t>>(sb);
    }).handle_error(crimson::ct_error::all_same_way([] {
      return seastar::make_ready_future<std::optional<device_superblock_t>>();
    }));
    if (sb) {
      super = *sb;
      super.clean_unmount = clean;
      co_await write_rbm_superblock().handle_error(
        crimson::ct_error::all_same_way([] {
          return seastar::now();
        }));
      DEBUG("{} clean_unmount={}",
            device_id_printer_t{get_device_id()}, clean);
    } else {
      WARN("{} cannot read superblock to record mount state",
           device_id_printer_t{get_device_id()});
    }
  }

  co_await close().handle_error(crimson::ct_error::all_same_way([] {
    return seastar::now();
  }));
}

seastar::future<> RBMDevice::attach_capability_provider()
{
  LOG_PREFIX(RBMDevice::attach_capability_provider);
  capability = co_await ExtBlkDevProvider::detect(
    get_device_path(), get_partition_frac(), get_device_id());
  if (capability) {
    INFO("{} capability provider \"{}\" attached",
         device_id_printer_t{get_device_id()}, capability->get_plugin_id());
  }
}

read_ertr::future<uint32_t> RBMDevice::get_shard_nums()
{
  co_await open(get_device_path(),
    seastar::open_flags::rw | seastar::open_flags::dsync
  ).handle_error(
    crimson::ct_error::assert_all(
    "Invalid error open in RBMDevice::get_shard_nums")
  );

  auto st = co_await stat_device(
  ).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error stat_device in RBMDevice::get_shard_nums")
  );

  assert(st.block_size > 0);
  super.block_size = st.block_size;
  auto sb = co_await read_rbm_superblock(RBM_START_ADDRESS
  ).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error in RBMDevice::get_shard_nums")
  );

  // The root device is only opened for this probe; the sharded devices open
  // their own. Close it so the SPDK qpair and controller reference are
  // released.
  co_await close();
  co_return sb.shard_num;
}

EphemeralRBMDeviceRef create_test_ephemeral(
  device_id_t id,
  uint64_t journal_size,
  uint64_t data_size)
{
  std::string path;
  return EphemeralRBMDeviceRef(
    new EphemeralRBMDevice(
      path,
      DEVICE_ID_RANDOM_BLOCK_MIN + id,
      (journal_size + data_size) * seastar::this_smp_shard_count() +
	random_block_device::RBMDevice::get_shard_reserved_size(),
      EphemeralRBMDevice::TEST_BLOCK_SIZE));
}

open_ertr::future<> EphemeralRBMDevice::open(
  const std::string &in_path,
   seastar::open_flags mode) {
  LOG_PREFIX(EphemeralRBMDevice::open);
  if (buf) {
    return open_ertr::now();
  }

  DEBUG(
    "Initializing test memory device {}",
    size);

  // memset 0 is not needed: anonymous mapping is zero-filled
  void* addr = ::mmap(nullptr, size, PROT_READ | PROT_WRITE,
    MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);

  buf = (char*)addr;

  return open_ertr::now();
}

// Complete an I/O asynchronously like a real device does, see
// EphemeralSegmentManager. Tests of the transaction batching depend on it.
template <typename ertr>
static typename ertr::template future<> complete_async()
{
  return ertr::now().safe_then([] {
    return seastar::yield();
  });
}

write_ertr::future<> EphemeralRBMDevice::write(
  uint64_t offset,
  bufferptr bptr,
  uint16_t stream) {
  LOG_PREFIX(EphemeralRBMDevice::write);
  ceph_assert(buf);
  DEBUG(
    "EphemeralRBMDevice: write offset {} len {}",
    offset,
    bptr.length());

  ::memcpy(buf + offset, bptr.c_str(), bptr.length());

  return complete_async<write_ertr>();
}

read_ertr::future<> EphemeralRBMDevice::_readv(
  uint64_t offset,
  std::vector<bufferptr> ptrs) {
  LOG_PREFIX(EphemeralRBMDevice::_readv);
  ceph_assert(buf);
  DEBUG(
    "EphemeralRBMDevice: read offset {} {} buffers",
    offset,
    ptrs.size());

  for (auto &ptr : ptrs) {
    ptr.copy_in(0, ptr.length(), buf + offset);
    offset += ptr.length();
  }

  return complete_async<read_ertr>();
}

read_ertr::future<> EphemeralRBMDevice::read(
  uint64_t offset,
  bufferptr &bptr) {
  LOG_PREFIX(EphemeralRBMDevice::read);
  ceph_assert(buf);
  DEBUG(
    "EphemeralRBMDevice: read offset {} len {}",
    offset,
    bptr.length());

  bptr.copy_in(0, bptr.length(), buf + offset);
  return complete_async<read_ertr>();
}

Device::close_ertr::future<> EphemeralRBMDevice::close() {
  LOG_PREFIX(EphemeralRBMDevice::close);
  DEBUG(" close ");
  return close_ertr::now();
}

write_ertr::future<> EphemeralRBMDevice::writev(
  uint64_t offset,
  ceph::bufferlist bl,
  uint16_t stream) {
  LOG_PREFIX(EphemeralRBMDevice::writev);
  ceph_assert(buf);
  DEBUG(
    "EphemeralRBMDevice: write offset {} len {}",
    offset,
    bl.length());

  bl.begin().copy(bl.length(), buf + offset);
  return complete_async<write_ertr>();
}

EphemeralRBMDevice::mount_ret EphemeralRBMDevice::mount() {
  return do_shard_mount();
}

EphemeralRBMDevice::mkfs_ret EphemeralRBMDevice::mkfs(device_config_t config) {
  return do_primary_mkfs(config, seastar::this_smp_shard_count(), DEFAULT_TEST_CBJOURNAL_SIZE);
}

}

