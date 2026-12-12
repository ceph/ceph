//-*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "crimson/os/seastore/extblkdev_provider.h"
#include "crimson/os/seastore/device.h"

namespace ceph {
  namespace buffer {
    class bufferptr;
  }
}

namespace crimson::os::seastore::random_block_device {

// from blk/BlockDevice.h
#if defined(__linux__)
#if !defined(F_SET_FILE_RW_HINT)
#define F_LINUX_SPECIFIC_BASE 1024
#define F_SET_FILE_RW_HINT         (F_LINUX_SPECIFIC_BASE + 14)
#endif
// These values match Linux definition
// https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/include/uapi/linux/fcntl.h#n56
#define  WRITE_LIFE_NOT_SET  	0 	// No hint information set
#define  WRITE_LIFE_NONE  	1       // No hints about write life time
#define  WRITE_LIFE_SHORT  	2       // Data written has a short life time
#define  WRITE_LIFE_MEDIUM  	3    	// Data written has a medium life time
#define  WRITE_LIFE_LONG  	4       // Data written has a long life time
#define  WRITE_LIFE_EXTREME  	5     	// Data written has an extremely long life time
#define  WRITE_LIFE_MAX  	6
#else
// On systems don't have WRITE_LIFE_* only use one FD
// And all files are created equal
#define  WRITE_LIFE_NOT_SET  	0 	// No hint information set
#define  WRITE_LIFE_NONE  	0       // No hints about write life time
#define  WRITE_LIFE_SHORT  	0       // Data written has a short life time
#define  WRITE_LIFE_MEDIUM  	0    	// Data written has a medium life time
#define  WRITE_LIFE_LONG  	0       // Data written has a long life time
#define  WRITE_LIFE_EXTREME  	0    	// Data written has an extremely long life time
#define  WRITE_LIFE_MAX  	1
#endif

using read_ertr = crimson::errorator<
  crimson::ct_error::input_output_error,
  crimson::ct_error::invarg,
  crimson::ct_error::enoent,
  crimson::ct_error::erange>;

using write_ertr = crimson::errorator<
  crimson::ct_error::input_output_error,
  crimson::ct_error::invarg,
  crimson::ct_error::ebadf,
  crimson::ct_error::enospc>;

using open_ertr = crimson::errorator<
  crimson::ct_error::input_output_error,
  crimson::ct_error::invarg,
  crimson::ct_error::enoent>;

using nvme_command_ertr = crimson::errorator<
  crimson::ct_error::input_output_error>;

// Must match BlockIODriver::discard_ertr: NVMeIODriver derives from
// BlockIODriver and inherits its discard().
using discard_ertr = crimson::errorator<
  crimson::ct_error::input_output_error,
  crimson::ct_error::operation_not_supported>;

constexpr uint32_t RBM_SUPERBLOCK_SIZE = 4096;

class RBMDevice : public Device {
public:
  using Device::read;
  read_ertr::future<> read (
    paddr_t addr,
    size_t len,
    ceph::bufferptr &out) final {
    uint64_t rbm_addr = convert_paddr_to_abs_addr(addr);
    return read(rbm_addr, out);
  }
  read_ertr::future<> readv(
    paddr_t addr,
    std::vector<bufferptr> ptrs) final {
    uint64_t rbm_addr = convert_paddr_to_abs_addr(addr);
    return _readv(rbm_addr, std::move(ptrs));
  }
protected:
  device_superblock_t super;
  device_shard_info_t shard_info;
  // Set up during do_shard_mount() when an ExtBlkDev plugin claims the
  // device; null otherwise, which is the normal case for ordinary drives.
  ExtBlkDevProviderRef capability;
  uint32_t device_shard_nums = 0;
  store_index_t store_index = 0;
  bool shard_status = true;
  virtual read_ertr::future<> _readv(
    uint64_t offset,
    std::vector<bufferptr> ptrs) = 0;

public:
  RBMDevice(
    const std::string &path,
    device_type_t dtype,
    device_id_t id,
    store_index_t store_index = 0)
  : Device(path, dtype,id),
    store_index(store_index) {}
  virtual ~RBMDevice() = default;

  template <typename T>
  static std::unique_ptr<T> create() {
    return std::make_unique<T>();
  }

  magic_t get_magic() const final {
    return super.config.spec.magic;
  }

  backend_type_t get_backend_type() const final {
    return backend_type_t::RANDOM_BLOCK;
  }

  const seastore_meta_t &get_meta() const final {
    return super.config.meta;
  }

  device_set_t& get_cache_devices() final {
    return super.config.cache_devices;
  }
  device_set_t& get_data_devices() final {
    return super.config.data_devices;
  }
  std::size_t get_available_size() const { return super.total_size; }
  extent_len_t get_block_size() const { return super.block_size; }

  read_ertr::future<uint32_t> get_shard_nums() final;

  virtual read_ertr::future<> read(
    uint64_t offset,
    bufferptr &bptr) = 0;

  /*
   * Multi-stream write
   *
   * Give hint to device about classification of data whose life time is similar
   * with each other. Data with same stream value will be managed together in
   * SSD for better write performance.
   */
  virtual write_ertr::future<> write(
    uint64_t offset,
    bufferptr bptr,
    uint16_t stream = 0) = 0;

  virtual discard_ertr::future<> discard(
    uint64_t offset,
    uint64_t len) { return seastar::now(); }

  /// False when discard() will never reach the device, so SeaStore can skip
  /// the discard pipeline and tell the operator instead of silently
  /// believing space was reclaimed.
  virtual bool is_discard_supported() const { return false; }

  virtual open_ertr::future<> open(
      const std::string& path,
      seastar::open_flags mode) = 0;

  virtual write_ertr::future<> writev(
    uint64_t offset,
    ceph::bufferlist bl,
    uint16_t stream = 0) = 0;

  bool is_end_to_end_data_protection() const final {
    return super.is_end_to_end_data_protection();
  }

  ExtBlkDevProvider* get_capability_provider() const final {
    return capability.get();
  }

  bool needs_discard_reconciliation() const final {
    return !super.clean_unmount;
  }

  seastar::future<> record_mount_state(bool clean) final;

  /**
   * This shard's share of the device's logical address space.
   *
   * Device-level capacity figures are scaled by this so that, when
   * SeaStore::stat() sums across shards, the result is the device's capacity
   * rather than N times it. See the apportionment argument in
   * doc/dev/crimson/FCM_Crimson_Design.md.
   */
  double get_partition_frac() const;

  /// Detect and attach an ExtBlkDev plugin. Called from do_shard_mount().
  seastar::future<> attach_capability_provider();

  virtual nvme_command_ertr::future<> initialize_nvme_features() { 
    return nvme_command_ertr::now(); 
  }

  mkfs_ret do_mkfs(device_config_t);

  // shard 0 mkfs
  mkfs_ret do_primary_mkfs(device_config_t, int shard_num, size_t journal_size);

  mount_ret do_mount();

  mount_ret do_shard_mount();

  write_ertr::future<> write_rbm_superblock();

  read_ertr::future<device_superblock_t> read_rbm_superblock(rbm_abs_addr addr);

  using stat_device_ret =
    read_ertr::future<seastar::stat_data>;
  virtual stat_device_ret stat_device() = 0;

  virtual std::string get_device_path() const = 0;

  uint64_t get_journal_size() const {
    return super.journal_size;
  }

  static rbm_abs_addr get_shard_reserved_size() {
    return RBM_SUPERBLOCK_SIZE;
  }

  rbm_abs_addr get_shard_journal_start() {
    return shard_info.start_offset + get_shard_reserved_size();
  }

  uint64_t get_shard_start() const {
    return shard_info.start_offset;
  }

  uint64_t get_shard_end() const {
    return shard_info.start_offset + shard_info.size;
  }
};
using RBMDeviceRef = std::unique_ptr<RBMDevice>;

constexpr uint64_t DEFAULT_TEST_CBJOURNAL_SIZE = 1 << 26;

class EphemeralRBMDevice : public RBMDevice {
public:
  uint64_t size = 0;
  uint64_t block_size = 0;
  constexpr static uint32_t TEST_BLOCK_SIZE = 4096;

  EphemeralRBMDevice(
    const std::string &path,
    device_id_t id,
    size_t size,
    uint64_t block_size)
    : RBMDevice(path, device_type_t::EPHEMERAL_MAIN, id),
      size(size),
      block_size(block_size),
      buf(nullptr) {}
  ~EphemeralRBMDevice() {
    if (buf) {
      ::munmap(buf, size);
      buf = nullptr;
    }
  }

  std::size_t get_available_size() const final { return size; }
  extent_len_t get_block_size() const final { return block_size; }

  mount_ret mount() final;
  mkfs_ret mkfs(device_config_t config) final;

  open_ertr::future<> open(
    const std::string &in_path,
    seastar::open_flags mode) override;

  write_ertr::future<> write(
    uint64_t offset,
    bufferptr bptr,
    uint16_t stream = 0) override;

  using RBMDevice::read;
  read_ertr::future<> read(
    uint64_t offset,
    bufferptr &bptr) override;
  read_ertr::future<> _readv(
    uint64_t offset,
    std::vector<bufferptr> ptrs) override;

  close_ertr::future<> close() override;

  write_ertr::future<> writev(
    uint64_t offset,
    ceph::bufferlist bl,
    uint16_t stream = 0) final;

  stat_device_ret stat_device() final {
    seastar::stat_data stat;
    stat.block_size = block_size;
    stat.size = size;
    return stat_device_ret(
      read_ertr::ready_future_marker{},
      stat
    );
  }

  std::string get_device_path() const final {
    return "";
  }

  char *buf;
};
using EphemeralRBMDeviceRef = std::unique_ptr<EphemeralRBMDevice>;
EphemeralRBMDeviceRef create_test_ephemeral(
  device_id_t id,
  uint64_t journal_size = DEFAULT_TEST_CBJOURNAL_SIZE,
  uint64_t data_size = DEFAULT_TEST_CBJOURNAL_SIZE);

}
