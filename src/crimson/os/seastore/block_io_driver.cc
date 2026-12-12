// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab


#include <array>
#include <stdexcept>

#include <linux/fs.h>

#include <seastar/core/reactor.hh>

#include "include/buffer.h"

#include "crimson/common/config_proxy.h"
#include "crimson/common/errorator-utils.h"

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/block_io_driver.h"
#ifdef HAVE_CRIMSON_SPDK
#include "crimson/os/seastore/spdk_block_io_driver.h"
#endif

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

ceph::unique_leakable_ptr<ceph::buffer::raw>
BlockIODriver::alloc_io_buffer(size_t len)
{
  return ceph::buffer::create_page_aligned(len);
}

// ---------------------------------------------------------------------------
// Kernel/io_uring raw block I/O helpers.
//
// These are the long-standing BlockSegmentManager do_* helpers, moved here
// unchanged so both backends share a single implementation. They are kept as
// namespace-scope free functions (rather than member functions of the
// anonymous-namespace driver below) so the parallel_for_each lambdas retain
// linkage.
// ---------------------------------------------------------------------------

using write_ertr = BlockIODriver::write_ertr;
using read_ertr = BlockIODriver::read_ertr;

static write_ertr::future<> do_write(
  device_id_t device_id,
  seastar::file &device,
  uint64_t offset,
  bufferptr &bptr)
{
  LOG_PREFIX(block_io_driver_do_write);
  auto len = bptr.length();
  TRACE("{} poffset=0x{:x}~0x{:x} ...",
        device_id_printer_t{device_id}, offset, len);
  return device.dma_write(
    offset,
    bptr.c_str(),
    len
  ).handle_exception(
    [FNAME, device_id, offset, len](auto e) -> write_ertr::future<size_t> {
    ERROR("{} poffset=0x{:x}~0x{:x} got error -- {}",
          device_id_printer_t{device_id}, offset, len, e);
    return crimson::ct_error::input_output_error::make();
  }).then([FNAME, device_id, offset, len](auto result) -> write_ertr::future<> {
    if (result != len) {
      ERROR("{} poffset=0x{:x}~0x{:x} write len=0x{:x} inconsistent",
            device_id_printer_t{device_id}, offset, len, result);
      return crimson::ct_error::input_output_error::make();
    }
    TRACE("{} poffset=0x{:x}~0x{:x} done", device_id_printer_t{device_id}, offset, len);
    return write_ertr::now();
  });
}

static write_ertr::future<> do_writev(
  device_id_t device_id,
  seastar::file &device,
  uint64_t offset,
  bufferlist&& bl,
  size_t block_size)
{
  LOG_PREFIX(block_io_driver_do_writev);
  TRACE("{} poffset=0x{:x}~0x{:x}, {} buffers",
        device_id_printer_t{device_id}, offset, bl.length(), bl.get_num_buffers());

  // writev requires each buffer to be aligned to the disks' block
  // size, we need to rebuild here
  bl.rebuild_aligned(block_size);

  return seastar::do_with(
    bl.prepare_iovs(),
    std::move(bl),
    [&device, device_id, offset, FNAME](auto& iovs, auto& bl)
  {
    return write_ertr::parallel_for_each(
      iovs,
      [&device, device_id, offset, FNAME](auto& p) mutable
    {
      auto off = offset + p.offset;
      auto len = p.length;
      auto& iov = p.iov;
      TRACE("{} poffset=0x{:x}~0x{:x} dma_write ...",
            device_id_printer_t{device_id}, off, len);
      return device.dma_write(off, std::move(iov)
      ).handle_exception(
        [FNAME, device_id, off, len](auto e) -> write_ertr::future<size_t>
      {
        ERROR("{} poffset=0x{:x}~0x{:x} dma_write got error -- {}",
              device_id_printer_t{device_id}, off, len, e);
	return crimson::ct_error::input_output_error::make();
      }).then([FNAME, device_id, off, len](size_t written) -> write_ertr::future<> {
	if (written != len) {
          ERROR("{} poffset=0x{:x}~0x{:x} dma_write len=0x{:x} inconsistent",
                device_id_printer_t{device_id}, off, len, written);
	  return crimson::ct_error::input_output_error::make();
	}
        TRACE("{} poffset=0x{:x}~0x{:x} dma_write done",
              device_id_printer_t{device_id}, off, len);
	return write_ertr::now();
      });
    });
  });
}

static read_ertr::future<> do_read(
  device_id_t device_id,
  seastar::file &device,
  uint64_t offset,
  size_t len,
  bufferptr &bptr)
{
  LOG_PREFIX(block_io_driver_do_read);
  TRACE("{} poffset=0x{:x}~0x{:x} ...", device_id_printer_t{device_id}, offset, len);
  assert(len <= bptr.length());
  return device.dma_read(
    offset,
    bptr.c_str(),
    len
  ).handle_exception(
    //FIXME: this is a little bit tricky, since seastar::future<T>::handle_exception
    //	returns seastar::future<T>, to return an crimson::ct_error, we have to create
    //	a seastar::future<T> holding that crimson::ct_error. This is not necessary
    //	once seastar::future<T>::handle_exception() returns seastar::futurize_t<T>
    [FNAME, device_id, offset, len](auto e) -> read_ertr::future<size_t>
  {
    ERROR("{} poffset=0x{:x}~0x{:x} got error -- {}",
          device_id_printer_t{device_id}, offset, len, e);
    return crimson::ct_error::input_output_error::make();
  }).then([FNAME, device_id, offset, len](auto result) -> read_ertr::future<> {
    if (result != len) {
      ERROR("{} poffset=0x{:x}~0x{:x} read len=0x{:x} inconsistent",
            device_id_printer_t{device_id}, offset, len, result);
      return crimson::ct_error::input_output_error::make();
    }
    TRACE("{} poffset=0x{:x}~0x{:x} done", device_id_printer_t{device_id}, offset, len);
    return read_ertr::now();
  });
}

static read_ertr::future<> do_readv(
  device_id_t device_id,
  seastar::file &device,
  uint64_t offset,
  std::vector<bufferptr> ptrs)
{
  LOG_PREFIX(block_io_driver_do_readv);
  std::vector<iovec> iov;
  size_t len = 0;
  for (auto &ptr : ptrs) {
    iov.emplace_back(ptr.c_str(), ptr.length());
    len += ptr.length();
  }
  TRACE("{} poffset=0x{:x}~0x{:x} {} buffers",
    device_id_printer_t{device_id}, offset, len, ptrs.size());
  return device.dma_read(offset, std::move(iov)
  ).handle_exception(
    [FNAME, device_id, offset, len](auto e) -> read_ertr::future<size_t>
  {
    ERROR("{} poffset=0x{:x}~0x{:x} got error -- {}",
          device_id_printer_t{device_id}, offset, len, e);
    return crimson::ct_error::input_output_error::make();
  }).then([FNAME, device_id, offset, len](auto result) -> read_ertr::future<> {
    if (result != len) {
      ERROR("{} poffset=0x{:x}~0x{:x} read len=0x{:x} inconsistent",
            device_id_printer_t{device_id}, offset, len, result);
      return crimson::ct_error::input_output_error::make();
    }
    TRACE("{} poffset=0x{:x}~0x{:x} done", device_id_printer_t{device_id}, offset, len);
    return read_ertr::now();
  });
}

namespace {

/**
 * KernelBlockIODriver
 *
 * Default transport: byte-addressed DMA against a seastar::file, backed by
 * io_uring (or the configured Seastar reactor backend) and the kernel NVMe
 * driver.
 */
class KernelBlockIODriver final : public BlockIODriver {
  seastar::file device;
  // Which discard primitive applies: see discard() below.
  bool is_block_device = false;
  // Latched once the device has refused a discard, so we stop asking.
  bool discard_unsupported = false;

public:
  KernelBlockIODriver() = default;

  open_ertr::future<seastar::stat_data> open(
    const std::string &path,
    seastar::open_flags flags) final
  {
    LOG_PREFIX(KernelBlockIODriver::open);
    return seastar::file_stat(path, seastar::follow_symlink::yes
    ).then([this, path, flags, FNAME](auto stat) mutable {
      is_block_device =
        (stat.type == seastar::directory_entry_type::block_device);
      return seastar::open_file_dma(path, flags
      ).then([this, stat, path, FNAME](auto file) mutable {
        device = file;
        return device.size().then(
            [this, stat, path, FNAME](auto size) mutable {
          stat.size = size;
          // Use Seastar's DMA alignment for optimal I/O alignment; clamp to
          // laddr_t::UNIT_SIZE since SeaStore operates at 4 KiB granularity
          // and rejects smaller device-reported block sizes.
          stat.block_size = std::max<uint64_t>(device.disk_write_dma_alignment(),
                                               laddr_t::UNIT_SIZE);
          INFO("path={} successful, size=0x{:x}, block_size=0x{:x}",
               path, stat.size, stat.block_size);
          return stat;
        });
      });
    }).handle_exception([FNAME, path](auto e)
        -> open_ertr::future<seastar::stat_data> {
      ERROR("path={} got error -- {}", path, e);
      return crimson::ct_error::input_output_error::make();
    });
  }

  close_ertr::future<> close() final
  {
    return device.close().then([] {
      return close_ertr::now();
    });
  }

  write_ertr::future<> write(
    device_id_t device_id,
    uint64_t offset,
    bufferptr &bptr) final
  {
    return do_write(device_id, device, offset, bptr);
  }

  write_ertr::future<> writev(
    device_id_t device_id,
    uint64_t offset,
    bufferlist &&bl,
    size_t block_size) final
  {
    return do_writev(device_id, device, offset, std::move(bl), block_size);
  }

  read_ertr::future<> read(
    device_id_t device_id,
    uint64_t offset,
    size_t len,
    bufferptr &out) final
  {
    return do_read(device_id, device, offset, len, out);
  }

  read_ertr::future<> readv(
    device_id_t device_id,
    uint64_t offset,
    std::vector<bufferptr> ptrs) final
  {
    return do_readv(device_id, device, offset, std::move(ptrs));
  }

  bool is_discard_supported() const final {
    return !discard_unsupported;
  }

  /**
   * Two different primitives, because neither works for both backings.
   *
   * On a raw block device the right call is ioctl(BLKDISCARD). Seastar's
   * file::discard() is fallocate(PUNCH_HOLE|KEEP_SIZE), which the kernel maps
   * to write-zeroes-with-unmap for a block device and which many drives
   * reject outright; BLKDISCARD is also the primitive BlueStore has years of
   * field experience with.
   *
   * On a regular file (vstart, and the CI configuration) punch-hole is the
   * only thing that means anything, and it has the pleasant property that the
   * file's allocated size really does shrink -- which is what lets the fake
   * FCM plugin model reclaimed capacity honestly.
   *
   * Both go through Seastar's syscall thread pool, so neither blocks the
   * reactor; BLKDISCARD in particular is synchronous in the kernel and can
   * take a while on a large range.
   */
  discard_ertr::future<> discard(uint64_t offset, uint64_t length) final
  {
    LOG_PREFIX(KernelBlockIODriver::discard);
    if (discard_unsupported) {
      return crimson::ct_error::operation_not_supported::make();
    }
    if (length == 0) {
      return discard_ertr::now();
    }
    return raw_discard(device, is_block_device, offset, length
    ).then([this, FNAME, offset, length](int r) -> discard_ertr::future<> {
      if (r == 0) {
        return discard_ertr::now();
      }
      if (r == -EOPNOTSUPP) {
        // The device has told us it cannot do this. Latch off rather than
        // retry forever: SeaStore falls back to releasing space without
        // discarding it, and raises a health warning.
        ERROR("poffset=0x{:x}~0x{:x} discard unsupported, "
              "disabling discard for this device", offset, length);
        discard_unsupported = true;
        return crimson::ct_error::operation_not_supported::make();
      }
      ERROR("poffset=0x{:x}~0x{:x} discard failed -- {}", offset, length, r);
      return crimson::ct_error::input_output_error::make();
    });
  }
};

} // anonymous namespace

seastar::future<int> raw_discard(
  seastar::file &device,
  bool is_block_device,
  uint64_t offset,
  uint64_t length)
{
  LOG_PREFIX(raw_discard);
  if (length == 0) {
    co_return 0;
  }
  TRACE("poffset=0x{:x}~0x{:x} is_block_device={} ...",
        offset, length, is_block_device);
  try {
    if (is_block_device) {
      // BLKDISCARD takes a two-element array of {offset, length}.
      std::array<uint64_t, 2> range{offset, length};
      co_await device.ioctl(BLKDISCARD, range.data());
    } else {
      co_await device.discard(offset, length);
    }
  } catch (const std::system_error &se) {
    int err = se.code().value();
    // EINVAL from BLKDISCARD means the device has no discard support (or the
    // range is misaligned, which for us would be a bug); treat it the same
    // as an explicit refusal so the caller latches off instead of spinning.
    if (err == EOPNOTSUPP || err == ENOTSUP || err == EINVAL) {
      co_return -EOPNOTSUPP;
    }
    co_return -err;
  } catch (...) {
    co_return -EIO;
  }
  TRACE("poffset=0x{:x}~0x{:x} done", offset, length);
  co_return 0;
}

BlockIODriverRef make_block_io_driver(
  const std::string &path,
  device_type_t dtype)
{
  auto trid = crimson::common::local_conf().get_val<std::string>(
    "seastore_spdk_transport_id");
  if (trid.empty()) {
    return std::make_unique<KernelBlockIODriver>();
  }
  // SPDK requested (transport id set).
  if (dtype == device_type_t::ZBD) {
    // ZBD needs the ZNS command set, which BlockIODriver does not model — refuse
    // rather than silently fall back or corrupt a zoned namespace. ZBD never
    // routes through this factory in practice (see ZBDSegmentManager), but guard
    // here too for safety.
    throw std::invalid_argument(
      "seastore_spdk_transport_id is set but device type is ZBD; "
      "SPDK is not supported for zoned (ZNS) devices");
  }
#ifdef HAVE_CRIMSON_SPDK
  return std::make_unique<SPDKBlockIODriver>(trid);
#else
  throw std::invalid_argument(
    "seastore_spdk_transport_id is set but this build has WITH_CRIMSON_SPDK=OFF");
#endif
}

}
