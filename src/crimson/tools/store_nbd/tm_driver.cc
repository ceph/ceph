// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tm_driver.h"

using namespace crimson;
using namespace crimson::os;
using namespace crimson::os::seastore;

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_test);
  }

  constexpr std::size_t ESTIMATED_METADATA = 16 << 10;
}

seastar::future<> TMDriver::write(
  off_t offset,
  bufferptr ptr)
{
  logger().debug("Writing offset {}", offset);
  assert(offset % device->get_block_size() == 0);
  assert((ptr.length() % device->get_block_size()) == 0);
  // Reserve before the transaction takes the gate, see writer_gate_t.
  io_usage_t usage;
  usage.inline_usage = ptr.length() + ESTIMATED_METADATA;
  usage.cleaner_usage.main_usage = usage.inline_usage;
  return seastar::do_with(ptr, usage, [this, offset](auto& ptr, auto& usage) {
    return tm->reserve_writer_usage(usage
    ).then([this, offset, &ptr, &usage] {
    return repeat_eagain([this, offset, &ptr, &usage] {
      return tm->with_transaction_intr(
        Transaction::src_t::MUTATE,
        "write",
	CACHE_HINT_TOUCH,
        [this, offset, &ptr, &usage](auto& t)
      {
        return tm->remove(t, laddr_t::from_byte_offset(offset)
        ).discard_result().handle_error_interruptible(
          crimson::ct_error::enoent::handle([](auto) { return seastar::now(); }),
          crimson::ct_error::pass_further_all{}
        ).si_then([this, offset, &t, &ptr] {
          logger().debug("dec_ref complete");
          return tm->alloc_data_extents<TestBlock>(
	    t,
	    laddr_hint_t::create_as_fixed(laddr_t::from_byte_offset(offset)),
	    ptr.length());
        }).si_then([this, offset, &t, &ptr, &usage](auto extents) mutable {
	  boost::ignore_unused(offset);  // avoid clang warning;
	  auto off = offset;
	  auto left = ptr.length();
	  size_t written = 0;
	  for (auto &ext : extents) {
	    assert(ext->get_laddr() == laddr_t::from_byte_offset(off));
	    assert(ext->get_bptr().length() <= left);
	    ptr.copy_out(written, ext->get_length(), ext->get_bptr().c_str());
	    off += ext->get_length();
	    left -= ext->get_length();
	  }
	  assert(!left);
          logger().debug("submitting transaction");
          return tm->submit_transaction(t, &usage);
        });
      });
    }).finally([this, &usage] {
      tm->release_writer_usage(usage);
    });
    });
  }).handle_error(
    crimson::ct_error::assert_all("store-nbd write")
  );
}

TMDriver::read_extents_ret TMDriver::read_extents(
  Transaction &t,
  laddr_t offset,
  extent_len_t length)
{
  return seastar::do_with(
    lba_mapping_list_t(),
    lextent_list_t<TestBlock>(),
    [this, &t, offset, length](auto &pins, auto &ret) {
      return tm->get_pins(
	t, offset, length
      ).si_then([this, &t, &pins, &ret](auto _pins) {
	_pins.swap(pins);
	logger().debug("read_extents: mappings {}", pins);
	return trans_intr::do_for_each(
	  pins.begin(),
	  pins.end(),
	  [this, &t, &ret](auto &&pin) {
	    logger().debug("read_extents: get_extent {}", pin);
	    return tm->read_pin<TestBlock>(
	      t,
	      std::move(pin)
	    ).si_then([&ret](auto maybe_indirect_extent) mutable {
	      assert(!maybe_indirect_extent.is_indirect());
	      assert(!maybe_indirect_extent.is_clone);
	      auto& e = maybe_indirect_extent.extent;
	      ret.push_back(std::make_pair(e->get_laddr(), e));
	      logger().debug(
		"read_extents: got extent {}",
		*e);
	      return seastar::now();
	    });
	  }).si_then([&ret] {
	    return std::move(ret);
	  });
      });
    });
}

seastar::future<bufferlist> TMDriver::read(
  off_t offset,
  size_t size)
{
  logger().debug("Reading offset {}", offset);
  assert(offset % device->get_block_size() == 0);
  assert(size % device->get_block_size() == 0);
  auto blptrret = std::make_unique<bufferlist>();
  auto &blret = *blptrret;
  return repeat_eagain([=, &blret, this] {
    return tm->with_transaction_intr(
      Transaction::src_t::READ,
      "read",
      CACHE_HINT_TOUCH,
      [=, &blret, this](auto& t)
    {
      return read_extents(t, laddr_t::from_byte_offset(offset), size
      ).si_then([=, &blret](auto ext_list) {
        auto cur = laddr_t::from_byte_offset(offset);
        for (auto &i: ext_list) {
          if (cur != i.first) {
            assert(cur < i.first);
            blret.append_zero(i.first.template get_byte_distance<size_t>(cur));
            cur = i.first;
          }
          blret.append(i.second->get_bptr());
	  cur = (cur + i.second->get_bptr().length()).checked_to_laddr();
        }
        if (blret.length() != size) {
          assert(blret.length() < size);
          blret.append_zero(size - blret.length());
        }
      });
    });
  }).handle_error(
    crimson::ct_error::assert_all("store-nbd read")
  ).then([blptrret=std::move(blptrret)]() mutable {
    logger().debug("read complete");
    return std::move(*blptrret);
  });
}

void TMDriver::init()
{
  shard_stats = {};

  std::vector<Device*> cache_devices;
  std::vector<Device*> data_devices;
  data_devices.emplace_back(device.get());
#ifndef NDEBUG
  tm = make_transaction_manager(
    device.get(), cache_devices, data_devices, shard_stats, 0, true);
#else
  tm = make_transaction_manager(
    device.get(), cache_devices, data_devices, shard_stats, 0, false);
#endif
}

void TMDriver::clear()
{
  tm.reset();
}

size_t TMDriver::get_size() const
{
  return device->get_available_size() * .5;
}

seastar::future<> TMDriver::mkfs()
{
  assert(config.path);
  logger().debug("mkfs");
  return Device::make_device(
    *config.path,
    device_type_t::SSD,
    backend_type_t::SEGMENTED,
    0
  ).then([this](DeviceRef dev) {
    device = std::move(dev);
    seastore_meta_t meta;
    meta.seastore_id.generate_random();
    return device->mkfs(
      device_config_t{
        true,
        device_spec_t{
	  (magic_t)std::rand(),
	  device_type_t::SSD,
	  backend_type_t::SEGMENTED,
	  0
	},
        meta,
        device_set_t()});
  }).safe_then([this] {
    logger().debug("device mkfs done");
    return device->mount();
  }).safe_then([this] {
    init();
    logger().debug("tm mkfs");
    return tm->mkfs();
  }).safe_then([this] {
    logger().debug("tm close");
    return tm->close();
  }).safe_then([this] {
    logger().debug("sm close");
    return device->close();
  }).safe_then([this] {
    clear();
    device.reset();
    logger().debug("mkfs complete");
    return TransactionManager::mkfs_ertr::now();
  }).handle_error(
    crimson::ct_error::assert_all(
      "Invalid errror during TMDriver::mkfs"
    )
  );
}

seastar::future<> TMDriver::mount()
{
  return (config.mkfs ? mkfs() : seastar::now()
  ).then([this] {
    return Device::make_device(
      *config.path,
      device_type_t::SSD,
      backend_type_t::SEGMENTED,
      0);
  }).then([this](DeviceRef dev) {
    device = std::move(dev);
    return device->mount();
  }).safe_then([this] {
    init();
    return tm->mount();
  }).handle_error(
    crimson::ct_error::assert_all(
      "Invalid errror during TMDriver::mount"
    )
  );
};

seastar::future<> TMDriver::close()
{
  return tm->close().safe_then([this] {
    clear();
    return device->close();
  }).handle_error(
    crimson::ct_error::assert_all(
      "Invalid errror during TMDriver::close"
    )
  );
}
