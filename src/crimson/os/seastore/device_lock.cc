// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "device_lock.h"

#include <fcntl.h>

#include <cerrno>
#include <system_error>

#include <fmt/format.h>

#include <seastar/core/coroutine.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>

#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

seastar::future<DeviceLock> DeviceLock::acquire(
  std::string path,
  std::chrono::milliseconds timeout)
{
  LOG_PREFIX(DeviceLock::acquire);
  constexpr std::chrono::milliseconds retry_interval{100};
  const auto deadline = seastar::lowres_clock::now() + timeout;

  const auto st = co_await seastar::file_stat(path);
  const bool is_block = st.type == seastar::directory_entry_type::block_device;
  // a write lock requires a descriptor that is open for writing
  auto flags = seastar::open_flags::rw;
  if (is_block) {
    flags |= seastar::open_flags::exclusive;
  }
  // never written to: leave the attributes of the file as they are
  seastar::file_open_options options;
  options.extent_allocation_size_hint = 0;
  options.append_is_unlikely = true;

  for (bool first_attempt = true; ; first_attempt = false) {
    std::error_code busy;
    seastar::file file;
    try {
      file = co_await seastar::open_file_dma(path, flags, options);
    } catch (const std::system_error &e) {
      if (e.code().value() != EBUSY) {
        throw;
      }
      busy = e.code();
    }

    if (file) {
      struct ::flock fl = {};
      fl.l_type = F_WRLCK;
      fl.l_whence = SEEK_SET;
      std::exception_ptr failure;
      try {
        co_await file.fcntl(F_OFD_SETLK, reinterpret_cast<uintptr_t>(&fl));
      } catch (const std::system_error &e) {
        busy = e.code();
        failure = std::current_exception();
      }
      if (!failure) {
        INFO("path={} locked{}", path, is_block ? " (block device)" : "");
        co_return DeviceLock(std::move(file));
      }
      co_await file.close();
      if (busy.value() != EAGAIN && busy.value() != EACCES) {
        ERROR("path={} cannot be locked: {}", path, busy.message());
        std::rethrow_exception(failure);
      }
    }

    if (seastar::lowres_clock::now() >= deadline) {
      ERROR("path={} is locked by another process", path);
      throw std::system_error(
        EWOULDBLOCK, std::generic_category(),
        fmt::format("{} is locked by another process", path));
    }
    if (first_attempt) {
      WARN("path={} is busy ({}), retrying for {}ms",
           path, busy.message(), timeout.count());
    }
    co_await seastar::sleep(retry_interval);
  }
}

seastar::future<> DeviceLock::release()
{
  // closing the descriptor releases both locks
  return file.close();
}

}
