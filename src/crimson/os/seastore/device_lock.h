// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <chrono>
#include <string>

#include <seastar/core/file.hh>
#include <seastar/core/future.hh>

namespace crimson::os::seastore {

/**
 * DeviceLock
 *
 * Exclusive ownership of a device, so that no two processes (two OSDs, or
 * an OSD and crimson-objectstore-tool) use the same store at the same time.
 *
 * Block devices are opened with O_EXCL. Locks taken with flock() or fcntl()
 * belong to an inode, and one device may have several device nodes (in
 * containers, for example), each of them an inode of its own. O_EXCL claims
 * the device itself, whichever node is used. See also KernelDevice::open().
 *
 * O_EXCL (without O_CREAT) has no effect on regular files. Those are
 * protected by an open file description (OFD) lock. That lock is also taken
 * on block devices, to have the owner listed in /proc/locks.
 *
 * The lock has a file descriptor of its own, not used for I/O. Both locks
 * conflict with a second attempt from the same process too, which is why
 * the descriptors that the reactors open for I/O take no lock.
 *
 * The kernel releases the lock when the process dies.
 */
class DeviceLock {
public:
  static constexpr std::chrono::milliseconds default_timeout{5000};

  /**
   * Lock an existing device, or an existing regular file.
   *
   * The previous user of the device may take a moment to go away: an OSD that
   * was just killed, for example. Thus, the attempt is repeated until the
   * timeout expires.
   *
   * Fails with a std::system_error. The code is EWOULDBLOCK if (and only if)
   * the device is locked by someone else.
   */
  static seastar::future<DeviceLock> acquire(
    std::string path,
    std::chrono::milliseconds timeout = default_timeout);

  DeviceLock(DeviceLock&&) = default;
  DeviceLock& operator=(DeviceLock&&) = default;
  DeviceLock(const DeviceLock&) = delete;
  DeviceLock& operator=(const DeviceLock&) = delete;

  seastar::future<> release();

private:
  explicit DeviceLock(seastar::file file) : file(std::move(file)) {}

  seastar::file file;
};

}
