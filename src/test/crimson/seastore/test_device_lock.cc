// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// Regular files only: locking a block device requires one, and privileges.
// See qa/standalone/crimson/seastore-lock.sh for the latter.

#include <fcntl.h>
#include <unistd.h>

#include <chrono>
#include <optional>
#include <system_error>

#include <fmt/format.h>

#include <seastar/core/seastar.hh>
#include <seastar/core/sleep.hh>
#include <seastar/util/defer.hh>
#include <seastar/util/tmp_file.hh>

#include "test/crimson/gtest_seastar.h"
#include "crimson/os/seastore/device_lock.h"

using namespace std::chrono_literals;
using crimson::os::seastore::DeviceLock;

struct device_lock_test_t : public seastar_test_suite_t {
  std::optional<seastar::tmp_dir> dir;
  std::string path;

  seastar::future<> set_up_fut() final {
    dir.emplace();
    co_await dir->create();
    path = (dir->get_path() / "block").native();
    auto f = co_await seastar::open_file_dma(
      path, seastar::open_flags::rw | seastar::open_flags::create);
    co_await f.truncate(1 << 20);
    co_await f.close();
  }

  seastar::future<> tear_down_fut() final {
    co_await dir->remove();
    dir.reset();
  }

  // the errno of a failed attempt to lock, 0 if it succeeded.
  // Must run in a seastar thread.
  int try_lock(const std::string &p, std::chrono::milliseconds timeout = 0ms) {
    try {
      auto lock = DeviceLock::acquire(p, timeout).get();
      lock.release().get();
      return 0;
    } catch (const std::system_error &e) {
      return e.code().value();
    }
  }

  // The lock as another process would see it. No need for one: F_OFD_GETLK
  // reports the locks held via any other descriptor, also in this process.
  bool locked_for_others() {
    int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
    EXPECT_GE(fd, 0);
    auto close_fd = seastar::defer([fd]() noexcept { ::close(fd); });
    struct ::flock fl = {};
    fl.l_type = F_WRLCK;
    fl.l_whence = SEEK_SET;
    EXPECT_EQ(0, ::fcntl(fd, F_OFD_GETLK, &fl));
    return fl.l_type != F_UNLCK;
  }
};

TEST_F(device_lock_test_t, exclusive)
{
  run_async([this] {
    ASSERT_FALSE(locked_for_others());
    auto lock = DeviceLock::acquire(path).get();
    EXPECT_TRUE(locked_for_others());
    EXPECT_EQ(EWOULDBLOCK, try_lock(path));
    lock.release().get();
    EXPECT_FALSE(locked_for_others());
    EXPECT_EQ(0, try_lock(path));
  });
}

// a lock belongs to the file, not to the name that was used
TEST_F(device_lock_test_t, other_names)
{
  run_async([this] {
    const auto symlink = path + ".symlink";
    const auto hardlink = path + ".hardlink";
    ASSERT_EQ(0, ::symlink(path.c_str(), symlink.c_str()));
    ASSERT_EQ(0, ::link(path.c_str(), hardlink.c_str()));
    auto lock = DeviceLock::acquire(symlink).get();
    EXPECT_EQ(EWOULDBLOCK, try_lock(path));
    EXPECT_EQ(EWOULDBLOCK, try_lock(hardlink));
    lock.release().get();
    EXPECT_EQ(0, try_lock(hardlink));
  });
}

// The OSD opens and closes the device many times while it holds the lock.
// A POSIX (F_SETLK) lock would have been lost here.
TEST_F(device_lock_test_t, survives_close_of_other_descriptors)
{
  run_async([this] {
    auto lock = DeviceLock::acquire(path).get();
    auto f = seastar::open_file_dma(path, seastar::open_flags::rw).get();
    f.close().get();
    EXPECT_TRUE(locked_for_others());
    EXPECT_EQ(EWOULDBLOCK, try_lock(path));
    lock.release().get();
  });
}

// the holder goes away while we are waiting
TEST_F(device_lock_test_t, retries)
{
  run_async([this] {
    auto lock = DeviceLock::acquire(path).get();
    auto released = seastar::sleep(300ms).then([&lock] {
      return lock.release();
    });
    EXPECT_EQ(0, try_lock(path, 30s));
    released.get();
  });
}

// only a locked device is reported as such
TEST_F(device_lock_test_t, other_errors)
{
  run_async([this] {
    EXPECT_EQ(ENOENT, try_lock(path + ".missing"));
  });
}
