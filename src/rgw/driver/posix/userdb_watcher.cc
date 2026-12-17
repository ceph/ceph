// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "userdb_watcher.h"

#ifdef __linux__

#include <sys/inotify.h>
#include <sys/eventfd.h>
#include <poll.h>
#include <unistd.h>
#include <algorithm>
#include <chrono>
#include <filesystem>
#include "common/errno.h"

#define dout_subsys ceph_subsys_rgw
#define dout_context g_ceph_context

namespace rgw::sal {

void UserDBWatcher::watch_loop()
{
  constexpr size_t buf_size = 4096;
  char buf[buf_size]
    __attribute__((aligned(__alignof__(struct inotify_event))));

  struct pollfd fds[2] = {{inotify_fd, POLLIN, 0}, {event_fd, POLLIN, 0}};

  /* WAL publishes its commit through the mmap'ed -shm index after the
   * last -wal write event. Poll data_version even if writes stop, or if
   * unrelated directory events continuously wake poll(). */
  using clock = std::chrono::steady_clock;
  constexpr auto interval = std::chrono::seconds(1);
  auto next_check = clock::now() + interval;

  while (!shutdown.load(std::memory_order_acquire)) {
    int timeout = -1;
    if (changed_elsewhere) {
      const auto now = clock::now();
      if (now >= next_check) {
        if (changed_elsewhere(&dp)) {
          user_cache.invalidate_all(&dp);
        }
        next_check = clock::now() + interval;
      }
      timeout = std::max<int64_t>(0, std::chrono::ceil<std::chrono::milliseconds>(
          next_check - clock::now()).count());
    }

    int ret = poll(fds, 2, timeout);
    if (shutdown.load(std::memory_order_acquire)) {
      return;
    }
    if (ret < 0) {
      if (errno == EINTR) {
        continue;
      }
      ldpp_dout(&dp, 0) << "poll failed: " << cpp_strerror(errno) << dendl;
      user_cache.set_max_size(&dp, 0);
      return;
    }
    if (!(fds[0].revents & POLLIN)) {
      continue;
    }
    ssize_t len = read(inotify_fd, buf, buf_size);
    if (len <= 0) {
      continue;
    }
    bool modified = false;
    bool invalidate = false;
    for (char* ptr = buf; ptr < buf + len; ) {
      auto* event = reinterpret_cast<struct inotify_event*>(ptr);
      if (event->mask & IN_Q_OVERFLOW) {
        invalidate = true;
      } else if (event->wd == dir_watch_fd) {
        modified |= event->len && wal_name == event->name;
      } else if (event->mask & (IN_DELETE_SELF | IN_MOVE_SELF)) {
        invalidate = true;
        watch_fd = inotify_add_watch(
            inotify_fd, db_path.c_str(), IN_MODIFY | IN_DELETE_SELF | IN_MOVE_SELF);
      } else if (event->mask & IN_MODIFY) {
        modified = true;
      }
      ptr += sizeof(struct inotify_event) + event->len;
    }
    if (invalidate || (modified && (!changed_elsewhere || changed_elsewhere(&dp)))) {
      user_cache.invalidate_all(&dp);
    }
  }
}

int UserDBWatcher::start(const DoutPrefixProvider* dpp)
{
  inotify_fd = inotify_init1(IN_NONBLOCK);
  if (inotify_fd == -1) {
    ldpp_dout(dpp, 0) << "UserDBWatcher: inotify_init1 failed: "
      << cpp_strerror(errno) << dendl;
    return -errno;
  }

  event_fd = eventfd(0, EFD_NONBLOCK);
  if (event_fd == -1) {
    ldpp_dout(dpp, 0) << "UserDBWatcher: eventfd failed: "
      << cpp_strerror(errno) << dendl;
    ::close(inotify_fd);
    inotify_fd = -1;
    return -errno;
  }

  watch_fd = inotify_add_watch(
    inotify_fd, db_path.c_str(),
    IN_MODIFY | IN_DELETE_SELF | IN_MOVE_SELF);
  if (watch_fd == -1) {
    ldpp_dout(dpp, 0) << "UserDBWatcher: inotify_add_watch failed for "
      << db_path << ": " << cpp_strerror(errno) << dendl;
    ::close(event_fd);
    ::close(inotify_fd);
    event_fd = -1;
    inotify_fd = -1;
    return -errno;
  }

  /* Watch the directory so a newly created WAL is observed immediately. */
  {
    const std::filesystem::path p(db_path);
    wal_name = p.filename().string() + "-wal";
    const std::string dir =
      p.has_parent_path() ? p.parent_path().string() : std::string(".");
    dir_watch_fd = inotify_add_watch(
      inotify_fd, dir.c_str(),
      IN_MODIFY | IN_CREATE | IN_DELETE | IN_MOVED_FROM | IN_MOVED_TO |
      IN_ONLYDIR);
    if (dir_watch_fd == -1) {
      ldpp_dout(dpp, 0) << "UserDBWatcher: WARNING: inotify_add_watch failed "
        "for " << dir << ": " << cpp_strerror(errno) << ";  changes in "
        << wal_name << " will not generate notifications" << dendl;
    }
  }

  ldpp_dout(dpp, 1) << "UserDBWatcher: watching " << db_path << dendl;
  thrd = std::thread(&UserDBWatcher::watch_loop, this);
  return 0;
}

void UserDBWatcher::stop()
{
  if (!shutdown.exchange(true, std::memory_order_release)) {
    if (event_fd >= 0) {
      uint64_t val = 1;
      std::ignore = write(event_fd, &val, sizeof(val));
    }
    if (thrd.joinable()) {
      thrd.join();
    }
    if (watch_fd >= 0) {
      inotify_rm_watch(inotify_fd, watch_fd);
    }
    if (dir_watch_fd >= 0) {
      inotify_rm_watch(inotify_fd, dir_watch_fd);
    }
    if (inotify_fd >= 0) {
      ::close(inotify_fd);
    }
    if (event_fd >= 0) {
      ::close(event_fd);
    }
  }
}

} // namespace rgw::sal

#endif // __linux__
