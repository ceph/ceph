// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <pthread.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif

#include <string>
#include <thread>

#include "include/compat.h"

#include "gtest/gtest.h"

// Set name on a new thread. Return the result of ceph_pthread_setname(),
// the name of ceph_pthread_getname(), and the name that the kernel keeps.
struct thread_names {
  int set_result = -1;
  std::string cached;
  std::string kernel;
};

static thread_names set_name_on_new_thread(const std::string& name)
{
  thread_names names;
  std::thread t([&names, &name] {
    names.set_result = ceph_pthread_setname(name.c_str());
    char buf[256] = {};
    if (ceph_pthread_getname(buf, sizeof(buf)) == 0) {
      names.cached = buf;
    }
#ifdef __linux__
    char comm[16] = {};
    if (prctl(PR_GET_NAME, comm) == 0) {
      names.kernel = comm;
    }
#endif
  });
  t.join();
  return names;
}

TEST(ThreadName, ShortName)
{
  const std::string name = "short_name";
  auto names = set_name_on_new_thread(name);
  EXPECT_EQ(0, names.set_result);
  EXPECT_EQ(name, names.cached);
#ifdef __linux__
  EXPECT_EQ(name, names.kernel);
#endif
}

TEST(ThreadName, FifteenCharacters)
{
  const std::string name = "fifteen_chars__";
  ASSERT_EQ(15u, name.size());
  auto names = set_name_on_new_thread(name);
  EXPECT_EQ(0, names.set_result);
  EXPECT_EQ(name, names.cached);
#ifdef __linux__
  EXPECT_EQ(name, names.kernel);
#endif
}

// The kernel keeps the first 15 characters of a longer name. The cache keeps
// the full name.
TEST(ThreadName, LongName)
{
  const std::string name = "bucket-logging-worker";
  auto names = set_name_on_new_thread(name);
  EXPECT_EQ(0, names.set_result);
  EXPECT_EQ(name, names.cached);
#ifdef __linux__
  EXPECT_EQ(name.substr(0, 15), names.kernel);
#endif
}
