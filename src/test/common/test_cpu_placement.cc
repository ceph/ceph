// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
//
// Copyright (C) 2026 Clyso Technologies Inc.
// SPDX-License-Identifier: LGPL-2.1-or-later

#include "common/cpu_placement.h"

#include <algorithm>
#include <filesystem>
#include <fstream>

#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "gtest/gtest.h"

namespace fs = std::filesystem;
using namespace ceph::cpu_placement;

namespace {

void write(const fs::path& p, const std::string& s)
{
  fs::create_directories(p.parent_path());
  std::ofstream(p) << s << "\n";
}

// 2 L3 domains of 4 cores, SMT2: cpu n and n+8 are siblings,
// cores 0-3 share L3 "0", cores 4-7 share L3 "4"; one NUMA node
struct FakeSysfs {
  fs::path root;
  FakeSysfs() {
    root = fs::temp_directory_path() /
      ("cpu_placement_" + std::to_string(::getpid()) + "_" +
       ::testing::UnitTest::GetInstance()->current_test_info()->name());
    fs::remove_all(root);
    for (int cpu = 0; cpu < 16; ++cpu) {
      const int core = cpu % 8;
      const fs::path d = root / "cpu" / ("cpu" + std::to_string(cpu));
      write(d / "topology" / "thread_siblings_list",
            std::to_string(core) + "," + std::to_string(core + 8));
      write(d / "cache" / "index0" / "level", "1");
      write(d / "cache" / "index0" / "shared_cpu_list",
            std::to_string(core) + "," + std::to_string(core + 8));
      write(d / "cache" / "index1" / "level", "3");
      write(d / "cache" / "index1" / "shared_cpu_list",
            core < 4 ? "0-3,8-11" : "4-7,12-15");
      fs::create_directories(d / "node0");
    }
    fs::create_directories(root / "locks");
  }
  ~FakeSysfs() { fs::remove_all(root); }
  std::string cpu_dir() const { return (root / "cpu").string(); }
  std::string lock_dir() const { return (root / "locks").string(); }
};

std::set<int> range(int from, int to)
{
  std::set<int> s;
  for (int i = from; i < to; ++i) {
    s.insert(i);
  }
  return s;
}

std::vector<Domain> domains_of(const FakeSysfs& f, const std::set<int>& allowed)
{
  std::vector<Cpu> cpus;
  EXPECT_EQ(0, load_topology(f.cpu_dir(), allowed, &cpus));
  return group_domains(cpus, -1);
}

} // anonymous namespace

TEST(CpuPlacement, Topology)
{
  FakeSysfs f;
  auto domains = domains_of(f, range(0, 16));
  ASSERT_EQ(2u, domains.size());
  EXPECT_EQ((std::vector<int>{0, 1, 2, 3}), domains[0].primaries);
  EXPECT_EQ((std::vector<int>{8, 9, 10, 11}), domains[0].siblings);
  EXPECT_EQ((std::vector<int>{4, 5, 6, 7}), domains[1].primaries);
}

TEST(CpuPlacement, PackDomainBeforeTheNext)
{
  FakeSysfs f;
  auto domains = domains_of(f, range(0, 16));
  EXPECT_EQ((std::vector<int>{0, 1, 2}), choose(domains, 3));
  // a fifth cpu takes a sibling in the same domain
  EXPECT_EQ((std::vector<int>{0, 1, 2, 3, 8}), choose(domains, 5));
  EXPECT_EQ((std::vector<int>{0, 1, 2, 3, 4, 8, 9, 10, 11}), choose(domains, 9));
}

TEST(CpuPlacement, WholeCoresBeforeSiblings)
{
  FakeSysfs f;
  auto domains = domains_of(f, range(0, 16));
  const auto whole = Fill::whole_cores;
  EXPECT_EQ((std::vector<int>{0, 1, 2}), choose(domains, 3, whole));
  // a fifth cpu takes a core of the next domain, not an SMT sibling
  EXPECT_EQ((std::vector<int>{0, 1, 2, 3, 4}), choose(domains, 5, whole));
  // siblings only once every core is used
  EXPECT_EQ((std::vector<int>{0, 1, 2, 3, 4, 5, 6, 7, 8}),
            choose(domains, 9, whole));
}

TEST(CpuPlacement, AllowedMaskIsRespected)
{
  FakeSysfs f;
  // only the second thread of cores 0-3 is allowed
  auto domains = domains_of(f, range(8, 12));
  ASSERT_EQ(1u, domains.size());
  EXPECT_EQ((std::vector<int>{8, 9, 10, 11}), choose(domains, 4));
}

TEST(CpuPlacement, DaemonsClaimSeparateDomains)
{
  FakeSysfs f;
  auto domains = domains_of(f, range(0, 16));
  std::vector<int> a, b, fds_a, fds_b;
  ASSERT_EQ(0, claim(domains, 4, f.lock_dir(), &a, &fds_a));
  ASSERT_EQ(0, claim(domains, 4, f.lock_dir(), &b, &fds_b));
  EXPECT_EQ((std::vector<int>{0, 1, 2, 3}), a);
  EXPECT_EQ((std::vector<int>{4, 5, 6, 7}), b);
  // a third daemon finds every core taken and shares the first domain,
  // on the idle siblings of a's cores
  std::vector<int> c, fds_c;
  ASSERT_EQ(0, claim(domains, 2, f.lock_dir(), &c, &fds_c));
  EXPECT_TRUE(fds_c.empty());
  EXPECT_EQ((std::vector<int>{8, 9}), c);
  // a released domain is claimed again
  for (int fd : fds_a) {
    ::close(fd);
  }
  std::vector<int> d, fds_d;
  ASSERT_EQ(0, claim(domains, 4, f.lock_dir(), &d, &fds_d));
  EXPECT_EQ(a, d);
  for (int fd : fds_b) ::close(fd);
  for (int fd : fds_d) ::close(fd);
}

TEST(CpuPlacement, ReadOnlyLockFilesStillLock)
{
  // lock files left by a daemon of another user
  FakeSysfs f;
  auto domains = domains_of(f, range(0, 16));
  for (int core = 0; core < 8; ++core) {
    const auto p = f.lock_dir() + "/cpu-core-" + std::to_string(core) + ".lock";
    write(p, "");
    ::chmod(p.c_str(), 0444);
  }
  std::vector<int> a, b, fds_a, fds_b;
  ASSERT_EQ(0, claim(domains, 4, f.lock_dir(), &a, &fds_a));
  ASSERT_EQ(0, claim(domains, 4, f.lock_dir(), &b, &fds_b));
  EXPECT_EQ(4u, fds_a.size());
  EXPECT_EQ((std::vector<int>{4, 5, 6, 7}), b);
  for (int fd : fds_a) ::close(fd);
  for (int fd : fds_b) ::close(fd);
}

TEST(CpuPlacement, DaemonsStartingTogetherClaimSeparateCores)
{
  // 4 daemons of 2 cpus fit in the 8 cores: none may share a core, even
  // when they all claim at the same moment, as at host boot
  FakeSysfs f;
  auto domains = domains_of(f, range(0, 16));
  for (int round = 0; round < 50; ++round) {
    int go[2], hold[2], res[2];
    ASSERT_EQ(0, ::pipe(go));
    ASSERT_EQ(0, ::pipe(hold));
    ASSERT_EQ(0, ::pipe(res));
    std::vector<pid_t> kids;
    for (int i = 0; i < 4; ++i) {
      pid_t p = ::fork();
      ASSERT_GE(p, 0);
      if (p == 0) {
        ::close(go[1]);
        ::close(hold[1]);
        char b;
        (void)!::read(go[0], &b, 1);  // returns when go is closed
        std::vector<int> cpus, fds;
        claim(domains, 2, f.lock_dir(), &cpus, &fds);
        (void)!::write(res[1], cpus.data(), cpus.size() * sizeof(int));
        (void)!::read(hold[0], &b, 1);  // hold the locks until all are done
        ::_exit(0);
      }
      kids.push_back(p);
    }
    ::close(go[0]);
    ::close(hold[0]);
    ::close(res[1]);
    ::usleep(10000);
    ::close(go[1]);  // start them all
    std::vector<int> all(8);
    size_t got = 0;
    while (got < all.size() * sizeof(int)) {
      ssize_t r = ::read(res[0], (char*)all.data() + got,
                         all.size() * sizeof(int) - got);
      ASSERT_GT(r, 0);
      got += r;
    }
    ::close(hold[1]);
    ::close(res[0]);
    for (pid_t p : kids) {
      ::waitpid(p, nullptr, 0);
    }
    std::set<int> cores;
    for (int cpu : all) {
      cores.insert(cpu % 8);
    }
    ASSERT_EQ(8u, cores.size()) << "round " << round;
  }
}

TEST(CpuPlacement, NotEnoughCpus)
{
  FakeSysfs f;
  auto domains = domains_of(f, range(0, 4));
  std::vector<int> cpus, fds;
  EXPECT_EQ(-ERANGE, claim(domains, 8, f.lock_dir(), &cpus, &fds));
  for (int fd : fds) ::close(fd);
}

TEST(CpuPlacement, SingleDomainIsSplitByCore)
{
  FakeSysfs f;
  // one L3 domain: cores 0-3 and their siblings 8-11
  std::set<int> allowed = range(0, 4);
  allowed.merge(range(8, 12));
  auto domains = domains_of(f, allowed);
  ASSERT_EQ(1u, domains.size());
  std::vector<int> a, b, c, fds_a, fds_b, fds_c;
  ASSERT_EQ(0, claim(domains, 2, f.lock_dir(), &a, &fds_a));
  ASSERT_EQ(0, claim(domains, 4, f.lock_dir(), &b, &fds_b));
  EXPECT_EQ((std::vector<int>{0, 1}), a);
  // own siblings before the cores of another daemon
  EXPECT_EQ((std::vector<int>{2, 3, 10, 11}), b);
  // nothing free: share another daemon's core rather than fail, on its
  // idle sibling
  ASSERT_EQ(0, claim(domains, 1, f.lock_dir(), &c, &fds_c));
  EXPECT_TRUE(fds_c.empty());
  EXPECT_EQ((std::vector<int>{8}), c);
  for (int fd : fds_a) ::close(fd);
  for (int fd : fds_b) ::close(fd);
}

TEST(CpuPlacement, DifferentMasksStillSeeEachOthersCores)
{
  // a may run on every thread, b only on the second thread of each core
  // (cpus 8-15): both must lock by physical core
  FakeSysfs f;
  std::vector<int> a, b, fds_a, fds_b;
  ASSERT_EQ(0, claim(domains_of(f, range(0, 16)), 4, f.lock_dir(), &a, &fds_a));
  ASSERT_EQ(0, claim(domains_of(f, range(8, 16)), 4, f.lock_dir(), &b, &fds_b));
  std::set<int> cores;
  for (int cpu : a) cores.insert(cpu % 8);
  for (int cpu : b) cores.insert(cpu % 8);
  EXPECT_EQ(8u, cores.size()) << "a and b share a physical core";
  for (int fd : fds_a) ::close(fd);
  for (int fd : fds_b) ::close(fd);
}

TEST(CpuPlacement, UnusableLockDirIsAnError)
{
  // without lock files no other daemon would see the claim
  FakeSysfs f;
  std::vector<int> a, fds_a;
  EXPECT_GT(0, claim(domains_of(f, range(0, 16)), 4,
                     f.lock_dir() + "/missing", &a, &fds_a));
  EXPECT_TRUE(fds_a.empty());
}

TEST(CpuPlacement, SharingPrefersIdleSiblings)
{
  // a and b take all 8 cores, one thread each; c must share, and gets the
  // idle second threads, not the threads a and b run on
  FakeSysfs f;
  auto domains = domains_of(f, range(0, 16));
  std::vector<int> a, b, c, fds_a, fds_b, fds_c;
  ASSERT_EQ(0, claim(domains, 4, f.lock_dir(), &a, &fds_a));
  ASSERT_EQ(0, claim(domains, 4, f.lock_dir(), &b, &fds_b));
  ASSERT_EQ(0, claim(domains, 4, f.lock_dir(), &c, &fds_c));
  EXPECT_TRUE(fds_c.empty());
  for (int cpu : c) {
    EXPECT_EQ(a.end(), std::find(a.begin(), a.end(), cpu)) << "cpu " << cpu;
    EXPECT_EQ(b.end(), std::find(b.begin(), b.end(), cpu)) << "cpu " << cpu;
  }
  for (int fd : fds_a) ::close(fd);
  for (int fd : fds_b) ::close(fd);
}
