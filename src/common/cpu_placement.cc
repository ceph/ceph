// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
//
// Copyright (C) 2026 Clyso Technologies Inc.
// SPDX-License-Identifier: LGPL-2.1-or-later

#include "common/cpu_placement.h"

#include <algorithm>
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <map>
#include <tuple>

#include <fcntl.h>
#ifdef __linux__
#include <sched.h>
#endif
#ifndef _WIN32
#include <sys/file.h>
#include <unistd.h>
#endif

namespace fs = std::filesystem;

namespace ceph::cpu_placement {

namespace {

bool read_line(const fs::path& p, std::string* out)
{
  std::ifstream f(p);
  return static_cast<bool>(std::getline(f, *out));
}

// lowest cpu of a cpulist such as "0-3,64-67"
int first_of_list(const std::string& s)
{
  try {
    return std::stoi(s);
  } catch (const std::exception&) {
    return -1;
  }
}

} // anonymous namespace

int load_topology(const std::string& sysfs_cpu_dir,
                  const std::set<int>& allowed,
                  std::vector<Cpu>* out)
{
  out->clear();
  for (int id : allowed) {
    const fs::path dir = fs::path(sysfs_cpu_dir) / ("cpu" + std::to_string(id));
    std::error_code ec;
    if (!fs::is_directory(dir, ec)) {
      continue;
    }
    Cpu c{id, id, -1, 0};
    if (std::string s; read_line(dir / "topology" / "thread_siblings_list", &s)) {
      if (int first = first_of_list(s); first >= 0) {
        c.core = first;
      }
    }
    for (const auto& e : fs::directory_iterator(dir / "cache", ec)) {
      const fs::path idx = e.path();
      if (idx.filename().string().rfind("index", 0) != 0) {
        continue;
      }
      if (std::string level; read_line(idx / "level", &level) && level == "3") {
        if (std::string s; read_line(idx / "shared_cpu_list", &s)) {
          c.l3 = first_of_list(s);
        }
        break;
      }
    }
    for (const auto& e : fs::directory_iterator(dir, ec)) {
      const std::string name = e.path().filename().string();
      if (name.rfind("node", 0) == 0 && name.size() > 4 &&
          std::all_of(name.begin() + 4, name.end(), ::isdigit)) {
        c.node = std::stoi(name.substr(4));
        break;
      }
    }
    out->push_back(c);
  }
  return out->empty() ? -ENOENT : 0;
}

std::vector<Domain> group_domains(const std::vector<Cpu>& cpus,
                                  int preferred_node)
{
  // (not preferred, node, key) -> core -> allowed cpus of that core
  std::map<std::tuple<bool, int, int>, std::map<int, std::set<int>>> by_key;
  for (const auto& c : cpus) {
    const int key = c.l3 >= 0 ? c.l3 : c.node;
    by_key[{c.node != preferred_node, c.node, key}][c.core].insert(c.id);
  }
  std::vector<Domain> ret;
  for (const auto& [k, cores] : by_key) {
    Domain d{std::get<1>(k), std::get<2>(k), {}, {}, {}, {}};
    for (const auto& [core, threads] : cores) {
      d.primaries.push_back(*threads.begin());
      d.lock_of[*threads.begin()] = core;
      for (auto t = std::next(threads.begin()); t != threads.end(); ++t) {
        d.siblings.push_back(*t);
        d.core_of[*t] = *threads.begin();
      }
    }
    std::sort(d.primaries.begin(), d.primaries.end());
    std::sort(d.siblings.begin(), d.siblings.end());
    ret.push_back(std::move(d));
  }
  return ret;
}

std::vector<int> choose(const std::vector<Domain>& domains, unsigned n,
                        Fill fill)
{
  std::vector<int> ret;
  if (fill == Fill::pack) {
    for (const auto& d : domains) {
      for (const auto* v : {&d.primaries, &d.siblings}) {
        for (int c : *v) {
          if (ret.size() < n) {
            ret.push_back(c);
          }
        }
      }
    }
    std::sort(ret.begin(), ret.end());
    return ret;
  }
  for (const auto& d : domains) {
    for (int c : d.primaries) {
      if (ret.size() == n) {
        break;
      }
      ret.push_back(c);
    }
  }
  for (const auto& d : domains) {
    for (int c : d.siblings) {
      if (ret.size() == n) {
        break;
      }
      ret.push_back(c);
    }
  }
  std::sort(ret.begin(), ret.end());
  return ret;
}

namespace {

// lock file of physical core \p core;
// -1 when locked by another process, -2 when it cannot be opened
int try_lock_core(const std::string& lock_dir, int core)
{
#ifdef _WIN32
  return -2;
#else
  const std::string path = lock_dir + "/cpu-core-" + std::to_string(core) + ".lock";
  // flock() needs no write access, so a lock file of another user works
  int fd = ::open(path.c_str(), O_RDONLY | O_CREAT | O_CLOEXEC, 0644);
  if (fd < 0) {
    return -2;
  }
  if (::flock(fd, LOCK_EX | LOCK_NB) < 0) {
    ::close(fd);
    return -1;
  }
  return fd;
#endif
}

} // anonymous namespace

int claim(const std::vector<Domain>& domains, unsigned n,
          const std::string& lock_dir,
          std::vector<int>* cpus, std::vector<int>* held_fds,
          Fill fill)
{
  // lock every free core, then keep those of the domains with the most
  // free cores: that packs this daemon into as few domains as possible
  struct Free {
    size_t order;
    Domain d;                       // primaries: cores locked by us
    std::vector<int> taken;         // cores locked by other daemons
    std::map<int, int> fds;
  };
#ifndef _WIN32
  // one claim at a time on a host: a probe holds every free core's lock
  int serial = ::open((lock_dir + "/cpu-placement.lock").c_str(),
                      O_RDONLY | O_CREAT | O_CLOEXEC, 0644);
  if (serial < 0) {
    return -errno;
  }
  while (::flock(serial, LOCK_EX) < 0 && errno == EINTR) {}
#endif
  std::vector<Free> free;
  for (size_t i = 0; i < domains.size(); ++i) {
    Free f{i, domains[i], {}, {}};
    f.d.primaries.clear();
    for (int cpu : domains[i].primaries) {
      const auto core = domains[i].lock_of.find(cpu);
      int fd = try_lock_core(lock_dir,
                             core == domains[i].lock_of.end() ? cpu : core->second);
      if (fd == -1) {
        f.taken.push_back(cpu);
        continue;
      }
      f.d.primaries.push_back(cpu);
      if (fd >= 0) {
        f.fds[cpu] = fd;
      }
    }
    free.push_back(std::move(f));
  }
  std::sort(free.begin(), free.end(), [](const Free& a, const Free& b) {
    if (a.d.primaries.size() != b.d.primaries.size()) {
      return a.d.primaries.size() > b.d.primaries.size();
    }
    return a.order < b.order;
  });
  // siblings only of our own cores here; the siblings of other daemons'
  // cores, which those daemons fill last, then their cores are the fallback
  std::vector<Domain> mine;
  for (const auto& f : free) {
    Domain d = f.d;
    d.siblings.clear();
    for (int t : f.d.siblings) {
      const int core = f.d.core_of.at(t);
      if (std::find(f.d.primaries.begin(), f.d.primaries.end(), core) !=
          f.d.primaries.end()) {
        d.siblings.push_back(t);
      }
    }
    mine.push_back(std::move(d));
  }
  *cpus = choose(mine, n, fill);
  for (const auto& f : free) {
    for (int t : f.d.siblings) {
      if (cpus->size() < n &&
          std::find(cpus->begin(), cpus->end(), t) == cpus->end()) {
        cpus->push_back(t);
      }
    }
  }
  for (const auto& f : free) {
    for (int cpu : f.taken) {
      if (cpus->size() < n) {
        cpus->push_back(cpu);
      }
    }
  }
  std::sort(cpus->begin(), cpus->end());
  for (auto& f : free) {
    for (auto [cpu, fd] : f.fds) {
      if (std::find(cpus->begin(), cpus->end(), cpu) != cpus->end()) {
        held_fds->push_back(fd);
      } else {
#ifndef _WIN32
        ::close(fd);
#endif
      }
    }
  }
#ifndef _WIN32
  ::close(serial);
#endif
  return cpus->size() == n ? 0 : -ERANGE;
}

int get_allowed_cpus(std::set<int>* out)
{
#ifndef __linux__
  return -ENOTSUP;
#else
  cpu_set_t set;
  CPU_ZERO(&set);
  if (sched_getaffinity(0, sizeof(set), &set) < 0) {
    return -errno;
  }
  out->clear();
  for (int i = 0; i < CPU_SETSIZE; ++i) {
    if (CPU_ISSET(i, &set)) {
      out->insert(i);
    }
  }
  return 0;
#endif
}

} // namespace ceph::cpu_placement
