// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
//
// Copyright (C) 2026 Clyso Technologies Inc.
// SPDX-License-Identifier: LGPL-2.1-or-later

#pragma once

#include <map>
#include <set>
#include <string>
#include <vector>

namespace ceph::cpu_placement {

struct Cpu {
  int id;
  int core;    // lowest cpu id among its SMT siblings
  int l3;      // lowest cpu id sharing its L3 cache, or -1 if unknown
  int node;    // NUMA node, 0 if unknown
};

/// cpus in \p allowed, read from \p sysfs_cpu_dir (/sys/devices/system/cpu)
int load_topology(const std::string& sysfs_cpu_dir,
                  const std::set<int>& allowed,
                  std::vector<Cpu>* out);

struct Domain {
  int node;
  int key;                     // l3 key, or node when l3 is unknown
  std::vector<int> primaries;  // one cpu per physical core, ascending
  std::vector<int> siblings;   // the remaining SMT threads, ascending
  std::map<int, int> core_of;  // sibling -> the primary of its core
  std::map<int, int> lock_of;  // primary -> its physical core, the lock key
};

/// L3 domains, those on \p preferred_node (if >= 0) first
std::vector<Domain> group_domains(const std::vector<Cpu>& cpus,
                                  int preferred_node);

enum class Fill {
  pack,         // a domain's cores, then their siblings, then the next domain
  whole_cores,  // cores of every domain before any sibling
};

/// choose \p n cpus from \p domains, taken in the given order
std::vector<int> choose(const std::vector<Domain>& domains, unsigned n,
                        Fill fill = Fill::pack);

/**
 * Choose \p n cpus for this process, as choose() with \p fill, and claim
 * their physical cores with a
 * lock file per core in \p lock_dir, held until the process exits. Cores
 * are taken from the domains with the most free cores first; siblings of
 * this process's cores, then the idle siblings of other processes' cores,
 * then their cores, are the fallback. \p held_fds receives the lock fds.
 * Fails if \p lock_dir cannot hold the lock files.
 */
int claim(const std::vector<Domain>& domains, unsigned n,
          const std::string& lock_dir,
          std::vector<int>* cpus, std::vector<int>* held_fds,
          Fill fill = Fill::pack);

/// cpus this thread may run on
int get_allowed_cpus(std::set<int>* out);

} // namespace ceph::cpu_placement
