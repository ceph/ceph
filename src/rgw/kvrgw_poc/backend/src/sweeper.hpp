// -*- mode:C++; tab-width:8; c-basic-offset:2;
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Author: Gabriel BenHanokh <gbenhano@ibm.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include "kv_store.hpp"
#include "typed_ids.hpp"

#include <atomic>
#include <cstdint>
#include <string>
#include <string_view>

namespace kvrgw {

class Sweeper {
 public:
  Sweeper(KvStore& store, std::atomic<bool>& stop_flag, int interval_sec, int min_age_sec);

  void run();

 private:
  // One bounded, paged scan per lane
  // ([P][sc][sid][lane] .. [P][sc][sid][lane][cutoff_ts]).
  void sweep_once();
  void sweep_range(std::string_view begin, std::string_view end);
  void process_po_entry(std::string_view key, std::string_view value, int64_t now);
  void process_group_po_entry(std::string_view key, std::string_view value, int64_t now);
  // P:M — multipart cleanup entry (see plans/fixing_agent_mess.md Section
  // 4). No-op if `key`/`value` don't parse as a P:M entry.
  void process_pm_entry(std::string_view key, std::string_view value, int64_t now);
  static std::string compute_exclusive_end(std::string_view prefix);

  KvStore& store_;
  std::atomic<bool>& stop_flag_;
  int interval_sec_;
  int min_age_sec_;
};

}  // namespace kvrgw
