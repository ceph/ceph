// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MSG_ASYNC_MSGR2_KEX_CONFIG_H
#define CEPH_MSG_ASYNC_MSGR2_KEX_CONFIG_H

#include <cstdint>
#include <string>
#include <vector>

#include "common/ceph_time.h"
#include "include/common_fwd.h"

// The msgr2 key exchange and key update options (ms_pfs, ms_pfs_groups,
// ms_key_update_bytes, ms_key_update_interval).  An
// AsyncMessenger parses them once and again after a change; every
// connection attempt takes the current result.
struct Msgr2KexConfig {
  enum class pfs_mode_t { OFF, PREFER, REQUIRE };
  pfs_mode_t pfs_mode = pfs_mode_t::OFF;
  // ms_pfs_groups that this OpenSSL offers, in order of preference;
  // empty only if pfs_mode is OFF, or REQUIRE with no usable group
  std::vector<uint16_t> pfs_groups;
  uint64_t key_update_bytes = 0;
  ceph::coarse_mono_clock::duration key_update_interval{};

  // to_mon: for the connections that we open to monitors.  Our ms_pfs may
  // be out of date there, since its current value comes from the monitors:
  // if it is off, do the key exchange with a monitor that wants it.
  Msgr2KexConfig(CephContext* cct, bool to_mon);

  static std::vector<std::string> get_tracked_keys() {
    return {"ms_pfs", "ms_pfs_groups",
            "ms_key_update_bytes", "ms_key_update_interval"};
  }
};

#endif
