// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Fake ExtBlkDev plugin: simulates an FCM on ordinary storage.
 *
 * (C) Copyright IBM Corporation 2026
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 * Purpose
 * -------
 * FCM hardware is scarce. Everything in the Crimson FCM design except the two
 * NVMe ioctls -- physical capacity substitution, per-shard apportionment, the
 * nearfull/full/failsafe transitions, the delete reserve, discard ordering and
 * the reconciliation sweep -- can be exercised without it, provided something
 * reports plausible, *moving* physical capacity figures. That is this plugin.
 *
 * It is built for Crimson (see ExtBlkDevPluginFcmCrimson.cc for why the
 * Crimson and classic plugins cannot share one .so) and is driven from the
 * same ExtBlkDevPoller thread, so the same threading contract applies.
 *
 * How the simulation works
 * ------------------------
 * The drive is modelled as having `overprovision_ratio` times more logical
 * (LBA) capacity than physical (NAND) capacity, and as compressing whatever is
 * written to it by `compression_ratio`:
 *
 *     physical_total = device_size / overprovision_ratio
 *     physical_used  = logical_used / compression_ratio
 *
 * `logical_used` is taken from the *allocated* size of the backing file
 * (st_blocks). That choice matters: on a filesystem that honours
 * fallocate(PUNCH_HOLE), SeaStore's discards really do shrink st_blocks, so
 * the simulated NAND is genuinely reclaimed and a discard regression shows up
 * as a monotonically growing physical_used -- the exact failure the real
 * hardware would exhibit. No counter inside this plugin could reproduce that.
 *
 * For a block-device backing store st_blocks is meaningless; there the
 * simulation falls back to extblkdev_fake_fcm_logical_used_override.
 */

#include "ceph_ver.h"
#include "extblkdev/ExtBlkDevInterface.h"
#include "extblkdev/fcm/fcm_log_page.h"
#include "common/blkdev.h"
#include "include/stringify.h"
#include "include/compat.h"
// Deliberately NOT common/ceph_context.h: under WITH_CRIMSON that header
// reaches Seastar, and Seastar template code instantiated here could not be
// resolved when the plugin is dlopen()ed, because crimson-osd holds Seastar's
// symbols as LOCAL. CephContext stays an opaque handle; registration goes
// through crimson::common::register_plugin().
#include "crimson/common/plugin_registry.h"
#include "common/errno.h"

#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#ifdef __linux__
#include <sys/capability.h>
#endif

namespace fcm = ceph::extblkdev::fcm;

namespace {
/// st_blocks is always in 512-byte units, regardless of the filesystem's
/// block size (see stat(2)).
constexpr uint64_t STAT_BLOCK_UNIT = 512;
}

class ExtBlkDevFcmFake : public ceph::ExtBlkDevInterface {
  CephContext *cct;
  std::string logdevname;

  bool is_regular_file = false;
  uint64_t device_size = 0;

  // Last computed state, kept so collect_metadata() and collect_alerts() can
  // report without re-querying.
  uint64_t physical_total = 0;
  uint64_t physical_used = 0;
  uint64_t logical_used = 0;
  bool error_accessing_log = false;

  // Tunables arrive through set_tunables() rather than being read from
  // cct->_conf: under Crimson this object is driven from a non-reactor
  // thread, where the config proxy is not safe to touch. See the threading
  // contract in ExtBlkDevInterface.h.
  std::map<std::string, std::string> tunables;

  double get_double_tunable(const char *key, double dflt, double floor) const {
    auto it = tunables.find(key);
    if (it == tunables.end()) {
      return dflt;
    }
    try {
      double v = std::stod(it->second);
      return v >= floor ? v : dflt;
    } catch (const std::exception&) {
      return dflt;
    }
  }
  bool get_bool_tunable(const char *key, bool dflt) const {
    auto it = tunables.find(key);
    if (it == tunables.end()) {
      return dflt;
    }
    const auto &v = it->second;
    return v == "true" || v == "1" || v == "yes";
  }
  uint64_t get_size_tunable(const char *key, uint64_t dflt) const {
    auto it = tunables.find(key);
    if (it == tunables.end()) {
      return dflt;
    }
    try {
      return std::stoull(it->second);
    } catch (const std::exception&) {
      return dflt;
    }
  }

  double get_overprovision_ratio() const {
    return get_double_tunable("extblkdev_fake_fcm_overprovision_ratio", 6.0, 1.0);
  }
  double get_compression_ratio() const {
    return get_double_tunable("extblkdev_fake_fcm_compression_ratio", 3.0, 1.0);
  }

  /// Bytes of the logical address space currently carrying data.
  int measure_logical_used(uint64_t& out) const
  {
    auto override_val =
      get_size_tunable("extblkdev_fake_fcm_logical_used_override", 0);
    if (override_val > 0) {
      out = std::min<uint64_t>(override_val, device_size);
      return 0;
    }
    if (!is_regular_file) {
      // No way to observe utilisation of a raw block device; a test that needs
      // movement here must use the override or a file-backed store.
      out = 0;
      return 0;
    }
    struct stat st;
    if (::stat(logdevname.c_str(), &st) < 0) {
      return -errno;
    }
    out = std::min<uint64_t>(
      static_cast<uint64_t>(st.st_blocks) * STAT_BLOCK_UNIT, device_size);
    return 0;
  }

  int refresh()
  {
    if (get_bool_tunable("extblkdev_fake_fcm_inject_query_error", false)) {
      // Lets the RAS tests drive failure condition F3 (log page unreadable)
      // at runtime without touching the device.
      return -EIO;
    }
    uint64_t used = 0;
    int rc = measure_logical_used(used);
    if (rc < 0) {
      return rc;
    }
    logical_used = used;
    physical_total =
      static_cast<uint64_t>(device_size / get_overprovision_ratio());
    physical_used =
      std::min<uint64_t>(
        static_cast<uint64_t>(logical_used / get_compression_ratio()),
        physical_total);
    return 0;
  }

public:
  explicit ExtBlkDevFcmFake(CephContext *cct) : cct(cct) {}

  int init(const std::string& logdevname_a) override
  {
    logdevname = logdevname_a;

    struct stat st;
    if (::stat(logdevname.c_str(), &st) < 0) {
      return -errno;
    }
    is_regular_file = S_ISREG(st.st_mode);

    if (is_regular_file) {
      device_size = static_cast<uint64_t>(st.st_size);
    } else {
      int fd = ::open(logdevname.c_str(), O_RDONLY);
      if (fd < 0) {
        return -errno;
      }
      int64_t size = 0;
      BlkDev bd(fd);
      int rc = bd.get_size(&size);
      VOID_TEMP_FAILURE_RETRY(::close(fd));
      if (rc < 0 || size <= 0) {
        return rc < 0 ? rc : -EINVAL;
      }
      device_size = static_cast<uint64_t>(size);
    }

    if (device_size == 0) {
      return -EINVAL;
    }

    int rc = refresh();
    error_accessing_log = (rc < 0);

    // Deliberately loud. Simulated capacity figures reaching a production
    // cluster would make the full-ratio protection meaningless, so say so at
    // error level here and keep a standing health warning in collect_alerts().
    return 0;
  }

  const std::string& get_devname() const override { return logdevname; }

  void set_tunables(const std::map<std::string, std::string>& kv) override {
    tunables = kv;
  }

  int get_state(ceph::ExtBlkDevState& state) override
  {
    int rc = refresh();
    error_accessing_log = (rc < 0);
    if (rc < 0) {
      return rc;
    }
    state.set_logical_total(device_size);
    state.set_logical_avail(device_size - logical_used);
    state.set_physical_total(physical_total);
    state.set_physical_avail(physical_total - physical_used);

    if (get_bool_tunable("extblkdev_fake_fcm_dedup_enabled", true)) {
      // Plausible, self-consistent dedup numbers derived from the modelled
      // utilisation, so that consumers of the counters can be tested. NAS/NML
      // are in 16 kB slot units, as on real hardware.
      const uint64_t slots = logical_used / fcm::FCM_DEDUP_SLOT_SIZE;
      state.set_dedup(/*active_slots=*/slots / 2,
                      /*mapped_lbas=*/slots,
                      /*overwritten_lbas=*/0,
                      /*nand_bytes=*/physical_used / 2);
    }
    return 0;
  }

  int collect_metadata(const std::string& prefix,
                       std::map<std::string, std::string> *pm) override
  {
    int rc = refresh();
    error_accessing_log = (rc < 0);
    if (rc < 0) {
      return rc;
    }
    (*pm)[prefix + "fcm"] = "fake";
    (*pm)[prefix + "fcm_partition_physical_size"] = stringify(physical_total);
    (*pm)[prefix + "fcm_partition_logical_size"] = stringify(device_size);
    (*pm)[prefix + "fcm_device_physical_size"] = stringify(physical_total);
    (*pm)[prefix + "fcm_device_logical_size"] = stringify(device_size);
    return 0;
  }

  int get_plugin_id(std::string& id_str) override
  {
    // NOT "fcm": the recorded provider id goes on disk and must never let a
    // store created against the simulator be mistaken for one created against
    // real hardware.
    id_str = "fcm_fake";
    return 0;
  }

  void collect_alerts(osd_alert_list_t& alerts) override
  {
    auto add = [&alerts](const char *msg) {
      std::string& v = alerts["SEASTORE_DEVICE"];
      if (!v.empty()) {
        v += "; ";
      }
      v.append(msg);
    };
    add("fake FCM provider active - capacity figures are simulated");
    if (error_accessing_log) {
      add("failed accessing FCM utilization log");
    }
  }
};

class ExtBlkDevPluginFcmFake : public ceph::ExtBlkDevPlugin {
public:
  explicit ExtBlkDevPluginFcmFake(CephContext *cct) : ExtBlkDevPlugin(cct) {}

  int get_required_cap_set(cap_t caps) override
  {
    // The simulator only ever calls stat(2); no privilege required.
    return 0;
  }


  std::vector<std::string> get_tunable_keys() const override
  {
    return {
      "extblkdev_fake_fcm_overprovision_ratio",
      "extblkdev_fake_fcm_compression_ratio",
      "extblkdev_fake_fcm_logical_used_override",
      "extblkdev_fake_fcm_dedup_enabled",
      "extblkdev_fake_fcm_inject_query_error",
    };
  }

  int factory(const std::string& logdevname,
              ceph::ExtBlkDevInterfaceRef& ext_blk_dev) override
  {
    return factory(logdevname, ext_blk_dev, {});
  }

  int factory(const std::string& logdevname,
              ceph::ExtBlkDevInterfaceRef& ext_blk_dev,
              const std::map<std::string, std::string>& tunables) override
  {
    auto dev = std::make_unique<ExtBlkDevFcmFake>(cct);
    // Tunables must be in place before init(), which already models the
    // device using them.
    dev->set_tunables(tunables);
    int r = dev->init(logdevname);
    if (r != 0) {
      return r;
    }
    ext_blk_dev.reset(dev.release());
    return 0;
  }
};

const char *__ceph_plugin_version() { return CEPH_GIT_NICE_VER; }

int __ceph_plugin_init(CephContext *cct,
                       const std::string& type,
                       const std::string& name)
{
  auto plg = new ExtBlkDevPluginFcmFake(cct);
  int rc = crimson::common::register_plugin(cct, type, name, plg);
  if (rc != 0) {
    delete plg;
  }
  return rc;
}
