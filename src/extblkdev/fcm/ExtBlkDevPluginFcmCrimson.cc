// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ExtBlkDev plugin for IBM FlashCore Modules (FCM), Crimson build.
 *
 * (C) Copyright IBM Corporation 2026
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 * This is the Crimson counterpart of ExtBlkDevPluginFcm.cc. The two share all
 * knowledge of the FCM wire format through fcm_log_page.h; what differs is the
 * surrounding contract:
 *
 *   - It is built against crimson-common, so the CephContext it is handed by
 *     the plugin registry is crimson::common::CephContext. That is why it must
 *     be a separate shared object from the classic plugin: the two CephContext
 *     types are unrelated and a single .so cannot serve both.
 *
 *   - It publishes no PerfCounters and touches no reactor-local state. Crimson
 *     drives it from ExtBlkDevPoller, a dedicated non-reactor thread (see the
 *     threading contract in ExtBlkDevInterface.h); anything shard-affine would
 *     be touched from the wrong thread. All numbers leave through get_state()
 *     and collect_metadata(), and crimson/os/seastore/extblkdev_provider.cc
 *     publishes them on the owning shard.
 *
 *   - It does no internal time-based caching. Crimson controls the poll
 *     cadence (seastore_extblkdev_query_interval) and needs each get_state()
 *     to actually reach the device so that staleness is measured where it is
 *     acted upon.
 */

#include "ceph_ver.h"
#include "extblkdev/ExtBlkDevInterface.h"
#include "extblkdev/fcm/fcm_log_page.h"
#include "common/blkdev.h"
#include "include/stringify.h"
#include "include/compat.h"
#include "include/container_ios.h"
#include "common/debug.h"
#include "common/ceph_context.h"

#define dout_context cct
#define dout_subsys ceph_subsys_bdev
#undef dout_prefix
#define dout_prefix *_dout << "fcm_crimson(" << this << ") "

#include <cstring>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <linux/nvme_ioctl.h>
#include <set>
#include <string>
#include <sys/capability.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <vector>

namespace fcm = ceph::extblkdev::fcm;

namespace {

/// Set CAP_SYS_ADMIN in the *calling thread's* effective set to `v`.
/// Returns 1 if it already had that value (so the caller need not restore it),
/// 0 if it was changed, negative on error.
///
/// Capabilities are per-thread. Crimson only ever calls into this plugin from
/// the ExtBlkDevPoller thread, so this only ever raises the privilege on that
/// one thread -- never on a reactor.
int set_cap_sys_admin(cap_flag_value_t v)
{
  cap_t caps = cap_get_proc();
  if (caps == nullptr) {
    return -errno;
  }
  int rc = 0;
  do {
    cap_flag_value_t cv;
    if (cap_get_flag(caps, CAP_SYS_ADMIN, CAP_EFFECTIVE, &cv) == -1) {
      rc = -errno;
      break;
    }
    if (cv == v) {
      rc = 1;
      break;
    }
    cap_value_t cap_list[1] = {CAP_SYS_ADMIN};
    if (cap_set_flag(caps, CAP_EFFECTIVE, 1, cap_list, v) == -1) {
      rc = -errno;
      break;
    }
    if (cap_set_proc(caps) == -1) {
      rc = -errno;
      break;
    }
  } while (0);
  cap_free(caps);
  return rc;
}

/// Read an integer attribute from <devpath>/device/<attr>, as sysfs exposes
/// PCI vendor/device ids. Returns negative on error.
int get_int_property(const std::string& devpath, const std::string& attr)
{
  std::string path = devpath + "/device/" + attr;
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) {
    return -errno;
  }
  int rc = -1;
  char buf[1024];
  int r = ::read(fd, buf, sizeof(buf) - 1);
  if (r > 0) {
    buf[r] = 0;
    rc = strtol(buf, nullptr, 0);
  } else {
    rc = -errno;
  }
  VOID_TEMP_FAILURE_RETRY(::close(fd));
  return rc;
}

/**
 * Scan `dir` for an entry exposing both device/device and device/vendor.
 *
 * For "nvme0n1" the ids live at
 *   /sys/block/nvme0n1/device/nvme0/device/{device,vendor}
 * so we have to look one level below /sys/block/<dev>/device/.
 */
int scan_device_and_vendor(const std::string& dir,
                           uint32_t& vendor,
                           uint32_t& device)
{
  DIR *d = opendir(dir.c_str());
  if (d == nullptr) {
    return -errno;
  }
  int result = -ENOENT;
  struct dirent *entry;
  while ((entry = readdir(d)) != nullptr) {
    int device_i = get_int_property(dir + entry->d_name, "device");
    if (device_i >= 0) {
      int vendor_i = get_int_property(dir + entry->d_name, "vendor");
      if (vendor_i >= 0) {
        device = device_i;
        vendor = vendor_i;
        result = 0;
        break;
      }
    }
  }
  closedir(d);
  return result;
}

} // anonymous namespace

/**
 * One logical volume (or partition) backed by one or more FCM devices.
 *
 * Mirrors ExtBlkDevFcm from the classic plugin, minus the perf-counter and
 * caching machinery that Crimson owns instead.
 */
class ExtBlkDevFcmCrimson : public ceph::ExtBlkDevInterface {
  CephContext *cct;

  //! path of the top-level logical device, as handed to init()
  std::string logdevname;

  //! one underlying FCM hardware device
  class fcm_dev {
    int fd = -1;
    std::string fcm_devname;
    fcm::utilization_log_t util;
    fcm::dedup_log_t dedup;

  public:
    explicit fcm_dev(const std::string& name) : fcm_devname(name) {}
    fcm_dev(const fcm_dev&) = delete;
    fcm_dev& operator=(const fcm_dev&) = delete;
    fcm_dev(fcm_dev&& o) noexcept
      : fd(o.fd), fcm_devname(std::move(o.fcm_devname)),
        util(o.util), dedup(o.dedup) {
      o.fd = -1;
    }
    ~fcm_dev() {
      if (fd >= 0) {
        VOID_TEMP_FAILURE_RETRY(::close(fd));
      }
    }

    const std::string& get_name() const { return fcm_devname; }

    int open_dev() {
      std::string path = std::string("/dev/") + fcm_devname;
      fd = ::open(path.c_str(), O_RDONLY);
      if (fd < 0) {
        return -errno;
      }
      return 0;
    }

    int query_utilization() {
      auto cmd = fcm::make_utilization_cmd(util);
      if (ioctl(fd, NVME_IOCTL_ADMIN_CMD, &cmd) < 0) {
        return -errno;
      }
      if (!util.is_plausible()) {
        // Firmware answered but with a zero size: we cannot apportion against
        // it, and must not conclude "no space available" from it.
        return -EINVAL;
      }
      return 0;
    }

    int query_dedup() {
      auto cmd = fcm::make_dedup_cmd(dedup);
      if (ioctl(fd, NVME_IOCTL_ADMIN_CMD, &cmd) < 0) {
        return -errno;
      }
      return 0;
    }

    const fcm::utilization_log_t& get_utilization() const { return util; }
    const fcm::dedup_log_t& get_dedup() const { return dedup; }
  };

  std::vector<fcm_dev> fcm_devices;

  //! size of the logical device assigned to this OSD, used to apportion the
  //! device-level figures when several consumers share one drive
  uint64_t partition_logical_size = 0;

  // Most recent successful query, summed across the underlying devices and
  // already apportioned to this partition.
  uint64_t part_physical_size = 0;
  uint64_t part_physical_avail = 0;
  uint64_t part_logical_avail = 0;

  bool error_accessing_log = false;
  bool error_multivolume = false;
  bool dedup_supported = true;

  template <typename Fn>
  uint64_t sum_devices(Fn&& fn) const {
    uint64_t sum = 0;
    for (const auto& d : fcm_devices) {
      sum += fn(d);
    }
    return sum;
  }

  uint64_t get_device_physical_size() const {
    return sum_devices([](const fcm_dev& d) {
      return d.get_utilization().physical_size(); });
  }
  uint64_t get_device_physical_util() const {
    return sum_devices([](const fcm_dev& d) {
      return d.get_utilization().physical_util(); });
  }
  uint64_t get_device_logical_size() const {
    return sum_devices([](const fcm_dev& d) {
      return d.get_utilization().logical_size(); });
  }
  uint64_t get_device_logical_util() const {
    return sum_devices([](const fcm_dev& d) {
      return d.get_utilization().logical_util(); });
  }

  /// Determine the size of the logical device this instance was given.
  int read_partition_size() {
    int fd = ::open(logdevname.c_str(), O_RDONLY);
    if (fd < 0) {
      dout(1) << __func__ << " cannot open " << logdevname
              << ": " << cpp_strerror(errno) << dendl;
      return -errno;
    }
    int64_t size = 0;
    BlkDev bd(fd);
    int rc = bd.get_size(&size);
    VOID_TEMP_FAILURE_RETRY(::close(fd));
    if (rc < 0 || size <= 0) {
      dout(1) << __func__ << " cannot get size of " << logdevname << dendl;
      return rc < 0 ? rc : -EINVAL;
    }
    partition_logical_size = static_cast<uint64_t>(size);
    return 0;
  }

  /**
   * Query every underlying device and recompute the apportioned figures.
   *
   * Raises CAP_SYS_ADMIN into the calling thread's effective set for the
   * duration, and lowers it again if we were the ones to raise it.
   */
  int refresh()
  {
    int was_set = set_cap_sys_admin(CAP_SET);
    if (was_set < 0) {
      dout(1) << __func__ << " cannot raise CAP_SYS_ADMIN: " << was_set << dendl;
      return was_set;
    }
    auto restore_cap = [was_set]() {
      if (was_set == 0) {
        set_cap_sys_admin(CAP_CLEAR);
      }
    };

    uint64_t sum_ps = 0, sum_pa = 0, sum_ls = 0, sum_la = 0;
    for (auto& dev : fcm_devices) {
      int rc = dev.query_utilization();
      if (rc < 0) {
        dout(1) << __func__ << " utilization query failed on "
                << dev.get_name() << ": " << cpp_strerror(-rc) << dendl;
        restore_cap();
        return rc;
      }
      const auto& u = dev.get_utilization();
      sum_ps += u.physical_size();
      sum_pa += u.physical_avail();
      sum_ls += u.logical_size();
      sum_la += u.logical_avail();
    }

    // Dedup is best effort: not all firmware levels carry log page 0xE0, and
    // its absence must not cost us the capacity figures we actually need.
    if (dedup_supported) {
      for (auto& dev : fcm_devices) {
        int rc = dev.query_dedup();
        if (rc < 0) {
          dout(5) << __func__ << " dedup log page 0xE0 unavailable on "
                  << dev.get_name() << " (" << cpp_strerror(-rc)
                  << "), disabling dedup reporting" << dendl;
          dedup_supported = false;
          break;
        }
      }
    }

    restore_cap();

    part_physical_size = fcm::apportion(sum_ps, partition_logical_size, sum_ls);
    part_physical_avail = fcm::apportion(sum_pa, partition_logical_size, sum_ls);
    part_logical_avail = fcm::apportion(sum_la, partition_logical_size, sum_ls);
    return 0;
  }

public:
  explicit ExtBlkDevFcmCrimson(CephContext *cct) : cct(cct) {}

  int init(const std::string& logdevname_a) override
  {
    logdevname = logdevname_a;

    // Resolve the logical device to the raw block devices behind it, and keep
    // only those whose PCI ids identify an FCM.
    std::set<std::string> raw_devices;
    get_raw_devices(logdevname, &raw_devices);
    for (const auto& d : raw_devices) {
      std::string devpath = "/sys/block/" + d + "/device/";
      uint32_t vendor = 0;
      uint32_t device = 0;
      if (scan_device_and_vendor(devpath, vendor, device) == 0) {
        dout(10) << __func__ << " found vendor=" << std::hex << vendor
                 << " device=" << device << std::dec << " at " << devpath
                 << dendl;
        if (vendor == fcm::FCM_PCI_VENDOR_ID &&
            device == fcm::FCM_PCI_DEVICE_ID) {
          fcm_devices.emplace_back(d);
          dout(1) << __func__ << " found FCM on " << d << dendl;
        }
      }
    }

    if (fcm_devices.empty()) {
      // Not an FCM: this is the normal "plugin does not apply" answer, not an
      // error. Detection iterates over plugins until one claims the device.
      return -ENODEV;
    }

    if (raw_devices.size() > 1) {
      // The drive has no notion of the host's volume layout, so physical
      // availability would be counted once per device. Flag it; the OSD
      // surfaces it as a health warning.
      error_multivolume = true;
      derr << __func__ << " device " << logdevname << " spans "
           << raw_devices.size() << " devices: " << raw_devices << dendl;
      derr << "multi-device volumes are unsupported for the FCM plugin" << dendl;
    }

    int rc = read_partition_size();
    if (rc < 0) {
      return rc;
    }

    for (auto& d : fcm_devices) {
      rc = d.open_dev();
      if (rc < 0) {
        derr << __func__ << " cannot open /dev/" << d.get_name() << ": "
             << cpp_strerror(-rc) << dendl;
        return rc;
      }
    }

    // One query up front so that a permissions problem is reported at mount
    // rather than silently on the first poll.
    rc = refresh();
    error_accessing_log = (rc < 0);
    if (rc < 0) {
      derr << __func__ << " initial FCM query failed: " << cpp_strerror(-rc)
           << " -- check CAP_SYS_ADMIN" << dendl;
    } else {
      dout(1) << __func__ << " FCM active on " << logdevname
              << ": physical=" << part_physical_size
              << " logical=" << partition_logical_size << dendl;
    }
    // Still claim the device: it *is* an FCM, and reporting the failure as a
    // health warning is more useful than pretending the drive is ordinary.
    return 0;
  }

  const std::string& get_devname() const override { return logdevname; }

  int get_state(ceph::ExtBlkDevState& state) override
  {
    int rc = refresh();
    error_accessing_log = (rc < 0);
    if (rc < 0) {
      return rc;
    }

    state.set_logical_total(partition_logical_size);
    state.set_logical_avail(part_logical_avail);
    state.set_physical_total(part_physical_size);
    state.set_physical_avail(part_physical_avail);

    if (dedup_supported) {
      uint64_t nas = 0, nml = 0, nlo = 0, spu = 0;
      for (const auto& d : fcm_devices) {
        nas += d.get_dedup().active_slots();
        nml += d.get_dedup().mapped_lbas();
        nlo += d.get_dedup().overwritten_lbas();
        spu += d.get_dedup().dedup_nand_bytes();
      }
      state.set_dedup(nas, nml, nlo, spu);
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
    (*pm)[prefix + "fcm"] = "true";
    (*pm)[prefix + "fcm_partition_physical_size"] = stringify(part_physical_size);
    (*pm)[prefix + "fcm_partition_logical_size"] = stringify(partition_logical_size);
    (*pm)[prefix + "fcm_device_physical_size"] = stringify(get_device_physical_size());
    (*pm)[prefix + "fcm_device_logical_size"] = stringify(get_device_logical_size());
    return 0;
  }

  int get_plugin_id(std::string& id_str) override
  {
    // Deliberately "fcm", not "fcm_crimson": this value is recorded on disk and
    // identifies the *hardware family*, so a device keeps the same provider
    // identity if it is moved between a classic and a Crimson OSD.
    id_str = "fcm";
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
    if (error_accessing_log) {
      add("failed accessing FCM utilization log");
    }
    if (error_multivolume) {
      add("multivolume fcm will not work properly");
    }
    // Note: unlike the classic plugin we do not warn about discard being
    // disabled here. Discard is a SeaStore-side setting
    // (seastore_enable_discard) and SeaStore raises that warning itself, where
    // it also knows whether the device actually supports discard.
  }
};

class ExtBlkDevPluginFcmCrimson : public ceph::ExtBlkDevPlugin {
public:
  explicit ExtBlkDevPluginFcmCrimson(CephContext *cct)
    : ExtBlkDevPlugin(cct) {}

  int get_required_cap_set(cap_t caps) override
  {
    cap_value_t adm[1] = {CAP_SYS_ADMIN};
    return cap_set_flag(caps, CAP_PERMITTED, 1, adm, CAP_SET);
  }

  int factory(const std::string& logdevname,
              ceph::ExtBlkDevInterfaceRef& ext_blk_dev) override
  {
    auto fcm_dev = std::make_unique<ExtBlkDevFcmCrimson>(cct);
    int r = fcm_dev->init(logdevname);
    if (r != 0) {
      return r;
    }
    ext_blk_dev.reset(fcm_dev.release());
    return 0;
  }
};

const char *__ceph_plugin_version() { return CEPH_GIT_NICE_VER; }

int __ceph_plugin_init(CephContext *cct,
                       const std::string& type,
                       const std::string& name)
{
  auto plg = new ExtBlkDevPluginFcmCrimson(cct);
  int rc = cct->get_plugin_registry()->add(type, name, plg);
  if (rc != 0) {
    delete plg;
  }
  return rc;
}
