// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <chrono>
#include <map>
#include <memory>
#include <optional>
#include <string>

#include <seastar/core/future.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/metrics_registration.hh>

#include "extblkdev/ExtBlkDevInterface.h"
#include "osd/osd_types.h"

#include "crimson/os/seastore/seastore_types.h"

namespace crimson::os::seastore {

/**
 * Capacity of the underlying device as reported by an ExtBlkDev plugin,
 * already apportioned to the SeaStore partition that owns this provider.
 *
 * On a thin-provisioned or compressing drive the logical (LBA) capacity the
 * device advertises bears no relation to the physical media remaining. These
 * are the numbers SeaStore must report instead, so that the OSD's existing
 * full-ratio machinery engages at the right point.
 */
struct device_capability_t {
  // Apportioned to this partition.
  uint64_t logical_total = 0;
  uint64_t logical_avail = 0;
  uint64_t physical_total = 0;
  uint64_t physical_avail = 0;

  // Whole-device figures, for reporting only. Never apportioned, and never
  // safe to sum across OSDs sharing one drive.
  uint64_t device_logical_total = 0;
  uint64_t device_physical_total = 0;

  bool has_dedup = false;
  uint64_t dedup_active_slots = 0;
  uint64_t dedup_mapped_lbas = 0;
  uint64_t dedup_overwritten_lbas = 0;
  uint64_t dedup_nand_bytes = 0;
};

/**
 * ExtBlkDevProvider
 *
 * Per-partition handle onto a dlopen()ed ExtBlkDev plugin.
 *
 * The plugin's methods block -- they issue synchronous device ioctls -- so
 * they must never run on a Seastar reactor. Every call into the plugin is
 * therefore routed to ExtBlkDevPoller, a single process-wide thread, and the
 * answer is posted back to the owning shard with seastar::alien. Readers on
 * the shard (SeaStore's statfs path, chiefly) only ever touch the cached
 * snapshot, and so never block.
 *
 * A snapshot that stops being refreshed is dangerous in one direction only: a
 * frozen figure saying "plenty of room" would let the OSD write until the
 * drive hard-fails. So after seastore_extblkdev_stale_timeout the provider
 * reports no state at all, SeaStore falls back to logical capacity, and a
 * health warning is raised. Reporting an obviously wrong number loudly beats
 * reporting a plausible wrong number silently.
 */
class ExtBlkDevProvider {
public:
  /**
   * Detect a plugin for `path` and start polling it.
   *
   * `partition_frac` is this partition's share of the device's logical
   * address space (see device_superblock_t::shard_infos). Device-level
   * figures are scaled by it so that, when SeaStore::stat() sums across
   * shards, the total is the device's capacity rather than N times it.
   *
   * Resolves to nullptr -- not an error -- when no plugin claims the device,
   * which is the normal case for ordinary drives.
   */
  static seastar::future<std::unique_ptr<ExtBlkDevProvider>> detect(
    std::string path,
    double partition_frac,
    device_id_t device_id);

  ~ExtBlkDevProvider();

  seastar::future<> stop();

  /// Plugin identity as recorded in the device superblock, e.g. "fcm".
  const std::string &get_plugin_id() const { return plugin_id; }

  /**
   * Latest capacity snapshot, or nullopt when there has never been a
   * successful query or the last one is older than the stale timeout.
   *
   * The returned available bytes already have the delete reserve subtracted:
   * see apply_delete_reserve().
   */
  std::optional<device_capability_t> get_state() const;

  /// Whether the most recent query failed, for health reporting.
  bool has_query_error() const { return query_error; }

  /// Seconds since the last successful query, for diagnostics.
  uint64_t get_staleness_seconds() const;

  /// Metadata collected once at mount, for `ceph osd metadata`.
  const std::map<std::string, std::string> &get_metadata() const {
    return metadata;
  }

  /// Append any plugin- or provider-level alerts under SEASTORE_DEVICE.
  void collect_alerts(osd_alert_list_t &alerts) const;

  /**
   * Deliver a poll result to the provider owning `token`, on its own shard.
   *
   * Called from a lambda the poller posted with seastar::alien. Silently
   * drops the result if the provider has since been destroyed, which is why
   * the poller never holds a pointer to one.
   */
  static void dispatch_poll_result(uint64_t token,
                                   int rc,
                                   ceph::ExtBlkDevState state,
                                   osd_alert_list_t alerts);

private:
  ExtBlkDevProvider(
    uint64_t token,
    std::string plugin_id,
    double partition_frac,
    device_id_t device_id);

  void on_poll_result(int rc,
                      ceph::ExtBlkDevState state,
                      osd_alert_list_t alerts);

  void register_metrics();

  /**
   * Withhold a slice of physical capacity from the reported available bytes.
   *
   * SeaStore has to *write* metadata in order to delete an object. If the OSD
   * only stopped accepting writes once the drive was genuinely out of
   * physical media, the pool could not be drained and the only recovery would
   * be to destroy the OSD. Subtracting the reserve here means every
   * downstream consumer -- the full ratios, the monitor, the per-shard
   * failsafe gate -- treats the device as full while the reserve is still
   * physically intact and available to the delete path, which is the only
   * path still permitted to allocate.
   *
   * The reserve is sized in *physical* bytes but will be consumed by logical
   * writes whose compression ratio is unknown, so it assumes the worst case
   * of 1:1.
   */
  static uint64_t apply_delete_reserve(uint64_t physical_avail,
                                       uint64_t physical_total);

  // The plugin instance itself lives in ExtBlkDevPoller and is only ever
  // touched by the poller thread; this class holds nothing but snapshots.
  const uint64_t token;
  std::string plugin_id;
  double partition_frac;
  device_id_t device_id;

  std::optional<device_capability_t> cached;
  seastar::lowres_clock::time_point last_success = {};
  bool ever_succeeded = false;
  bool query_error = false;
  uint64_t query_error_count = 0;

  std::map<std::string, std::string> metadata;
  osd_alert_list_t cached_alerts;

  bool stopped = false;

  seastar::metrics::metric_group metrics;

  friend class ExtBlkDevPoller;
};
using ExtBlkDevProviderRef = std::unique_ptr<ExtBlkDevProvider>;

/**
 * Preload the ExtBlkDev plugins named by seastore_extblkdev_plugins.
 *
 * Idempotent, and safe to call when the option is empty (it then does
 * nothing and no plugin is dlopen()ed). Runs off-reactor: dlopen() and the
 * plugin's static initialisers may block.
 */
seastar::future<int> preload_extblkdev_plugins();

}
