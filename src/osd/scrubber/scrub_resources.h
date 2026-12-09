// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <functional>
#include <map>
#include <string>
#include <vector>

#ifndef WITH_CRIMSON
#include "common/ceph_mutex.h"
#include "common/config_proxy.h"
#endif
#include "common/Formatter.h"
#include "osd/osd_types.h"
#include "osd/scrubber/scrub_queue_entry.h"

namespace Scrub {
/**
 * an interface allowing the ScrubResources to log directly into its
 * owner's log. This way, we do not need the full dout() mechanism
 * (prefix func, OSD id, etc.)
 */
#ifndef WITH_CRIMSON
using log_upwards_t = std::function<void(std::string msg)>;
#endif
class LocalResourceWrapper;

/**
 * The number of concurrent scrub operations performed on an OSD is limited
 * by a configuration parameter. The 'ScrubResources' class is responsible for
 * maintaining a count of the number of scrubs currently performed by primary
 * PGs on this OSD, and for enforcing the limit.
 *
 * As the 'local resource' is held by a PG for exactly as long as it is
 * scrubbing as a Primary, the bookkeeper is also where the set of active
 * scrubs is maintained (Classic OSD only): each granted resource is recorded
 * with the scrub target (the SchedEntry) it was granted for, and that
 * record is removed when the resource is released. This allows listing
 * the active scrubs (see OsdScrub::dump_scrubs()) without locking any PG,
 * and without any extra locking on the scrub-session start/end paths:
 * the set is only accessed under the resource lock, which those paths are
 * already taking.
 */
class ScrubResources {
  friend class LocalResourceWrapper;

  /**
   * the number of concurrent scrubs performed by Primaries on this OSD.
   *
   * Note that, as high priority scrubs are always allowed to proceed, this
   * counter may exceed the configured limit. When in this state - no new
   * regular scrubs will be allowed to start.
   */
  int scrubs_local{0};
#ifndef WITH_CRIMSON
  /// the scrub targets now being scrubbed by Primaries on this OSD.
  std::map<spg_t, SchedEntry> active_scrubs;

  mutable ceph::mutex resource_lock =
      ceph::make_mutex("ScrubQueue::resource_lock");

  log_upwards_t log_upwards;  ///< access into the owner's dout()

  const ceph::common::ConfigProxy& conf;

  /// an aux used to check available local scrubs. Must be called with
  /// the resource lock held.

  bool can_inc_local_scrubs_unlocked() const;
#endif
 public:
#ifdef WITH_CRIMSON
   ScrubResources() = default;
   std::unique_ptr<LocalResourceWrapper> inc_scrubs_local(bool is_high_priority, int scrubs_total);
#else
  explicit ScrubResources(
      log_upwards_t log_access,
      const ceph::common::ConfigProxy& config);

  /**
   * \returns true if the number of concurrent scrubs is
   *  below osd_max_scrubs
   */
  bool can_inc_scrubs() const;

  /**
   * increments the number of scrubs acting as a Primary.
   * If the resource is granted, 'active_target' (the scheduling target
   * about to be scrubbed) is recorded as an active scrub, until the
   * returned wrapper is destroyed.
   */
  std::unique_ptr<LocalResourceWrapper> inc_scrubs_local(
      bool is_high_priority,
      const SchedEntry& active_target);

  /// a copy of the set of scrub targets now being scrubbed
  std::vector<SchedEntry> get_active_scrubs() const;

  /**
   * decrements the number of scrubs acting as a Primary, and removes
   * the PG from the set of active scrubs.
   */
  void dec_scrubs_local(spg_t pgid);
#endif
#ifdef WITH_CRIMSON
  /// decrements the number of scrubs acting as a Primary
  void dec_scrubs_local();
  int get_scrubs_local() const;
#endif

  void dump_scrub_reservations(ceph::Formatter* f) const;
};


/**
 * a wrapper around a "local scrub resource". The resources bookkeeper
 * is handing these out to the PGs that acquired the local OSD's scrub
 * resources. The PGs use these to release the resources when they are
 * done scrubbing.
 */
class LocalResourceWrapper {
  ScrubResources& m_resource_bookkeeper;

#ifndef WITH_CRIMSON
  /// the PG recorded as an 'active scrub' when the resource was granted.
  /// To be removed from that set when the resource is released.
  spg_t m_pgid;
#endif

 public:
#ifdef WITH_CRIMSON
  explicit LocalResourceWrapper(ScrubResources& resource_bookkeeper);
#else
  LocalResourceWrapper(ScrubResources& resource_bookkeeper, spg_t pgid);
#endif
  ~LocalResourceWrapper();
};

}  // namespace Scrub

#ifdef WITH_CRIMSON
namespace crimson::osd::scrub {
using namespace ::Scrub;
}
#endif
