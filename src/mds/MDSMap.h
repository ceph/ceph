// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_MDSMAP_H
#define CEPH_MDSMAP_H

#include <algorithm>
#include <bitset>
#include <map>
#include <set>
#include <string>
#include <ranges>
#include <string_view>
#include <vector>

#include <errno.h>

#include "include/types.h"
#include "include/ceph_features.h"
#include "include/cephfs/types.h" // for mds_gid_t, mds_rank_t, MAX_MDS
#include "include/health.h"
#include "include/CompatSet.h"
#include "include/common_fwd.h"

#include "common/Clock.h"
#include "common/ceph_releases.h"
#include "common/config.h"

#include "mds/mdstypes.h" // feature_bitset_t

namespace ceph { class Formatter; }

static inline const auto MDS_FEATURE_INCOMPAT_BASE = CompatSet::Feature(1, "base v0.20");
static inline const auto MDS_FEATURE_INCOMPAT_CLIENTRANGES = CompatSet::Feature(2, "client writeable ranges");
static inline const auto MDS_FEATURE_INCOMPAT_FILELAYOUT = CompatSet::Feature(3, "default file layouts on dirs");
static inline const auto MDS_FEATURE_INCOMPAT_DIRINODE = CompatSet::Feature(4, "dir inode in separate object");
static inline const auto MDS_FEATURE_INCOMPAT_ENCODING = CompatSet::Feature(5, "mds uses versioned encoding");
static inline const auto MDS_FEATURE_INCOMPAT_OMAPDIRFRAG = CompatSet::Feature(6, "dirfrag is stored in omap");
static inline const auto MDS_FEATURE_INCOMPAT_INLINE = CompatSet::Feature(7, "mds uses inline data");
static inline const auto MDS_FEATURE_INCOMPAT_NOANCHOR = CompatSet::Feature(8, "no anchor table");
static inline const auto MDS_FEATURE_INCOMPAT_FILE_LAYOUT_V2 = CompatSet::Feature(9, "file layout v2");
static inline const auto MDS_FEATURE_INCOMPAT_SNAPREALM_V2 = CompatSet::Feature(10, "snaprealm v2");
static inline const auto MDS_FEATURE_INCOMPAT_MINORLOGSEGMENTS = CompatSet::Feature(11, "minor log segments");
static inline const auto MDS_FEATURE_INCOMPAT_QUIESCE_SUBVOLUMES = CompatSet::Feature(12, "quiesce subvolumes");
static inline const auto MDS_FEATURE_INCOMPAT_ROOT_DIRFRAGS = CompatSet::Feature(13, "fragmented root directory");

#define MDS_FS_NAME_DEFAULT "cephfs"

/*
 * Maximum size of xattrs the MDS can handle per inode by default.  This
 * includes the attribute name and 4+4 bytes for the key/value sizes.
 */
#define MDS_MAX_XATTR_SIZE (1<<16) /* 64K */

class health_check_map_t;

class MDSMap {
public:
  /* These states are the union of the set of possible states of an MDS daemon,
   * and the set of possible states of an MDS rank. See
   * doc/cephfs/mds-states.rst for state descriptions and a visual state diagram, and
   * doc/cephfs/mds-state-diagram.dot to update the diagram.
   */
  typedef enum {
    // States of an MDS daemon not currently holding a rank
    // ====================================================
    STATE_NULL     =   CEPH_MDS_STATE_NULL,                                  // null value for fns returning this type.
    STATE_BOOT     =   CEPH_MDS_STATE_BOOT,                // up, boot announcement.  destiny unknown.
    STATE_STANDBY  =   CEPH_MDS_STATE_STANDBY,             // up, idle.  waiting for assignment by monitor.

    // States of an MDS rank, and of any MDS daemon holding that rank
    // ==============================================================
    STATE_STANDBY_REPLAY = CEPH_MDS_STATE_STANDBY_REPLAY,  // up, replaying active node, ready to take over and not serving clients. Note: Up to two MDS hold the rank being replayed.
    STATE_STOPPED  =   CEPH_MDS_STATE_STOPPED,        // down, once existed, but no subtrees. empty log.  may not be held by a daemon.

    STATE_CREATING  =  CEPH_MDS_STATE_CREATING,       // up, creating MDS instance (new journal, idalloc..).
    STATE_STARTING  =  CEPH_MDS_STATE_STARTING,       // up, starting prior stopped MDS instance.

    STATE_REPLAY    =  CEPH_MDS_STATE_REPLAY,         // up, starting prior failed instance. scanning journal.
    STATE_RESOLVE   =  CEPH_MDS_STATE_RESOLVE,        // up, disambiguating distributed operations (import, rename, etc.)
    STATE_RECONNECT =  CEPH_MDS_STATE_RECONNECT,      // up, reconnect to clients
    STATE_REJOIN    =  CEPH_MDS_STATE_REJOIN,         // up, replayed journal, rejoining distributed cache
    STATE_CLIENTREPLAY = CEPH_MDS_STATE_CLIENTREPLAY, // up, active
    STATE_ACTIVE =     CEPH_MDS_STATE_ACTIVE,         // up, active
    STATE_STOPPING  =  CEPH_MDS_STATE_STOPPING,       // up, exporting metadata (-> standby or out)
    STATE_DNE       =  CEPH_MDS_STATE_DNE,             // down, rank does not exist

    // State which a daemon may send to MDSMonitor in its beacon
    // to indicate that offline repair is required.  Daemon must stop
    // immediately after indicating this state.
    STATE_DAMAGED   = CEPH_MDS_STATE_DAMAGED,

    // up, exporting metadata because the rank is in MDSMap::draining
    // (-> drained). Like STOPPING, but the rank stays in and comes back
    // later. Rank 0 keeps the root inode: in this state it does all the
    // work of ACTIVE (see state_has_active_role()).
    STATE_DRAINING  = CEPH_MDS_STATE_DRAINING,
    // State which a daemon sends to MDSMonitor in its beacon when it
    // finished draining. The MDSMonitor then moves the rank to
    // MDSMap::drained. The rank stays in, but no daemon holds it. Rank 0
    // keeps its daemon in DRAINING.
    STATE_DRAINED   = CEPH_MDS_STATE_DRAINED

    /*
     * In addition to explicit states, an MDS rank implicitly in state:
     *  - STOPPED if it is not currently associated with an MDS daemon gid but it
     *    is in MDSMap::stopped
     *  - FAILED if it is not currently associated with an MDS daemon gid but it
     *    is in MDSMap::failed
     *  - DRAINED if it is not currently associated with an MDS daemon gid but
     *    it is in MDSMap::drained (a drained rank is also in MDSMap::in)
     *  - DNE if it is not currently associated with an MDS daemon gid and it is
     *    missing from MDSMap::failed, MDSMap::stopped and MDSMap::drained
     */
  } DaemonState;

  typedef enum
  {
    AVAILABLE = 0,
    TRANSIENT_UNAVAILABLE = 1,
    STUCK_UNAVAILABLE = 2

  } availability_t;

  /**
   * Return true if a peer with these features runs Vampire or later.
   * Bit 53 of SERVER_VAMPIRE was ERASURE_CODE_PLUGINS_V3, which peers of
   * Luminous to Nautilus have: test SERVER_OCTOPUS too.
   * The main branch defines SERVER_VAMPIRE before the Vampire release. A
   * development build of an earlier commit of main also passes this test,
   * although it can lack the behavior that a caller tests for.
   * The two masks together test bits 53, 57, 28 and 16. This is the mask
   * of bit 53 in incarnation 4 (CEPH_FEATURE_INCARNATION_4), so the test
   * is equal to a test of a SERVER_VAMPIRE with incarnation 4.
   */
  static bool has_vampire_features(uint64_t features) {
    return HAVE_FEATURE(features, SERVER_OCTOPUS) &&
           HAVE_FEATURE(features, SERVER_VAMPIRE);
  }

  /**
   * Return true if a daemon of rank `r` in state `s` has the role of
   * up:active: it does all the work of up:active. This is up:active, or
   * rank 0 in up:draining. Rank 0 keeps the root inode, so it does not
   * leave when it drains.
   */
  static bool state_has_active_role(DaemonState s, mds_rank_t r) {
    return s == STATE_ACTIVE || (s == STATE_DRAINING && r == 0);
  }

  /**
   * Return true if a daemon of rank `r` in state `s` leaves its rank: it
   * exports its metadata and then stops or is drained. This is
   * up:stopping, or up:draining of a rank other than 0.
   */
  static bool state_is_leaving(DaemonState s, mds_rank_t r) {
    return s == STATE_STOPPING || (s == STATE_DRAINING && r != 0);
  }

  struct mds_info_t {
    enum mds_flags : uint64_t {
      FROZEN = 1 << 0,
    };

    mds_info_t() = default;

    bool laggy() const { return !(laggy_since == utime_t()); }
    void clear_laggy() { laggy_since = utime_t(); }

    bool is_degraded() const {
      return STATE_REPLAY <= state && state <= STATE_CLIENTREPLAY;
    }

    void freeze() { flags |= mds_flags::FROZEN; }
    void unfreeze() { flags &= ~mds_flags::FROZEN; }
    bool is_frozen() const { return flags&mds_flags::FROZEN; }

    const entity_addrvec_t& get_addrs() const {
      return addrs;
    }

    /**
     * Get the state to encode for a peer with the given features. Peers
     * older than Vampire (see has_vampire_features()) see up:draining as
     * up:stopping, and rank 0 in up:draining as up:active.
     */
    DaemonState get_state_for_features(uint64_t features) const;

    /**
     * Return true if the daemon has the role of up:active (see
     * state_has_active_role()).
     */
    bool has_active_role() const {
      return state_has_active_role(state, rank);
    }

    /**
     * Return true if the daemon knows up:draining and can drain its rank.
     */
    bool can_drain() const {
      return has_vampire_features(mds_features);
    }

    /**
     * Return true if the daemon quiesces its metadata in up:stopping. A
     * daemon of an older release in up:stopping resets its quiesce agent,
     * and its inactive responder acknowledges a quiesce without the roots.
     * The leader counts a root that an ack does not list as QUIESCING, so
     * such a member keeps each set in QUIESCING until the timeout. If the
     * MDSMap is degraded, the responder reports each QUIESCING root as
     * failed.
     */
    bool quiesces_when_stopping() const {
      return has_vampire_features(mds_features);
    }

    void encode(ceph::buffer::list& bl, uint64_t features) const {
      if ((features & CEPH_FEATURE_MDSENC) == 0 ) encode_unversioned(bl);
      else encode_versioned(bl, features);
    }
    void decode(ceph::buffer::list::const_iterator& p);
    void dump(ceph::Formatter *f) const;
    void dump(std::ostream&) const;

    // The long form name for use in cluster log messages`
    std::string human_name() const;

    static std::list<mds_info_t> generate_test_instances();

    mds_gid_t global_id = MDS_GID_NONE;
    std::string name;
    mds_rank_t rank = MDS_RANK_NONE;
    int32_t inc = 0;
    MDSMap::DaemonState state = STATE_STANDBY;
    version_t state_seq = 0;
    entity_addrvec_t addrs;
    utime_t laggy_since;
    std::set<mds_rank_t> export_targets;
    fs_cluster_id_t join_fscid = FS_CLUSTER_ID_NONE;
    uint64_t mds_features = 0;
    uint64_t flags = 0;
    CompatSet compat;
  private:
    void encode_versioned(ceph::buffer::list& bl, uint64_t features) const;
    void encode_unversioned(ceph::buffer::list& bl) const;
  };

  friend class MDSMonitor;
  friend class Filesystem;
  friend class FSMap;

  static CompatSet get_compat_set_all();
  static CompatSet get_compat_set_default();
  static CompatSet get_compat_set_base(); // pre v0.20
  static CompatSet get_compat_set_v16_2_4(); // pre-v16.2.5 CompatSet in MDS beacon

  MDSMap() noexcept;
  ~MDSMap() noexcept;

  static MDSMap create_null_mdsmap();

  bool get_inline_data_enabled() const { return inline_data_enabled; }
  void set_inline_data_enabled(bool enabled) { inline_data_enabled = enabled; }

  utime_t get_session_timeout() const {
    return utime_t(session_timeout,0);
  }
  void set_session_timeout(uint32_t t) {
    session_timeout = t;
  }

  utime_t get_session_autoclose() const {
    return utime_t(session_autoclose, 0);
  }
  void set_session_autoclose(uint32_t t) {
    session_autoclose = t;
  }

  uint64_t get_max_filesize() const { return max_file_size; }
  void set_max_filesize(uint64_t m) { max_file_size = m; }

  uint64_t get_max_xattr_size() const { return max_xattr_size; }
  void set_max_xattr_size(uint64_t m) { max_xattr_size = m; }

  void set_min_compat_client(ceph_release_t version);

  void add_required_client_feature(size_t bit) {
    required_client_features.insert(bit);
  }
  void remove_required_client_feature(size_t bit) {
    required_client_features.erase(bit);
  }
  const auto& get_required_client_features() const {
    return required_client_features;
  }
  
  int get_flags() const { return flags; }
  bool test_flag(int f) const { return flags & f; }
  void set_flag(int f) { flags |= f; }
  void clear_flag(int f) { flags &= ~f; }

  std::string_view get_fs_name() const {return fs_name;}
  void set_fs_name(std::string new_fs_name) { fs_name = std::move(new_fs_name); }

  void set_snaps_allowed() {
    set_flag(CEPH_MDSMAP_ALLOW_SNAPS);
    ever_allowed_features |= CEPH_MDSMAP_ALLOW_SNAPS;
    explicitly_allowed_features |= CEPH_MDSMAP_ALLOW_SNAPS;
  }
  void clear_snaps_allowed() { clear_flag(CEPH_MDSMAP_ALLOW_SNAPS); }
  bool allows_snaps() const { return test_flag(CEPH_MDSMAP_ALLOW_SNAPS); }
  bool was_snaps_ever_allowed() const { return ever_allowed_features & CEPH_MDSMAP_ALLOW_SNAPS; }

  void set_standby_replay_allowed() {
    set_flag(CEPH_MDSMAP_ALLOW_STANDBY_REPLAY);
    ever_allowed_features |= CEPH_MDSMAP_ALLOW_STANDBY_REPLAY;
    explicitly_allowed_features |= CEPH_MDSMAP_ALLOW_STANDBY_REPLAY;
  }
  void clear_standby_replay_allowed() { clear_flag(CEPH_MDSMAP_ALLOW_STANDBY_REPLAY); }
  bool allows_standby_replay() const { return test_flag(CEPH_MDSMAP_ALLOW_STANDBY_REPLAY); }
  bool was_standby_replay_ever_allowed() const { return ever_allowed_features & CEPH_MDSMAP_ALLOW_STANDBY_REPLAY; }

  void set_balance_automate() {
    set_flag(CEPH_MDSMAP_BALANCE_AUTOMATE);
    ever_allowed_features |= CEPH_MDSMAP_BALANCE_AUTOMATE;
    explicitly_allowed_features |= CEPH_MDSMAP_BALANCE_AUTOMATE;
  }
  void clear_balance_automate() { clear_flag(CEPH_MDSMAP_BALANCE_AUTOMATE); }
  bool allows_balance_automate() const { return test_flag(CEPH_MDSMAP_BALANCE_AUTOMATE); }
  bool was_balance_automate_ever_allowed() const { return ever_allowed_features & CEPH_MDSMAP_BALANCE_AUTOMATE; }

  void set_multimds_snaps_allowed() {
    set_flag(CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS);
    ever_allowed_features |= CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS;
    explicitly_allowed_features |= CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS;
  }
  void clear_multimds_snaps_allowed() { clear_flag(CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS); }
  bool allows_multimds_snaps() const { return test_flag(CEPH_MDSMAP_ALLOW_MULTIMDS_SNAPS); }
  bool joinable() const { return !test_flag(CEPH_MDSMAP_NOT_JOINABLE); }

  epoch_t get_epoch() const { return epoch; }
  void inc_epoch() { epoch++; }

  bool get_enabled() const { return enabled; }

  const utime_t& get_created() const { return created; }
  void set_created(utime_t ct) { modified = created = ct; }
  const utime_t& get_modified() const { return modified; }
  void set_modified(utime_t mt) { modified = mt; }

  epoch_t get_last_failure() const { return last_failure; }
  epoch_t get_last_failure_osd_epoch() const { return last_failure_osd_epoch; }

  mds_rank_t get_max_mds() const { return max_mds; }
  void set_max_mds(mds_rank_t m) { max_mds = m; }
  void set_old_max_mds() { old_max_mds = max_mds; }
  mds_rank_t get_old_max_mds() const { return old_max_mds; }

  mds_rank_t get_standby_count_wanted(mds_rank_t standby_daemon_count) const {
    ceph_assert(standby_daemon_count >= 0);
    std::set<mds_rank_t> s;
    get_standby_replay_mds_set(s);
    mds_rank_t standbys_avail = (mds_rank_t)s.size()+standby_daemon_count;
    mds_rank_t wanted = std::max(0, standby_count_wanted);
    return wanted > standbys_avail ? wanted - standbys_avail : 0;
  }
  void set_standby_count_wanted(mds_rank_t n) { standby_count_wanted = n; }
  bool get_standby_enable_host_anti_affinity() const { return standby_enable_host_anti_affinity; }
  void set_standby_enable_host_anti_affinity(bool b) { standby_enable_host_anti_affinity = b; }
  bool check_health(mds_rank_t standby_daemon_count);

  const std::string get_balancer() const { return balancer; }
  void set_balancer(std::string val) { balancer.assign(val); }

  const max_mds_bitset_t& get_bal_rank_mask_bitset() const;
  void set_bal_rank_mask(std::string val);
  unsigned get_num_mdss_in_rank_mask_bitset() const { return num_mdss_in_rank_mask_bitset; }
  void update_num_mdss_in_rank_mask_bitset();
  int hex2bin(std::string hex_string, std::string &bin_string, unsigned int max_bits, std::ostream& ss) const;
  std::string get_bal_rank_mask() const { return bal_rank_mask; }

  typedef enum
  {
    BAL_RANK_MASK_TYPE_ANY = 0,
    BAL_RANK_MASK_TYPE_ALL = 1,
    BAL_RANK_MASK_TYPE_NONE = 2,
  } bal_rank_mask_type_t;

  const bool check_special_bal_rank_mask(std::string val, bal_rank_mask_type_t type) const;

  /**
   * Get a rank of `mask` that can take the metadata of a rank that stops or
   * drains: the rank is lower than max_mds, it is up:active, and it is not
   * in the draining set or the drained set. Return `prefer` if it fits.
   * Else return the rank at the index `key` modulo the number of ranks
   * that fit, in the order of the ranks. With `key` 0, this is the lowest
   * rank that fits. Return MDS_RANK_NONE if no rank fits.
   */
  mds_rank_t get_active_import_rank(const max_mds_bitset_t& mask,
                                    mds_rank_t prefer,
                                    uint64_t key = 0) const {
    auto fits = [&](mds_rank_t r) {
      return r >= 0 && r < max_mds && r < MAX_MDS && mask.test(r) &&
             is_active(r) && !is_draining_or_drained(r);
    };
    if (fits(prefer)) {
      return prefer;
    }
    std::vector<mds_rank_t> ranks;
    for (mds_rank_t r = 0; r < max_mds && r < MAX_MDS; ++r) {
      if (fits(r)) {
        ranks.push_back(r);
      }
    }
    if (ranks.empty()) {
      return MDS_RANK_NONE;
    }
    return ranks[key % ranks.size()];
  }

  mds_rank_t get_tableserver() const { return tableserver; }
  mds_rank_t get_root() const { return root; }

  void get_quiesce_db_cluster(mds_gid_t &leader, std::unordered_set<mds_gid_t> &members) const {
    leader = qdb_cluster_leader;
    members = qdb_cluster_members; 
  }

  /**
   * Calculate the quiesce db cluster from the daemons in this map. The
   * members are the daemons in up:active and up:draining, and the daemons
   * in up:stopping that quiesce their metadata (see
   * mds_info_t::quiesces_when_stopping()). The leader is the member with
   * the active role (see state_has_active_role()) and the lowest rank. If
   * no member has the active role, the leader is the member in up:draining
   * or up:stopping with the lowest rank.
   *
   * The result depends only on this map. The monitor does not calculate
   * the cluster again for a map that did not change.
   *
   * @param leader set to MDS_GID_NONE if there is no member
   */
  void calc_quiesce_db_cluster(mds_gid_t &leader, std::unordered_set<mds_gid_t> &members) const;

  mds_gid_t get_quiesce_db_cluster_leader() const {
    return qdb_cluster_leader;
  }

  std::unordered_set<mds_gid_t> const& get_quiesce_db_cluster_members() const
  {
    return qdb_cluster_members;
  }

  bool update_quiesce_db_cluster(mds_gid_t const& leader, std::same_as<std::unordered_set<mds_gid_t>> auto && members) {
    if (leader == qdb_cluster_leader && members == qdb_cluster_members) {
      return false;
    }

    ceph_assert(leader == MDS_GID_NONE || mds_info.contains(leader));
    ceph_assert(std::ranges::all_of(members, [this](auto &m) {return mds_info.contains(m);}));

    qdb_cluster_leader = leader;
    qdb_cluster_members = members;

    return true;
  }

  const std::vector<int64_t> &get_data_pools() const { return data_pools; }
  int64_t get_first_data_pool() const { return *data_pools.begin(); }
  int64_t get_metadata_pool() const { return metadata_pool; }
  bool is_data_pool(int64_t poolid) const noexcept;

  bool pool_in_use(int64_t poolid) const {
    return get_enabled() && (is_data_pool(poolid) || metadata_pool == poolid);
  }

  const auto& get_mds_info() const { return mds_info; }
  const mds_info_t& get_mds_info_gid(mds_gid_t gid) const noexcept;
  const mds_info_t& get_mds_info(mds_rank_t m) const noexcept;
  mds_gid_t find_mds_gid_by_name(std::string_view s) const;

  // counts
  unsigned get_num_in_mds() const {
    return in.size();
  }
  unsigned get_num_up_mds() const {
    return up.size();
  }
  mds_rank_t get_last_in_mds() const {
    auto p = in.rbegin();
    return p == in.rend() ? MDS_RANK_NONE : *p;
  }
  int get_num_failed_mds() const {
    return failed.size();
  }
  /**
   * Get the number of drained ranks with no daemon (see
   * is_drained_down()).
   */
  int get_num_drained_down_mds() const {
    std::set<mds_rank_t> s;
    get_drained_down_mds_set(s);
    return s.size();
  }
  unsigned get_num_standby_replay_mds() const {
    unsigned num = 0;
    for (auto& i : mds_info) {
      if (i.second.state == MDSMap::STATE_STANDBY_REPLAY) {
	++num;
      }
    }
    return num;
  }
  unsigned get_num_mds(int state) const;
  // data pools
  void add_data_pool(int64_t poolid);
  int remove_data_pool(int64_t poolid);

  // sets
  void get_mds_set(std::set<mds_rank_t>& s) const {
    s = in;
  }
  void get_up_mds_set(std::set<mds_rank_t>& s) const;
  void get_active_mds_set(std::set<mds_rank_t>& s) const {
    get_mds_set(s, MDSMap::STATE_ACTIVE);
  }
  /**
   * Get the ranks whose daemon has the active role (see
   * state_has_active_role()): the ranks in up:active, and rank 0 in
   * up:draining.
   */
  void get_active_role_mds_set(std::set<mds_rank_t>& s) const {
    for (const auto& [gid, info] : mds_info) {
      if (info.has_active_role()) {
        s.insert(info.rank);
      }
    }
  }
  void get_standby_replay_mds_set(std::set<mds_rank_t>& s) const {
    get_mds_set(s, MDSMap::STATE_STANDBY_REPLAY);
  }
  void get_failed_mds_set(std::set<mds_rank_t>& s) const {
    s = failed;
  }
  void get_damaged_mds_set(std::set<mds_rank_t>& s) const {
    s = damaged;
  }

  // features
  uint64_t get_up_features() const;

  /**
   * Get MDS ranks which are in but not up.
   */
  void get_down_mds_set(std::set<mds_rank_t> *s) const
  {
    ceph_assert(s != NULL);
    s->insert(failed.begin(), failed.end());
    s->insert(damaged.begin(), damaged.end());
  }

  int get_failed() const {
    if (!failed.empty()) return *failed.begin();
    return -1;
  }
  void get_stopped_mds_set(std::set<mds_rank_t>& s) const {
    s = stopped;
  }
  /**
   * Get the ranks that an operator asked to drain. A rank stays in this
   * set until the drain is cleared, also after it is drained. A rank in
   * this set is also "in".
   */
  void get_draining_mds_set(std::set<mds_rank_t>& s) const {
    s = draining;
  }
  /**
   * Get the ranks that finished draining. A drained rank stays "in". No
   * daemon holds a drained rank other than 0. If the rank is also in the
   * draining set, it is held: no standby takes it. Otherwise a standby
   * starts it again. Rank 0 keeps its daemon in up:draining.
   */
  void get_drained_mds_set(std::set<mds_rank_t>& s) const {
    s = drained;
  }
  /**
   * Get the drained ranks with no daemon (see is_drained_down()).
   */
  void get_drained_down_mds_set(std::set<mds_rank_t>& s) const {
    s.clear();
    for (const auto& r : drained) {
      if (!up.count(r)) {
        s.insert(r);
      }
    }
  }
  /**
   * Get the ranks that must not receive metadata: the union of the
   * draining set and the drained set.
   */
  void get_draining_or_drained_mds_set(std::set<mds_rank_t>& s) const {
    s = draining;
    s.insert(drained.begin(), drained.end());
  }
  void get_recovery_mds_set(std::set<mds_rank_t>& s) const;

  void get_mds_set_lower_bound(std::set<mds_rank_t>& s, DaemonState first) const;
  void get_mds_set(std::set<mds_rank_t>& s, DaemonState state) const;

  void get_health(std::list<std::pair<health_status_t,std::string> >& summary,
		  std::list<std::pair<health_status_t,std::string> > *detail) const;

  void get_health_checks(health_check_map_t *checks) const;

  /**
   * Return indication of whether cluster is available.  This is a
   * heuristic for clients to see if they should bother waiting to talk to
   * MDSs, or whether they should error out at startup/mount.
   *
   * A TRANSIENT_UNAVAILABLE result indicates that the cluster is in a
   * transition state like replaying, or is potentially about the fail over.
   * Clients should wait for an updated map before making a final decision
   * about whether the filesystem is mountable.
   *
   * A STUCK_UNAVAILABLE result indicates that we can't see a way that
   * the cluster is about to recover on its own, so it'll probably require
   * administrator intervention: clients should probably not bother trying
   * to mount.
   */
  availability_t is_cluster_available() const;

  /**
   * Return whether this MDSMap is suitable for resizing based on the state
   * of the ranks.
   */
  bool is_resizeable() const {
    // Rank 0 in up:draining has the active role: it does not leave.
    return !is_degraded() &&
        get_num_mds(CEPH_MDS_STATE_CREATING) == 0 &&
        get_num_mds(CEPH_MDS_STATE_STARTING) == 0 &&
        std::none_of(mds_info.begin(), mds_info.end(), [](const auto& p) {
          return state_is_leaving(p.second.state, p.second.rank);
        });
  }

  // mds states
  bool is_down(mds_rank_t m) const { return up.count(m) == 0; }
  bool is_up(mds_rank_t m) const { return up.count(m); }
  bool is_in(mds_rank_t m) const { return up.count(m) || failed.count(m); }
  bool is_out(mds_rank_t m) const { return !is_in(m); }

  bool is_failed(mds_rank_t m) const   { return failed.count(m); }
  bool is_stopped(mds_rank_t m) const    { return stopped.count(m); }
  /* The rank is in the draining set: the rank drains when it is up, and no
   * standby takes it when it is drained. */
  bool is_drain_requested(mds_rank_t m) const { return draining.count(m); }
  /* The rank is in the drained set. A drained rank other than 0 is in
   * MDSMap::in, but is_in() is false: no daemon holds it and it is not
   * failed. Rank 0 keeps its daemon in up:draining. */
  bool is_drained(mds_rank_t m) const    { return drained.count(m); }
  /* The rank is drained and no daemon holds it. */
  bool is_drained_down(mds_rank_t m) const {
    return drained.count(m) && !up.count(m);
  }
  /**
   * Get the state that the daemon of rank `rank` requests when its cache
   * is empty at the end of up:rejoin (MDSRank::rejoin_done()). The rank
   * finished its drain or its stop before the last failure.
   *
   * Return STATE_DRAINED for a rank other than 0 in the draining set:
   * "fs drain" needs monitors of Vampire or later. Also return
   * STATE_DRAINED for a rank other than 0 that is below max_mds or below
   * the highest rank in "in", if `min_mon_release` is Vampire or later.
   * Else return STATE_STOPPED, as before Vampire.
   * STATE_STOPPED removes the rank from "in", and "in" must have no gap.
   * A monitor older than Vampire does not know STATE_DRAINED.
   */
  DaemonState get_empty_rejoin_state(mds_rank_t rank,
                                     ceph_release_t min_mon_release) const {
    if (rank == 0) {
      return STATE_STOPPED;
    }
    if (is_drain_requested(rank)) {
      return STATE_DRAINED;
    }
    if (min_mon_release >= ceph_release_t::vampire &&
        (rank < max_mds || rank < get_last_in_mds())) {
      return STATE_DRAINED;
    }
    return STATE_STOPPED;
  }
  /**
   * True if the rank must not receive metadata: it drains or it is drained.
   * Subtree pinning and the balancer use this to select target ranks.
   */
  bool is_draining_or_drained(mds_rank_t m) const {
    return is_drain_requested(m) || is_drained(m);
  }
  /**
   * Get the lowest rank of `mask` that is lower than max_mds and that can
   * take metadata: it does not drain and it is not drained. Return
   * MDS_RANK_NONE if no rank fits. The rank does not have to be active:
   * Migrator::export_dir() refuses an export to a rank that is not active.
   */
  mds_rank_t get_lowest_import_rank(const max_mds_bitset_t& mask) const {
    for (mds_rank_t r = 0; r < max_mds && r < MAX_MDS; ++r) {
      if (mask.test(r) && !is_draining_or_drained(r)) {
        return r;
      }
    }
    return MDS_RANK_NONE;
  }

  bool is_dne(mds_rank_t m) const      { return in.count(m) == 0; }
  bool is_dne_gid(mds_gid_t gid) const     { return mds_info.count(gid) == 0; }

  /**
   * Get MDS daemon status by GID
   */
  MDSMap::DaemonState get_state_gid(mds_gid_t gid) const noexcept;

  /**
   * Get MDS rank state if the rank is up, else STATE_NULL
   */
  MDSMap::DaemonState get_state(mds_rank_t m) const noexcept;

  mds_gid_t get_gid(mds_rank_t r) const noexcept;
  const mds_info_t& get_info(mds_rank_t m) const noexcept;
  const mds_info_t& get_info_gid(mds_gid_t gid) const noexcept;

  bool is_boot(mds_rank_t m) const { return get_state(m) == STATE_BOOT; }
  bool is_bootstrapping(mds_rank_t m) const {
    return is_creating(m) || is_starting(m) || is_replay(m);
  }
  bool is_creating(mds_rank_t m) const { return get_state(m) == STATE_CREATING; }
  bool is_starting(mds_rank_t m) const { return get_state(m) == STATE_STARTING; }
  bool is_replay(mds_rank_t m) const   { return get_state(m) == STATE_REPLAY; }
  bool is_resolve(mds_rank_t m) const  { return get_state(m) == STATE_RESOLVE; }
  bool is_reconnect(mds_rank_t m) const { return get_state(m) == STATE_RECONNECT; }
  bool is_rejoin(mds_rank_t m) const   { return get_state(m) == STATE_REJOIN; }
  bool is_clientreplay(mds_rank_t m) const { return get_state(m) == STATE_CLIENTREPLAY; }
  bool is_active(mds_rank_t m) const  { return get_state(m) == STATE_ACTIVE; }
  bool is_stopping(mds_rank_t m) const { return get_state(m) == STATE_STOPPING; }
  bool is_draining(mds_rank_t m) const { return get_state(m) == STATE_DRAINING; }
  bool is_stopping_or_draining(mds_rank_t m) const {
    return is_stopping(m) || is_draining(m);
  }
  /* See state_has_active_role(). */
  bool has_active_role(mds_rank_t m) const {
    return state_has_active_role(get_state(m), m);
  }
  /* See state_is_leaving(). */
  bool is_leaving(mds_rank_t m) const {
    return state_is_leaving(get_state(m), m);
  }
  bool is_active_or_stopping(mds_rank_t m) const {
    return is_active(m) || is_stopping_or_draining(m);
  }
  bool is_clientreplay_or_active_or_stopping(mds_rank_t m) const {
    return is_clientreplay(m) || is_active(m) || is_stopping_or_draining(m);
  }
  /**
   * Return true if a rank can take the metadata of the ranks that drain or
   * stop. Such a rank is up or failed, is not `except`, is below `max_mds`,
   * is not in the draining set or the drained set, and is not damaged. If
   * the rank has a daemon, the daemon is not up:stopping or up:draining. A
   * failed rank and a rank in a recovery state count: they come back.
   */
  bool have_drain_target(mds_rank_t max_mds,
                         mds_rank_t except = MDS_RANK_NONE) const;
  /**
   * Return true if, with the new `max_mds` and the new drain of rank
   * `drain` (or MDS_RANK_NONE), a rank stops above a rank other than 0
   * that drains or is drained. A rank drains if it is in the draining set
   * or if its daemon is in up:draining, also after "fs clear-drain". A
   * rank other than the highest rank in "in" whose daemon is in
   * up:starting also counts: FSMap::erase() makes it drained again if the
   * daemon fails. A rank that stops is in "in", is at or above `max_mds`
   * and is not drained. The monitor refuses a command that makes this
   * true. If `stops` and `drains` are given, add the ranks that stop and
   * the lower ranks that drain or are drained.
   */
  bool stops_above_drain(mds_rank_t max_mds,
                         mds_rank_t drain = MDS_RANK_NONE,
                         std::set<mds_rank_t>* stops = nullptr,
                         std::set<mds_rank_t>* drains = nullptr) const;
  /**
   * Return true if the daemon of rank 0 can report the end of its drain
   * with down:drained (see FSMap::drained()): the daemon is in
   * up:draining, and rank 0 is in the draining set. A report that comes
   * after "fs clear-drain" does not meet this.
   */
  bool can_rank0_report_drained() const;
  /**
   * Return true if the monitor must not accept down:drained from the
   * daemon `info` now: the daemon holds a rank other than 0 in
   * up:draining, and another rank is in up:resolve, up:reconnect or
   * up:rejoin. That rank set its recovery set at the start of resolve, and
   * it waits for each rank of the set in its resolve and rejoin gathers.
   * It removes a rank that leaves only in a later state, so it would wait
   * for a drained rank with no end. The daemon requests down:drained again
   * at each tick, and the monitor accepts it after the recovery.
   *
   * Do not use is_degraded(): a failed rank or a rank in up:replay has no
   * recovery set yet. With no other standby daemon, a hold for a failed
   * rank would also keep the only daemon that can take that rank.
   */
  bool must_hold_drained_report(const mds_info_t& info) const;
  /**
   * True if a rank in this state is up and in: it replays, recovers or
   * serves metadata.
   */
  static bool is_up_and_in_state(DaemonState s) {
    return (STATE_REPLAY <= s && s <= STATE_STOPPING) || s == STATE_DRAINING;
  }

  mds_gid_t get_standby_replay(mds_rank_t r) const;
  bool has_standby_replay(mds_rank_t r) const {
    return get_standby_replay(r) != MDS_GID_NONE;
  }

  bool is_followable(mds_rank_t r) const;
  bool is_laggy_gid(mds_gid_t gid) const;

  // degraded = some recovery in process.  fixes active membership and
  // recovery_set.
  bool is_degraded() const;
  bool is_any_failed() const {
    return !failed.empty();
  }
  bool is_any_damaged() const {
    return !damaged.empty();
  }
  bool is_resolving() const {
    return
      get_num_mds(STATE_RESOLVE) > 0 &&
      get_num_mds(STATE_REPLAY) == 0 &&
      failed.empty() && damaged.empty();
  }
  bool is_rejoining() const {
    // nodes are rejoining cache state
    return 
      get_num_mds(STATE_REJOIN) > 0 &&
      get_num_mds(STATE_REPLAY) == 0 &&
      get_num_mds(STATE_RECONNECT) == 0 &&
      get_num_mds(STATE_RESOLVE) == 0 &&
      failed.empty() && damaged.empty();
  }
  bool is_stopped() const {
    return up.empty();
  }

  /**
   * Get whether a rank is 'up', i.e. has
   * an MDS daemon's entity_inst_t associated
   * with it.
   */
  bool have_inst(mds_rank_t m) const;

  /**
   * Get the MDS daemon entity_inst_t for a rank
   * known to be up.
   */
  entity_addrvec_t get_addrs(mds_rank_t m) const;

  mds_rank_t get_rank_gid(mds_gid_t gid) const;

  /**
   * Get MDS rank incarnation if the rank is up, else -1
   */
  mds_gid_t get_incarnation(mds_rank_t m) const;
  int get_inc_gid(mds_gid_t gid) const;
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  void decode(ceph::buffer::list::const_iterator& p);
  void decode(const ceph::buffer::list& bl) {
    auto p = bl.cbegin();
    decode(p);
  }
  void sanitize(const std::function<bool(int64_t pool)>& pool_exists);

  void print(std::ostream& out) const;
  void print_summary(ceph::Formatter *f, std::ostream *out) const;
  void print_flags(std::ostream& out) const;

  void dump(ceph::Formatter *f) const;
  void dump_flags_state(Formatter *f) const;
  static std::list<MDSMap> generate_test_instances();

  /**
   * Return true if a daemon of rank `rank` can go from `prev` to `next`.
   */
  static bool state_transition_valid(DaemonState prev, DaemonState next,
                                     mds_rank_t rank);
  /**
   * Return true if the monitor accepts a beacon of a daemon of rank `rank`
   * that requests the change from `prev` to `next`. Only
   * FSMap::clear_drain() moves rank 0 from up:draining to up:active: a
   * beacon cannot request this change.
   */
  static bool beacon_transition_valid(DaemonState prev, DaemonState next,
                                      mds_rank_t rank);

  CompatSet compat;
protected:
  // base map
  epoch_t epoch = 0;
  bool enabled = false;
  std::string fs_name = MDS_FS_NAME_DEFAULT;
  uint32_t flags = CEPH_MDSMAP_DEFAULTS; // flags
  epoch_t last_failure = 0;  // mds epoch of last failure
  epoch_t last_failure_osd_epoch = 0; // osd epoch of last failure; any mds entering replay needs
                                  // at least this osdmap to ensure the blocklist propagates.
  utime_t created;
  utime_t modified;

  mds_rank_t tableserver = 0;   // which MDS has snaptable
  mds_rank_t root = 0;          // which MDS has root directory
  std::unordered_set<mds_gid_t> qdb_cluster_members;
  mds_gid_t qdb_cluster_leader = MDS_GID_NONE;

  __u32 session_timeout = 60;
  __u32 session_autoclose = 300;
  uint64_t max_file_size = 1ULL<<40; /* 1TB */

  uint64_t max_xattr_size = MDS_MAX_XATTR_SIZE;

  feature_bitset_t required_client_features;

  std::vector<int64_t> data_pools;  // file data pools available to clients (via an ioctl).  first is the default.
  int64_t cas_pool = -1;            // where CAS objects go
  int64_t metadata_pool = -1;       // where fs metadata objects go

  /*
   * in: the set of logical mds #'s that define the cluster.  this is the set
   *     of mds's the metadata may be distributed over.
   * up: map from logical mds #'s to the addrs filling those roles.
   * failed: subset of @in that are failed.
   * stopped: set of nodes that have been initialized, but are not active.
   *
   *    @up + @failed = @in.  @in * @stopped = {}.
   */

  mds_rank_t max_mds = 1; /* The maximum number of active MDSes. Also, the maximum rank. */
  mds_rank_t old_max_mds = 0; /* Value to restore when MDS cluster is marked up */
  mds_rank_t standby_count_wanted = -1;
  bool standby_enable_host_anti_affinity = true;
  std::string balancer;    /* The name/version of the mantle balancer (i.e. the rados obj name) */

  std::string bal_rank_mask = "-1";
  max_mds_bitset_t bal_rank_mask_bitset;
  uint32_t num_mdss_in_rank_mask_bitset;

  std::set<mds_rank_t> in;              // currently defined cluster

  // which ranks are failed, stopped, damaged (i.e. not held by a daemon)
  std::set<mds_rank_t> failed, stopped, damaged;
  // ranks that an operator asked to drain (subset of "in"), until the
  // drain is cleared
  std::set<mds_rank_t> draining;
  // ranks that finished draining (subset of "in"; disjoint from "failed",
  // "damaged" and "stopped"; disjoint from "up" but for rank 0, whose
  // daemon stays in up:draining)
  std::set<mds_rank_t> drained;
  std::map<mds_rank_t, mds_gid_t> up;        // who is in those roles
  std::map<mds_gid_t, mds_info_t> mds_info;

  uint8_t ever_allowed_features = 0; //< bitmap of features the cluster has allowed
  uint8_t explicitly_allowed_features = 0; //< bitmap of features explicitly enabled

  bool inline_data_enabled = false;

private:
  static const std::map<int, std::string> flag_display;
};
WRITE_CLASS_ENCODER_FEATURES(MDSMap::mds_info_t)
WRITE_CLASS_ENCODER_FEATURES(MDSMap)

inline std::ostream& operator<<(std::ostream &out, const MDSMap &m) {
  m.print_summary(NULL, &out);
  return out;
}

inline std::ostream& operator<<(std::ostream& o, const MDSMap::mds_info_t& info) {
  info.dump(o);
  return o;
}
#endif
