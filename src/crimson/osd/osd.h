// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/timer.hh>

#include "common/debug_level_guard.h"
#include "crimson/common/logclient.h"
#include "crimson/common/type_helpers.h"
#include "crimson/common/auth_handler.h"
#include "crimson/common/gated.h"
#include "crimson/admin/admin_socket.h"
#include "crimson/common/simple_lru.h"
#include "crimson/mgr/client.h"
#include "crimson/net/Dispatcher.h"
#include "crimson/osd/osdmap_service.h"
#include "crimson/osd/pg_shard_manager.h"
#include "crimson/osd/osdmap_gate.h"
#include "crimson/osd/pg_map.h"
#include "crimson/osd/osd_operations/peering_event.h"
#include "crimson/osd/state.h"

#include "messages/MOSDOp.h"
#include "osd/PeeringState.h"
#include "osd/osd_types.h"
#include "osd/osd_perf_counters.h"
#include "osd/PGPeeringEvent.h"

class MCommand;
class MMonGetPurgedSnapsReply;
class MOSDMap;
class MOSDPGPCT;
class MOSDRepOpReply;
class MOSDRepOp;
class MOSDScrub2;
class OSDMeta;
class Heartbeat;

namespace ceph::os {
  class Transaction;
}

namespace crimson::mon {
  class Client;
}

namespace crimson::net {
  class Messenger;
}

namespace crimson::os {
  class FuturizedStore;
}

namespace crimson::osd {
class PG;

class OSD final : public crimson::net::Dispatcher,
		  private crimson::common::AuthHandler,
		  private crimson::mgr::WithStats,
		  public md_config_obs_t {
  const int whoami;
  const uint32_t nonce;
  std::optional<bool> is_rotational;
  seastar::abort_source& abort_source;
  seastar::timer<seastar::lowres_clock> beacon_timer;
  // talk with osd
  crimson::net::MessengerRef cluster_msgr;
  // talk with client/mon/mgr
  crimson::net::MessengerRef public_msgr;

  // HB Messengers
  crimson::net::MessengerRef hb_front_msgr;
  crimson::net::MessengerRef hb_back_msgr;

  std::unique_ptr<crimson::mon::Client> monc;
  std::unique_ptr<crimson::mgr::Client> mgrc;

  // TODO: use a wrapper for ObjectStore
  crimson::os::FuturizedStore& store;

  /// _first_ epoch we were marked up (after this process started)
  epoch_t boot_epoch = 0;
  //< epoch we last did a bind to new ip:ports
  epoch_t bind_epoch = 0;
  //< since when there is no more pending pg creates from mon
  epoch_t last_pg_create_epoch = 0;

  seastar::shared_mutex handle_osd_map_lock;

  OSDSuperblock superblock;

  // Dispatcher methods
  std::optional<seastar::future<>> ms_dispatch(crimson::net::ConnectionRef, MessageRef) final;
  void ms_handle_reset(crimson::net::ConnectionRef conn, bool is_replace) final;
  void ms_handle_remote_reset(crimson::net::ConnectionRef conn) final;
  void ms_handle_shard_change(
    crimson::net::ConnectionRef conn,
    seastar::shard_id new_shard,
    bool is_accept_or_connect) final;

  std::optional<seastar::future<>> do_ms_dispatch(crimson::net::ConnectionRef, MessageRef);
  seastar::future<> dispatch_on_home_core(
    core_id_t home_core,
    OSDConnectionPriv::dispatch_ordering_t::seq_t seq,
    crimson::net::ConnectionRef conn,
    MessageRef m);
  seastar::future<> dispatch_in_order(
    OSDConnectionPriv::dispatch_ordering_t::seq_t seq,
    crimson::net::ConnectionRef conn,
    MessageRef m);

  // mgr::WithStats methods
  // pg statistics including osd ones
  epoch_t min_last_epoch_clean = 0;
  // which pgs were scanned for min_lec
  std::vector<pg_t> min_last_epoch_clean_pgs;
  void update_stats();

  // Fullness state, as classic's OSDService::s_names. It is computed on
  // every tick from the store's statfs and from its shards' local full
  // limits, and reported to the monitor (MOSDFull). The monitor then marks
  // this OSD nearfull/backfillfull/full, and marks the pools it serves full.
  enum class full_state_t {
    none,
    nearfull,
    backfillfull,
    full,
    failsafe,
  };
  /// the state last derived by check_full_status()
  full_state_t full_state = full_state_t::none;

  /// the name of 'state', for logging
  static std::string_view full_state_name(full_state_t state);

  /**
   * Derive the fullness state from the store's usage, as classic's
   * OSDService::recalc_full_state() does.
   *
   * The thresholds are the osdmap's nearfull, backfillfull and full ratios,
   * and osd_failsafe_full_ratio (read by get_failsafe_full_ratio(), as the
   * store's local full limit is). As in classic, the osdmap ratios take
   * precedence: no threshold is lower than the one before it, and the
   * failsafe ratio is raised to the full ratio if that is higher.
   *
   * \param ratio the used fraction of the whole store (all its shards)
   * \param any_shard_full true if any store shard is past its local full
   *   limit, at which it rejects writes. The state is then 'failsafe',
   *   whatever 'ratio' is.
   */
  full_state_t calc_full_state(double ratio, bool any_shard_full) const;

  /**
   * Called on every tick with the store's statfs: recompute full_state,
   * log the changes (a cluster log error when failsafe engages or
   * disengages), and tell the monitor if its record of this OSD differs
   * (send_full_update()).
   *
   * Does nothing before the OSD has an osdmap.
   */
  seastar::future<> check_full_status(store_statfs_t st);

  /**
   * Send the monitor an MOSDFull with the flag that matches full_state
   * (CEPH_OSD_FULL for full and failsafe, CEPH_OSD_BACKFILLFULL,
   * CEPH_OSD_NEARFULL, or none), if the osdmap holds a different one for
   * this OSD. As classic's OSD::send_full_update(), with the comparison of
   * OSDService::need_fullness_update().
   *
   * Only an active (up) OSD sends it. It is sent again on every tick until
   * the osdmap shows the new state.
   */
  seastar::future<> send_full_update();

  void check_debug_levels();
  seastar::future<MessageURef> get_stats() final;

  // AuthHandler methods
  void handle_authentication(const EntityName& name,
			     const AuthCapsInfo& caps) final;

  seastar::sharded<PGShardMapping> pg_to_shard_mappings;
  seastar::sharded<OSDSingletonState> osd_singleton_state;
  seastar::sharded<OSDState> osd_states;
  seastar::sharded<ShardServices> shard_services;

  OSDMapService::cached_map_t osdmap;

  crimson::osd::PGShardManager pg_shard_manager;

  std::unique_ptr<Heartbeat> heartbeat;
  seastar::timer<seastar::lowres_clock> tick_timer;
  uint_fast16_t trim_queue_length_countdown = 0;
  /// caching the total snap trim queue length across all PGs,
  /// updated periodically by the tick_timer
  uint64_t snap_trim_queue_total = 0;

  /// the epochs (start, last] asked of the monitor by the pending
  /// purged-snaps request, and when it was (last) sent
  struct purged_snaps_request_t {
    epoch_t start = 0;
    epoch_t last = 0;
    seastar::lowres_clock::time_point sent;
  };
  std::optional<purged_snaps_request_t> purged_snaps_request;
  bool purged_snaps_scrub_running = false;
  /// held by the purged snaps scrub. Closed (i.e. waited for) before the
  /// PGs are stopped - unlike 'gate', which stop() only waits for after
  /// the PGs are stopped.
  seastar::gate purged_snaps_scrub_gate;

  DebugLevelGuard debug_level_guard;

  seastar::timer<seastar::lowres_clock> stats_timer;
  std::vector<ShardServices::shard_stats_t> shard_stats;
  // collect per-shard stats and log reactor utilization; a member coroutine
  // so its captures (this) live in the frame, since it runs as a detached
  // gated task a capturing lambda coroutine would dangle (see report_osd_stats).
  seastar::future<> report_osd_stats();

  std::vector<std::string> get_tracked_keys() const noexcept final;
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string> &changed) final;

  // admin-socket
  seastar::lw_shared_ptr<crimson::admin::AdminSocket> asok;

public:
  OSD(int id, uint32_t nonce,
      seastar::abort_source& abort_source,
      crimson::os::FuturizedStore& store,
      crimson::net::MessengerRef cluster_msgr,
      crimson::net::MessengerRef client_msgr,
      crimson::net::MessengerRef hb_front_msgr,
      crimson::net::MessengerRef hb_back_msgr);
  ~OSD() final;

  auto &get_pg_shard_manager() {
    return pg_shard_manager;
  }

  seastar::future<> open_meta_coll();
  static seastar::future<OSDMeta> open_or_create_meta_coll(
    crimson::os::FuturizedStore &store
  );
  static seastar::future<> mkfs(
    crimson::os::FuturizedStore &store,
    unsigned whoami,
    uuid_d osd_uuid,
    uuid_d cluster_fsid,
    std::string osdspec_affinity);

  seastar::future<> start();
  seastar::future<> stop();

  void dump_status(Formatter*) const;
  void print(std::ostream&) const;

  /// @return the seq id of the pg stats being sent
  seastar::future<uint64_t> send_pg_stats();

  /// fetch the newest osdmap from the mon, and wait until it is
  /// applied by all PGs
  /// @return the epoch of that map
  seastar::future<epoch_t> wait_for_latest_osdmap();

  auto &get_shard_services() {
    return shard_services.local();
  }

private:
  static seastar::future<> _write_superblock(
    crimson::os::FuturizedStore &store,
    OSDMeta meta,
    OSDSuperblock superblock);
  static seastar::future<> _write_key_meta(
    crimson::os::FuturizedStore &store
  );
  seastar::future<> start_boot();
  seastar::future<> start_cluster_lanes(uint64_t osd_required);
  seastar::future<> _preboot(version_t oldest_osdmap, version_t newest_osdmap);
  seastar::future<> _send_boot();
  seastar::future<> _add_me_to_crush();
  seastar::future<> _add_device_class();

  seastar::future<> osdmap_subscribe(version_t epoch, bool force_request);

  seastar::future<> start_asok_admin();

  void write_superblock(ceph::os::Transaction& t);
  seastar::future<> read_superblock();

  seastar::future<> handle_osd_map(Ref<MOSDMap> m);
  seastar::future<> _handle_osd_map(Ref<MOSDMap> m);
  seastar::future<> handle_pg_create(crimson::net::ConnectionRef conn,
                                     Ref<MOSDPGCreate2> m);
  seastar::future<> handle_osd_op(crimson::net::ConnectionRef conn,
                                  Ref<MOSDOp> m);
  seastar::future<> handle_rep_op(crimson::net::ConnectionRef conn,
                                  Ref<MOSDRepOp> m);
  seastar::future<> handle_rep_op_reply(crimson::net::ConnectionRef conn,
                                        Ref<MOSDRepOpReply> m);
  seastar::future<> handle_peering_op(crimson::net::ConnectionRef conn,
                                      Ref<MOSDPeeringOp> m);
  seastar::future<> handle_pg_remove(crimson::net::ConnectionRef conn,
				     Ref<MOSDPGRemove> m);
  seastar::future<> handle_recovery_subreq(crimson::net::ConnectionRef conn,
                                           Ref<MOSDFastDispatchOp> m);
  seastar::future<> handle_scrub_command(crimson::net::ConnectionRef conn,
					 Ref<MOSDScrub2> m);
  seastar::future<> handle_scrub_message(crimson::net::ConnectionRef conn,
					 Ref<MOSDFastDispatchOp> m);
  seastar::future<> handle_mark_me_down(crimson::net::ConnectionRef conn,
                                        Ref<MOSDMarkMeDown> m);

  seastar::future<> committed_osd_maps(epoch_t first,
                                       epoch_t last,
                                       Ref<MOSDMap> m);

  seastar::future<> check_osdmap_features();

  seastar::future<> handle_command(crimson::net::ConnectionRef conn,
                                   Ref<MCommand> m);
  seastar::future<> handle_update_log_missing(crimson::net::ConnectionRef conn,
                                              Ref<MOSDPGUpdateLogMissing> m);
  seastar::future<> handle_update_log_missing_reply(
    crimson::net::ConnectionRef conn,
    Ref<MOSDPGUpdateLogMissingReply> m);
  seastar::future<> handle_pg_pct(
    crimson::net::ConnectionRef conn,
    Ref<MOSDPGPCT> m);
  template <class MessageRefT>
  seastar::future<> handle_some_ec_messages(
    crimson::net::ConnectionRef conn,
    MessageRefT&& m);

  std::vector<DaemonHealthMetric> get_health_metrics();

  seastar::future<> set_perf_queries(const ConfigPayload &config_payload);
  seastar::future<MetricPayload> get_perf_reports();
private:
  crimson::common::gate_per_shard gate;

  ceph_release_t last_require_osd_release{ceph_release_t::unknown};

  // shared_promise so got_stop_ack() can check available() and stay
  // idempotent: both handle_mark_me_down and committed_osd_maps may
  // fire in the PRESTOP window.
  seastar::shared_promise<> stop_acked;
  void got_stop_ack(const char* from);
  seastar::future<> prepare_to_stop();
  bool should_restart() const;
  seastar::future<> restart();
  seastar::future<> shutdown();
  seastar::future<> update_heartbeat_peers();
  friend class PGAdvanceMap;

  // --- purged snaps (see osd/purged_snaps.h)

  /// add to 't' the update of the purged_snaps rows with 'new_purged'
  /// (the first update creates the purged_snaps object).
  /// handle_osd_map_lock must be held until 't' is committed.
  seastar::future<> record_purged_snaps(
    ceph::os::Transaction& t,
    const ceph::osd::purged_snaps::by_epoch_t& new_purged);

  /// called on every tick: if the purged snaps of some epochs are not
  /// recorded (superblock.purged_snaps_last is behind the current epoch),
  /// ask the monitor for them. A request that is not answered in time is
  /// re-sent. Note that booting does not wait for this.
  void maybe_get_purged_snaps();
  /// ask the monitor for the purged snaps of the epochs not yet recorded
  seastar::future<> get_purged_snaps();
  seastar::future<> handle_get_purged_snaps_reply(
    Ref<MMonGetPurgedSnapsReply> m);

  /// called on every tick: scrub the purged snaps once per scrub interval
  void maybe_scrub_purged_snaps();

public:
  seastar::future<> send_beacon();
  /// find the clones still mapped to purged snaps (in all PGs), and
  /// requeue those snaps for trimming
  seastar::future<> scrub_purged_snaps();
  /// forget which purged snaps were recorded: they are all fetched
  /// again from the monitor (see maybe_get_purged_snaps())
  seastar::future<> reset_purged_snaps_last();
  seastar::future<double> run_bench(int64_t count,
    int64_t bsize,
    int64_t osize,
    int64_t onum);

private:
  LogClient log_client;
  LogChannelRef clog;
};

inline std::ostream& operator<<(std::ostream& out, const OSD& osd) {
  osd.print(out);
  return out;
}

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::OSD> : fmt::ostream_formatter {};
#endif
