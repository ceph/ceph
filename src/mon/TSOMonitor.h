// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef MON_TSOMONITOR_H_
#define MON_TSOMONITOR_H_

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <tuple>

#include "common/ceph_time.h"
#include "mon/PaxosService.h"
#include "mon/TSOMap.h"

/*
 * Generic MON-dictated Timestamp Oracle (TSO) & Sequence Lease Coordinator.
 *
 * Elects one active sequencer per domain and persists strictly disjoint
 * hybrid TSO [base_ts, upper_ts) and monotonic sequence [seq_base, seq_upper)
 * windows across the MON quorum via steady-state MON 2PC quorum commits
 * (OP_BEGIN / OP_ACCEPT / OP_COMMIT). Pure liveness heartbeats update
 * leader-only monotonic timestamps in RAM with zero MON commits.
 */
class TSOMonitor : public PaxosService {
  TSOMap map;
  TSOMap pending_map;

  // Monotonic last-beacon timestamps keyed by (domain, member_id, instance_id);
  // leader-only RAM state so a duplicate/restarted instance_id can never renew
  // a previous instance's lease.
  struct BeaconKey {
    std::string domain;
    std::string member_id;
    uint64_t instance_id = 0;

    bool operator<(const BeaconKey& o) const {
      return std::tie(domain, member_id, instance_id) <
             std::tie(o.domain, o.member_id, o.instance_id);
    }
  };
  std::map<BeaconKey, ceph::coarse_mono_clock::time_point> last_beacon;
  ceph::coarse_mono_clock::time_point last_beacon_check;

  // Until this moment a monitor that has just been elected treats every
  // active member as heard from, and refuses `tso fail`: the leader it
  // replaces may still have been renewing their leases. See on_restart().
  ceph::coarse_mono_clock::time_point takeover_grace_until;

public:
  TSOMonitor(Monitor &mn, Paxos &p, const std::string& service_name)
    : PaxosService(mn, p, service_name) {}
  ~TSOMonitor() override {}

  void init() override;
  void on_active() override;
  void on_shutdown() override;
  void on_restart() override;

  bool should_create_initial() const override;
  // Intentionally empty: PaxosService invokes _create_pending() before create_initial().
  void create_initial() override {}
  void create_pending() override;
  void encode_pending(MonitorDBStore::TransactionRef t) override;
  void encode_full(MonitorDBStore::TransactionRef t) override {}
  bool should_stash_full() override { return false; }
  void get_store_prefixes(std::set<std::string>& s) const override;
  void update_from_paxos(bool *need_bootstrap) override;
  version_t get_trim_to() const override;

  bool preprocess_query(MonOpRequestRef op) override;
  bool prepare_update(MonOpRequestRef op) override;

  bool preprocess_command(MonOpRequestRef op);
  bool prepare_command(MonOpRequestRef op);

  void tick() override;

  const TSOMap& get_map() const { return map; }

  // with_keys: also the domain keys (the reply to `tso beacon` only).
  void format_domain_reply(const std::string& domain,
                           const std::string& format,
                           bool mon_committed,
                           ceph::buffer::list& out,
                           bool with_keys = false) const;

private:
  static uint64_t now_wall_ms();
  void synchronize_last_beacon();
  bool leader_quorum_confirmed(ceph::coarse_mono_clock::time_point now) const;
  TSODomainState& get_or_create_domain(const std::string& domain);
  static void rotate_domain_key(TSODomainState& d);
  bool preprocess_client_key(MonOpRequestRef op, const cmdmap_t& cmdmap);
  bool is_member_live(const std::string& domain,
                      const std::string& member_id,
                      uint64_t instance_id,
                      uint64_t lease_ttl_ms,
                      ceph::coarse_mono_clock::time_point now) const;
  bool grant_fresh_window(TSODomainState& d,
                          const TSOMember& winner,
                          bool count_failover);
  bool extend_active_window(TSODomainState& d, bool extend_ts, bool extend_seq);
  bool elect_standby(const std::string& domain,
                     TSODomainState& d,
                     const std::string& exclude_member_id,
                     ceph::coarse_mono_clock::time_point now,
                     bool count_failover);
  bool check_domain_timeouts(const std::string& domain,
                             ceph::coarse_mono_clock::time_point now);
  bool check_all_timeouts(ceph::coarse_mono_clock::time_point now);

  // Health of the domains in `m`, a function of the map alone (see the
  // comment at its definition).
  static void get_tso_health(const TSOMap& m, uint64_t standby_count_wanted,
                             health_check_map_t* checks);
  bool health_changed() const;
};

#endif /* MON_TSOMONITOR_H_ */
