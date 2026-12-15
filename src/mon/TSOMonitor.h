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
#include "tso/lease.h"

class Context;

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

  // Per domain: when this monitor last answered YES to a `tso keepalive` of
  // the domain's active that reported a valid lease. Kept by every monitor
  // (not only the leader) and across elections, so that a newly elected
  // leader already knows; the leader promotes a standby once the active has
  // been silent for mon_tso_keepalive_grace_ms. Milliseconds of
  // coarse_mono_clock.
  std::map<std::string, rados::tso::lease::ActiveLiveness> active_heard;
  ceph::coarse_mono_clock::time_point last_stall_check;
  // The leader's check of the actives' silence, more often than tick(),
  // armed only while some domain has an active; and when it is due (a check
  // that runs late was not listening for that long, see lease_check()).
  Context* lease_check_event = nullptr;
  ceph::coarse_mono_clock::time_point lease_check_due;
  // This monitor process has been in a quorum with Paxos active (on_active())
  // at least once: until then it answers every keepalive NO, since its
  // applied state may be older than one it answered from before.
  bool been_in_quorum = false;
  // The election epoch in which this monitor last became leader, and when:
  // a new leader waits min(grace, ttl / 2) before it declares an active dead.
  epoch_t leader_election_epoch = 0;
  ceph::coarse_mono_clock::time_point leader_since;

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

  // `tso keepalive` (a tell command, answered under the monitor lock from
  // the applied map whether or not this monitor is in quorum).
  int handle_keepalive(const cmdmap_t& cmdmap, ceph::Formatter* f, std::ostream& err);
  // A keepalive (or a beacon) of the domain's current active that reports a
  // valid lease, seen by this monitor now.
  void note_active_heard(const std::string& domain, const std::string& member_id,
                         uint64_t instance_id, uint64_t epoch);

  // with_keys: also the domain keys (the reply to `tso beacon` only).
  void format_domain_reply(const std::string& domain,
                           const std::string& format,
                           bool mon_committed,
                           ceph::buffer::list& out,
                           bool with_keys = false) const;

private:
  static uint64_t now_wall_ms();
  static uint64_t mono_ms(ceph::coarse_mono_clock::time_point t);
  static rados::tso::lease::DomainView view_of(const TSODomainState* d);
  uint64_t keepalive_grace_ms(const TSODomainState& d) const;
  bool any_active() const;
  void schedule_lease_check();
  void lease_check();
  void check_monitor_stall(ceph::coarse_mono_clock::time_point now);
  void synchronize_last_beacon();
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
                          bool count_failover,
                          uint64_t qwait_ms);
  bool extend_active_window(TSODomainState& d, bool extend_ts, bool extend_seq);
  bool elect_standby(const std::string& domain,
                     TSODomainState& d,
                     const std::string& exclude_member_id,
                     ceph::coarse_mono_clock::time_point now,
                     bool count_failover,
                     uint64_t qwait_ms);
  // check_active: also declare a silent active dead (only lease_check()
  // does, which discounts the time it could not listen).
  bool check_domain_timeouts(const std::string& domain,
                             ceph::coarse_mono_clock::time_point now,
                             bool check_active = false);
  bool check_all_timeouts(ceph::coarse_mono_clock::time_point now,
                          bool check_active = false);

  // Health of the domains in `m`, a function of the map alone (see the
  // comment at its definition).
  static void get_tso_health(const TSOMap& m, uint64_t standby_count_wanted,
                             health_check_map_t* checks);
  bool health_changed() const;
};

#endif /* MON_TSOMONITOR_H_ */
