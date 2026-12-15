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

#ifndef MON_TSOMAP_H_
#define MON_TSOMAP_H_

#include <algorithm>
#include <cstdint>
#include <map>
#include <string>

#include "common/Formatter.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "include/types.h"

struct TSOMember {
  std::string member_id;
  uint64_t instance_id = 0;
  std::string addr;
  bool eligible = true;
  uint64_t last_seen_ms = 0;
  std::string owner_entity;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(member_id, bl);
    encode(instance_id, bl);
    encode(addr, bl);
    encode(eligible, bl);
    encode(last_seen_ms, bl);
    encode(owner_entity, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(1, p);
    decode(member_id, p);
    decode(instance_id, p);
    decode(addr, p);
    decode(eligible, p);
    decode(last_seen_ms, p);
    decode(owner_entity, p);
    DECODE_FINISH(p);
  }

  void dump(ceph::Formatter* f) const {
    f->dump_string("member_id", member_id);
    f->dump_unsigned("instance_id", instance_id);
    f->dump_string("addr", addr);
    f->dump_bool("eligible", eligible);
    f->dump_unsigned("last_seen_ms", last_seen_ms);
    if (!owner_entity.empty()) {
      f->dump_string("owner_entity", owner_entity);
    }
  }
};
WRITE_CLASS_ENCODER(TSOMember)

struct TSODomainState {
  uint64_t epoch = 0;
  std::string active_id;
  uint64_t active_instance_id = 0;
  std::string active_addr;

  // Strictly disjoint hybrid TSO window [base_ts, upper_ts): (physical_ms << 18 | logical)
  uint64_t base_ts = 0;
  uint64_t upper_ts = 0;
  uint64_t saved_upper_ts = 0;

  // Strictly disjoint monotonic sequence window [seq_base, seq_upper) (e.g. Corfu/zlog)
  uint64_t seq_base = 0;
  uint64_t seq_upper = 0;
  uint64_t saved_seq_upper = 1;

  // Default 3000 ms (2400 ms local safe_ttl): a dead active is replaced after
  // about two TTLs (grace + quarantine). A monitor election does not interrupt
  // a healthy active (every monitor answers keepalives from its applied map),
  // so the TTL need not cover one.
  uint64_t lease_ttl_ms = 3000;
  // Lease TTL granted to the currently active epoch; effective expiry fence never shrinks
  // below this value while active_id remains leader for this epoch.
  uint64_t active_lease_ttl_ms = 0;
  uint64_t window_ms = 30000;
  // Matches the 7.86B hybrid TSO span of window_ms=30000 so high-rate alloc_seq
  // stays at ~1 MON commit per 20-30 s (tunable down to 1000 via `ceph tso config`).
  uint64_t seq_window = 10000000000ULL;
  uint64_t failover_count = 0;
  uint64_t mon_grants = 0;
  // Non-zero when lease-safe two-phase drain is requested for the current epoch.
  // MON withholds lease renewals and promotes a standby only upon leader yield or lease expiry.
  uint64_t draining_epoch = 0;

  std::map<std::string, TSOMember> members;

  // Authentication of the wire protocol (see doc/dev/tso.rst). auth_key is the
  // domain key K_d (32 random bytes, empty if the domain has none: a domain
  // decoded from an encoding without it); auth_prev_key the one it replaced
  // (empty at first), which daemons keep accepting until the next rotation.
  // The keys are never dumped: dump() shows auth_required and auth_key_id, and
  // only the reply to `tso beacon` carries the keys (dump_keys()).
  bool auth_required = false;
  uint64_t auth_key_id = 0;
  std::string auth_key;
  uint64_t auth_prev_key_id = 0;
  std::string auth_prev_key;

  // Majority lease (see doc/dev/tso.rst and src/tso/lease.h). qwait_ms: how
  // long the active of this epoch waits, after its first YES majority,
  // before it serves (committed with each promotion: the leases of earlier
  // epochs may not have run out). quarantine_done: the active reported that
  // its quarantine is over (a successor then waits only this epoch's TTL).
  uint64_t qwait_ms = 0;
  bool quarantine_done = false;

  uint64_t effective_active_lease_ttl_ms() const {
    return std::max(lease_ttl_ms, active_lease_ttl_ms);
  }

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(3, 1, bl);
    encode(epoch, bl);
    encode(active_id, bl);
    encode(active_instance_id, bl);
    encode(active_addr, bl);
    encode(base_ts, bl);
    encode(upper_ts, bl);
    encode(saved_upper_ts, bl);
    encode(seq_base, bl);
    encode(seq_upper, bl);
    encode(saved_seq_upper, bl);
    encode(lease_ttl_ms, bl);
    encode(active_lease_ttl_ms, bl);
    encode(window_ms, bl);
    encode(seq_window, bl);
    encode(failover_count, bl);
    encode(mon_grants, bl);
    encode(draining_epoch, bl);
    encode(members, bl);
    // v2
    encode(auth_required, bl);
    encode(auth_key_id, bl);
    encode(auth_key, bl);
    encode(auth_prev_key_id, bl);
    encode(auth_prev_key, bl);
    // v3
    encode(qwait_ms, bl);
    encode(quarantine_done, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(3, p);
    decode(epoch, p);
    decode(active_id, p);
    decode(active_instance_id, p);
    decode(active_addr, p);
    decode(base_ts, p);
    decode(upper_ts, p);
    decode(saved_upper_ts, p);
    decode(seq_base, p);
    decode(seq_upper, p);
    decode(saved_seq_upper, p);
    decode(lease_ttl_ms, p);
    decode(active_lease_ttl_ms, p);
    decode(window_ms, p);
    decode(seq_window, p);
    decode(failover_count, p);
    decode(mon_grants, p);
    decode(draining_epoch, p);
    decode(members, p);
    if (struct_v >= 2) {
      decode(auth_required, p);
      decode(auth_key_id, p);
      decode(auth_key, p);
      decode(auth_prev_key_id, p);
      decode(auth_prev_key, p);
    } else {
      // Domains from before authentication: no key, not required.
      auth_required = false;
      auth_key_id = 0;
      auth_key.clear();
      auth_prev_key_id = 0;
      auth_prev_key.clear();
    }
    if (struct_v >= 3) {
      decode(qwait_ms, p);
      decode(quarantine_done, p);
    } else {
      // From the leader-held lease: the active may hold its lease for one
      // TTL, and nothing says that it waited for an older one.
      qwait_ms = effective_active_lease_ttl_ms();
      quarantine_done = false;
    }
    DECODE_FINISH(p);
  }

  // The domain keys, in hex: for the reply to `tso beacon` only.
  void dump_keys(ceph::Formatter* f) const;

  void dump(ceph::Formatter* f, const std::string& domain_name) const {
    f->dump_string("domain", domain_name);
    f->dump_unsigned("epoch", epoch);
    f->dump_string("active_id", active_id);
    f->dump_unsigned("active_instance_id", active_instance_id);
    f->dump_string("active_addr", active_addr);
    f->dump_unsigned("base_ts", base_ts);
    f->dump_unsigned("upper_ts", upper_ts);
    f->dump_unsigned("saved_upper_ts", saved_upper_ts);
    f->dump_unsigned("seq_base", seq_base);
    f->dump_unsigned("seq_upper", seq_upper);
    f->dump_unsigned("saved_seq_upper", saved_seq_upper);
    f->dump_unsigned("lease_ttl_ms", lease_ttl_ms);
    f->dump_unsigned("active_lease_ttl_ms", active_lease_ttl_ms);
    f->dump_unsigned("window_ms", window_ms);
    f->dump_unsigned("seq_window", seq_window);
    f->dump_unsigned("failover_count", failover_count);
    f->dump_unsigned("mon_grants", mon_grants);
    f->dump_unsigned("draining_epoch", draining_epoch);
    f->dump_bool("draining", draining_epoch > 0 && draining_epoch == epoch);
    f->dump_bool("auth_required", auth_required);
    f->dump_unsigned("auth_key_id", auth_key_id);
    f->dump_unsigned("qwait_ms", qwait_ms);
    f->dump_bool("quarantine_done", quarantine_done);
    f->open_array_section("standbys");
    for (const auto& [id, m] : members) {
      if (id == active_id) {
        continue;
      }
      f->open_object_section("standby");
      m.dump(f);
      f->close_section();
    }
    f->close_section();
    f->open_array_section("members");
    for (const auto& [id, m] : members) {
      f->open_object_section("member");
      m.dump(f);
      f->close_section();
    }
    f->close_section();
  }
};
WRITE_CLASS_ENCODER(TSODomainState)

inline void TSODomainState::dump_keys(ceph::Formatter* f) const {
  static const char digits[] = "0123456789abcdef";
  auto hex = [](const std::string& k) {
    std::string s(k.size() * 2, '0');
    for (size_t i = 0; i < k.size(); ++i) {
      const auto b = static_cast<unsigned char>(k[i]);
      s[2 * i] = digits[b >> 4];
      s[2 * i + 1] = digits[b & 0xF];
    }
    return s;
  };
  if (!auth_key.empty()) {
    f->dump_string("auth_key", hex(auth_key));
  }
  if (!auth_prev_key.empty()) {
    f->dump_unsigned("auth_prev_key_id", auth_prev_key_id);
    f->dump_string("auth_prev_key", hex(auth_prev_key));
  }
}

// What `ceph tso rm` keeps of a domain: the marks that a later domain of the
// same name has to start above. Timestamps and sequence numbers that were
// handed out stay in use (in stored data, in other processes) after the
// domain is gone, and clients remember the last epoch they saw, so a domain
// that is removed and created again must not go back on any of the three.
struct TSORemovedDomain {
  uint64_t epoch = 0;
  uint64_t saved_upper_ts = 0;
  uint64_t saved_seq_upper = 1;
  uint64_t removed_ms = 0;  // wall clock at removal, for the operator only
  // The quarantine the first active of a domain created again under this
  // name has to wait: the last active of the removed one may still hold its
  // lease (successor_qwait() of its last epoch).
  uint64_t qwait_ms = 0;

  // Unknown for marks kept before the majority lease: the largest TTL.
  static constexpr uint64_t kUnknownQwaitMs = 120000;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(epoch, bl);
    encode(saved_upper_ts, bl);
    encode(saved_seq_upper, bl);
    encode(removed_ms, bl);
    encode(qwait_ms, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(2, p);
    decode(epoch, p);
    decode(saved_upper_ts, p);
    decode(saved_seq_upper, p);
    decode(removed_ms, p);
    if (struct_v >= 2) {
      decode(qwait_ms, p);
    } else {
      qwait_ms = kUnknownQwaitMs;
    }
    DECODE_FINISH(p);
  }

  void dump(ceph::Formatter* f) const {
    f->dump_unsigned("epoch", epoch);
    f->dump_unsigned("saved_upper_ts", saved_upper_ts);
    f->dump_unsigned("saved_seq_upper", saved_seq_upper);
    f->dump_unsigned("removed_ms", removed_ms);
    f->dump_unsigned("qwait_ms", qwait_ms);
  }
};
WRITE_CLASS_ENCODER(TSORemovedDomain)

struct TSOMap {
  epoch_t map_epoch = 0;
  std::map<std::string, TSODomainState> domains;
  // Removed domains whose marks are kept (see TSORemovedDomain). A name is in
  // at most one of the two maps.
  std::map<std::string, TSORemovedDomain> removed;

  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(map_epoch, bl);
    encode(domains, bl);
    encode(removed, bl);
    ENCODE_FINISH(bl);
  }

  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(2, p);
    decode(map_epoch, p);
    decode(domains, p);
    if (struct_v >= 2) {
      decode(removed, p);
    } else {
      removed.clear();
    }
    DECODE_FINISH(p);
  }

  void dump(ceph::Formatter* f) const {
    f->dump_unsigned("map_epoch", map_epoch);
    f->open_object_section("domains");
    for (const auto& [domain_name, d] : domains) {
      f->open_object_section(domain_name.c_str());
      d.dump(f, domain_name);
      f->close_section();
    }
    f->close_section();
    f->open_array_section("removed");
    for (const auto& [domain_name, r] : removed) {
      f->open_object_section("removed_domain");
      f->dump_string("domain", domain_name);
      r.dump(f);
      f->close_section();
    }
    f->close_section();
  }
};
WRITE_CLASS_ENCODER(TSOMap)

#endif /* MON_TSOMAP_H_ */
