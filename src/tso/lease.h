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

#ifndef CEPH_TSO_LEASE_H
#define CEPH_TSO_LEASE_H

// The majority lease of the active ceph-tso daemon, as pure logic: no I/O, no
// clock of its own (every instant is a parameter, in milliseconds of the
// caller's clock: CLOCK_BOOTTIME in the daemon, the monitor's monotonic clock
// in the monitor). Used by ceph-tso (DaemonLease), by ceph-mon (the YES/NO
// answer, the leader's qwait and liveness) and by the unit tests.
//
// The protocol is the one checked in src/tso/model (README, section
// "Majority-lease proposal"); R1..R7 below are its rules:
//
//  R1  the active sends `tso keepalive` to every monitor of the monmap it
//      holds, each one carrying (epoch, instance, monmap epoch);
//  R2  a monitor answers YES iff its *applied* TSO map has epoch > 0, exactly
//      that epoch, member and instance as the active, and its applied monmap
//      epoch equals the request's; every answer carries the applied state;
//  R3  per monitor the daemon keeps the latest SEND time of a keepalive
//      answered YES for exactly its (epoch, instance, monmap epoch); deadline
//      = (m-th most recent of those, m = majority of its monmap) + TTL;
//      adopting a newer monmap clears that set but keeps the deadline as a
//      floor; adopting a newer epoch clears everything;
//  R5  the active of epoch E may serve from (the latest receive time among
//      the YES answers that first formed a majority) + qwait(E);
//      qwait(E+1) = quarantine_done(E) ? ttl(E) : max(ttl(E), qwait(E));
//      0 for the first epoch;
//  R6  a yield (sent after the yielder fenced itself) lets the successor skip
//      the quarantine iff it names the current epoch and instance and (it
//      carries `done` or qwait(E) == 0); any other accepted yield ends the
//      term with the full qwait; reports for an epoch or instance that is
//      not current are otherwise ignored.
//
// A monitor says YES only once it has been in a quorum with Paxos active
// since its process started: until then its applied state may be older than
// one it already answered from (a store emptied and synced from a lagging
// peer; model variant B6).

#include <algorithm>
#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace rados::tso::lease {

// What a monitor's applied TSO map says about one domain.
struct DomainView {
  bool present = false;            // false: the monitor has no such domain (or no map)
  uint64_t epoch = 0;
  std::string active_id;
  uint64_t active_instance_id = 0;
  uint64_t ttl_ms = 0;             // TTL of the epoch (active_lease_ttl_ms; only grows)
  uint64_t qwait_ms = 0;           // quarantine of the epoch's active
  bool quarantine_done = false;    // the epoch's active reported its quarantine over
  bool draining = false;           // `tso fail`: the active is to fence and yield
};

struct KeepaliveRequest {
  std::string member_id;
  uint64_t instance_id = 0;
  uint64_t epoch = 0;
  uint64_t monmap_epoch = 0;
};

// ---------------------------------------------------------------- monitor

// R2. `applied` and `applied_monmap_epoch` must come from one snapshot taken
// under the monitor lock, from the applied map (never the pending one).
// `been_in_quorum`: this monitor process has been in a quorum with Paxos
// active at least once (TSOMonitor::on_active()). Returns why the answer is
// NO, or nullptr for YES.
inline const char* keepalive_no_reason(const DomainView& applied, uint64_t applied_monmap_epoch,
                                       const KeepaliveRequest& req, bool been_in_quorum) {
  if (!been_in_quorum) {
    return "not_in_quorum_yet";
  }
  if (!applied.present || applied.epoch == 0) {
    return "no_domain";
  }
  if (applied.epoch != req.epoch) {
    return "epoch";
  }
  if (applied.active_id.empty() || applied.active_id != req.member_id ||
      applied.active_instance_id != req.instance_id) {
    return "not_active";
  }
  if (applied_monmap_epoch != req.monmap_epoch) {
    return "monmap_epoch";
  }
  return nullptr;
}

inline bool monitor_says_yes(const DomainView& applied, uint64_t applied_monmap_epoch,
                             const KeepaliveRequest& req, bool been_in_quorum) {
  return keepalive_no_reason(applied, applied_monmap_epoch, req, been_in_quorum) == nullptr;
}

// Monitor side: drop the per-domain state of domains that no longer exist.
template <class V, class Exists>
void prune_absent(std::map<std::string, V>& m, Exists exists) {
  for (auto it = m.begin(); it != m.end();) {
    if (exists(it->first)) {
      ++it;
    } else {
      it = m.erase(it);
    }
  }
}

// The monitor's applied TSO map moves only forward (model variant B6 is the
// opposite: a restarted monitor answering from an older state). The
// monitor loads a stored version only if it is newer than the one applied.
inline bool applied_version_may_advance(uint64_t applied_version, uint64_t stored_version) {
  return stored_version > applied_version;
}

// ----------------------------------------------------------------- leader

// R5: the quarantine the leader commits with the epoch that replaces `cur`
// (a failure, `tso fail` without a yield, or a promotion after the active
// was cleared). `cur.epoch == 0`: there never was an active, nothing to wait
// for.
inline uint64_t successor_qwait(const DomainView& cur) {
  if (cur.epoch == 0) {
    return 0;
  }
  return cur.quarantine_done ? cur.ttl_ms : std::max(cur.ttl_ms, cur.qwait_ms);
}

// R6: whether a report (`quarantine_done`, `yield`) names the current epoch
// and its active instance. Anything else is ignored.
inline bool report_is_current(const DomainView& cur, const std::string& member_id,
                              uint64_t instance_id, uint64_t epoch) {
  return cur.epoch > 0 && epoch == cur.epoch && !cur.active_id.empty() &&
         member_id == cur.active_id && instance_id == cur.active_instance_id;
}

// R6: the quarantine of the successor promoted on an accepted yield (one
// from the active instance; `yield_epoch` is the epoch it names). The
// yielder has fenced itself; it had nothing left to wait out iff the yield
// names the current epoch and instance and its own quarantine was over
// (`done`) or it never had one. Any other yield (a stale one, delivered
// again after the same instance was made active in a later epoch) ends the
// term like a failure.
inline uint64_t successor_qwait_after_yield(const DomainView& cur, const std::string& member_id,
                                            uint64_t instance_id, uint64_t yield_epoch,
                                            bool yield_done) {
  if (report_is_current(cur, member_id, instance_id, yield_epoch) &&
      (yield_done || cur.qwait_ms == 0)) {
    return 0;
  }
  return successor_qwait(cur);
}

// Leader (in fact every monitor: each records the keepalives it answers, so
// that a newly elected leader already knows): when it last heard from the
// active of a domain that it holds a valid lease. The active is declared
// dead after `grace_ms` without such a keepalive. An active it has never
// heard from counts as heard at the first look (a monitor that has just
// started, or an epoch that has just been committed).
class ActiveLiveness {
 public:
  // A keepalive this monitor answered YES and that reported a valid lease.
  void heard(uint64_t epoch, const std::string& member_id, uint64_t instance_id,
             uint64_t now_ms) {
    if (!same(epoch, member_id, instance_id)) {
      set(epoch, member_id, instance_id);
    }
    last_ms_ = std::max(last_ms_, now_ms);
  }

  // Milliseconds since the active of `epoch` was last heard from (0 the
  // first time this is asked about that active).
  uint64_t silence_ms(uint64_t epoch, const std::string& member_id, uint64_t instance_id,
                      uint64_t now_ms) {
    if (!same(epoch, member_id, instance_id)) {
      set(epoch, member_id, instance_id);
      last_ms_ = now_ms;
    }
    return now_ms > last_ms_ ? now_ms - last_ms_ : 0;
  }

  bool expired(uint64_t epoch, const std::string& member_id, uint64_t instance_id,
               uint64_t grace_ms, uint64_t now_ms) {
    return silence_ms(epoch, member_id, instance_id, now_ms) >= grace_ms;
  }

  // The monitor itself was stalled: what it did not hear says nothing.
  void restart_from(uint64_t now_ms) {
    if (known_) {
      last_ms_ = std::max(last_ms_, now_ms);
    }
  }

  // The monitor could not have heard the active for `ms` (a check that ran
  // `ms` late: the timer and the keepalive handler both wait for the
  // monitor lock, so keepalives may be queued behind this check). That time
  // does not count as silence.
  void not_listening(uint64_t ms) {
    if (known_) {
      last_ms_ += ms;
    }
  }

  // When the active of `epoch` was last heard from, if it was.
  std::optional<uint64_t> last_heard(uint64_t epoch, const std::string& member_id,
                                     uint64_t instance_id) const {
    if (!same(epoch, member_id, instance_id)) {
      return std::nullopt;
    }
    return last_ms_;
  }

  // When the active is expected to have been silent for `grace_ms` (to
  // schedule the next check), if it is known.
  std::optional<uint64_t> expiry(uint64_t grace_ms) const {
    if (!known_) {
      return std::nullopt;
    }
    return last_ms_ + grace_ms;
  }

 private:
  bool same(uint64_t epoch, const std::string& member_id, uint64_t instance_id) const {
    return known_ && epoch_ == epoch && member_ == member_id && instance_ == instance_id;
  }
  void set(uint64_t epoch, const std::string& member_id, uint64_t instance_id) {
    known_ = true;
    epoch_ = epoch;
    member_ = member_id;
    instance_ = instance_id;
    last_ms_ = 0;
  }
  bool known_ = false;
  uint64_t epoch_ = 0;
  std::string member_;
  uint64_t instance_ = 0;
  uint64_t last_ms_ = 0;
};

// A monitor that has just become leader may not have been reachable by the
// active before, whatever its own record says: it declares an active dead
// only once it has led for min(grace, ttl / 2) and the active has been
// silent for the grace.
inline uint64_t new_leader_wait_ms(uint64_t grace_ms, uint64_t ttl_ms) {
  return std::min(grace_ms, ttl_ms / 2);
}

inline bool leader_declares_dead(uint64_t silence_ms, uint64_t grace_ms, uint64_t ttl_ms,
                                 uint64_t leading_for_ms) {
  return silence_ms >= grace_ms && leading_for_ms >= new_leader_wait_ms(grace_ms, ttl_ms);
}

// ----------------------------------------------------------------- daemon

// Answers about the domain (address, whether authentication is required)
// are taken only from the newest TSO map version seen: a lagging monitor's
// answer of the same epoch may say otherwise.
class NewestMap {
 public:
  // True if `map_version` is at least the newest seen (and it becomes so).
  bool advance(uint64_t map_version) {
    if (map_version < newest_) {
      return false;
    }
    newest_ = map_version;
    return true;
  }
  uint64_t newest() const { return newest_; }

 private:
  uint64_t newest_ = 0;
};

// A keepalive answer counts only if it names the monitor it was sent to.
inline bool answer_names_monitor(const std::string& asked, const std::string& named) {
  return !named.empty() && named == asked;
}

// The part of the TTL the active uses: the rest is a margin against the
// daemon's clock running slower than the monitors' (and the successor waits
// the full TTL). The same margin the leader-held lease used.
inline uint64_t safe_ttl_ms(uint64_t ttl_ms) {
  const uint64_t margin = std::max<uint64_t>(200, ttl_ms / 5);
  return ttl_ms > margin ? ttl_ms - margin : ttl_ms / 2;
}

// One answer to a keepalive (or, with `keepalive == false`, a beacon reply
// through the leader: it carries a monitor's applied state but no YES).
struct Answer {
  bool keepalive = true;
  std::string mon;                 // the monitor that answered
  uint64_t send_ms = 0;            // when the keepalive left (sampled before sending)
  uint64_t recv_ms = 0;            // when the answer arrived
  KeepaliveRequest req;            // what the keepalive carried
  bool yes = false;
  uint64_t monmap_epoch = 0;       // the monitor's applied monmap (0: not given)
  std::vector<std::string> mon_members;
  DomainView st;                   // the monitor's applied domain state
};

// What an answer (or a clock tick) changed, for the caller to act on.
struct Effect {
  bool monmap_adopted = false;     // poll every monitor of the new monmap at once
  bool epoch_adopted = false;
  bool became_active = false;      // epoch_adopted and we are its active
  bool left_active = false;        // we were active and no longer are (fence now)
  bool deferred_epoch = false;     // a newer epoch seen while our lease is valid
  bool drain = false;              // our epoch is draining: fence, then yield
  bool majority_completed = false; // this answer completed the first YES majority

  Effect& operator|=(const Effect& o) {
    monmap_adopted |= o.monmap_adopted;
    epoch_adopted |= o.epoch_adopted;
    became_active |= o.became_active;
    left_active |= o.left_active;
    deferred_epoch |= o.deferred_epoch;
    drain |= o.drain;
    majority_completed |= o.majority_completed;
    return *this;
  }
};

// The daemon's lease state: R1 (whom to ask), R3, R5 (quarantine), step-down.
// Not thread safe; the daemon guards it with a mutex.
class DaemonLease {
 public:
  DaemonLease(std::string member_id, uint64_t instance_id, bool step_down)
      : member_id_(std::move(member_id)), instance_id_(instance_id), step_down_(step_down) {}

  // ---- inputs

  // A monmap (epoch, member names) from a keepalive answer or the initial
  // `mon dump`. Older or equal epochs are ignored.
  Effect observe_monmap(uint64_t monmap_epoch, const std::vector<std::string>& names) {
    Effect e;
    if (monmap_epoch <= monmap_epoch_) {
      return e;
    }
    // R3 with the deadline floor: the deadline computed with the old member
    // set stays a valid bound; YESes of two monmaps never count together.
    if (active_ && !fenced_) {
      if (auto dl = deadline()) {
        floor_ms_ = std::max(floor_ms_.value_or(0), *dl);
      }
    }
    monmap_epoch_ = monmap_epoch;
    members_ = std::set<std::string>(names.begin(), names.end());
    yes_send_.clear();
    yes_recv_.clear();
    e.monmap_adopted = true;
    return e;
  }

  // A monitor's applied domain state, received at `now_ms`.
  Effect observe_map(const DomainView& st, uint64_t now_ms) {
    Effect e;
    if (!st.present) {
      return e;
    }
    if (st.epoch > epoch_) {
      if (!step_down_ && lease_valid(now_ms)) {
        // Keep serving our epoch until our own deadline (step-down disabled).
        if (!deferred_ || deferred_->epoch < st.epoch) {
          deferred_ = st;
        }
        e.deferred_epoch = true;
        return e;
      }
      return adopt_epoch(st);
    }
    if (st.epoch == epoch_ && active_) {
      if (st.active_id == member_id_ && st.active_instance_id == instance_id_) {
        ttl_ms_ = std::max(ttl_ms_, st.ttl_ms);  // the TTL of an epoch only grows
        if (st.draining && !fenced_) {
          e.drain = true;
        }
      } else if (step_down_ && !fenced_) {
        // The leader cleared us without a successor (same epoch).
        fenced_ = true;
        e.left_active = true;
      }
    }
    return e;
  }

  // One keepalive answer: monmap first, then the map, then the YES (the
  // order of the model; an answer may carry a newer monmap and a newer
  // epoch at once).
  Effect on_answer(const Answer& a) {
    Effect e;
    if (a.monmap_epoch > 0) {
      e |= observe_monmap(a.monmap_epoch, a.mon_members);
    }
    e |= observe_map(a.st, a.recv_ms);
    if (!a.keepalive || !a.yes) {
      return e;
    }
    // R3: only YESes for exactly our (epoch, instance, monmap epoch), from a
    // member of that monmap.
    if (!active_ || fenced_ || a.req.epoch != epoch_ || a.req.instance_id != instance_id_ ||
        a.req.member_id != member_id_ || a.req.monmap_epoch != monmap_epoch_ ||
        members_.count(a.mon) == 0) {
      return e;
    }
    auto [it, inserted] = yes_send_.try_emplace(a.mon, a.send_ms);
    if (!inserted) {
      it->second = std::max(it->second, a.send_ms);
    }
    auto [rit, rinserted] = yes_recv_.try_emplace(a.mon, a.recv_ms);
    if (!rinserted) {
      rit->second = std::max(rit->second, a.recv_ms);
    }
    if (!majority_at_ && yes_send_.size() >= need()) {
      // R5: the quarantine counts from the latest receive time among the
      // YESes that form this first majority, whatever order the answers
      // were handed to us in (one poller thread per monitor: the call order
      // need not be the receive order). A monitor whose answer arrived
      // later may have applied the epoch later.
      uint64_t latest = 0;
      for (const auto& [mon, t] : yes_recv_) {
        latest = std::max(latest, t);
      }
      majority_at_ = latest;
      e.majority_completed = true;
    }
    return e;
  }

  // The clock moved: adopt an epoch deferred while our lease was valid.
  Effect tick(uint64_t now_ms) {
    if (deferred_ && !lease_valid(now_ms)) {
      DomainView st = *deferred_;
      deferred_.reset();
      return adopt_epoch(st);
    }
    return {};
  }

  // Drain or stop: serve nothing more in this epoch.
  void fence() { fenced_ = true; }

  // The daemon is stopping: fenced for good, also in any epoch adopted
  // later (an answer handled while stop() runs must not unfence it).
  void shutdown() {
    stopped_ = true;
    fenced_ = true;
  }
  bool stopped() const { return stopped_; }

  // ---- queries

  // R3 (+ floor), with the active-side margin. nullopt: no lease at all.
  std::optional<uint64_t> deadline() const {
    std::optional<uint64_t> dl;
    const size_t m = need();
    if (m > 0 && yes_send_.size() >= m) {
      std::vector<uint64_t> v;
      v.reserve(yes_send_.size());
      for (const auto& [mon, t] : yes_send_) {
        v.push_back(t);
      }
      std::sort(v.begin(), v.end(), std::greater<uint64_t>());
      dl = v[m - 1] + safe_ttl_ms(ttl_ms_);
    }
    if (floor_ms_ && (!dl || *floor_ms_ > *dl)) {
      dl = floor_ms_;
    }
    return dl;
  }

  std::optional<uint64_t> quarantine_end() const {
    if (!majority_at_) {
      return std::nullopt;
    }
    return *majority_at_ + qwait_ms_;
  }

  bool quarantine_done(uint64_t now_ms) const {
    auto q = quarantine_end();
    return q && now_ms >= *q;
  }

  // The active may issue at `now_ms` (the check is repeated by the serving
  // threads against the published deadline, atomically with issuing).
  bool lease_valid(uint64_t now_ms) const {
    if (!active_ || fenced_ || !quarantine_done(now_ms)) {
      return false;
    }
    auto dl = deadline();
    return dl && now_ms < *dl;
  }

  // What the keepalive reports to the monitors as "I hold a valid lease":
  // a YES majority whose deadline has not passed (also during the
  // quarantine, which the leader must not mistake for a dead active).
  bool holds_majority(uint64_t now_ms) const {
    if (!active_ || fenced_) {
      return false;
    }
    auto dl = deadline();
    return dl && now_ms < *dl;
  }

  // R1: an active (fenced or not, until it adopts a newer epoch) keeps
  // asking: its answers are also how it learns of a successor.
  bool wants_keepalives() const { return active_; }

  size_t need() const { return members_.empty() ? 0 : members_.size() / 2 + 1; }
  size_t yes_count() const { return yes_send_.size(); }
  const std::map<std::string, uint64_t>& yes_send() const { return yes_send_; }
  const std::set<std::string>& members() const { return members_; }
  uint64_t monmap_epoch() const { return monmap_epoch_; }
  uint64_t epoch() const { return epoch_; }
  bool active() const { return active_; }
  bool fenced() const { return fenced_; }
  uint64_t ttl_ms() const { return ttl_ms_; }
  uint64_t qwait_ms() const { return qwait_ms_; }
  std::optional<uint64_t> floor_ms() const { return floor_ms_; }
  std::optional<uint64_t> deferred_epoch() const {
    return deferred_ ? std::optional<uint64_t>(deferred_->epoch) : std::nullopt;
  }
  const std::string& member_id() const { return member_id_; }
  uint64_t instance_id() const { return instance_id_; }

  KeepaliveRequest request() const {
    return KeepaliveRequest{member_id_, instance_id_, epoch_, monmap_epoch_};
  }

 private:
  Effect adopt_epoch(const DomainView& st) {
    Effect e;
    const bool was_active = active_ && !fenced_;
    epoch_ = st.epoch;
    yes_send_.clear();
    yes_recv_.clear();
    floor_ms_.reset();  // a floor never outlives its epoch
    majority_at_.reset();
    fenced_ = stopped_;
    if (deferred_ && deferred_->epoch <= st.epoch) {
      deferred_.reset();
    }
    active_ = (st.active_id == member_id_ && st.active_instance_id == instance_id_);
    // Only the TTL and qwait committed for the epoch: never a local value.
    ttl_ms_ = active_ ? st.ttl_ms : 0;
    qwait_ms_ = active_ ? st.qwait_ms : 0;
    e.epoch_adopted = true;
    e.became_active = active_;
    e.left_active = was_active;
    if (active_ && st.draining) {
      e.drain = true;
    }
    return e;
  }

  const std::string member_id_;
  const uint64_t instance_id_;
  const bool step_down_;

  uint64_t monmap_epoch_ = 0;
  std::set<std::string> members_;

  uint64_t epoch_ = 0;
  bool active_ = false;
  bool fenced_ = false;
  uint64_t ttl_ms_ = 0;
  uint64_t qwait_ms_ = 0;
  bool stopped_ = false;
  std::map<std::string, uint64_t> yes_send_;   // monitor -> latest YES'd send time
  std::map<std::string, uint64_t> yes_recv_;   // monitor -> latest receive time of a YES
  std::optional<uint64_t> majority_at_;
  std::optional<uint64_t> floor_ms_;
  std::optional<DomainView> deferred_;
};

}  // namespace rados::tso::lease

#endif  // CEPH_TSO_LEASE_H
