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

#include "mon/TSOMonitor.h"

#include <algorithm>
#include <chrono>
#include <limits>
#include <sstream>

#include "auth/Crypto.h"
#include "common/Formatter.h"
#include "common/cmdparse.h"
#include "common/debug.h"
#include "messages/MMonCommand.h"
#include "mon/MonMap.h"
#include "mon/Monitor.h"
#include "mon/Paxos.h"
#include "mon/Session.h"
#include "tso/auth.h"

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, this)

static std::ostream& _prefix(std::ostream* _dout,
                             const Monitor& mon,
                             const TSOMonitor* tmon) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
                << "(" << mon.get_state_name() << ").tso ";
}

namespace {

// Upper bounds preventing unbounded TSOMap growth from `profile tso` callers.
constexpr size_t kMaxTsoDomains = 256;
constexpr size_t kMaxNameLen = 128;
constexpr size_t kMaxAddrLen = 256;
constexpr int64_t kMaxSeqWindow = 1000000000000LL;

// A new name is refused once the map remembers kMaxTsoDomains of them. The
// marks kept for removed domains count: they stay until `tso rm --purge`. A
// name that is only coming back replaces its own record and always fits.
bool domain_limit_reached(const TSOMap& m, const std::string& new_domain) {
  return m.removed.count(new_domain) == 0 &&
         m.domains.size() + m.removed.size() >= kMaxTsoDomains;
}

std::string domain_limit_message(const TSOMap& m) {
  std::string msg = "maximum TSO domain limit (" + std::to_string(kMaxTsoDomains) + ") reached";
  if (!m.removed.empty()) {
    msg += ": " + std::to_string(m.domains.size()) + " domains and the marks of " +
           std::to_string(m.removed.size()) +
           " removed ones (listed by `ceph tso status`; `ceph tso rm <domain> --purge` forgets one)";
  }
  return msg;
}

class C_TSOReply : public Context {
  TSOMonitor* tmon;
  MonOpRequestRef op;
  std::string domain;
  std::string format;
  std::string msg;
  uint64_t fail_target_epoch;
  bool include_data;
  bool include_keys;

public:
  C_TSOReply(TSOMonitor* t,
             MonOpRequestRef o,
             std::string d,
             std::string f,
             std::string m,
             uint64_t fail_ep = 0,
             bool data = true,
             bool keys = false)
      : tmon(t),
        op(std::move(o)),
        domain(std::move(d)),
        format(std::move(f)),
        msg(std::move(m)),
        fail_target_epoch(fail_ep),
        include_data(data),
        include_keys(keys) {}

  void finish(int r) override {
    if (r == -ECANCELED) {
      return;
    }
    if (r == -EAGAIN) {
      if (fail_target_epoch > 0) {
        // Prevent double-failover if a prior tso fail committed just as MON leadership changed.
        auto dit = tmon->get_map().domains.find(domain);
        if (dit != tmon->get_map().domains.end() &&
            (dit->second.epoch != fail_target_epoch ||
             dit->second.draining_epoch == fail_target_epoch ||
             dit->second.active_id.empty())) {
          ceph::buffer::list odata;
          if (include_data) {
            tmon->format_domain_reply(domain, format, /*mon_committed=*/true, odata,
                                      include_keys);
          }
          tmon->mon.reply_command(op, 0, msg, odata, tmon->get_last_committed());
          return;
        }
      }
      tmon->dispatch(op);
      return;
    }
    ceph::buffer::list odata;
    if (r == 0 && include_data) {
      tmon->format_domain_reply(domain, format, /*mon_committed=*/true, odata, include_keys);
    }
    tmon->mon.reply_command(op, r, msg, odata, tmon->get_last_committed());
  }
};

} // anonymous namespace

uint64_t TSOMonitor::now_wall_ms() {
  using namespace std::chrono;
  return static_cast<uint64_t>(
      duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

void TSOMonitor::init() {
  dout(10) << __func__ << dendl;
  last_beacon_check = ceph::coarse_mono_clock::now();
}

bool TSOMonitor::should_create_initial() const {
  return mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_TSO);
}

void TSOMonitor::on_active() {
  if (mon.is_leader() && is_writeable() && get_last_committed() == 0 &&
      should_create_initial()) {
    dout(5) << __func__ << " FEATURE_TSO enabled across quorum; initializing version 1" << dendl;
    create_initial();
    propose_pending();
  }
}

void TSOMonitor::get_store_prefixes(std::set<std::string>& s) const {
  if (get_last_committed() > 0 ||
      mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_TSO)) {
    s.insert(service_name);
  }
}

void TSOMonitor::on_shutdown() {
  dout(10) << __func__ << dendl;
}

void TSOMonitor::on_restart() {
  dout(10) << __func__ << dendl;
  last_beacon.clear();
  last_beacon_check = ceph::coarse_mono_clock::now();
  synchronize_last_beacon();

  // This runs every time the election epoch moves: when this monitor starts
  // or joins an election and, last, when it declares victory
  // (ElectionLogic::declare_victory() bumps the epoch, which resets every
  // service through Monitor::join_election(), just before win_election()).
  // So for a new leader the period below starts when it wins.
  //
  // The monitor that led the previous quorum may not know yet that it has been
  // replaced: leader_quorum_confirmed() lets it answer keepalives from memory
  // until the last lease or value that its whole quorum answered is mon_lease
  // old. Any quorum that elects a new leader contains a member of that quorum,
  // which sent its last answer before it joined the election; so the old
  // leader answers no keepalive that was sent mon_lease or more after we won.
  // A daemon serves for up to its lease TTL after sending the last keepalive
  // that was answered. So an active member cannot be declared dead as soon as
  // the new leader has not heard from it for one TTL: check_domain_timeouts()
  // counts the TTL from the end of this grace period at the earliest, and
  // `tso fail` is refused until then. mon_clock_drift_allowed stands in for
  // the difference in rate between the old leader's clock and ours.
  if (mon.monmap->size() > 1) {
    const double grace = g_conf()->mon_lease + g_conf()->mon_clock_drift_allowed;
    takeover_grace_until = last_beacon_check + ceph::make_timespan(grace);
    dout(10) << __func__ << " active members keep their lease for " << grace
             << "s (takeover grace) plus their TTL" << dendl;
  } else {
    takeover_grace_until = ceph::coarse_mono_clock::zero();
  }
}

// Whether this leader may renew a lease on its own word, without a commit.
//
// Paxos lets a leader go on reading its own state after it has lost its peers:
// it renews its own lease and only steps down when a lease_ack or accept
// timeout fires, 10 s and more after the last contact with default settings.
// A keepalive answered in that state lets the daemon serve for another lease
// TTL, while the other monitors may already have elected a leader that is
// about to promote a standby. So answer from memory only while the whole
// quorum is known to have followed us within the last mon_lease (each member
// acknowledged, by name, a lease sent since then, or accepted a value sent
// since then). Otherwise the caller sends the keepalive through Paxos, which
// completes only if every quorum member still accepts our proposals.
bool TSOMonitor::leader_quorum_confirmed(ceph::coarse_mono_clock::time_point now) const {
  if (mon.get_quorum().size() <= 1) {
    return true;
  }
  const auto acked = paxos.get_quorum_acked_stamp();
  if (acked == ceph::coarse_mono_clock::zero()) {
    return false;
  }
  return (now - acked) < ceph::make_timespan(g_conf()->mon_lease);
}

// A new domain key from the monitor's cryptographic random source: the
// current one becomes the previous one, and the key id moves up by one. Run on
// the leader; the key reaches the other monitors in the committed map.
void TSOMonitor::rotate_domain_key(TSODomainState& d) {
  char buf[rados::tso::detail::kTsoKeyLen];
  g_ceph_context->random()->get_bytes(buf, sizeof(buf));
  if (!d.auth_key.empty()) {
    d.auth_prev_key = std::move(d.auth_key);
    d.auth_prev_key_id = d.auth_key_id;
  }
  d.auth_key.assign(buf, sizeof(buf));
  OPENSSL_cleanse(buf, sizeof(buf));
  d.auth_key_id += 1;
}

// The domain's entry in pending_map, created if missing. A domain that takes
// the name of a removed one continues above the marks `tso rm` kept for it.
// A new domain requires authentication and gets its first key (id 1): a
// domain created again gets new keys, never those of the old one.
TSODomainState& TSOMonitor::get_or_create_domain(const std::string& domain) {
  auto [it, inserted] = pending_map.domains.try_emplace(domain);
  if (inserted) {
    it->second.auth_required = true;
    rotate_domain_key(it->second);
    auto rit = pending_map.removed.find(domain);
    if (rit != pending_map.removed.end()) {
      TSODomainState& d = it->second;
      d.epoch = rit->second.epoch;
      d.saved_upper_ts = rit->second.saved_upper_ts;
      d.saved_seq_upper = std::max<uint64_t>(1, rit->second.saved_seq_upper);
      dout(2) << __func__ << " domain=" << domain << " is created again; continuing after"
              << " epoch=" << d.epoch
              << " saved_upper_ts=" << d.saved_upper_ts
              << " saved_seq_upper=" << d.saved_seq_upper << dendl;
      pending_map.removed.erase(rit);
    }
  }
  return it->second;
}

void TSOMonitor::synchronize_last_beacon() {
  auto now = ceph::coarse_mono_clock::now();
  for (const auto& [domain, d] : map.domains) {
    for (const auto& [member_id, m] : d.members) {
      last_beacon[{domain, member_id, m.instance_id}] = now;
    }
    if (!d.active_id.empty() && d.active_instance_id > 0) {
      last_beacon[{domain, d.active_id, d.active_instance_id}] = now;
    }
  }
  last_beacon_check = now;
}

void TSOMonitor::create_pending() {
  pending_map = map;
  pending_map.map_epoch = get_last_committed() + 1;
  dout(15) << __func__ << " pending map_epoch=" << pending_map.map_epoch << dendl;
}

void TSOMonitor::encode_pending(MonitorDBStore::TransactionRef t) {
  dout(10) << __func__ << " map_epoch=" << pending_map.map_epoch << dendl;
  ceph_assert(get_last_committed() + 1 == pending_map.map_epoch);
  ceph::buffer::list bl;
  pending_map.encode(bl);
  put_version(t, pending_map.map_epoch, bl);
  put_last_committed(t, pending_map.map_epoch);

  // The health checks go into the same transaction, so they change exactly
  // when the map they are computed from changes (PaxosService writes them).
  get_tso_health(pending_map,
                 g_conf().get_val<uint64_t>("mon_tso_standby_count_wanted"),
                 &get_health_checks_pending_writeable());
}

// Health is a function of the committed map (and of one monitor option), never
// of the leader's RAM: the time it last heard from each member lives only on
// the leader, starts over at every election, and is assumed fresh for the
// takeover grace (see on_restart()). The map already turns that liveness into
// facts once it is safe to: a lease that has run out clears active_id or
// promotes a standby, and a standby that stops is dropped after 3 lease TTLs.
// So the checks need no grace of their own, read the same on every monitor and
// after any leader change, and change only in a commit that changes the map
// as well (or when the option changes, see tick()). The price is that a dead
// active member is reported only when its lease has run out, which is also
// the moment at which clients stop getting timestamps.
void TSOMonitor::get_tso_health(const TSOMap& m, uint64_t standby_count_wanted,
                                health_check_map_t* checks) {
  checks->clear();
  std::list<std::string> down_detail;
  std::list<std::string> standby_detail;
  for (const auto& [domain, d] : m.domains) {
    if (d.active_id.empty()) {
      // A domain created by `tso config` that no member has joined yet has
      // never handed anything out and nothing can depend on it yet.
      if (d.members.empty() && d.mon_grants == 0) {
        continue;
      }
      std::ostringstream ss;
      ss << "tso domain " << domain
         << " is offline because no ceph-tso daemon is active for it";
      if (!d.members.empty()) {
        ss << " (" << d.members.size() << " registered, none of them eligible and alive)";
      }
      down_detail.push_back(ss.str());
      continue;
    }
    uint64_t standbys = 0;
    for (const auto& [id, mem] : d.members) {
      if (id != d.active_id && mem.eligible) {
        ++standbys;
      }
    }
    if (standbys < standby_count_wanted) {
      std::ostringstream ss;
      ss << "tso domain " << domain << " (active " << d.active_id << ") has "
         << standbys << " standby daemon" << (standbys == 1 ? "" : "s")
         << "; want " << standby_count_wanted;
      standby_detail.push_back(ss.str());
    }
  }
  // No count in the summaries. The monitor writes every change of a summary to
  // the cluster log, which the LogMonitor then commits about a second later
  // (and the summary of `ceph health` once a minute, if it changed). Domains
  // come and go with the daemons, so a count would add a commit of its own to
  // many TSO map changes; a change of the details is not logged. The count is
  // in the check's `count` field.
  if (!down_detail.empty()) {
    auto& check = checks->add("TSO_DOWN", HEALTH_ERR,
                              "one or more TSO domains are offline",
                              down_detail.size());
    check.detail = std::move(down_detail);
  }
  if (!standby_detail.empty()) {
    auto& check = checks->add("TSO_INSUFFICIENT_STANDBY", HEALTH_WARN,
                              "insufficient standby ceph-tso daemons available",
                              standby_detail.size());
    check.detail = std::move(standby_detail);
  }
}

// Whether the committed health differs from what the pending map gives. Only
// a change of mon_tso_standby_count_wanted (or a monitor that has just been
// upgraded to one that computes these checks) makes it differ without a map
// change in flight.
bool TSOMonitor::health_changed() const {
  health_check_map_t next;
  get_tso_health(pending_map,
                 g_conf().get_val<uint64_t>("mon_tso_standby_count_wanted"),
                 &next);
  return next != get_health_checks();
}

void TSOMonitor::update_from_paxos(bool* need_bootstrap) {
  version_t version = get_last_committed();
  if (version == 0 || version == map.map_epoch) {
    return;
  }
  dout(10) << __func__ << " loading version=" << version
           << " (was " << map.map_epoch << ")" << dendl;
  ceph::buffer::list bl;
  int err = get_version(version, bl);
  ceph_assert(err == 0);
  auto p = bl.cbegin();
  map.decode(p);
}

version_t TSOMonitor::get_trim_to() const {
  const version_t keep = 50;
  if (map.map_epoch > keep) {
    return map.map_epoch - keep;
  }
  return 0;
}

bool TSOMonitor::is_member_live(const std::string& domain,
                                const std::string& member_id,
                                uint64_t instance_id,
                                uint64_t lease_ttl_ms,
                                ceph::coarse_mono_clock::time_point now) const {
  auto it = last_beacon.find({domain, member_id, instance_id});
  if (it == last_beacon.end()) {
    return false;
  }
  auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - it->second);
  return elapsed.count() < static_cast<int64_t>(lease_ttl_ms);
}

bool TSOMonitor::grant_fresh_window(TSODomainState& d,
                                    const TSOMember& winner,
                                    bool count_failover) {
  const uint64_t phys_base = now_wall_ms() << 18;
  uint64_t floor_ts = std::max(d.saved_upper_ts, phys_base);
  if (floor_ts == 0) {
    floor_ts = 1;
  }

  const uint64_t span = d.window_ms << 18;
  if (floor_ts > std::numeric_limits<uint64_t>::max() - span) {
    derr << __func__ << " hybrid TSO timestamp space exhausted floor_ts=" << floor_ts << dendl;
    return false;
  }
  const uint64_t next_seq_base = std::max<uint64_t>(1, d.saved_seq_upper);
  if (next_seq_base > std::numeric_limits<uint64_t>::max() - d.seq_window) {
    derr << __func__ << " sequence space exhausted seq_base=" << next_seq_base << dendl;
    return false;
  }

  d.epoch += 1;
  d.draining_epoch = 0;
  d.active_id = winner.member_id;
  d.active_instance_id = winner.instance_id;
  d.active_addr = winner.addr;
  d.active_lease_ttl_ms = d.lease_ttl_ms;

  d.base_ts = floor_ts;
  d.upper_ts = d.base_ts + span;
  d.saved_upper_ts = d.upper_ts;

  d.seq_base = next_seq_base;
  d.seq_upper = d.seq_base + d.seq_window;
  d.saved_seq_upper = d.seq_upper;

  d.mon_grants += 1;
  if (count_failover) {
    d.failover_count += 1;
  }

  dout(5) << __func__ << " promoted member=" << d.active_id
          << " inst=" << d.active_instance_id
          << " addr=" << d.active_addr
          << " epoch=" << d.epoch
          << " active_ttl_ms=" << d.active_lease_ttl_ms
          << " ts=[" << d.base_ts << "," << d.upper_ts << ")"
          << " seq=[" << d.seq_base << "," << d.seq_upper << ")"
          << " failovers=" << d.failover_count << dendl;
  return true;
}

bool TSOMonitor::extend_active_window(TSODomainState& d,
                                      bool extend_ts,
                                      bool extend_seq) {
  if (!extend_ts && !extend_seq) {
    return true;
  }

  uint64_t new_upper = d.upper_ts;
  if (extend_ts) {
    const uint64_t phys_base = now_wall_ms() << 18;
    const uint64_t anchor = std::max(d.saved_upper_ts, phys_base);
    const uint64_t span = d.window_ms << 18;
    if (anchor > std::numeric_limits<uint64_t>::max() - span) {
      derr << __func__ << " hybrid TSO timestamp space exhausted anchor=" << anchor << dendl;
      return false;
    }
    new_upper = anchor + span;
  }

  uint64_t new_seq_upper = d.seq_upper;
  if (extend_seq) {
    const uint64_t seq_anchor = std::max(d.seq_upper, d.saved_seq_upper);
    if (seq_anchor > std::numeric_limits<uint64_t>::max() - d.seq_window) {
      derr << __func__ << " sequence space exhausted seq_anchor=" << seq_anchor << dendl;
      return false;
    }
    new_seq_upper = seq_anchor + d.seq_window;
  }

  if (extend_ts) {
    if (new_upper > d.upper_ts) {
      d.upper_ts = new_upper;
    }
    if (d.upper_ts > d.saved_upper_ts) {
      d.saved_upper_ts = d.upper_ts;
    }
  }
  if (extend_seq) {
    d.seq_upper = new_seq_upper;
    d.saved_seq_upper = d.seq_upper;
  }
  d.mon_grants += 1;

  dout(10) << __func__ << " extended member=" << d.active_id
           << " epoch=" << d.epoch
           << " extend_ts=" << extend_ts
           << " extend_seq=" << extend_seq
           << " upper_ts=" << d.upper_ts
           << " seq_upper=" << d.seq_upper
           << " mon_grants=" << d.mon_grants << dendl;
  return true;
}

bool TSOMonitor::elect_standby(const std::string& domain,
                               TSODomainState& d,
                               const std::string& exclude_member_id,
                               ceph::coarse_mono_clock::time_point now,
                               bool count_failover) {
  const TSOMember* picked = nullptr;
  for (const auto& [id, m] : d.members) {
    if (id == exclude_member_id || !m.eligible) {
      continue;
    }
    if (is_member_live(domain, id, m.instance_id, d.lease_ttl_ms, now)) {
      picked = &m;
      break;
    }
  }
  if (picked) {
    return grant_fresh_window(d, *picked, count_failover);
  }
  if (!d.active_id.empty()) {
    dout(5) << __func__ << " domain=" << domain
            << " clearing active member=" << d.active_id
            << " (no live eligible standby available)" << dendl;
    d.active_id.clear();
    d.active_instance_id = 0;
    d.active_addr.clear();
    d.active_lease_ttl_ms = 0;
    d.draining_epoch = 0;
    if (count_failover) {
      d.failover_count += 1;
    }
    return true;
  }
  return false;
}

bool TSOMonitor::check_domain_timeouts(const std::string& domain,
                                       ceph::coarse_mono_clock::time_point now) {
  auto dit = pending_map.domains.find(domain);
  if (dit == pending_map.domains.end()) {
    return false;
  }
  TSODomainState& d = dit->second;
  bool changed = false;

  // Prune long-dead non-active standbys (3x lease_ttl_ms)
  for (auto it = d.members.begin(); it != d.members.end();) {
    if (it->first == d.active_id && it->second.instance_id == d.active_instance_id) {
      ++it;
      continue;
    }
    BeaconKey key{domain, it->first, it->second.instance_id};
    auto lbit = last_beacon.find(key);
    if (lbit == last_beacon.end()) {
      last_beacon[key] = now;
      ++it;
      continue;
    }
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - lbit->second);
    if (elapsed.count() >= static_cast<int64_t>(d.lease_ttl_ms * 3)) {
      dout(10) << __func__ << " pruning stale standby domain=" << domain
               << " member=" << it->first << " inst=" << it->second.instance_id << dendl;
      last_beacon.erase(lbit);
      it = d.members.erase(it);
      changed = true;
    } else {
      ++it;
    }
  }

  // Check active leader lease expiry using effective_active_lease_ttl_ms() so
  // the current epoch's fence can never shrink below the TTL granted to active_id.
  if (!d.active_id.empty()) {
    const uint64_t eff_ttl = d.effective_active_lease_ttl_ms();
    BeaconKey active_key{domain, d.active_id, d.active_instance_id};
    auto lbit = last_beacon.find(active_key);
    if (lbit == last_beacon.end()) {
      last_beacon[active_key] = now;
    } else {
      // Negative while the takeover grace runs: see on_restart().
      const auto heard = std::max(lbit->second, takeover_grace_until);
      auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - heard);
      if (elapsed.count() >= static_cast<int64_t>(eff_ttl)) {
        dout(2) << __func__ << " active leader lease expired: domain=" << domain
                << " member=" << d.active_id
                << " inst=" << d.active_instance_id
                << " elapsed_ms=" << elapsed.count()
                << " eff_ttl_ms=" << eff_ttl << dendl;
        const std::string dead_id = d.active_id;
        const uint64_t dead_inst = d.active_instance_id;
        last_beacon.erase(lbit);
        auto mit = d.members.find(dead_id);
        if (mit != d.members.end() && mit->second.instance_id == dead_inst) {
          d.members.erase(mit);
        }
        elect_standby(domain, d, dead_id, now, /*count_failover=*/true);
        changed = true;
      }
    }
  }
  return changed;
}

bool TSOMonitor::check_all_timeouts(ceph::coarse_mono_clock::time_point now) {
  bool changed = false;
  for (auto& [domain, _] : pending_map.domains) {
    if (check_domain_timeouts(domain, now)) {
      changed = true;
    }
  }
  last_beacon_check = now;
  return changed;
}

void TSOMonitor::tick() {
  if (!is_active() || !mon.is_leader() || !is_writeable()) {
    return;
  }
  const auto now = ceph::coarse_mono_clock::now();
  const std::chrono::duration<double> mon_tick_interval(g_conf()->mon_tick_interval);
  if (last_beacon_check != ceph::coarse_mono_clock::zero() &&
      (now - last_beacon_check) > (2 * mon_tick_interval)) {
    dout(4) << __func__ << " resetting non-draining beacon timers after mon delay" << dendl;
    for (auto& kv : last_beacon) {
      auto dit = pending_map.domains.find(kv.first.domain);
      if (dit != pending_map.domains.end()) {
        const auto& d = dit->second;
        if (d.epoch > 0 && d.draining_epoch == d.epoch &&
            d.active_id == kv.first.member_id &&
            d.active_instance_id == kv.first.instance_id) {
          // Do NOT extend a draining leader's lease across a MON stall
          continue;
        }
      }
      kv.second = now;
    }
    last_beacon_check = now;
    // Still check timeouts in case any draining epoch has expired.
    if (check_all_timeouts(now)) {
      force_immediate_propose();
      propose_pending();
    }
    return;
  }

  if (check_all_timeouts(now)) {
    force_immediate_propose();
    propose_pending();
  } else if (get_last_committed() > 0 && health_changed()) {
    // Nothing else to commit, but the checks no longer match the map (the
    // standby option changed). Otherwise this is never true: every map change
    // carries its checks along, so the steady state proposes nothing here.
    dout(5) << __func__ << " tso health checks changed; proposing them" << dendl;
    propose_pending();
  }
}

void TSOMonitor::format_domain_reply(const std::string& domain,
                                     const std::string& format,
                                     bool mon_committed,
                                     ceph::buffer::list& out,
                                     bool with_keys) const {
  std::unique_ptr<ceph::Formatter> f(
      ceph::Formatter::create(format, "json-pretty", "json-pretty"));
  if (!domain.empty()) {
    f->open_object_section("tso_domain");
    f->dump_unsigned("map_epoch", map.map_epoch);
    f->dump_bool("mon_committed", mon_committed);
    auto it = map.domains.find(domain);
    if (it != map.domains.end()) {
      it->second.dump(f.get(), domain);
      if (with_keys) {
        it->second.dump_keys(f.get());
      }
    } else {
      TSODomainState empty_domain;
      empty_domain.dump(f.get(), domain);
    }
    f->close_section();
  } else {
    f->open_object_section("tso_map");
    map.dump(f.get());
    f->close_section();
  }
  f->flush(out);
}

bool TSOMonitor::preprocess_query(MonOpRequestRef op) {
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    try {
      return preprocess_command(op);
    } catch (const bad_cmd_get& e) {
      ceph::buffer::list bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }
  default:
    mon.no_reply(op);
    return true;
  }
}

bool TSOMonitor::preprocess_command(MonOpRequestRef op) {
  auto m = op->get_req<MMonCommand>();
  std::stringstream ss;
  cmdmap_t cmdmap;
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
    return true;
  }

  std::string prefix;
  cmd_getval(cmdmap, "prefix", prefix);

  if (prefix == "tso status") {
    std::string domain;
    cmd_getval(cmdmap, "domain", domain);
    std::string format = cmd_getval_or<std::string>(cmdmap, "format", "json-pretty");
    if (format == "plain") {
      format = "json-pretty";
    }
    ceph::buffer::list odata;
    format_domain_reply(domain, format, /*mon_committed=*/false, odata);
    mon.reply_command(op, 0, "", odata, get_last_committed());
    return true;
  }

  if (prefix == "tso client-key") {
    return preprocess_client_key(op, cmdmap);
  }

  // Mutating commands (tso beacon, tso fail, tso config, tso rm, tso
  // rotate-key) route to leader prepare_command
  return false;
}

bool TSOMonitor::prepare_update(MonOpRequestRef op) {
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    try {
      return prepare_command(op);
    } catch (const bad_cmd_get& e) {
      ceph::buffer::list bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return false;
    }
  default:
    mon.no_reply(op);
    return false;
  }
}

bool TSOMonitor::prepare_command(MonOpRequestRef op) {
  if (!mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_TSO)) {
    mon.reply_command(op, -EOPNOTSUPP,
                      "TSO monitor service requires all quorum monitors to support FEATURE_TSO",
                      get_last_committed());
    return false;
  }

  auto m = op->get_req<MMonCommand>();
  std::stringstream ss;
  cmdmap_t cmdmap;
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
    return false;
  }

  std::string prefix;
  cmd_getval(cmdmap, "prefix", prefix);
  const auto now = ceph::coarse_mono_clock::now();

  if (prefix == "tso beacon") {
    std::string domain;
    std::string member_id;
    std::string addr;
    int64_t instance_id_raw = 0;
    cmd_getval(cmdmap, "domain", domain);
    cmd_getval(cmdmap, "member_id", member_id);
    cmd_getval(cmdmap, "addr", addr);
    cmd_getval(cmdmap, "instance_id", instance_id_raw);

    const uint64_t instance_id = instance_id_raw > 0 ? static_cast<uint64_t>(instance_id_raw) : 0;
    const std::string action = cmd_getval_or<std::string>(cmdmap, "action", "heartbeat");
    const int64_t req_epoch_raw = cmd_getval_or<int64_t>(cmdmap, "epoch", 0);
    const uint64_t req_epoch = req_epoch_raw > 0 ? static_cast<uint64_t>(req_epoch_raw) : 0;
    const bool eligible = cmd_getval_or<bool>(cmdmap, "eligible", true);
    const int64_t lease_ttl_raw = cmd_getval_or<int64_t>(cmdmap, "lease_ttl_ms", 0);
    const int64_t window_ms_raw = cmd_getval_or<int64_t>(cmdmap, "window_ms", 0);
    const int64_t seq_window_raw = cmd_getval_or<int64_t>(cmdmap, "seq_window", 0);

    if (domain.empty() || member_id.empty() || addr.empty() || instance_id == 0) {
      mon.reply_command(op, -EINVAL, "domain, member_id, addr, and instance_id are required",
                        get_last_committed());
      return false;
    }
    if (domain.size() > kMaxNameLen || member_id.size() > kMaxNameLen ||
        addr.size() > kMaxAddrLen) {
      mon.reply_command(op, -EINVAL, "domain, member_id, or addr exceeds maximum length",
                        get_last_committed());
      return false;
    }

    // Pure capability check (no hardcoded entity names): `tso rwx` grants admin override.
    MonSession* session = op->get_session();
    const std::string caller_entity = session ? session->entity_name.to_str() : "";
    const bool caller_is_tso_admin =
        (!session ||
         session->caps.is_capable(
             g_ceph_context, session->entity_name,
             "tso", "", {},
             /*op_may_read=*/true, /*op_may_write=*/true, /*op_may_exec=*/true,
             session->get_peer_socket_addr()));

    auto existing_dit = pending_map.domains.find(domain);
    const bool domain_existed = (existing_dit != pending_map.domains.end());

    // Do not create a phantom empty domain on yield for an unknown domain.
    if (action == "yield" && !domain_existed) {
      mon.reply_command(op, -ENOENT, "unknown tso domain: " + domain, get_last_committed());
      return false;
    }

    // Bound total domains in TSOMap to prevent unbounded Paxos map bloat.
    if (!domain_existed && domain_limit_reached(pending_map, domain)) {
      mon.reply_command(op, -ENOSPC, domain_limit_message(pending_map), get_last_committed());
      return false;
    }

    bool need_commit = false;
    if (domain_existed) {
      // Reap expired leaders/standbys BEFORE conflict checks so a restarted member
      // whose previous instance_id already expired can cleanly rejoin right away.
      if (check_domain_timeouts(domain, now)) {
        need_commit = true;
      }
    }

    // Reject conflicting live instance_id or unauthorized cross-entity takeover
    // BEFORE mutating pending_map or refreshing liveness timers.
    if (domain_existed) {
      const TSODomainState& dcur = existing_dit->second;
      if (action != "yield") {
        if (dcur.active_id == member_id && dcur.active_instance_id != instance_id) {
          dout(2) << __func__ << " rejecting conflicting live same-ID beacon domain=" << domain
                  << " member=" << member_id
                  << " active_inst=" << dcur.active_instance_id
                  << " req_inst=" << instance_id << dendl;
          if (need_commit) {
            force_immediate_propose();
            propose_pending();
          }
          mon.reply_command(op, -EEXIST,
                            "member_id " + member_id + " is already active with live instance_id " +
                                std::to_string(dcur.active_instance_id),
                            get_last_committed());
          return false;
        }
        auto mit = dcur.members.find(member_id);
        if (mit != dcur.members.end()) {
          const bool existing_live =
              is_member_live(domain, member_id, mit->second.instance_id, dcur.lease_ttl_ms, now);
          if (existing_live && mit->second.instance_id != instance_id) {
            if (need_commit) {
              force_immediate_propose();
              propose_pending();
            }
            mon.reply_command(op, -EEXIST,
                              "member_id " + member_id + " is already registered with live instance_id " +
                                  std::to_string(mit->second.instance_id),
                              get_last_committed());
            return false;
          }
          if (existing_live && !caller_is_tso_admin && !mit->second.owner_entity.empty() &&
              mit->second.owner_entity != caller_entity) {
            mon.reply_command(op, -EACCES,
                              "member_id " + member_id + " is owned by " + mit->second.owner_entity,
                              get_last_committed());
            return false;
          }
        }
      } else {
        auto mit = dcur.members.find(member_id);
        if (mit != dcur.members.end() && !caller_is_tso_admin && !mit->second.owner_entity.empty() &&
            mit->second.owner_entity != caller_entity) {
          mon.reply_command(op, -EACCES,
                            "member_id " + member_id + " is owned by " + mit->second.owner_entity,
                            get_last_committed());
          return false;
        }
      }
    }

    TSODomainState& d = get_or_create_domain(domain);
    if (!domain_existed) {
      need_commit = true;
    }

    // The lease_ttl_ms / window_ms / seq_window a daemon was started with only
    // seed a domain that does not exist yet. Afterwards the domain's settings
    // belong to `ceph tso config`: a daemon that restarts, or that is the
    // first to come back after a failover, must not put its flags back over
    // what the operator set.
    if (!domain_existed) {
      if (lease_ttl_raw >= 500 && lease_ttl_raw <= 120000 &&
          static_cast<uint64_t>(lease_ttl_raw) != d.lease_ttl_ms) {
        d.lease_ttl_ms = static_cast<uint64_t>(lease_ttl_raw);
        need_commit = true;
      }
      if (window_ms_raw >= 1000 && window_ms_raw <= 600000 &&
          static_cast<uint64_t>(window_ms_raw) != d.window_ms) {
        d.window_ms = static_cast<uint64_t>(window_ms_raw);
        need_commit = true;
      }
      if (seq_window_raw >= 1000 && seq_window_raw <= kMaxSeqWindow &&
          static_cast<uint64_t>(seq_window_raw) != d.seq_window) {
        d.seq_window = static_cast<uint64_t>(seq_window_raw);
        need_commit = true;
      }
    }

    const bool active_is_draining =
        (member_id == d.active_id && instance_id == d.active_instance_id &&
         d.epoch > 0 && d.draining_epoch == d.epoch);

    // Update monotonic liveness timestamp keyed by (domain, member_id, instance_id) in leader RAM.
    // IMPORTANT: Do NOT renew a draining active leader's lease so it still expires on TTL
    // if the draining leader is partitioned or fails to send YIELD!
    if (action != "yield" && !active_is_draining) {
      last_beacon[{domain, member_id, instance_id}] = now;
    }

    if (action == "yield") {
      // Require EXACT active_instance_id match (never accept epoch-only spoofed yield).
      const bool matches_active =
          (d.active_id == member_id && d.active_instance_id == instance_id);
      const bool was_draining = (matches_active && d.epoch > 0 && d.draining_epoch == d.epoch);
      if (was_draining) {
        // Two-phase admin drain yield: leader fenced local RAM and remains alive as standby.
        last_beacon[{domain, member_id, instance_id}] = now;
      } else {
        last_beacon.erase({domain, member_id, instance_id});
        auto mit = d.members.find(member_id);
        if (mit != d.members.end() && mit->second.instance_id == instance_id) {
          d.members.erase(mit);
          need_commit = true;
        }
      }
      if (matches_active) {
        dout(2) << __func__ << (was_draining ? " drain yield" : " graceful yield")
                << " from active member=" << member_id
                << " inst=" << instance_id
                << " domain=" << domain << " epoch=" << d.epoch << dendl;
        elect_standby(domain, d, member_id, now, /*count_failover=*/true);
        need_commit = true;
      }
    } else {
      // Register or update member metadata in MON store only when it changes
      auto mit = d.members.find(member_id);
      if (mit == d.members.end() ||
          mit->second.instance_id != instance_id ||
          mit->second.addr != addr ||
          mit->second.eligible != eligible ||
          mit->second.owner_entity != caller_entity) {
        TSOMember mem;
        mem.member_id = member_id;
        mem.instance_id = instance_id;
        mem.addr = addr;
        mem.eligible = eligible;
        mem.last_seen_ms = now_wall_ms();
        mem.owner_entity = caller_entity;
        d.members[member_id] = mem;
        need_commit = true;
      }

      const TSOMember& self_member = d.members[member_id];

      if (d.active_id.empty()) {
        if (eligible) {
          if (!grant_fresh_window(d, self_member, /*count_failover=*/false)) {
            mon.reply_command(op, -ERANGE, "TSO timestamp or sequence space exhausted",
                              get_last_committed());
            return false;
          }
          need_commit = true;
        }
      } else if (d.active_id == member_id && d.active_instance_id == instance_id) {
        if (!eligible) {
          // Lease-safe drain: instruct active leader to fence RAM and yield before promoting standby.
          if (d.draining_epoch != d.epoch) {
            d.draining_epoch = d.epoch;
            need_commit = true;
          }
        } else if (d.draining_epoch == d.epoch && d.epoch > 0) {
          // Active epoch is draining: withhold window extensions and reply with draining=true.
          dout(5) << __func__ << " draining active member=" << member_id
                  << " domain=" << domain << " epoch=" << d.epoch << dendl;
        } else if (action == "extend" || action == "extend_ts" || action == "extend_seq") {
          // Strict epoch + instance_id guard (verified by PChecker tcBuggyStaleExtend).
          // Hybrid TS and monotonic sequence windows extend independently so high-rate
          // alloc_seq never drifts saved_upper_ts ahead of wall clock and idle alloc_ts
          // extensions never burn sequence space.
          if (req_epoch == d.epoch) {
            const bool do_ts = (action == "extend" || action == "extend_ts");
            const bool do_seq = (action == "extend" || action == "extend_seq");
            if (!extend_active_window(d, do_ts, do_seq)) {
              mon.reply_command(op, -ERANGE, "TSO timestamp or sequence space exhausted",
                                get_last_committed());
              return false;
            }
            need_commit = true;
          } else {
            dout(5) << __func__ << " ignoring stale " << action << " from member=" << member_id
                    << " req_epoch=" << req_epoch << " cur_epoch=" << d.epoch << dendl;
          }
        }
      }
    }

    if (!need_commit && !leader_quorum_confirmed(now)) {
      // We cannot tell whether we still lead the quorum, so the answer has to
      // come out of a commit. One commit is enough to go back to the fast
      // path: it shows that every quorum member accepted our proposal.
      dout(5) << __func__ << " quorum not heard from within mon_lease; answering member="
              << member_id << " domain=" << domain << " through paxos" << dendl;
      need_commit = true;
    }

    if (!need_commit) {
      // Fast keepalive reply: zero MON 2PC quorum commit!
      ceph::buffer::list odata;
      format_domain_reply(domain, "json", /*mon_committed=*/false, odata, /*with_keys=*/true);
      mon.reply_command(op, 0, "", odata, get_last_committed());
      return false;
    }

    force_immediate_propose();
    wait_for_commit(op, new C_TSOReply(this, op, domain, "json", "", /*fail_ep=*/0,
                                       /*data=*/true, /*keys=*/true));
    return true;
  }

  if (prefix == "tso config") {
    std::string domain;
    cmd_getval(cmdmap, "domain", domain);
    const int64_t lease_ttl_raw = cmd_getval_or<int64_t>(cmdmap, "lease_ttl_ms", 0);
    const int64_t window_ms_raw = cmd_getval_or<int64_t>(cmdmap, "window_ms", 0);
    const int64_t seq_window_raw = cmd_getval_or<int64_t>(cmdmap, "seq_window", 0);
    bool auth_required_arg = false;
    const bool set_auth_required = cmd_getval(cmdmap, "auth_required", auth_required_arg);
    std::string format = cmd_getval_or<std::string>(cmdmap, "format", "json-pretty");
    if (format == "plain") {
      format = "json-pretty";
    }
    if (domain.empty() || domain.size() > kMaxNameLen) {
      mon.reply_command(op, -EINVAL, "valid domain is required", get_last_committed());
      return false;
    }

    const bool domain_existed = (pending_map.domains.find(domain) != pending_map.domains.end());
    if (!domain_existed && domain_limit_reached(pending_map, domain)) {
      mon.reply_command(op, -ENOSPC, domain_limit_message(pending_map), get_last_committed());
      return false;
    }

    bool need_commit = !domain_existed;
    TSODomainState& d = get_or_create_domain(domain);
    if (lease_ttl_raw >= 500 && lease_ttl_raw <= 120000 &&
        static_cast<uint64_t>(lease_ttl_raw) != d.lease_ttl_ms) {
      d.lease_ttl_ms = static_cast<uint64_t>(lease_ttl_raw);
      // Never shrink active_lease_ttl_ms for the currently active epoch; new TTL takes
      // effect on the next epoch grant while preserving safety for the active lease.
      if (d.active_id.empty()) {
        d.active_lease_ttl_ms = 0;
      } else if (d.lease_ttl_ms > d.active_lease_ttl_ms) {
        d.active_lease_ttl_ms = d.lease_ttl_ms;
      }
      need_commit = true;
    }
    if (window_ms_raw >= 1000 && window_ms_raw <= 600000 &&
        static_cast<uint64_t>(window_ms_raw) != d.window_ms) {
      d.window_ms = static_cast<uint64_t>(window_ms_raw);
      need_commit = true;
    }
    if (seq_window_raw >= 1000 && seq_window_raw <= kMaxSeqWindow &&
        static_cast<uint64_t>(seq_window_raw) != d.seq_window) {
      d.seq_window = static_cast<uint64_t>(seq_window_raw);
      need_commit = true;
    }
    if (set_auth_required && auth_required_arg != d.auth_required) {
      d.auth_required = auth_required_arg;
      // A domain from before authentication has no key yet.
      if (d.auth_required && d.auth_key.empty()) {
        rotate_domain_key(d);
      }
      dout(2) << __func__ << " domain=" << domain << " auth_required=" << d.auth_required
              << " key_id=" << d.auth_key_id << dendl;
      need_commit = true;
    }

    if (!need_commit) {
      ceph::buffer::list odata;
      format_domain_reply(domain, format, /*mon_committed=*/false, odata);
      mon.reply_command(op, 0, "", odata, get_last_committed());
      return false;
    }
    force_immediate_propose();
    wait_for_commit(op, new C_TSOReply(this, op, domain, format, "updated tso config for " + domain));
    return true;
  }

  if (prefix == "tso fail") {
    std::string domain = cmd_getval_or<std::string>(cmdmap, "domain", "default");
    std::string target_member;
    cmd_getval(cmdmap, "member_id", target_member);
    std::string format = cmd_getval_or<std::string>(cmdmap, "format", "json-pretty");
    if (format == "plain") {
      format = "json-pretty";
    }

    auto dit = pending_map.domains.find(domain);
    if (dit == pending_map.domains.end()) {
      mon.reply_command(op, -ENOENT, "unknown tso domain: " + domain, get_last_committed());
      return false;
    }
    TSODomainState& d = dit->second;
    if (d.active_id.empty()) {
      mon.reply_command(op, -ENOENT, "no active TSO leader in domain: " + domain,
                        get_last_committed());
      return false;
    }
    if (!target_member.empty() && d.active_id != target_member) {
      mon.reply_command(op, -EINVAL,
                        "member_id " + target_member + " is not the active leader (" + d.active_id + ")",
                        get_last_committed());
      return false;
    }

    // A drained member gives up its lease early, on our word, and stays alive.
    // Shortly after an election the leader we replaced may still be confirming
    // that member's lease (see on_restart()), and it knows nothing of this
    // drain: asked after the yield, it would tell the member to serve its old
    // epoch again, next to the standby we promoted. Lease expiry waits that
    // period out in check_domain_timeouts(); a drain has to be asked for again.
    if (const auto now = ceph::coarse_mono_clock::now(); now < takeover_grace_until) {
      const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
          takeover_grace_until - now).count();
      mon.reply_command(op, -EAGAIN,
                        "a monitor election has just completed; retry in " +
                        std::to_string(left / 1000 + 1) + "s",
                        get_last_committed());
      return false;
    }

    // Unconditionally lease-safe two-phase failover (verified by ExternalConsistencySpec):
    // Mark current epoch draining so the active leader fences RAM and yields immediately
    // (~140-230 ms), or falls over automatically once effective_active_lease_ttl_ms expires.
    const std::string prev_active = d.active_id;
    const uint64_t target_epoch = d.epoch;
    dout(2) << __func__ << " lease-safe admin drain requested for domain=" << domain
            << " active=" << prev_active << " epoch=" << d.epoch << dendl;
    d.draining_epoch = d.epoch;
    std::string reply_msg = "draining active TSO leader " + prev_active +
                            " (epoch " + std::to_string(d.epoch) + ")";

    force_immediate_propose();
    wait_for_commit(op, new C_TSOReply(this, op, domain, format, reply_msg, target_epoch));
    return true;
  }

  if (prefix == "tso rotate-key") {
    std::string domain;
    cmd_getval(cmdmap, "domain", domain);
    std::string format = cmd_getval_or<std::string>(cmdmap, "format", "json-pretty");
    if (format == "plain") {
      format = "json-pretty";
    }
    auto dit = pending_map.domains.find(domain);
    if (dit == pending_map.domains.end()) {
      mon.reply_command(op, -ENOENT, "unknown tso domain: " + domain, get_last_committed());
      return false;
    }
    TSODomainState& d = dit->second;
    rotate_domain_key(d);
    dout(2) << __func__ << " rotated the key of tso domain=" << domain
            << " key_id=" << d.auth_key_id << " (previous " << d.auth_prev_key_id << ")" << dendl;
    force_immediate_propose();
    wait_for_commit(op, new C_TSOReply(this, op, domain, format,
                                       "rotated the key of tso domain " + domain + " to key id " +
                                           std::to_string(d.auth_key_id)));
    return true;
  }

  if (prefix == "tso rm") {
    std::string domain;
    cmd_getval(cmdmap, "domain", domain);
    if (domain.empty()) {
      mon.reply_command(op, -EINVAL, "domain is required", get_last_committed());
      return false;
    }

    const bool purge = cmd_getval_or<bool>(cmdmap, "purge", false);

    auto dit = pending_map.domains.find(domain);
    if (dit == pending_map.domains.end()) {
      auto rit = pending_map.removed.find(domain);
      if (rit == pending_map.removed.end()) {
        mon.reply_command(op, -ENOENT, "unknown tso domain: " + domain, get_last_committed());
        return false;
      }
      if (!purge) {
        mon.reply_command(op, -ENOENT,
                          "tso domain " + domain + " is already removed; its epoch, timestamp and "
                          "sequence marks are kept for a domain of the same name (--purge forgets them)",
                          get_last_committed());
        return false;
      }
      pending_map.removed.erase(rit);
      dout(2) << __func__ << " forgot the marks of removed tso domain=" << domain << dendl;
      force_immediate_propose();
      wait_for_commit(op, new C_TSOReply(this, op, domain, "plain",
                                         "forgot the marks of removed tso domain " + domain,
                                         /*fail_ep=*/0, /*data=*/false));
      return true;
    }

    // Reap expired leaders/standbys before checking whether domain is idle.
    bool reaped = check_domain_timeouts(domain, now);
    TSODomainState& d = dit->second;
    bool has_live_member = !d.active_id.empty();
    if (!has_live_member) {
      for (const auto& [mid, mem] : d.members) {
        if (is_member_live(domain, mid, mem.instance_id, d.lease_ttl_ms, now)) {
          has_live_member = true;
          break;
        }
      }
    }
    if (has_live_member) {
      if (reaped) {
        force_immediate_propose();
        propose_pending();
      }
      mon.reply_command(op, -EBUSY,
                        "tso domain " + domain + " has an active leader or live members; stop daemons first",
                        get_last_committed());
      return false;
    }

    for (auto lbit = last_beacon.begin(); lbit != last_beacon.end();) {
      if (lbit->first.domain == domain) {
        lbit = last_beacon.erase(lbit);
      } else {
        ++lbit;
      }
    }
    // Whatever this domain handed out is still out there: timestamps and
    // sequence numbers in stored data, the epoch in running clients. Keep the
    // marks, so that a domain created under the same name continues above
    // them instead of starting again from the wall clock, sequence 1, epoch 1.
    std::string reply_msg = "removed tso domain " + domain;
    if (purge) {
      pending_map.removed.erase(domain);
      reply_msg += " and forgot its epoch, timestamp and sequence marks";
    } else {
      TSORemovedDomain& r = pending_map.removed[domain];
      r.epoch = std::max(r.epoch, d.epoch);
      r.saved_upper_ts = std::max({r.saved_upper_ts, d.saved_upper_ts, d.upper_ts});
      r.saved_seq_upper = std::max({r.saved_seq_upper, d.saved_seq_upper, d.seq_upper});
      r.removed_ms = now_wall_ms();
      reply_msg += " (epoch, timestamp and sequence marks kept; --purge forgets them)";
    }
    pending_map.domains.erase(dit);
    dout(2) << __func__ << " removed idle tso domain=" << domain
            << (purge ? " and its marks" : ", marks kept") << dendl;

    force_immediate_propose();
    wait_for_commit(op, new C_TSOReply(this, op, domain, "plain", reply_msg,
                                       /*fail_ep=*/0, /*data=*/false));
    return true;
  }

  mon.reply_command(op, -EINVAL, "unknown tso command: " + prefix, get_last_committed());
  return false;
}

// `tso client-key <domain>`: the caller's own client key K_c, derived from the
// committed domain key for the global id of the session the command came in
// on, never for an id the caller names. Read-only, answered by any monitor.
//
// That global id is the one the monitor's authentication assigned (or let the
// client reclaim with proof of its ticket) and copied into the session in
// Monitor::dispatch_op(); librados reports the same id as its instance id.
// Sessions whose id is not established that way get no key: a forwarded
// request (no global id), and sessions in global_id_status NONE (auth_none,
// krb: the id is whatever the client claims) or RECLAIM_INSECURE (reclaimed
// without proof).
bool TSOMonitor::preprocess_client_key(MonOpRequestRef op, const cmdmap_t& cmdmap) {
  std::string domain;
  cmd_getval(cmdmap, "domain", domain);
  MonSession* session = op->get_session();
  if (!session || session->global_id == 0 || session->proxy_con) {
    mon.reply_command(op, -EACCES, "tso client-key: this session has no global id of its own",
                      get_last_committed());
    return true;
  }
  if (session->global_id_status == global_id_status_t::NONE ||
      session->global_id_status == global_id_status_t::RECLAIM_INSECURE) {
    mon.reply_command(op, -EACCES,
                      "tso client-key: this session's global id is not established by cephx",
                      get_last_committed());
    return true;
  }
  auto it = map.domains.find(domain);
  if (it == map.domains.end()) {
    mon.reply_command(op, -ENOENT, "unknown tso domain: " + domain, get_last_committed());
    return true;
  }
  const TSODomainState& d = it->second;
  if (d.auth_key.empty()) {
    mon.reply_command(op, -ENOENT, "tso domain " + domain + " has no key", get_last_committed());
    return true;
  }
  uint8_t kc[rados::tso::detail::kTsoKeyLen];
  rados::tso::detail::derive_client_key(reinterpret_cast<const uint8_t*>(d.auth_key.data()),
                                        d.auth_key.size(), session->global_id, kc);
  std::unique_ptr<ceph::Formatter> f(ceph::Formatter::create("json"));
  f->open_object_section("tso_client_key");
  f->dump_string("domain", domain);
  f->dump_bool("auth_required", d.auth_required);
  f->dump_unsigned("auth_key_id", d.auth_key_id);
  f->dump_unsigned("client_id", session->global_id);
  f->dump_string("client_key", rados::tso::detail::to_hex(kc, sizeof(kc)));
  f->close_section();
  OPENSSL_cleanse(kc, sizeof(kc));
  ceph::buffer::list odata;
  f->flush(odata);
  mon.reply_command(op, 0, "", odata, get_last_committed());
  return true;
}
