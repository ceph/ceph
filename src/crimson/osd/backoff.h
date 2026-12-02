// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <atomic>
#include <cstdint>
#include <map>
#include <vector>

#include "common/hobject.h"
#include "osd/osd_types.h"

namespace crimson::osd {

/// the id of a new backoff: unique within the OSD instance (one per
/// process), whatever the connection or the reactor
inline uint64_t next_backoff_id()
{
  static std::atomic<uint64_t> last_id{0};
  return ++last_id;
}

/**
 * A backoff the OSD sent on a client connection (MOSDBackoff BLOCK): the
 * client holds its ops on [begin, end) of pgid - or on the single object
 * begin, if begin == end - until the OSD lifts it (UNBLOCK), or the
 * connection resets.
 *
 * ConnRef: a reference to the connection it was sent on.
 */
template <typename ConnRef>
struct BackoffT {
  enum class state_t {
    NEW,      ///< sent, not acked by the client yet
    ACKED,    ///< acked by the client
    DELETING, ///< lifted before the client acked it: forgotten on the ack
  };

  spg_t pgid;
  uint64_t id = 0;
  hobject_t begin, end;
  ConnRef conn;
  state_t state = state_t::NEW;

  bool covers(const hobject_t& hoid) const {
    const int r = cmp(hoid, begin);
    return r == 0 || (r > 0 && hoid < end);
  }
};

/**
 * A PG's backoffs, of all the client connections, on the PG's reactor.
 *
 * As in the classic OSD, a client's op covered by a backoff of the
 * connection it came on is dropped: the client sends it again once the
 * backoff is lifted. Connections are told apart by the address of the
 * object their references point to.
 */
template <typename ConnRef>
class BackoffRegistryT {
public:
  using Backoff = BackoffT<ConnRef>;
  using conn_key_t = const void*;

  static conn_key_t key_of(const ConnRef& conn) {
    return &*conn;
  }

  /// conn's backoff covering hoid, if any
  const Backoff* find(conn_key_t conn, const hobject_t& hoid) const {
    const auto past_hoid = backoffs.upper_bound(hoid);
    for (auto p = backoffs.begin(); p != past_hoid; ++p) {
      if (auto q = p->second.find(conn);
          q != p->second.end() && q->second.covers(hoid)) {
        return &q->second;
      }
    }
    return nullptr;
  }

  /// whether conn has backoffs here
  bool has(conn_key_t conn) const {
    for (const auto& [begin, by_conn] : backoffs) {
      if (by_conn.contains(conn)) {
        return true;
      }
    }
    return false;
  }

  /// a new backoff of [begin, end) of pgid on conn, numbered id, to send
  /// (BLOCK). nullptr if conn already has a backoff covering begin (as the
  /// classic OSD, which never sends two)
  const Backoff* add(const ConnRef& conn, spg_t pgid, uint64_t id,
                     const hobject_t& begin, const hobject_t& end) {
    const auto key = key_of(conn);
    if (find(key, begin)) {
      return nullptr;
    }
    auto& b = backoffs[begin][key];
    b = Backoff{pgid, id, begin, end, conn, Backoff::state_t::NEW};
    return &b;
  }

  /// lift the backoffs (of all the connections) that start at begin, or
  /// start after begin and end before end (as the classic
  /// PG::release_backoffs()): they are returned, for their UNBLOCKs to be
  /// sent. One not acked yet is kept (DELETING) until its ack
  std::vector<Backoff> release(const hobject_t& begin, const hobject_t& end) {
    std::vector<Backoff> lifted;
    for (auto p = backoffs.lower_bound(begin); p != backoffs.end();) {
      const int r = cmp(p->first, end);
      if (r > 0 || (r == 0 && begin < end)) {
        break;
      }
      auto& by_conn = p->second;
      for (auto q = by_conn.begin(); q != by_conn.end();) {
        const auto& b = q->second;
        const int rr = cmp(b.begin, begin);
        if (rr == 0 || (rr > 0 && b.end < end)) {
          q = lift(by_conn, q, lifted);
        } else {
          ++q;
        }
      }
      p = by_conn.empty() ? backoffs.erase(p) : std::next(p);
    }
    return lifted;
  }

  /// lift them all, whatever their range. Note that this cannot be done by
  /// calling release() with [hobject_t(), max): the backoffs of the last PG of
  /// a pool end at max, i.e. not before the end of that range.
  /// As in release(): one not acked yet is kept (DELETING) until its ack
  std::vector<Backoff> release_all() {
    std::vector<Backoff> lifted;
    for (auto p = backoffs.begin(); p != backoffs.end();) {
      auto& by_conn = p->second;
      for (auto q = by_conn.begin(); q != by_conn.end();) {
        q = lift(by_conn, q, lifted);
      }
      p = by_conn.empty() ? backoffs.erase(p) : std::next(p);
    }
    return lifted;
  }

  /// the client acked conn's backoff id. false if there is none
  bool ack(conn_key_t conn, uint64_t id) {
    for (auto p = backoffs.begin(); p != backoffs.end(); ++p) {
      auto q = p->second.find(conn);
      if (q == p->second.end() || q->second.id != id) {
        continue;
      }
      if (q->second.state == Backoff::state_t::DELETING) {
        p->second.erase(q);
        if (p->second.empty()) {
          backoffs.erase(p);
        }
      } else {
        q->second.state = Backoff::state_t::ACKED;
      }
      return true;
    }
    return false;
  }

  /// conn reset: the client forgot its backoffs. Returns their number
  size_t forget(conn_key_t conn) {
    size_t n = 0;
    for (auto p = backoffs.begin(); p != backoffs.end();) {
      n += p->second.erase(conn);
      p = p->second.empty() ? backoffs.erase(p) : std::next(p);
    }
    return n;
  }

  /// forget them all, without lifting them (the PG stops). Returns their
  /// number
  size_t clear() {
    const auto n = size();
    backoffs.clear();
    return n;
  }

  size_t size() const {
    size_t n = 0;
    for (const auto& [begin, by_conn] : backoffs) {
      n += by_conn.size();
    }
    return n;
  }

  bool empty() const {
    return backoffs.empty();
  }

private:
  using by_conn_t = std::map<conn_key_t, Backoff>;

  /// lift one backoff (unless already lifted), adding it to 'lifted'. Removed
  /// if acked, otherwise kept (DELETING) until its ack.
  /// Returns the iterator to the next one
  static typename by_conn_t::iterator lift(
    by_conn_t& by_conn,
    typename by_conn_t::iterator q,
    std::vector<Backoff>& lifted) {
    auto& b = q->second;
    if (b.state == Backoff::state_t::DELETING) {
      return std::next(q);
    }
    lifted.push_back(b);
    if (b.state == Backoff::state_t::NEW) {
      b.state = Backoff::state_t::DELETING;
      return std::next(q);
    }
    return by_conn.erase(q);
  }

  /// by the object they start at, then by connection
  std::map<hobject_t, by_conn_t> backoffs;
};

} // namespace crimson::osd
