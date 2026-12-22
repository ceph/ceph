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

#ifndef CEPH_LOGENTRY_H
#define CEPH_LOGENTRY_H

#include <fmt/format.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "include/types.h" // for version_t
#include "include/utime.h"
#include "include/utime_fmt.h"
#include "msg/msg_fmt.h"
#include "msg/msg_types.h"
#include "common/entity_name.h"
#include "ostream_temp.h"
#include "LRUSet.h"

#include <cstdint>
#include <functional>
#include <iostream>
#include <list>
#include <map>
#include <string>
#include <string_view>
#include <unordered_set>

namespace ceph {
  class Formatter;
}

static const std::string CLOG_CHANNEL_NONE    = "none";
static const std::string CLOG_CHANNEL_DEFAULT = "cluster";
static const std::string CLOG_CHANNEL_CLUSTER = "cluster";
static const std::string CLOG_CHANNEL_AUDIT   = "audit";

// this is the key name used in the config options for the default, e.g.
//   default=true foo=false bar=false
static const std::string CLOG_CONFIG_DEFAULT_KEY = "default";

/*
 * Given a clog log_type, return the equivalent syslog priority
 */
int clog_type_to_syslog_level(clog_type t);

clog_type string_to_clog_type(const std::string& s);
int string_to_syslog_level(std::string s);
int string_to_syslog_facility(std::string s);

std::string clog_type_to_string(clog_type t);


struct LogEntryKey {
private:
  uint64_t _hash = 0;

  void _calc_hash() {
    std::hash<entity_name_t> h;
    _hash = seq + h(rank);
  }

  entity_name_t rank;
  utime_t stamp;
  uint64_t seq = 0;

public:
  LogEntryKey() {}
  LogEntryKey(const entity_name_t& w, utime_t t, uint64_t s)
    : rank(w), stamp(t), seq(s) {
    _calc_hash();
  }

  uint64_t get_hash() const {
    return _hash;
  }

  void dump(ceph::Formatter *f) const;
  static std::list<LogEntryKey> generate_test_instances();

  friend bool operator==(const LogEntryKey& l, const LogEntryKey& r) {
    return l.rank == r.rank && l.stamp == r.stamp && l.seq == r.seq;
  }

  void encode(bufferlist& bl) const {
    using ceph::encode;
    encode(rank, bl);
    encode(stamp, bl);
    encode(seq, bl);
  }
  void decode(bufferlist::const_iterator &p) {
    using ceph::decode;
    decode(rank, p);
    decode(stamp, p);
    decode(seq, p);
  }
};
WRITE_CLASS_ENCODER(LogEntryKey)


namespace std {
template<> struct hash<LogEntryKey> {
  size_t operator()(const LogEntryKey& r) const {
    return r.get_hash();
  }
};
} // namespace std

struct LogEntry {
  EntityName name;
  entity_name_t rank;
  entity_addrvec_t addrs;
  utime_t stamp;
  uint64_t seq;
  clog_type prio;
  std::string msg;
  std::string channel;
  /**
   * The machine-readable form of msg, for consumers of the log that act on
   * its content, e.g. ceph-mgr modules; empty if the entry has none. It is
   * a JSON object made by make_payload():
   *
   *   {"type": <type>, "data": {...}}
   *
   * where type names the kind of message and the layout of data. Fields
   * are only ever added to the data of a type; an incompatible layout gets
   * a new type. msg remains the text of the entry.
   *
   * dump() writes it as a nested "payload" object. A payload that isn't
   * such an object (shouldn't happen) is dumped as a "payload_raw" string.
   */
  std::string payload;

  LogEntry() : seq(0), prio(CLOG_DEBUG) {}

  LogEntryKey key() const { return LogEntryKey(rank, stamp, seq); }

  void log_to_syslog(std::string level, std::string facility) const;

  /// a payload of the given type, its data being what dump_data() dumps
  static std::string make_payload(
    std::string_view type,
    const std::function<void(ceph::Formatter*)>& dump_data);

  void encode(ceph::buffer::list& bl, uint64_t features) const;
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<LogEntry> generate_test_instances();
  static clog_type str_to_level(std::string const &str);
  static std::string_view level_to_str(clog_type t) {
    switch (t) {
    case CLOG_DEBUG:
      return "DBG";
    case CLOG_INFO:
      return "INF";
    case CLOG_SEC:
      return "SEC";
    case CLOG_WARN:
      return "WRN";
    case CLOG_ERROR:
      return "ERR";
    case CLOG_UNKNOWN:
      return "UNKNOWN";
    }
    return "???";
  }
};
WRITE_CLASS_ENCODER_FEATURES(LogEntry)

struct LogSummary {
  version_t version;

  // ---- pre-quincy ----
  // channel -> [(seq#, entry), ...]
  std::map<std::string,std::list<std::pair<uint64_t,LogEntry>>> tail_by_channel;
  uint64_t seq = 0;
  std::unordered_set<LogEntryKey> keys;

  // ---- quincy+ ----
  LRUSet<LogEntryKey> recent_keys;
  std::map<std::string, std::pair<uint64_t,uint64_t>> channel_info; // channel -> [begin, end)

  LogSummary() : version(0) {}

  void build_ordered_tail_legacy(std::list<LogEntry> *tail) const;

  void add_legacy(const LogEntry& e) {
    keys.insert(e.key());
    tail_by_channel[e.channel].push_back(std::make_pair(++seq, e));
  }
  void prune(size_t max) {
    for (auto& i : tail_by_channel) {
      while (i.second.size() > max) {
	keys.erase(i.second.front().second.key());
	i.second.pop_front();
      }
    }
    recent_keys.prune(max);
  }
  bool contains(const LogEntryKey& k) const {
    return keys.count(k) || recent_keys.contains(k);
  }

  void encode(ceph::buffer::list& bl, uint64_t features) const;
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<LogSummary> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(LogSummary)

inline std::ostream& operator<<(std::ostream& out, const clog_type t)
{
  switch (t) {
  case CLOG_DEBUG:
    return out << "[DBG]";
  case CLOG_INFO:
    return out << "[INF]";
  case CLOG_SEC:
    return out << "[SEC]";
  case CLOG_WARN:
    return out << "[WRN]";
  case CLOG_ERROR:
    return out << "[ERR]";
  default:
    return out << "[???]";
  }
}

std::ostream& operator<<(std::ostream& out, const LogEntry& e);

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<clog_type> : fmt::ostream_formatter {};
#endif

template <> struct fmt::formatter<EntityName> : fmt::formatter<std::string_view> {
  template <typename FormatContext>
  auto format(const EntityName& e, FormatContext& ctx) const {
    return formatter<std::string_view>::format(e.to_str(), ctx);
  }
};

template <> struct fmt::formatter<LogEntry> : fmt::formatter<std::string_view> {
  auto format(const LogEntry& e, format_context& ctx) const -> format_context::iterator;
};

#endif
