// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <stdlib.h>
#include <limits.h>
#include <sstream>
#include <regex>
#include <time.h>
#include <iterator>

#include "crush/CrushWrapper.h"

#include "include/ceph_assert.h"
#include "include/common_fwd.h"
#include "include/str_list.h"
#include "include/stringify.h"

#include "mon/Monitor.h"
#include "mon/MonMap.h"
#include "mon/HealthMonitor.h"
#include "mon/OSDMonitor.h"
#include "mon/ConfigMonitor.h"
#include "mon/PoolCreateParams.h"
#include "osd/OSDMap.h"


#include "messages/MMonCommand.h"
#include "messages/MMonHealthChecks.h"

#include "common/config_values.h"
#include "common/debug.h"
#include "common/Formatter.h"
#include "common/prime.h"

#include "crush/CrushWrapper.h"

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, this)
using namespace TOPNSPC::common;

using namespace std::literals;
using std::cerr;
using std::cout;
using std::dec;
using std::hex;
using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::setfill;
using std::string;
using std::stringstream;
using std::to_string;
using std::vector;
using std::unique_ptr;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;
using ceph::JSONFormatter;
using ceph::mono_clock;
using ceph::mono_time;
using ceph::parse_timespan;
using ceph::timespan_str;
static ostream& _prefix(std::ostream *_dout, const Monitor &mon,
                        const HealthMonitor *hmon) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name() << ").health ";
}

HealthMonitor::HealthMonitor(Monitor &m, Paxos &p, const string& service_name)
  : PaxosService(m, p, service_name)
  , quorum_checks(m, *this)
  , leader_checks(m, *this)
{
}

void HealthMonitor::init()
{
  dout(10) << __func__ << dendl;
}

void HealthMonitor::create_initial()
{
  dout(10) << __func__ << dendl;
}

void HealthMonitor::update_from_paxos(bool *need_bootstrap)
{
  version = get_last_committed();
  dout(10) << __func__ << dendl;

  bufferlist qbl;
  mon.store->get(service_name, "quorum", qbl);
  if (qbl.length()) {
    auto p = qbl.cbegin();
    quorum_checks.decode(p);
  } else {
    quorum_checks.clear();
  }

  bufferlist lbl;
  mon.store->get(service_name, "leader", lbl);
  if (lbl.length()) {
    auto p = lbl.cbegin();
    leader_checks.decode(p);
  } else {
    leader_checks.clear();
  }

  {
    bufferlist bl;
    mon.store->get(service_name, "mutes", bl);
    if (bl.length()) {
      auto p = bl.cbegin();
      decode(mutes, p);
    } else {
      mutes.clear();
    }
  }

  dout(20) << "dump:";
  JSONFormatter jf(true);
  jf.open_object_section("health");
  jf.open_object_section("quorum_health");
  for (auto& [rank, checks] : quorum_checks.get_map()) {
    string s = string("mon.") + stringify(rank);
    jf.dump_object(s.c_str(), checks);
  }
  jf.close_section();
  jf.dump_object("leader_health", leader_checks.get_map());
  jf.close_section();
  jf.flush(*_dout);
  *_dout << dendl;
}

void HealthMonitor::create_pending()
{
  dout(10) << " " << version << dendl;
  pending_mutes = mutes;
}

void health_monitor_detail::rebuild_health_checks(
  health_check_map_t& pending_health,
  const std::map<int, health_check_map_t>& quorum_checks,
  const health_check_map_t& leader_checks,
  const MonMap& monmap)
{
  // Rebuild the aggregate from the current per-member and leader checks.
  pending_health.clear();
  // combine per-mon details carefully...
  map<string,set<string>> names; // code -> <mon names>
  for (auto& [rank, check_map] : quorum_checks) {
    for (auto q : check_map.checks) {
      names[q.first].insert(monmap.get_name(rank));
    }
    pending_health.merge(check_map);
  }
  for (auto &p : pending_health.checks) {
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%hasorhave%"),
      names[p.first].size() > 1 ? "have" : "has");
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%names%"), stringify(names[p.first]));
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%plurals%"),
      names[p.first].size() > 1 ? "s" : "");
    p.second.summary = std::regex_replace(
      p.second.summary,
      std::regex("%isorare%"),
      names[p.first].size() > 1 ? "are" : "is");
  }
  pending_health.merge(leader_checks);
}

bool health_monitor_detail::health_checks_are_current(
  const health_check_map_t& current_health,
  const std::map<int, health_check_map_t>& quorum_checks,
  const health_check_map_t& leader_checks,
  const MonMap& monmap)
{
  auto rebuilt_health = current_health;
  rebuild_health_checks(
    rebuilt_health, quorum_checks, leader_checks, monmap);
  return rebuilt_health == current_health;
}

void HealthMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  ++version;
  dout(10) << " " << version << dendl;
  put_last_committed(t, version);

  bufferlist qbl;
  encode(quorum_checks.get_pending_map(), qbl);
  t->put(service_name, "quorum", qbl);
  bufferlist lbl;
  encode(leader_checks.get_pending_map(), lbl);
  t->put(service_name, "leader", lbl);
  {
    bufferlist bl;
    encode(pending_mutes, bl);
    t->put(service_name, "mutes", bl);
  }

  auto& pending_health = get_health_checks_pending_writeable();

  /* populate leader_health health checks */
  check_leader_health();
  health_monitor_detail::rebuild_health_checks(
    pending_health, quorum_checks.get_pending_map(),
    leader_checks.get_pending_map(), *mon.monmap);
}

version_t HealthMonitor::get_trim_to() const
{
  // we don't actually need *any* old states, but keep a few.
  if (version > 5) {
    return version - 5;
  }
  return 0;
}

bool HealthMonitor::preprocess_query(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    return preprocess_command(op);
  case MSG_MON_HEALTH_CHECKS:
    return false;
  default:
    mon.no_reply(op);
    derr << "Unhandled message type " << m->get_type() << dendl;
    return true;
  }
}

bool HealthMonitor::prepare_update(MonOpRequestRef op)
{
  Message *m = op->get_req();
  dout(7) << "prepare_update " << *m
	  << " from " << m->get_orig_source_inst() << dendl;
  switch (m->get_type()) {
  case MSG_MON_HEALTH_CHECKS:
    return prepare_health_checks(op);
  case MSG_MON_COMMAND:
    return prepare_command(op);
  default:
    return false;
  }
}

bool HealthMonitor::preprocess_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  std::stringstream ss;
  bufferlist rdata;

  cmdmap_t cmdmap;
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  MonSession *session = op->get_session();
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", rdata,
		       get_last_committed());
    return true;
  }
  // more sanity checks
  try {
    string format;
    cmd_getval(cmdmap, "format", format);
    string prefix;
    cmd_getval(cmdmap, "prefix", prefix);
  } catch (const bad_cmd_get& e) {
    mon.reply_command(op, -EINVAL, e.what(), rdata, get_last_committed());
    return true;
  }
  return false;
}

bool HealthMonitor::prepare_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();

  std::stringstream ss;
  bufferlist rdata;

  cmdmap_t cmdmap;
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  MonSession *session = op->get_session();
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", rdata, get_last_committed());
    return true;
  }

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);

  int r = 0;

  if (prefix == "health mute") {
    string code;
    bool sticky = false;
    if (!cmd_getval(cmdmap, "code", code) ||
	code == "") {
      r = -EINVAL;
      ss << "must specify an alert code to mute";
      goto out;
    }
    cmd_getval(cmdmap, "sticky", sticky);
    string ttl_str;
    utime_t ttl;
    std::chrono::seconds secs;
    if (cmd_getval(cmdmap, "ttl", ttl_str)) {
      try {
        secs = parse_timespan(ttl_str);
        if (secs == 0s) {
          throw std::invalid_argument("timespan = 0");
        }
      } catch (const std::invalid_argument& e) {
        ss << "invalid duration: " << ttl_str << " (" << e.what() << ")";
        r = -EINVAL;
        goto out;
      }
      
      ttl = ceph_clock_now();
      ttl += std::chrono::duration<double>(secs).count();
    }
    health_check_map_t all;
    gather_all_health_checks(&all);
    string summary;
    int64_t count = 0;
    if (!sticky) {
      auto p = all.checks.find(code);
      if (p == all.checks.end()) {
	r = -ENOENT;
	ss << "health alert " << code << " is not currently raised";
	goto out;
      }
      count = p->second.count;
      summary = p->second.summary;
    }
    auto& m = pending_mutes[code];
    m.code = code;
    m.ttl = ttl;
    m.sticky = sticky;
    m.summary = summary;
    m.count = count;
  } else if (prefix == "health unmute") {
    string code;
    if (cmd_getval(cmdmap, "code", code)) {
      pending_mutes.erase(code);
    } else {
      pending_mutes.clear();
    }
  } else {
    ss << "Command '" << prefix << "' not implemented!";
    r = -ENOSYS;
  }

out:
  dout(4) << __func__ << " done, r=" << r << dendl;
  /* Compose response */
  string rs;
  getline(ss, rs);

  if (r >= 0) {
    // success.. delay reply
    wait_for_commit(op, new Monitor::C_Command(mon, op, r, rs,
					      get_last_committed() + 1));
    return true;
  } else {
    // reply immediately
    mon.reply_command(op, r, rs, rdata, get_last_committed());
    return false;
  }
}

bool HealthMonitor::prepare_health_checks(MonOpRequestRef op)
{
  auto m = op->get_req<MMonHealthChecks>();
  // no need to check if it's changed, the peon has done so
  auto rank = m->get_source().num();
  auto& pending = quorum_checks.get_pending_map_writeable();
  pending[rank] = std::move(m->health_checks);
  return true;
}

void HealthMonitor::tick()
{
  if (!is_active()) {
    return;
  }
  dout(10) << __func__ << dendl;
  bool changed = false;
  if (check_member_health()) {
    changed = true;
  }
  if (!mon.is_leader()) {
    return;
  }
  if (check_leader_health()) {
    changed = true;
  }
  // A previous election can leave the aggregate out of sync with its sources.
  if (!health_monitor_detail::health_checks_are_current(
        get_health_checks(), quorum_checks.get_map(),
        leader_checks.get_map(), *mon.monmap)) {
    changed = true;
  }
  if (check_mutes()) {
    changed = true;
  }
  if (changed) {
    propose_pending();
  }
}

bool HealthMonitor::check_mutes()
{
  bool changed = false;
  auto now = ceph_clock_now();
  health_check_map_t all;
  gather_all_health_checks(&all);
  auto p = pending_mutes.begin();
  while (p != pending_mutes.end()) {
    if (p->second.ttl != utime_t() &&
	p->second.ttl <= now) {
      mon.clog->info() << "Health alert mute " << p->first
			<< " cleared (passed TTL " << p->second.ttl << ")";
      p = pending_mutes.erase(p);
      changed = true;
      continue;
    }
    if (!p->second.sticky) {
      auto q = all.checks.find(p->first);
      if (q == all.checks.end()) {
	mon.clog->info() << "Health alert mute " << p->first
			  << " cleared (health alert cleared)";
	p = pending_mutes.erase(p);
	changed = true;
	continue;
      }
      if (p->second.count) {
	// count-based mute
	if (q->second.count > p->second.count) {
	  mon.clog->info() << "Health alert mute " << p->first
			    << " cleared (count increased from " << p->second.count
			    << " to " << q->second.count << ")";
	  p = pending_mutes.erase(p);
	  changed = true;
	  continue;
	}
	if (q->second.count < p->second.count) {
	  // rachet down the mute
	  dout(10) << __func__ << " mute " << p->first << " count "
		   << p->second.count << " -> " << q->second.count
		   << dendl;
	  p->second.count = q->second.count;
	  changed = true;
	}
      } else {
	// summary-based mute
	if (p->second.summary != q->second.summary) {
	  mon.clog->info() << "Health alert mute " << p->first
			    << " cleared (summary changed)";
	  p = pending_mutes.erase(p);
	  changed = true;
	  continue;
	}
      }
    }
    ++p;
  }
  return changed;
}

void HealthMonitor::gather_all_health_checks(health_check_map_t *all)
{
  for (auto& svc : mon.paxos_service) {
    all->merge(svc->get_health_checks());
  }
}

health_status_t HealthMonitor::get_health_status(
  bool want_detail,
  Formatter *f,
  std::string *plain,
  const char *sep1,
  const char *sep2)
{
  health_check_map_t all;
  gather_all_health_checks(&all);
  health_status_t r = HEALTH_OK;
  for (auto& p : all.checks) {
    if (!mutes.count(p.first)) {
      if (r > p.second.severity) {
	r = p.second.severity;
      }
    }
  }
  if (f) {
    f->open_object_section("health");
    f->dump_stream("status") << r;
    f->open_object_section("checks");
    for (auto& p : all.checks) {
      f->open_object_section(p.first.c_str());
      p.second.dump(f, want_detail);
      f->dump_bool("muted", mutes.count(p.first));
      f->close_section();
    }
    f->close_section();
    f->open_array_section("mutes");
    for (auto& p : mutes) {
      f->dump_object("mute", p.second);
    }
    f->close_section();
    f->close_section();
  } else {
    auto now = ceph_clock_now();
    // one-liner: HEALTH_FOO[ thing1[; thing2 ...]]
    string summary;
    for (auto& p : all.checks) {
      if (!mutes.count(p.first)) {
	if (!summary.empty()) {
	  summary += sep2;
	}
	summary += p.second.summary;
      }
    }
    *plain = stringify(r);
    if (summary.size()) {
      *plain += sep1;
      *plain += summary;
    }
    if (!mutes.empty()) {
      if (summary.size()) {
	*plain += sep2;
      } else {
	*plain += sep1;
      }
      *plain += "(muted:";
      for (auto& p : mutes) {
	*plain += " ";
	*plain += p.first;
	if (p.second.ttl) {
	  if (p.second.ttl > now) {
	    auto left = p.second.ttl;
	    left -= now;
	    *plain += "("s + utimespan_str(left) + ")";
	  } else {
	    *plain += "(0s)";
	  }
	}
      }
      *plain += ")";
    }
    *plain += "\n";
    // detail
    if (want_detail) {
      for (auto& p : all.checks) {
	auto q = mutes.find(p.first);
	if (q != mutes.end()) {
	  *plain += "(MUTED";
	  if (q->second.ttl != utime_t()) {
	    if (q->second.ttl > now) {
	      auto left = q->second.ttl;
	      left -= now;
	      *plain += " ttl ";
	      *plain += utimespan_str(left);
	    } else {
	      *plain += "0s";
	    }
	  }
	  if (q->second.sticky) {
	    *plain += ", STICKY";
	  }
	  *plain += ") ";
	}
	*plain += "["s + short_health_string(p.second.severity) + "] " +
	  p.first + ": " + p.second.summary + "\n";
	for (auto& d : p.second.detail) {
	  *plain += "    ";
	  *plain += d;
	  *plain += "\n";
	}
      }
    }
  }
  return r;
}

bool HealthMonitor::check_member_health()
{
  dout(20) << __func__ << dendl;
  bool changed = false;
  const auto max = g_conf().get_val<uint64_t>("mon_health_max_detail");

  // snapshot of usage
  DataStats stats;
  get_fs_stats(stats.fs_stats, g_conf()->mon_data.c_str());
  map<string,uint64_t> extra;
  uint64_t store_size = mon.store->get_estimated_size(extra);
  ceph_assert(store_size > 0);
  stats.store_stats.bytes_total = store_size;
  stats.store_stats.bytes_sst = extra["sst"];
  stats.store_stats.bytes_log = extra["log"];
  stats.store_stats.bytes_misc = extra["misc"];
  stats.last_update = ceph_clock_now();
  dout(10) << __func__ << " avail " << stats.fs_stats.avail_percent << "%"
	   << " total " << byte_u_t(stats.fs_stats.byte_total)
	   << ", used " << byte_u_t(stats.fs_stats.byte_used)
	   << ", avail " << byte_u_t(stats.fs_stats.byte_avail) << dendl;

  if (mon.logger) {
    mon.logger->set(l_mon_data_disk_total_bytes, stats.fs_stats.byte_total);
    mon.logger->set(l_mon_data_disk_avail_bytes, stats.fs_stats.byte_avail);
    mon.logger->set(l_mon_data_disk_avail_percent, stats.fs_stats.avail_percent);
    mon.logger->set(l_mon_db_total_bytes, stats.store_stats.bytes_total);
  }

  // MON_DISK_{LOW,CRIT,BIG}
  health_check_map_t next;
  if (stats.fs_stats.avail_percent <= g_conf()->mon_data_avail_crit) {
    stringstream ss, ss2;
    ss << "mon%plurals% %names% %isorare% very low on available space";
    auto& d = next.add("MON_DISK_CRIT", HEALTH_ERR, ss.str(), 1);
    ss2 << "mon." << mon.name << " has " << stats.fs_stats.avail_percent
	<< "% avail";
    d.detail.push_back(ss2.str());
  } else if (stats.fs_stats.avail_percent <= g_conf()->mon_data_avail_warn) {
    stringstream ss, ss2;
    ss << "mon%plurals% %names% %isorare% low on available space";
    auto& d = next.add("MON_DISK_LOW", HEALTH_WARN, ss.str(), 1);
    ss2 << "mon." << mon.name << " has " << stats.fs_stats.avail_percent
	<< "% avail";
    d.detail.push_back(ss2.str());
  }
  if (stats.store_stats.bytes_total >= g_conf()->mon_data_size_warn) {
    stringstream ss, ss2;
    ss << "mon%plurals% %names% %isorare% using a lot of disk space";
    auto& d = next.add("MON_DISK_BIG", HEALTH_WARN, ss.str(), 1);
    ss2 << "mon." << mon.name << " is "
	<< byte_u_t(stats.store_stats.bytes_total)
	<< " >= mon_data_size_warn ("
	<< byte_u_t(g_conf()->mon_data_size_warn) << ")";
    d.detail.push_back(ss2.str());
  }

  // OSD_NO_DOWN_OUT_INTERVAL
  {
    // Warn if 'mon_osd_down_out_interval' is set to zero.
    // Having this option set to zero on the leader acts much like the
    // 'noout' flag.  It's hard to figure out what's going wrong with clusters
    // without the 'noout' flag set but acting like that just the same, so
    // we report a HEALTH_WARN in case this option is set to zero.
    // This is an ugly hack to get the warning out, but until we find a way
    // to spread global options throughout the mon cluster and have all mons
    // using a base set of the same options, we need to work around this sort
    // of things.
    // There's also the obvious drawback that if this is set on a single
    // monitor on a 3-monitor cluster, this warning will only be shown every
    // third monitor connection.
    if (g_conf()->mon_warn_on_osd_down_out_interval_zero &&
        g_conf()->mon_osd_down_out_interval == 0) {
      ostringstream ss, ds;
      ss << "mon%plurals% %names% %hasorhave% mon_osd_down_out_interval set to 0";
      auto& d = next.add("OSD_NO_DOWN_OUT_INTERVAL", HEALTH_WARN, ss.str(), 1);
      ds << "mon." << mon.name << " has mon_osd_down_out_interval set to 0";
      d.detail.push_back(ds.str());
    }
  }

  // AUTH_INSECURE_GLOBAL_ID_RECLAIM
  if (g_conf().get_val<bool>("mon_warn_on_insecure_global_id_reclaim") &&
      g_conf().get_val<bool>("auth_allow_insecure_global_id_reclaim")) {
    // Warn if there are any clients that are insecurely renewing their global_id
    std::lock_guard l(mon.session_map_lock);
    list<std::string> detail;
    for (auto p = mon.session_map.sessions.begin();
	 p != mon.session_map.sessions.end();
	 ++p) {
      if ((*p)->global_id_status == global_id_status_t::RECLAIM_INSECURE) {
	ostringstream ds;
	ds << (*p)->entity_name << " at " << (*p)->addrs
	   << " is using insecure global_id reclaim";
	detail.push_back(ds.str());
	if (detail.size() >= max) {
	  detail.push_back("...");
	  break;
	}
      }
    }
    if (!detail.empty()) {
      ostringstream ss;
      ss << "client%plurals% %isorare% using insecure global_id reclaim";
      auto& d = next.add("AUTH_INSECURE_GLOBAL_ID_RECLAIM", HEALTH_WARN, ss.str(),
			 detail.size());
      d.detail.swap(detail);
    }
  }
  // AUTH_INSECURE_GLOBAL_ID_RECLAIM_ALLOWED
  if (g_conf().get_val<bool>("mon_warn_on_insecure_global_id_reclaim_allowed") &&
      g_conf().get_val<bool>("auth_allow_insecure_global_id_reclaim")) {
    ostringstream ss, ds;
    ss << "mon%plurals% %isorare% allowing insecure global_id reclaim";
    auto& d = next.add("AUTH_INSECURE_GLOBAL_ID_RECLAIM_ALLOWED", HEALTH_WARN, ss.str(), 1);
    ds << "mon." << mon.name << " has auth_allow_insecure_global_id_reclaim set to true";
    d.detail.push_back(ds.str());
  }

  // POOL_DEFAULT_CONFIG_OVERRIDE
  {
    const ConfigMap& config_map = mon.configmon()->get_config_map();
    auto global_value = [&](const string& name) -> std::optional<string> {
      auto [first, last] = config_map.global.options.equal_range(name);
      for (auto i = first; i != last; ++i) {
        if (i->second.mask.empty()) {
          return i->second.raw_value;
        }
      }
      return std::nullopt;
    };
    list<string> detail;
    for (const auto& [name, section] :
           mon.configmon()->pool_default_db_overrides()) {
      if (global_value(name)) {
        detail.push_back(name + " is set in section " + section +
                         " of the configuration database");
      }
    }
    for (const auto& name :
           local_pool_default_overrides(g_conf().get_config_values())) {
      auto global = global_value(name);
      string local;
      g_conf().get_val(name, &local);
      if (global && *global != local) {
        detail.push_back("mon." + mon.name + " has " + name + " = " + local +
                         " in its local configuration; the global value is " +
                         *global);
      }
    }
    if (!detail.empty()) {
      ostringstream ss;
      ss << "mon%plurals% %names% %hasorhave% pool creation defaults that "
         << "override their global values";
      auto& d = next.add("POOL_DEFAULT_CONFIG_OVERRIDE", HEALTH_WARN, ss.str(),
                         detail.size());
      d.detail.swap(detail);
    }
  }

  {
    auto& current_quorum_checks = quorum_checks.get_map();
    auto p = current_quorum_checks.find(mon.rank);
    if (p == current_quorum_checks.end()) {
      if (next.empty()) {
        return false;
      }
    } else {
      if (p->second == next) {
        return false;
      }
    }
  }

  if (mon.is_leader()) {
    // prepare to propose
    auto& pending_quorum_checks = quorum_checks.get_pending_map_writeable();
    pending_quorum_checks[mon.rank] = next;
    changed = true;
  } else {
    // tell the leader
    mon.send_mon_message(new MMonHealthChecks(next), mon.get_leader());
  }

  return changed;
}

bool HealthMonitor::check_leader_health()
{
  dout(20) << __func__ << dendl;
  bool changed = false;

  // prune quorum_health
  {
    auto& qset = mon.get_quorum();
    auto& pending_quorum_checks = quorum_checks.get_pending_map_writeable();
    auto p = pending_quorum_checks.begin();
    while (p != pending_quorum_checks.end()) {
      if (qset.count(p->first) == 0) {
	p = pending_quorum_checks.erase(p);
	changed = true;
      } else {
	++p;
      }
    }
  }

  auto& pending = leader_checks.get_pending_map_writeable();
  pending.clear(); /* start over */

 // DAEMON_OLD_VERSION
  if (g_conf().get_val<bool>("mon_warn_on_older_version")) {
    check_for_older_version(&pending);
  }
  std::set<std::string> mons_down;
  // MON_DOWN
  check_for_mon_down(&pending, mons_down);
  // MON_NETSPLIT
  check_netsplit(&pending, mons_down);
  // MON_CLOCK_SKEW
  check_for_clock_skew(&pending);
  // MON_MSGR2_NOT_ENABLED
  if (g_conf().get_val<bool>("mon_warn_on_msgr2_not_enabled")) {
    check_if_msgr2_enabled(&pending);
  }
  // MS_PFS_NOT_ENFORCED
  if (g_conf().get_val<bool>("mon_warn_on_ms_pfs_not_enforced")) {
    check_if_ms_pfs_enforced(&pending);
  }
  // STRETCH MODE
  check_mon_crush_loc_stretch_mode(&pending);

  //CHECK_ERASURE_CODE_PROFILE
  check_erasure_code_profiles(&pending);

  // MON_COLOCATED
  if (g_conf().get_val<bool>("mon_warn_on_colocated_monitors")) {
    check_for_colocated_monitors(&pending);
  }

  if (pending != leader_checks.get_map()) {
    changed = true;
  }
  return changed;
}

void HealthMonitor::check_for_colocated_monitors(health_check_map_t *checks)
{
  std::unordered_map<std::string, std::vector<std::string>> unique_addrs;
  for (auto& [mon_id, mon_info] : mon.monmap->mon_info) {
    std::string ip = mon_info.public_addrs.msgr2_addr().ip_only_to_str();
    unique_addrs[ip].push_back(mon_id);
  }

  bool has_colocated_mon = false;
  ostringstream ss, ds;
  for (const auto& [ip, mon_ids]: unique_addrs) {
    unsigned size = mon_ids.size();
    if (size > 1) {
      has_colocated_mon = true;
      fmt::print(ss, "{} monitors ({}) share the same ip = {}\n",
                 size, fmt::join(mon_ids, ","), ip);
      for (const auto& name: mon_ids) {
        ds << "mon." << name << " is on the same node as another monitor\n";
      }
    }
  }
  
  if (has_colocated_mon) {
    auto& d = checks->add("MON_COLOCATED", HEALTH_WARN, ss.str(), 1);
    d.detail.push_back(ds.str());
  }
}

void HealthMonitor::check_for_older_version(health_check_map_t *checks)
{
  static ceph::coarse_mono_time old_version_first_time =
    ceph::coarse_mono_clock::zero();

  auto now = ceph::coarse_mono_clock::now();
  if (ceph::coarse_mono_clock::is_zero(old_version_first_time)) {
    old_version_first_time = now;
  }
  const auto warn_delay = g_conf().get_val<std::chrono::seconds>("mon_warn_older_version_delay");
  if (now - old_version_first_time > warn_delay) {
    std::map<string, std::list<string> > all_versions;
    mon.get_all_versions(all_versions);
    if (all_versions.size() > 1) {
      dout(20) << __func__ << " all_versions=" << all_versions << dendl;
      // The last entry has the largest version
      dout(20) << __func__ << " highest version daemon count "
	       << all_versions.rbegin()->second.size() << dendl;
      // Erase last element (the highest version running)
      all_versions.erase(all_versions.rbegin()->first);
      ceph_assert(all_versions.size() > 0);
      ostringstream ss;
      unsigned daemon_count = 0;
      for (auto& g : all_versions) {
	daemon_count += g.second.size();
      }
      int ver_count = all_versions.size();
      ceph_assert(!(daemon_count == 1 && ver_count != 1));
      ss << "There " << (daemon_count == 1 ? "is a daemon" : "are daemons")
	 << " running " << (ver_count > 1 ? "multiple old versions" : "an older version")  << " of ceph";
      health_status_t status;
      if (ver_count > 1)
	status = HEALTH_ERR;
      else
	status = HEALTH_WARN;
      auto& d = checks->add("DAEMON_OLD_VERSION", status, ss.str(), all_versions.size());
      for (auto& g : all_versions) {
	ostringstream ds;
	for (auto& i : g.second) { // Daemon list
	  ds << i << " ";
	}
	ds << (g.second.size() == 1 ? "is" : "are")
	   << " running an older version of ceph: " << g.first;
	d.detail.push_back(ds.str());
      }
    } else {
      old_version_first_time = ceph::coarse_mono_clock::zero();
    }
  }
}

void HealthMonitor::check_for_mon_down(health_check_map_t *checks, std::set<std::string> &mon_downs)
{
  int max = mon.monmap->size();
  int actual = mon.get_quorum().size();
  const auto mon_down_mkfs_grace = g_conf().get_val<std::chrono::seconds>("mon_down_mkfs_grace");
  const auto mon_down_uptime_grace = g_conf().get_val<std::chrono::seconds>("mon_down_uptime_grace");
  const auto mon_down_added_grace = g_conf().get_val<std::chrono::seconds>("mon_down_added_grace");

  const auto rcnow = ceph::real_clock::now();
  const auto created = mon.monmap->created.to_real_time();
  const auto mcnow = ceph::coarse_mono_clock::now();
  const auto starttime = mon.get_starttime();

  if (actual < max && ((rcnow - created) > mon_down_mkfs_grace) && ((mcnow - starttime) > mon_down_uptime_grace)) {
    auto q = mon.get_quorum();
    std::list<std::string> details;
    for (int i=0; i<max; i++) {
      if (q.count(i) == 0) {
        ostringstream ss;
        std::string mon_name = mon.monmap->get_name(i);
        auto const& info = mon.monmap->get(mon_name);
        if ((rcnow - info.time_added) > mon_down_added_grace) {
          mon_downs.insert(mon_name);
	  ss << "mon." << mon_name << " (rank " << i
	     << ") addr " << mon.monmap->get_addrs(i)
	     << " is down (out of quorum)";
	  details.push_back(ss.str());
        }
      }
    }
    if (details.size()) {
      ostringstream ss;
      ss << (max-actual) << "/" << max << " mons down, quorum " << mon.get_quorum_names();
      auto& d = checks->add("MON_DOWN", HEALTH_WARN, ss.str(), max - actual);
      d.detail = std::move(details);
    }
  }
}

void HealthMonitor::check_for_clock_skew(health_check_map_t *checks)
{
  if (!mon.timecheck_skews.empty()) {
    list<string> warns;
    list<string> details;
    for (auto& i : mon.timecheck_skews) {
      double skew = i.second;
      double latency = mon.timecheck_latencies[i.first];
      string name = mon.monmap->get_name(i.first);
      ostringstream tcss;
      health_status_t tcstatus = mon.timecheck_status(tcss, skew, latency);
      if (tcstatus != HEALTH_OK) {
	warns.push_back(name);
	ostringstream tmp_ss;
	tmp_ss << "mon." << name << " " << tcss.str()
	       << " (latency " << latency << "s)";
	details.push_back(tmp_ss.str());
      }
    }
    if (!warns.empty()) {
      ostringstream ss;
      ss << "clock skew detected on";
      while (!warns.empty()) {
	ss << " mon." << warns.front();
	warns.pop_front();
	if (!warns.empty())
	  ss << ",";
      }
      auto& d = checks->add("MON_CLOCK_SKEW", HEALTH_WARN, ss.str(), details.size());
      d.detail.swap(details);
    }
  }
}

void HealthMonitor::check_if_msgr2_enabled(health_check_map_t *checks)
{
  if (g_conf().get_val<bool>("ms_bind_msgr2") &&
      mon.monmap->get_required_features().contains_all(
	ceph::features::mon::FEATURE_NAUTILUS)) {
    list<string> details;
    for (auto& i : mon.monmap->mon_info) {
      if (!i.second.public_addrs.has_msgr2()) {
	ostringstream ds;
	ds << "mon." << i.first << " is not bound to a msgr2 port, only "
	   << i.second.public_addrs;
	details.push_back(ds.str());
      }
    }
    if (!details.empty()) {
      ostringstream ss;
      ss << details.size() << " monitors have not enabled msgr2";
      auto &d = checks->add("MON_MSGR2_NOT_ENABLED", HEALTH_WARN, ss.str(),
			    details.size());
      d.detail.swap(details);
    }
  }
}

// ms_pfs = require only refuses msgr2 connections in a secure mode without
// a key exchange.  Tell the admin what lets a peer connect without
// encryption at all: a crc mode that the accepting side allows (see
// AuthRegistry::get_supported_methods(); what clients list only matters if
// the server allows it too), or msgr1.
void HealthMonitor::check_if_ms_pfs_enforced(health_check_map_t *checks)
{
  if (g_conf().get_val<string>("ms_pfs") != "require") {
    return;
  }
  list<string> details;
  for (const char* option : {"ms_mon_cluster_mode", "ms_mon_service_mode",
                             "ms_cluster_mode", "ms_service_mode"}) {
    const auto modes = g_conf().get_val<string>(option);
    const auto v = get_str_vec(modes);
    if (std::find(v.begin(), v.end(), "crc") != v.end()) {
      ostringstream ds;
      ds << option << " = '" << modes << "' allows unencrypted crc connections";
      details.push_back(ds.str());
    }
  }
  if (g_conf().get_val<bool>("ms_bind_msgr1")) {
    details.push_back("ms_bind_msgr1 = true allows unencrypted msgr1"
                      " connections to daemons");
  }
  for (auto& [name, info] : mon.monmap->mon_info) {
    const auto& addrs = info.public_addrs.v;
    if (std::any_of(addrs.begin(), addrs.end(),
                    [](const auto& a) { return a.is_legacy(); })) {
      ostringstream ds;
      ds << "mon." << name << " has a msgr1 address in the monmap: "
         << info.public_addrs;
      details.push_back(ds.str());
    }
  }
  if (!details.empty()) {
    auto& d = checks->add(
      "MS_PFS_NOT_ENFORCED", HEALTH_WARN,
      "ms_pfs = require, but connections without forward secrecy are"
      " still allowed", details.size());
    d.detail.swap(details);
  }
}

void HealthMonitor::check_mon_crush_loc_stretch_mode(health_check_map_t *checks)
{
  // Check if the CRUSH location exists for all MONs
  if (!mon.monmap->stretch_mode_enabled){
    return;
  }
  list<string> details;
  for (auto& i : mon.monmap->mon_info) {
    // Skip the tiebreaker monitor
    if (i.second.name == mon.monmap->tiebreaker_mon) {
      continue;
    }
    for (auto& pair : i.second.crush_loc){
      if (!mon.osdmon()->osdmap.crush->name_exists(pair.second)) {
        ostringstream ds;
        ds << "CRUSH location " << pair.second << " does not exist";
        details.push_back(ds.str());
      }
    }
  }
  // WARN in ceph -s if the CRUSH location does not exist
  if (!details.empty()) {
    ostringstream ss;
    ss << details.size() << " monitor(s) have nonexistent CRUSH location";
    auto &d = checks->add("NONEXISTENT_MON_CRUSH_LOC_STRETCH_MODE", HEALTH_WARN, ss.str(),
                details.size());
    d.detail.swap(details);
  }
}

void HealthMonitor::check_netsplit(health_check_map_t *checks, std::set<std::string> &mons_down)
{
  /**
  * Check for netsplits between monitors and report them in a topology-aware manner
  *
  * This function detects network partitions between monitors and reports them as:
  * - Location-level netsplits: When ALL monitors in one location cannot communicate
  *   with ALL monitors in another location, this is reported as a location-level 
  *   netsplit (e.g., "Netsplit detected between dc1 and dc2")
  * - Individual-level netsplits: When only specific monitors are disconnected
  *   and not following location boundaries, these are reported individually
  *   (e.g., "Netsplit detected between mon.a and mon.d")
  *
  * The function identifies the highest relevant topology level (zone, datacenter, etc.)
  * when reporting location-level netsplits, to give operators the most useful information
  * for troubleshooting network issues.
  *
  * Grace Period: Detected netsplits are not immediately reported. Instead, they are
  * tracked in pending maps and only reported as health warnings after persisting for
  * at least mon_netsplit_grace_period seconds. This prevents transient network issues
  * from generating false alarms.
  *
  * Time Complexity: O(m^2)
  * Space Complexity: O(m^2)
  * where m is the number of monitors in the monmap.
  */
  dout(20) << __func__ << dendl;
  if (mon.monmap->size() < 3) {
    dout(10) << "Insufficient monitors for netsplit detection" << dendl;
    return;
  }
  
  if (mon.monmap->strategy != MonMap::CONNECTIVITY) {
    dout(10) << "Monitor strategy is not CONNECTIVITY, skipping netsplit check" << dendl;
    return;
  }

  std::set<unsigned> mons_down_ranks;
  for (const auto& mon_name : mons_down) {
    mons_down_ranks.insert(mon.monmap->get_rank(mon_name));
  }
  // Get netsplit pairs early to avoid unnecessary work if no netsplits exist.
  // O(m^2)
  std::set<std::pair<unsigned, unsigned>> nsp_pairs = mon.elector.get_netsplit_peer_tracker(mons_down_ranks);
  if (nsp_pairs.empty()) {
    pending_mon_netsplits.clear();
    pending_location_netsplits.clear();
    current_mon_netsplits.clear();
    current_location_netsplits.clear();
    dout(30) << "No netsplit pairs found, clearing"
      << " pending_mon_netsplits, pending_location_netsplits"
      << " current_mon_netsplits, current_location_netsplits" << dendl;
    return;
  }
  // Pre-populate mon_loc_map & location_to_mons for each monitor, discarding monitors that are down,
  // and sort the crush location highest to lowest by type id in the cluster topology.
  // Sort takes O(1) since the number of locations in the cluster topology is fixed.
  // OSDMap::_build_crush_types defines the hierarchy
  // (root > region > datacenter > room > ...) which allows us to sort in
  // descending order and report netsplits at the highest (most significant)
  // level of the topology where monitors differ.
  // Time Complexity: O(m)
  // Space Complexity: O(m)
  std::map<std::string, std::set<std::string>> location_to_mons;
  std::unordered_map<std::string, std::vector<std::pair<std::string, std::string>>> mon_loc_map;
  for (auto &mon_info : mon.monmap->mon_info) {
      // Create a vector of pairs
      std::vector<std::pair<std::string, std::string>> sorted_crush_loc_vec;
      for (const auto& item : mon_info.second.crush_loc) {
        sorted_crush_loc_vec.push_back(item);
      }
      // Sort the vector by type id
      std::sort(sorted_crush_loc_vec.begin(), sorted_crush_loc_vec.end(),
          [this](const std::pair<std::string, std::string> &a,
                const std::pair<std::string, std::string> &b) {
            auto a_type_id = mon.osdmon()->osdmap.crush->get_validated_type_id(a.first);
            auto b_type_id = mon.osdmon()->osdmap.crush->get_validated_type_id(b.first);
            // Handle missing type IDs gracefully
            // If 'a' is invalid, it should come AFTER valid entries
            if (!a_type_id.has_value()) {
              dout(0) << "ERROR: Monitor CRUSH location type '" << a.first 
                      << "' not found in CRUSH map" << dendl;
              return false;
            }
            // If 'b' is invalid, it should come AFTER valid entries
            if (!b_type_id.has_value()) {
              dout(0) << "ERROR: Monitor CRUSH location type '" << b.first 
                      << "' not found in CRUSH map" << dendl;
              return true;
            }
            // Both have valid type IDs, sort by ID (higher IDs first)
            return *a_type_id > *b_type_id;
          });
      // Store in mon_loc_map
      const std::string& mon_name = mon_info.second.name;
      mon_loc_map[mon_name] = sorted_crush_loc_vec;
      // Group monitors by location of their highest CRUSH bucket-type
      // Discard monitors that are down or have no location
      if (!sorted_crush_loc_vec.empty()) {
        if (!mons_down.count(mon_name)) {
          auto& highest_loc = sorted_crush_loc_vec.front();
          location_to_mons[highest_loc.second].insert(mon_name);
        } else {
          dout(30) << "mon: " << mon_name << " is down" << dendl;
        }
      } else {
        dout(30) << "mon: " << mon_name << " has no location" << dendl;
      }
  }

  // retrieve the netsplit pairs and check for the highest common CRUSH 
  // bucket-type between the two monitors in the pair.
  auto mon_loc_map_end = mon_loc_map.end();
  std::map<std::pair<std::string, std::string>, int> location_disconnects;
  std::set<std::pair<std::string, std::string>> mon_disconnects;
  for (auto &rank_pair : nsp_pairs) {
    std::string first_mon = mon.monmap->get_name(rank_pair.first);
    std::string second_mon = mon.monmap->get_name(rank_pair.second);
    if (first_mon.empty()) {
      dout(10) << "Failed to get mon name for rank " << rank_pair.first
               << ", it might no longer exist in the monmap" << dendl;
      continue;
    }
    if (second_mon.empty()) {
      dout(10) << "Failed to get mon name for rank " << rank_pair.second
               << ", it might no longer exist in the monmap" << dendl;
      continue;
    }
    // Skip if either monitor is down ... although this should not happen
    // if the connection scores that nsp_pairs is built from is correct.
    if (mons_down.count(first_mon)) {
      dout(10) << "mon: " << first_mon
        << " is down; something is wrong with connection scores" << dendl;
      continue;
    }
    if (mons_down.count(second_mon)) {
      dout(10) << "mon: " << second_mon
        << " is down; something is wrong with connection scores" << dendl;
      continue;
    }
    // Skip if either monitor is not found in mon_loc_map
    auto first_mon_loc_it = mon_loc_map.find(first_mon);
    auto second_mon_loc_it = mon_loc_map.find(second_mon);
    if (first_mon_loc_it == mon_loc_map_end) {
      dout(10) << "Failed to locate mon: " << first_mon
               << " might no longer exist in the monmap" << dendl;
      continue;
    }
    if (second_mon_loc_it == mon_loc_map_end) {
      dout(10) << "Failed to locate mon: " << second_mon
               << " might no longer exist in the monmap" << dendl;
      continue;
    }
    // If either monitor has no location, add to the individual-level netsplit report
    if (first_mon_loc_it->second.empty() || second_mon_loc_it->second.empty()) {
      if (first_mon > second_mon) std::swap(first_mon, second_mon);
      mon_disconnects.insert({first_mon, second_mon});
      continue;
    }
    // Get the highest CRUSH bucket-type location for each monitor
    std::string first_mon_highest_loc = first_mon_loc_it->second.front().second;
    std::string second_mon_highest_loc = second_mon_loc_it->second.front().second;
    // If the monitors are in the same location, add to the individual-level netsplit report
    if (first_mon_highest_loc == second_mon_highest_loc) {
      if (first_mon > second_mon) std::swap(first_mon, second_mon);
      mon_disconnects.insert({first_mon, second_mon});
      continue;
    }
    // Else add to the location-level netsplit report
    if (first_mon_highest_loc > second_mon_highest_loc) std::swap(first_mon_highest_loc, second_mon_highest_loc);
    if (first_mon > second_mon) std::swap(first_mon, second_mon);
    // Count the disconnects between the two monitors and locations
    location_disconnects[{first_mon_highest_loc, second_mon_highest_loc}]++;
    mon_disconnects.insert({first_mon, second_mon});
  }

  std::set<std::pair<std::string, std::string>> detected_location_netsplits;
  std::set<std::pair<std::string, std::string>> detected_mon_netsplits;
  // Check for location-level netsplits and remove individual-level netsplits
  for (auto& kv : location_disconnects) {
    auto& loc_pair = kv.first; // {dc1,dc2}
    int disconnect_count = kv.second; // Number of disconnects between dc1 and dc2

    // The expected number of disconnects between two locations
    // is the product of the number of monitors in each location
    int expected_disconnects = location_to_mons[loc_pair.first].size() *
                                location_to_mons[loc_pair.second].size();

    // Report location-level netsplits
    if (disconnect_count == expected_disconnects) {
      detected_location_netsplits.insert(loc_pair);
      // Remove individual monitor disconnects between these locations
      for (const auto& mon1 : location_to_mons[loc_pair.first]) {
        for (const auto& mon2 : location_to_mons[loc_pair.second]) {
          // Normalize the order to erase the correct pair (can't use std::swap)
          mon_disconnects.erase({std::min(mon1, mon2), std::max(mon1, mon2)});
        }
      }
    }

  }
  // Report individual-level netsplits
  for (auto& mon_pair : mon_disconnects) {
    detected_mon_netsplits.insert(mon_pair);
  }
  
  // update/add/erase to pending_mon_netsplits and pending_location_netsplits
  auto now = ceph::coarse_mono_clock::now();
  auto mon_netsplit_grace_period = g_conf().get_val<std::chrono::seconds>("mon_netsplit_grace_period");
  auto pending_location_netsplits_end = pending_location_netsplits.end();
  auto pending_mon_netsplits_end = pending_mon_netsplits.end();
  list<string> details;

  // Process location-level netsplits
  for (const auto& nsp : detected_location_netsplits) {
    auto loc_it = pending_location_netsplits.find(nsp);
    if (loc_it != pending_location_netsplits_end) {
      auto elapsed = now - loc_it->second;
      if (elapsed >= mon_netsplit_grace_period) {
        // Add MON_NETSPLIT detail, erase the netsplit
        // from pending_location_netsplits and move to current_location_netsplits
        dout(20) << "Netsplit detected between " << loc_it->first.first
            << " and " << loc_it->first.second
            << ", elapsed time: " << elapsed
            << " > mon_netsplit_grace_period: " << mon_netsplit_grace_period << dendl;
        ostringstream ds;
        ds << "Netsplit detected between " << loc_it->first.first
           << " and " << loc_it->first.second;
        details.push_back(ds.str());
        pending_location_netsplits.erase(loc_it);
        current_location_netsplits[nsp] = now;
      }
    } else if (current_location_netsplits.count(nsp)) {
      // Can't find in pending_location_netsplits, but found in current_location_netsplits
      // This means the netsplit is still ongoing, so we continue reporting it
      dout(20) << "Ongoing netsplit between " << nsp.first
          << " and " << nsp.second << " duration: "
          << (now - current_location_netsplits[nsp]) << dendl;
      ostringstream ds;
      ds << "Netsplit detected between " << nsp.first
        << " and " << nsp.second;
      details.push_back(ds.str());
    } else {
      // First time seeing the location-level netsplit
      dout(20) << "First time seeing netsplit between " << nsp.first
          << " and " << nsp.second << dendl;
      // Add to pending_location_netsplits
      pending_location_netsplits[nsp] = now;
    }
  }

  // Process monitor-level netsplits
  for (const auto& mon_pair : detected_mon_netsplits) {
    auto mon_it = pending_mon_netsplits.find(mon_pair);
    if (mon_it != pending_mon_netsplits_end) {
      auto elapsed = now - mon_it->second;
      if (elapsed >= mon_netsplit_grace_period) {
        // Add MON_NETSPLIT detail, erase the netsplit
        // from pending_mon_netsplits and move to current_mon_netsplits
        dout(20) << "Netsplit detected between mon." << mon_it->first.first
            << " and mon." << mon_it->first.second
            << ", elapsed time: " << elapsed
            << " >  mon_netsplit_grace_period: " << mon_netsplit_grace_period << dendl;
        ostringstream ds;
        ds << "Netsplit detected between mon." << mon_it->first.first
          << " and mon." << mon_it->first.second;
        details.push_back(ds.str());
        pending_mon_netsplits.erase(mon_it);
        current_mon_netsplits[mon_pair] = now;
      }
    } else if (current_mon_netsplits.count(mon_pair)) {
      // Can't find in pending_mon_netsplits, but found in current_mon_netsplits
      // This means the netsplit is still ongoing, so we continue reporting it
      dout(20) << "Ongoing netsplit between mon." << mon_pair.first
               << " and mon." << mon_pair.second
               << " duration: " << (now - current_mon_netsplits[mon_pair]) << dendl;
      ostringstream ds;
      ds << "Netsplit detected between mon." << mon_pair.first
         << " and mon." << mon_pair.second;
      details.push_back(ds.str());
    } else {
      // First time seeing the monitor-level netsplit
      dout(20) << "First time seeing netsplit between mon." << mon_pair.first
               << " and mon." << mon_pair.second << dendl;
      pending_mon_netsplits[mon_pair] = now;
    }
  }

  // Report health check if any details
  if (!details.empty()) {
    ostringstream ss;
    ss << details.size() << " network partition" << (details.size() > 1 ? "s" : "") << " detected";
    auto& d = checks->add("MON_NETSPLIT", HEALTH_WARN, ss.str(), details.size());
    d.detail.swap(details);
  }

  if (mon.cct->_conf->subsys.should_gather(ceph_subsys_mon, 30)) {
    dout(30) << "mon_disconnects: {";
    bool first = true;
    for (const auto& mon_pair : mon_disconnects) {
      if (!first) *_dout << ", ";
      first = false;
      *_dout << "(" << mon_pair.first << ", " << mon_pair.second << ")";
    }
    *_dout << "}" << dendl;

    dout(30) << "location_disconnects: {";
    bool first = true;
    for (const auto& loc_pair : location_disconnects) {
      if (!first) *_dout << ", ";
      first = false;
      *_dout << "(" << loc_pair.first.first << ", " << loc_pair.first.second << "): "
             << loc_pair.second;
    }
    *_dout << "}" << dendl;

    dout(30) << "mon_loc_map: { ";
    bool outer_first = true;
    for (const auto& mon_pair : mon_loc_map) {
      if (!outer_first) *_dout << ", ";
      outer_first = false;
      *_dout << mon_pair.first << ": {";
      bool inner_first = true;
      for (const auto& loc_pair : mon_pair.second) {
        if (!inner_first) *_dout << ", ";
        inner_first = false;
        *_dout << loc_pair.first << ": " << loc_pair.second;
      }
      *_dout << "}";
    }
    *_dout << " }" << dendl;


    dout(30) << "location_to_mons: {";
    bool outer_first = true;
    for (const auto& loc_pair : location_to_mons) {
      if (!outer_first) *_dout << ", ";
      outer_first = false;
      *_dout << loc_pair.first << ": {";
      bool inner_first = true;
      for (const auto& monitor : loc_pair.second) {
        if (!inner_first) *_dout << ", ";
        inner_first = false;
        *_dout << monitor;
      }
      *_dout << "}";
    }
    *_dout << " }" << dendl;

    dout(30) << "detected_location_netsplits: {";
    bool first = true;
    for (const auto& netsplit : detected_location_netsplits) {
      if (!first) *_dout << ", ";
      *_dout << "(" << netsplit.first << ", " << netsplit.second << ")";
      first = false;
    }
    *_dout << "}" << dendl;

    dout(30) << "detected_mon_netsplits: {";
    bool first = true;
    for (const auto& netsplit : detected_mon_netsplits) {
      if (!first) *_dout << ", ";
      *_dout << "(" << netsplit.first << ", " << netsplit.second << ")";
      first = false;
    }
    *_dout << "}" << dendl;
  
    dout(30) << "pending_location_netsplits: {";
    bool first = true;
    for (const auto& netsplit : pending_location_netsplits) {
      if (!first) *_dout << ", ";
      *_dout << "(" << netsplit.first.first << ", " << netsplit.first.second
             << "): " << netsplit.second;
      first = false;
    }
    *_dout << "}" << dendl;

    dout(30) << "pending_mon_netsplits: {";
    bool first = true;
    for (const auto& netsplit : pending_mon_netsplits) {
      if (!first) *_dout << ", ";
      *_dout << "(" << netsplit.first.first << ", " << netsplit.first.second
             << "): " << netsplit.second;
      first = false;
    }
    *_dout << "}" << dendl;
  }
}

void HealthMonitor::check_erasure_code_profiles(health_check_map_t *checks)
{
  list<string> blaum_roth_details;
  list<string> deprecated_details;
  
  //This is a loop that will go through all the erasure code profiles 
  for (auto& erasure_code_profile : mon.osdmon()->osdmap.get_erasure_code_profiles()) {
    dout(20) << "check_erasure_code_profiles " << "checking " << erasure_code_profile << dendl;

    //This will look at the erasure code profiles technique is blaum_roth 
    //and will check that the w key exists
    auto technique = erasure_code_profile.second.find("technique");
    if (technique != erasure_code_profile.second.end()) {
      if (erasure_code_profile.second.at("technique") == "blaum_roth" && 
      erasure_code_profile.second.count("w") == 1) {
        //Read the w value from the profile and convert it to an int 
        int w = std::stoi(erasure_code_profile.second.at("w"));
        if ((w <= 2) || (w >= 256)) {
          ostringstream ds;
          ds << "The value of w must be greater than 2 and less than 256";
          blaum_roth_details.push_back(ds.str());
        }
        if (!is_prime(w + 1)) {
          ostringstream ds;
          ds << "w+1="<< w+1 << " for the EC profile " << erasure_code_profile.first 
            << " is not prime and could lead to data corruption";
          blaum_roth_details.push_back(ds.str());
        }
      }
    }

    // Check for plugins and techniques that are deprecated in Umbrella
    auto plugin = erasure_code_profile.second.find("plugin");
    if (plugin != erasure_code_profile.second.end()) {
      const string& plugin_name = erasure_code_profile.second.at("plugin");

      // Check if plugin is clay, shec (including legacy variants) or legacy jerasure
      if (plugin_name == "clay" ||
          plugin_name == "shec" ||
          plugin_name == "shec_generic" ||
          plugin_name == "shec_sse3" ||
          plugin_name == "shec_sse4" ||
          plugin_name == "shec_neon" ||
          plugin_name == "jerasure_generic" ||
          plugin_name == "jerasure_sse3" ||
          plugin_name == "jerasure_sse4" ||
          plugin_name == "jerasure_neon") {
        ostringstream ds;
        ds << "EC profile '" << erasure_code_profile.first
           << "' uses deprecated plugin '" << plugin_name << "'";
        deprecated_details.push_back(ds.str());
      }
      // Check if plugin is jerasure with non-reed_sol_van technique
      else if (plugin_name == "jerasure") {
        auto technique_it = erasure_code_profile.second.find("technique");
        if (technique_it != erasure_code_profile.second.end()) {
          const string& technique_name = erasure_code_profile.second.at("technique");
          if (technique_name != "reed_sol_van") {
            ostringstream ds;
            ds << "EC profile '" << erasure_code_profile.first
               << "' uses deprecated jerasure technique '" << technique_name << "'";
            deprecated_details.push_back(ds.str());
          }
        }
      }
    }
  }

  if (!blaum_roth_details.empty()) {
    ostringstream ss;
    ss << "1 or more EC profiles have a w value such that w+1 is not prime."
      << " This can result in data corruption";
    auto &d = checks->add("BLAUM_ROTH_W_IS_NOT_PRIME", HEALTH_WARN, ss.str(), blaum_roth_details.size());
    d.detail.swap(blaum_roth_details);
  }

  if (!deprecated_details.empty()) {
    ostringstream ss;
    ss << "1 or more EC profiles are using a plugin and/or technique that are "
       << "deprecated in the Umbrella release. This will be unsupported in the V release. "
       << "Migrate objects to a new pool that uses a supported plugin and technique. ";
    auto &d = checks->add("DEPRECATED_EC_PLUGIN", HEALTH_WARN, ss.str(), deprecated_details.size());
    d.detail.swap(deprecated_details);
  }
}
