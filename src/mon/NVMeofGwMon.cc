// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <boost/tokenizer.hpp>
#include "include/stringify.h"
#include "NVMeofGwMon.h"
#include "Monitor.h"
#include "OSDMonitor.h"
#include "Paxos.h"
#include "common/errno.h"
#include "messages/MMonCommand.h"
#include "messages/MNVMeofGwBeacon.h"
#include "messages/MNVMeofGwMap.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix *_dout << "nvmeofgw " << __PRETTY_FUNCTION__ << " "

using std::string;

void NVMeofGwMon::init()
{
  dout(10) <<  "called " << dendl;
}

void NVMeofGwMon::cleanup_pending_map()
{
  dout(10) << "cleanup pending :" << pending_map  << dendl;
  pending_map.created_gws.clear();
  pending_map.fsm_timers.clear();
  pending_map.gw_epoch.clear();
  pending_map.epoch = 0;
}

void NVMeofGwMon::on_restart()
{
  dout(10) <<  "called " << dendl;
  last_beacon.clear();
  last_beacon_check = ceph::coarse_mono_clock::now();
  cleanup_pending_map();
  synchronize_last_beacon();
}


void NVMeofGwMon::synchronize_last_beacon()
{
  dout(10) << "called, is leader : " << mon.is_leader()
	   << " active " << is_active()  << dendl;
  // Initialize last_beacon to identify transitions of available
  // GWs to unavailable state
  for (auto &created_map_pair: map.created_gws) {
    const auto &group_key = created_map_pair.first;
    NvmeGwMonStates& gw_created_map = created_map_pair.second;
    for (auto& gw_created_pair: gw_created_map) {
      auto& gw_id = gw_created_pair.first;
      if (gw_created_pair.second.availability ==
	  gw_availability_t::GW_AVAILABLE) {
	dout(10) << "synchronize last_beacon for  GW :" << gw_id << dendl;
	LastBeacon lb = {gw_id, group_key};
	last_beacon[lb] = last_beacon_check;
      }
      // force send ack after nearest beacon after leader re-election
      gw_created_pair.second.beacon_index =
          g_conf().get_val<uint64_t>("mon_nvmeofgw_beacons_till_ack");
     // force send full beacon after leader election
      gw_created_pair.second.beacon_sequence = 0;
      gw_created_pair.second.beacon_sequence_ooo = true;
    }
  }
}

void NVMeofGwMon::on_shutdown()
{
  dout(10) <<  "called " << dendl;
}

void NVMeofGwMon::maybe_propose_osd_blocklist()
{
  if (!pending_map.osd_blocklist_pending) {
    return;
  }
  ceph_assert(mon.osdmon()->is_writeable());
  dout(4) << "propose OSD blocklist with NVMe-oF map epoch "
	  << pending_map.epoch << dendl;
  mon.osdmon()->request_proposal();
  pending_map.osd_blocklist_pending = false;
}

bool NVMeofGwMon::maybe_plug_paxos()
{
  if (paxos.is_plugged()) {
    return false;
  }
  paxos.plug();
  return true;
}

void NVMeofGwMon::maybe_unplug_paxos(bool plugged)
{
  if (plugged) {
    paxos.unplug();
  }
}

void NVMeofGwMon::on_active()
{
  if (!mon.is_leader() || !is_writeable()) {
    return;
  }
  bool propose = false;
  bool plugged = maybe_plug_paxos();
  pending_map.mon = &mon;
  bool modified = pending_map.reconcile_committed_blocklist(propose);
  if (pending_map.osd_blocklist_pending) {
    maybe_propose_osd_blocklist();
    force_immediate_propose();
    propose = true;
  }
  maybe_unplug_paxos(plugged);
  if (modified || propose) {
    dout(4) << "propose reconciled NVMe-oF map" << dendl;
    propose_pending();
  }
}

void NVMeofGwMon::check_beacon_timeout(ceph::coarse_mono_clock::time_point now,
     bool &propose_pending)
{
  const auto nvmegw_beacon_grace =
	  g_conf().get_val<std::chrono::seconds>("mon_nvmeofgw_beacon_grace");
  for (auto itr = last_beacon.begin(); itr != last_beacon.end(); ) {
    auto& lb = itr->first;
    auto last_beacon_time = itr->second;
    if (last_beacon_time < (now - nvmegw_beacon_grace)) {
      auto diff = now - last_beacon_time;
      int seconds = std::chrono::duration_cast<std::chrono::seconds>(diff).count();
          dout(1) << "beacon timeout for GW " << lb.gw_id << " for "
                  << seconds <<" sec" << dendl;
      int rc = pending_map.process_gw_map_gw_down(lb.gw_id, lb.group_key, propose_pending);
      if (rc != -EAGAIN) {
	itr = last_beacon.erase(itr);
	continue;
      }
    } else {
      dout(20) << "beacon live for GW " << lb.group_key <<" "<< lb.gw_id << dendl;
    }
    ++itr;
  }
  last_beacon_check = now;

  // check_beacon_timeout() is called on every beacon, so it gives much finer
  // resolution than the monitor tick (5 sec). If "skip failovers" interval of
  // some GW has expired, handle abandoned ANA groups right now (once) instead
  // of waiting for the next tick (tick still serves as a fallback).
  if (pending_map.consume_expired_skip_failovers()) {
    dout(10) << "skip-failovers just expired, handle abandoned ANA groups"
             << dendl;
    bool abandoned_propose = false;
    pending_map.handle_abandoned_ana_groups(abandoned_propose);
    propose_pending |= abandoned_propose;
  }
}

void NVMeofGwMon::tick()
{
  if (!is_active() || !mon.is_leader()) {
    dout(10) << "NVMeofGwMon leader : " << mon.is_leader()
	     << "active : " << is_active()  << dendl;
    return;
  }
  bool _propose_pending = false;
  bool plugged = maybe_plug_paxos();
  pending_map.mon = &mon;
  bool reconcile_propose = false;
  if (pending_map.reconcile_committed_blocklist(reconcile_propose)) {
    _propose_pending = true;
  }
  _propose_pending |= reconcile_propose;
  
  const auto now = ceph::coarse_mono_clock::now();
  const std::chrono::duration<double>
    mon_tick_interval(g_conf()->mon_tick_interval);

  dout(15) <<  "NVMeofGwMon leader got a tick, pending epoch "
	   << pending_map.epoch << dendl;

  // handle exception of tick overdued in order to avoid false detection of
  // overdued beacons, like it done in  MgrMonitor::tick
  if (last_beacon_check != ceph::coarse_mono_clock::zero() &&
    (now - last_beacon_check > (2 * mon_tick_interval))) { // 1 mon tick was missed
    // This case handles either local slowness (calls being delayed
    // for whatever reason) or cluster election slowness (a long gap
    // between calls while an election happened)
    dout(4) << ": resetting beacon timeouts due to mon delay "
      "(slow election?) of " << now - last_beacon_check << " seconds" << dendl;
    for (auto &i : last_beacon) {
      i.second = now;
    }
  }

  bool propose = false;

  // Periodic: check active FSM timers
  pending_map.update_active_timers(propose);
  _propose_pending |= propose;

  // Pass over all the stored beacons
  NvmeGroupKey old_group_key;
  check_beacon_timeout(now, propose);
  _propose_pending |= propose;

  BeaconSubsystems empty_subsystems;
  for (auto &[group_key, gws_states]: pending_map.created_gws) {
    BeaconSubsystems *subsystems = &empty_subsystems;
    for (auto& gw_state : gws_states) { // loop for GWs inside nqn group
      if (gw_state.second.availability == gw_availability_t::GW_AVAILABLE) {
        subsystems = &gw_state.second.subsystems;
      }
      if (subsystems->size()) { // Set subsystems to the valid value
        break;
      }
    }
    pending_map.track_deleting_gws(group_key, *subsystems, propose);
    _propose_pending |= propose;
  }

  if (mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    /* only automatically upgrade once: */
    if ((pending_map.ever_enabled_features & NVMeofGwMap::FLAG_BEACONDIFF) == 0) {
      pending_map.ever_enabled_features |= NVMeofGwMap::FLAG_BEACONDIFF;
      pending_map.published_features |= NVMeofGwMap::FLAG_BEACONDIFF;
      dout(4) << " Updating map to enable beacon-diff, features "
              << pending_map.published_features << dendl;
      _propose_pending = true;
    }
  }

  // Periodically: take care of not handled ANA groups
  pending_map.handle_abandoned_ana_groups(propose);
  _propose_pending |= propose;

  if (pending_map.osd_blocklist_pending) {
    maybe_propose_osd_blocklist();
    force_immediate_propose();
    _propose_pending = true;
  }
  maybe_unplug_paxos(plugged);

  if (_propose_pending) {
    dout(10) << "propose pending " <<dendl;
    propose_pending();
  }
}

version_t NVMeofGwMon::get_trim_to() const
{
  // we don't actually need *any* old states, but keep a few.
  int64_t max = g_conf().get_val<int64_t>("mon_max_nvmeof_epochs");
  if (map.epoch > max) {
    return map.epoch - max;
  }
  return 0;
}

/**
 * restore_pending_map_info
 * function called during new paxos epochs
 * function called to restore in pending map all data that is not serialized
 * to paxos peons. Othervise it would be overriden in "pending_map = map"
 * currently "allow_failovers_ts", "last_gw_down_ts",
 * "last_gw_map_epoch_valid", "beacon_sequence", "beacon_index" variables are restored
 */
void NVMeofGwMon::restore_pending_map_info(NVMeofGwMap & tmp_map) {
  for (auto& created_map_pair: tmp_map.created_gws) {
    auto group_key = created_map_pair.first;
    NvmeGwMonStates& gw_created_map = created_map_pair.second;
    for (auto& gw_created_pair: gw_created_map) {
      auto gw_id = gw_created_pair.first;
      auto& pending_gws_states = pending_map.created_gws[group_key];
      auto  gw_state = pending_gws_states.find(gw_id);
      if (gw_state == pending_gws_states.end()) {
        continue;
      }
      // restore not persistent information upon new epochs, including an
      // already expired value, so the expiration is handled (once)
      // by consume_expired_skip_failovers()
      pending_map.created_gws[group_key][gw_id].allow_failovers_ts =
        gw_created_pair.second.allow_failovers_ts;
      pending_map.created_gws[group_key][gw_id].last_gw_down_ts =
          gw_created_pair.second.last_gw_down_ts;
      pending_map.created_gws[group_key][gw_id].delay_failbacks_ts =
          gw_created_pair.second.delay_failbacks_ts;
      pending_map.created_gws[group_key][gw_id].last_gw_map_epoch_valid =
	  gw_created_pair.second.last_gw_map_epoch_valid;
      pending_map.created_gws[group_key][gw_id].beacon_index =
            gw_created_pair.second.beacon_index;
      pending_map.created_gws[group_key][gw_id].beacon_sequence =
            gw_created_pair.second.beacon_sequence;
      pending_map.created_gws[group_key][gw_id].beacon_sequence_ooo =
            gw_created_pair.second.beacon_sequence_ooo;
      for (auto& bl : gw_created_pair.second.blocklist_data) {
	auto pending_bl =
	  pending_map.created_gws[group_key][gw_id].blocklist_data.find(bl.first);
	if (pending_bl !=
	    pending_map.created_gws[group_key][gw_id].blocklist_data.end() &&
	    pending_bl->second.addrs.size() == 0) {
	  pending_bl->second.addrs = bl.second.addrs;
	}
      }
    }
  }
}

void NVMeofGwMon::create_pending()
{
  NVMeofGwMap tmp_map = pending_map;
  pending_map = map;// deep copy of the object
  pending_map.mon = map.mon;
  pending_map.osd_blocklist_pending = false;
  pending_map.last_blocklist_addrs = entity_addrvec_t();
  pending_map.last_blocklist_gw.clear();
  pending_map.last_blocklist_epoch = 0;
  restore_pending_map_info(tmp_map);
  pending_map.epoch++;
  dout(10) << " pending " << pending_map  << dendl;
}

void NVMeofGwMon::recreate_gw_epoch() {
  //check pending map - if exists group_key but no gw_epoch[group_key]
  //- create it and assign to epoch (offset)
  for (auto& created_map_pair: pending_map.created_gws) {
    auto group_key = created_map_pair.first;
    if (pending_map.gw_epoch.find(group_key) ==
        pending_map.gw_epoch.end()) {
      pending_map.gw_epoch[group_key] = pending_map.epoch;
      dout(10) << "recreated gw epoch for group " << group_key
           << " set epoch " << pending_map.epoch << dendl;
    }
  }
}

void NVMeofGwMon::encode_pending(MonitorDBStore::TransactionRef t)
{
  dout(10) << dendl;
  ceph_assert(get_last_committed() + 1 == pending_map.epoch);
  bufferlist bl;
  uint64_t features = mon.get_quorum_con_features();
  {
    recreate_gw_epoch();
  }
  pending_map.encode(bl, features);
  dout(10) << " has BEACON_DIFF: "
       <<  mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF) << dendl;
  put_version(t, pending_map.epoch, bl);
  put_last_committed(t, pending_map.epoch);

  //health
  auto& checks = get_health_checks_pending_writeable();
  pending_map.get_health_checks(&checks);
}

void NVMeofGwMon::update_from_paxos(bool *need_bootstrap)
{
  version_t version = get_last_committed();
  dout(20) << " has BEACON_DIFF: "
           << mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)
		   << dendl;
  if (version != map.epoch) {
    dout(10) << " NVMeGW loading version " << version
	     << " " << map.epoch << dendl;
    bufferlist bl;
    int err = get_version(version, bl);
    ceph_assert(err == 0);

    auto p = bl.cbegin();
    map.decode(p);
    if (!mon.is_leader()) {
      dout(10) << "leader map: " << map <<  dendl;
    }
    check_subs(true);
  }
}

bool NVMeofGwMon::get_gw_by_addr(const entity_addr_t &sub_addr,
     NvmeGwId &gw_id, NvmeGroupKey& group_key)
{
  for (auto& created_map_pair: map.created_gws) {
     group_key = created_map_pair.first;
     NvmeGwMonStates& gw_created_map = created_map_pair.second;
     for (auto& gw_created_pair: gw_created_map) {
       gw_id = gw_created_pair.first;
       if ((gw_created_pair.second.availability !=
          gw_availability_t::GW_CREATED) &&
          (gw_created_pair.second.addr_vect == entity_addrvec_t(sub_addr))) {
         dout(10) << "found gw-vect " << gw_created_pair.second.addr_vect
               << " GW " << gw_id << " group-key " << group_key <<  dendl;
         return true;
       }
     }
  }
  return false;
}

/**
 * check_sub_unconditional
 *
 * Unconditionally sends the next map to the subscription without referring
 * to the gw_epoch map.  Used until mon quorum supports NVMEOFHAMAP
 */
void NVMeofGwMon::check_sub_unconditional(Subscription *sub)
{
  dout(10) << "sub->next , map-epoch " << sub->next
	   << " " << map.epoch << dendl;
  if (sub->next <= map.epoch)
  {
    dout(10) << "Sending map to subscriber " << sub->session->con
	     << " " << sub->session->con->get_peer_addr() << dendl;
    sub->session->con->send_message2(make_message<MNVMeofGwMap>(map));

    if (sub->onetime) {
      mon.session_map.remove_sub(sub);
    } else {
      sub->next = map.epoch + 1;
    }
  }
}

void NVMeofGwMon::check_sub(Subscription *sub)
{
  NvmeGwId gw_id;
  NvmeGroupKey group_key;
  if (get_gw_by_addr(sub->session->con->get_peer_addr(),
      gw_id, group_key)) {
    dout(10) << "sub->next(epoch) " << sub->next << " map.gw_epoch "
       << map.gw_epoch[group_key] << dendl;
    if (sub->next <= map.gw_epoch[group_key]) {
      dout(4) << "Send unicast map to GW "<< gw_id << dendl;
      NVMeofGwMap unicast_map;
      unicast_map.created_gws[group_key][gw_id]
          = map.created_gws[group_key][gw_id];
      // respond with a map slice correspondent to the same GW
      unicast_map.epoch =  map.gw_epoch[group_key];//map.epoch;
      unicast_map.published_features =  map.published_features;
      sub->session->con->send_message2(make_message<MNVMeofGwMap>(unicast_map));
      if (sub->onetime) {
        mon.session_map.remove_sub(sub);
      } else {
        sub->next = map.gw_epoch[group_key] + 1;
      }
    }
  }
}

void NVMeofGwMon::check_subs(bool t)
{
  const std::string type = "NVMeofGw";
  dout(10) <<  "count " << mon.session_map.subs.count(type) << dendl;

  if (mon.session_map.subs.count(type) == 0) {
    return;
  }
  for (auto sub : *(mon.session_map.subs[type])) {
    dout(10) << " dump subscriber peer_addr : "
       << sub->session->con->get_peer_addr() <<  dendl;
    {
      check_sub(sub);
    }
  }
}

bool NVMeofGwMon::preprocess_query(MonOpRequestRef op)
{
  dout(20) << dendl;

  auto m = op->get_req<PaxosServiceMessage>();
  switch (m->get_type()) {
  case MSG_MNVMEOF_GW_BEACON:
    return preprocess_beacon(op);

  case MSG_MON_COMMAND:
    try {
      return preprocess_command(op);
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }

  default:
    mon.no_reply(op);
    derr << "Unhandled message type " << m->get_type() << dendl;
    return true;
  }
  return false;
}

bool NVMeofGwMon::prepare_update(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  bool r = false;
  bool plugged = maybe_plug_paxos();
  switch (m->get_type()) {
  case MSG_MNVMEOF_GW_BEACON:
    r = prepare_beacon(op);
    break;

  case MSG_MON_COMMAND:
    try {
      r = prepare_command(op);
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      r = false; /* nothing to propose! */
    }
    break;

  default:
    mon.no_reply(op);
    dout(1) << "Unhandled message type " << m->get_type() << dendl;
    r = false; /* nothing to propose! */
    break;
  }
  if (pending_map.osd_blocklist_pending) {
    maybe_propose_osd_blocklist();
    if (r) {
      force_immediate_propose();
    } else {
      // A blocklist was recorded, so the NVMe-oF map must commit with it.
      r = true;
      force_immediate_propose();
    }
  }
  maybe_unplug_paxos(plugged);
  return r;
}

bool NVMeofGwMon::nvme_gw_show_command(ceph::Formatter* f, bufferlist &rdata, const std::string  &pool,
                                      const std::string &group) {
  auto group_key = std::make_pair(pool, group);
  std::stringstream sstrm ("");
  dout(10) << "nvme-gw show  pool " << pool << " group " << group << dendl;

  f->open_object_section("common");
  f->dump_unsigned("epoch", map.epoch);
  f->dump_string("pool", pool);
  f->dump_string("group", group);
  f->dump_bool("beacon_diff_enabled",
               map.published_features & NVMeofGwMap::FLAG_BEACONDIFF);
  {
    f->dump_string("features", "LB");
    if (map.created_gws[group_key].size()) {
      time_t seconds_since_1970 = time(NULL);
      uint32_t index = ((seconds_since_1970/60) %
           map.created_gws[group_key].size());
      auto it = map.created_gws[group_key].begin();
      std::advance(it, index);
      f->dump_unsigned("rebalance_ana_group", it->second.ana_grp_id + 1);
    }
  }
  f->dump_unsigned("num gws", map.created_gws[group_key].size());
  if (map.gw_epoch.find(group_key) != map.gw_epoch.end())
    f->dump_unsigned("GW-epoch", map.gw_epoch[group_key]);
  if (map.created_gws[group_key].size() != 0) {
    sstrm << "[ ";
    NvmeGwId gw_id;
    BeaconSubsystems   *subsystems = NULL;
    for (auto& gw_created_pair: map.created_gws[group_key]) {
      gw_id = gw_created_pair.first;
      auto& st = gw_created_pair.second;
      if (st.availability != gw_availability_t::GW_DELETING) {
        // not show ana group of deleting gw in the list -
        // it is information for the GW used in rebalancing process
        sstrm << st.ana_grp_id+1 << " ";
      }
      if (st.availability == gw_availability_t::GW_AVAILABLE) {
        subsystems = &st.subsystems;
      }
    }
    sstrm << "]";
    f->dump_string("Anagrp list", sstrm.str());
    std::map<NvmeAnaGrpId, uint16_t> num_ns;
    uint16_t total_ns = 0;
    if (subsystems && subsystems->size()) {
      for (auto & subs_it:*subsystems) {
        for (auto & ns :subs_it.namespaces) {
          if (num_ns.find(ns.anagrpid) == num_ns.end()) num_ns[ns.anagrpid] = 0;
            num_ns[ns.anagrpid] +=1;
            total_ns += 1;
        }
      }
    }
    f->dump_unsigned("num-namespaces", total_ns);
    f->open_array_section("Created Gateways:");
    uint32_t i = 0;
    for (auto& gw_created_pair: map.created_gws[group_key]) {
      auto& gw_id = gw_created_pair.first;
      auto& state = gw_created_pair.second;
      i = 0;
      f->open_object_section("stat");
      f->dump_string("gw-id", gw_id);
      f->dump_unsigned("anagrp-id",state.ana_grp_id+1);
      f->dump_string("location", state.location);
      bool cleanup_in_process;
      bool is_disaster = map.is_location_in_disaster
	             (group_key, state.location, cleanup_in_process);
      if (is_disaster) {
        std::string disaster_state = (cleanup_in_process) ? "Disaster-cleanup":
	                              "Disaster";
        f->dump_string("disaster state", disaster_state);
      }
      std::string admin_state = (state.gw_admin_state ==
	    gw_admin_state_t::GW_ADMIN_ENABLED) ? "ENABLED" : "DISABLED";
      f->dump_string("admin state", admin_state);
      f->dump_unsigned("num-namespaces", num_ns[state.ana_grp_id+1]);
      f->dump_unsigned("performed-full-startup", state.performed_full_startup);
      std::stringstream  sstrm1;
      sstrm1 << state.availability;
      f->dump_string("Availability", sstrm1.str());
      uint32_t num_listeners = 0;
      if ((state.availability == gw_availability_t::GW_AVAILABLE) ||
          (state.availability == gw_availability_t::GW_CREATED)) {
        for (auto &subs: state.subsystems) {
          num_listeners += subs.listeners.size();
        }
        f->dump_unsigned("num-listeners", num_listeners);
      }
      sstrm1.str("");
      for (auto &state_itr: map.created_gws[group_key][gw_id].sm_state) {
        sstrm1 << " " << state_itr.first + 1 << ": "
               << state.sm_state[state_itr.first];
        if (++i < map.created_gws[group_key][gw_id].sm_state.size())
          sstrm1<<  ", ";
      }
      f->dump_string("ana states", sstrm1.str());
      f->close_section();
    }
    f->close_section();
  }
  f->close_section();
  return true;
}

bool NVMeofGwMon::preprocess_command(MonOpRequestRef op)
{
  dout(10) << dendl;
  auto m = op->get_req<MMonCommand>();
  std::stringstream sstrm;
  bufferlist rdata;
  string rs;
  int err = 0;
  cmdmap_t cmdmap;
  if (!cmdmap_from_json(m->cmd, &cmdmap, sstrm))
  {
    string rs = sstrm.str();
    dout(4) << "Error : Invalid command "  << m->cmd
	    << "Error " << rs << dendl;
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);
  dout(10) << "MonCommand : "<< prefix <<  dendl;
  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));
  if (!f) {
    f.reset(Formatter::create(format, "json-pretty", "json-pretty"));
  }
  if (prefix == "nvme-gw show-all") {
    f->open_array_section("gateways");
    for (auto &[group_key, gws_states]:map.created_gws) {
      nvme_gw_show_command(f.get(), rdata, group_key.first, group_key.second);
    }
    f->close_section(); // gateways

    f->flush(rdata);
    sstrm.str("");
    getline(sstrm, rs);
    mon.reply_command(op, err, rs, rdata, get_last_committed());
    return true;
  } else if (prefix == "nvme-gw show") {
    std::string  pool, group;
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    nvme_gw_show_command(f.get(), rdata, pool, group);
    f->flush(rdata);
    sstrm.str("");
    getline(sstrm, rs);
    mon.reply_command(op, err, rs, rdata, get_last_committed());
    return true;
  } else if (prefix == "nvme-gw listeners") {
    std::string  pool, group;
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    auto group_key = std::make_pair(pool, group);
    dout(10) << "nvme-gw listeners pool " << pool << " group " << group << dendl;

    f->open_object_section("common");
    f->dump_unsigned("epoch", map.epoch);
    f->dump_string("pool", pool);
    f->dump_string("group", group);

    f->dump_unsigned("num gws", map.created_gws[group_key].size());
    if (map.gw_epoch.find(group_key) != map.gw_epoch.end())
      f->dump_unsigned("GW-epoch", map.gw_epoch[group_key]);
    if (map.created_gws[group_key].size() == 0) {
      f->close_section();
      f->flush(rdata);
      sstrm.str("");
    } else {
      get_gw_listeners(f.get(), group_key); 
      f->close_section();
      f->flush(rdata);
      sstrm.str("");
    }
    getline(sstrm, rs);
    mon.reply_command(op, err, rs, rdata, get_last_committed());
    return true;
  }
  return false;
}

void NVMeofGwMon::get_gw_listeners(Formatter *f, std::pair<std::string, std::string>& group_key){
  std::map<std::string, std::list<std::pair<BeaconListener, std::string>>> subsystem_listeners;
  for (auto& gw_created_pair: map.created_gws[group_key]) {
    auto& gw_id = gw_created_pair.first;
    auto& state = gw_created_pair.second;
    if (state.availability == gw_availability_t::GW_AVAILABLE) {
      for (auto &subs: state.subsystems) {
        auto& lst = subsystem_listeners[subs.nqn];
        for (auto& listener : subs.listeners) {
            lst.push_back({listener, gw_id});
        }
      }
    }
  }
  f->open_object_section("Created listeners");
  for (auto& listener_pair: subsystem_listeners) {
    auto& subsystem_nqn = listener_pair.first;
    auto& listeners = listener_pair.second;
    f->open_array_section(subsystem_nqn);
    for (auto& [listener, gw_id] : listeners) {
      f->open_object_section("stat");
      f->dump_string("address_family", listener.address_family);
      f->dump_string("address", listener.address);
      f->dump_string("svcid", listener.svcid);
      f->dump_string("gw_id", gw_id);
      f->close_section();
    }
    f->close_section();
  }
  f->close_section(); 
}

bool NVMeofGwMon::prepare_command(MonOpRequestRef op)
{
  dout(10)  << dendl;
  auto m = op->get_req<MMonCommand>();
  int rc;
  std::stringstream sstrm;
  bufferlist rdata;
  string rs;
  int err = 0;
  cmdmap_t cmdmap;
  bool response = false;

  if (!cmdmap_from_json(m->cmd, &cmdmap, sstrm))
  {
    string rs = sstrm.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  const auto prefix = cmd_getval_or<string>(cmdmap, "prefix", string{});

  dout(10) << "MonCommand : "<< prefix <<  dendl;
  if (prefix == "nvme-gw create" || prefix == "nvme-gw delete") {
    std::string id, pool, group;

    cmd_getval(cmdmap, "id", id);
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    auto group_key = std::make_pair(pool, group);
    dout(10) << " id "<< id <<" pool "<< pool << " group "<< group << dendl;
    if (prefix == "nvme-gw create") {
      rc = pending_map.cfg_add_gw(id, group_key,
		   mon.get_quorum_con_features());
      if (rc == -EINVAL) {
	err = rc;
	dout (4) << "Error: GW cannot be created " << id
		 << " " << pool << " " << group << "  rc " << rc << dendl;
	sstrm.str("");
      }
    } else {
      rc = pending_map.cfg_delete_gw(id, group_key);
      if (rc == 0) {
        bool propose = false;
        // Simulate  immediate Failover of this GW
        process_gw_down(id, group_key, propose);
        pending_map.check_all_gws_in_deleting_state(id, group_key);
      } else if (rc == -EINVAL) {
	dout (4) << "Error: GW not found in the database " << id << " "
		 << pool << " " << group << "  rc " << rc << dendl;
	err = 0;
	sstrm.str("");
      } else if (rc == -EAGAIN) {
	err = rc;
	dout(4) << "Error: GW delete deferred until OSDMonitor is writeable "
		<< id << " " << pool << " " << group << dendl;
	sstrm.str("");
      }
    }
    // propose pending would be generated by the PaxosService
    if ((rc != -EEXIST) && (rc != -EINVAL) && (rc != -EAGAIN)) {
      response = true;
    }
  }
  else if (prefix == "nvme-gw enable" || prefix == "nvme-gw disable") {

    std::string id, pool, group;
    cmd_getval(cmdmap, "id", id);
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    auto group_key = std::make_pair(pool, group);
    dout(10) << " id "<< id <<" pool "<< pool << " group "<< group
             << " " << prefix << dendl;
    gw_admin_state_t set =  (prefix == "nvme-gw enable") ?
             gw_admin_state_t::GW_ADMIN_ENABLED :
             gw_admin_state_t::GW_ADMIN_DISABLED;
    bool propose = false;
    rc = pending_map.cfg_admin_state_change(id, group_key, set, propose);
    if (rc == -EINVAL || rc == -EAGAIN) {
      err = rc;
      dout (4) << "Error: GW cannot be set to admin state " << id
          << " " << pool << " " << group << "  rc " << rc << dendl;
      sstrm.str("");
    }
    // propose pending would be generated by the PaxosService
    if (rc == 0 && propose == true) {
      response = true;
    }

  } else if (prefix == "nvme-gw ok-to-stop") {
    std::string  pool, group, id;
    bool disable_if_ok = false;
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    bool gw_present = cmd_getval(cmdmap, "id", id);
    cmd_getval(cmdmap, "disable-if-ok", disable_if_ok);
    bool propose = false;
    auto group_key = std::make_pair(pool, group);
    dout(10) << prefix << " pool " << pool << " group " << group
             << " present gw " << gw_present << " gw-id " << id
             << " disable if ok " << disable_if_ok << dendl;
    rc = pending_map.is_ok_to_stop(group_key, id, gw_present,
                                   disable_if_ok, propose);
    if (rc != 0) {
      err = rc;
      if (gw_present) {
        dout (4) << "Error: GW cannot be stopped " << id
                 << " " << pool << " " << group << "  rc " << rc << dendl;
        if (rc == -ENOENT) {
          sstrm << "gateway '" << id << "' not found";
        } else if (rc==-EINVAL) {
          sstrm << "gateway '" << id << "' is unsafe to stop";
        } else if (rc== -EALREADY ) {
          sstrm << "gateway '" << id << "' is already disabled";
        }
      } else {
        dout (4) << "Error: GWs cannot be stopped "
                 << pool << " " << group << " rc " << rc << dendl;
        sstrm << "unsafe to stop";
      }
    } else {
      if (gw_present) {
        sstrm << "gateway '" << id << "' is safe to stop";
      } else {
        sstrm << "safe to stop";
      }
    }
    // propose pending would be generated by the PaxosService
    if (rc == 0 && propose == true) {
      dout(4) << "response = true" << dendl;
      response = true;
    }
  } else if (prefix == "nvme-gw set-location") {

    std::string id, pool, group, location;
    cmd_getval(cmdmap, "id", id);
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    cmd_getval(cmdmap, "location", location);
    auto group_key = std::make_pair(pool, group);
    dout(10) << " id "<< id <<" pool "<< pool << " group "<< group
             <<" location "<< location << dendl;
    bool propose = false;
    rc = pending_map.cfg_set_location(id, group_key, location, propose);
    if (rc == -EINVAL || rc == -EEXIST) {
      err = rc;
      dout (4) << "Error: GW cannot  set location " << id
           << " " << pool << " " << group << "  rc " << rc << dendl;
      sstrm.str("");
      if (rc == -EEXIST) {
        sstrm.str("The location is already set");
      }
    }
    // propose pending would be generated by the PaxosService
    if (rc == 0 && propose == true) {
      response = true;
    }
  } else if (prefix == "nvme-gw disaster-set") {
    std::string id, pool, group, location;
    bool propose = false;
    cmd_getval(cmdmap, "pool", pool);
    cmd_getval(cmdmap, "group", group);
    cmd_getval(cmdmap, "location", location);
    auto group_key = std::make_pair(pool, group);
    dout(10) << id <<" pool "<< pool << " group "<< group
             <<" location "<< location << dendl;
    rc = pending_map.cfg_location_disaster_set(group_key,
                     location, propose);
    if (rc == -EINVAL || rc == -EEXIST || rc == -EOPNOTSUPP) {
      err = rc;
      sstrm.str("");
      if (rc == -EEXIST) {
        sstrm.str("command already set please wait until completed");
      } else if (rc == -EINVAL) {
        sstrm.str("command cannot be executed");
      } else if (rc == -EOPNOTSUPP) {
        sstrm.str("command not supported");
      }
    }
    if (rc == 0 && propose == true) {
      response = true;
    }
  } else if (prefix == "nvme-gw disaster-clear") {
      std::string pool, group, location;
      bool propose = false;
      cmd_getval(cmdmap, "pool", pool);
      cmd_getval(cmdmap, "group", group);
      cmd_getval(cmdmap, "location", location);
      auto group_key = std::make_pair(pool, group);
      dout(10) << " pool "<< pool << " group "<< group
               <<" location "<< location << dendl;
      rc = pending_map.cfg_location_disaster_clear(group_key,
                       location, propose);
      if (rc == -EINVAL || rc == -EEXIST || rc == -EOPNOTSUPP) {
        err = rc;
        sstrm.str("");
        if (rc == -EEXIST) {
          sstrm.str("command already set please wait until completed");
        } else if (rc == -EINVAL) {
          sstrm.str("command cannot be executed");
        } else if (rc == -EOPNOTSUPP) {
          sstrm.str("command not supported");
        }
      }
      if (rc == 0 && propose == true) {
        response = true;
      }
    } else if (prefix == "nvme-gw set") {
      std::string choice, value;
      cmd_getval(cmdmap, "var", choice);
      cmd_getval(cmdmap, "val", value);
      if (choice == "beacon-diff") {
        bool propose = false;
        dout(10) << "Command "<< prefix << " " << choice
                 << " " << value << dendl;
        if (value != "enable" && value != "disable") {
          rc = -EINVAL;
          sstrm.str("command not permitted - illegal value");
        } else {
          bool command = (value == "enable") ? true: false;
          rc = pending_map.cfg_enable_disable_beacon_diff(command, propose);
          if (rc == -EOPNOTSUPP) {
            err = rc;
            sstrm.str("");
            if (rc == -EOPNOTSUPP) {
              sstrm.str("command not supported");
            }
          }
          if (rc == 0 && propose == true) {
            response = true;
          }
        }
      } else {
         rc = -EPERM;
         sstrm.str("command not permitted - illegal choice");
      }
    }
  getline(sstrm, rs);
  if (response == false) {
    if (err == -EAGAIN) {
      dout(4) << "OSDMonitor not writeable, retry command later" << dendl;
      mon.osdmon()->wait_for_writeable(op, new C_RetryMessage(this, op));
      return false;
    }
    if (err < 0 && rs.length() == 0) {
      rs = cpp_strerror(err);
      dout(10) << "Error command  err : "<< err  << " rs-len: "
               << rs.length() <<  dendl;
    }
    mon.reply_command(op, err, rs, rdata, get_last_committed());
  } else {
    wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs,
       get_last_committed() + 1));
  }
  return response;
}

void NVMeofGwMon::process_gw_down(const NvmeGwId &gw_id,
   const NvmeGroupKey& group_key, bool &propose_pending)
{
  int rc = pending_map.process_gw_map_gw_down(gw_id, group_key, propose_pending);
  if (rc == -EAGAIN) {
    dout(4) << "process_gw_down deferred for GW " << gw_id << dendl;
    return;
  }
  LastBeacon lb = {gw_id, group_key};
  auto it = last_beacon.find(lb);
  if (it != last_beacon.end()) {
    last_beacon.erase(it);
  }
}

bool NVMeofGwMon::preprocess_beacon(MonOpRequestRef op)
{
  auto m = op->get_req<MNVMeofGwBeacon>();
  const BeaconSubsystems& sub = m->get_subsystems();
  dout(15) << "beacon from " << m->get_type()
	   << " GW : " << m->get_gw_id()
	   << " num subsystems " << sub.size() <<  dendl;

  // allways  return false to call leader's prepare beacon
  return false;
}

epoch_t NVMeofGwMon::get_ack_map_epoch(bool gw_created,
    const NvmeGroupKey& group_key) {
  epoch_t rc;
  if (!gw_created) {
    rc = 0;
  } else if (map.gw_epoch.find(group_key) != map.gw_epoch.end()) {
    rc = map.gw_epoch[group_key];
  } else { // feature bit NVMEOFHAMAP was not applied
    rc = map.epoch;
  }
  return rc;
}

void NVMeofGwMon::do_send_map_ack(MonOpRequestRef op,
	bool gw_created, bool gw_propose,
    uint64_t stored_sequence, bool is_correct_sequence,
    const NvmeGroupKey& group_key, const NvmeGwId &gw_id) {
  /* always send beacon ack to gw in Created state,
   * it should be temporary state
   * if epoch-filter-bit: send ack to beacon in case no propose
   * or if changed something not relevant to gw-epoch
  */
  NVMeofGwMap ack_map;
  if (gw_created) {
	NvmeGwMonState& pending_gw_map = pending_map.created_gws[group_key][gw_id];
    // respond with a map slice correspondent to the same GW
    ack_map.created_gws[group_key][gw_id] = (gw_propose) ? //avail = CREATED
      pending_gw_map : map.created_gws[group_key][gw_id];
    ack_map.created_gws[group_key][gw_id].beacon_sequence =
      pending_gw_map.beacon_sequence;
    ack_map.published_features = pending_map.published_features;
    if (!is_correct_sequence) {
      dout(4) << " GW " << gw_id <<
      " sending ACK due to receiving beacon_sequence out of order" << dendl;
      ack_map.created_gws[group_key][gw_id].beacon_sequence = stored_sequence;
      ack_map.created_gws[group_key][gw_id].beacon_sequence_ooo = true;
    } else {
        ack_map.created_gws[group_key][gw_id].beacon_sequence_ooo = false;
    }
    if (gw_propose) {
     dout(10) << "GW in Created " << gw_id << " ack map " << ack_map << dendl;
    }
  }
  ack_map.epoch = get_ack_map_epoch(gw_created, group_key);
  if (!gw_created)
    dout(10) << "gw not created, ack map "
             << ack_map << " epoch " << ack_map.epoch << dendl;
  dout(20) << "ack_map, features " << ack_map.published_features << " "
           << ack_map <<dendl;
  auto msg = make_message<MNVMeofGwMap>(ack_map);
  mon.send_reply(op, msg.detach());
}

/*
 * Any subsystem was added to the Beacon only if it( or it's encapsulated fields)
 * was changed, added or deleted. If nothing changed the beacon did not
 * encode any subsystem.
 * New descriptor was added under the subsystem to describe
 * the change : ADDED, DELETED, CHANGED
 * rules for apply the subsystems to the map:
 * Pass all subsystems in the beacon->sub list
 * if descriptor is ADDED or CHANGED do the following
 * look for subs nqn in the gw.subs list and if found - substitute,
 * if not found - add
 * if descriptor is DELETED do the following
 * look for subs nqn in the gw.subs list and if found - delete
 */
int NVMeofGwMon::apply_beacon(const NvmeGwId &gw_id, int affected_version,
        const NvmeGroupKey& group_key, void *msg,
        const BeaconSubsystems& sub, gw_availability_t &avail,
        bool &propose_pending)
{
  bool found = false;
  bool changed = false;
  BeaconSubsystems &gw_subs =
                     pending_map.created_gws[group_key][gw_id].subsystems;
  auto &state = pending_map.created_gws[group_key][gw_id];

  if (affected_version == BEACON_VERSION_LEGACY) {
    if (gw_subs != sub) {
      dout(10) << "BEACON_DIFF logic not applied."
          "subsystems of GW changed, propose pending " << gw_id << dendl;
      gw_subs = sub;
      //rebuild  nonce map.
      state.nonce_map = ((MNVMeofGwBeacon *)msg)->get_nonce_map();
      changed = true;
    }
  } else {
    if (!state.nonce_map.empty()) {
      dout(4) << "Erase nonce map when Beacon-diff feature enabled for GW "
              << gw_id << dendl;
      state.nonce_map.clear();// no need anymore,used just in compatibility mode
      propose_pending = true;
    }
    if (state.beacon_sequence_ooo) {
      dout(10) << "Good sequence after out of order detection "
         "sequence "<< state.beacon_sequence << " " << gw_id << dendl;
      // need to clear subsystems for correct calculation of difference
      state.subsystems.clear();
      state.beacon_sequence_ooo = false;
      propose_pending = true;
    }

    for (auto &subs_it: sub) {
      if (subs_it.change_descriptor == subsystem_change_t::SUBSYSTEM_ADDED ||
          subs_it.change_descriptor == subsystem_change_t::SUBSYSTEM_CHANGED) {
        found = false;
        for (auto &gw_subs_it: gw_subs) {
          if (gw_subs_it.nqn == subs_it.nqn) {
            gw_subs_it = subs_it;
            dout(10) << "subsystem changed " << subs_it.nqn << " change descr "
                     << (uint32_t)subs_it.change_descriptor << dendl;
            found = true;
            changed = true;
            break;
          }
        }
        if (!found) {
          gw_subs.push_back(subs_it);
          changed = true;
          dout(10) << "subsystem added " << subs_it.nqn <<  " change descr "
                 << (uint32_t)subs_it.change_descriptor << dendl;
        }
      }
      else
        if (subs_it.change_descriptor == subsystem_change_t::SUBSYSTEM_DELETED)
        {
           auto it = std::find_if(gw_subs.begin(), gw_subs.end(),
           [&](const auto& gw_subs_it) {
             return gw_subs_it.nqn == subs_it.nqn;
           });
           if (it != gw_subs.end()) {
             gw_subs.erase(it);
             dout(10) << "subsystem deleted " << subs_it.nqn << " change descr "
                      << (uint32_t)subs_it.change_descriptor << dendl;
             changed = true;
           }
        }
    }
  }
  if (changed) {
    avail = gw_availability_t::GW_AVAILABLE;
  }
  if (state.gw_admin_state ==gw_admin_state_t::GW_ADMIN_DISABLED) {
    avail = gw_availability_t::GW_CREATED;
  }
  if (gw_subs.size() == 0) {
      avail = gw_availability_t::GW_CREATED;
      dout(10) << "No-subsystems condition detected for GW " << gw_id <<dendl;
    } else {
      bool listener_found = false;
      for (auto &subs: gw_subs) {
        if (subs.listeners.size()) {
          listener_found = true;
          break;
        }
      }
      if (!listener_found) {
       dout(10) << "No-listeners condition detected for GW " << gw_id << dendl;
       avail = gw_availability_t::GW_CREATED;
      }
    }// for HA no-subsystems and no-listeners are same usecases
  if (avail == gw_availability_t::GW_UNAVAILABLE) {
	  dout(4) << "Warning: UNAVAILABLE gw " << gw_id << dendl;
  }
  return (changed == true ? 1:0);
}

bool NVMeofGwMon::prepare_beacon(MonOpRequestRef op)
{
  auto m = op->get_req<MNVMeofGwBeacon>();
  uint64_t sequence = m->get_sequence();
  int version = m->version;
  uint16_t header_ver =  m->get_header().version;
  dout(10) << "availability " << m->get_availability()
           << " sequence " << sequence << " version " << version
	   << " header version " << header_ver
	   << " GW : " << m->get_gw_id()
	   << " osdmap_epoch " << m->get_last_osd_epoch()
	   << " subsystems " << m->get_subsystems().size() << dendl;

  ConnectionRef con = op->get_connection();
  NvmeGwId gw_id = m->get_gw_id();
  NvmeGroupKey group_key = std::make_pair(m->get_gw_pool(),  m->get_gw_group());
  //"avail" variable will be changed inside the function
  // when it becomes CREATED for several reasons GW's load balance group
  //  is serviced by another GW
  gw_availability_t  avail = m->get_availability();
  bool propose = false;
  bool nonce_propose = false;
  bool timer_propose = false;
  bool gw_propose    = false;
  bool gw_created = true;
  bool correct_sequence = true;
  // only read when correct_sequence is false, which implies
  // put_gw_beacon_sequence_number() set it
  uint64_t stored_sequence = 0;
  NVMeofGwMap ack_map;
  bool epoch_filter_enabled = true; // NVMEOFHAMAP
  auto& group_gws = map.created_gws[group_key];
  auto gw = group_gws.find(gw_id);
  auto& pend_gws =  pending_map.created_gws[group_key];
  auto pend_gw = pend_gws.find(gw_id);

  bool gw_exists = (gw != group_gws.end() && (pend_gw != pend_gws.end()));
  const BeaconSubsystems& sub = m->get_subsystems();
  auto now = ceph::coarse_mono_clock::now();
  int beacons_till_ack =
        g_conf().get_val<uint64_t>("mon_nvmeofgw_beacons_till_ack");
  bool apply_ack_logic = true;
  bool send_ack =  false;

  check_beacon_timeout(now, gw_propose);
  if (avail == gw_availability_t::GW_CREATED) {
    if (!gw_exists) {
      gw_created = false;
      dout(10) << "Warning: GW " << gw_id << " group_key " << group_key
	       << " was not found in the  map.created_gws "
	       << map.created_gws << dendl;
      goto set_propose;
    } else {
      if (pending_map.created_gws[group_key][gw_id].availability ==
	  gw_availability_t::GW_DELETING) {
	  dout(4) << "Beacon from GW in Created while in monitor's"
	             " map it in DELETING state, ignore it"
	          << gw_id << dendl;
	  mon.no_reply(op);
	  goto false_return; // not sending ack to this beacon
      }
      pending_map.created_gws[group_key][gw_id].subsystems.clear();
      pending_map.set_gw_beacon_sequence_number(gw_id, header_ver,
            group_key, sequence);
      dout(4) << "GW beacon: Created state - full startup done " << gw_id
	       << " GW state in monitor data-base : "
	       << pending_map.created_gws[group_key][gw_id].availability
	       << dendl;
      if (pending_map.created_gws[group_key][gw_id].availability ==
          gw_availability_t::GW_UNAVAILABLE) {
        pending_map.created_gws[group_key][gw_id].availability =
          gw_availability_t::GW_CREATED; // prevent sending empty map to this GW after restart
      }
      if (pending_map.created_gws[group_key][gw_id].availability ==
	  gw_availability_t::GW_AVAILABLE) {
	dout(1) << " Warning :GW marked as Available in the NVmeofGwMon "
		<< "database, performed full startup - Apply it but don't allow failover!"
		<< gw_id << dendl;
	 pending_map.process_gw_map_gw_pass_to_created
                               (gw_id, group_key, gw_propose);
	 pending_map.skip_failovers_for_group(group_key);
	 dout(4) << "fast_reboot:set skip-failovers for group " << gw_id << " group "
	 << group_key << dendl;
      } else if (
	pending_map.created_gws[group_key][gw_id].performed_full_startup ==
	false) {
	pending_map.created_gws[group_key][gw_id].performed_full_startup = true;
	pending_map.gw_performed_startup(gw_id, group_key, gw_propose);
	pending_map.set_addr_vect(gw_id, group_key, con->get_peer_addr());
      }
      LastBeacon lb = {gw_id, group_key};
      last_beacon[lb] = now; //Update last beacon
      goto set_propose;
    }
  // gw already created
  } else { // first GW beacon should come with avail = Created
    // if GW reports Avail/Unavail but in monitor's database it is Unavailable
    if (gw_exists) {
      correct_sequence = pending_map.put_gw_beacon_sequence_number
           (gw_id, header_ver, group_key, sequence, stored_sequence);
      // it means it did not perform "exit" after failover was set by
      // NVMeofGWMon
      if ((pending_map.created_gws[group_key][gw_id].availability ==
	   gw_availability_t::GW_UNAVAILABLE) &&
	  (pending_map.created_gws[group_key][gw_id].performed_full_startup ==
	   false) &&
	  (avail == gw_availability_t::GW_AVAILABLE ||
	   avail == gw_availability_t::GW_UNAVAILABLE )) {
	ack_map.epoch = get_ack_map_epoch(true, group_key);
	dout(1) << "Send empty map. Force gw to exit: first beacon in state "
		<< avail << " GW " << gw_id << dendl;
	auto msg = make_message<MNVMeofGwMap>(ack_map);
	mon.send_reply(op, msg.detach());
	goto false_return;
      }
      if (!correct_sequence) {
        if (avail == gw_availability_t::GW_AVAILABLE) {
          /*prevent failover - give GW a chance to send the expected sequence */
          dout(4) << "sequence ooo: set skip-failovers for group " << gw_id
                  << " group " << group_key << dendl;
          pending_map.skip_failovers_for_group(group_key,
                                               std::chrono::seconds(7));
        }
        avail = gw_availability_t::GW_CREATED;
        // availability would be set to Active and GW receive the full map
        // when it sends the correct beacon-sequence,
        goto check_availability;
      }
    }
  }
  // Beacon from GW in !Created state but it does not appear in the map
  if (!gw_exists) {
    dout(4) << "GW that does not appear in the map sends beacon, ignore "
       << gw_id << dendl;
    mon.no_reply(op);
    goto false_return; // not sending ack to this beacon
  }
  if (pending_map.created_gws[group_key][gw_id].availability ==
    gw_availability_t::GW_DELETING) {
    dout(4) << "GW sends beacon in DELETING state, ignore it"
       << gw_id << dendl;
    mon.no_reply(op);
    goto false_return; // not sending ack to this beacon
  }
  if (epoch_filter_enabled &&
      pending_map.created_gws[group_key][gw_id].addr_vect !=
      entity_addrvec_t(con->get_peer_addr()) ) {
    dout(4) << "Warning: entity addr need to set for GW client " << gw_id
      << " was " <<  pending_map.created_gws[group_key][gw_id].addr_vect
      << " now " << entity_addrvec_t(con->get_peer_addr()) << dendl;
    pending_map.set_addr_vect(gw_id, group_key, con->get_peer_addr());
    gw_propose = true;
  }
  if (apply_beacon(gw_id, header_ver, group_key, (void *)m, sub, avail, propose) !=0) {
    nonce_propose = true;
    dout(10) << "subsystem(subs/listener/nonce/NM) of GW changed, propose pending "
             << gw_id << " available " << avail <<  dendl;
    dout(20) << "subsystems of GW " << gw_id << " "
             << pending_map.created_gws[group_key][gw_id].subsystems << dendl;
  }
  pending_map.created_gws[group_key][gw_id].last_gw_map_epoch_valid =
    (get_ack_map_epoch(true, group_key) == m->get_last_gwmap_epoch());
  if (pending_map.created_gws[group_key][gw_id].last_gw_map_epoch_valid ==
      false) {
    dout(20) <<  "map epoch of gw is not up-to-date " << gw_id
	     << " epoch " << get_ack_map_epoch(true, group_key)
	     << " beacon_epoch " << m->get_last_gwmap_epoch() <<  dendl;
  }

check_availability:
  if (avail == gw_availability_t::GW_AVAILABLE) {
    // check pending_map.epoch vs m->get_version() -
    // if different - drop the beacon
    LastBeacon lb = {gw_id, group_key};
    last_beacon[lb] = now;
    epoch_t last_osd_epoch = m->get_last_osd_epoch();
    pending_map.process_gw_map_ka(gw_id, group_key, last_osd_epoch, gw_propose);
  // state set by GW client application
  } else if (avail == gw_availability_t::GW_UNAVAILABLE) {
    process_gw_down(gw_id, group_key, gw_propose);
  } else if (avail == gw_availability_t::GW_CREATED) {
    LastBeacon lb = {gw_id, group_key};
    last_beacon[lb] = now;
    pending_map.process_gw_map_gw_pass_to_created
      (gw_id, group_key, gw_propose);
  }
  // Periodic: check active FSM timers
  pending_map.update_active_timers(timer_propose);

set_propose:
  propose |= (timer_propose | gw_propose | nonce_propose);
  apply_ack_logic = ((avail == gw_availability_t::GW_AVAILABLE)
                      && correct_sequence) ? true : false;
  if ( (apply_ack_logic &&
      ((pending_map.created_gws[group_key][gw_id].beacon_index++
          % beacons_till_ack) == 0))|| (!apply_ack_logic) ) {
    send_ack = true;
    if (apply_ack_logic) {
      dout(20) << "ack sent: beacon index "
      << pending_map.created_gws[group_key][gw_id].beacon_index
      << " gw " << gw_id << " epoch-filter  " << epoch_filter_enabled
      << " propose " << propose << " gw-propose " << gw_propose << dendl;
    }
  }
  if (send_ack && ((!gw_propose && epoch_filter_enabled) ||
                    (!propose && !epoch_filter_enabled) ||
                    (avail == gw_availability_t::GW_CREATED)) ) {
    do_send_map_ack(op, gw_created, gw_propose, stored_sequence,
			        correct_sequence, group_key, gw_id);
  } else {
    mon.no_reply(op);
  }
false_return:
  if (propose) {
    dout(10) << "decision in prepare_beacon" <<dendl;
    return true;
  } else {
    return false; // if no changes are need in the map
  }
}
