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

#include <algorithm>
#include <boost/tokenizer.hpp>
#include "include/stringify.h"
#include "NVMeofGwMon.h"
#include "NVMeofGwMap.h"
#include "Monitor.h"
#include "OSDMonitor.h"
#include "mon/health_check.h"
#include "messages/MNVMeofGwBeacon.h"

using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::string;

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix *_dout << "nvmeofgw " << __PRETTY_FUNCTION__ << " "

void NVMeofGwMap::to_gmap(
  std::map<NvmeGroupKey, NvmeGwMonClientStates>& Gmap) const
{
  Gmap.clear();
  for (const auto& [group_key, gw_created_map]: created_gws) {
    for (const auto& [gw_id, gw_created]: gw_created_map) {
      gw_availability_t availability = gw_created.availability;
      if (gw_created.availability == gw_availability_t::GW_DELETING ||
          gw_created.availability == gw_availability_t::GW_UNAVAILABLE) {
        dout (4) << "GW " << gw_id << " Send empty unicast map in state "
                 << gw_created.availability << dendl;
        continue;
      }

      auto gw_state = NvmeGwClientState(
	gw_created.ana_grp_id, epoch, availability, gw_created.beacon_sequence,
	gw_created.beacon_sequence_ooo, published_features);
      for (const auto& sub: gw_created.subsystems) {
	gw_state.subsystems.insert({
	    sub.nqn,
	    NqnState(sub.nqn, gw_created.sm_state, gw_created)
	  });
      }
      Gmap[group_key][gw_id] = gw_state;
      dout (20) << gw_id << " Gw-Client: " << gw_state << dendl;
    }
  }
}

void NVMeofGwMap::add_grp_id(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, const NvmeAnaGrpId grpid)
{
  Tmdata tm_data;
  Blocklist_data blklist_data;
  created_gws[group_key][gw_id].sm_state[grpid] =
    gw_states_per_group_t::GW_STANDBY_STATE;
  fsm_timers[group_key][gw_id].data[grpid] = tm_data;
  created_gws[group_key][gw_id].blocklist_data[grpid] = blklist_data;
}

void NVMeofGwMap::remove_grp_id(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, const NvmeAnaGrpId grpid)
{
  created_gws[group_key][gw_id].sm_state.erase(grpid);
  created_gws[group_key][gw_id].blocklist_data.erase(grpid);
  fsm_timers[group_key][gw_id].data.erase(grpid);
}

int NVMeofGwMap::cfg_add_gw(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, uint64_t features)
{
  std::set<NvmeAnaGrpId> allocated;
  {
    auto gw_epoch_it = gw_epoch.find(group_key);
    if (gw_epoch_it == gw_epoch.end()) {
      gw_epoch[group_key] = epoch;
      dout(10) << "Allocated first gw_epoch : group_key "
          << group_key << " epoch " << gw_epoch[group_key] << dendl;
    }
  }
  for (auto& [created_gw_id, state]: created_gws[group_key]) {
    allocated.insert(state.ana_grp_id);
    if (created_gw_id == gw_id) {
      if (state.availability  != gw_availability_t::GW_DELETING) {
        dout(1) << __func__ << " ERROR create GW: already exists in map "
	          << gw_id << dendl;
        return -EEXIST;
      } else {
        //this GW exists in the map in "Deleting" state
        // but user again creates it - need just set attribute values
        created_gws[group_key][gw_id].performed_full_startup = true;
        created_gws[group_key][gw_id].availability
          = gw_availability_t::GW_CREATED;
        dout(4) << "GW in Deleting state " << gw_id
             << " was created again" << dendl;
        return 0;
      }
    }
  }
  for (auto& [created_gw_id, state]: created_gws[group_key]) {
    if (state.availability == gw_availability_t::GW_DELETING) {
      //Was found some GW in "Deleting" state. Just to inherit its ANA group
      NvmeGwMonState & gw_created = created_gws[group_key][created_gw_id];
      created_gws[group_key][gw_id] = gw_created;
      // Deep copy of all data of "Deleting" GW
      created_gws[group_key][gw_id].performed_full_startup = true;
      created_gws[group_key][gw_id].availability
         =  gw_availability_t::GW_CREATED;
      dout(4) << "Created GW inherits ANA group of deleting GW-id :"
          << created_gw_id << " group " << state.ana_grp_id  <<  dendl;
      do_erase_gw_id(created_gw_id, group_key);
      dout(4) << "Created GWS after create/delete:  "
         << created_gws << dendl;
      return 0;
   }
  }
  if (allocated.size() == MAX_SUPPORTED_ANA_GROUPS) {
    dout(4) << "Warning:  cannot add GW " << gw_id
         << " since number GWs in the group is "
         <<  MAX_SUPPORTED_ANA_GROUPS << dendl;
    return -EINVAL;
  }
  // Allocate the new group id
  NvmeAnaGrpId i = 0;
  bool was_allocated = false;

  // "allocated" is a sorted set (!),so if found any gap between numbers,
  // it should be filled
  for (NvmeAnaGrpId elem: allocated) {
    if (i != elem) {
      allocated.insert(i);
      was_allocated = true;
      break;
    }
    i++;
  }
  if (!was_allocated) allocated.insert(i);

  dout(10) << "allocated ANA groupId " << i << " for GW " << gw_id << dendl;
  // add new allocated grp_id to maps of created gateways
  for (auto& itr: created_gws[group_key]) {
    add_grp_id(itr.first, group_key, i);
  }
  NvmeGwMonState gw_created(i);
  created_gws[group_key][gw_id] = gw_created;
  created_gws[group_key][gw_id].performed_full_startup = true;
  for (NvmeAnaGrpId elem: allocated) {
    // add all existed grp_ids to newly created gateway
    add_grp_id(gw_id, group_key, elem);
    dout(4) << "adding group " << elem << " to gw " << gw_id << dendl;
  }
  dout(10) << __func__ << " Created GWS:  " << created_gws  <<  dendl;
  return 0;
}

int NVMeofGwMap::cfg_delete_gw(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key)
{
  {
    for (auto& [created_gw_id, state]: created_gws[group_key]) {
      if (created_gw_id == gw_id) {
        if (!osdmon_writeable()) {
	  dout(4) << "OSDMonitor not writeable, defer delete of GW "
		  << gw_id << dendl;
	  return -EAGAIN;
	}
        if (state.availability == gw_availability_t::GW_AVAILABLE) {
		   /*prevent failover because blocklisting right now cause IO errors */
		   dout(4) << "Delete GW: set skip-failovers for group " << gw_id
				   << " group " << group_key << dendl;
		   const auto delay = g_conf().get_val<std::chrono::seconds>(
		     "mon_nvmeofgw_delay_internal_failovers");
		   if (delay > std::chrono::seconds(0)) {
		     skip_failovers_for_group(group_key, delay);
		   }
		}
        state.availability = gw_availability_t::GW_DELETING;
        dout(4) << " Deleting  GW :"<< gw_id  << " in state  "
            << state.availability <<  " Resulting GW availability: "
            << state.availability  << dendl;
        utime_t now = ceph_clock_now();
        mon->nvmegwmon()->gws_deleting_time[group_key][gw_id] = now;
        return 0;
      }
    }
  }
  return -EINVAL;
}

void NVMeofGwMap::check_all_gws_in_deleting_state(const NvmeGwId &gw_id,
    const NvmeGroupKey& group_key) {
  for (auto& gws_states: created_gws[group_key]) {
    auto& state = gws_states.second;
    if (state.availability != gw_availability_t::GW_DELETING) {
      return;
    }
  }
  dout(5) << "all gws in DELETING state, remove them from the map: pool/group "
		  << group_key << dendl;
  /* Monitor have to force remove GWs because otherwise all GW will stay forever
   * in  DELETING state - no beacons from the group and monitor cannot update
   * number namespaces in each group so delete condition newer turns true.
  */
  for (auto& gws_states: created_gws[group_key]) {
    do_delete_gw(gws_states.first, group_key);
  }
  return;
}

int  NVMeofGwMap::do_erase_gw_id(const NvmeGwId &gw_id,
      const NvmeGroupKey& group_key) {

  fsm_timers[group_key].erase(gw_id);
  if (fsm_timers[group_key].size() == 0)
    fsm_timers.erase(group_key);

  created_gws[group_key].erase(gw_id);
  if (created_gws[group_key].size() == 0) {
    created_gws.erase(group_key);
    gw_epoch.erase(group_key);
  }
  return 0;
}

int NVMeofGwMap::do_delete_gw(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key)
{
  for (auto& [created_gw_id, state]: created_gws[group_key]) {

    if (created_gw_id == gw_id) {
      for (auto& [grp_id, state_per_grp]: created_gws[group_key][gw_id].sm_state) {
	bool modified;
	fsm_handle_gw_delete(
	  gw_id, group_key, state_per_grp , grp_id, modified);
      }
      dout(10) << " Delete GW :"<< gw_id  << " ANA grpid: "
        << state.ana_grp_id  << dendl;
      if(is_last_gw_in_location(gw_id, group_key, state.location)) {
        disaster_map_remove_location(group_key, state.location);
      }

      for (auto& itr: created_gws[group_key]) {
        // Update state map and other maps
	remove_grp_id(itr.first, group_key, state.ana_grp_id);
	// of all created gateways. Removed key = anagrp
      }
      return do_erase_gw_id(gw_id, group_key);
    }
  }

  return -EINVAL;
}

int NVMeofGwMap::cfg_admin_state_change(const NvmeGwId &gw_id,
        const NvmeGroupKey& group_key,
        gw_admin_state_t state, bool &propose_pending)
{
  auto& gws_states = created_gws[group_key];
  auto  gw_state = gws_states.find(gw_id);
  if (gw_state != gws_states.end()) {
    auto& st = gw_state->second;
    if (state == gw_admin_state_t::GW_ADMIN_DISABLED) {
      if (st.gw_admin_state == gw_admin_state_t::GW_ADMIN_ENABLED) {
        dout(4) << "GW-id set admin Disabled " << group_key
                << " " << gw_id << dendl;
        if (st.availability == gw_availability_t::GW_AVAILABLE) {
          const auto delay = g_conf().get_val<std::chrono::seconds>(
            "mon_nvmeofgw_delay_internal_failovers");
          if (delay > std::chrono::seconds(0)) {
            skip_failovers_for_group(group_key, delay);
          }
          int down_rc = process_gw_map_gw_down(gw_id, group_key, propose_pending);
          if (down_rc == -EAGAIN) {
            return down_rc;
          }
        }
        st.gw_admin_state = state;
        propose_pending = true;
      }
    } else if (state == gw_admin_state_t::GW_ADMIN_ENABLED) {
      if (st.gw_admin_state == gw_admin_state_t::GW_ADMIN_DISABLED) {
        dout(4) << "GW-id set admin Enabled " << group_key
                << " " << gw_id << dendl;
        st.gw_admin_state = state;
        propose_pending = true;
      }
    }
  } else {
     dout(4) << "GW-id not created yet " << group_key << " " << gw_id << dendl;
     return -EINVAL;
  }
  return 0;
}

int NVMeofGwMap::is_ok_to_stop(const NvmeGroupKey& group_key, const NvmeGwId &gw_id,
    bool gw_present,  bool disable_if_ok, bool &propose_pending)
{
  auto grp_it = created_gws.find(group_key);
  if (grp_it == created_gws.end()) {
    return -ENOENT;
  }
  const uint32_t num_gws = grp_it->second.size();
  uint32_t num_down_gws = 0;
  uint32_t num_avail_gws = 0;

  if (gw_present) {
    if (created_gws[group_key].find(gw_id) == created_gws[group_key].end()) {
       dout(1) << "ok to stop not approved: gw not found " << gw_id << dendl;
       return -ENOENT;
    }
    if (created_gws[group_key][gw_id].gw_admin_state ==
          gw_admin_state_t::GW_ADMIN_DISABLED) {
      dout(1) << "the gw is already in state "
              << created_gws[group_key][gw_id].gw_admin_state << dendl;
      return -EALREADY;
    }
    /* It is safe to stop the Gateway that is not Active - no impact on IOs*/
    if (created_gws[group_key][gw_id].availability
      != gw_availability_t::GW_AVAILABLE ) {
          dout(1) << "Safe to stop the gw " << gw_id << " in availability state "
                  << created_gws[group_key][gw_id].availability << dendl;
      if (disable_if_ok) {
        return cfg_admin_state_change(gw_id, group_key,
           gw_admin_state_t::GW_ADMIN_DISABLED, propose_pending);
      }
      return 0;
    }
  }
  for (const auto& [_, state] : grp_it->second) {
    if (state.availability != gw_availability_t::GW_AVAILABLE) {
      num_down_gws++; // GWs passing redeploy process
    } else {
      num_avail_gws++;
    }
  }
  const uint64_t max_down_gws =
      g_conf().get_val<uint64_t>("mon_nvmeofgw_max_down_gws");

  dout(10) << "num gws " << num_gws << " num down gws " << num_down_gws
           << " configured max down " << max_down_gws << dendl;

  if (num_avail_gws == 0) {
    return -EBUSY;
  } else if (max_down_gws == 0 || max_down_gws > num_down_gws) {
      if (gw_present) {
        if (disable_if_ok) {
          dout(1) << "ok to stop approved: set gw to admin disabled " << gw_id << dendl;
          return cfg_admin_state_change(gw_id, group_key, gw_admin_state_t::GW_ADMIN_DISABLED,
                                 propose_pending);
        } else {
          dout(1) << "the probe approved" << dendl;
          return 0;
        }
      } else {
        dout(1) << "the probe approved" << dendl;
        return 0;
      }
  } else {
    dout(1) << "not approved - busy" << dendl;
    return -EBUSY;
  }
}

bool NVMeofGwMap::validate_number_locations(int num_gws, int num_locations)
{
  return true; // TODO: add validation in the separate PR
}

int NVMeofGwMap::cfg_set_location(const NvmeGwId &gw_id,
    const NvmeGroupKey& group_key,
    std::string &location, bool &propose_pending) {

  if (!mon->get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    dout(4) << "Command is not allowed - feature is not installed"
    << group_key << " " << gw_id << dendl;
    return -EINVAL;
  }
  // validate that location differs from gw location
  auto& gws_states = created_gws[group_key];
  auto  gw_state = gws_states.find(gw_id);
  std::set<std::string>  locations;
  int num_gws = gws_states.size();
  if (gw_state != gws_states.end()) {
    auto& st = gw_state->second;
    if (st.location == location) {
      dout(4) << "GW-id same location is set " << group_key
              << " " << gw_id << " " << location << dendl;
      return -EEXIST;
    } else { //is_last_gw_in_location
      bool last_gw = is_last_gw_in_location(gw_id, group_key, st.location);
      for (auto& states: created_gws[group_key]) {
        locations.insert(states.second.location);
      }
      if (last_gw) { // this location would be removed so erase from set
        locations.erase(st.location);
      }
      locations.insert(location);
      dout(10) << "num GWs " << num_gws << " num set locations "
               << locations.size() << dendl;
      bool rc = validate_number_locations(num_gws, locations.size());
      if (rc == false) {
        dout(4) << "defined invalid number of locations "
        << locations.size() << dendl;
        return -EINVAL;
      }
      if (last_gw) {
       dout(4) << "remove location:last gw-id " << gw_id << " location "
               << st.location << dendl;
       disaster_map_remove_location(group_key, st.location);
      }
      st.location = location;
      dout(10) << "GW-id  location is set " << group_key
        << " " << gw_id << " " << location << dendl;
      propose_pending = true;
      return 0;
    }
  } else {
    dout(4) << "GW-id not created yet " << group_key << " " << gw_id << dendl;
    return -EINVAL;
  }
}

bool NVMeofGwMap::is_last_gw_in_location(const NvmeGwId &gw_id,
            const NvmeGroupKey& group_key, NvmeLocation& location) {
  for (auto& states: created_gws[group_key]) {
    auto &state = states.second;
    if (state.location == location && states.first != gw_id) {
      return false;
    }
  }
  return true;
}

bool NVMeofGwMap::is_location_in_disaster(const NvmeGroupKey& group_key,
           NvmeLocation& location, bool &cleanup_in_process) {
  auto grp_it = disaster_locations.find(group_key);
  cleanup_in_process = false;
  if (grp_it != disaster_locations.end()) {
    auto &loc_states = grp_it->second;
    if (loc_states.find(location) != loc_states.end()) {
      cleanup_in_process =
        disaster_locations[group_key][location].failbacks_in_process;
      return true;
    }
  }
  return false;
}

bool NVMeofGwMap::get_location_in_disaster_cleanup(const NvmeGroupKey& group_key,
           NvmeLocation& returned_location) {
  auto grp_it = disaster_locations.find(group_key);
  if (grp_it != disaster_locations.end()) {
    for (auto &entry : grp_it->second) {
      const NvmeLocation &location = entry.first;
      if (entry.second.failbacks_in_process) { // find first location in recovering state and return
        returned_location = location;
        return true;
      }
    }
  }
  return false;
}

bool NVMeofGwMap::disaster_map_remove_location(const NvmeGroupKey& group_key,
           NvmeLocation& location) {
  // this function called when GW with last location removed from the group
  //or when removed location from the disaster_location map
  auto grp_it = disaster_locations.find(group_key);
  if (grp_it != disaster_locations.end()) {
    auto& locs = grp_it->second;
    const bool erased = locs.erase(location) != 0;
    if (locs.empty()) {
      disaster_locations.erase(grp_it);
    }
    return erased;
  }
  return false;
}

int NVMeofGwMap::cfg_location_disaster_set(
         const NvmeGroupKey& group_key,
         std::string &location, bool &propose_pending) {

  if (!mon->get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    dout(4) << "Command is not allowed - feature is not installed"
            << group_key << dendl;
    return -EOPNOTSUPP;
  }
  bool cleanup_in_process = false;
  bool location_exists = false;
  auto& gws_states = created_gws[group_key];
  if (is_location_in_disaster(group_key, location, cleanup_in_process)) {
      dout(4) << "command cannot be accepted since location already in disaster "
              << location << dendl;
      return -EEXIST;
  }
  // validate: check that all gws in location are not available
  for (auto& [gw_id, st]: gws_states) {
    if (st.location == location &&
        st.availability == gw_availability_t::GW_AVAILABLE) {
      dout(4) << "command cannot be accepted since gw " << gw_id
              <<" in location " << location << " is available" << dendl;
      return -EINVAL;
    }
    if (st.location == location) {
      location_exists = true;
    }
  }
  if (!location_exists) {
      dout(4) << "command cannot be accepted since in group " << group_key
             <<" location " << location << " was not configured yet" << dendl;
      return -EINVAL;
  }
  dout(10) << " set disaster location " << location << " in group "
           << group_key << dendl;
  disaster_locations[group_key][location];
  propose_pending = true;
  return 0;
}

int NVMeofGwMap::cfg_location_disaster_clear(
         const NvmeGroupKey& group_key,
         std::string &location, bool &propose_pending) {

  if (!mon->get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    dout(4) << "Command is not allowed - feature is not installed"
            << group_key << dendl;
       return -EOPNOTSUPP;
  }
  auto& gws_states = created_gws[group_key];
  bool accept = false;
  bool cleanup_in_process = false;
  // for all the gateways of the subsystem
  if (!is_location_in_disaster(group_key, location, cleanup_in_process)) {
      dout(4) << "command cannot be accepted: in a group " << group_key
              << " disaster location " << location << " was not found" << dendl;
      return -EINVAL;
  } else if (cleanup_in_process) {
    dout(4)
    << "command cannot be accepted since recovering already started for group "
    << group_key << "and location " << location << dendl;
    return -EEXIST;
  }
  for (auto& found_gw_state: gws_states) {
    auto st = found_gw_state.second;
    if (st.location == location) {
      if (st.availability == gw_availability_t::GW_AVAILABLE &&
        st.sm_state[st.ana_grp_id] == gw_states_per_group_t::GW_STANDBY_STATE) {
        dout(10) << "command  accepted found gw in state " << st.availability
                 << " ana grp state " << st.sm_state[st.ana_grp_id] << dendl;
        accept = true;
        break;
      }
    }
  }
  if (accept) { // conditions for a cleanup
    disaster_locations[group_key][location].failbacks_in_process = true;
    propose_pending = true;
    return 0;
  } else {
    dout(10) << "command  accepted: but not found AVAILABLE GW"
          "with ANA grp in standby state so disaster just removed"
           << dendl;
    disaster_map_remove_location(group_key, location);
    propose_pending = true;
    return 0;
  }
}

int NVMeofGwMap::cfg_enable_disable_beacon_diff(bool enable,
      bool &propose_pending)
{
  int rc = 0;
  if (enable && ((published_features & FLAG_BEACONDIFF) == 0)) {
    if (!mon->get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
      dout(1) << "beacon-diff not supported by a quorum of monitors" << dendl;
      rc = -EOPNOTSUPP;
    } else {
      published_features ^= FLAG_BEACONDIFF;
      dout (10) << "enabled beacon-diff" << dendl;
      propose_pending = true;
    }
  } else if (!enable && (published_features & FLAG_BEACONDIFF)) {
    published_features ^= FLAG_BEACONDIFF;
    dout (10) << "disabled beacon-diff" << dendl;
    propose_pending = true;
  } else {
    dout (10) << "no change" << dendl;
    /* allow idempotency */
  }
  return rc;
}

void  NVMeofGwMap::gw_performed_startup(const NvmeGwId &gw_id,
      const NvmeGroupKey& group_key, bool &propose_pending)
{
  std::chrono::system_clock::time_point now = std::chrono::system_clock::now();
  dout(4) << "GW  performed the full startup " << gw_id << dendl;
  propose_pending = true;
  increment_gw_epoch( group_key);
  auto &st = created_gws[group_key][gw_id];
  const auto skip_failovers_sec = g_conf().get_val<std::chrono::seconds>
    ("mon_nvmeofgw_skip_failovers_interval");
  const auto beacon_grace_sec =
    g_conf().get_val<std::chrono::seconds>("mon_nvmeofgw_beacon_grace");
 /*
    This is a heuristic that meant to identify "cephadm redeploy" of the nvmeof gws.
    We would like to identify that redeploy is going on, because it helps us to prevent
    redundant failover and failback actions.
    It is very important to minimize fo/fb during redeploy, because during redeploy
    all GWs go down and up again, and the amount of fo/fb that could be driven by that
    is big, which also triggers a lot of changes on the hosts the are nvmeof connected
    to the gws, even up to the point that the host will get stuck.
    This heuristic assumes that if a gw disappears and shows back in less than
    REDEPLOY_TIMEOUT seconds, then it might be that a redeploy started, so we will
    do a failover for this GW, but will not do failover for the next REDEPLOY_TIMEOUT.
    Then again for the next GW that disappears and so on.
    If it works as designed, than regardless of the number of GWs, redeploy will only
    cause one fo/fb. */
  if ((now - (st.last_gw_down_ts - beacon_grace_sec)) < skip_failovers_sec) {
    skip_failovers_for_group(group_key);
    dout(4) << "startup: set skip-failovers for group " << gw_id << " group "
	         << group_key << dendl;
  }
}

void NVMeofGwMap::set_addr_vect(const NvmeGwId &gw_id,
    const NvmeGroupKey& group_key, const entity_addr_t &addr) {
  entity_addrvec_t addrvec(addr);
  for (auto& [gw_found, state]: created_gws[group_key]) {
     if (state.addr_vect == addrvec && gw_found != gw_id) {
      /* This can happen when several GWs restart simultaneously and
       * they got entity_addr that differ from the previous one
       */
       entity_addr_t a;
       state.addr_vect = entity_addrvec_t(a);// cleanup duplicated address
       dout(4) << "found duplicated addr vect in gw " << gw_found << dendl;
     }
  }
  created_gws[group_key][gw_id].addr_vect = addrvec;
  dout(10) << "Set addr vect " << addrvec << " for gw " << gw_id << dendl;
}

void NVMeofGwMap::increment_gw_epoch(const NvmeGroupKey& group_key)
{
  {
    if (gw_epoch.find(group_key) == gw_epoch.end()) {
      gw_epoch[group_key] = epoch;
      dout(4) << "recreated GW epoch of " << group_key
           << " " << gw_epoch[group_key] << dendl;
    }
    gw_epoch[group_key] ++;
    dout(4) << "incremented epoch of " << group_key
         << " " << gw_epoch[group_key] << dendl;
  }
}

int NVMeofGwMap::get_num_namespaces(const NvmeGwId &gw_id,
    const NvmeGroupKey& group_key,  const BeaconSubsystems&  subs)
{
  auto grpid = created_gws[group_key][gw_id].ana_grp_id;
  int num_ns = 0;
  if (subs.size() == 0) {
    dout(20) << "Empty subsystems  for GW " << gw_id  << dendl;
  }
  for (auto & subsystem:subs) {
    for (auto & ns :subsystem.namespaces) {
      if (ns.anagrpid == (grpid+1)) {
         num_ns++;
      }
    }
  }
  return num_ns;
}

void NVMeofGwMap::track_deleting_gws(const NvmeGroupKey& group_key,
    const BeaconSubsystems& subs,  bool &propose_pending)
{
  propose_pending = false;
  for (auto& [gw_id, state]: created_gws[group_key]) {
    if (subs.size() &&
	 state.availability == gw_availability_t::GW_DELETING) {
      int num_ns = 0;
      dout(4) << " to delete ? " << gw_id
          << " subsystems size "<< subs.size() << dendl;
      if ( (num_ns = get_num_namespaces(gw_id, group_key, subs)) == 0) {
        do_delete_gw(gw_id, group_key);
        propose_pending =  true;
      }
      dout(4)  << " num_ns " << num_ns << dendl;
      if (propose_pending) {
        break; // handle just one GW in "Deleting" state in time.
      }
    }
  }
}

void NVMeofGwMap::skip_failovers_for_group(const NvmeGroupKey& group_key,
   std::chrono::seconds interval)
{
  std::chrono::seconds skip_failovers = interval;
  if (interval == std::chrono::seconds(0)) {
    skip_failovers = g_conf().get_val<std::chrono::seconds>
	      ("mon_nvmeofgw_skip_failovers_interval");
  }
  const auto new_ts = std::chrono::system_clock::now() + skip_failovers;
  bool updated = false;
  for (auto& gw_created: created_gws[group_key]) {
    // Never shorten a skip-failovers period that is already active:
    // set the new timestamp only if the current one is not set, already
    // expired, or completes before the new interval.
    if (gw_created.second.allow_failovers_ts < new_ts) {
      gw_created.second.allow_failovers_ts = new_ts;
      updated = true;
    }
  }
  if (updated) {
    dout(4) << "skip-failovers set for group " << group_key << " for "
            << skip_failovers.count() << " sec" << dendl;
  }
}

/*
 This function called in the following cases:
  - Gw has no subsystems and no listeners
  - GW performed fast startup
  - GW sends the beacon with a wrong sequence number
  - GW starts in ADMIN_DISABLED state
 In all cases when GW passes to CREATED state it should not have active ANA groups
 No failover started in all these cases, GW stay alive and beacon timer is armed
*/
int NVMeofGwMap::process_gw_map_gw_pass_to_created(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, bool &propose_pending)
{
  int rc = 0;
  auto& gws_states = created_gws[group_key];
  auto  gw_state = gws_states.find(gw_id);
  if (gw_state != gws_states.end()) {
    dout(10) << "GW-id no subsystems configured " << gw_id << dendl;
    auto& st = gw_state->second;
    if (st.availability == gw_availability_t::GW_CREATED) {
       dout(20) << "GW-id was already in Created state " <<gw_id << dendl;
       return 0;
    }
    st.availability = gw_availability_t::GW_CREATED;
    for (auto& [grp_id, state]: created_gws[group_key][gw_id].sm_state) {
      fsm_handle_gw_no_subsystems(
    gw_id, group_key, state, grp_id, propose_pending);
    }
    propose_pending = true; // map should reflect that gw becames Created
    if (propose_pending) {
      validate_gw_map(group_key);
      increment_gw_epoch(group_key);
    }
  } else {
    dout(1)  << __FUNCTION__ << "ERROR GW-id was not found in the map "
         << gw_id << dendl;
    rc = -EINVAL;
  }
  return rc;
}

int NVMeofGwMap::process_gw_map_gw_down(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, bool &propose_pending)
{
  int rc = 0;
  auto& gws_states = created_gws[group_key];
  auto  gw_state = gws_states.find(gw_id);
  if (gw_state != gws_states.end()) {
    dout(10) << "GW down " << gw_id << dendl;
    auto& st = gw_state->second;
    if ((st.availability == gw_availability_t::GW_AVAILABLE ||
	 st.availability == gw_availability_t::GW_DELETING) &&
	!osdmon_writeable()) {
      dout(4) << "OSDMonitor not writeable, defer GW down for " << gw_id
	      << dendl;
      return -EAGAIN;
    }
    st.set_unavailable_state();
    st.set_last_gw_down_ts();
    st.reset_beacon_sequence();
    // Persist namespace nonces before subsystems are cleared. Deferred
    // failover and leader failover still need these addresses to blocklist.
    snapshot_gw_nonces(st);
    for (auto& state_itr: created_gws[group_key][gw_id].sm_state) {
      fsm_handle_gw_down(
	gw_id, group_key, state_itr.second,
	state_itr.first, propose_pending);
      state_itr.second = gw_states_per_group_t::GW_STANDBY_STATE;
    }
    created_gws[group_key][gw_id].subsystems.clear();
    propose_pending = true; // map should reflect that gw becames Unavailable
    if (propose_pending) {
      validate_gw_map(group_key);
      increment_gw_epoch(group_key);
    }
  } else {
    dout(1)  << __FUNCTION__ << "ERROR GW-id was not found in the map "
	     << gw_id << dendl;
    rc = -EINVAL;
  }
  return rc;
}

void NVMeofGwMap::process_gw_map_ka(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  epoch_t& last_osd_epoch, bool &propose_pending)
{
  auto& gws_states = created_gws[group_key];
  auto  gw_state = gws_states.find(gw_id);
  auto& st = gw_state->second;
  dout(20)  << "KA beacon from the GW " << gw_id
	    << " in state " << (int)st.availability << dendl;

  if (st.availability == gw_availability_t::GW_CREATED ||
      st.availability == gw_availability_t::GW_UNAVAILABLE) {
    st.availability = gw_availability_t::GW_AVAILABLE;
    if (st.ana_grp_id == REDUNDANT_GW_ANA_GROUP_ID) {
      for (auto& state_itr: created_gws[group_key][gw_id].sm_state) {
	state_itr.second = gw_states_per_group_t::GW_STANDBY_STATE;
      }
      propose_pending = true;
    } else {
      //========= prepare to Failback to this GW =========
      // find the GW that took over on the group st.ana_grp_id
      std::chrono::seconds failback_delay = g_conf().get_val<std::chrono::seconds>
                           ("mon_nvmeofgw_failback_delay");
      if (failback_delay == std::chrono::seconds{0}) {
        find_failback_gw(gw_id, group_key, propose_pending);
      } else {
        st.delay_failbacks_ts = std::chrono::system_clock::now() + failback_delay;
        dout(4) << "failback delay " << failback_delay
                << " set for gw "<< gw_id << dendl;
      }
    }
  } else if (st.availability == gw_availability_t::GW_AVAILABLE) {
    for (auto& state_itr: created_gws[group_key][gw_id].sm_state) {
      fsm_handle_gw_alive(
	gw_id, group_key, gw_state->second, state_itr.second,
	state_itr.first, last_osd_epoch, propose_pending);
    }
  }
  if (propose_pending) {
    validate_gw_map(group_key);
    increment_gw_epoch(group_key);
  }
}

bool NVMeofGwMap::consume_expired_skip_failovers()
{
  const std::chrono::system_clock::time_point not_set{};
  const auto now = std::chrono::system_clock::now();
  bool expired = false;
  for (auto& [group_key, gws_states] : created_gws) {
    for (auto& [gw_id, state] : gws_states) {
      if (state.allow_failovers_ts != not_set &&
          state.allow_failovers_ts <= now) {
        state.allow_failovers_ts = not_set;
        expired = true;
      }
    }
  }
  return expired;
}

void NVMeofGwMap::handle_abandoned_ana_groups(bool& propose)
{
  propose = false;
  std::chrono::system_clock::time_point now =
           std::chrono::system_clock::now();
  for (auto& [group_key, gws_states]: created_gws) {

    for (auto& [gw_id, state] : gws_states) { // loop for GWs inside nqn group
      bool disaster_cleanup = false;
      bool in_disaster =
        is_location_in_disaster(group_key, state.location, disaster_cleanup);
      // 1. Failover missed : is there is a GW in unavailable state?
      // if yes, is its ANA group handled by some other GW?
      if ( (state.availability == gw_availability_t::GW_UNAVAILABLE ||
          state.availability == gw_availability_t::GW_DELETING ||
          state.availability == gw_availability_t::GW_CREATED ||
	      (in_disaster && !disaster_cleanup)) &&
 	      state.ana_grp_id != REDUNDANT_GW_ANA_GROUP_ID) {
	auto found_gw_for_ana_group = false;
	for (auto& gw_state2 : gws_states) {
	  NvmeGwMonState& state2 = gw_state2.second;
	  if (state2.availability == gw_availability_t::GW_AVAILABLE &&
	      (state2.sm_state[state.ana_grp_id] ==
	       gw_states_per_group_t::GW_ACTIVE_STATE)) {
	    found_gw_for_ana_group = true; // found GW that currently handles the ana group
	    break;
	  }
	}
        // choose the GW for handle ana group
	if (found_gw_for_ana_group == false) {
	  dout(10) << "Not found GW  that handles ANA grp "
		   << (int)state.ana_grp_id << " find candidate "<< dendl;
	  for (auto& state_itr: created_gws[group_key][gw_id].sm_state) {
	    find_failover_candidate(gw_id, group_key, state_itr.first, propose);
	  }
	}
      } else if (state.availability == gw_availability_t::GW_AVAILABLE &&
		 state.ana_grp_id != REDUNDANT_GW_ANA_GROUP_ID &&
		 (state.sm_state[state.ana_grp_id] ==
		  gw_states_per_group_t::GW_STANDBY_STATE)) {
	// 2. Failback missed: Check this GW is Available and Standby and
	// no other GW is doing Failback to it

  if (state.delay_failbacks_ts < now) {
	find_failback_gw(gw_id, group_key, propose);
  } else {
    dout(4) << "failback not allowed for GW "<< gw_id
            << " failback delay  not expired yet" << dendl;
  }
      }
    }
    check_relocate_ana_groups(group_key, propose);
    if (propose) {
      validate_gw_map(group_key);
      increment_gw_epoch(group_key);
    }
  }
}

void NVMeofGwMap::check_relocate_ana_groups(const NvmeGroupKey& group_key,
         bool &propose) {
  /* loop for all locations:
   * if location in normal state or "disaster_locations"
   * found in recovering state state - find all gws in location.
   * add ana-grp of not Available gws to the list.
   * if ana-grp is already active on some gw in location skip it
   * for ana-grp in list make relocation.
   * if all ana-grps in location active remove location from the map disaster_locations.group
  */
  if (!mon->get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_NVMEOF_BEACON_DIFF)) {
    dout(4) << "relocate is not allowed - feature is not installed"
            << group_key << dendl;
       return ;
  }
  std::list<NvmeAnaGrpId>  reloc_list;
  std::unordered_set<NvmeLocation> locations_set;
  auto& gws_states = created_gws[group_key];
  for (auto& gw_state : gws_states) {// build locations set
    locations_set.insert(gw_state.second.location);
  }
  for (NvmeLocation location : locations_set) {
    bool cleanup_in_process;
    reloc_list.clear();
    bool disaster =  is_location_in_disaster(group_key, location, cleanup_in_process);
    if ((disaster && cleanup_in_process) || (!disaster)) {
      uint32_t num_gw_in_location = 0;
      uint32_t num_active_ana_in_location = 0;
      for (auto& gw_state : gws_states) { // loop for GWs inside group-key
        NvmeGwMonState& state = gw_state.second;
        if (state.location == location) {
          num_gw_in_location++;
          if (state.availability != gw_availability_t::GW_AVAILABLE) {
            reloc_list.push_back(state.ana_grp_id);
          } else { // in parallel check condition to complete failback-in-process
            for (auto& state_it: state.sm_state) {
              if (state_it.second == gw_states_per_group_t::GW_ACTIVE_STATE) {
                num_active_ana_in_location ++;
              }
            }
          }
        }
      }
      if (disaster && (num_gw_in_location == num_active_ana_in_location))
      { // All ana groups of disaster location are in Active state
        bool removed_loc = disaster_map_remove_location(group_key, location);
        if (removed_loc) {
          dout(4) <<  "the location entry is erased "<< location
                  << " from disaster-locations num_ana_groups in location "
                  << num_gw_in_location
                  << " from the failbacks-in-progress of group " << group_key <<dendl;
          propose = true;
        }
        return;
      }
    // for all ana groups in the list do relocate
      for (auto& anagrp : reloc_list) {
        for (auto& [gw_id, state] : gws_states) { // loop for GWs inside group-key
          if (state.sm_state[anagrp] == gw_states_per_group_t::GW_ACTIVE_STATE) {
            if (state.location == location) { // already relocated to the location
              dout(10) << "ana " << anagrp << " already in " << location << dendl;
              break;
            } else { // try to relocate
                dout(10) << "ana " << anagrp
                    << " relocate to " << location << dendl;
                relocate_ana_grp(gw_id, group_key, anagrp,
                      location, propose);
                return; // allow just 1 relocation during a tick()
            }
          }
        }
      }
    }
  }
}

int NVMeofGwMap::relocate_ana_grp(const NvmeGwId &src_gw_id,
  const NvmeGroupKey& group_key, NvmeAnaGrpId grpid, NvmeLocation& location,
  bool &propose){
  /* grpid should be in Active state on src_gw_id as precondition
   * function tries to found the minimum loaded gw in location
   * if found, relocate ana grp to it using regular failback FSM
  */
  constexpr uint32_t   MAX_NUM_ANA_GROUPS_FOR_RELOCATE = 0xFFF;
  uint32_t min_num_ana_groups_in_gw =  MAX_NUM_ANA_GROUPS_FOR_RELOCATE;
  NvmeGwId min_gw_id;
  auto& gws_states = created_gws[group_key];

  for (auto& [gw_id, state] : gws_states) { // loop for GWs inside group-key
    uint32_t current_ana_groups_in_gw = 0;
    if (state.location == location && state.availability ==
        gw_availability_t::GW_AVAILABLE) {
     //find minimum loaded gw in location for relocate anagr to it
      for (auto& state_itr: state.sm_state) {
        NvmeAnaGrpId anagrp = state_itr.first;
        // if found some gw in intermediate state - exit the process
        // need to calculate the correct loading of Active groups
        if ( (state.sm_state[anagrp] !=
           gw_states_per_group_t::GW_ACTIVE_STATE) &&
            (state.sm_state[anagrp] !=
                gw_states_per_group_t::GW_STANDBY_STATE)
           ) {
          dout(10) << "relocatе: found gw in intermediate state "
           << gw_id << " state " << state.sm_state[anagrp] << dendl;
          return 0;
        }
        if (state.sm_state[anagrp] ==
          gw_states_per_group_t::GW_ACTIVE_STATE) {
          // how many ANA groups are handled by this GW
          current_ana_groups_in_gw ++;
          if (current_ana_groups_in_gw < min_num_ana_groups_in_gw ) {
            min_num_ana_groups_in_gw = current_ana_groups_in_gw;
            min_gw_id = gw_id;
          }
        }
      }
    }
  }
  dout(10) << "found min loaded gw for relocate " << min_gw_id << " location "
      << location << "min load " << min_num_ana_groups_in_gw << dendl;

  if (min_num_ana_groups_in_gw <  MAX_NUM_ANA_GROUPS_FOR_RELOCATE) {
    dout(4) << "relocate starts ANA group " << grpid << " location " << location << dendl;
    fsm_handle_failback_and_relocation(min_gw_id, src_gw_id, group_key, grpid, propose);
  }
  return 0;
}

void NVMeofGwMap::set_failover_gw_for_ANA_group(
  const NvmeGwId &failed_gw_id, const NvmeGroupKey& group_key,
  const NvmeGwId &gw_id, NvmeAnaGrpId ANA_groupid)
{
  NvmeGwMonState& gw_state = created_gws[group_key][gw_id];
  NvmeGwMonState& failed_gw_state = created_gws[group_key][failed_gw_id];
  epoch_t epoch = 0;
  dout(10) << "Found failover GW " << gw_id
	   << " for ANA group " << (int)ANA_groupid << dendl;
  if (failed_gw_state.availability == gw_availability_t::GW_CREATED) {
    dout(10) << "Failover GW " << gw_id <<
       " takes over the group of GW in Created state " <<
       failed_gw_id  << dendl;
    // just take over on the group of created GW
    gw_state.active_state(ANA_groupid);
    return;
  }
  int rc = blocklist_gw(failed_gw_id, group_key, ANA_groupid, epoch, true);
  if (rc == -EAGAIN) {
    dout(4) << "defer failover of ANA group " << (int)ANA_groupid
	    << " until OSDMonitor is writeable" << dendl;
    return;
  }
  if (rc) {
    //start failover even when nonces are empty !
    gw_state.active_state(ANA_groupid);
  } else {
    gw_state.sm_state[ANA_groupid] =
      gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL;
    gw_state.blocklist_data[ANA_groupid].osd_epoch = epoch;
    gw_state.blocklist_data[ANA_groupid].is_failover = true;
    gw_state.blocklist_data[ANA_groupid].addrs = last_blocklist_addrs;
    // start Failover preparation timer
    start_timer(gw_id, group_key, ANA_groupid, 30);
  }
}

void NVMeofGwMap::find_failback_gw(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, bool &propose)
{
  auto& gws_states = created_gws[group_key];
  auto& gw_state = created_gws[group_key][gw_id];
  bool do_failback = false;
  bool allow_inter_location = true;
  bool cleanup_in_process = false;
  if (is_location_in_disaster(group_key, gw_state.location, cleanup_in_process)) {
    if (!cleanup_in_process) {
      allow_inter_location = false;
    }
  }
  dout(10) << "Find failback GW for GW " << gw_id << "location "
           << gw_state.location << dendl;
  for (auto& [found_gw_id, st]: gws_states) {
    // some other gw owns or owned the desired ana-group
    if (st.sm_state[gw_state.ana_grp_id] !=
	gw_states_per_group_t::GW_STANDBY_STATE) {
      // if candidate is in state ACTIVE for the desired ana-group,
      // then failback starts immediately, otherwise need to wait
      do_failback = true;
      dout(10) << "Found some gw " << found_gw_id
	       << " in state " << st.sm_state[gw_state.ana_grp_id]  << dendl;
      break;
    }
  }

  if (do_failback == false) {
    // No other gw currently performs some activity with desired ana
    // group of coming-up GW - so it just takes over on the group
    if(allow_inter_location == false) {
      dout (10) << "Failback GW candidate was not found but "
                << "location of the gw " << gw_id
                << "is currently in disaster state" <<dendl;
      return;
    }
    dout(10) << "Failback GW candidate was not found, "
	     << "just set Optimized to group " << gw_state.ana_grp_id
	     << " to GW " << gw_id << dendl;
    gw_state.active_state(gw_state.ana_grp_id);
    propose = true;
    return;
  }

  // try to do_failback
  for (auto& [failback_gw_id, st]: gws_states) {
    if (st.sm_state[gw_state.ana_grp_id] ==
	gw_states_per_group_t::GW_ACTIVE_STATE) {
      dout(10)  << "Found Failback GW " << failback_gw_id
		<< " that previously took over the ANAGRP "
		<< gw_state.ana_grp_id << " of the available GW "
		<< gw_id << "location " << st.location << dendl;
      if (st.location != gw_state.location && !allow_inter_location ) {
        //not allowed inter-location failbacks
        dout(10) << "not allowed interlocation failbacks. GW "
        << gw_id << dendl;
        return;
      }
      fsm_handle_failback_and_relocation(gw_id, failback_gw_id, group_key,
                    gw_state.ana_grp_id, propose);
      break;
    }
  }
}


int  NVMeofGwMap::find_failover_gw_logic(const NvmeGroupKey& group_key,
                  NvmeGwMonStates& gws_states, NvmeLocation& location,
                   NvmeGwId& min_loaded_gw_id, bool ignore_locations)
{
#define ILLEGAL_GW_ID " "
#define MIN_NUM_ANA_GROUPS 0xFFF
    int min_num_ana_groups_in_gw = MIN_NUM_ANA_GROUPS;
    min_loaded_gw_id = ILLEGAL_GW_ID;
    int active_ana_groups_in_gw = 0;
    int num_busy = 0, num_gws = 0;
    // for all the gateways of the subsystem
    // find the gws  related to the same location as in anagrp
    for (auto& [found_gw_id, st]: gws_states) {
      if ((st.availability == gw_availability_t::GW_AVAILABLE) &&
          (ignore_locations || st.location == location)) {
	num_gws ++;
	active_ana_groups_in_gw = 0;
	bool cleanup_in_process = false;
	if (is_location_in_disaster(group_key, st.location, cleanup_in_process)) {
	  continue;
	}
	for (auto& state_itr: st.sm_state) {
	  NvmeAnaGrpId anagrp = state_itr.first;
	  if ((st.sm_state[anagrp] ==
	       gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED) ||
	      (st.sm_state[anagrp] ==
	       gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED) ||
	      (st.sm_state[anagrp] ==
	       gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL)) {
	    active_ana_groups_in_gw = 0xFFFF;
	    num_busy ++;
	    break; // dont take into account   GWs in the transitive state
	  } else if (st.sm_state[anagrp] ==
		     gw_states_per_group_t::GW_ACTIVE_STATE) {
            // how many ANA groups are handled by this GW
	    active_ana_groups_in_gw++;
	  }
	}
	if (min_num_ana_groups_in_gw > active_ana_groups_in_gw) {
	  min_num_ana_groups_in_gw = active_ana_groups_in_gw;
	  min_loaded_gw_id = found_gw_id;
	  dout(10) << "choose: gw-id  min_ana_groups " << min_loaded_gw_id
		   << active_ana_groups_in_gw << " min "
		   << min_num_ana_groups_in_gw << dendl;
	}
      }
    }
    if (min_loaded_gw_id !=ILLEGAL_GW_ID) { // some GW choosen
      return 0;
    } else if (num_busy) {
      dout(4) << "some GWs are busy " << num_busy
              << "num Available " << num_gws << dendl;
      return -EBUSY;
    } else {
      dout(4) << "no GWs in Active state. num Available " << num_gws << dendl;
      return -ENOENT;
    }
}

void  NVMeofGwMap::find_failover_candidate(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  NvmeAnaGrpId grpid, bool &propose_pending)
{
  dout(10) << __func__<< " for " << gw_id << " Ana-grp " << grpid << dendl;
  std::chrono::system_clock::time_point now = std::chrono::system_clock::now();
  NvmeGwId min_loaded_gw_id = ILLEGAL_GW_ID;
  auto& gws_states = created_gws[group_key];
  auto gw_state = gws_states.find(gw_id);
  NvmeLocation ana_location = gw_state->second.location;
  if (gw_state->second.allow_failovers_ts > now) {
    dout(4) << "gw " << gw_id << " skip-failovers is set " << dendl;
    return;
  }
  entity_addrvec_t nonce_addrs;
  if (collect_gw_nonce_addrs(gw_state->second, nonce_addrs) &&
      !osdmon_writeable()) {
    dout(4) << "defer failover candidate search for GW " << gw_id
	    << " until OSDMonitor is writeable" << dendl;
    return;
  }
  // this GW may handle several ANA groups and  for each
  // of them need to found the candidate GW
  if ((gw_state->second.sm_state[grpid] ==
       gw_states_per_group_t::GW_ACTIVE_STATE) ||
      gw_state->second.ana_grp_id == grpid) {

    // for all the gateways of the subsystem
    for (auto& [gw_id, st]: gws_states) {
      // some GW already started failover/failback on this group
      if (st.sm_state[grpid] ==  gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL) {
	dout(4) << "Warning : Failover" << st.blocklist_data[grpid].is_failover
		<<  " already started for the group " << grpid
		<< " by GW " << gw_id << dendl;
	gw_state->second.standby_state(grpid);
	return ;
      }
    }
    // Find a GW that takes over the ANA group(s)
    //Find GW among the GWs belong to the same location
    int rc = find_failover_gw_logic(group_key, gws_states, ana_location,
               min_loaded_gw_id, false);
    if (rc == -ENOENT) {
      // looks at all GWs
      dout(10) << "Find Failover GW -look at all Gateways in the pool/group" << dendl;
      rc = find_failover_gw_logic(group_key, gws_states, ana_location,
                 min_loaded_gw_id, true);
    }
    if (min_loaded_gw_id != ILLEGAL_GW_ID) {
      propose_pending = true;
      set_failover_gw_for_ANA_group(gw_id, group_key, min_loaded_gw_id, grpid);
    } else {
      // not found candidate but map changed.
      if (gw_state->second.sm_state[grpid] ==
	  gw_states_per_group_t::GW_ACTIVE_STATE) {
	propose_pending = true;
	dout(10) << "gw down:  no candidate found " << dendl;
      }
    }
    gw_state->second.standby_state(grpid);
  }
}

void NVMeofGwMap::fsm_handle_gw_alive(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  NvmeGwMonState & gw_state, gw_states_per_group_t state,
  NvmeAnaGrpId grpid, epoch_t& last_osd_epoch, bool &map_modified)
{
  switch (state) {
  case gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL:
  {
    int timer_val = get_timer(gw_id, group_key, grpid);
    NvmeGwMonState& gw_map = created_gws[group_key][gw_id];
    if (blocklist_complete(gw_map.blocklist_data[grpid], last_osd_epoch)) {
      dout(10) << "is-failover: " << gw_map.blocklist_data[grpid].is_failover
	       << " osd epoch changed from "
	       << gw_map.blocklist_data[grpid].osd_epoch
	       << " to "<< last_osd_epoch
	       << " Ana-grp: " << grpid
	       << " timer:" << timer_val << dendl;
      // Failover Gw still alive and guaranteed that
      gw_state.active_state(grpid);
      // ana group wouldnt be taken back  during blocklist wait period
      cancel_timer(gw_id, group_key, grpid);
      map_modified = true;
    } else {
      dout(20) << "osd epoch not changed from "
	       <<  gw_map.blocklist_data[grpid].osd_epoch
	       << " to "<< last_osd_epoch
	       << " Ana-grp: " << grpid
	       << " timer:" << timer_val << dendl;
    }
  }
  break;

  default:
    break;
  }
}

void NVMeofGwMap::fsm_handle_gw_no_subsystems(
    const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
    gw_states_per_group_t state, NvmeAnaGrpId grpid,  bool &map_modified)
{
  switch (state) {
  case gw_states_per_group_t::GW_STANDBY_STATE:
  case gw_states_per_group_t::GW_IDLE_STATE:
    // nothing to do
    break;

  case gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL:
  {
    cancel_timer(gw_id, group_key, grpid);
    auto& gw_st = created_gws[group_key][gw_id];
    gw_st.standby_state(grpid);
    map_modified = true;
  }
  break;

  case gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED:
  {
    auto& gw_id_st = created_gws[group_key][gw_id];
    cancel_timer(gw_id, group_key,  grpid);
    map_modified = true;
    for (auto& gw_st: created_gws[group_key]) {
      auto& st = gw_st.second;
      // found GW   that was intended for  Failback for this ana grp
      if (st.sm_state[grpid] ==
      gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED) {
    dout(4) << "Warning: Outgoing Failback when GW is without subsystems"
        <<" Owner GW set to standby state " << gw_st.first << "for ANA Group "
        << grpid << dendl;
    st.standby_state(grpid);
    break;
      }
    }
    dout(4) << "Warning: Outgoing Failback when GW is without subsystems"
       <<" Failback GW set to standby state " << gw_id << "for ANA Group "
       << grpid << dendl;
    gw_id_st.standby_state(grpid);
  }
  break;

  case gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED:
  case gw_states_per_group_t::GW_ACTIVE_STATE:
  {
    dout(4) << "Set state to Standby for GW " << gw_id << " group "
        << grpid << dendl;
    auto& gw_st = created_gws[group_key][gw_id];
    gw_st.standby_state(grpid);
  }
  break;

  default:
  {
    dout(4) << "Error : Invalid state " << state << "for GW " << gw_id  << dendl;
  }
  }
}

void NVMeofGwMap::fsm_handle_gw_down(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  gw_states_per_group_t state, NvmeAnaGrpId grpid,  bool &map_modified)
{
  switch (state) {
  case gw_states_per_group_t::GW_STANDBY_STATE:
  case gw_states_per_group_t::GW_IDLE_STATE:
    // nothing to do
    break;

  case gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL:
  {
    cancel_timer(gw_id, group_key, grpid);
    map_modified = true;
  }
  break;

  case gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED:
  {
    auto& gw_id_st = created_gws[group_key][gw_id];
    cancel_timer(gw_id, group_key,  grpid);
    map_modified = true;
    for (auto& gw_st: created_gws[group_key]) {
      auto& st = gw_st.second;
      // found GW   that was intended for  Failback for this ana grp
      if (st.sm_state[grpid] ==
	  gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED) {
	dout(4) << "Warning: Outgoing Failback when GW is down back"
		<<"Owner GW set to standby state " << gw_id << "for ANA Group "
		<< grpid << dendl;
	st.standby_state(grpid);
	break;
      }
    }
    dout(4) << "Warning: Outgoing Failback when GW is down back"
       <<" Failback GW set to standby state " << gw_id << "for ANA Group "
       << grpid << dendl;
    gw_id_st.standby_state(grpid);
  }
  break;

  case gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED:
    // nothing to do - let failback timer expire
    break;

  case gw_states_per_group_t::GW_ACTIVE_STATE:
  {
    find_failover_candidate(gw_id, group_key, grpid, map_modified);
  }
  break;

  default:
  {
    dout(4) << "Error : Invalid state " << state << "for GW " << gw_id  << dendl;
  }
  }
}

void NVMeofGwMap::fsm_handle_gw_delete(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  gw_states_per_group_t state , NvmeAnaGrpId grpid, bool &map_modified) {
  //This function is called when GW already passed Failover and its native
  //Ana group has no volumes, so some states are not relevant
  switch (state) {
  case gw_states_per_group_t::GW_STANDBY_STATE:
  case gw_states_per_group_t::GW_IDLE_STATE:
  case gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED:
  {
    NvmeGwMonState& gw_state = created_gws[group_key][gw_id];

    // Try to find GW that temporary owns gw-id group that is about to disappear!
    // - if found, this GW should pass to standby for this group
    if (grpid == gw_state.ana_grp_id) {
      auto& gateway_states = created_gws[group_key];
      for (auto& gs: gateway_states) {
	if ((gs.second.sm_state[grpid] ==
	     gw_states_per_group_t::GW_ACTIVE_STATE) ||
	    (gs.second.sm_state[grpid] ==
	     gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED)) {
	  gs.second.standby_state(grpid);
	  map_modified = true;
	  if (gs.second.sm_state[grpid] ==
	      gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED) {
	    cancel_timer(gs.first, group_key, grpid);
	  }
	  break;
	}
      }
    }
  }
  break;

  default: {
    dout(4) << "Error : Invalid state " << state
	    << "for GW " << gw_id  << dendl;
  }
  }
  if (map_modified) {
    validate_gw_map(group_key);
    increment_gw_epoch(group_key);
  }
}

void NVMeofGwMap::fsm_handle_failback_and_relocation(
  const NvmeGwId &owner_gw_id, const NvmeGwId &failover_gw_id,
  const NvmeGroupKey& group_key,
  NvmeAnaGrpId grpid,  bool &map_modified)
{
  auto& gws_states = created_gws[group_key];
  gws_states[failover_gw_id].sm_state[grpid] =
    gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED;
  start_timer(failover_gw_id, group_key, grpid, 3);

  gws_states[owner_gw_id].sm_state[grpid] =
    gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED;
  map_modified = true;
}

void NVMeofGwMap::fsm_handle_to_expired(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  NvmeAnaGrpId grpid,  bool &map_modified)
{
  // GW in Fail-back preparation state fbp
  auto& fbp_gw_state = created_gws[group_key][gw_id];
  bool grp_owner_found = false;
  if (fbp_gw_state.sm_state[grpid] ==
      gw_states_per_group_t::GW_WAIT_FAILBACK_PREPARED) {
    for (auto& gw_state: created_gws[group_key]) {
      auto& st = gw_state.second;
      // group owner
      if (st.sm_state[grpid] ==
          gw_states_per_group_t::GW_OWNER_WAIT_FAILBACK_PREPARED) {
	grp_owner_found = true;
	if (st.availability == gw_availability_t::GW_AVAILABLE) {
	  if (!(fbp_gw_state.last_gw_map_epoch_valid &&
		st.last_gw_map_epoch_valid)) {
	    // Timer is not cancelled so it would expire over
	    // and over as long as both gws are not updated
	    dout(10) << "gw " << gw_id  <<" or gw "
		     << gw_state.first  << "map epochs are not updated "<< dendl;
	    return;
	  }
	}
	cancel_timer(gw_id, group_key, grpid);
	map_modified = true;
	// unconditionaly previous failover GW  set to standby
	fbp_gw_state.standby_state(grpid);
	if (st.availability == gw_availability_t::GW_AVAILABLE) {
	  st.active_state(grpid);
	  dout(10)  << "Expired Failback-preparation timer from GW "
	            << gw_id << " ANA groupId "<< grpid << dendl;
	  break;
	}
	else {
      st.standby_state(grpid);
      dout(10) << "GW failed during failback/relocation persistency interval"
               << gw_state.first << dendl;
    }
      }
    }
    if (grp_owner_found == false) {
      cancel_timer(gw_id, group_key, grpid);
      fbp_gw_state.standby_state(grpid);
      dout(4) << "group owner/relocation target not found "
              << grpid << " GW: " << gw_id << dendl;
      dout(10) << "Failback unsuccessfull GW: " << gw_id
               << " becomes Standby for the ANA groupId " << grpid  << dendl;
      map_modified = true;
    }
  } else if (fbp_gw_state.sm_state[grpid] ==
	     gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL) {
    dout(4) << "Warning: Expired GW_WAIT_BLOCKLIST_CMPL timer "
	    << "from GW, Force exit the GW " << gw_id
	    << " ANA groupId: "<< grpid << dendl;
    //another Trigger for GW down (failover)
    process_gw_map_gw_down(gw_id, group_key, map_modified);
  }
  if (map_modified) {
    validate_gw_map(group_key);
    increment_gw_epoch(group_key);
  }
}

void NVMeofGwMap::get_health_checks(health_check_map_t *checks) 
{
  list<string> singleGatewayDetail;
  list<string> gatewayDownDetail;
  list<string> gatewayInDeletingDetail;
  int deleting_gateways = 0;
  for (const auto& [group_key, gw_created_map]: created_gws) {
    auto& group = group_key.second;
    if ( gw_created_map.size() == 1) {
      ostringstream ss;
      ss << "NVMeoF Gateway Group '" << group << "' has 1 gateway." ;
      singleGatewayDetail.push_back(ss.str());
    }
    for (const auto& [gw_id, gw_created]: gw_created_map) {
      if (gw_created.availability == gw_availability_t::GW_UNAVAILABLE) {
        ostringstream ss;
        ss << "NVMeoF Gateway '" << gw_id << "' is unavailable." ;
        gatewayDownDetail.push_back(ss.str());
      } else if (gw_created.availability == gw_availability_t::GW_DELETING) {
        deleting_gateways++;
        utime_t now = ceph_clock_now();
        bool found_deleting_time = false;
        auto gws_deleting_time = mon->nvmegwmon()->gws_deleting_time;
        auto group_it = gws_deleting_time.find(group_key);
        if (group_it != gws_deleting_time.end()) {
          auto& gw_map = group_it->second;
          auto gw_it = gw_map.find(gw_id);
          if (gw_it != gw_map.end()) {
            found_deleting_time = true;
            utime_t delete_time = gw_it->second;
            if ((now - delete_time) > g_conf().get_val<std::chrono::seconds>("mon_nvmeofgw_delete_grace").count()) {
              ostringstream ss;
              ss << "NVMeoF Gateway '" << gw_id << "' is in deleting state.";
              gatewayInDeletingDetail.push_back(ss.str());
            }
          }
        }
        if (!found_deleting_time) {
          // DELETING gateway not found in gws_deleting_time, set timeout now 
          mon->nvmegwmon()->gws_deleting_time[group_key][gw_id] = now; 
        }
      }
    }
  }
  if (deleting_gateways == 0) {
    // no gateway in GW_DELETING state currently, flush old gws_deleting_time
    mon->nvmegwmon()->gws_deleting_time.clear();
  }

  if (!singleGatewayDetail.empty()) {
    ostringstream ss;
    ss << singleGatewayDetail.size() << " group(s) have only 1 nvmeof gateway"
      << "; HA is not possible with single gateway.";
    auto& d = checks->add("NVMEOF_SINGLE_GATEWAY", HEALTH_WARN,
        ss.str(), singleGatewayDetail.size());
    d.detail.swap(singleGatewayDetail);
  }
  if (!gatewayDownDetail.empty()) {
    ostringstream ss;
    ss << gatewayDownDetail.size() << " gateway(s) are in unavailable state"
      << "; gateway might be down, try to redeploy.";
    auto& d = checks->add("NVMEOF_GATEWAY_DOWN", HEALTH_WARN,
        ss.str(), gatewayDownDetail.size());
    d.detail.swap(gatewayDownDetail);
  }
  if (!gatewayInDeletingDetail.empty()) {
    ostringstream ss;
    ss << gatewayInDeletingDetail.size() << " gateway(s) are in deleting state"
      << "; namespaces are automatically balanced across remaining gateways, "
      << "this should take a few minutes.";
    auto& d = checks->add("NVMEOF_GATEWAY_DELETING", HEALTH_WARN,
        ss.str(), gatewayInDeletingDetail.size());
    d.detail.swap(gatewayInDeletingDetail);
  }
}

bool NVMeofGwMap::osdmon_writeable() const
{
  return mon && mon->osdmon()->is_writeable();
}

void NVMeofGwMap::snapshot_gw_nonces(NvmeGwMonState& gw_state) const
{
  for (const auto& sub: gw_state.subsystems) {
    for (const auto& ns: sub.namespaces) {
      auto& nonce_vec = gw_state.nonce_map[ns.anagrpid-1];
      if (std::find(nonce_vec.begin(), nonce_vec.end(), ns.nonce) == nonce_vec.end())
	nonce_vec.push_back(ns.nonce);
    }
  }
}

bool NVMeofGwMap::collect_gw_nonce_addrs(
  const NvmeGwMonState& gw_state, entity_addrvec_t& addr_vect) const
{
  NvmeNonceVector nonces;
  NvmeAnaNonceMap nonce_map;
  for (const auto& sub: gw_state.subsystems) {
    for (const auto& ns: sub.namespaces) {
      auto& nonce_vec = nonce_map[ns.anagrpid-1];
      if (std::find(nonce_vec.begin(), nonce_vec.end(), ns.nonce) == nonce_vec.end())
	nonce_vec.push_back(ns.nonce);
    }
  }
  if (nonce_map.empty()) {
    nonce_map = gw_state.nonce_map;
  }
  for (const auto& state_itr: gw_state.sm_state) {
    auto it = nonce_map.find(state_itr.first);
    if (it != nonce_map.end()) {
      nonces.insert(nonces.end(), it->second.begin(), it->second.end());
    }
  }
  if (nonces.empty()) {
    for (const auto& kv : gw_state.nonce_map) {
      nonces.insert(nonces.end(), kv.second.begin(), kv.second.end());
    }
  }
  if (nonces.empty()) {
    return false;
  }
  std::string str = "[";
  for (auto &it: nonces) {
    if (str != "[") str += ",";
    str += it;
  }
  str += "]";
  bool success = addr_vect.parse(&str[0]);
  dout(10) << str << " parse success " << success
	   << " network vector: " << addr_vect
	   << " " << addr_vect.size() << dendl;
  return success && addr_vect.size() > 0;
}

bool NVMeofGwMap::gw_nonces_blocklisted(const NvmeGwMonState& gw_state) const
{
  if (!mon) {
    return false;
  }
  entity_addrvec_t addr_vect;
  if (!collect_gw_nonce_addrs(gw_state, addr_vect)) {
    return false;
  }
  return mon->osdmon()->osdmap.is_blocklisted(addr_vect);
}

bool NVMeofGwMap::blocklist_complete(
  const Blocklist_data& data, epoch_t last_osd_epoch) const
{
  if (!mon || data.osd_epoch == 0 || data.osd_epoch > last_osd_epoch) {
    return false;
  }
  const OSDMap& osdmap = mon->osdmon()->osdmap;
  if (osdmap.get_epoch() < data.osd_epoch) {
    return false;
  }
  if (data.addrs.size()) {
    return osdmap.is_blocklisted(data.addrs);
  }
  // The addresses are not persisted, so they are unknown after an election.
  // The wait state and the OSDMap that carries the blocklist are committed in
  // one Paxos transaction, so reaching that epoch proves the blocklist.
  return true;
}

int NVMeofGwMap::blocklist_gw(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  NvmeAnaGrpId grpid, epoch_t &epoch, bool failover)
{
  NvmeGwMonState& gw_map = created_gws[group_key][gw_id];
  entity_addrvec_t addr_vect;

  if (!collect_gw_nonce_addrs(gw_map, addr_vect)) {
    // A previous ANA group of this same GW may already have recorded the
    // blocklist for this pending failover.
    if (osd_blocklist_pending && last_blocklist_gw == gw_id &&
	last_blocklist_addrs.size()) {
      epoch = last_blocklist_epoch;
      return 0;
    }
    last_blocklist_addrs = entity_addrvec_t();
    last_blocklist_gw.clear();
    last_blocklist_epoch = 0;
    dout(4) << "Error: No nonces context present for gw: "
	    << gw_id  << " ANA group: " << grpid << dendl;
    return 1;
  }

  if (!osdmon_writeable()) {
    dout(4) << "osdmon is not writable, defer blocklist of GW " << gw_id
	    << dendl;
    return -EAGAIN;
  }

  double d = g_conf().get_val<double>("mon_osd_blocklist_default_expire");
  utime_t expires = ceph_clock_now();
  expires += d;
  dout(10) << " blocklist timestamp " << expires << dendl;

  epoch = mon->osdmon()->blocklist(addr_vect, expires);
  last_blocklist_addrs = addr_vect;
  last_blocklist_gw = gw_id;
  last_blocklist_epoch = epoch;
  osd_blocklist_pending = true;
  dout(10) << " mon->osdmon()->blocklist: epoch : " << epoch
	   << " address vector: " << addr_vect << " "
	   << addr_vect.size() << dendl;
  return 0;
}

bool NVMeofGwMap::reconcile_committed_blocklist(bool &propose_pending)
{
  bool modified = false;
  if (!mon) {
    return false;
  }

  for (auto& [group_key, gws_states] : created_gws) {
    for (auto& [gw_id, state] : gws_states) {
      if (state.availability == gw_availability_t::GW_AVAILABLE &&
	  gw_nonces_blocklisted(state)) {
	dout(1) << "reconcile: GW " << gw_id
		<< " is AVAILABLE but nonce addresses are blocklisted"
		<< dendl;
	if (process_gw_map_gw_down(gw_id, group_key, propose_pending) == 0) {
	  modified = true;
	}
      }
    }

    for (auto& [gw_id, state] : gws_states) {
      for (auto& [grpid, sm] : state.sm_state) {
	if (sm != gw_states_per_group_t::GW_WAIT_BLOCKLIST_CMPL) {
	  continue;
	}
	auto& data = state.blocklist_data[grpid];
	if (data.addrs.size() == 0) {
	  // Unknown after an election; blocklist_complete() uses the epoch.
	  continue;
	}
	if (data.osd_epoch != 0 &&
	    mon->osdmon()->osdmap.get_epoch() >= data.osd_epoch &&
	    mon->osdmon()->osdmap.is_blocklisted(data.addrs)) {
	  continue;
	}
	if (!osdmon_writeable()) {
	  dout(4) << "reconcile: cannot reissue blocklist yet for GW "
		  << gw_id << dendl;
	  continue;
	}
	double d = g_conf().get_val<double>("mon_osd_blocklist_default_expire");
	utime_t expires = ceph_clock_now();
	expires += d;
	data.osd_epoch = mon->osdmon()->blocklist(data.addrs, expires);
	osd_blocklist_pending = true;
	propose_pending = true;
	modified = true;
	dout(1) << "reconcile: reissued blocklist for GW " << gw_id
		<< " ANA group " << grpid
		<< " epoch " << data.osd_epoch << dendl;
      }
    }
  }
  return modified;
}

void  NVMeofGwMap::validate_gw_map(const NvmeGroupKey& group_key)
{
  for (auto& gw_created: created_gws[group_key]) {
    auto gw_id = gw_created.first;
    for (auto& state_itr: created_gws[group_key][gw_id].sm_state) {
      NvmeAnaGrpId ana_group = state_itr.first;
      int count = 0;
      for (auto& gw_created_pair: created_gws[group_key]) {
	auto& st = gw_created_pair.second;
	if (st.sm_state[ana_group] == gw_states_per_group_t::GW_ACTIVE_STATE) {
	  count ++;
	  if (count == 2) {
	    dout(1) << "Critical Error : number active states per ana-group "
		    << ana_group << "more than 1 in pool-group " << group_key
		    << dendl;
	    dout(4) << created_gws[group_key] << dendl;
	  }
	}
      }
    }
    break;
  }
}

bool NVMeofGwMap::put_gw_beacon_sequence_number(const NvmeGwId &gw_id,
	  int gw_version, const NvmeGroupKey& group_key,
	  uint64_t beacon_sequence, uint64_t& old_sequence)
{
  bool rc = true;
  NvmeGwMonState& gw_map = created_gws[group_key][gw_id];
  if (gw_version > BEACON_VERSION_LEGACY) {
    uint64_t seq_number = gw_map.beacon_sequence;
    if ((beacon_sequence != seq_number+1) &&
        !(beacon_sequence == 0 && seq_number == 0 )) {// new GW startup
        rc = false;
        old_sequence = seq_number;
        dout(4) << "Warning: GW " << gw_id
                << " sent beacon sequence out of order, expected "
                << seq_number +1 << " received " << beacon_sequence << dendl;
        gw_map.beacon_sequence_ooo = true;
    } else {
      gw_map.beacon_sequence = beacon_sequence;
    }
  }
  return rc;
}

bool NVMeofGwMap::set_gw_beacon_sequence_number(const NvmeGwId &gw_id,
	 int gw_version, const NvmeGroupKey& group_key, uint64_t beacon_sequence)
{
  NvmeGwMonState& gw_map = created_gws[group_key][gw_id];
  if (gw_version > BEACON_VERSION_LEGACY) {
      gw_map.beacon_sequence = beacon_sequence;
      gw_map.beacon_sequence_ooo = false;
      dout(10) << gw_id << " set beacon_sequence " << beacon_sequence << dendl;
  }
  return true;
}


void NVMeofGwMap::update_active_timers(bool &propose_pending)
{
  const auto now = std::chrono::system_clock::now();
  for (auto& [group_key, timers]: fsm_timers) {
    auto& [pool, group] = group_key;
    for (auto& [gw_id, to]: timers) {
      for (auto &to_itr:to.data) {
	if (to.data[to_itr.first].timer_started == 0) continue;
	dout(20) << "Checking timer for GW " << gw_id << " ANA GRP "
		 << to_itr.first<< " value(seconds): "
		 << (int)to.data[to_itr.first].timer_value << dendl;
	if (now >= to.data[to_itr.first].end_time) {
	  fsm_handle_to_expired(
	    gw_id,
	    std::make_pair(pool, group), to_itr.first, propose_pending);
	}
      }
    }
  }
}

void NVMeofGwMap::start_timer(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key,
  NvmeAnaGrpId anagrpid, uint8_t value_sec)
{
  fsm_timers[group_key][gw_id].data[anagrpid].timer_started = 1;
  fsm_timers[group_key][gw_id].data[anagrpid].timer_value = value_sec;
  dout(10) << "start timer for ana " << anagrpid << " gw "
	   << gw_id << "value sec " << (int)value_sec << dendl;
  const auto now = std::chrono::system_clock::now();
  fsm_timers[group_key][gw_id].data[anagrpid].end_time =
    now + std::chrono::seconds(value_sec);
}

int NVMeofGwMap::get_timer(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, NvmeAnaGrpId anagrpid)
{
  auto timer = fsm_timers[group_key][gw_id].data[anagrpid].timer_value;
  return timer;
}

void NVMeofGwMap::cancel_timer(
  const NvmeGwId &gw_id, const NvmeGroupKey& group_key, NvmeAnaGrpId anagrpid)
{
  fsm_timers[group_key][gw_id].data[anagrpid].timer_started = 0;
}
