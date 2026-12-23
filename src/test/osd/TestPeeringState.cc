// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU Library Public License as published by
 * the Free Software Foundation; either version 2, or (at your option)
 * any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Library Public License for more details.
 *
 */

 /* This is a test harness for testing PeeringState (with PGLog
  * and MissingLoc) and the peering process. Because the main
  * purpose of peering is to reconcile the state of a PG across
  * the cluster the test harness simulates multiple OSDs each with
  * their own instance of PeeringState and emulates messenger and
  * the OSD scheduler passing peering messages between them. This
  * allows both unit tests of individual functions and tests of
  * the whole peering cycle. PeeringState coordinates recovery
  * and backfill, the test harness emulates enough of PG and
  * PrimaryLogPG to allow this to be tested.
  */

#include <chrono>
#include <memory>
#include <thread>
#include <gtest/gtest.h>
#include "test/osd/MockConnection.h"
#include "test/osd/MockECRecPred.h"
#include "test/osd/MockECReadPred.h"
#include "test/osd/MockPeeringListener.h"
#include "crush/CrushWrapper.h"
#include "global/global_init.h"
#include "log/Log.h"
#include "messages/MOSDPeeringOp.h"
#include "messages/MOSDPGInfo2.h"
#include "messages/MOSDPGLog.h"
#include "msg/Connection.h"
#include "os/ObjectStore.h"

// dout using global context and OSD subsystem
// main sets OSD subsystem debug level
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd

using namespace std;

IsPGRecoverablePredicate *get_is_recoverable_predicate() {
  return new MockECRecPred();
}

IsPGReadablePredicate *get_is_readable_predicate() {
  return new MockECReadPred();
}

// Test fixture for PeeringState tests
class PeeringStateTest : public ::testing::Test {
protected:
  std::shared_ptr<OSDMap> osdmap;
  std::vector<int> up;
  std::vector<int> acting;
  std::vector<int> up_acting;
  int up_primary;
  int acting_primary;
  uint64_t pool_id;
  int pool_size;
  osd_reqid_t reqid;

  // Per OSD state
  std::map<int,unique_ptr<PeeringState>> osd_peeringstate;
  std::map<int,unique_ptr<PeeringCtx>> osd_peeringctx;
  std::map<int,unique_ptr<MockPeeringListener>> listeners;

  // Dpp helper
  // Generate log output that includes the OSD and shard (because tests
  // simulate multiple OSDs) and the PeeringState
  class DppHelper : public NoDoutPrefix {
    public:
    PeeringStateTest *t;
    int osd;
    int shard;
    DppHelper(CephContext *cct, unsigned subsys, PeeringStateTest *t, int osd, int shard)
    : NoDoutPrefix(cct, subsys), t(t), osd(osd), shard(shard) {}

    std::ostream& gen_prefix(std::ostream& out) const override
    {
      out << "osd " << osd << "(" << shard << "): ";
      if (t->osd_peeringstate.contains(osd)) {
        PeeringState *ps = t->osd_peeringstate[osd].get();
        out << *ps << " ";
      }
      return out;
    }
  };
  std::map<int,unique_ptr<DppHelper>> dpp;

  DoutPrefixProvider *get_dpp(int osd)
  {
    return dpp[osd].get();
  }

  PeeringState *get_ps(int osd)
  {
    return osd_peeringstate[osd].get();
  }

  bool has_ps(int osd)
  {
    return osd_peeringstate.contains(osd);
  }

  PeeringCtx *get_ctx(int osd)
  {
    return osd_peeringctx[osd].get();
  }

  MockPeeringListener *get_listener(int osd)
  {
    return listeners[osd].get();
  }

  // ============================================================================
  // Helpers for OSDMap, Pools, Epochs and Acting Set
  // ============================================================================

  // Helper to create OSDMap
  std::shared_ptr<OSDMap> setup_osdmap(int num_osds)
  {
    dout(0) << "setup_osdmap" << dendl;
    auto osdmap = std::make_shared<OSDMap>();
    uuid_d fsid;
    osdmap->build_simple(g_ceph_context, 0, fsid, num_osds);
    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    pending_inc.fsid = osdmap->get_fsid();
    entity_addrvec_t sample_addrs;
    sample_addrs.v.push_back(entity_addr_t());
    uuid_d sample_uuid;
    for (int i = 0; i < num_osds; ++i) {
      sample_uuid.generate_random();
      sample_addrs.v[0].nonce = i;
      pending_inc.new_state[i] = CEPH_OSD_EXISTS | CEPH_OSD_NEW;
      pending_inc.new_up_client[i] = sample_addrs;
      pending_inc.new_up_cluster[i] = sample_addrs;
      pending_inc.new_hb_back_up[i] = sample_addrs;
      pending_inc.new_hb_front_up[i] = sample_addrs;
      pending_inc.new_weight[i] = CEPH_OSD_IN;
      pending_inc.new_uuid[i] = sample_uuid;
      // Setup osd_xinfo as PeeringState checks features
      osd_xinfo_t xi;
      xi.features = CEPH_FEATURES_ALL;
      pending_inc.new_xinfo[i] = xi;
    }
    osdmap->apply_incremental(pending_inc);
    return osdmap;
  }

  // Helper to update OSDMap and the epoch number in each listener
  void apply_incremental(OSDMap::Incremental inc)
  {
    osdmap->apply_incremental(inc);
    for (const auto &[osd, l] : listeners) {
      l->current_epoch = osdmap->get_epoch();
    }
  }

  // Helper to create new OSDMap epoch and process up_thru and pg_temp updates
  // if_required - if set to true only generates a new epoch if up_thru or pg_temp change required
  // returns true if a new epoch was created
  bool new_epoch(bool if_required = false)
  {
    bool did_work = false;
    epoch_t e = osdmap->get_epoch();
    OSDMap::Incremental pending_inc(e + 1);
    pending_inc.fsid = osdmap->get_fsid();
    for (auto osd: up_acting) {
      if (has_ps(osd)) {
        if (get_ps(osd)->get_need_up_thru()) {
          dout(0) << "new_epoch updating up_thru for osd " << osd << dendl;
          pending_inc.new_up_thru[osd] = e;
          did_work = true;
        }
      }
      if (osd == acting_primary && get_listener(osd)) {
        MockPeeringListener *listener = get_listener(osd);
        if (listener->pg_temp_wanted) {
          dout(0) << "new_epoch updating acting set to " << listener->next_acting << dendl;
          acting = listener->next_acting;
          if (acting.empty()) {
            acting = up;
          }
          listener->pg_temp_wanted = false;
          did_work = true;
        }
      }
    }
    if (!did_work && !if_required) {
      // No need for a new epoch
      return false;
    }
    apply_incremental(pending_inc);
    return true;
  }

  // Note: Currently the acting and up set are being maintained separatly from
  // the OSDMap which gives the test harness a little more control over choice
  // of OSDs and shards than using CRUSH. It would probably be better to use
  // pg_upmap and pg_temp in the OSDMap to control this
  // Unlike OSDMap, the test harness requires both up and acting to be set
  // even if they are the same.

  // Helper to configure up set and acting set
  void setup_up_acting()
  {
    // Simple configuration - up set = acting set = {0, 1, 2, ... }
    up.clear();
    acting.clear();
    up_acting.clear();
    for (int osd = 0; osd < pool_size; osd++) {
      up.push_back(osd);
      acting.push_back(osd);
      up_acting.push_back(osd);
    }
    up_primary = 0;
    acting_primary = 0;
  }

  // Helper to create an EC Pool
  void create_ec_pool(int k = 2, int m = 2, bool fast_ec = true)
  {
    pool_size = k + m;
    OSDMap::Incremental new_pool_inc(osdmap->get_epoch() + 1);
    new_pool_inc.new_pool_max = osdmap->get_pool_max();
    new_pool_inc.fsid = osdmap->get_fsid();
    pool_id = ++new_pool_inc.new_pool_max;
    pg_pool_t empty;
    auto p = new_pool_inc.get_new_pool(pool_id, &empty);
    p->size = pool_size;
    p->min_size = k; // lower than normal to allow more error-injects
    p->set_pg_num(1);
    p->set_pgp_num(1);
    p->type = pg_pool_t::TYPE_ERASURE;
    int r = osdmap->crush->add_simple_rule(
        "erasure", "default", "osd", "",
        "indep", pg_pool_t::TYPE_ERASURE,
        &cerr);
    p->crush_rule = r;
    p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    // Warning - name not unique
    new_pool_inc.new_pool_names[pool_id] = "pool";
    std::map<std::string, std::string> erasure_code_profile =
      {{"plugin", "isa"},
       {"technique", "reed_sol_van"},
       {"k", fmt::format("{}", k)},
       {"m", fmt::format("{}", m)},
       {"stripe_unit", "16384"}};
    // Warning - profile not unique
    osdmap->set_erasure_code_profile(
        "default",
        erasure_code_profile);
    p->erasure_code_profile =
        "default";
    p->ec_data_shard_count = k;
    p->ec_coding_shard_count = m;
    p->set_flag(pg_pool_t::FLAG_EC_OVERWRITES);
    if (fast_ec) {
      p->nonprimary_shards.clear();
      for (int i = 1; i < k; i++) {
        p->nonprimary_shards.insert(shard_id_t(i));
      }
      p->set_flag(pg_pool_t::FLAG_EC_OPTIMIZATIONS);
    }
    apply_incremental(new_pool_inc);
    setup_up_acting();
  }

  // Helper to create a Replica Pool
  void create_rep_pool(int n = 3)
  {
    // Create a replica pool
    pool_size = n;
    OSDMap::Incremental new_pool_inc(osdmap->get_epoch() + 1);
    new_pool_inc.new_pool_max = osdmap->get_pool_max();
    new_pool_inc.fsid = osdmap->get_fsid();
    pool_id = ++new_pool_inc.new_pool_max;
    pg_pool_t empty;
    auto p = new_pool_inc.get_new_pool(pool_id, &empty);
    p->size = pool_size;
    p->min_size = 1; // lower than normal to allow more error-injects
    p->set_pg_num(1);
    p->set_pgp_num(1);
    p->type = pg_pool_t::TYPE_REPLICATED;
    p->crush_rule = 0;
    p->set_flag(pg_pool_t::FLAG_HASHPSPOOL);
    // Warning - name not unique
    new_pool_inc.new_pool_names[pool_id] = "pool";
    apply_incremental(new_pool_inc);
    setup_up_acting();
  }

  // Create a 2nd pool as an EC pool and set up migration from the old pool
  // Test cases run on the target pool
  void migrate_to_ec_pool_target(int k = 2, int m = 2, bool fast_ec = true)
  {
    uint64_t old_pool_id = pool_id;
    create_ec_pool(k, m, fast_ec);
    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    const pg_pool_t *sp = osdmap->get_pg_pool(old_pool_id);
    pg_pool_t *spi = pending_inc.get_new_pool(old_pool_id, sp);
    const pg_pool_t *tp = osdmap->get_pg_pool(pool_id);
    pg_pool_t *tpi = pending_inc.get_new_pool(pool_id, tp);
    spi->migration_src.reset();
    spi->migration_target = pool_id;
    tpi->migration_src = old_pool_id;
    tpi->migration_target.reset();
    spi->migrating_pgs.emplace(pg_t(0, old_pool_id));
    spi->lowest_migrated_pg = 1;
    apply_incremental(pending_inc);
    setup_up_acting();
  }

  // Create a 2nd pool as an EC pool and set up migration from the old pool
  // Test cases run on the source pool
  void migrate_to_ec_pool_source(int k = 2, int m = 2, bool fast_ec = true)
  {
    uint64_t old_pool_id = pool_id;
    int old_pool_size = pool_size;
    migrate_to_ec_pool_target(k, m, fast_ec);
    // Reset to the source pool
    pool_id = old_pool_id;
    pool_size = old_pool_size;
  }

  // Helper to swap an OSD in the up and acting set
  void modify_up_acting(int offset, int osd)
  {
    up[offset] = osd;
    acting[offset] = osd;
    up_acting.push_back(osd);
    new_epoch();
  }

  // Helper - take OSD down by removing it from up/acting set
  void osd_down(int offset, int osd) {
    dout(0) << "= osd." << osd << "(" << offset << ") set down+out =" << dendl;
    ceph_assert(up[offset] == osd);
    up[offset] = pg_pool_t::pg_CRUSH_ITEM_NONE;
    ceph_assert(acting[offset] == osd);
    acting[offset] = pg_pool_t::pg_CRUSH_ITEM_NONE;
    former_osd_down(osd);
  }

  // Helper - take OSD down that is no longer in the up/acting set
  void former_osd_down(int osd) {
    up_acting.erase(remove(up_acting.begin(), up_acting.end(), osd), up_acting.end());
    // Mark the OSD down+out in the OSDMap
    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    pending_inc.pending_osd_state_set(osd, CEPH_OSD_UP); // XORed
    pending_inc.new_weight[osd] = CEPH_OSD_OUT;
    apply_incremental(pending_inc);
  }

  // Helper - bring OSD up by adding it to up/acting set
  void osd_up(int offset, int osd) {
    dout(0) << "= osd." << osd << "(" << offset << ") set up+in =" << dendl;
    ceph_assert(up[offset] == pg_pool_t::pg_CRUSH_ITEM_NONE);
    up[offset] = osd;
    ceph_assert(acting[offset] == pg_pool_t::pg_CRUSH_ITEM_NONE);
    acting[offset] = osd;
    up_acting.push_back(osd);
    // Mark the OSD up+in in the OSD Map
    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    pending_inc.pending_osd_state_set(osd, CEPH_OSD_UP);
    pending_inc.new_weight[osd] = CEPH_OSD_IN;
    apply_incremental(pending_inc);
  }

  // ============================================================================
  // Helpers for upmap and upmap_primary
  // ============================================================================

  // Helper to set pg_upmap for a PG
  // upmap - vector of OSD IDs
  void set_pg_upmap(const vector<int32_t>& upmap)
  {
    dout(0) << "= set_pg_upmap for pg " << pg_t(0, pool_id)
            << " to " << upmap << " =" << dendl;

    pg_t pgid(0, pool_id);

    // Validate the mapping
    int pool_min_size = osdmap->get_pg_pool_min_size(pgid);
    ceph_assert((int)upmap.size() >= pool_min_size);

    int pool_size = osdmap->get_pg_pool_size(pgid);
    ceph_assert((int)upmap.size() <= pool_size);

    // Verify all OSDs exist
    for (auto osd : upmap) {
      if (osd != CRUSH_ITEM_NONE) {
        ceph_assert(osdmap->exists(osd));
      }
    }

    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    pending_inc.fsid = osdmap->get_fsid();
    pending_inc.new_pg_upmap[pgid] = mempool::osdmap::vector<int32_t>(
      upmap.begin(), upmap.end());
    apply_incremental(pending_inc);
  }

  // Helper to clear pg_upmap for a PG
  void clear_pg_upmap()
  {
    dout(0) << "= clear_pg_upmap for pg " << pg_t(0, pool_id) << " =" << dendl;

    pg_t pgid(0, pool_id);
    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    pending_inc.fsid = osdmap->get_fsid();
    pending_inc.old_pg_upmap.insert(pgid);
    apply_incremental(pending_inc);
  }

  // Helper to set pg_upmap_primary for a PG
  // primary_osd - OSD ID to set as primary
  void set_pg_upmap_primary(int32_t primary_osd)
  {
    dout(0) << "= set_pg_upmap_primary for pg " << pg_t(0, pool_id)
            << " to osd." << primary_osd << " =" << dendl;

    pg_t pgid(0, pool_id);

    // Verify this is a replicated pool
    const pg_pool_t *pt = osdmap->get_pg_pool(pgid.pool());
    ceph_assert(pt->is_replicated());

    // Verify OSD exists
    if (primary_osd != CRUSH_ITEM_NONE) {
      ceph_assert(osdmap->exists(primary_osd));
    }

    // Get current acting set
    vector<int> acting_osds;
    int current_primary;
    osdmap->pg_to_acting_osds(pgid, &acting_osds, &current_primary);

    // Verify the new primary is in the acting set
    int found_idx = 0;
    for (int i = 0; i < (int)acting_osds.size(); i++) {
      if (acting_osds[i] == primary_osd) {
        found_idx = i;
        break;
      }
    }
    ceph_assert(found_idx > 0);

    // Create new acting set with swapped primary
    vector<int> new_acting(acting_osds);
    new_acting[found_idx] = new_acting[0];
    new_acting[0] = primary_osd;

    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    pending_inc.fsid = osdmap->get_fsid();
    pending_inc.new_pg_upmap_primary[pgid] = primary_osd;
    apply_incremental(pending_inc);
  }

  // Helper to clear pg_upmap_primary for a PG
  void clear_pg_upmap_primary()
  {
    dout(0) << "= clear_pg_upmap_primary for pg " << pg_t(0, pool_id) << " =" << dendl;

    pg_t pgid(0, pool_id);
    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    pending_inc.fsid = osdmap->get_fsid();
    pending_inc.old_pg_upmap_primary.insert(pgid);
    apply_incremental(pending_inc);
  }

  // ============================================================================
  // Dispatchers - Send work (peering messages) to other OSDs and process queued
  // peering events. These functions emulate Messenger and the OSD Scheduler.
  // Normally dispatch_all() is called to process all the queues until they are
  // all empty, but there are more granular versions which can be used to test
  // state or inject changes after each step
  // ============================================================================

  // Deliver a peering event the way PG::do_peering_event() does: an event
  // sent before the PG's last peering reset is discarded, not handled.
  // This matters when a test queues a message (e.g. a share_pg_info())
  // and calls new_epoch() before dispatching it.
  void deliver_peering_event(int osd, PGPeeringEventRef evt)
  {
    PeeringState *ps = get_ps(osd);
    if (ps->pg_has_reset_since(evt->get_epoch_sent()) ||
        ps->pg_has_reset_since(evt->get_epoch_requested())) {
      dout(0) << __func__ << " discard old " << evt->get_desc()
              << " to osd." << osd << dendl;
      return;
    }
    ps->handle_event(evt, get_ctx(osd));
  }

  // Dispatcher - send peering messages to other OSDs from a given OSD. Peering
  // messages are queued in message_map in PeeringCtx
  // toosd - if specified only send messages to the specified OSD
  // num_messages - if specified only send up to the specified number of messages
  bool dispatch_peering_messages( int fromosd, int toosd = -1, int num_messages = -1 )
  {
    PeeringCtx *ctx = get_ctx(fromosd);
    bool did_work = false;
    for (auto& [osd, ls] : ctx->message_map) {
      if (!osdmap->is_up(osd)) {
        dout(0) << __func__ << " skipping down osd." << osd << dendl;
        continue;
      }
      if ( toosd >= 0 && osd != toosd) {
        continue;
      }
      for (auto it = ls.begin(); it != ls.end();) {
        MessageRef m = *it;
        it = ls.erase(it);
        MOSDPeeringOp *pm = static_cast<MOSDPeeringOp*>(m.get());
        dout(0) << __func__ << " sending from osd." << fromosd << " to osd." << osd << " " << *pm << dendl;
        ceph_msg_header h = pm->get_header();
        h.src.num = fromosd;
        pm->set_header(h);
#if WITH_CRIMSON
        pm->set_features(CEPH_FEATURES_ALL);
#else
        ConnectionRef c = ceph::make_ref<MockConnection>();
        pm->set_connection(c);
#endif
        deliver_peering_event(osd, PGPeeringEventRef(pm->get_event()));
        // MessageRef m goes out of scope here, automatically releasing the reference
        did_work = true;
        if (num_messages > 0 && --num_messages == 0) {
          return did_work;
        }
      }
    }
    return did_work;
  }

  // Dispatch peering messages to all OSDs until all queues empty
  bool dispatch_all_peering_messages()
  {
    bool rc = false;
    bool did_work;
    do {
      did_work = false;
      for (auto osd: up_acting) {
        did_work |= dispatch_peering_messages(osd);
      }
      rc |= did_work;
    } while (did_work);
    return rc;
  }

  // Dispatcher - send clustering messages to other OSDs from a given OSD. Cluster
  // messages are sent by send_cluster_message and are queued by MockPeeringListener
  // toosd - if specified only send messages to the specified OSD
  // num_messages - if specified only send up to the specified number of messages
  bool dispatch_cluster_messages( int fromosd, int toosd = -1, int num_messages = -1 )
  {
    bool did_work = false;
    for (auto& [osd, ls] : get_listener(fromosd)->messages) {
      if (!osdmap->is_up(osd)) {
        dout(0) << __func__ << " skipping down osd." << osd << dendl;
        continue;
      }
      if ( toosd >= 0 && osd != toosd) {
        continue;
      }
      for (auto it = ls.begin(); it != ls.end();) {
        MessageRef m = *it;
        it = ls.erase(it);
        // NOTE: This dispatcher only handles MOSDPeeringOp-derived messages (MOSDPGLog,
        // MOSDPGNotify2, MOSDPGInfo2, MOSDPGLease, MOSDPGLeaseAck, MOSDPGQuery2, MOSDPGTrim,
        // MRecoveryReserve). Non-peering messages like MOSDPGRemove are not expected here.
        // Future enhancement: If testing non-peering cluster messages becomes necessary,
        // add type checking and appropriate handling for Message-derived (non-MOSDPeeringOp) types.
        dout(0) << __func__ << " message type = " << m->get_type() << dendl;
        MOSDPeeringOp *pm = static_cast<MOSDPeeringOp*>(m.get());
        dout(0) << __func__ << " sending from osd." << fromosd << " to osd." << osd << " " << *pm << dendl;
        ceph_msg_header h = pm->get_header();
        h.src.num = fromosd;
        pm->set_header(h);
#if WITH_CRIMSON
        pm->set_features(CEPH_FEATURES_ALL);
#else
        ConnectionRef c = ceph::make_ref<MockConnection>();
        pm->set_connection(c);
#endif
        deliver_peering_event(osd, PGPeeringEventRef(pm->get_event()));
        // MessageRef m goes out of scope here, automatically releasing the reference
        did_work = true;
        if (num_messages > 0 && --num_messages == 0) {
          return did_work;
        }
      }
    }
    return did_work;
  }

  // Dispatch cluster messages to all OSDs until all queues empty
  bool dispatch_all_cluster_messages()
  {
    bool rc = false;
    bool did_work;
    do {
      did_work = false;
      for (auto osd: up_acting) {
        did_work |= dispatch_cluster_messages(osd);
      }
      rc |= did_work;
    } while (did_work);
    return rc;
  }

  // Dispatcher - dispatch events. Events are generated by MockPeeringListener in
  // response to some of the calls from PeeringState, this emulates the behavior
  // of PrimaryLogPg and PG
  // stalled - true if dispatching stalled events (see inject_event_stall)
  // num_events - if specified only send up to the specified number of events
  bool dispatch_events( int fromosd, bool stalled = false, int num_events = -1 )
  {
    bool did_work = false;
    auto &ls = stalled ? get_listener(fromosd)->stalled_events :
                         get_listener(fromosd)->events;
    for (auto it = ls.begin(); it != ls.end();) {
      auto evt = *it;
      it = ls.erase(it);
      dout(0) << __func__ << " event to osd." << fromosd << " " << evt->get_desc() << dendl;
      deliver_peering_event(fromosd, evt);
      did_work = true;
      if (num_events > 0 && --num_events == 0) {
        return did_work;
      }
    }
    return did_work;
  }

  // Dispatch events to all OSDs until all queues empty
  // stalled - true if dispatching stalled events (see inject_event_stall)
  bool dispatch_all_events(bool stalled = false)
  {
    bool rc = false;
    bool did_work;
    do {
      did_work = false;
      for (auto osd: up_acting) {
        did_work |= dispatch_events(osd, stalled);
      }
      rc |= did_work;
    } while (did_work);
    return rc;
  }

  // Dispatch all types of queued work repeatedly until queues are empty
  bool dispatch_all()
  {
    bool rc = false;
    bool did_work;
    do {
      did_work = dispatch_all_peering_messages();
      did_work |= dispatch_all_cluster_messages();
      did_work |= dispatch_all_events();
      rc |= did_work;
    } while (did_work);
    return rc;
  }

  // ============================================================================
  // Factory to create PeeringState instance for a given osd and shard
  // ============================================================================

  // Helper to create a single PeeringState instance
  PeeringState *create_peering_state(int osd, int shard)
  {
    dout(0) << "= create_peering_state osd." << osd << "(" << shard <<") =" << dendl;
    const pg_pool_t pi = *osdmap->get_pg_pool(pool_id);
    pg_shard_t pg_whoami(osd, pi.is_erasure() ? shard_id_t(shard) : shard_id_t::NO_SHARD);
    PGPool pool(osdmap, pool_id, pi, osdmap->get_pool_name(pool_id));
    dpp[osd] = make_unique<DppHelper>(g_ceph_context, dout_subsys, this, osd, shard);
    spg_t spgid = spg_t(pg_t(0, pool_id), pg_whoami.shard);
    listeners[osd] = make_unique<MockPeeringListener>(osdmap, pool_id, get_dpp(osd), pg_whoami);
    get_listener(osd)->current_epoch = osdmap->get_epoch();
    unique_ptr<PeeringState> ps = make_unique<PeeringState>(
      g_ceph_context,
      pg_whoami,
      spgid,
      pool,
      osdmap,
      PG_FEATURE_CLASSIC_ALL,
      get_dpp(osd),
      get_listener(osd));
    listeners[osd]->ps = ps.get();
    ps->set_backend_predicates(
      get_is_readable_predicate(),
      get_is_recoverable_predicate());
    osd_peeringstate[osd] = std::move(ps);
    osd_peeringctx[osd] = make_unique<PeeringCtx>();
    return get_ps(osd);
  }

  // ============================================================================
  // Helpers to test PeeringState interfaces
  // ============================================================================

  // Helper - create peering state for all osds
  void test_create_peering_state(int toosd = -1, int shard = -1)
  {
    dout(0) << "= test_create_peering_state =" << dendl;
    for (auto osd : up_acting ) {
      if (toosd != -1 && toosd != osd) {
        continue;
      }
      create_peering_state(osd, (shard == -1) ? osd : shard);
    }
  }

  // Helper - init for all osds
  void test_init(int toosd = -1, bool dne = false)
  {
    dout(0) << "= test_init =" << dendl;
    pg_history_t history;
    history.same_interval_since = osdmap->get_epoch();
    history.epoch_pool_created = osdmap->get_epoch();
    history.last_epoch_clean = osdmap->get_epoch();
    if (!dne) {
      history.epoch_created = osdmap->get_epoch();
    }
    PastIntervals past_intervals;
    ObjectStore::Transaction t;

    for (auto osd : up_acting ) {
      if (toosd != -1 && toosd != osd) {
        continue;
      }
      get_ps(osd)->init(
        (osd == acting_primary) ? 0 /* role: primary */ : 1 /* role: replica */,
        up,
        up_primary,
        acting,
        acting_primary,
        history,
        past_intervals,
        t);
    }
  }

  // Helper - init from disk for all osds
  void test_init_from_disk(int toosd = -1)
  {
    dout(0) << "= test_init_from_disk =" << dendl;

    for (auto osd : up_acting ) {
      if (toosd != -1 && toosd != osd) {
        continue;
      }
      pg_info_t info;
      spg_t spgid = spg_t(pg_t(0, pool_id), shard_id_t(0));
      info.pgid = spgid;
      PastIntervals past_intervals;

      get_ps(osd)->init_from_disk_state(
        std::move(info),
        std::move(past_intervals),
        [](PGLog &log) { return 0; });
    }
  }

  // Helper - initialize event for all osds
  void test_event_initialize(int toosd = -1)
  {
    dout(0) << "= test_event_initialize =" << dendl;
    for (auto osd : up_acting ) {
      if (toosd != -1 && toosd != osd) {
        continue;
      }
      auto evt = std::make_shared<PGPeeringEvent>(
        osdmap->get_epoch(),
        osdmap->get_epoch(),
        PeeringState::Initialize());

      get_ps(osd)->handle_event(evt, get_ctx(osd));
    }
  }

  // Helper - advance map for all osds
  void test_event_advance_map(int toosd = -1)
  {
    dout(0) << "= test_event_advance_map =" << dendl;
    for (auto osd : up_acting ) {
      if (toosd != -1 && toosd != osd) {
        continue;
      }
      get_ps(osd)->advance_map(osdmap, osdmap, up, up_primary, acting, acting_primary, *(get_ctx(osd)));
    }
  }

  // Helper - activate map event for all osds
  void test_event_activate_map(int toosd = -1)
  {
    dout(0) << "= test_event_activate_map =" << dendl;
    for (auto osd : up_acting ) {
      if (toosd != -1 && toosd != osd) {
        continue;
      }
      get_ps(osd)->activate_map(*(get_ctx(osd)));
    }
  }

  // Helper - construct a shard_id_set from a vector of integers
  shard_id_set ss(vector<int> v) {
    shard_id_set s;
    for (auto e : v) {
      s.insert(shard_id_t(e));
    }
    return s;
  }
  const shard_id_set ss_all;

  // Helper - construct a pg_log_entry and call append_log for specified osds
  // By default create a full write and append the log entry to all the OSDs
  // written - if provided then create a partial write to the specified OSDs
  // osds - if provided then only append the log entry to the specified OSDs
  // update_only - if true then only update the log, do not complete it
  // do_trim - if true then trim earlier log entries (usefull for testing backfill)
  // returns eversion of the new log entry
  eversion_t test_append_log_entry(
    shard_id_set written = shard_id_set(),
    shard_id_set osds = shard_id_set(),
    bool update_only = false,
    bool do_trim = false)
  {
    if (osds.empty()) {
      int shard = 0;
      for (auto osd : acting) {
        if (osd != pg_pool_t::pg_CRUSH_ITEM_NONE) {
          osds.insert(shard_id_t(shard));
        }
        shard++;
      }
    }
    dout(0) << "= test_append_log_entry written=" << written << " osds=" << osds << " =" << dendl;
    if (get_listener(acting_primary)->first_write_in_interval) {
      // Fix for issue 73891
      if (!written.empty()) {
        dout(0) << "First write in new interval is promoted to a full write" << dendl;
        written.clear();
        get_listener(acting_primary)->first_write_in_interval = false;
      }
    }
    object_t oid("foo");
    hobject_t soid(oid, oid.name, 0, 1234, pool_id, "");
    ++reqid.tid;
    eversion_t v, pv;
    version_t uv;
    v.epoch = osdmap->get_epoch();
    v.version = reqid.tid;
    if (reqid.tid > 1) {
      pv.epoch = v.epoch;
      pv.version = reqid.tid - 1;
    } else {
      pv.epoch = 0;
      pv.version = 0;
    }
    uv = v.version;
    pg_log_entry_t entry(pg_log_entry_t::MODIFY, soid, v, pv, uv, reqid, utime_t(), 0);
    entry.written_shards = written;

    for (auto osd : osds) {
      // Skips OSDs that are not written
      if (!written.empty() && !written.contains(osd)) {
        continue;
      }
      std::vector<pg_log_entry_t> entries;
      ObjectStore::Transaction t;
      entries.push_back(entry);

      eversion_t trim;
      if (do_trim) {
        trim = pv;
      }
      get_ps(int(osd))->append_log(
        std::move(entries),
        trim, // trim_to
        trim, // roll_forward_to
        trim, // pg_committed_to
        t,
        true,
        false);
      if (!update_only) {
        std::vector<pg_log_entry_t> empty;
        get_ps(int(osd))->append_log(
          std::move(empty),
          trim, // trim_to
          v, // roll_forward_to
          v, // pg_committed_to
          t,
          true,
          false);
      }
    }
    return v;
  }

  // Helper - call begin_peer_recover
  void test_begin_peer_recover(int osd, int shard)
  {
    dout(0) << "= test_begin_peer_recover " << osd << "(" << shard << ") =" << dendl;
    object_t oid("foo");
    hobject_t soid(oid, oid.name, 0, 1234, pool_id, "");
    get_ps(acting_primary)->begin_peer_recover(pg_shard_t(osd, shard_id_t(shard)), soid);
  }

  // Helper - call on_peer_recover
  void test_on_peer_recover(int osd, int shard, eversion_t v)
  {
    dout(0) << "= test_on_peer_recover " << osd << "(" << shard << ")" << v << " =" << dendl;
    object_t oid("foo");
    hobject_t soid(oid, oid.name, 0, 1234, pool_id, "");
    ObjectStore::Transaction t;
    get_ps(acting_primary)->on_peer_recover(pg_shard_t(osd, shard_id_t(shard)), soid, v);
  }

  // Helper - call recover got to indicate an object has been recovered
  void test_recover_got(int osd, eversion_t v)
  {
    dout(0) << "= test_recover_got " << osd << " " << v << " =" << dendl;
    object_t oid("foo");
    hobject_t soid(oid, oid.name, 0, 1234, pool_id, "");
    ObjectStore::Transaction t;
    get_ps(osd)->recover_got(soid, v, false, t);
  }

  // Helper - call object_recovered
  void test_object_recovered()
  {
    dout(0) << "= test_object_recovered =" << dendl;
    object_t oid("foo");
    hobject_t soid(oid, oid.name, 0, 1234, pool_id, "");
    object_stat_sum_t stat_diff;
    get_ps(acting_primary)->object_recovered(soid, stat_diff);
  }

  void test_prepare_backfill_for_missing(int osd, int shard, eversion_t version)
  {
    dout(0) << "= test_prepare_backfill_for_missing " << osd << " " << shard << " " << version << " =" << dendl;
    object_t oid("foo");
    hobject_t soid(oid, oid.name, 0, 1234, pool_id, "");
    get_ps(acting_primary)->prepare_backfill_for_missing(soid, version, {pg_shard_t(osd,shard_id_t(shard))});
  }

  void test_update_peer_last_backfill(int osd, int shard, hobject_t last_backfill)
  {
    dout(0) << "= test_update_peer_last_backfill =" << dendl;
    get_ps(acting_primary)->update_peer_last_backfill(pg_shard_t(osd, shard_id_t(shard)), last_backfill);
  }

  void test_update_backfill_progress(int osd, hobject_t last_backfill)
  {
    dout(0) << "= test_update_backfill_progress =" << dendl;
    pg_stat_t stats;
    ObjectStore::Transaction t;
    get_ps(osd)->update_backfill_progress(last_backfill, stats, false, t);
  }

  // Helper - all replicas recovered
  void test_event_all_replicas_recovered()
  {
    dout(0) << "= test_event_all_replicas_recovered =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      PeeringState::AllReplicasRecovered());

    get_ps(acting_primary)->handle_event(evt, get_ctx(acting_primary));
  }

  // Helper - recovery done
  void test_event_recovery_done(int osd)
  {
    dout(0) << "= test_event_recovery_done =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      RecoveryDone());

    get_ps(osd)->handle_event(evt, get_ctx(osd));
  }

  // Helper - backfilled
  void test_event_backfilled()
  {
    dout(0) << "= test_event_backfilled =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      PeeringState::Backfilled());

    get_ps(acting_primary)->handle_event(evt, get_ctx(acting_primary));
  }

  // Helper - migration done
  void test_event_migration_done()
  {
    dout(0) << "= test_event_migration_done =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      PeeringState::PoolMigrationDone());

    get_ps(acting_primary)->handle_event(evt, get_ctx(acting_primary));
  }

  // Helper - defer a source's migration, as a preempted reservation does
  void test_event_defer_pool_migration(float delay)
  {
    dout(0) << "= test_event_defer_pool_migration =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      DeferPoolMigration(delay));
    get_ps(acting_primary)->handle_event(evt, get_ctx(acting_primary));
  }
  // Helper - resume a deferred source migration
  void test_event_do_pool_migration()
  {
    dout(0) << "= test_event_do_pool_migration =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      PeeringState::DoPoolMigration());
    get_ps(acting_primary)->handle_event(evt, get_ctx(acting_primary));
  }
  // Helper - start pool migration on target
  void test_event_start_target_pool_migration(int64_t num_bytes, int64_t num_objects)
  {
    dout(0) << "= test_event_start_target_pool_migration =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      StartTargetPoolMigration(
        num_bytes,
        num_objects));

    get_ps(acting_primary)->handle_event(evt, get_ctx(acting_primary));
  }

  // Helper - stop pool migration on target
  void test_event_stop_target_pool_migration()
  {
    dout(0) << "= test_event_stop_target_pool_migration =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      PeeringState::StopTargetPoolMigration());

    get_ps(acting_primary)->handle_event(evt, get_ctx(acting_primary));
  }

  // Helper - stop pool migration on source - unfound object
  void test_event_stop_pool_migration_unfound()
  {
    dout(0) << "= test_event_stop_pool_migration_unfound =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      PeeringState::PoolMigrationStoppedUnfound());

    get_ps(acting_primary)->handle_event(evt, get_ctx(acting_primary));
  }

  // Helper - stop pool migration on source - too full
  void test_event_stop_pool_migration_toofull()
  {
    dout(0) << "= test_event_stop_pool_migration_toofull =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      PeeringState::PoolMigrationStoppedTooFull());

    get_ps(acting_primary)->handle_event(evt, get_ctx(acting_primary));
  }

  // Helper - stop pool migration on source - revoked
  void test_event_stop_pool_migration_revoked()
  {
    dout(0) << "= test_event_stop_pool_migration_revoked =" << dendl;
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(),
      osdmap->get_epoch(),
      PeeringState::PoolMigrationStoppedRevoked());

    get_ps(acting_primary)->handle_event(evt, get_ctx(acting_primary));
  }

  // Helper - no OSD of the acting set has a good copy of the object any more
  hobject_t test_force_missing_on_acting(eversion_t v, const std::string &name)
  {
    dout(0) << "= test_force_missing_on_acting " << name << " " << v << " ="
	    << dendl;
    object_t oid(name);
    hobject_t soid(oid, oid.name, 0, 1234, pool_id, "");
    std::set<pg_shard_t> shards;
    for (int shard = 0; shard < std::ssize(acting); ++shard) {
      if (acting[shard] != pg_pool_t::pg_CRUSH_ITEM_NONE) {
        shards.emplace(acting[shard], shard_id_t(shard));
      }
    }
    get_ps(acting_primary)->force_object_missing(shards, soid, v);
    return soid;
  }

  // Helper - none of the OSDs has a good copy of the object any more
  hobject_t test_force_missing_everywhere(eversion_t v)
  {
    hobject_t soid = test_force_missing_on_acting(v, "foo");
    // have_unfound() does not tell: here any set of OSDs is recoverable
    EXPECT_TRUE(get_ps(acting_primary)->get_missing_loc().get_locations(
      soid).empty());
    return soid;
  }

  // Helper - an OSD outside of the acting set tells the primary that it has the
  // PG. It has the same as the OSD of the acting set with this shard.
  void test_event_notify_from_stray(pg_shard_t stray)
  {
    dout(0) << "= test_event_notify_from_stray " << stray << " =" << dendl;
    PeeringState *copy = get_ps(acting[int(stray.shard)]);
    const epoch_t e = osdmap->get_epoch();
    const pg_shard_t to = get_listener(acting_primary)->pg_whoami;
    deliver_peering_event(acting_primary, std::make_shared<PGPeeringEvent>(
      e, e,
      MNotifyRec(
        spg_t(pg_t(0, pool_id), to.shard),
        stray,
        pg_notify_t(to.shard, stray.shard, e, e, copy->get_info(),
                    PastIntervals(), copy->get_local_pg_features()),
        CEPH_FEATURES_ALL)));
  }

  // Helper - the same OSD sends its log. It misses the given object.
  void test_event_log_from_stray(
    pg_shard_t stray, const hobject_t &missing, eversion_t v)
  {
    dout(0) << "= test_event_log_from_stray " << stray << " =" << dendl;
    PeeringState *copy = get_ps(acting[int(stray.shard)]);
    const epoch_t e = osdmap->get_epoch();
    auto m = TOPNSPC::make_message<MOSDPGLog>(
      get_listener(acting_primary)->pg_whoami.shard, stray.shard, e,
      copy->get_info(), e);
    m->log = copy->get_pg_log().get_log();
    m->missing.add(missing, v, eversion_t(), false);
    deliver_peering_event(acting_primary, std::make_shared<PGPeeringEvent>(
      e, e, MLogRec(stray, m.get())));
  }

  // Helper - run peering cycle with new epochs if required for upthru or pgtemp
  void test_peering()
  {
    // Full peering cycle
    while (true) {
      test_event_advance_map();
      test_event_activate_map();
      dispatch_all();
      bool did_work = new_epoch(false); // New epoch if required for upthru or pgtemp
      if (!did_work) {
        break;
      }
    }
  }

  // ============================================================================
  // Verification Helper Functions
  // ============================================================================

  // Helper - verify primary OSD is in active+clean state
  void verify_primary_active_clean(int osd)
  {
    dout(0) << "Verifying primary osd " << osd << " is active+clean" << dendl;
    auto ps = get_ps(osd);
    EXPECT_TRUE(get_listener(osd)->clean_called);
    EXPECT_TRUE(get_listener(osd)->activate_complete_called);
    EXPECT_TRUE(ps->is_clean());
    EXPECT_FALSE(ps->is_recovering());
    EXPECT_FALSE(ps->is_backfilling());
    EXPECT_FALSE(ps->is_migrating());
  }

  // Helper - verify primary OSD is in active+recovering state
  void verify_primary_active_recovering(int osd)
  {
    dout(0) << "Verifying primary osd " << osd << " is active+recovering" << dendl;
    auto ps = get_ps(osd);
    EXPECT_TRUE(get_listener(osd)->activate_complete_called);
    EXPECT_FALSE(ps->is_clean());
    EXPECT_TRUE(ps->is_recovering());
    EXPECT_FALSE(ps->is_backfilling());
    EXPECT_FALSE(ps->is_migrating());
  }

  // Helper - verify primary OSD is in active+backfilling state
  void verify_primary_active_backfilling(int osd)
  {
    dout(0) << "Verifying primary osd " << osd << " is active+backfilling" << dendl;
    auto ps = get_ps(osd);
    EXPECT_TRUE(get_listener(osd)->activate_complete_called);
    EXPECT_FALSE(ps->is_clean());
    EXPECT_FALSE(ps->is_recovering());
    EXPECT_TRUE(ps->is_backfilling());
    EXPECT_FALSE(ps->is_migrating());
  }

  // Helper - verify primary OSD is in active+migrating state
  void verify_primary_active_migrating(int osd)
  {
    dout(0) << "Verifying primary osd " << osd << " is active+migrating" << dendl;
    auto ps = get_ps(osd);
    EXPECT_TRUE(get_listener(osd)->activate_complete_called);
    EXPECT_FALSE(ps->is_clean());
    EXPECT_FALSE(ps->is_recovering());
    EXPECT_FALSE(ps->is_backfilling());
    EXPECT_TRUE(ps->is_migrating());
  }

  // Helper - verify replica OSD is activated
  void verify_replica_activated(int osd)
  {
    dout(0) << "Verifying replica osd " << osd << " is activated" << dendl;
    EXPECT_TRUE(get_listener(osd)->activate_committed_called);
  }

  // Helper - verify OSD is active and peered
  void verify_active_and_peered(int osd)
  {
    auto ps = get_ps(osd);
    EXPECT_TRUE(ps->is_active());
    EXPECT_TRUE(ps->is_peered());
  }

  // Helper - verify log state for an OSD
  void verify_log_state(int osd, const eversion_t& expected_update,
                        const eversion_t& expected_complete,
                        const eversion_t& expected_head,
                        const eversion_t& expected_tail)
  {
    auto ps = get_ps(osd);
    EXPECT_EQ(ps->get_info().last_update, expected_update);
    EXPECT_EQ(ps->get_info().last_complete, expected_complete);
    EXPECT_EQ(ps->get_pg_log().get_head(), expected_head);
    EXPECT_EQ(ps->get_pg_log().get_tail(), expected_tail);
  }

  // Helper - verify logs
  // identical - if identical is true, all logs should be identical
  //            if identical is false, all logs should be equivalent
  //            with differences only because of partial writes
  void verify_logs(bool identical = false, bool tails_different = false)
  {
    auto logp = get_ps(acting_primary)->get_pg_log();
    int shard = 0;
    for (auto osd: acting) {
      if (osd == acting_primary || osd == pg_pool_t::pg_CRUSH_ITEM_NONE) {
        ++shard;
        continue;
      }
      dout(0) << "Verifying log for osd " << osd << dendl;
      auto log = get_ps(osd)->get_pg_log();
      // Head and tail should match
      EXPECT_EQ(log.get_head(), logp.get_head());
      if (!tails_different) {
	EXPECT_EQ(log.get_tail(), logp.get_tail());
      }
      auto pi = logp.get_log().log.begin();
      auto pe = logp.get_log().log.end();
      auto i = log.get_log().log.begin();
      auto e = log.get_log().log.end();
      while (pi != pe && i != e) {
	if (tails_different && pi->version <= log.get_tail()) {
	  // Primary log has older tail
	  ++pi;
	  continue;
	}
	if (tails_different && i->version <= logp.get_tail()) {
	  // Log has older tail
	  ++i;
	  continue;
	}
        if (pi->version < i->version && !pi->is_written_shard(shard_id_t(shard))) {
          // Primary may have partial write log entries that this
          // shard does not have because it was not written to
          ++pi;
          continue;
        }
        // Log entries should match (not a perfect check, but good enough for peering)
        EXPECT_EQ(pi->version, i->version);
        EXPECT_EQ(pi->soid, i->soid);
        EXPECT_EQ(pi->op, i->op);
        ++pi;
        ++i;
      }
      while (pi != pe && !pi->is_written_shard(shard_id_t(shard))) {
        // Primary may have partial write log entries that this
        // shard does not have because it was not written to
        ++pi;
      }
      // No extra entries in either log
      EXPECT_EQ(pi, pe);
      EXPECT_EQ(i, e);
      ++shard;
    }
  }

  // Helper - verify that there are no missing or unfound objects
  void verify_no_missing_or_unfound(int osd, int shard, bool check_missing_loc = true)
  {
    auto ps = get_ps(osd);
    EXPECT_FALSE(ps->have_missing());
    EXPECT_FALSE(ps->have_unfound());
    if (check_missing_loc) {
      EXPECT_EQ(ps->get_missing_loc().get_missing_locs().size(), 0);
    }
    // Primary shard peer missing state should agree with the shard
    if (osd != up_primary) {
      pg_shard_t pg_whoami = get_listener(osd)->pg_whoami;
      ps = get_ps(up_primary);
      EXPECT_EQ(ps->get_peer_missing(pg_whoami).num_missing(), 0);
    }
  }

  // Helper - verify that there are missing objects but not unfound objects
  void verify_missing(int osd, int shard)
  {
    auto ps = get_ps(osd);
    EXPECT_TRUE(ps->have_missing());
    EXPECT_FALSE(ps->have_unfound());
    // Primary shard peer missing state should agree with the shard
    if (osd != up_primary) {
      pg_shard_t pg_whoami = get_listener(osd)->pg_whoami;
      auto pps = get_ps(up_primary);
      EXPECT_EQ(pps->get_peer_missing(pg_whoami).num_missing(),
                ps->get_num_missing());
    }
  }

  // Helper - verify all OSDs in active+clean state with log checks
  void verify_all_active_clean(const eversion_t& expected_update = eversion_t(),
                                const eversion_t& expected_tail = eversion_t())
  {
    int shard = 0;
    for (auto osd: up) {
      dout(0) << "Verifying state of osd " << osd << dendl;
      if (osd == up_primary) {
        verify_primary_active_clean(osd);
      } else {
        verify_replica_activated(osd);
      }
      verify_no_missing_or_unfound(osd, shard);
      verify_active_and_peered(osd);
      verify_log_state(osd, expected_update, expected_update, expected_update, expected_tail);
      ++shard;
    }
    verify_logs();
  }

  // Helper - verify all OSDs in active+recovering state with log checks
  void verify_all_active_recovering(const eversion_t& expected_update,
                                     const eversion_t& expected_complete,
                                     const eversion_t& expected_complete_recovering,
                                     int recovering_osd,
                                     const eversion_t& expected_tail = eversion_t()) {
    int shard = 0;
    for (auto osd: up) {
      dout(0) << "Verifying state of osd " << osd << dendl;
      if (osd == up_primary) {
        verify_primary_active_recovering(osd);
      } else {
        verify_replica_activated(osd);
      }
      if (osd != recovering_osd) {
        verify_no_missing_or_unfound(osd, shard, osd != up_primary);
      } else {
        verify_missing(osd, shard);
      }
      verify_active_and_peered(osd);
      verify_log_state(
        osd,
        expected_update,
        (osd == recovering_osd) ? expected_complete_recovering : expected_complete,
        expected_update,
        expected_tail);
      ++shard;
    }
    verify_logs();
  }

  // Helper - verify all OSDs in active+backfilling state with log checks
  void verify_all_active_backfilling(const eversion_t& expected_update,
                                      const eversion_t& expected_tail = eversion_t())
  {
    int shard = 0;
    for (auto osd: up) {
      dout(0) << "Verifying state of osd " << osd << dendl;
      if (osd == up_primary) {
        verify_primary_active_backfilling(osd);
      } else {
        verify_replica_activated(osd);
      }
      verify_no_missing_or_unfound(osd, shard);
      verify_active_and_peered(osd);
      verify_log_state(osd, expected_update, expected_update, expected_update, expected_tail);
      ++shard;
    }
    verify_logs();
  }

  // Helper - verify all OSDs in active+migrating state with log checks
  void verify_all_active_migrating(const eversion_t& expected_update = eversion_t(),
                                const eversion_t& expected_tail = eversion_t())
  {
    int shard = 0;
    for (auto osd: up) {
      dout(0) << "Verifying state of osd " << osd << dendl;
      if (osd == up_primary) {
        verify_primary_active_migrating(osd);
      } else {
        verify_replica_activated(osd);
      }
      verify_no_missing_or_unfound(osd, shard);
      verify_active_and_peered(osd);
      verify_log_state(osd, expected_update, expected_update, expected_update, expected_tail);
      ++shard;
    }
    verify_logs();
  }

  // Helper - verify PWLC state
  void verify_pwlc(epoch_t e,  std::map<shard_id_t,std::pair<eversion_t, eversion_t>> pwlc, int toosd = -1)
  {
    for (auto osd: acting) {
      if (toosd != -1 && toosd != osd) {
        continue;
      }
      dout(0) << "Verifying PWLC for osd " << osd << dendl;
      auto ps = get_ps(osd);
      auto info = ps->get_info();
      EXPECT_EQ(info.partial_writes_last_complete_epoch, e);
      EXPECT_EQ(info.partial_writes_last_complete, pwlc);
    }
  }

  // Helper - call prepare_stats_for_publish on an OSD, discarding the result.
  // Passing nullopt forces the publish branch unconditionally (no last-known
  // stat to compare against), which is what we need to drive the latch logic.
  void call_prepare_stats(int osd)
  {
    get_ps(osd)->prepare_stats_for_publish(
      std::nullopt, object_stat_collection_t());
  }

  // ============================================================================
  // GTest - Setup and Teardown
  // ============================================================================

  // GTest SetUp function - called before each test
  void SetUp() override
  {
    g_ceph_context->_log->set_max_new(0);
    dout(0) << "SetUp" << dendl;

    // Create a basic OSDMap
    osdmap = setup_osdmap(10);
    // By default tests use a fast EC 2+2 pool
    create_ec_pool();
  }

  // GTest TearDown function - called after each test
  void TearDown() override
  {
    osd_peeringstate.clear();
    // Clear any undispatched messages in PeeringCtx to prevent leaks
    for (auto& [osd, ctx] : osd_peeringctx) {
      ctx->message_map.clear();
    }
    osd_peeringctx.clear();
    // Clear any undispatched messages and events to prevent leaks
    for (auto& [osd, listener] : listeners) {
      listener->messages.clear();
      listener->events.clear();
      listener->stalled_events.clear();
    }
    listeners.clear();
    dpp.clear();
  }
};

// ============================================================================
// Test Stubs - Basic Initialization
// ============================================================================

TEST_F(PeeringStateTest, Construction) {
  dout(0) << "== Construction ==" << dendl;
  // Test basic construction of PeeringState
  test_create_peering_state(acting[0]);
  // Verify
  ASSERT_NE(get_ps(acting[0]), nullptr);
}

TEST_F(PeeringStateTest, InitFresh) {
  dout(0) << "== InitFresh ==" << dendl;
  // Test initialization of a fresh PG
  test_create_peering_state(acting[0]);
  test_init(acting[0]);
  // Verify
  EXPECT_EQ(get_ps(acting[0])->get_role(), 0);
  EXPECT_TRUE(get_ps(acting[0])->is_primary());
  EXPECT_TRUE(get_listener(acting[0])->new_interval_called);
}

TEST_F(PeeringStateTest, InitFromDisk) {
  dout(0) << "== InitFromDisk ==" << dendl;
  // Test initialization from disk state
  test_create_peering_state(acting[0]);
  test_init_from_disk(acting[0]);
  // Verify
  EXPECT_EQ(get_ps(acting[0])->get_info().pgid,
            spg_t(pg_t(0, pool_id), shard_id_t(0)));
}

// ============================================================================
// Test Stubs - State Machine Events
// ============================================================================

TEST_F(PeeringStateTest, HandleInitialize) {
  dout(0) << "== HandleInitialize ==" << dendl;
  // Test handling Initialize event
  test_create_peering_state(acting[0]);
  test_init(acting[0]);
  test_event_initialize(acting[0]);
  // Verify state transitions occurred
  EXPECT_TRUE(get_listener(acting[0])->new_interval_called);
}


TEST_F(PeeringStateTest, HandleAdvMap) {
  dout(0) << "== HandleAdvMap ==" << dendl;
  // Test handling ActMap event
  test_create_peering_state(acting[0]);
  test_init(acting[0]);
  test_event_initialize(acting[0]);
  test_event_advance_map(acting[0]);
}

TEST_F(PeeringStateTest, HandleActMap) {
  dout(0) << "== HandleActMap ==" << dendl;
  // Test handling ActMap event
  test_create_peering_state(acting[0]);
  test_init(acting[0]);
  test_event_initialize(acting[0]);
  test_event_advance_map(acting[0]);
  test_event_activate_map(acting[0]);
}

// ============================================================================
// Test Stubs - Peering Operations
// ============================================================================

TEST_F(PeeringStateTest, ChooseActing) {
  // Test choosing acting set
  test_create_peering_state(acting[0]);
  test_init(acting[0]);

  // Test that acting set is properly configured
  EXPECT_EQ(get_ps(acting[0])->get_acting().size(), acting.size());
  EXPECT_EQ(get_ps(acting[0])->get_acting_primary(), acting_primary);
}

// ============================================================================
// Test Stubs - Log Operations
// ============================================================================

TEST_F(PeeringStateTest, PGLogAccess) {
  // Test accessing PG log
  auto ps = create_peering_state(0, 0);

  const PGLog& log = ps->get_pg_log();
  EXPECT_EQ(log.get_head(), eversion_t());
}

TEST_F(PeeringStateTest, AppendLog) {
  // Test appending to PG log
  auto ps = create_peering_state(0, 0);

  std::vector<pg_log_entry_t> entries;
  ObjectStore::Transaction t;

  // Create a test log entry
  pg_log_entry_t entry;
  entry.version = eversion_t(1, 1);
  entry.op = pg_log_entry_t::MODIFY;
  entries.push_back(entry);

  ps->append_log(
    std::move(entries),
    eversion_t(),
    eversion_t(),
    eversion_t(),
    t,
    false,
    false);
}

TEST_F(PeeringStateTest, TrimLog) {
  // Test log trimming
  auto ps = create_peering_state(0, 0);

  ps->update_trim_to();
  eversion_t trim_to = ps->get_pg_trim_to();

  // Fresh PG should have no trim boundary
  EXPECT_EQ(trim_to, eversion_t());
}

TEST_F(PeeringStateTest, TrimLogAggressive) {
  dout(0) << "== TrimLogAggressive ==" << dendl;
  // pg_trim_to keeps the newest target_pg_log_entries entries and only moves
  // once at least osd_pg_log_trim_min entries can go
  // (calc_trim_to_aggressive() is used once the cluster has pglog_hardlimit)
  OSDMap::Incremental inc(osdmap->get_epoch() + 1);
  inc.new_flags = osdmap->get_flags() | CEPH_OSDMAP_PGLOG_HARDLIMIT;
  apply_incremental(inc);
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  new_epoch(); // for wait_upthru
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  verify_all_active_clean();

  PeeringState *ps = get_ps(acting_primary);
  ASSERT_TRUE(ps->get_osdmap()->test_flag(CEPH_OSDMAP_PGLOG_HARDLIMIT));
  const unsigned target = get_listener(acting_primary)->target_pg_log_entries;
  const unsigned trim_min = g_ceph_context->_conf->osd_pg_log_trim_min;

  std::vector<eversion_t> versions;
  // fewer than osd_pg_log_trim_min entries over the target: nothing to trim
  for (unsigned i = 0; i < target + trim_min / 2; ++i) {
    versions.push_back(test_append_log_entry());
  }
  // the primary only trims what is committed
  ps->complete_write(versions.back(), versions.back());
  ps->update_trim_to();
  EXPECT_EQ(eversion_t(), ps->get_pg_trim_to());

  // now target + trim_min + target / 2 entries: trim all but the newest target
  for (unsigned i = 0; i < trim_min / 2 + target / 2; ++i) {
    versions.push_back(test_append_log_entry());
  }
  ps->complete_write(versions.back(), versions.back());
  ps->update_trim_to();
  EXPECT_EQ(versions[versions.size() - target - 1], ps->get_pg_trim_to());

  // osd_pg_log_trim_max = 0 leaves nothing to count from the tail: the trim
  // point is the oldest entry
  g_ceph_context->_conf.set_val("osd_pg_log_trim_max", "0");
  g_ceph_context->_conf.apply_changes(nullptr);
  ps->update_trim_to();
  EXPECT_EQ(versions.front(), ps->get_pg_trim_to());
  g_ceph_context->_conf.rm_val("osd_pg_log_trim_max");
  g_ceph_context->_conf.apply_changes(nullptr);
}

// ============================================================================
// Test Stubs - Missing Objects
// ============================================================================

TEST_F(PeeringStateTest, MissingLocTracking) {
  // Test missing location tracking
  auto ps = create_peering_state(0, 0);

  const MissingLoc& missing_loc = ps->get_missing_loc();
  EXPECT_FALSE(missing_loc.have_unfound());
}

// An object gets missing in an active PG, and the only good copy is on an OSD
// outside of the acting set. The interval goes on when that OSD goes down, and
// it must not be taken for a location of the object any more.
TEST_F(PeeringStateTest, RebuiltMissingLocLosesDownOSD) {
  struct : MissingLoc::MappingInfo {
    std::set<pg_shard_t> upset{pg_shard_t(0), pg_shard_t(1)};
    const std::set<pg_shard_t> &get_upset() const override { return upset; }
    bool is_ec_pg() const override { return false; }
    int get_pg_size() const override { return 2; }
  } mapping;
  NoDoutPrefix no_prefix(g_ceph_context, ceph_subsys_osd);
  const spg_t pgid(pg_t(0, pool_id));
  MissingLoc missing_loc(pgid, &mapping, &no_prefix, g_ceph_context);

  const pg_shard_t self(0), replica(1), stray(3);
  const eversion_t version(1, 1);
  object_t oid("foo");
  const hobject_t soid(oid, oid.name, 0, 1234, pool_id, "");
  pg_info_t info(pgid);
  info.last_update = version;
  pg_missing_t missing;
  missing.add(soid, version, eversion_t(), false);

  missing_loc.rebuild(
    soid, self, {self, replica}, info, missing,
    {{replica, missing}, {stray, pg_missing_t()}},
    {{replica, info}, {stray, info}});
  ASSERT_EQ(missing_loc.get_locations(soid), std::set<pg_shard_t>{stray});

  OSDMap::Incremental inc(osdmap->get_epoch() + 1);
  inc.fsid = osdmap->get_fsid();
  inc.pending_osd_state_set(stray.osd, CEPH_OSD_UP); // XORed
  apply_incremental(inc);
  missing_loc.check_recovery_sources(osdmap);
  EXPECT_TRUE(missing_loc.get_locations(soid).empty());
}

TEST_F(PeeringStateTest, RecoverGot) {
  // Test marking object as recovered
  auto ps = create_peering_state(0, 0);

  hobject_t oid;
  oid.pool = 1;
  oid.oid = "test_object";
  ObjectStore::Transaction t;
  ps->recover_got(oid, eversion_t(1, 1), false, t);
}

// ============================================================================
// Test Stubs - State Queries
// ============================================================================

TEST_F(PeeringStateTest, StateQueries) {
  // Test various state query methods
  auto ps = create_peering_state(0, 0);

  EXPECT_FALSE(ps->is_active());
  EXPECT_FALSE(ps->is_clean());
  EXPECT_FALSE(ps->is_peered());
  EXPECT_FALSE(ps->is_recovering());
  EXPECT_FALSE(ps->is_backfilling());
}

TEST_F(PeeringStateTest, RoleQueries) {
  // Test role query methods
  auto ps = create_peering_state(0, 0);

  std::vector<int> up = {0, 1, 2};
  std::vector<int> acting = {0, 1, 2};
  pg_history_t history;
  PastIntervals past_intervals;
  ObjectStore::Transaction t;

  ps->init(0, up, 0, acting, 0, history, past_intervals, t);

  EXPECT_TRUE(ps->is_primary());
  EXPECT_FALSE(ps->is_nonprimary());
  EXPECT_EQ(ps->get_role(), 0);
}

TEST_F(PeeringStateTest, ActingSetQueries) {
  // Test acting set queries
  auto ps = create_peering_state(0, 0);

  std::vector<int> up = {0, 1, 2};
  std::vector<int> acting = {0, 1, 2};
  pg_history_t history;
  PastIntervals past_intervals;
  ObjectStore::Transaction t;

  ps->init(0, up, 0, acting, 0, history, past_intervals, t);

  EXPECT_EQ(ps->get_acting().size(), 3u);
  EXPECT_EQ(ps->get_up().size(), 3u);
  EXPECT_TRUE(ps->is_acting(pg_shard_t(0, shard_id_t(0))));
}

// ============================================================================
// Test Stubs - OSDMap Operations
// ============================================================================

TEST_F(PeeringStateTest, OSDMapAccess) {
  // Test OSDMap access
  auto ps = create_peering_state(0, 0);

  const OSDMapRef& map = ps->get_osdmap();
  EXPECT_NE(map, nullptr);
  EXPECT_GT(map->get_epoch(), 0u);
}

TEST_F(PeeringStateTest, PoolInfo) {
  // Test pool information access
  auto ps = create_peering_state(0, 0);

  const PGPool& pool = ps->get_pgpool();
  EXPECT_EQ(pool.id, 1);
}

// ============================================================================
// Test Stubs - Feature Tracking
// ============================================================================

TEST_F(PeeringStateTest, FeatureTracking) {
  // Test feature vector tracking
  auto ps = create_peering_state(0, 0);

  uint64_t features = ps->get_min_peer_features();
  EXPECT_GT(features, 0u);

  uint64_t acting_features = ps->get_min_acting_features();
  EXPECT_GT(acting_features, 0u);
}

// ============================================================================
// Test Stubs - Statistics
// ============================================================================

TEST_F(PeeringStateTest, Statistics) {
  // Test statistics access
  auto ps = create_peering_state(0, 0);

  const pg_info_t& info = ps->get_info();
  EXPECT_EQ(info.stats.stats.sum.num_objects, 0u);
}

TEST_F(PeeringStateTest, UpdateStats) {
  // Test statistics updates
  auto ps = create_peering_state(0, 0);

  ps->update_stats(
    [](pg_history_t &history, pg_stat_t &stats) {
      stats.stats.sum.num_objects = 10;
      return true;
    });

  EXPECT_EQ(ps->get_info().stats.stats.sum.num_objects, 10u);
}

// ============================================================================
// Test Stubs - Deletion
// ============================================================================

TEST_F(PeeringStateTest, DeletionState) {
  // Test deletion state
  auto ps = create_peering_state(0, 0);

  EXPECT_FALSE(ps->is_deleting());
  EXPECT_FALSE(ps->is_deleted());
}

// ============================================================================
// Test Stubs - Flush Operations
// ============================================================================

TEST_F(PeeringStateTest, FlushOperations) {
  // Test flush tracking
  auto ps = create_peering_state(0, 0);

  EXPECT_FALSE(ps->needs_flush());

  ObjectStore::Transaction t;
  ps->complete_flush();
}

// ============================================================================
// Test Stubs - History and Past Intervals
// ============================================================================

TEST_F(PeeringStateTest, HistoryUpdate) {
  // Test history updates
  test_create_peering_state(acting[0]);

  pg_history_t new_history;
  new_history.epoch_created = 1;
  new_history.last_epoch_clean = 1;

  get_ps(acting[0])->update_history(new_history);
}

TEST_F(PeeringStateTest, PastIntervals) {
  // Test past intervals access
  auto ps = create_peering_state(0, 0);

  const PastIntervals& past_intervals = ps->get_past_intervals();
  EXPECT_EQ(past_intervals.size(), 0u);
}

// ============================================================================
// Multi OSD Peering Tests
// ============================================================================

// Multi-OSD test of peering for a new (empty PG) all the way to active+clean
TEST_F(PeeringStateTest, SimplePeeringToActiveClean) {
  dout(0) << "== SimplePeeringToActiveClean ==" << dendl;
  // Full peering cycle
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  new_epoch(); // for wait_upthru
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  // Verify that we got to active+clean
  verify_all_active_clean();
}

// Multi-OSD test of peering for PG with 1 full write log entry all the way to active+clean
TEST_F(PeeringStateTest, FullWritePeeringToActiveClean) {
  dout(0) << "== FullWritePeeringToActiveClean ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 1 log entry to all shards
  eversion_t expected = test_append_log_entry();
  // Full peering cycle
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  new_epoch(); // for wait_upthru
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  // Verify that we got to active+clean and that log entry was kept
  verify_all_active_clean(expected, eversion_t());
}

// Multi-OSD test of peering for PG with 2 log entries that are incomplete all the way to active+clean
TEST_F(PeeringStateTest, IncompleteWritePeeringToActiveClean) {
  dout(0) << "== IncompleteWritePeeringToActiveClean ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 2 log entries one to just shard 0,1 and one to just shard 0
  test_append_log_entry(ss_all, ss({0, 1}));
  test_append_log_entry(ss_all, ss({0}));
  // Full peering cycle
  test_event_advance_map();
  dispatch_all();
  test_event_activate_map();
  dispatch_all();
  new_epoch(); // for wait_upthru
  test_event_advance_map();
  dispatch_all();
  test_event_activate_map();
  dispatch_all();
  // Verify that we got to active+clean and that log entries got rolled backwards
  verify_all_active_clean(eversion_t(), eversion_t());
}

// Multi-OSD test of a replica pool peering for PG with 2 log entries that are incomplete
// all the way to active+recovering. Unlike EC pools the log entries get rolled forward
TEST_F(PeeringStateTest, RepIncompleteWritePeeringToActiveRecovering) {
  dout(0) << "== RepIncompleteWritePeeringToActiveRecovering ==" << dendl;
  // Init
  create_rep_pool();
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 2 log entries to shard 0,1
  eversion_t previous = test_append_log_entry(ss_all, ss({0, 1}));
  eversion_t expected = test_append_log_entry(ss_all, ss({0 ,1}));
  // Full peering cycle
  test_event_advance_map();
  dispatch_all();
  test_event_activate_map();
  dispatch_all();
  new_epoch(); // for wait_upthru
  test_event_advance_map();
  dispatch_all();
  test_event_activate_map();
  dispatch_all();
  // Verify that we got to active+recovering
  verify_all_active_recovering(expected, expected, previous, 2, eversion_t());
}

// Multi-OSD test of peering for PG with 1 partial write log entry all the way to active+clean
TEST_F(PeeringStateTest, PartialWritePeeringToActiveClean) {
  dout(0) << "== PartialWritePeeringToActiveClean ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 1 log entry to a partial set of shards
  eversion_t expected = test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}));
  // Verify that shard 1 has no PWLC and shards 0,2,3 have PWLC saying shard 1 missed writes 0'0-2'1
  {
    std::map<shard_id_t,std::pair<eversion_t, eversion_t>> expected_pwlc;
    verify_pwlc(epoch_t(), expected_pwlc, acting[1]);
    expected_pwlc[shard_id_t(1)] = std::pair(eversion_t(), expected);
    epoch_t expected_pwlc_epoch = osdmap->get_epoch();
    verify_pwlc(expected_pwlc_epoch, expected_pwlc, acting[0]);
    verify_pwlc(expected_pwlc_epoch, expected_pwlc, acting[2]);
    verify_pwlc(expected_pwlc_epoch, expected_pwlc, acting[3]);
  }
  for (int osd : acting) {
    dout(0) << osd << " PWLC=" << get_ps(osd)->get_info().partial_writes_last_complete << dendl;
  }
  // Full peering cycle
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  new_epoch(); // for wait_upthru
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  // Verify that we got to active+clean and that log entry was kept
  verify_all_active_clean(expected, eversion_t());
  // Verify all shards have PWLC saying shard 1 missed writes 0'0-2'1
  {
    std::map<shard_id_t,std::pair<eversion_t, eversion_t>> expected_pwlc;
    expected_pwlc[shard_id_t(1)] = std::pair(eversion_t(), expected);
    epoch_t expected_pwlc_epoch = osdmap->get_epoch();
    verify_pwlc(expected_pwlc_epoch, expected_pwlc);
  }
}

// Multi-OSD test of peering for PG with 1 partial write (not complete) log entry all the way to active+clean
TEST_F(PeeringStateTest, PartialWriteNotCompletePeeringToActiveClean) {
  dout(0) << "== PartialWritePeeringToActiveClean ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 1 log entry to a partial set of shards but do not advance last_complete
  eversion_t expected = test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}), true);
  // Verify no shards have PWLC as the write has not been completed
  {
    std::map<shard_id_t,std::pair<eversion_t, eversion_t>> expected_pwlc;
    verify_pwlc(epoch_t(0), expected_pwlc);
  }
  // Full peering cycle - the definitive shard will be OSD 1 that didn't see the partial write
  // but proc_master_log will determine that all the other shards saw the partial write and
  // will roll it forward
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  new_epoch(); // for wait_upthru
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  // Verify that we got to active+clean and that log entry was kept
  verify_all_active_clean(expected, eversion_t());
  // Verify all shards have PWLC saying shard 1 missed writes 0'0-2'1
  {
    std::map<shard_id_t,std::pair<eversion_t, eversion_t>> expected_pwlc;
    expected_pwlc[shard_id_t(1)] = std::pair(eversion_t(), expected);
    epoch_t expected_pwlc_epoch = osdmap->get_epoch();
    verify_pwlc(expected_pwlc_epoch, expected_pwlc);
  }
}

// Multi-OSD test of peering for PG with 3 full write log entries all the way to active+clean
// then change acting set and run async recovery, recover the object and all the way to active+clean
TEST_F(PeeringStateTest, AsyncRecovery) {
  dout(0) << "== AsyncRecovery ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 3 log entries to all shards - enough to force async recovery
  // later on because main reduced osd_async_recovery_min_cost to 2
  test_append_log_entry();
  eversion_t previous = test_append_log_entry();
  eversion_t expected = test_append_log_entry();
  // Full peering cycle
  test_peering();
  // Verify that we got to active+clean and that log entries were kept
  verify_all_active_clean(expected, eversion_t());
  // Swap out OSD 1 for OSD 9
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  // Full peering cycle
  test_peering();
  // Verify that we got to active+recovering
  verify_all_active_recovering(expected, expected, previous, 9, eversion_t());
  // Now recover the object
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, expected);
  test_recover_got(9, expected);
  test_object_recovered();
  test_event_all_replicas_recovered();
  EXPECT_TRUE(new_epoch(true));
  test_peering();
  // Verify that we got to active+clean and that log entries were kept
  verify_all_active_clean(expected, eversion_t());
}

// Multi-OSD test of peering for PG with 1 full write log entry all the way to active+clean
// then change acting set and run sync recovery, recover the object and all the way to active+clean
TEST_F(PeeringStateTest, SyncRecovery) {
  dout(0) << "== SyncRecovery ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 1 log entries to all shards
  eversion_t previous;
  eversion_t expected = test_append_log_entry();
  // Full peering cycle
  test_peering();
  // Verify that we got to active+clean and that log entry was kept
  verify_all_active_clean(expected, eversion_t());
  // Swap out OSD 1 for OSD 9
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  // Full peering cycle
  test_peering();
  // Verify that we got to active+recovering
  verify_all_active_recovering(expected, expected, previous, 9, eversion_t());
  // Now recover the object
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, expected);
  test_recover_got(9, expected);
  test_object_recovered();
  test_event_all_replicas_recovered();
  // Verify that we got to active+clean and that log entry was kept
  verify_all_active_clean(expected, eversion_t());
}

// Multi-OSD test of peering for PG with 3 full write log entries all the way to active+clean
// then change acting set and run backfill, recover the object and all the way to active+clean
TEST_F(PeeringStateTest, Backfill) {
  dout(0) << "== Backfill ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 3 log entries to all shards - trim the log so that
  // backfill occurs later on
  test_append_log_entry();
  eversion_t expected_tail = test_append_log_entry();
  eversion_t expected = test_append_log_entry(shard_id_set(), shard_id_set(), false, true);
  // Full peering cycle
  test_peering();
  // Verify that we got to active+clean and that log entries were kept
  verify_all_active_clean(expected, expected_tail);
  // Swap out OSD 1 for OSD 9
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  // Full peering cycle
  test_peering();
  // Verify that we got to active+backfill
  verify_all_active_backfilling(expected, expected_tail);
  // Backfill the object
  test_prepare_backfill_for_missing(9, 1, expected);
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, expected);
  test_recover_got(9, expected);
  test_object_recovered();
  test_update_peer_last_backfill(9, 1, hobject_t::get_max());
  test_update_backfill_progress(9, hobject_t::get_max()); // MOSDPGBackfill::OP_BACKFILL_PROGRESS
  // Signal backfill has completed
  test_event_recovery_done(9); // MOSDPGBackfill::OP_BACKFILL_FINISH
  test_event_backfilled();
  dispatch_all();
  EXPECT_TRUE(new_epoch(true));
  test_peering();
  // Verify that we got to active+clean and that log entries were kept
  verify_all_active_clean(expected, expected_tail);
}

// Backfill that stopped at an unfound object goes on after DoRecovery, which is
// what the primary gets when a peer turns out to have the object, and when the
// object is given up. That can also be shortly before backfill stops. In any
// other state of a backfill it is ignored, so that it does not matter how many
// there are.
TEST_F(PeeringStateTest, BackfillUnfound) {
  dout(0) << "== BackfillUnfound ==" << dendl;
  // As in the Backfill test
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_append_log_entry();
  eversion_t expected_tail = test_append_log_entry();
  eversion_t expected = test_append_log_entry(shard_id_set(), shard_id_set(), false, true);
  test_peering();
  verify_all_active_clean(expected, expected_tail);
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();
  verify_all_active_backfilling(expected, expected_tail);

  auto *primary = get_ps(acting_primary);
  auto handle = [&](const auto &event) {
    primary->handle_event(
      std::make_shared<PGPeeringEvent>(
        osdmap->get_epoch(), osdmap->get_epoch(), event),
      get_ctx(acting_primary));
  };

  // Backfill is running
  handle(PeeringState::DoRecovery());
  dispatch_all();
  verify_all_active_backfilling(expected, expected_tail);

  // The object was found before backfill stops
  handle(PeeringState::UnfoundBackfill());
  EXPECT_STREQ("Started/Primary/Active/WaitLocalBackfillReserved",
               primary->get_current_state());
  EXPECT_FALSE(primary->is_backfill_unfound());
  dispatch_all();
  verify_all_active_backfilling(expected, expected_tail);

  // Backfill has stopped at an unfound object, and nothing was found since it
  // has started again
  handle(PeeringState::UnfoundBackfill());
  dispatch_all();
  EXPECT_STREQ("Started/Primary/Active/NotBackfilling",
               primary->get_current_state());
  EXPECT_TRUE(primary->is_backfill_unfound());
  EXPECT_FALSE(primary->is_backfilling());

  handle(PeeringState::DoRecovery());
  EXPECT_STREQ("Started/Primary/Active/WaitLocalBackfillReserved",
               primary->get_current_state());
  EXPECT_FALSE(primary->is_backfill_unfound());
  handle(PeeringState::DoRecovery());
  dispatch_all();
  verify_all_active_backfilling(expected, expected_tail);

  // Backfill has been deferred, and has a RequestBackfill scheduled
  handle(DeferBackfill(1.0));
  handle(PeeringState::DoRecovery());
  dispatch_all();
  EXPECT_STREQ("Started/Primary/Active/NotBackfilling",
               primary->get_current_state());
  dispatch_all_events(true);
  dispatch_all();
  verify_all_active_backfilling(expected, expected_tail);
}

// The same for recovery
TEST_F(PeeringStateTest, RecoveryUnfound) {
  dout(0) << "== RecoveryUnfound ==" << dendl;
  // As in the SyncRecovery test
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t previous;
  eversion_t expected = test_append_log_entry();
  test_peering();
  verify_all_active_clean(expected, eversion_t());
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();
  verify_all_active_recovering(expected, expected, previous, 9, eversion_t());

  auto *primary = get_ps(acting_primary);
  auto handle = [&](const auto &event) {
    primary->handle_event(
      std::make_shared<PGPeeringEvent>(
        osdmap->get_epoch(), osdmap->get_epoch(), event),
      get_ctx(acting_primary));
  };

  // The object was found before recovery stops
  handle(PeeringState::DoRecovery());
  EXPECT_TRUE(primary->is_recovering());
  handle(PeeringState::UnfoundRecovery());
  EXPECT_STREQ("Started/Primary/Active/WaitLocalRecoveryReserved",
               primary->get_current_state());
  EXPECT_FALSE(primary->is_recovery_unfound());
  dispatch_all();
  verify_all_active_recovering(expected, expected, previous, 9, eversion_t());

  // Nothing was found since recovery has started again
  handle(PeeringState::UnfoundRecovery());
  dispatch_all();
  EXPECT_STREQ("Started/Primary/Active/NotRecovering",
               primary->get_current_state());
  EXPECT_TRUE(primary->is_recovery_unfound());
  EXPECT_FALSE(primary->is_recovering());

  // The object was found after recovery has stopped
  handle(PeeringState::DoRecovery());
  dispatch_all();
  EXPECT_FALSE(primary->is_recovery_unfound());
  verify_all_active_recovering(expected, expected, previous, 9, eversion_t());
}

// Recovery that stopped at an unfound object goes on when a stray turns out to
// have it, also if the PG has fewer OSDs than min_size
TEST_F(PeeringStateTest, RecoveryUnfoundBelowMinSize) {
  dout(0) << "== RecoveryUnfoundBelowMinSize ==" << dendl;
  // As in the SyncRecovery test
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t expected = test_append_log_entry();
  test_peering();
  verify_all_active_clean(expected, eversion_t());
  {
    // more than there are
    OSDMap::Incremental inc(osdmap->get_epoch() + 1);
    inc.fsid = osdmap->get_fsid();
    inc.get_new_pool(pool_id, osdmap->get_pg_pool(pool_id))->min_size =
      pool_size + 1;
    apply_incremental(inc);
  }
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  auto *primary = get_ps(acting_primary);
  auto handle = [&](const auto &event) {
    primary->handle_event(
      std::make_shared<PGPeeringEvent>(
        osdmap->get_epoch(), osdmap->get_epoch(), event),
      get_ctx(acting_primary));
  };
  EXPECT_TRUE(primary->is_peered());
  EXPECT_FALSE(primary->is_active());
  EXPECT_TRUE(primary->is_recovering());

  handle(PeeringState::UnfoundRecovery());
  dispatch_all();
  EXPECT_STREQ("Started/Primary/Active/NotRecovering",
               primary->get_current_state());

  // OSD 1 has all objects, and is not in the acting set any more
  const pg_shard_t stray = get_listener(1)->pg_whoami;
  auto msg = TOPNSPC::make_message<MOSDPGLog>(
    get_listener(acting_primary)->pg_whoami.shard, stray.shard,
    osdmap->get_epoch(), get_ps(1)->get_info(), osdmap->get_epoch());
  msg->log = get_ps(1)->get_pg_log().get_log();
  handle(MLogRec(stray, msg.get()));
  EXPECT_STREQ("Started/Primary/Active/WaitLocalRecoveryReserved",
               primary->get_current_state());
  dispatch_all();
  EXPECT_TRUE(primary->is_recovering());
}

// Multi-OSD test of peering with pool migration all the way to active+clean
TEST_F(PeeringStateTest, PoolMigration) {
  dout(0) << "== PoolMigration ==" << dendl;
  // Configure pool migration to an EC pool
  migrate_to_ec_pool_source();
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Full peering cycle
  test_peering();
  // Verify pool migration started
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_source_reserved);
  // Remote reservations successful
  get_ps(acting[0])->state_set(PG_STATE_MIGRATING);
  get_ps(acting[0])->state_clear(PG_STATE_MIGRATION_TOOFULL);
  get_ps(acting[0])->state_clear(PG_STATE_MIGRATION_WAIT);
  verify_all_active_migrating(eversion_t(), eversion_t());
  // Signal migration complete
  test_event_migration_done();
  // Verify that we got to active+clean
  verify_all_active_clean(eversion_t(), eversion_t());
  EXPECT_TRUE(get_listener(acting[0])->pg_migrated_pool_sent);
}

// A deferral with no copies in flight resumes on the state machine's timer
TEST_F(PeeringStateTest, PoolMigrationDefer) {
  dout(0) << "== PoolMigrationDefer ==" << dendl;
  migrate_to_ec_pool_source();
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_peering();
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_source_reserved);
  get_ps(acting[0])->state_set(PG_STATE_MIGRATING);
  get_ps(acting[0])->state_clear(PG_STATE_MIGRATION_TOOFULL);
  get_ps(acting[0])->state_clear(PG_STATE_MIGRATION_WAIT);
  verify_all_active_migrating(eversion_t(), eversion_t());

  auto *l = get_listener(acting[0]);
  int scheduled = l->events_scheduled;
  test_event_defer_pool_migration(2.5);
  EXPECT_TRUE(l->pool_migration_source_suspended);
  EXPECT_EQ(2.5f, l->pool_migration_resume_delay);
  EXPECT_EQ(scheduled + 1, l->events_scheduled);
  EXPECT_STREQ("Started/Primary/Active/NotMigrating",
               get_ps(acting[0])->get_current_state());
}

// A deferral while copies are still in flight must not resume before the
// listener has drained them: the old suspension would otherwise complete
// under the restarted migration and leave it idle for good
// (https://tracker.ceph.com/issues/82962)
TEST_F(PeeringStateTest, PoolMigrationDeferWhileDraining) {
  dout(0) << "== PoolMigrationDeferWhileDraining ==" << dendl;
  migrate_to_ec_pool_source();
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_peering();
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_source_reserved);
  get_ps(acting[0])->state_set(PG_STATE_MIGRATING);
  get_ps(acting[0])->state_clear(PG_STATE_MIGRATION_TOOFULL);
  get_ps(acting[0])->state_clear(PG_STATE_MIGRATION_WAIT);
  verify_all_active_migrating(eversion_t(), eversion_t());

  // copies in flight: the listener drains them and resumes itself
  auto *l = get_listener(acting[0]);
  l->pool_migration_drain_pending = true;
  int scheduled = l->events_scheduled;
  test_event_defer_pool_migration(2.5);
  EXPECT_TRUE(l->pool_migration_source_suspended);
  EXPECT_EQ(2.5f, l->pool_migration_resume_delay);
  EXPECT_EQ(scheduled, l->events_scheduled);
  EXPECT_STREQ("Started/Primary/Active/NotMigrating",
               get_ps(acting[0])->get_current_state());

  // the drain is done and the listener resumes: the source migrates again
  l->pool_migration_drain_pending = false;
  l->pool_migration_source_reserved = false;
  test_event_do_pool_migration();
  dispatch_all();
  EXPECT_TRUE(l->pool_migration_source_reserved);
  EXPECT_STREQ("Started/Primary/Active/MigratingSource",
               get_ps(acting[0])->get_current_state());
}

// Multi-OSD test of peering with pool migration too full
TEST_F(PeeringStateTest, PoolMigrationTooFull) {
  dout(0) << "== PoolMigrationTooFull ==" << dendl;
  // Configure pool migration to an EC pool
  migrate_to_ec_pool_target();
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Full peering cycle
  test_peering();
  // Verify that we got to active+clean
  verify_all_active_clean(eversion_t(), eversion_t());

  // Start target pool migration - Fail reservation on OSD 1
  get_listener(acting[1])->inject_fail_reserve_recovery_space = true;
  test_event_start_target_pool_migration(102400, 10);
  dispatch_all();
  // Verify that pool migration is stalled with too full
  EXPECT_EQ(get_listener(acting[0])->events_scheduled, 0);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_suspended);
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_suspended_toofull);
  EXPECT_TRUE(get_ps(acting[0])->state_test(PG_STATE_MIGRATION_TOOFULL));
  EXPECT_EQ(get_listener(acting[0])->last_state_entered, "Started/Primary/Active/Clean");
  EXPECT_EQ(get_listener(acting[1])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[2])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[3])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");

  // Try again - this time rety should be scheduled locally
  get_listener(acting[0])->pool_migration_target_suspended = false;
  test_event_start_target_pool_migration(102400, 10);
  dispatch_all();
  // Verify that pool migration is stalled with too full
  EXPECT_EQ(get_listener(acting[0])->events_scheduled, 1);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended);
  EXPECT_TRUE(get_ps(acting[0])->state_test(PG_STATE_MIGRATION_TOOFULL));
  EXPECT_EQ(get_listener(acting[0])->last_state_entered, "Started/Primary/Active/Clean");
  EXPECT_EQ(get_listener(acting[1])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[2])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[3])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");

  // Fail reservation on OSD 2 as well
  get_listener(acting[2])->inject_fail_reserve_recovery_space = true;
  dispatch_all_events(true);  // run stalled schedule_after event to retry migration
  dispatch_all();
  // Verify that pool migration is stalled with too full
  EXPECT_EQ(get_listener(acting[0])->events_scheduled, 2);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended);
  EXPECT_TRUE(get_ps(acting[0])->state_test(PG_STATE_MIGRATION_TOOFULL));
  EXPECT_EQ(get_listener(acting[0])->last_state_entered, "Started/Primary/Active/Clean");
  EXPECT_EQ(get_listener(acting[1])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[2])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[3])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");

  // Clear injects
  get_listener(acting[1])->inject_fail_reserve_recovery_space = false;
  get_listener(acting[2])->inject_fail_reserve_recovery_space = false;
  dispatch_all_events(true);  // run stalled schedule_after event to retry migration
  dispatch_all();
  // Verify pool migration started
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended);
  verify_all_active_migrating(eversion_t(), eversion_t());
  // Signal migration complete
  test_event_stop_target_pool_migration();
  // Verify that we got to active+clean
  verify_all_active_clean(eversion_t(), eversion_t());
}

// Multi-OSD test of peering with pool migration reservtion preempt
TEST_F(PeeringStateTest, PoolMigrationPreempt) {
  dout(0) << "== PoolMigration ==" << dendl;
  // Configure pool migration to an EC pool
  migrate_to_ec_pool_target();
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Full peering cycle
  test_peering();
  // Verify that we got to active+clean
  verify_all_active_clean(eversion_t(), eversion_t());

  // Start target pool migration - Keep preempt reservation event on OSD 1
  get_listener(acting[1])->inject_keep_preempt = true;
  test_event_start_target_pool_migration(102400, 10);
  dispatch_all();
  // Verify pool migration started
  verify_all_active_migrating(eversion_t(), eversion_t());
  EXPECT_EQ(get_listener(acting[0])->remote_recovery_reservations_requested, 1);
  EXPECT_EQ(get_listener(acting[1])->remote_recovery_reservations_requested, 1);
  EXPECT_EQ(get_listener(acting[2])->remote_recovery_reservations_requested, 1);
  EXPECT_EQ(get_listener(acting[3])->remote_recovery_reservations_requested, 1);
  EXPECT_EQ(get_listener(acting[0])->stalled_events.size(), 0);
  EXPECT_EQ(get_listener(acting[1])->stalled_events.size(), 1); // captured preempt event
  EXPECT_EQ(get_listener(acting[2])->stalled_events.size(), 0);
  EXPECT_EQ(get_listener(acting[3])->stalled_events.size(), 0);
  EXPECT_EQ(get_listener(acting[0])->last_state_entered, "Started/Primary/Active/MigratingTarget");
  EXPECT_EQ(get_listener(acting[1])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_EQ(get_listener(acting[2])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_EQ(get_listener(acting[3])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended);
  get_listener(acting[0])->pool_migration_target_reserved = false;
  dout(0) << "= PoolMigration preempt reservation osd 1 =" << dendl;
  dispatch_all_events(true); // preempt reservation on OSD 1
  EXPECT_EQ(get_listener(acting[0])->last_state_entered, "Started/Primary/Active/MigratingTarget");
  EXPECT_EQ(get_listener(acting[1])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[2])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_EQ(get_listener(acting[3])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  dispatch_all();
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_suspended);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended_toofull);
  get_listener(acting[0])->pool_migration_target_suspended = false;
  verify_all_active_clean(eversion_t(), eversion_t());
  // Start target pool migration - Keep preempt reservation event on OSD 2 as well
  get_listener(acting[2])->inject_keep_preempt = true;
  test_event_start_target_pool_migration(102400, 10);
  dispatch_all();
  EXPECT_EQ(get_listener(acting[0])->remote_recovery_reservations_requested, 2);
  EXPECT_EQ(get_listener(acting[1])->remote_recovery_reservations_requested, 2);
  EXPECT_EQ(get_listener(acting[2])->remote_recovery_reservations_requested, 2);
  EXPECT_EQ(get_listener(acting[3])->remote_recovery_reservations_requested, 2);
  EXPECT_EQ(get_listener(acting[0])->stalled_events.size(), 0);
  EXPECT_EQ(get_listener(acting[1])->stalled_events.size(), 1); // captured preempt event
  EXPECT_EQ(get_listener(acting[2])->stalled_events.size(), 1); // captured preempt event
  EXPECT_EQ(get_listener(acting[3])->stalled_events.size(), 0);
  EXPECT_EQ(get_listener(acting[0])->last_state_entered, "Started/Primary/Active/MigratingTarget");
  EXPECT_EQ(get_listener(acting[1])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_EQ(get_listener(acting[2])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_EQ(get_listener(acting[3])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended);
  get_listener(acting[0])->pool_migration_target_reserved = false;
  dout(0) << "= PoolMigration preempt reservation osd 1 and 2 =" << dendl;
  dispatch_all_events(true); // preempt reservation on OSD 1 and 2
  EXPECT_EQ(get_listener(acting[0])->last_state_entered, "Started/Primary/Active/MigratingTarget");
  EXPECT_EQ(get_listener(acting[1])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[2])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[3])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  dispatch_all();
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_suspended);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended_toofull);
  get_listener(acting[0])->pool_migration_target_suspended = false;
  verify_all_active_clean(eversion_t(), eversion_t());
  // Start target pool migration - Keep preempt reservation event on OSD 0 (primary) as well
  get_listener(acting[0])->inject_keep_preempt = true;
  test_event_start_target_pool_migration(102400, 10);
  dispatch_all();
  verify_all_active_migrating(eversion_t(), eversion_t());
  EXPECT_EQ(get_listener(acting[0])->remote_recovery_reservations_requested, 3);
  EXPECT_EQ(get_listener(acting[1])->remote_recovery_reservations_requested, 3);
  EXPECT_EQ(get_listener(acting[2])->remote_recovery_reservations_requested, 3);
  EXPECT_EQ(get_listener(acting[3])->remote_recovery_reservations_requested, 3);
  EXPECT_EQ(get_listener(acting[0])->stalled_events.size(), 1); // captured preempt event
  EXPECT_EQ(get_listener(acting[1])->stalled_events.size(), 1); // captured preempt event
  EXPECT_EQ(get_listener(acting[2])->stalled_events.size(), 1); // captured preempt event
  EXPECT_EQ(get_listener(acting[3])->stalled_events.size(), 0);
  EXPECT_EQ(get_listener(acting[0])->last_state_entered, "Started/Primary/Active/MigratingTarget");
  EXPECT_EQ(get_listener(acting[1])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_EQ(get_listener(acting[2])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_EQ(get_listener(acting[3])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended);
  get_listener(acting[0])->pool_migration_target_reserved = false;
  dout(0) << "= PoolMigration preempt reservation osd 0, 1 and 2 =" << dendl;
  // 0 Sends RELEASE first, then 1,2 send REVOKE
  dispatch_events(acting[0], true , 1);
  dispatch_events(acting[1], true , 1);
  dispatch_events(acting[2], true , 1);
  dispatch_all();
  dispatch_events(acting[0], true , 1);
  EXPECT_EQ(get_listener(acting[0])->last_state_entered, "Started/Primary/Active/Clean");
  EXPECT_EQ(get_listener(acting[1])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[2])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  EXPECT_EQ(get_listener(acting[3])->last_state_entered, "Started/ReplicaActive/RepNotRecovering");
  dispatch_all();
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_suspended);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended_toofull);
  get_listener(acting[0])->pool_migration_target_suspended = false;
  verify_all_active_clean(eversion_t(), eversion_t());
  // Start target pool migration - Still capturing premept events
  test_event_start_target_pool_migration(102400, 10);
  dispatch_all();
  // Verify pool migration started
  verify_all_active_migrating(eversion_t(), eversion_t());
  EXPECT_EQ(get_listener(acting[0])->remote_recovery_reservations_requested, 4);
  EXPECT_EQ(get_listener(acting[1])->remote_recovery_reservations_requested, 4);
  EXPECT_EQ(get_listener(acting[2])->remote_recovery_reservations_requested, 4);
  EXPECT_EQ(get_listener(acting[3])->remote_recovery_reservations_requested, 4);
  EXPECT_EQ(get_listener(acting[0])->stalled_events.size(), 1); // captured preempt event
  EXPECT_EQ(get_listener(acting[1])->stalled_events.size(), 1); // captured preempt event
  EXPECT_EQ(get_listener(acting[2])->stalled_events.size(), 1); // captured preempt event
  EXPECT_EQ(get_listener(acting[3])->stalled_events.size(), 0);
  EXPECT_EQ(get_listener(acting[0])->last_state_entered, "Started/Primary/Active/MigratingTarget");
  EXPECT_EQ(get_listener(acting[1])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_EQ(get_listener(acting[2])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_EQ(get_listener(acting[3])->last_state_entered, "Started/ReplicaActive/RepRecovering");
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended);
  get_listener(acting[0])->pool_migration_target_reserved = false;
  dout(0) << "= PoolMigration preempt reservation osd 0, 1 and 2 race hazard =" << dendl;
  // 1,2 send REVOKE first, then 0 sends RELEASE
  get_listener(acting[0])->inject_keep_preempt = false;
  get_listener(acting[1])->inject_keep_preempt = false;
  get_listener(acting[2])->inject_keep_preempt = false;
  // 1 and 2 preempt reservation and send messages to osd 0
  dispatch_events(acting[1], true);
  dispatch_events(acting[2], true);
  dispatch_cluster_messages(1);
  dispatch_cluster_messages(2);
  // 0 preempt reservation is slow
  dispatch_events(acting[0], true);
  dispatch_all();
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_suspended);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended_toofull);
  get_listener(acting[0])->pool_migration_target_suspended = false;
  verify_all_active_clean(eversion_t(), eversion_t());
  // Start target pool migration
  test_event_start_target_pool_migration(102400, 10);
  dispatch_all();
  // Verify pool migration started
  verify_all_active_migrating(eversion_t(), eversion_t());
  EXPECT_TRUE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended);
  get_listener(acting[0])->pool_migration_target_reserved = false;
  // Signal migration complete
  test_event_stop_target_pool_migration();
  // Verify that we got to active+clean
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_reserved);
  EXPECT_FALSE(get_listener(acting[0])->pool_migration_target_suspended);
  verify_all_active_clean(eversion_t(), eversion_t());
}

// Test that BackfillTooFull event won't crash the OSD when received
// in RepNotRecovering state.
// This is to test the fix for https://tracker.ceph.com/issues/76751
TEST_F(PeeringStateTest, BackfillTooFullInRepNotRecovering) {
  dout(0) << "== BackfillTooFullInRepNotRecovering ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 3 log entries to all shards - trim the log so that
  // backfill occurs later on
  test_append_log_entry();
  eversion_t expected_tail = test_append_log_entry();
  eversion_t expected = test_append_log_entry(shard_id_set(), shard_id_set(), false, true);
  // Full peering cycle
  test_peering();
  // Verify that we got to active+clean and that log entries were kept
  verify_all_active_clean(expected, expected_tail);

  // Swap out OSD 1 for OSD 9
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  // Full peering cycle
  test_peering();

  // Verify OSD 9 is in RepNotRecovering
  EXPECT_EQ(get_listener(acting[1])->last_state_entered,
            "Started/ReplicaActive/RepNotRecovering");

  // Inject BackfillTooFull event on OSD 9 while in RepNotRecovering
  // This should NOT crash
  auto evt = std::make_shared<PGPeeringEvent>(
    osdmap->get_epoch(),
    osdmap->get_epoch(),
    PeeringState::BackfillTooFull());
  get_ps(acting[1])->handle_event(evt, get_ctx(acting[1]));
  dispatch_all();

  // Verify the OSD state machine didn't enter Crashed
  // If the bug is present, the process_event above would have aborted
  EXPECT_NE(get_listener(acting[1])->last_state_entered,
            "Crashed");
  // The event should have been discarded, replica stays in RepNotRecovering
  EXPECT_EQ(get_listener(acting[1])->last_state_entered,
            "Started/ReplicaActive/RepNotRecovering");
}

// Test that BackfillTooFull event in RepWaitBackfillReserved state causes
// the replica to reject the reservation and transition to RepNotRecovering
TEST_F(PeeringStateTest, BackfillTooFullInRepWaitBackfillReserved) {
  dout(0) << "== BackfillTooFullInRepWaitBackfillReserved ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 3 log entries to all shards - trim the log so that
  // backfill occurs later on
  test_append_log_entry();
  eversion_t expected_tail = test_append_log_entry();
  eversion_t expected = test_append_log_entry(shard_id_set(), shard_id_set(), false, true);
  // Full peering cycle
  test_peering();
  // Verify that we got to active+clean and that log entries were kept
  verify_all_active_clean(expected, expected_tail);

  // Swap out OSD 1 for OSD 9
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  // Verify OSD 9 is in RepNotRecovering
  EXPECT_EQ(get_listener(acting[1])->last_state_entered,
            "Started/ReplicaActive/RepNotRecovering");

  // Inject event RequestBackfillPrio to move the state to RepWaitBackfillReserved
  // Don't dispatch_all() so the RemoteBackfillReserved stays unprocessed
  // and the replica remains in RepWaitBackfillReserved
  auto evt1 = std::make_shared<PGPeeringEvent>(
    osdmap->get_epoch(),
    osdmap->get_epoch(),
    RequestBackfillPrio(OSD_BACKFILL_PRIORITY_BASE, 0, 0));
  get_ps(acting[1])->handle_event(evt1, get_ctx(acting[1]));

  // Verify OSD 9 is in RepWaitBackfillReserved
  EXPECT_EQ(get_listener(acting[1])->last_state_entered,
            "Started/ReplicaActive/RepWaitBackfillReserved");

  // Inject BackfillTooFull event on OSD 9 while in RepWaitBackfillReserved
  // This should NOT crash
  auto evt2 = std::make_shared<PGPeeringEvent>(
    osdmap->get_epoch(),
    osdmap->get_epoch(),
    PeeringState::BackfillTooFull());
  get_ps(acting[1])->handle_event(evt2, get_ctx(acting[1]));
  dispatch_all();

  // Verify the OSD state machine didn't enter Crashed
  // If the bug is present, the process_event above would have aborted
  EXPECT_NE(get_listener(acting[1])->last_state_entered,
            "Crashed");

  // The reservation should have been rejected and the state goes to RepNotRecovering
  EXPECT_EQ(get_listener(acting[1])->last_state_entered,
            "Started/ReplicaActive/RepNotRecovering");
  // Verify reservation was rejected (unreserve called)
  EXPECT_TRUE(get_listener(acting[1])->recovery_space_unreserved);
}

// A backfill that was suspended asks again for space. The primary no longer
// knows what the target has, but the target does.
TEST_F(PeeringStateTest, BackfillReservationCountsWhatArrived) {
  dout(0) << "== BackfillReservationCountsWhatArrived ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // trim the log so that backfill occurs later on
  test_append_log_entry();
  eversion_t expected_tail = test_append_log_entry();
  eversion_t expected = test_append_log_entry(shard_id_set(), shard_id_set(), false, true);
  test_peering();
  verify_all_active_clean(expected, expected_tail);

  // Swap out OSD 1 for OSD 9
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  auto request = [this](int64_t local_num_bytes) {
    get_ps(9)->handle_event(
      std::make_shared<PGPeeringEvent>(
        osdmap->get_epoch(),
        osdmap->get_epoch(),
        RequestBackfillPrio(
          OSD_BACKFILL_PRIORITY_BASE, 1000, local_num_bytes)),
      get_ctx(9));
    return get_listener(9)->recovery_space_local_num_bytes;
  };
  auto cancel = [this] {
    get_ps(9)->handle_event(
      std::make_shared<PGPeeringEvent>(
        osdmap->get_epoch(),
        osdmap->get_epoch(),
        RemoteReservationCanceled()),
      get_ctx(9));
  };
  // It has got its reservation, and acting still has OSD 1 for this shard.
  ASSERT_EQ(acting[1], 1);
  ASSERT_TRUE(get_ps(9)->get_info().is_incomplete());
  cancel();
  ASSERT_EQ(get_listener(9)->last_state_entered,
            "Started/ReplicaActive/RepNotRecovering");
  // the stats do not have what the primary knows
  EXPECT_EQ(request(100), 100);
  cancel();
  // 700 bytes have arrived
  get_ps(9)->update_stats([](auto &history, auto &stats) {
    stats.stats.sum.num_bytes = 700;
    return false;
  });
  EXPECT_EQ(request(0), 700);
  cancel();
  // A write brings the stats that the primary has of this shard. They also
  // have the old copies that were replaced by those 700 bytes.
  pg_stat_t from_primary;
  from_primary.stats.sum.num_bytes = 900;
  from_primary.stats.sum.num_objects = 9;
  get_ps(9)->update_replica_stats(from_primary);
  EXPECT_EQ(get_ps(9)->get_info().stats.stats.sum.num_objects, 9);
  EXPECT_EQ(request(0), 700);
  cancel();
  // clients delete objects that have arrived, which only the primary counts
  from_primary.stats.sum.num_bytes = 400;
  get_ps(9)->update_replica_stats(from_primary);
  EXPECT_EQ(request(0), 400);
  cancel();
  // they write larger ones: rather too much space than too little
  from_primary.stats.sum.num_bytes = 600;
  get_ps(9)->update_replica_stats(from_primary);
  EXPECT_EQ(request(0), 400);
  cancel();
  // more is deleted than the primary knew of
  from_primary.stats.sum.num_bytes = -100;
  get_ps(9)->update_replica_stats(from_primary);
  EXPECT_EQ(request(0), 0);
}

// Once a shard has all objects, it has the same as the primary.
TEST_F(PeeringStateTest, ReplicaTakesOverStats) {
  dout(0) << "== ReplicaTakesOverStats ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t expected = test_append_log_entry();
  test_peering();
  verify_all_active_clean(expected, eversion_t());

  pg_stat_t from_primary;
  from_primary.stats.sum.num_bytes = 900;
  from_primary.stats.sum.num_objects = 9;
  get_ps(acting[1])->update_replica_stats(from_primary);
  const auto &sum = get_ps(acting[1])->get_info().stats.stats.sum;
  EXPECT_EQ(sum.num_bytes, 900);
  EXPECT_EQ(sum.num_objects, 9);
}


// ============================================================================
// Tests for bug fixes
// ============================================================================

// Multi-OSD test of peering for fix for https://tracker.ceph.com/issues/71493
TEST_F(PeeringStateTest, Issue71493) {
  // Scenario: Backfill gets stopped by a remote reservastion being preempted
  // but this races with MOSDPGBackfill::OP_BACKFILL_FINISH event. The
  // probelmatic sequence is:
  //
  // Primary calls update_pee_last_backfill to set last_backfill to hobject_t::MAX
  // Primary sends a MOSDPGBackfill::OP_BACKFILL_FINISH message to the backfilling shard
  // Backfilling shard preempts the remote reservation and sends Revoked message
  // Backfilling shard processes the MOSDPGBackfill::OP_BACKFILL_FINISH message
  // Primary processes RemoteReservation revoked message from the backfilling OSD
  //   Sets BACKFILL_WAIT and suspends backfill (fix only does this if needs_backfill() returns true)
  //   Discards the event because needs_backfill() returns false
  // Primary sends and processes Backfilled event
  //   Leaves BACKFILL_WAIT set
  dout(0) << "== Issue71493 ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Append 3 log entries to all shards - trim the log so that
  // backfill occurs later on
  test_append_log_entry();
  eversion_t expected_tail = test_append_log_entry();
  eversion_t expected = test_append_log_entry(shard_id_set(), shard_id_set(), false, true);
  // Full peering cycle
  test_peering();
  // Verify that we got to active+clean and that log entries were kept
  verify_all_active_clean(expected, expected_tail);
  // Swap out OSD 1 for OSD 9
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  // Keep preempt reservation event on OSD 9 for later
  get_listener(acting[1])->inject_keep_preempt = true;
  // Full peering cycle
  test_peering();
  // Verify that we got to active+backfill
  verify_all_active_backfilling(expected, expected_tail);
  // Backfill the object
  test_prepare_backfill_for_missing(9, 1, expected);
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, expected);
  test_recover_got(9, expected);
  test_object_recovered();
  test_update_peer_last_backfill(9, 1, hobject_t::get_max());
  test_update_backfill_progress(9, hobject_t::get_max()); // MOSDPGBackfill::OP_BACKFILL_PROGRESS
  dout(0) << "= revoking remote reservation =" << dendl;
  // Preempt remote reservation ahead of MOSDPGBackfill::OP_BACKFILL_FINISH
  dispatch_all_events(true);
  dispatch_all();
  // Signal backfill has completed
  test_event_recovery_done(9); // MOSDPGBackfill::OP_BACKFILL_FINISH
  dispatch_all();
  test_event_backfilled();
  dispatch_all();
  // Without the fix BACKFILL_WAIT is still set on the primary
#ifdef ISSUE_71493
  EXPECT_FALSE(get_ps(acting[0])->state_test(PG_STATE_BACKFILL_WAIT));
#endif
  // Even without the fix the new interval caused by the acting set changing
  // after the backfill has completed will clean up the PG state
  EXPECT_TRUE(new_epoch(true));
  test_peering();
  // Verify that we got to active+clean and that log entries were kept
  verify_all_active_clean(expected, expected_tail);
}

// Objects can also get missing when the PG has been active for a while, for
// example because their copies are damaged. The PG must know then that an OSD
// which is down can have them, also if nothing was missing when it was
// activated. Otherwise it gives them up.
TEST_F(PeeringStateTest, MissingAfterActivationMayBeOnDownOSD) {
  dout(0) << "== MissingAfterActivationMayBeOnDownOSD ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t version = test_append_log_entry();
  test_peering();
  // OSD 3 down, run peering. The other OSDs have everything
  osd_down(3, 3);
  test_peering();
  auto ps = get_ps(acting_primary);
  ASSERT_TRUE(ps->is_active());
  ASSERT_FALSE(ps->needs_recovery());

  object_t oid("foo");
  hobject_t soid(oid, oid.name, 0, 1234, pool_id, "");
  for (int osd : {0, 1, 2}) {
    ps->force_object_missing(
      pg_shard_t(osd, shard_id_t(osd)), soid, version);
  }
  EXPECT_FALSE(ps->all_unfound_are_queried_or_lost(osdmap));

  OSDMap::Incremental inc(osdmap->get_epoch() + 1);
  inc.fsid = osdmap->get_fsid();
  inc.new_lost[3] = osdmap->get_epoch();
  apply_incremental(inc);
  EXPECT_TRUE(ps->all_unfound_are_queried_or_lost(osdmap));
}

// Once the PG is clean, it does not need the OSDs that had it before. An object
// that gets unfound after that must not wait for them.
TEST_F(PeeringStateTest, UnfoundAfterCleanIsNotOnFormerOSD) {
  dout(0) << "== UnfoundAfterCleanIsNotOnFormerOSD ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t version = test_append_log_entry();
  test_peering();
  // Swap out OSD 1 for OSD 9, then OSD 1 goes down
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  former_osd_down(1);
  test_peering();
  verify_primary_active_recovering(acting_primary);
  auto ps = get_ps(acting_primary);
  EXPECT_FALSE(ps->all_unfound_are_queried_or_lost(osdmap));
  // Now recover the object
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, version);
  test_recover_got(9, version);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_primary_active_clean(acting_primary);

  test_force_missing_everywhere(version);
  EXPECT_TRUE(ps->all_unfound_are_queried_or_lost(osdmap));
}

// The same for an OSD that comes back when the PG is clean, and is told to
// remove its copy.
TEST_F(PeeringStateTest, UnfoundAfterCleanIsNotOnPurgedStray) {
  dout(0) << "== UnfoundAfterCleanIsNotOnPurgedStray ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t version = test_append_log_entry();
  test_peering();
  verify_primary_active_clean(acting_primary);

  const pg_shard_t stray(9, shard_id_t(1));
  test_event_notify_from_stray(stray);
  auto ps = get_ps(acting_primary);
  EXPECT_FALSE(ps->has_peer_info(stray));
  EXPECT_EQ(get_listener(acting_primary)->messages[stray.osd].size(), 1u);

  test_force_missing_everywhere(version);
  EXPECT_TRUE(ps->all_unfound_are_queried_or_lost(osdmap));
}

// An object gets missing, and an OSD that had the PG before comes back when the
// PG has not left the state clean yet. It may have the only good copy, so it
// must not be told to remove it.
TEST_F(PeeringStateTest, StrayIsNotPurgedWhileObjectIsMissing) {
  dout(0) << "== StrayIsNotPurgedWhileObjectIsMissing ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t version = test_append_log_entry();
  test_peering();
  verify_primary_active_clean(acting_primary);

  test_force_missing_everywhere(version);
  const pg_shard_t stray(9, shard_id_t(1));
  test_event_notify_from_stray(stray);
  auto ps = get_ps(acting_primary);
  EXPECT_TRUE(ps->has_peer_info(stray));
  EXPECT_FALSE(get_listener(acting_primary)->messages.contains(stray.osd));
  // it has not told yet whether it misses the object as well
  EXPECT_FALSE(ps->all_unfound_are_queried_or_lost(osdmap));

  // Now recover the object
  test_recover_got(acting_primary, version);
  for (int osd : {1, 2, 3}) {
    test_on_peer_recover(osd, osd, version);
  }
  test_object_recovered();
  ASSERT_FALSE(ps->needs_recovery());
  ps->purge_strays();
  EXPECT_FALSE(ps->has_peer_info(stray));
  EXPECT_EQ(get_listener(acting_primary)->messages[stray.osd].size(), 1u);
}

// An OSD that had the PG before was asked for its log, but had nothing that the
// PG needed. When it becomes the source of an object later, it has to activate
// first, as any other source: it may have writes to undo.
TEST_F(PeeringStateTest, StrayIsActivatedWhenItBecomesASource) {
  dout(0) << "== StrayIsActivatedWhenItBecomesASource ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t version = test_append_log_entry();
  test_peering();
  verify_primary_active_clean(acting_primary);

  const hobject_t foo = test_force_missing_everywhere(version);
  const pg_shard_t stray(9, shard_id_t(1));
  test_event_notify_from_stray(stray);
  test_event_log_from_stray(stray, foo, version);
  auto ps = get_ps(acting_primary);
  const auto &loc = ps->get_missing_loc();
  EXPECT_TRUE(loc.get_locations(foo).empty());
  auto &messages = get_listener(acting_primary)->messages;
  EXPECT_FALSE(messages.contains(stray.osd));

  const hobject_t bar = test_force_missing_on_acting(version, "bar");
  EXPECT_TRUE(loc.get_locations(bar).contains(stray));
  ASSERT_EQ(messages[stray.osd].size(), 1u);
  MessageRef m = messages[stray.osd].front();
  ASSERT_EQ(m->get_type(), MSG_OSD_PG_INFO2);
  EXPECT_EQ(static_cast<MOSDPGInfo2&>(*m).info.last_update, version);

  // once is enough
  const hobject_t baz = test_force_missing_on_acting(version, "baz");
  EXPECT_TRUE(loc.get_locations(baz).contains(stray));
  EXPECT_EQ(messages[stray.osd].size(), 1u);
}

// The same with writes between the log of the stray and the message. The stray
// did not get the last write before its log, as it was a partial one that skips
// its shard. The primary tells it so with the range of these writes. A later
// write of all shards starts a new range, which would not fit.
TEST_F(PeeringStateTest, StrayBecomesASourceAfterMoreWrites) {
  dout(0) << "== StrayBecomesASourceAfterMoreWrites ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_append_log_entry();
  test_peering();
  verify_primary_active_clean(acting_primary);
  const eversion_t full = test_append_log_entry();
  const eversion_t partial = test_append_log_entry(ss({0, 2, 3}));
  ASSERT_EQ(get_ps(acting[1])->get_info().last_update, full);

  const hobject_t foo = test_force_missing_everywhere(partial);
  const pg_shard_t stray(9, shard_id_t(1));
  test_event_notify_from_stray(stray);
  test_event_log_from_stray(stray, foo, full);
  auto &messages = get_listener(acting_primary)->messages;
  EXPECT_FALSE(messages.contains(stray.osd));

  test_append_log_entry();
  const hobject_t bar = test_force_missing_on_acting(full, "bar");
  auto ps = get_ps(acting_primary);
  EXPECT_TRUE(ps->get_missing_loc().get_locations(bar).contains(stray));
  ASSERT_EQ(messages[stray.osd].size(), 1u);
  MessageRef m = messages[stray.osd].front();
  ASSERT_EQ(m->get_type(), MSG_OSD_PG_INFO2);
  // what Stray::react(const MInfoRec&) insists on
  const pg_info_t &info = static_cast<MOSDPGInfo2&>(*m).info;
  EXPECT_EQ(info.last_update, partial);
  ASSERT_TRUE(info.partial_writes_last_complete.contains(stray.shard));
  const auto &pwlc = info.partial_writes_last_complete.at(stray.shard);
  EXPECT_LE(pwlc.first, full);
  EXPECT_EQ(pwlc.second, partial);
}

// Multi-OSD test of peering for fix for https://tracker.ceph.com/issues/73891
TEST_F(PeeringStateTest, Issue73891) {
  // Scenario: 3+2 EC pool [0,1,2,3,4]
  // Partial write A to OSDs 0,3,4 completes
  // Partial write B to OSDs 0,1,3,4 only updates 0, 1 before interuption
  // OSD 1 down, peering runs and rolls-backward the partial write B
  // Partial write C to OSDs 0,3,4 that is completed
  // OSD 1 up, peering runs
  //   Without fix OSD 3 doesn't roll back write B
  dout(0) << "== Issue73891 ==" << dendl;
  // Init
  create_ec_pool(3,2);
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Partial Write A to OSDs 0,3,4
  test_append_log_entry(ss({0, 3, 4}), ss({0, 3, 4}));
  // Partial Write B to OSDs 0,1,3,4 only updates 0, 1
  test_append_log_entry(ss({0, 1, 3, 4}), ss({0, 1}), true);
  // OSD 1 down, run peering
  osd_down(1, 1);
  test_peering();
  // Partial Write C to 0,3,4
  test_append_log_entry(ss({0, 3, 4}), ss({0, 3, 4}));
  // OSD 1 up, run peering
  osd_up(1, 1);
  test_peering();
  verify_logs(); // Without fix will fail
}

// The log of a stray counts, but lacks a write that skipped its shard: the write
// was on all other shards, and not complete. The primary keeps the write, so the
// stray is a source for the object as well. Here it is the only one that is left.
TEST_F(PeeringStateTest, StrayWithoutPartialWriteIsASource) {
  dout(0) << "== StrayWithoutPartialWriteIsASource ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_append_log_entry();
  test_peering();
  verify_primary_active_clean(acting_primary);
  const eversion_t full = test_append_log_entry();
  const eversion_t partial =
    test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}), true);
  ASSERT_EQ(get_ps(1)->get_info().last_update, full);
  ASSERT_EQ(get_ps(0)->get_info().last_update, partial);

  // Shard 1 moves from OSD 1 to OSD 9, which has nothing yet
  osd_down(2, 2);
  osd_down(3, 3);
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  auto ps = get_ps(acting_primary);
  verify_primary_active_recovering(acting_primary);
  EXPECT_EQ(ps->get_info().last_update, partial);
  const auto &loc = ps->get_missing_loc();
  ASSERT_EQ(loc.get_needs_recovery().size(), 1u);
  const auto &[foo, item] = *loc.get_needs_recovery().begin();
  EXPECT_EQ(item.need, partial);
  EXPECT_TRUE(loc.get_locations(foo).contains(pg_shard_t(1, shard_id_t(1))));
  EXPECT_FALSE(ps->have_unfound());
  EXPECT_EQ(get_ps(1)->get_info().last_update, partial);
}

// Shards 0 and 2 were active together and saw the same writes, but shard 2 rolled
// them forward after a newer map had arrived, and got less far. The primary has to
// keep its own pwlc. The other one makes shard 1 look older than it is: its log
// then counts, and ends before the log of the primary begins.
TEST_F(PeeringStateTest, PwlcThatReachesFurthestIsUsed) {
  dout(0) << "== PwlcThatReachesFurthestIsUsed ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_append_log_entry();
  test_peering();
  verify_primary_active_clean(acting_primary);
  const eversion_t full = test_append_log_entry();
  const eversion_t first =
    test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}), true);
  const eversion_t second =
    test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}), true);
  auto roll_forward = [this](int osd, eversion_t trim_to, eversion_t to) {
    ObjectStore::Transaction t;
    get_ps(osd)->append_log({}, trim_to, to, to, t, true, false);
  };
  roll_forward(0, second, second);
  // A map that does not change anything for the PG
  ASSERT_TRUE(new_epoch(true));
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  roll_forward(2, eversion_t(), first);

  const auto &pwlc0 = get_ps(0)->get_info().partial_writes_last_complete;
  const auto &pwlc2 = get_ps(2)->get_info().partial_writes_last_complete;
  ASSERT_EQ(pwlc0.at(shard_id_t(1)), std::pair(full, second));
  ASSERT_EQ(pwlc2.at(shard_id_t(1)), std::pair(full, first));
  ASSERT_GT(get_ps(2)->get_info().partial_writes_last_complete_epoch,
	    get_ps(0)->get_info().partial_writes_last_complete_epoch);
  ASSERT_EQ(get_ps(0)->get_info().log_tail, second);
  ASSERT_EQ(get_ps(1)->get_info().last_update, full);

  osd_down(3, 3);
  test_peering();

  EXPECT_TRUE(get_ps(acting_primary)->is_active());
  EXPECT_FALSE(get_ps(acting_primary)->have_unfound());
  for (int osd : {0, 1, 2}) {
    EXPECT_EQ(get_ps(osd)->get_info().last_update, second) << "osd." << osd;
    EXPECT_TRUE(get_ps(osd)->get_pg_log().get_missing().get_items().empty())
      << "osd." << osd;
  }
}

// Multi-OSD test of peering for fix for https://tracker.ceph.com/issues/74218
TEST_F(PeeringStateTest, Issue74218) {
  // Scenario:
  // Partial write to OSDs 0,2,3 that has not been completed
  // OSD 2 down, peering runs and rolls-forward the partial write
  // OSD 1 down, peering runs
  // Partial write to OSDs 0,[2],3 that is completed
  // OSD 2 up, peering runs
  //   OSD 2 rolls forward the 1st write, without the fix this overwrites pwlc with a stale version
  // OSD 1 up, peering runs - make sure OSD 2 replys to GetInfo last
  //   OSD 2 provides its stale copy of pwlc
  //   primary gives stale pwlc to osd 1 which asserts
  dout(0) << "== Issue74218 ==" << dendl;
  // Init
  test_create_peering_state();
  test_init();
  test_event_initialize();
  // Partial write to OSDs 0,2,3 but do not advance last_complete
  eversion_t expected1 = test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}), true);
  // Verify no shards have PWLC as the write has not been completed
  {
    std::map<shard_id_t,std::pair<eversion_t, eversion_t>> expected_pwlc;
    verify_pwlc(epoch_t(0), expected_pwlc);
  }
  // OSD 2 down, run peering
  osd_down(2, 2);
  test_peering();
  // OSD 1 down, run peering
  osd_down(1, 1);
  test_peering();
  // Partial write to OSDs 0,[2],3
  eversion_t expected2 = test_append_log_entry(ss({0, 2, 3}), ss({0, 3}));
  // OSD 2 up, run peering
  osd_up(2, 2);
  test_peering();
  // OSD 1 up, run peering
  osd_up(1, 1);
  // Full peering cycle - but delay OSD 2's response to GetInfo
  test_event_advance_map();
  test_event_activate_map();
  dispatch_peering_messages(0); // Send query info to OSDs 1,2,3
  dispatch_peering_messages(1); // Send reply from OSD 1
  dispatch_peering_messages(3); // Send reply from OSD 3
  dispatch_peering_messages(2); // Send reply from OSD 2 - must be last
  // Run rest of peering
  dispatch_all();
  new_epoch(); // for wait_upthru
  test_event_advance_map();
  test_event_activate_map();
  dispatch_all();
  // Verify that we got to active+recovering
  // Prior to fix for issue 73891 the last write would not modify OSD 1 so it would
  // not need recovery. With this fix the write becomes a full-write and OSD 1
  // ends up with a missing object
  // verify_all_active_recovering(expected2, expected2, expected1, 2, eversion_t());
  verify_primary_active_recovering(acting[0]);
  verify_no_missing_or_unfound(acting[0], 0, false);
  verify_active_and_peered(acting[0]);
  verify_log_state(acting[0], expected2, expected2, expected2, eversion_t());
  verify_replica_activated(acting[1]);
  verify_missing(acting[1], 1);
  verify_log_state(acting[1], expected2, expected1, expected2, eversion_t());
  verify_replica_activated(acting[2]);
  verify_missing(acting[2], 2);
  verify_log_state(acting[2], expected2, expected1, expected2, eversion_t());
  verify_replica_activated(acting[3]);
  verify_no_missing_or_unfound(acting[3], 3, true);
  verify_log_state(acting[3], expected2, expected2, expected2, eversion_t());
  verify_logs();
}


// Tests for the fix for https://tracker.ceph.com/issues/79706
//
// Code path 1:
//
// const eversion_t olast = olog.log.back().version;
// if (olast == p->version ||
//    (olast < p->version && p->version <= olog.head)) {
//   // Normal case - both logs have entry p->version, or olog has
//   // no entries between p->version and olog.head
//   consider_adjusting_pwlc(p->version);
//   ++p;
// } ...
TEST_F(PeeringStateTest, Issue79706_test1) {
  dout(0) << "== Issue79706_test1 ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_peering();

  // Note: This scenario is cheating a bit with the trim that is
  // skipping OSD 1 followed by a full write without catching up
  // with the trim. This is just an easier way to force
  // the primary to request all the log from OSD 1.

  // v1: full write to all shards (also clears first_write_in_interval)
  (void)test_append_log_entry();
  // v2: partial write to shards 0,2,3 only. Trim write v1
  (void)test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}),
			      /*update_only=*/false, /*do_trim=*/true);
  // v3: full write to all shards
  (void)test_append_log_entry();
  // v4: partial write to shards 0,2,3 only; update_only so no PWLC is
  // created yet
  (void)test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}),
			      /*update_only=*/true);

  // To provoke the code path we need a backfilling/recovering shard
  // This inconjuction with the trim makes PeeringState::GetLog::GetLog on
  // the primary request more log entries. Swap out OSD 3 for OSD 9
  modify_up_acting(3, 9);
  test_create_peering_state(9, 3);
  test_init(9);
  test_event_initialize(9);

  // Run peering
  test_peering();

  EXPECT_TRUE(get_ps(acting_primary)->is_active());
  EXPECT_TRUE(get_ps(acting_primary)->is_peered());
  verify_logs(false, true);
}

// Tests for the fix for https://tracker.ceph.com/issues/79706
//
// Code path 2:
//
// } else if (olast < p->version) {
//   // Divergence is before the oldest entry both logs share
//   consider_adjusting_pwlc(pg_log.get_tail());
// } ...
TEST_F(PeeringStateTest, Issue79706_test2) {
  dout(0) << "== Issue79706_test2 ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_peering();

  // v1: full write to all shards (also clears first_write_in_interval)
  (void)test_append_log_entry();
  // v2: partial write to shards 0,2,3 only; update_only so no PWLC is
  // created yet. Trim the log.
  (void)test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}),
			      /*update_only=*/true, /*do_trim=*/true);

  // To provoke the code path we need a backfilling/recovering shard
  // This makes PeeringState::GetLog::GetLog on the primary request more log entries.
  // Swap out OSD 3 for OSD 9
  modify_up_acting(3, 9);
  test_create_peering_state(9, 3);
  test_init(9);
  test_event_initialize(9);

  // Run peering
  test_peering();

  EXPECT_TRUE(get_ps(acting_primary)->is_active());
  EXPECT_TRUE(get_ps(acting_primary)->is_peered());
  verify_logs(false, true);
}

// Tests for the fix for https://tracker.ceph.com/issues/79706
//
// Code path 3:
//
// } else {
//   // Other log is ahead of the primary log - give up
//   p = pg_log.get_log().log.end();
// }
TEST_F(PeeringStateTest, Issue79706_test3) {
  dout(0) << "== Issue79706_test3 ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_peering();

  // v1: full write to all shards (also clears first_write_in_interval)
  (void)test_append_log_entry();
  // v2: partial write to shards 0,2,3 only. Trim write v1
  (void)test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}),
			      /*update_only=*/true, true);

  // vx.3: full write to OSD 1 only — write interrupted before applied
  // to any other shards - becomes a divergent write
  (void)test_append_log_entry(shard_id_set(), ss({1}),
			      /*update_only=*/true);
  --reqid.tid;
  new_epoch(true);

  // vy.3: partial write to shards 0,2,3; update_only (no commit, no PWLC),
  (void)test_append_log_entry(ss({0, 2, 3}), ss({0, 2, 3}),
                              /*update_only=*/true);

  // To provoke the code path we need a backfilling/recovering shard
  // This inconjuction with the trim makes PeeringState::GetLog::GetLog on
  // the primary request more log entries. Swap out OSD 3 for OSD 9
  modify_up_acting(3, 9);
  test_create_peering_state(9, 3);
  test_init(9);
  test_event_initialize(9);

  // Run peering
  test_peering();

  // After merge_log rolls back v2 on OSD 1, OSD 1 needs recovery for v3.
  // verify_logs() is not called here because OSD 1's local pg_log still
  // contains the divergent v2 entry until data recovery completes; the
  // primary has correctly identified it as divergent and set OSD 1 to
  // recover.  We only verify that the PG reached a valid active+peered state.
  EXPECT_TRUE(get_ps(acting_primary)->is_active());
  EXPECT_TRUE(get_ps(acting_primary)->is_peered());
}


// ============================================================================
// PG Vulnerability-Window Perf Counter Tests
//
// These exercise the vulnerability-window tracking in
// prepare_stats_for_publish() that feeds rs_pg_vulnerability_duration
// (avgcount/sum/avgtime). The window is tracked by two pg_history_t
// fields -- last_degraded (onset, latched once and never moved again) and
// vuln_window_reported (the "recorded up to" marker, set to the time of the
// clean publish that closes the window) -- which are genuinely merged across
// peers on every peering info exchange, so it is recorded exactly once, by
// whichever OSD is primary when the window closes, regardless of how many
// primaries held it along the way. pg_stat_t.last_degraded mirrors the
// history onset on every publish, purely for external reporting;
// pg_stat_t.last_clean is stamped on every clean publish, and pg_history_t
// is left unchanged by a clean publish that does not close a window.
// Design notes:
//   - call_prepare_stats(osd) passes nullopt so the publish branch always
//     runs, which is what drives the window logic even when stats are
//     otherwise unchanged.
//   - A 10 ms sleep between opening the window and reaching clean ensures
//     (close time - last_degraded).to_msec() > 0 so the record commits.
//   - get_ps(osd)->get_info().stats.{last_degraded,last_clean} (the mirror)
//     and get_ps(osd)->get_info().history.* (the source of truth) are read
//     directly to check the latch/record/inheritance invariants.
// ============================================================================

// One complete failure+recovery cycle does the following:
// - Swaps acting[slot] from old_osd to new_osd.
// - Peers, opens the window (via call_prepare_stats while degraded).
// - Sleeps to guarantee a non-zero window duration.
// - Recovers, verifies clean, calls prepare_stats to commit the record.
//
// Acting set BEFORE call: [..., old_osd, ...] at position slot.
// Acting set AFTER call:  [..., new_osd, ...] at position slot.
// The old_osd PeeringState is left in osd_peeringstate (may go stale).

// ============================================================================
// Test 1: the primary records the vulnerability-window duration exactly once
// on recovery. last_degraded stays pinned at the true onset afterward;
// vuln_window_reported is what marks the episode as recorded.
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowRecordedOnce) {
  dout(0) << "== VulnerabilityWindowRecordedOnce ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  // Stamp last_clean on the primary so the onset latch has a baseline.
  call_prepare_stats(acting_primary);

  PerfCounters *perf = get_listener(acting_primary)->recoverystate_perf;

  // Introduce a missing replica: swap acting[1] from OSD 1 to OSD 9.
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();
  // PG is now active+recovering+degraded on the primary.

  // Open the window: first prepare_stats call while vulnerable latches
  // last_degraded to last_change.
  call_prepare_stats(acting_primary);
  const utime_t onset = get_ps(acting_primary)->get_info().stats.last_degraded;
  {
    const auto &st = get_ps(acting_primary)->get_info().stats;
    EXPECT_GT(st.last_degraded, st.last_clean)
        << "a vulnerability window must be open while degraded";
  }

  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  // Drive the PG back to active+clean.
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());

  // Close the window: prepare_stats while clean records it.
  call_prepare_stats(acting_primary);
  auto [sum_ns, count] = perf->get_tavg_ns(rs_pg_vulnerability_duration);
  EXPECT_EQ(count, 1u);
  EXPECT_GT(sum_ns, 0u);

  // pg_vulnerability_duration_min: one episode, so it equals the sum, and
  // is non-zero even though this window is well under a second. The max is
  // pg_vulnerability_duration's own max_inc (tinc_with_max).
  const uint64_t min_ns =
    perf->tget(rs_pg_vulnerability_duration_min).to_nsec();
  EXPECT_GT(min_ns, 0u);
  EXPECT_EQ(min_ns, sum_ns);

  const auto &st = get_ps(acting_primary)->get_info().stats;
  EXPECT_EQ(st.last_degraded, onset)
      << "last_degraded stays pinned at the true onset after recording";
  EXPECT_LT(st.last_degraded, st.last_clean)
      << "last_clean has advanced past the (unmoved) onset once closed";
  EXPECT_EQ(get_ps(acting_primary)->get_info().history.vuln_window_reported,
            st.last_clean)
      << "vuln_window_reported, not last_degraded, marks this episode as "
         "recorded";
}

// ============================================================================
// Test 2: a replica never records anything (prepare_stats_for_publish() is
// primary-only by convention). The test drives the full episode through the
// primary and reads the replica's own recoverystate_perf counters to confirm
// they stay untouched.
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowReplicaSkips) {
  dout(0) << "== VulnerabilityWindowReplicaSkips ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);

  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  PerfCounters *replica_perf = get_listener(9)->recoverystate_perf;

  call_prepare_stats(acting_primary);   // window opens on the primary
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);   // record fires on the primary

  auto [sum_ns, count] =
    replica_perf->get_tavg_ns(rs_pg_vulnerability_duration);
  EXPECT_EQ(count, 0u);
  EXPECT_EQ(sum_ns, 0u);
  EXPECT_EQ(replica_perf->tget(rs_pg_vulnerability_duration_min).to_nsec(),
            0u);

  auto [primary_sum_ns, primary_count] =
    get_listener(acting_primary)->recoverystate_perf->get_tavg_ns(
      rs_pg_vulnerability_duration);
  EXPECT_GE(primary_count, 1u);
}

// ============================================================================
// Test 3: no record while the window is open, exactly one on close, and no
// re-record on a later clean publish (which re-stamps last_clean).
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowNoDoubleRecord) {
  dout(0) << "== VulnerabilityWindowNoDoubleRecord ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);

  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  PerfCounters *perf = get_listener(acting_primary)->recoverystate_perf;

  // Several publishes while still degraded: the window stays open, nothing
  // is recorded, and the onset does not move.
  call_prepare_stats(acting_primary);
  const utime_t onset = get_ps(acting_primary)->get_info().stats.last_degraded;
  call_prepare_stats(acting_primary);
  call_prepare_stats(acting_primary);
  EXPECT_EQ(get_ps(acting_primary)->get_info().stats.last_degraded, onset)
      << "onset must latch once and not move while the window is open";
  {
    auto [sum_ns, count] = perf->get_tavg_ns(rs_pg_vulnerability_duration);
    EXPECT_EQ(count, 0u);
  }

  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary); // close + record
  {
    auto [sum_ns, count] = perf->get_tavg_ns(rs_pg_vulnerability_duration);
    EXPECT_EQ(count, 1u);
  }

  // Further clean publishes re-stamp last_clean but must NOT re-record the
  // already-closed window.
  call_prepare_stats(acting_primary);
  call_prepare_stats(acting_primary);
  {
    auto [sum_ns, count] = perf->get_tavg_ns(rs_pg_vulnerability_duration);
    EXPECT_EQ(count, 1u) << "a closed window must be recorded exactly once";
  }
}

// ============================================================================
// Test 4: two sequential failure+recovery episodes accumulate independently.
//
// Episode 1: acting[1] = 9   (OSD 1 -> OSD 9)
// Episode 2: acting[2] = 8   (OSD 2 -> OSD 8, OSD 9 stays in slot 1)
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowTwoEpisodesAccumulate) {
  dout(0) << "== VulnerabilityWindowTwoEpisodesAccumulate ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  PerfCounters *perf = get_listener(acting_primary)->recoverystate_perf;

  // ---- Episode 1 ----
  call_prepare_stats(acting_primary);

  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  call_prepare_stats(acting_primary);
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());
  dispatch_all();
  call_prepare_stats(acting_primary);
  {
    auto [sum_ns, count] = perf->get_tavg_ns(rs_pg_vulnerability_duration);
    EXPECT_EQ(count, 1u);
  }

  // ---- Episode 2 ----
  call_prepare_stats(acting_primary);

  modify_up_acting(2, 8);
  test_create_peering_state(8, 2);
  test_init(8);
  test_event_initialize(8);
  test_peering();

  call_prepare_stats(acting_primary);
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  test_begin_peer_recover(8, 2);
  test_on_peer_recover(8, 2, v);
  test_recover_got(8, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());
  call_prepare_stats(acting_primary);

  auto [sum_ns, count] = perf->get_tavg_ns(rs_pg_vulnerability_duration);
  EXPECT_EQ(count, 2u);
  EXPECT_GT(sum_ns, 0u);

  // Two episodes recorded: the min is set and bounded by the total.
  // (Both windows are ~10 ms here, so it may equal either.)
  const uint64_t min_ns =
    perf->tget(rs_pg_vulnerability_duration_min).to_nsec();
  EXPECT_GT(min_ns, 0u);
  EXPECT_LE(min_ns, sum_ns);
}

// ============================================================================
// Test 5: the window survives a peering-interval restart that leaves the
// primary role unchanged (acting-set churn among non-primary slots), and is
// still recorded as a single episode.
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowSurvivesSamePrimaryIntervalRestart) {
  dout(0) << "== VulnerabilityWindowSurvivesSamePrimaryIntervalRestart =="
          << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);        // acting_primary = OSD 0

  // --- Degrade while OSD 0 stays primary. ---
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  call_prepare_stats(acting_primary);        // window opens
  const utime_t onset = get_ps(0)->get_info().stats.last_degraded;
  ASSERT_GT(onset, get_ps(0)->get_info().stats.last_clean);

  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  // --- A second acting-set change (e.g. a backfill target joining) forces
  // another interval restart, but OSD 0 stays primary throughout. ---
  modify_up_acting(2, 8);
  test_create_peering_state(8, 2);
  test_init(8);
  test_event_initialize(8);
  test_peering();

  // The onset is unchanged: the window did not restart.
  EXPECT_EQ(get_ps(0)->get_info().stats.last_degraded, onset)
      << "same-primary interval restart must not disturb the open window";
  {
    auto [sum_ns, count] =
      get_listener(0)->recoverystate_perf->get_tavg_ns(
        rs_pg_vulnerability_duration);
    EXPECT_EQ(count, 0u) << "nothing recorded while the window is still open";
  }

  // --- Recover the remaining missing copy and reach clean. ---
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_begin_peer_recover(8, 2);
  test_on_peer_recover(8, 2, v);
  test_recover_got(8, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());
  call_prepare_stats(acting_primary);

  auto [sum_ns, count] =
    get_listener(0)->recoverystate_perf->get_tavg_ns(
      rs_pg_vulnerability_duration);
  EXPECT_EQ(count, 1u)
      << "one continuous episode across an interval restart = one record";
  EXPECT_GT(sum_ns,  0u);
}

// ============================================================================
// Test 6: after a mid-window primary handover, the departing primary (which
// never observes the close) still records nothing, but the new primary
// inherits the TRUE original onset via pg_history_t::merge() -- not a fresh
// one from its own takeover point -- so the whole episode is recorded once,
// on the final primary, with the full duration.
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowSurvivesHandover) {
  dout(0) << "== VulnerabilityWindowSurvivesHandover ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);        // acting_primary = OSD 0

  // --- Degrade while OSD 0 is primary. ---
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  PerfCounters *perf_osd0 = get_listener(0)->recoverystate_perf;

  call_prepare_stats(acting_primary);        // OSD 0 opens the window
  const utime_t original_onset = get_ps(0)->get_info().stats.last_degraded;
  ASSERT_GT(original_onset, get_ps(0)->get_info().stats.last_clean);
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  // --- Handover: swap acting[0] OSD 0 -> OSD 7 before recovery completes. ---
  modify_up_acting(0, 7);
  acting_primary = 7;
  up_primary = 7;
  test_create_peering_state(7, 0);
  test_init(7);
  test_event_initialize(7);
  test_event_advance_map();
  test_peering();   // OSD 7 activates as the new primary

  // OSD 0 never observes the close, so it still records nothing.
  {
    auto [sum_ns, count] =
      perf_osd0->get_tavg_ns(rs_pg_vulnerability_duration);
    EXPECT_EQ(count, 0u);
  }

  // OSD 7 inherits the TRUE original onset via pg_history_t::merge(),
  // not a fresh one from its own takeover point.
  call_prepare_stats(acting_primary);
  EXPECT_EQ(get_ps(7)->get_info().stats.last_degraded, original_onset)
      << "the new primary must inherit the true onset across a handover";
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  test_recover_got(7, v);
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());
  call_prepare_stats(acting_primary);

  auto [sum_ns, count] =
    get_listener(7)->recoverystate_perf->get_tavg_ns(
      rs_pg_vulnerability_duration);
  EXPECT_EQ(count, 1u)
      << "the whole episode -- across the handover -- is recorded once";
  EXPECT_GT(sum_ns, 0u);
}

// ============================================================================
// Test 7: a two-handover chain (0 -> 7 -> 8) records a single window, on the
// final primary only, spanning the TRUE original onset -- each intermediate
// primary inherits it via pg_history_t::merge() rather than opening its own
// fresh window, same mechanism as Test 6, exercised across two hops.
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowiSurvivesMultiHopHandover) {
  dout(0) << "== VulnerabilityWindowiSurvivesMultiHopHandover ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);        // acting_primary = OSD 0

  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  PerfCounters *perf_osd0 = get_listener(0)->recoverystate_perf;

  call_prepare_stats(acting_primary);
  const utime_t original_onset = get_ps(0)->get_info().stats.last_degraded;
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  // --- Hop 1: OSD 0 -> OSD 7. ---
  modify_up_acting(0, 7);
  acting_primary = 7;
  up_primary = 7;
  test_create_peering_state(7, 0);
  test_init(7);
  test_event_initialize(7);
  test_event_advance_map();
  test_peering();

  {
    auto [sum_ns, count] =
      perf_osd0->get_tavg_ns(rs_pg_vulnerability_duration);
    EXPECT_EQ(count, 0u);
  }

  PerfCounters *perf_osd7 = get_listener(7)->recoverystate_perf;
  call_prepare_stats(acting_primary);
  EXPECT_EQ(get_ps(7)->get_info().stats.last_degraded, original_onset)
      << "the intermediate primary must inherit the true onset";
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  // --- Hop 2: OSD 7 -> OSD 8. ---
  modify_up_acting(0, 8);
  acting_primary = 8;
  up_primary = 8;
  test_create_peering_state(8, 0);
  test_init(8);
  test_event_initialize(8);
  test_event_advance_map();
  test_peering();

  {
    auto [sum_ns, count] =
      perf_osd7->get_tavg_ns(rs_pg_vulnerability_duration);
    EXPECT_EQ(count, 0u);
  }

  call_prepare_stats(acting_primary);
  EXPECT_EQ(get_ps(8)->get_info().stats.last_degraded, original_onset)
      << "the final primary must still carry the ORIGINAL onset across "
         "both hops, not either intermediate primary's own takeover point";
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  // --- Recover to completion under OSD 8. ---
  test_recover_got(8, v);
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());
  call_prepare_stats(acting_primary);

  auto [sum_ns, count] =
    get_listener(8)->recoverystate_perf->get_tavg_ns(
    rs_pg_vulnerability_duration);
  EXPECT_EQ(count, 1u)
      << "the whole episode -- across both hops -- is recorded exactly once";
  EXPECT_GT(sum_ns, 0u);
}

// ============================================================================
// Test 8: a brand-new, empty replica joining WHILE a window is already open
// correctly inherits that open, unrecorded window as part of the wholesale
// pg_info_t copy in Stray::react(MLogRec)'s "restart backfill" branch (the
// replica is DNE, so last_backfill is unset, and `ps->info = msg->info;`
// copies info.history along with everything else). Unlike pg_stat_t, which
// is only ever wholesale-copied and never merged, pg_history_t is a genuine
// coordinated-merge structure -- so if this replica later becomes primary,
// it correctly records the whole episode rather than losing or truncating
// it, and inheriting the onset here is the intended behavior, not a bug.
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowNewReplicaInheritsOpenWindow) {
  dout(0) << "== VulnerabilityWindowNewReplicaInheritsOpenWindow ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);        // acting_primary = OSD 0

  // --- Degrade while OSD 0 stays primary: open a window. ---
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  call_prepare_stats(acting_primary);        // window opens
  const utime_t onset = get_ps(0)->get_info().stats.last_degraded;
  ASSERT_GT(onset, get_ps(0)->get_info().stats.last_clean);
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  // --- A brand-new, empty replica (OSD 8) joins WHILE the window is still
  // open. Its very first log+info exchange goes through
  // Stray::react(MLogRec)'s "restart backfill" branch (it is DNE, so
  // last_backfill is unset), which fully-copies OSD 0's current
  // pg_info_t -- including the still-open info.history. ---
  modify_up_acting(2, 8);
  test_create_peering_state(8, 2);
  test_init(8);
  test_event_initialize(8);
  test_peering();

  // OSD 8 genuinely carries the SAME true onset -- correct, since
  // pg_history_t is a coordinated-merge structure, not a wholesale-copy-
  // only one.
  EXPECT_EQ(get_ps(8)->get_info().history.last_degraded, onset)
      << "a new replica joining mid-window must inherit the true onset";

  // --- Recover the episode normally under OSD 0, to confirm the new
  // replica's join didn't disturb the primary's own bookkeeping either. ---
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_begin_peer_recover(8, 2);
  test_on_peer_recover(8, 2, v);
  test_recover_got(8, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());
  call_prepare_stats(acting_primary);

  auto [sum_ns, count] =
    get_listener(0)->recoverystate_perf->get_tavg_ns(
      rs_pg_vulnerability_duration);
  EXPECT_EQ(count, 1u)
      << "the original primary still records exactly one window, unaffected "
         "by the new replica's join";
  EXPECT_GT(sum_ns, 0u);
}

// ============================================================================
// Test 9: PG::publish_stats_to_osd()'s force-write of a new vulnerability/
// rebuild latch transition must not fire while a peering-event dispatch
// (PG::do_peering_event()/PeeringState::advance_map()/activate_map()) is in
// progress -- those dispatchers already call write_if_dirty(rctx.transaction)
// right after the dispatch, so a standalone write from inside the same
// dispatch is both redundant and, for a brand-new PG whose own collection-
// creation transaction is still pending, unsafe (it can reach BlueStore for
// a collection that doesn't exist yet).
//
// PeeringState::is_dispatching_peering_event() must be true for
// every publish_stats_to_osd() call inside advance_map()'s/activate_map()'s
// handle_event(), false after -- the guard behind PG::publish_stats_to_osd()'s
// ObjectStore-race fix, unreachable from this harness, so checked here.
// Single-OSD pool keeps GetInfo synchronous; dispatch_all()/dispatch_events()
// are skipped since they'd bypass PG::do_peering_event() (the guard's real
// home) via a raw handle_event() call. Checks last_state_entered, not
// is_active(), since PG_STATE_ACTIVE needs an on-commit event only
// dispatch_events() delivers.
// ============================================================================
TEST_F(PeeringStateTest, DispatchGuardCoversAdvanceAndActivateMap) {
  dout(0) << "== DispatchGuardCoversAdvanceAndActivateMap ==" << dendl;
  create_rep_pool(1);
  test_create_peering_state();
  test_init();
  test_event_initialize();

  MockPeeringListener *pl = get_listener(acting_primary);
  pl->publish_stats_call_count = 0;
  pl->saw_publish_stats_outside_dispatch = false;

  // Drives the PG through its initial peering cascade (Peering -> GetInfo
  // -> GetLog -> GetMissing -> Active) via repeated advance_map()/
  // activate_map() calls -- the same dispatchers OSD::handle_pg_create_
  // info() uses for a brand-new PG -- stopping as soon as Active is
  // reached rather than looping to full convergence.
  test_append_log_entry();
  for (int i = 0; i < 4 &&
       pl->last_state_entered != "Started/Primary/Active/Activating"; i++) {
    test_event_advance_map();
    test_event_activate_map();
    new_epoch(false);
  }

  ASSERT_EQ(pl->last_state_entered, "Started/Primary/Active/Activating")
      << "test setup assumption broken: the PG never reached Active via "
         "advance_map()/activate_map() alone";

  EXPECT_GT(pl->publish_stats_call_count, 0)
      << "peering never called publish_stats_to_osd() -- test setup "
         "assumption broken";
  EXPECT_FALSE(pl->saw_publish_stats_outside_dispatch)
      << "a publish_stats_to_osd() call during peering observed "
         "is_dispatching_peering_event() == false -- every call reachable "
         "from the statechart should only ever run from inside "
         "advance_map()'s or activate_map()'s own handle_event() dispatch";
  EXPECT_FALSE(get_ps(acting_primary)->is_dispatching_peering_event())
      << "the guard must be cleared once peering settles";

  // A later, independent advance_map() call (e.g. a routine epoch bump)
  // reaching Active::react(AdvMap), which unconditionally republishes,
  // must also see the guard engaged while it runs. Active::react(AdvMap)
  // applies to any of Active's sub-states, so this holds even though the
  // PG is only just-Active here, not yet Clean.
  pl->publish_stats_call_count = 0;
  pl->saw_publish_stats_outside_dispatch = false;
  test_event_advance_map(acting_primary);

  EXPECT_GT(pl->publish_stats_call_count, 0)
      << "advance_map() on an already-active PG never called "
         "publish_stats_to_osd() -- test setup assumption broken";
  EXPECT_FALSE(pl->saw_publish_stats_outside_dispatch)
      << "a publish_stats_to_osd() call during advance_map()'s dispatch "
         "observed is_dispatching_peering_event() == false";
  EXPECT_FALSE(get_ps(acting_primary)->is_dispatching_peering_event())
      << "the guard must be cleared once advance_map() returns";
}

// ============================================================================
// Test 10: info.history is only durably written when dirty_info/dirty_big_info
// is set AND some transaction carrying that flag gets committed --
// prepare_stats_for_publish() is called from many contexts (op/repop
// completions included) that don't always have a transaction in flight,
// so it must mark info dirty itself on both the arm and the close
// transition, rather than leaving persistence to whatever unrelated
// write happens to come along next.
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowMarksInfoDirty) {
  dout(0) << "== VulnerabilityWindowMarksInfoDirty ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);

  // Introduce a missing replica: swap acting[1] from OSD 1 to OSD 9.
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();
  // PG is now active+recovering+degraded on the primary.

  // Drain whatever unrelated dirty state peering itself left behind, so
  // the arm transition below is checked against a clean baseline.
  {
    ObjectStore::Transaction t;
    get_ps(acting_primary)->write_if_dirty(t);
  }
  ASSERT_FALSE(get_ps(acting_primary)->debug_has_dirty_state());

  // Arm: the first publish while vulnerable must mark info dirty.
  call_prepare_stats(acting_primary);
  EXPECT_TRUE(get_ps(acting_primary)->debug_has_dirty_state())
      << "arming the vulnerability-window latch must mark info dirty for "
         "a prompt write";

  {
    ObjectStore::Transaction t;
    get_ps(acting_primary)->write_if_dirty(t);
  }
  ASSERT_FALSE(get_ps(acting_primary)->debug_has_dirty_state());

  // Drive the PG back to active+clean.
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());

  // Close: the publish that records the episode must also mark info
  // dirty.
  call_prepare_stats(acting_primary);
  EXPECT_TRUE(get_ps(acting_primary)->debug_has_dirty_state())
      << "recording a closed vulnerability window must mark info dirty "
         "for a prompt write";
}

// ============================================================================
// Test 11: Same persistence gap as the vulnerability-window latch above, but for
// the active-rebuild span (last_rebuild_active_start/rebuild_span_reported):
// neither Recovering::Recovering()'s arm nor close_rebuild_span()'s close
// marked info dirty, so a just-armed or just-recorded value had no
// guarantee of surviving a restart before some unrelated transaction came
// along to flush it.
// ============================================================================
TEST_F(PeeringStateTest, ActiveRebuildLatchMarksInfoDirty) {
  dout(0) << "== ActiveRebuildLatchMarksInfoDirty ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  // Introduce a missing replica: swap acting[1] from OSD 1 to OSD 9.
  // test_peering() below drives the PG straight into Recovering, which
  // arms the active-rebuild latch as part of the same call.
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);

  {
    ObjectStore::Transaction t;
    get_ps(acting_primary)->write_if_dirty(t);
  }
  ASSERT_FALSE(get_ps(acting_primary)->debug_has_dirty_state());
  const utime_t pre_arm_reported =
      get_ps(acting_primary)->get_info().history.rebuild_span_reported;

  test_peering();
  // PG is now active+recovering+degraded on the primary.

  const utime_t onset =
      get_ps(acting_primary)->get_info().history.last_rebuild_active_start;
  EXPECT_GT(onset, pre_arm_reported)
      << "entering Recovering must arm the active-rebuild latch";
  EXPECT_TRUE(get_ps(acting_primary)->debug_has_dirty_state())
      << "arming the active-rebuild latch must mark info dirty for a "
         "prompt write";

  {
    ObjectStore::Transaction t;
    get_ps(acting_primary)->write_if_dirty(t);
  }
  ASSERT_FALSE(get_ps(acting_primary)->debug_has_dirty_state());

  // Drive the PG back to active+clean -- closes the active-rebuild span
  // via Recovered::Recovered()'s close_rebuild_span() call, unconditionally,
  // with no separate explicit publish needed.
  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());

  EXPECT_GT(get_ps(acting_primary)->get_info().history.rebuild_span_reported,
            onset)
      << "closing the active-rebuild span must advance rebuild_span_reported";
  EXPECT_TRUE(get_ps(acting_primary)->debug_has_dirty_state())
      << "closing the active-rebuild span must mark info dirty for a "
         "prompt write";
}

// ============================================================================
// Test 12: Recording a window marks it for sharing (rebuild_stats_unshared),
// and the replicas receive the post-close history (vuln_window_reported) on
// the next Active AdvMap. try_mark_clean() itself always shares right after
// publishing, but prepare_stats_for_publish() is reachable from other
// contexts (e.g. an op's on-commit callback) that don't -- a replica left
// holding the pre-close history would, if promoted, see the already-recorded
// window as still open and record it again.
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowCloseSharesWithReplicasOnAdvMap) {
  dout(0) << "== VulnerabilityWindowCloseSharesWithReplicasOnAdvMap ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);

  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  call_prepare_stats(acting_primary);  // window opens on the primary
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);  // window closes and is recorded
  auto *primary = get_ps(acting_primary);
  const utime_t reported = primary->get_info().history.vuln_window_reported;
  ASSERT_GT(reported, primary->get_info().history.last_degraded);
  EXPECT_TRUE(primary->rebuild_stats_unshared);

  for (auto osd : acting) {
    if (osd == acting_primary) continue;
    EXPECT_LT(get_ps(osd)->get_info().history.vuln_window_reported, reported)
        << "osd." << osd << " has not been told about the close yet";
  }

  // Drain whatever unrelated dirty state (e.g. dirty_big_info from
  // activation) is still set, so only rebuild_stats_unshared can trigger
  // the retry-share below.
  {
    ObjectStore::Transaction t;
    primary->write_if_dirty(t);
  }
  test_event_advance_map(acting_primary);  // same map: Active AdvMap
  dispatch_all();

  EXPECT_FALSE(primary->rebuild_stats_unshared);
  for (auto osd : acting) {
    if (osd == acting_primary) continue;
    const auto &h = get_ps(osd)->get_info().history;
    EXPECT_EQ(h.vuln_window_reported, reported)
        << "osd." << osd << " must learn the window was recorded";
    EXPECT_LE(h.last_degraded, h.vuln_window_reported)
        << "osd." << osd << " must not see the recorded window as open";
  }
}

// ============================================================================
// Test 13: Same gap as VulnerabilityWindowCloseSharesWithReplicasOnAdvMap
// above, for the other rebuild-stats counter: close_rebuild_span() (reached
// from Recovered::Recovered()) records unconditionally, but nothing there
// guarantees a share_pg_info() follows soon -- the publish right after is
// itself conditional, and GoClean (the path to try_mark_clean()'s
// unconditional share) only posts once every replica is activated. Calls
// close_rebuild_span() directly, the same way call_prepare_stats() drives
// the vulnerability-window close above, to isolate this one call from
// whatever else the full recover/activate/GoClean sequence would otherwise
// trigger alongside it.
// ============================================================================
TEST_F(PeeringStateTest, RebuildSpanCloseSharesWithReplicasOnAdvMap) {
  dout(0) << "== RebuildSpanCloseSharesWithReplicasOnAdvMap ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  // Introduce a missing replica: swap acting[1] from OSD 1 to OSD 9.
  // test_peering() drives the PG straight into Recovering, arming the
  // active-rebuild latch.
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  auto *primary = get_ps(acting_primary);
  const utime_t onset = primary->get_info().history.last_rebuild_active_start;
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  primary->close_rebuild_span();  // span closes and is recorded
  const utime_t reported = primary->get_info().history.rebuild_span_reported;
  ASSERT_GT(reported, onset);
  EXPECT_TRUE(primary->rebuild_stats_unshared);

  for (auto osd : acting) {
    if (osd == acting_primary) continue;
    EXPECT_LT(get_ps(osd)->get_info().history.rebuild_span_reported, reported)
        << "osd." << osd << " has not been told about the close yet";
  }

  // Drain whatever unrelated dirty state (e.g. dirty_big_info from
  // activation) is still set, so only rebuild_stats_unshared can trigger
  // the retry-share below.
  {
    ObjectStore::Transaction t;
    primary->write_if_dirty(t);
  }
  test_event_advance_map(acting_primary);  // same map: Active AdvMap
  dispatch_all();

  EXPECT_FALSE(primary->rebuild_stats_unshared);
  for (auto osd : acting) {
    if (osd == acting_primary) continue;
    const auto &h = get_ps(osd)->get_info().history;
    EXPECT_EQ(h.rebuild_span_reported, reported)
        << "osd." << osd << " must learn the span was recorded";
    EXPECT_LE(h.last_rebuild_active_start, h.rebuild_span_reported)
        << "osd." << osd << " must not see the recorded span as open";
  }
}

// ============================================================================
// Test 14: A clean publish that does not close a window must leave
// pg_history_t unchanged and must not mark info dirty. Stats are published
// on every client write, and pg_fast_info_t does not cover pg_history_t, so
// any history change there makes prepare_info_keymap() write the full _info
// instead of _fastinfo on every op. Only pg_stat_t.last_clean, which
// _fastinfo covers, may advance. Checked both before any window and after a
// recorded close.
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowCleanPublishKeepsHistory) {
  dout(0) << "== VulnerabilityWindowCleanPublishKeepsHistory ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  auto *primary = get_ps(acting_primary);
  auto check_clean_publishes_keep_history = [&](const char *when) {
    {
      ObjectStore::Transaction t;
      primary->write_if_dirty(t);
    }
    ASSERT_FALSE(primary->debug_has_dirty_state());
    const pg_history_t history = primary->get_info().history;
    const utime_t last_clean = primary->get_info().stats.last_clean;

    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    call_prepare_stats(acting_primary);
    call_prepare_stats(acting_primary);

    EXPECT_GT(primary->get_info().stats.last_clean, last_clean)
        << when << ": a clean publish must stamp pg_stat_t.last_clean";
    EXPECT_EQ(primary->get_info().history, history)
        << when << ": a clean publish must not change pg_history_t";
    EXPECT_FALSE(primary->debug_has_dirty_state())
        << when << ": a clean publish must not mark info dirty";
  };

  // Let the first publish settle anything initial peering left behind.
  call_prepare_stats(acting_primary);
  check_clean_publishes_keep_history("before any window");

  // One full episode, so the second check runs after a recorded close.
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  call_prepare_stats(acting_primary);  // window opens on the primary
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  test_begin_peer_recover(9, 1);
  test_on_peer_recover(9, 1, v);
  test_recover_got(9, v);
  test_object_recovered();
  test_event_all_replicas_recovered();
  verify_all_active_clean(v, eversion_t());

  call_prepare_stats(acting_primary);  // window closes and is recorded
  auto [sum_ns, count] = get_listener(acting_primary)->recoverystate_perf
    ->get_tavg_ns(rs_pg_vulnerability_duration);
  ASSERT_EQ(count, 1u);
  const auto &h = primary->get_info().history;
  EXPECT_EQ(h.vuln_window_reported, primary->get_info().stats.last_clean)
      << "the close must record up to the clean publish that closed it";
  EXPECT_EQ(h.last_clean, h.vuln_window_reported);

  check_clean_publishes_keep_history("after a recorded close");
}

// ============================================================================
// Test 15: The open/arm side of the same gap Test 12 covers for close: an
// onset latched by prepare_stats_for_publish() marks itself for sharing
// (rebuild_stats_unshared), and a peer left holding the pre-arm view would,
// if promoted before any share goes out, latch a fresh onset of its own
// instead of inheriting the true one.
// ============================================================================
TEST_F(PeeringStateTest, VulnerabilityWindowOpenSharesWithReplicasOnAdvMap) {
  dout(0) << "== VulnerabilityWindowOpenSharesWithReplicasOnAdvMap ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  call_prepare_stats(acting_primary);  // window opens on the primary
  auto *primary = get_ps(acting_primary);
  const utime_t onset = primary->get_info().history.last_degraded;
  ASSERT_GT(onset, primary->get_info().history.vuln_window_reported);
  EXPECT_TRUE(primary->rebuild_stats_unshared);

  for (auto osd : acting) {
    if (osd == acting_primary) continue;
    EXPECT_LE(get_ps(osd)->get_info().history.last_degraded,
              get_ps(osd)->get_info().history.vuln_window_reported)
        << "osd." << osd << " has not been told about the open yet";
  }

  // Drain whatever unrelated dirty state (e.g. dirty_big_info from
  // activation) is still set, so only rebuild_stats_unshared can trigger
  // the retry-share below.
  {
    ObjectStore::Transaction t;
    primary->write_if_dirty(t);
  }
  test_event_advance_map(acting_primary);  // same map: Active AdvMap
  dispatch_all();

  EXPECT_FALSE(primary->rebuild_stats_unshared);
  for (auto osd : acting) {
    if (osd == acting_primary) continue;
    const auto &h = get_ps(osd)->get_info().history;
    EXPECT_EQ(h.last_degraded, onset)
        << "osd." << osd << " must inherit the true onset, not a fresh one";
  }
}

// ============================================================================
// Test 16: Same as Test 15, for the other rebuild-stats counter's own
// open/arm transition: arm_rebuild_span() (reached when test_peering()
// drives the PG into Recovering here). Unlike the vulnerability window's
// own open branch (Test 15), arm_rebuild_span() is shared synchronously
// from Recovering::Recovering() itself the moment it arms, not deferred to
// a later AdvMap retry -- see rebuild_stats_unshared's own comment in
// PeeringState.h for why the two differ.
// ============================================================================
TEST_F(PeeringStateTest, RebuildSpanOpenSharesWithReplicasImmediately) {
  dout(0) << "== RebuildSpanOpenSharesWithReplicasImmediately ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  // Introduce a missing replica: swap acting[1] from OSD 1 to OSD 9.
  // test_peering() drives the PG straight into Recovering, arming the
  // active-rebuild latch and sharing it synchronously right there.
  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  auto *primary = get_ps(acting_primary);
  const utime_t onset = primary->get_info().history.last_rebuild_active_start;
  ASSERT_GT(onset, primary->get_info().history.rebuild_span_reported);

  // Already shared, synchronously, by Recovering::Recovering() itself --
  // no AdvMap needed.
  EXPECT_FALSE(primary->rebuild_stats_unshared);
  for (auto osd : acting) {
    if (osd == acting_primary) continue;
    const auto &h = get_ps(osd)->get_info().history;
    EXPECT_EQ(h.last_rebuild_active_start, onset)
        << "osd." << osd << " must inherit the true onset, not a fresh one";
  }
}

// ============================================================================
// Test 17: Same as Test 16, for the pause side: pause_rebuild_span()
// (reached from NotRecovering/NotBackfilling) advances rebuild_span_reported
// without closing the episode, so a peer left behind would see a pre-pause,
// still-fully-open view. An UnfoundRecovery event moves the primary from
// Recovering to NotRecovering, which shares the pause synchronously -- no
// AdvMap needed.
// ============================================================================
TEST_F(PeeringStateTest, RebuildSpanPauseSharesWithReplicasImmediately) {
  dout(0) << "== RebuildSpanPauseSharesWithReplicasImmediately ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  eversion_t v = test_append_log_entry();
  test_peering();
  verify_all_active_clean(v, eversion_t());

  modify_up_acting(1, 9);
  test_create_peering_state(9, 1);
  test_init(9);
  test_event_initialize(9);
  test_peering();

  ASSERT_EQ(get_listener(acting_primary)->last_state_entered,
            "Started/Primary/Active/Recovering");
  auto *primary = get_ps(acting_primary);
  const utime_t onset = primary->get_info().history.last_rebuild_active_start;
  ASSERT_GT(onset, primary->get_info().history.rebuild_span_reported);
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  // Recovering -> NotRecovering: the span pauses, onset stays pinned.
  auto evt = std::make_shared<PGPeeringEvent>(
    osdmap->get_epoch(),
    osdmap->get_epoch(),
    PeeringState::UnfoundRecovery());
  primary->handle_event(evt, get_ctx(acting_primary));
  ASSERT_EQ(get_listener(acting_primary)->last_state_entered,
            "Started/Primary/Active/NotRecovering");

  const utime_t reported = primary->get_info().history.rebuild_span_reported;
  ASSERT_GT(reported, onset);
  EXPECT_EQ(primary->get_info().history.last_rebuild_active_start, onset)
      << "a pause must not change the pinned onset";
  // Already shared, synchronously, by NotRecovering::NotRecovering().
  EXPECT_FALSE(primary->rebuild_stats_unshared);

  dispatch_all();

  for (auto osd : acting) {
    if (osd == acting_primary) continue;
    const auto &h = get_ps(osd)->get_info().history;
    EXPECT_EQ(h.rebuild_span_reported, reported)
        << "osd." << osd << " must learn the pause happened";
    EXPECT_EQ(h.last_rebuild_active_start, onset)
        << "osd." << osd << " must inherit the true onset, not a fresh one";
  }
}

// A snap that only one of two PGs has purged is not purged in the merged PG
TEST_F(PeeringStateTest, MergePurgedSnaps) {
  dout(0) << "== MergePurgedSnaps ==" << dendl;
  create_rep_pool(2);
  // osd.0 has the target, and the PG of osd.1 stands in for the source
  test_create_peering_state();
  test_init();
  get_ps(0)->adjust_purged_snaps([](auto &purged_snaps) {
    purged_snaps.insert(2, 3); // 2, 3, 4
    purged_snaps.insert(8, 1);
  });
  get_ps(1)->adjust_purged_snaps([](auto &purged_snaps) {
    purged_snaps.insert(3, 4); // 3, 4, 5, 6
  });

  std::map<spg_t, PeeringState *> sources{
    {spg_t(pg_t(1, pool_id)), get_ps(1)}};
  get_ps(0)->merge_from(sources, *get_ctx(0), 0, pg_merge_meta_t());

  interval_set<snapid_t> expected;
  expected.insert(3, 2);
  const auto &purged_snaps = get_ps(0)->get_info().purged_snaps;
  EXPECT_TRUE(purged_snaps == expected) << purged_snaps;
}

// ============================================================================
// Clock offsets between OSDs, which the read leases depend on
// ============================================================================

// An OSD that was marked down sends pings with up_from 0 until it is up again.
// It uses the replies, so they must not say that the clocks are the same.
TEST(HeartbeatStamps, ping_of_an_osd_that_is_not_up) {
  using namespace std::chrono_literals;
  // the clock of osd.1 is 1000s ahead, and each message takes 1s
  auto osd0 = ceph::make_ref<HeartbeatStamps>(1);
  auto osd1 = ceph::make_ref<HeartbeatStamps>(0);
  const auto ping = [&](epoch_t up_from, ceph::signedspan now) {
    std::optional<ceph::signedspan> delta_ub;
    osd0->sent_ping(5, &delta_ub);
    ceph::signedspan reply_delta_ub{};
    osd1->got_ping(up_from, now + 1001s, now, delta_ub, &reply_delta_ub);
    osd0->got_ping_reply(5, now + 2s, now + 1001s, reply_delta_ub);
  };
  const auto check = [&] {
    std::optional<ceph::signedspan> lb, ub;
    osd0->get_peer_clock_delta(&lb, &ub);
    ASSERT_TRUE(lb);
    ASSERT_TRUE(ub);
    EXPECT_TRUE(*lb <= 1000s);
    EXPECT_TRUE(*ub >= 1000s);
  };
  ping(10, 100s);
  check();
  ping(0, 106s);
  check();
}

// The clock of an OSD starts at 0 with each process. The first ping to a new
// one must not tell it an offset that was right for the one before: it would
// use this for a read lease, and keep the lease until the next interval.
TEST(HeartbeatStamps, peer_restarts) {
  using namespace std::chrono_literals;
  auto osd0 = ceph::make_ref<HeartbeatStamps>(1);
  std::optional<ceph::signedspan> delta_ub;
  osd0->sent_ping(5, &delta_ub);
  EXPECT_FALSE(delta_ub);
  // osd.1 was started 1000s before osd.0
  osd0->got_ping_reply(5, 102s, 1101s, 1001s);
  osd0->sent_ping(5, &delta_ub);
  ASSERT_TRUE(delta_ub);
  EXPECT_TRUE(*delta_ub == -999s);

  // It starts again at 200s
  delta_ub.reset();
  osd0->sent_ping(20, &delta_ub);
  EXPECT_FALSE(delta_ub);
  // an answer of the old process that was under way
  osd0->got_ping_reply(5, 206s, 1205s, 1001s);
  osd0->sent_ping(20, &delta_ub);
  EXPECT_FALSE(delta_ub);

  osd0->got_ping_reply(20, 208s, 7s, -199s);
  osd0->sent_ping(20, &delta_ub);
  ASSERT_TRUE(delta_ub);
  EXPECT_TRUE(*delta_ub == 201s);
  // a PG that is still at an older map does not matter
  osd0->peer_is_up(5);
  std::optional<ceph::signedspan> lb, ub;
  osd0->get_peer_clock_delta(&lb, &ub);
  ASSERT_TRUE(lb);
  ASSERT_TRUE(ub);
  EXPECT_TRUE(*lb == -201s);
  EXPECT_TRUE(*ub == -199s);
}

// A PG that takes in an OSD which has restarted must not work with the clock
// offset of the old process either: a replica gets the first lease of a new
// primary maybe before its first ping.
TEST_F(PeeringStateTest, peer_restarts_clock_offset) {
  using namespace std::chrono_literals;
  dout(0) << "== peer_restarts_clock_offset ==" << dendl;
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_peering();
  auto stamps = get_listener(0)->get_hb_stamps(1);
  stamps->got_ping_reply(stamps->up_from, 102s, 1101s, 1001s);
  std::optional<ceph::signedspan> lb, ub;
  stamps->get_peer_clock_delta(&lb, &ub);
  EXPECT_TRUE(lb);
  EXPECT_TRUE(ub);

  osd_down(1, 1);
  test_peering();
  osd_up(1, 1);
  // osd_up() leaves up_from alone, but the monitor sets it like this
  OSDMap::Incremental inc(osdmap->get_epoch() + 1);
  inc.fsid = osdmap->get_fsid();
  inc.new_up_client[1] = osdmap->get_addrs(1);
  inc.new_hb_back_up[1] = osdmap->get_hb_back_addrs(1);
  inc.new_hb_front_up[1] = osdmap->get_hb_front_addrs(1);
  apply_incremental(inc);
  test_peering();
  EXPECT_EQ(stamps->up_from, osdmap->get_up_from(1));
  stamps->get_peer_clock_delta(&lb, &ub);
  EXPECT_FALSE(lb);
  EXPECT_FALSE(ub);
}

// ============================================================================
// Main
// ============================================================================

int main(int argc, char **argv)
{
  std::map<std::string, std::string> defaults = {
    // our map is flat, so just try and split across OSDs, not hosts or whatever
    {"osd_crush_chooseleaf_type", "0"},
    // debug level 20 for OSD so we get full logs
    {"debug_osd", "20"},
    // reduce async recovery cost to 2 to make it easier to test async recovery
    {"osd_async_recovery_min_cost","2"},
  };
  std::vector<const char*> args(argv, argv + argc);
  auto cct = global_init(&defaults,
                         args,
                         CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_MON_CONFIG);
  common_init_finish(g_ceph_context);

  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
