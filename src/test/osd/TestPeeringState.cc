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
  // Helpers for read lease tests
  // ============================================================================

  // Helper - take an OSD down in a replicated pool. Unlike osd_down() the
  // OSD is removed from the up and acting sets rather than being replaced
  // with CRUSH_ITEM_NONE, and the next OSD becomes primary
  void rep_osd_down(int osd)
  {
    dout(0) << "= osd." << osd << " set down+out =" << dendl;
    up.erase(remove(up.begin(), up.end(), osd), up.end());
    acting = up;
    up_acting.erase(remove(up_acting.begin(), up_acting.end(), osd), up_acting.end());
    up_primary = acting_primary = up.front();
    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    pending_inc.pending_osd_state_set(osd, CEPH_OSD_UP); // XORed
    pending_inc.new_weight[osd] = CEPH_OSD_OUT;
    apply_incremental(pending_inc);
  }

  // Helper - restart a down OSD in a replicated pool as a new incarnation
  // that becomes the primary. The OSD's up_from in the OSDMap changes, and
  // it loses all its in-memory state (PeeringState, listener and so on)
  // including its monotonic clock, which restarts from zero (the new
  // listener's mnow)
  void rep_osd_restart_as_primary(int osd)
  {
    dout(0) << "= osd." << osd << " restarted, set up+in =" << dendl;
    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    pending_inc.fsid = osdmap->get_fsid();
    entity_addrvec_t addrs;
    addrs.v.push_back(entity_addr_t());
    addrs.v[0].nonce = 1000 + osd; // new incarnation, new nonce
    pending_inc.new_up_client[osd] = addrs;
    pending_inc.new_up_cluster[osd] = addrs;
    pending_inc.new_hb_back_up[osd] = addrs;
    pending_inc.new_hb_front_up[osd] = addrs;
    pending_inc.new_weight[osd] = CEPH_OSD_IN;
    apply_incremental(pending_inc);
    up.insert(up.begin(), osd);
    acting = up;
    up_acting.push_back(osd);
    up_primary = acting_primary = osd;

    // The old incarnation's in-memory state is gone
    osd_peeringstate.erase(osd);
    osd_peeringctx.erase(osd);
    listeners.erase(osd);
    dpp.erase(osd);
    create_peering_state(osd, osd);
  }

  // Helper - restart a down OSD in a replicated pool as a new incarnation
  // that becomes a replica.
  void rep_osd_restart_as_replica(int osd)
  {
    dout(0) << "= osd." << osd << " restarted, set up+in as replica =" << dendl;
    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    pending_inc.fsid = osdmap->get_fsid();
    entity_addrvec_t addrs;
    addrs.v.push_back(entity_addr_t());
    addrs.v[0].nonce = 1000 + osd; // new incarnation, new nonce
    pending_inc.new_up_client[osd] = addrs;
    pending_inc.new_up_cluster[osd] = addrs;
    pending_inc.new_hb_back_up[osd] = addrs;
    pending_inc.new_hb_front_up[osd] = addrs;
    pending_inc.new_weight[osd] = CEPH_OSD_IN;
    apply_incremental(pending_inc);
    up.push_back(osd);
    acting = up;
    up_acting.push_back(osd);

    // The old incarnation's in-memory state is gone
    osd_peeringstate.erase(osd);
    osd_peeringctx.erase(osd);
    listeners.erase(osd);
    dpp.erase(osd);
    create_peering_state(osd, osd);
  }

  // Helper - emulate OSD::handle_osd_ping() on osd 'osd' when it receives a
  // heartbeat ping from osd 'from', whose monotonic clock reads 'from_mnow'.
  // This records the clock delta in the HeartbeatStamps for 'from', which
  // (as in OSDService) are shared by all the PGs on the OSD, and which
  // outlive any individual incarnation of 'from'
  void test_hb_ping(int osd, int from, ceph::signedspan from_mnow)
  {
    dout(0) << "= test_hb_ping osd." << osd << " <- osd." << from
            << " from_mnow=" << from_mnow << " =" << dendl;
    std::optional<ceph::signedspan> delta_ub;
    get_listener(from)->get_hb_stamps(osd)->sent_ping(
      osdmap->get_up_from(osd),
      &delta_ub);
    ceph::signedspan sender_delta_ub;
    get_listener(osd)->get_hb_stamps(from)->got_ping(
      osdmap->get_up_from(from),
      get_listener(osd)->mnow,
      from_mnow,
      delta_ub,
      &sender_delta_ub);
  }

  // Scenario for read lease tests - restart of the primary of a 3 OSD
  // replicated PG, when the replicas have been running for a long time
  //
  // osd.1 and osd.2 have been up for an hour and have heartbeat stamps for
  // osd.0 which was also up for an hour. osd.0 goes down, and an hour
  // later it is restarted, so its monotonic clock is now far behind that of
  // the replicas. osd.0 becomes primary again and activates the PG, sending
  // a lease to the replicas which is based on osd.0's clock. The replicas
  // must convert this to their own clock (OSDService::get_mnow()) using the
  // HeartbeatStamps for osd.0.
  //
  // Finally osd.0 is taken down again. osd.1 starts a new interval, and
  // takes into account any lease it granted to the old primary when
  // it sets prior_readable_until_ub.
  //
  // ping_after_restart - if true osd.1 and osd.2 receive a heartbeat ping
  //                      from the new incarnation of osd.0 before it
  //                      activates the PG
  // Returns the values needed to check osd.1's prior_readable_until_ub at
  // the start of the new interval
  struct LeaseScenario {
    ceph::signedspan replica_mnow;  // replica's clock when lease was received
    ceph::signedspan lease_interval; // lease interval in the lease from osd.0
    ceph::signedspan primary_mnow_at_ping;     // osd.0's clock for hb ping
    ceph::signedspan primary_mnow_at_activate; // osd.0's clock for activate
    ceph::signedspan prior_readable_until_ub; // osd.1's prior_readable_until_ub
  };

  LeaseScenario run_primary_restart_lease_scenario(bool ping_after_restart)
  {
    using namespace std::chrono_literals;
    LeaseScenario s;
    s.primary_mnow_at_ping = 1s;
    s.primary_mnow_at_activate = 5s;
    const ceph::signedspan uptime = 3600s;
    s.replica_mnow = uptime + 60s;

    create_rep_pool(3);
    test_create_peering_state();
    for (int osd : up_acting) {
      get_listener(osd)->mnow = uptime;
    }
    test_init();
    test_event_initialize();
    // The replicas have heartbeat stamps for the original osd.0. As their
    // clocks all started together the clock delta is zero
    test_hb_ping(1, 0, uptime);
    test_hb_ping(2, 0, uptime);
    test_peering();
    EXPECT_TRUE(get_ps(0)->is_primary());
    EXPECT_TRUE(get_ps(0)->is_active());
    EXPECT_TRUE(get_ps(1)->is_active());
    EXPECT_TRUE(get_ps(2)->is_active());

    // osd.0 goes down, osd.1 becomes primary. The OSDs that stay up
    // keep running
    rep_osd_down(0);
    test_peering();
    EXPECT_TRUE(get_ps(1)->is_primary());
    EXPECT_TRUE(get_ps(1)->is_active());
    for (int osd : up_acting) {
      get_listener(osd)->mnow = s.replica_mnow;
    }

    // osd.0 restarts, so its clock starts again from zero
    rep_osd_restart_as_primary(0);
    get_listener(0)->mnow = s.primary_mnow_at_ping;
    test_init(0);
    test_event_initialize(0);
    if (ping_after_restart) {
      test_hb_ping(1, 0, s.primary_mnow_at_ping);
      test_hb_ping(2, 0, s.primary_mnow_at_ping);
    }
    // Activate the PG, osd.0 sends its lease to the replicas
    get_listener(0)->mnow = s.primary_mnow_at_activate;
    test_peering();
    EXPECT_TRUE(get_ps(0)->is_primary());
    EXPECT_TRUE(get_ps(0)->is_active());
    EXPECT_FALSE(get_ps(1)->is_primary());
    EXPECT_TRUE(get_ps(1)->is_active());
    EXPECT_FALSE(get_ps(2)->is_primary());
    EXPECT_TRUE(get_ps(2)->is_active());
    s.lease_interval = get_ps(0)->get_lease().interval;
    EXPECT_GT(s.lease_interval, ceph::signedspan::zero());

    // osd.0 goes down again, osd.1 starts a new interval as primary
    rep_osd_down(0);
    test_event_advance_map();
    s.prior_readable_until_ub = get_ps(1)->get_prior_readable_until_ub();
    return s;
  }

  // Scenario for read lease tests - restart of a replica of a 3 OSD
  // replicated PG, when the primary has been running for a long time
  //
  // osd.0, osd.1 and osd.2 have been up for an hour and have heartbeat stamps
  // for each other. osd.1 goes down, and an hour later it is restarted, so
  // its monotonic clock is now far behind that of the primary. osd.1 becomes
  // a replica again. osd.0 sends a lease to osd.1. osd.1 must not compute an
  // inflated readable_until that exceeds readable_until_ub even if osd.0 had
  // old stamps for osd.1.
  struct ReplicaLeaseScenario {
    ceph::signedspan replica_mnow;
    ceph::signedspan lease_interval;
    ceph::signedspan readable_until;
    ceph::signedspan prior_readable_until_ub;
  };

  ReplicaLeaseScenario run_replica_restart_lease_scenario()
  {
    using namespace std::chrono_literals;
    ReplicaLeaseScenario s;
    const ceph::signedspan uptime = 3600s;
    const ceph::signedspan primary_mnow = uptime + 60s;
    s.replica_mnow = 1s;

    create_rep_pool(3);
    test_create_peering_state();
    for (int osd : up_acting) {
      get_listener(osd)->mnow = uptime;
    }
    test_init();
    test_event_initialize();
    // Exchanging heartbeat pings so all OSDs have stamps for each other
    test_hb_ping(1, 0, uptime);
    test_hb_ping(2, 0, uptime);
    test_peering();
    EXPECT_TRUE(get_ps(0)->is_primary());
    EXPECT_TRUE(get_ps(0)->is_active());
    EXPECT_TRUE(get_ps(1)->is_active());
    EXPECT_TRUE(get_ps(2)->is_active());

    // osd.1 (replica) goes down while primary osd.0 stays up
    rep_osd_down(1);
    test_peering();
    EXPECT_TRUE(get_ps(0)->is_primary());
    EXPECT_TRUE(get_ps(0)->is_active());
    get_listener(0)->mnow = primary_mnow;
    get_listener(2)->mnow = primary_mnow;

    // osd.1 restarts as replica with clock reset to 1s
    rep_osd_restart_as_replica(1);
    get_listener(1)->mnow = s.replica_mnow;
    test_init(1);
    test_event_initialize(1);

    // Primary osd.0 pings restarted replica osd.1
    test_hb_ping(1, 0, primary_mnow);

    test_peering();
    EXPECT_TRUE(get_ps(0)->is_primary());
    EXPECT_TRUE(get_ps(0)->is_active());
    EXPECT_FALSE(get_ps(1)->is_primary());
    EXPECT_TRUE(get_ps(1)->is_active());

    s.lease_interval = get_ps(0)->get_lease().interval;
    s.readable_until = get_ps(1)->get_readable_until();

    // Take primary down to inspect prior_readable_until_ub on osd.1
    rep_osd_down(0);
    test_event_advance_map();
    s.prior_readable_until_ub = get_ps(1)->get_prior_readable_until_ub();
    return s;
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

  // Helper - mark an OSD dead as of the next epoch, optionally also taking
  // it down+out and removing it from the up/acting set of a replicated pool
  void rep_osd_dead(int osd, bool also_down)
  {
    dout(0) << "= osd." << osd << " dead" << (also_down ? "+down+out" : "")
            << " =" << dendl;
    OSDMap::Incremental pending_inc(osdmap->get_epoch() + 1);
    osd_xinfo_t xi;
    xi.features = CEPH_FEATURES_ALL;
    xi.dead_epoch = pending_inc.epoch;
    pending_inc.new_xinfo[osd] = xi;
    if (also_down) {
      pending_inc.pending_osd_state_set(osd, CEPH_OSD_UP); // XORed
      pending_inc.new_weight[osd] = CEPH_OSD_OUT;
      std::erase(up, osd);
      std::erase(acting, osd);
      std::erase(up_acting, osd);
      up_primary = up[0];
      acting_primary = acting[0];
    }
    apply_incremental(pending_inc);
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

// A new OSD created from a survivor's history must keep the prior
// interval's read lease bound, otherwise merging its history back into
// the survivor wipes the survivor's bound and PG_STATE_WAIT is skipped.
// https://tracker.ceph.com/issues/84827
TEST_F(PeeringStateTest, InitPreservesPriorReadableUntilUb) {
  dout(0) << "== InitPreservesPriorReadableUntilUb ==" << dendl;
  const auto pruub = ceph::make_timespan(16);

  pg_history_t survivor_history;
  survivor_history.same_interval_since = osdmap->get_epoch();
  survivor_history.epoch_pool_created = osdmap->get_epoch();
  survivor_history.epoch_created = osdmap->get_epoch();
  survivor_history.last_interval_started = 2;
  survivor_history.prior_readable_until_ub = pruub;

  test_create_peering_state(acting[0]);
  PastIntervals past_intervals;
  ObjectStore::Transaction t;
  get_ps(acting[0])->init(
    0, up, up_primary, acting, acting_primary,
    survivor_history, past_intervals, t);

  auto mnow = get_listener(acting[0])->get_mnow();
  EXPECT_EQ(get_ps(acting[0])->get_prior_readable_until_ub(), mnow + pruub);
  EXPECT_EQ(get_ps(acting[0])->get_info().history.prior_readable_until_ub,
            pruub);

  // The survivor must not have its bound wiped by the new OSD's history
  pg_history_t merged = survivor_history;
  merged.merge(get_ps(acting[0])->get_info().history);
  EXPECT_EQ(merged.prior_readable_until_ub, pruub);
}

// Same as above, but for a PG loaded from disk: the persisted history's
// prior read lease bound must survive the first interval change.
// https://tracker.ceph.com/issues/84827
TEST_F(PeeringStateTest, InitFromDiskPreservesPriorReadableUntilUb) {
  dout(0) << "== InitFromDiskPreservesPriorReadableUntilUb ==" << dendl;
  const auto pruub = ceph::make_timespan(16);

  test_create_peering_state(acting[0]);
  pg_info_t info;
  info.pgid = spg_t(pg_t(0, pool_id), shard_id_t(0));
  info.history.same_interval_since = osdmap->get_epoch() - 1;
  info.history.epoch_pool_created = osdmap->get_epoch();
  info.history.epoch_created = osdmap->get_epoch();
  info.history.last_interval_started = 2;
  info.history.prior_readable_until_ub = pruub;
  PastIntervals past_intervals;
  get_ps(acting[0])->init_from_disk_state(
    std::move(info),
    std::move(past_intervals),
    [](PGLog &log) { return 0; });

  auto mnow = get_listener(acting[0])->get_mnow();
  EXPECT_EQ(get_ps(acting[0])->get_prior_readable_until_ub(), mnow + pruub);

  // The first interval change must not wipe the restored bound
  test_event_initialize(acting[0]);
  test_event_advance_map(acting[0]);
  EXPECT_TRUE(get_listener(acting[0])->new_interval_called);
  EXPECT_EQ(get_ps(acting[0])->get_prior_readable_until_ub(), mnow + pruub);
  EXPECT_EQ(get_ps(acting[0])->get_info().history.prior_readable_until_ub,
            pruub);
}

// The lease bound of the interval a PG was active in is RAM only, so a PG
// loaded from disk that has previously been active must assume a prior
// primary may still hold a lease; a PG that was never active need not.
// https://tracker.ceph.com/issues/84828
TEST_F(PeeringStateTest, InitFromDiskAssumesPriorLeaseIfPreviouslyActive) {
  dout(0) << "== InitFromDiskAssumesPriorLeaseIfPreviouslyActive ==" << dendl;

  for (bool was_active : {false, true}) {
    int osd = acting[was_active ? 1 : 0];
    test_create_peering_state(osd);
    pg_info_t info;
    info.pgid = spg_t(pg_t(0, pool_id), shard_id_t(0));
    info.history.same_interval_since = osdmap->get_epoch() - 1;
    info.history.epoch_pool_created = osdmap->get_epoch();
    info.history.epoch_created = osdmap->get_epoch();
    if (was_active) {
      // prior_readable_until_ub is left at zero, as persisted while active
      info.history.last_interval_started = 2;
    }
    PastIntervals past_intervals;
    get_ps(osd)->init_from_disk_state(
      std::move(info),
      std::move(past_intervals),
      [](PGLog &log) { return 0; });

    auto mnow = get_listener(osd)->get_mnow();
    auto interval =
      get_ps(osd)->get_pgpool().get_readable_interval(g_ceph_context->_conf);
    ASSERT_GT(interval, ceph::timespan::zero());
    ceph::signedspan expected = was_active ?
      mnow + std::chrono::duration_cast<ceph::signedspan>(interval) :
      ceph::signedspan::zero();
    EXPECT_EQ(get_ps(osd)->get_prior_readable_until_ub(), expected);

    // The first interval change must not wipe the bound
    test_event_initialize(osd);
    test_event_advance_map(osd);
    EXPECT_EQ(get_ps(osd)->get_prior_readable_until_ub(), expected);
    EXPECT_EQ(get_ps(osd)->get_info().history.prior_readable_until_ub,
              was_active ? interval : ceph::timespan::zero());
  }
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

// Multi-OSD test of peering for fix for https://tracker.ceph.com/issues/84829
// Scenario: replicated pool [0,1,2] is active, so the replicas hold a lease
// bound from osd.0.  osd.0 goes down and dead, osd.1 becomes primary and runs
// GetInfo.  Pruning the dead osd.0 from prior_readable_down_osds must not
// clear prior_readable_until_ub until we activate - another prior OSD that
// has not replied yet could still turn out to be down but not dead.
TEST_F(PeeringStateTest, Issue84829DeadOsdAtGetInfo) {
  dout(0) << "== Issue84829DeadOsdAtGetInfo ==" << dendl;
  create_rep_pool();
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_peering();
  verify_all_active_clean();

  // osd.0 is down and dead, osd.1 is the new primary, start peering but
  // don't let any peering messages be delivered
  rep_osd_dead(0, true);
  test_event_advance_map();
  test_event_activate_map();
  EXPECT_NE(get_ps(1)->get_prior_readable_until_ub(), ceph::signedspan::zero());

  // Finish peering, the bound is cleared on activation as no prior OSD is
  // down, so there is nothing to wait for
  test_peering();
  EXPECT_TRUE(get_ps(1)->is_active());
  EXPECT_EQ(get_ps(1)->get_prior_readable_until_ub(), ceph::signedspan::zero());
  EXPECT_FALSE(get_ps(1)->state_test(PG_STATE_WAIT));
}

// As above, but osd.0 only becomes dead in a map that arrives while osd.1 is
// still in GetInfo
TEST_F(PeeringStateTest, Issue84829DeadOsdAtAdvMapInPeering) {
  dout(0) << "== Issue84829DeadOsdAtAdvMapInPeering ==" << dendl;
  create_rep_pool();
  test_create_peering_state();
  test_init();
  test_event_initialize();
  test_peering();
  verify_all_active_clean();

  // osd.0 is down but not dead, osd.1 is the new primary, start peering but
  // don't let any peering messages be delivered
  rep_osd_down(0);
  test_event_advance_map();
  test_event_activate_map();
  EXPECT_NE(get_ps(1)->get_prior_readable_until_ub(), ceph::signedspan::zero());

  // osd.0 becomes dead while osd.1 is still waiting for replies
  rep_osd_dead(0, false);
  test_event_advance_map();
  EXPECT_NE(get_ps(1)->get_prior_readable_until_ub(), ceph::signedspan::zero());

  // Finish peering, the bound is cleared on activation
  test_peering();
  EXPECT_TRUE(get_ps(1)->is_active());
  EXPECT_EQ(get_ps(1)->get_prior_readable_until_ub(), ceph::signedspan::zero());
  EXPECT_FALSE(get_ps(1)->state_test(PG_STATE_WAIT));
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

// ============================================================================
// Tests of read leases and HeartbeatStamps when the primary is restarted
// ============================================================================

// A replica has HeartbeatStamps for the primary that were recorded before the
// primary restarted. The primary's monotonic clock restarted from zero, so
// the recorded delta between the clocks is meaningless. When the new
// incarnation of the primary activates the PG before sending any heartbeat
// ping the replica must not use the stale delta to convert the primary's
// lease to its own clock. The primary's readable_until_ub would be converted
// to a time in the past, and the replica would not report the lease it had
// granted when it started a new interval, so a new primary could start
// serving reads before the old primary's lease had expired.
TEST_F(PeeringStateTest, ReadLeaseStaleHeartbeatStampsAfterPrimaryRestart) {
  dout(0) << "== ReadLeaseStaleHeartbeatStampsAfterPrimaryRestart ==" << dendl;
  auto s = run_primary_restart_lease_scenario(false);
  // With no valid clock delta the replica falls back to assuming the lease
  // runs for a full interval from its own clock
  EXPECT_GT(s.prior_readable_until_ub, s.replica_mnow);
  EXPECT_EQ(s.prior_readable_until_ub, s.replica_mnow + s.lease_interval);
}

// If the replica has received a heartbeat ping from the new incarnation of
// the primary then its HeartbeatStamps are valid and must be used to convert
// the primary's lease to the replica's clock
TEST_F(PeeringStateTest, ReadLeaseHeartbeatStampsAfterPrimaryRestart) {
  dout(0) << "== ReadLeaseHeartbeatStampsAfterPrimaryRestart ==" << dendl;
  auto s = run_primary_restart_lease_scenario(true);
  // The ping gave a lower bound on (primary clock - replica clock)
  ceph::signedspan delta_lb = s.primary_mnow_at_ping - s.replica_mnow;
  // The lease was sent with the primary's clock later than the ping
  ceph::signedspan lease_ub = s.primary_mnow_at_activate + s.lease_interval;
  EXPECT_EQ(s.prior_readable_until_ub, lease_ub - delta_lb);
  EXPECT_GT(s.prior_readable_until_ub, s.replica_mnow);
}

// A primary has HeartbeatStamps for a replica that were recorded before the
// replica restarted. The replica's monotonic clock restarted from zero. When
// the primary sends a heartbeat ping to the restarted replica, it must not
// send a stale delta_ub (and the replica must reject inverted bounds).
// The replica must not inflate readable_until past readable_until_ub.
TEST_F(PeeringStateTest, ReadLeaseStaleHeartbeatStampsAfterReplicaRestart) {
  dout(0) << "== ReadLeaseStaleHeartbeatStampsAfterReplicaRestart ==" << dendl;
  auto s = run_replica_restart_lease_scenario();
  EXPECT_LE(s.readable_until, s.prior_readable_until_ub);
  EXPECT_LE(s.readable_until, s.replica_mnow + s.lease_interval);
  EXPECT_EQ(s.prior_readable_until_ub, s.replica_mnow + s.lease_interval);
}

// When got_ping receives inverted bounds (delta_ub < peer_clock_delta_lb),
// it discards the invalid delta_ub.
TEST_F(PeeringStateTest, HeartbeatStampsRejectInvertedBounds) {
  dout(0) << "== HeartbeatStampsRejectInvertedBounds ==" << dendl;
  using namespace std::chrono_literals;
  create_rep_pool(3);
  test_create_peering_state();
  test_init();
  test_event_initialize();

  auto stamps = get_listener(1)->get_hb_stamps(0);
  ceph::signedspan sender_delta_ub;
  // Send ping with delta_ub = 0s, but peer_send_stamp = 1000s and now = 1s,
  // so lb = 999s > delta_ub (0s).
  stamps->got_ping(1, 1s, 1000s, 0s, &sender_delta_ub);

  std::optional<ceph::signedspan> lb, ub;
  stamps->get_peer_clock_delta(1, &lb, &ub);
  EXPECT_EQ(lb, 999s);
  EXPECT_EQ(ub, std::nullopt);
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
