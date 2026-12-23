// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "test/osd/ECPeeringTestFixture.h"
#include "test/osd/MockECRecPred.h"
#include "test/osd/MockECReadPred.h"
#include "crush/crush.h" // for CRUSH_ITEM_NONE

std::ostream& ECPeeringTestFixture::ShardDpp::gen_prefix(std::ostream& out) const {
  if (test_pg && test_pg->has_peering_state()) {
    PeeringState *ps = test_pg->get_peering_state();
    out << *ps;

    // Add missing stats like PG::operator<< does (mimics production code)
    out << " m=" << ps->get_num_missing();
    if (ps->is_primary()) {
      uint64_t unfound = ps->get_num_unfound();
      out << " u=" << unfound;
    }
    if (!ps->is_clean()) {
      out << " mbc=" << ps->get_missing_by_count();
    }

    out << " ";
  }
  return out;
}

IsPGRecoverablePredicate* ECPeeringTestFixture::get_is_recoverable_predicate() {
  return new MockECRecPred(k, m);
}

IsPGReadablePredicate* ECPeeringTestFixture::get_is_readable_predicate() {
  return new MockECReadPred(k, m);
}

ECPeeringTestFixture::ECPeeringTestFixture()
  : PGBackendTestFixture(PGBackendTestFixture::EC) {
}

void ECPeeringTestFixture::SetUp() {
  // Save the initial config state so we can restore it in TearDown()
  initial_config_values_ = g_ceph_context->_conf.get_config_values();

  PGBackendTestFixture::SetUp();

  // Install a pg_upmap so that shard N is always on OSD N.
  // Skipped when use_upmap() returns false (e.g. ECCrushTestFixture), which
  // lets CRUSH determine placement naturally.
  if (use_upmap()) {
    std::vector<int> initial_acting;
    for (int i = 0; i < get_instance_count(); ++i) {
      initial_acting.push_back(i);
    }
    OSDMap::Incremental inc(osdmap->get_epoch() + 1);
    inc.fsid = osdmap->get_fsid();
    inc.new_pg_upmap[pgid] =
      mempool::osdmap::vector<int32_t>(
        initial_acting.begin(),
        initial_acting.end());
    osdmap->apply_incremental(inc);
  }

  // NOTE: TestPGs and peering states are no longer created upfront here.
  // They will be created lazily in response to OSD map publication
  // via ensure_test_pg_exists() called from event_advance_map().
  
  // Override epoch getter to use peering listeners from OsdTestFixture.
  // Use the osd parameter to look up the TestPG, since EventLoop context
  // may not always be set when this is called (e.g. from MockPeeringListener
  // lambdas scheduled with a null TestPG context).
  messenger->set_epoch_getter([this](int osd) -> epoch_t {
    // Prefer the EventLoop context TestPG if available and on the right OSD
    TestPG* test_pg = EventLoop::get_current_test_pg();
    if (test_pg && test_pg->pg_whoami.osd == osd && test_pg->has_peering_state()) {
      return test_pg->get_peering_listener()->get_osdmap_epoch();
    }
    // Fall back to OSD fixture lookup: scan all PGs on this OSD
    auto* osd_fixture = get_osd_fixture(osd);
    if (osd_fixture) {
      for (auto& [spgid, pg] : osd_fixture->pgs) {
        if (pg && pg->has_peering_state()) {
          return pg->get_peering_listener()->get_osdmap_epoch();
        }
      }
    }
    // Fallback to test fixture's osdmap
    return osdmap->get_epoch();
  });
  
  // Set TestPG getter - MockMessenger extracts spg_t and calls this to look up TestPG
  messenger->set_test_pg_getter([this](int osd, spg_t spgid) -> TestPG* {
    return get_test_pg(osd, spgid);
  });

  // Register handlers for peering messages (MOSDPeeringOp)
  // All peering messages (Query, Notify, Info, Log) use the same handler pattern
  // since they all inherit from MOSDPeeringOp and use get_event()
  auto peering_handler = [this](int from_osd, int to_osd,
                                boost::intrusive_ptr<MOSDPeeringOp> op) -> bool {
    // Message is already correctly typed as MOSDPeeringOp.  The
    // intrusive_ptr keeps the message alive across this handler;
    // releasing happens automatically when `op` goes out of scope.
    ceph_assert(op);

    // Get the peering event from the message
    PGPeeringEventRef evt_ref(op->get_event());

    // Route to the correct PG shard using the spg_t from the message.
    spg_t key = op->get_spg();
    TestPG* dest_pg = get_test_pg(to_osd, key);
    ceph_assert(dest_pg != nullptr);
    PeeringCtx* ctx = dest_pg->get_peering_ctx();
    PeeringState* ps = dest_pg->get_peering_state();
    ps->handle_event(evt_ref, ctx);

    auto t = ctx->transaction.claim_and_reset();
    if (!t.empty()) {
      int r = queue_transaction_helper(dest_pg, std::move(t));
      ceph_assert(r >= 0);
    }
    return true;
  };
  
  // Register the same handler for all peering message types
  messenger->register_typed_handler<MOSDPeeringOp>(MSG_OSD_PG_QUERY2, peering_handler);
  messenger->register_typed_handler<MOSDPeeringOp>(MSG_OSD_PG_NOTIFY2, peering_handler);
  messenger->register_typed_handler<MOSDPeeringOp>(MSG_OSD_PG_INFO2, peering_handler);
  messenger->register_typed_handler<MOSDPeeringOp>(MSG_OSD_PG_LOG, peering_handler);
  messenger->register_typed_handler<MOSDPeeringOp>(MSG_OSD_PG_LEASE, peering_handler);
  messenger->register_typed_handler<MOSDPeeringOp>(MSG_OSD_PG_LEASE_ACK, peering_handler);
  messenger->register_typed_handler<MOSDPeeringOp>(MSG_OSD_RECOVERY_RESERVE, peering_handler);
  messenger->register_typed_handler<MOSDPeeringOp>(MSG_OSD_PG_TRIM, peering_handler);
  messenger->register_typed_handler<MOSDPeeringOp>(MSG_OSD_BACKFILL_RESERVE, peering_handler);

  // Register idle callback to check for buffered messages
  event_loop->register_idle_callback([this]() -> bool {
    bool found_messages = false;
    // Check all PeeringCtx objects for buffered messages
    for_each_peering_listener([&](int osd, TestPG* test_pg, MockPeeringListener* pl) {
      PeeringCtx* ctx = test_pg->get_peering_ctx();
      if (!ctx->message_map.empty()) {
        dispatch_buffered_messages(osd, ctx);
        found_messages = true;
      }
    });
    return found_messages;
  });

  // Allow derived fixtures to modify the OSDMap before the first peering
  // cycle runs (e.g. ECCrushTestFixture installs a proper CRUSH map here).
  pre_peering_hook();

  new_epoch_loop();
}

void ECPeeringTestFixture::TearDown() {
  // Restore the initial config state to undo any set_config() calls made during the test
  g_ceph_context->_conf.set_config_values(initial_config_values_);

  // OSD fixtures (which contain peering states, contexts, listeners, and dpps)
  // are cleared by the base class
  PGBackendTestFixture::TearDown();
}

void ECPeeringTestFixture::set_config(const std::string& option, const std::string& value) {
  g_ceph_context->_conf.set_val(option, value);
  g_ceph_context->_conf.apply_changes(nullptr);
}

void ECPeeringTestFixture::set_stall_recovery_reservations(bool v) {
  stall_recovery_reservations = v;
  for_each_peering_listener([&](int osd, TestPG* test_pg, MockPeeringListener* pl) {
    pl->inject_event_stall = v;
  });
}

void ECPeeringTestFixture::set_target_pg_log_entries(unsigned n) {
  for_each_peering_listener([&](int osd, TestPG* test_pg, MockPeeringListener* pl) {
    pl->target_pg_log_entries = n;
  });
}

eversion_t ECPeeringTestFixture::compute_submit_trim_to() {
  if (!enable_log_trimming) {
    return eversion_t(0, 0);
  }
  TestPG* primary = get_primary_test_pg();
  if (!primary || !primary->has_peering_state()) {
    return eversion_t(0, 0);
  }
  auto* ps = primary->get_peering_state();
  ps->update_trim_to();  // mirrors PrimaryLogPG pre-submit
  return ps->get_pg_trim_to();
}

eversion_t ECPeeringTestFixture::compute_submit_pg_committed_to() {
  if (!enable_log_trimming) {
    return eversion_t(0, 0);
  }
  TestPG* primary = get_primary_test_pg();
  if (!primary || !primary->has_peering_state()) {
    return eversion_t(0, 0);
  }
  return primary->get_peering_state()->get_pg_committed_to();
}

void ECPeeringTestFixture::on_primary_write_committed(const eversion_t& at_version) {
  commit_order.push_back(at_version);
  if (!enable_log_trimming) {
    return;
  }
  TestPG* primary = get_primary_test_pg();
  if (!primary || !primary->has_peering_state()) {
    return;
  }
  // mirrors PrimaryLogPG::repop_all_committed
  primary->get_peering_state()->complete_write(at_version, at_version);
}

// Find the TestPG for a given shard by spg_t(pgid, shard_id_t(shard)).
// This handles the case where the OSD is down (not in acting set):
// we search all OSD fixtures for a TestPG that owns the given shard.
TestPG* ECPeeringTestFixture::find_test_pg_for_shard(int shard) {
  // First try the fast path: look up via acting set.
  TestPG* test_pg = get_test_pg_by_shard(shard);
  if (test_pg) {
    return test_pg;
  }
  // Slow path: shard's OSD may be down (CRUSH_ITEM_NONE).  Search all
  // OSD fixtures for the spg_t that matches (pgid, shard_id_t(shard)).
  spg_t spg(pgid, shard_id_t(shard));
  for (auto& [osd, osd_fixture] : osd_fixtures) {
    if (osd_fixture->has_pg(spg)) {
      return osd_fixture->get_pg(spg);
    }
  }
  return nullptr;
}

PeeringState* ECPeeringTestFixture::get_peering_state(int shard) {
  TestPG* test_pg = find_test_pg_for_shard(shard);
  ceph_assert(test_pg != nullptr);
  return test_pg->get_peering_state();
}

PeeringCtx* ECPeeringTestFixture::get_peering_ctx(int shard) {
  TestPG* test_pg = find_test_pg_for_shard(shard);
  ceph_assert(test_pg != nullptr);
  return test_pg->get_peering_ctx();
}

MockPeeringListener* ECPeeringTestFixture::get_peering_listener(int shard) {
  TestPG* test_pg = find_test_pg_for_shard(shard);
  ceph_assert(test_pg != nullptr);
  return test_pg->get_peering_listener();
}

int ECPeeringTestFixture::get_primary_shard_from_osdmap() const {
  std::vector<int> acting_osds;
  int acting_primary = -1;
  osdmap->pg_to_acting_osds(this->pgid, &acting_osds, &acting_primary);
  return acting_primary;
}

MockPGBackendListener* ECPeeringTestFixture::get_primary_listener() {
  TestPG* test_pg = get_primary_test_pg();
  if (test_pg && test_pg->has_peering_state()) {
    MockPeeringListener* peering_listener = test_pg->get_peering_listener();
    if (peering_listener && peering_listener->backend_listener) {
      // Assert that the backend listener agrees it's primary
      ceph_assert(peering_listener->backend_listener->pgb_is_primary());
      return peering_listener->backend_listener.get();
    }
  }
  return nullptr;
}

PGBackend* ECPeeringTestFixture::get_primary_backend() {
  TestPG* test_pg = get_primary_test_pg();
  if (test_pg && test_pg->has_peering_state()) {
    MockPeeringListener* peering_listener = test_pg->get_peering_listener();
    if (peering_listener && peering_listener->backend_listener) {
      // Assert that the backend listener agrees it's primary
      ceph_assert(peering_listener->backend_listener->pgb_is_primary());

      // Return the backend from TestPG, which is connected to the event loop and message routers
      if (test_pg->has_backend()) {
        return test_pg->get_backend();
      }
    }
  }
  return nullptr;
}

void ECPeeringTestFixture::advance_map_impl()
{
  std::vector<int> up_osds, acting_osds;
  int up_primary = -1, acting_primary = -1;
  
  osdmap->pg_to_up_acting_osds(pgid, &up_osds, &up_primary, &acting_osds, &acting_primary);

  int osd = event_loop->get_current_executing_osd();

  for (size_t shard_pos = 0; shard_pos < up_osds.size(); ++shard_pos) {
    if (osd != up_osds.at(shard_pos)) {
      continue;
    }
    pg_shard_t pg_shard(osd, shard_id_t((int)shard_pos));
    
    // Ensure TestPG exists for this OSD/shard combination
    ensure_test_pg_exists(pg_shard);
  }

  auto osd_fixture = get_osd_fixture(osd);

  for (auto& [spgid, test_pg] : osd_fixture->pgs)
  {
    // Advance both the parent and, once split_pg() has created it, the
    // child PG.  split_pg() advances the child itself up to the split
    // epoch, but subsequent epochs (e.g. a later OSD failure) must still
    // reach the child through this path.
    if (spgid.pgid != pgid &&
        (child_pgid == pg_t() || spgid.pgid != child_pgid)) {
      continue;
    }

    TestPG* test_pg_ptr = test_pg.get();
    event_loop->schedule_peering_event(osd, test_pg_ptr, [this, test_pg_ptr]
    {
      std::vector<int> up_osds, acting_osds;
      int up_primary = -1, acting_primary = -1;

      osdmap->pg_to_up_acting_osds(test_pg_ptr->spgid.pgid, &up_osds, &up_primary,
        &acting_osds, &acting_primary);
      PeeringState* ps = get_peering_state();
      ps->advance_map(osdmap, ps->get_osdmap(),
        up_osds, up_primary, acting_osds, acting_primary, *get_peering_ctx());
    });
  }
}

void ECPeeringTestFixture::event_advance_map() {
  // First, ensure OSD fixtures exist for all UP OSDs in the OSDMap
  // This must be done BEFORE scheduling peering events
  std::set<int> all_osds;
  osdmap->get_all_osds(all_osds);

  for (int osd : all_osds) {
    ensure_osd_fixture_exists(osd);
  }

  // Now schedule advance_map events for all existing OSD fixtures
  for (auto& [osd, osd_fixture] : osd_fixtures) {
    event_loop->schedule_peering_event(osd, nullptr, [this]() {
      advance_map_impl();
    });
  }
  event_loop->run_until_idle();
}

void ECPeeringTestFixture::event_activate_map() {
  // Schedule activate_map events for each shard instead of running directly.
  // Activate both the parent and, once split_pg() has created it, the
  // child PG; see the matching comment in advance_map_impl().
  for_each_test_pg([&](int osd, TestPG* test_pg) {
    if (test_pg->spgid.pgid != pgid &&
        (child_pgid == pg_t() || test_pg->spgid.pgid != child_pgid)) {
      return;
    }
    event_loop->schedule_peering_event(osd, test_pg, [this]() {
      get_peering_state()->activate_map(*get_peering_ctx());
    });
  });
  event_loop->run_until_idle();
}

void ECPeeringTestFixture::dispatch_buffered_messages(int osd, PeeringCtx* ctx) {
  ceph_assert(messenger);
  ceph_assert(ctx);
  for (auto& [target_osd, msg_list] : ctx->message_map) {
    for (auto& msg : msg_list) {
      messenger->send_message(osd, target_osd, msg.get());
    }
    msg_list.clear();
  }
  ctx->message_map.clear();
}

bool ECPeeringTestFixture::all_shards_active() {
  // Get acting set from OSDMap
  std::vector<int> acting_osds;
  int acting_primary = -1;
  osdmap->pg_to_acting_osds(this->pgid, &acting_osds, &acting_primary);
  
  for (size_t shard_idx = 0; shard_idx < acting_osds.size(); ++shard_idx) {
    int osd = acting_osds[shard_idx];
    // Skip failed OSDs (marked as CRUSH_ITEM_NONE)
    if (osd == CRUSH_ITEM_NONE) {
      continue;
    }
    spg_t spg(this->pgid, shard_id_t(shard_idx));
    TestPG* test_pg = get_test_pg(osd, spg);
    if (!test_pg || !test_pg->get_peering_state()->is_active()) {
      return false;
    }
  }
  return true;
}

bool ECPeeringTestFixture::primary_is_clean() {
  // Get primary from OSDMap
  std::vector<int> acting_osds;
  int acting_primary = -1;
  osdmap->pg_to_acting_osds(this->pgid, &acting_osds, &acting_primary);
  
  if (acting_primary >= 0 && acting_primary != CRUSH_ITEM_NONE) {
    return get_primary_test_pg()->get_peering_state()->is_clean();
  }
  return false;
}

std::string ECPeeringTestFixture::get_state_name(int shard) {
  return get_test_pg_by_shard(shard)->get_peering_state()->get_current_state();
}

void ECPeeringTestFixture::suspend_osd(int osd) {
  if (event_loop) {
    event_loop->suspend_to_osd(osd);
  }
}

void ECPeeringTestFixture::unsuspend_osd(int osd) {
  if (event_loop) {
    event_loop->unsuspend_to_osd(osd);
  }
}

bool ECPeeringTestFixture::is_osd_suspended(int osd) {
  return event_loop && event_loop->is_to_osd_suspended(osd);
}

void ECPeeringTestFixture::suspend_primary_to_osd(int to_osd) {
  if (event_loop) {
    int primary = get_primary_shard_from_osdmap();
    if (primary >= 0) {
      event_loop->suspend_from_to_osd(primary, to_osd);
    }
  }
}

void ECPeeringTestFixture::unsuspend_primary_to_osd(int to_osd) {
  if (event_loop) {
    int primary = get_primary_shard_from_osdmap();
    if (primary >= 0) {
      event_loop->unsuspend_from_to_osd(primary, to_osd);
    }
  }
}

void ECPeeringTestFixture::inject_read_error_for_shard(const std::string& obj_name, int shard, int error_code)
{
  hobject_t hoid = make_test_object(obj_name);
  ghobject_t ghoid(hoid, ghobject_t::NO_GEN, shard_id_t(shard));

  OsdTestFixture* osd_fixture = get_osd_fixture(shard);
  ceph_assert(osd_fixture != nullptr && osd_fixture->store != nullptr);
  osd_fixture->store->inject_read_error(ghoid, error_code);
}

void ECPeeringTestFixture::log_error_entry(const std::string& obj_name)
{
  const eversion_t version = get_next_version();
  mempool::osd_pglog::list<pg_log_entry_t> entries;
  entries.emplace_back(pg_log_entry_t::ERROR, make_test_object(obj_name),
                       version, eversion_t(), 0, osd_reqid_t(), utime_t(),
                       -ENOENT);

  get_primary_backend()->call_write_ordered([this, entries, version] {
    TestPG* primary = get_primary_test_pg();
    PeeringState* ps = primary->get_peering_state();
    const int primary_osd = primary->pg_whoami.osd;
    const eversion_t trim_to = ps->get_pg_trim_to();
    const eversion_t pg_committed_to = ps->get_pg_committed_to();

    auto waiting_on = std::make_shared<std::set<pg_shard_t>>(
      ps->get_acting_recovery_backfill());
    auto committed = [this, version, waiting_on](pg_shard_t shard) {
      waiting_on->erase(shard);
      if (waiting_on->empty()) {
        on_primary_write_committed(version);
      }
    };

    for (const pg_shard_t shard : ps->get_acting_recovery_backfill()) {
      TestPG* pg = get_test_pg(shard.osd, spg_t(pgid, shard.shard));
      auto append = [=, this] {
        ObjectStore::Transaction t;
        if (pg == primary) {
          ps->merge_new_log_entries(entries, t, trim_to, pg_committed_to);
        } else {
          pg->get_peering_state()->append_log_entries_update_missing(
            entries, t, trim_to, pg_committed_to);
        }
        t.register_on_commit(new LambdaContext([=, this](int) {
          if (pg == primary) {
            committed(shard);
          } else {
            event_loop->schedule_osd_message(
              shard.osd, primary_osd, [=] { committed(shard); });
          }
        }));
        pg->get_backend_listener()->queue_transaction(std::move(t));
      };
      if (pg == primary) {
        event_loop->run_in_pg(primary_osd, primary, append);
      } else {
        event_loop->schedule_osd_message(
          primary_osd, shard.osd, [=, this] {
            event_loop->run_in_pg(shard.osd, pg, append);
          });
      }
    }
  });
}

PeeringState* ECPeeringTestFixture::get_child_peering_state(int shard) {
  spg_t key(child_pgid, shard_id_t(shard));
  TestPG* test_pg = get_test_pg(shard, key);
  ceph_assert(test_pg != nullptr);
  return test_pg->get_peering_state();
}

// The child's log/missing/info are populated by the subsequent
// PeeringState::split_into() call.
PeeringState* ECPeeringTestFixture::create_child_peering_state(int shard,
                                                               unsigned split_bits)
{
  spg_t child_spgid(child_pgid, shard_id_t(shard));
  pg_shard_t pg_whoami(shard, shard_id_t(shard));

  // Ensure OSD fixture exists for this shard
  ensure_osd_fixture_exists(shard);
  auto* osd_fixture = get_osd_fixture(shard);
  ceph_assert(osd_fixture != nullptr);

  // Create child ObjectStore collection at the post-split bit depth
  coll_t child_coll(child_spgid);
  auto child_ch = osd_fixture->store->create_new_collection(child_coll);
  {
    ObjectStore::Transaction t;
    // Create at the post-split bit depth; split_collection() asserts dest bits == split_bits.
    t.create_collection(child_coll, split_bits);
    osd_fixture->store->queue_transaction(child_ch, std::move(t));
  }

  // Create child TestPG
  TestPG* child_test_pg = osd_fixture->create_pg(child_spgid, pg_whoami);
  child_test_pg->coll = child_coll;
  child_test_pg->ch = child_ch;

  // Create ShardDpp for child
  child_test_pg->dpp = std::make_unique<ShardDpp>(g_ceph_context, this, child_test_pg);

  // Create backend listener for child
  auto child_bl = std::make_unique<MockPGBackendListener>(
    osdmap, pool_id, child_test_pg->dpp.get(), pg_whoami);
  child_bl->info.pgid = child_spgid;
  for (int j = 0; j < k + m; j++) {
    child_bl->shardset.insert(pg_shard_t(j, shard_id_t(j)));
    child_bl->acting_recovery_backfill_shard_id_set.insert(shard_id_t(j));
    pg_info_t shard_pg_info;
    shard_pg_info.pgid = spg_t(child_pgid, shard_id_t(j));
    child_bl->shard_info[pg_shard_t(j, shard_id_t(j))] = shard_pg_info;
    child_bl->shard_missing[pg_shard_t(j, shard_id_t(j))] = pg_missing_t();
  }
  child_bl->set_osd(this);
  child_bl->set_store(osd_fixture->store.get(), child_ch);
  child_bl->set_event_loop(event_loop.get());
  child_bl->set_messenger(messenger.get());
  child_bl->set_osd(this);

  // Create peering listener for child
  child_test_pg->peering_listener = std::make_unique<MockPeeringListener>(
    osdmap, pool_id, child_test_pg->dpp.get(), pg_whoami,
    std::move(child_bl),
    osd_fixture->store.get(), child_coll, child_ch);

  auto& pl = child_test_pg->peering_listener;
  pl->current_epoch = osdmap->get_epoch();
  pl->inject_event_stall = stall_recovery_reservations;
  pl->clear_object_contexts = [child_test_pg]() {
    child_test_pg->object_contexts.clear();
  };
  pl->set_messenger(messenger.get());
  pl->set_event_loop(event_loop.get());
  pl->backend_listener->set_messenger(messenger.get());
  pl->queue_transaction_callback =
    [this, child_test_pg](ObjectStore::Transaction&& t) -> int {
      return queue_transaction_helper(child_test_pg, std::move(t));
    };

  // Construct PeeringState and wire everything (common with ensure_test_pg_exists).
  create_peering_state_common(child_test_pg, child_spgid, pg_whoami);

  return child_test_pg->peering_state.get();
}

void ECPeeringTestFixture::ensure_osd_fixture_exists(int osd) {
  if (osd_fixtures.find(osd) != osd_fixtures.end()) {
    return;
  }

  // Create OsdTestFixture for this OSD (store + LRU only).
  // Collections are per-PG and created in ensure_test_pg_exists().
  auto osd_fixture = std::make_unique<OsdTestFixture>(osd);

  // Create a new store for this OSD
  osd_fixture->store = MockStore::create(g_ceph_context, osd);
  ceph_assert(osd_fixture->store);

  // Create extent cache LRU for this OSD
  osd_fixture->lru = std::make_unique<ECExtentCache::LRU>(1024 * 1024 * 100);

  osd_fixtures[osd] = std::move(osd_fixture);
}


// Shared tail of ensure_test_pg_exists() and create_child_peering_state():
// test_pg->peering_listener must already be set by the caller.  This method
// constructs the PeeringState, wires pl->ps, sets backend predicates, and
// stores the state, ctx, and ctx pointer into the TestPG.
void ECPeeringTestFixture::create_peering_state_common(
  TestPG* test_pg,
  spg_t spgid,
  pg_shard_t pg_whoami)
{
  auto& pl = test_pg->peering_listener;

  auto ps = std::make_unique<PeeringState>(
    g_ceph_context,
    pg_whoami,
    spgid,
    pl->backend_listener->pool,
    osdmap,
    PG_FEATURE_CLASSIC_ALL,
    test_pg->dpp.get(),
    pl.get());

  pl->ps = ps.get();

  ps->set_backend_predicates(
    get_is_readable_predicate(),
    get_is_recoverable_predicate());

  test_pg->peering_state = std::move(ps);
  pl->backend_listener->set_peering_state(test_pg->peering_state.get());
  test_pg->peering_ctx = std::make_unique<PeeringCtx>();
  // Wire pl->ctx so MockPeeringListener lambdas route deferred events to the
  // correct PG (parent vs. split child) when both coexist after split_pg().
  pl->ctx = test_pg->peering_ctx.get();
}

void ECPeeringTestFixture::ensure_test_pg_exists(pg_shard_t pg_whoami) {
  int osd = pg_whoami.osd;
  ceph_assert(osd_fixtures.find(osd) != osd_fixtures.end());

  auto* osd_fixture = get_osd_fixture(osd);
  ceph_assert(osd_fixture != nullptr);

  spg_t shard_spgid(pgid, pg_whoami.shard);

  if (osd_fixture->has_pg(shard_spgid)) {
    return;
  }

  // Create the TestPG and its per-PG ObjectStore collection.
  // The collection is keyed by spg_t (pgid + shard_id), so it belongs in
  // TestPG, not in OsdTestFixture.  CRUSH may place shard N on any OSD, so
  // shard_id != osd_id in general.
  TestPG* test_pg = osd_fixture->create_pg(shard_spgid, pg_whoami);
{
    coll_t shard_coll(shard_spgid);
    auto shard_ch = osd_fixture->store->create_new_collection(shard_coll);
    ObjectStore::Transaction ct;
    ct.create_collection(shard_coll, 0);
    int r = osd_fixture->store->queue_transaction(shard_ch, std::move(ct));
    ceph_assert(r == 0);
    test_pg->coll = shard_coll;
    test_pg->ch = shard_ch;
  }
  const pg_pool_t* pool_ptr = OSDMapTestHelpers::get_pool(osdmap, pool_id);
  ceph_assert(pool_ptr != nullptr);

  // Create the per-PG ShardDpp first so both the backend listener and the
  // peering listener log with the same (per-shard) prefix.
  test_pg->dpp = std::make_unique<ShardDpp>(g_ceph_context, this, test_pg);

  // Create backend listener using the TestPG's collection
  auto shard_listener = std::make_unique<MockPGBackendListener>(
    osdmap, pool_id, test_pg->dpp.get(), pg_whoami);

  shard_listener->info.pgid = shard_spgid;
  shard_listener->set_osd(this);
  shard_listener->set_store(osd_fixture->store.get(), test_pg->ch);
  shard_listener->set_event_loop(event_loop.get());
  shard_listener->set_messenger(messenger.get());
  shard_listener->set_osd(this);

  // Create EC backend using the TestPG's collection
  auto shard_ec_switch = std::make_unique<ECSwitch>(
    shard_listener.get(), test_pg->coll, test_pg->ch, osd_fixture->store.get(),
    g_ceph_context, ec_impl, stripe_unit * k, *osd_fixture->lru);

  // Store in TestPG
  test_pg->backend_listener = std::move(shard_listener);
  test_pg->backend = std::move(shard_ec_switch);

  // Construct MockPeeringListener, transferring ownership of the backend
  // listener from TestPG. The backend listener was created just above, in
  // this function.
  auto peering_listener = std::make_unique<MockPeeringListener>(
    osdmap, pool_id, test_pg->dpp.get(), pg_whoami,
    std::move(test_pg->backend_listener),
    osd_fixture->store.get(), test_pg->coll, test_pg->ch);

  peering_listener->current_epoch = osdmap->get_epoch();
  peering_listener->set_messenger(messenger.get());
  peering_listener->set_event_loop(event_loop.get());
  peering_listener->backend_listener->set_messenger(messenger.get());
  peering_listener->pg_backend = test_pg->backend.get();
  peering_listener->clear_object_contexts = [test_pg]() {
    test_pg->object_contexts.clear();
  };

  peering_listener->queue_transaction_callback =
    [this, test_pg](ObjectStore::Transaction&& t) -> int {
      return queue_transaction_helper(test_pg, std::move(t));
    };

  // Wire the peering listener and construct PeeringState (common with
  // create_child_peering_state).
  test_pg->peering_listener = std::move(peering_listener);
  create_peering_state_common(test_pg, shard_spgid, pg_whoami);

  init_peering(test_pg);

  // Schedule Initialize event for this newly created TestPG
  auto evt = std::make_shared<PGPeeringEvent>(
    osdmap->get_epoch(),
    osdmap->get_epoch(),
    PeeringState::Initialize());

  event_loop->schedule_peering_event(osd, test_pg, [test_pg, evt]() {
    test_pg->get_peering_state()->handle_event(evt, test_pg->get_peering_ctx());
  });

}

pg_t ECPeeringTestFixture::split_pg()
{
  // This harness supports exactly one 1->2 PG split.  The child PG identity
  // is stored in child_pgid and can only be set once; a second call would
  // silently overwrite it and orphan all existing child state.  A single
  // 1→2 split is sufficient to reproduce all known split-related bugs;
  // assert the pool is still at pg_num 1 to catch misuse.
  {
    const pg_pool_t* p = osdmap->get_pg_pool(pool_id);
    ceph_assert(p != nullptr);
    ceph_assert(p->get_pg_num() == 1 && "split_pg() supports only a single 1->2 split");
  }

  const unsigned new_pg_num = 2;
  const unsigned split_bits = pgid.get_split_bits(new_pg_num);
  child_pgid = pg_t(1, pool_id);  // seed 1 = child of seed 0 for pg_num 1 -> 2

  // Read the parent's current acting set from the osdmap so the new epoch
  // preserves whatever acting set the test built before the split (e.g. after
  // an OSD failure).  The child inherits the same set; a caller that needs a
  // different child up-map can advance the epoch after the split.
  std::vector<int> up_osds;
  {
    std::vector<int> acting_osds;
    int up_primary = -1, acting_primary = -1;
    osdmap->pg_to_up_acting_osds(pgid, &up_osds, &up_primary,
                                 &acting_osds, &acting_primary);
  }

  // 1. Bump pg_num to 2 and add upmaps for both parent and child.
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  {
    OSDMap::Incremental inc(new_osdmap->get_epoch() + 1);
    inc.fsid = new_osdmap->get_fsid();
    const pg_pool_t* cur = new_osdmap->get_pg_pool(pool_id);
    ceph_assert(cur != nullptr);
    pg_pool_t updated = *cur;
    updated.set_pg_num(new_pg_num);
    updated.set_pgp_num(new_pg_num);
    inc.new_pools[pool_id] = updated;
    inc.new_pg_upmap[pgid] =
      mempool::osdmap::vector<int32_t>(up_osds.begin(), up_osds.end());
    inc.new_pg_upmap[child_pgid] =
      mempool::osdmap::vector<int32_t>(up_osds.begin(), up_osds.end());
    new_osdmap->apply_incremental(inc);
  }

  // Advance each parent shard to the new osdmap so split_into() can resolve
  // child_pgid.  Use a throwaway PeeringCtx to discard the new-interval
  // peering queries — we must not re-peer the parent.
  osdmap = new_osdmap;
  for_each_test_pg([&](int osd, TestPG* test_pg) {
    if (test_pg->spgid.pgid != pgid) return;  // only advance parent shards
    if (!test_pg->has_peering_state()) return;
    test_pg->get_peering_listener()->current_epoch = osdmap->get_epoch();
  });
  {
    std::vector<int> acting_osds;
    int up_primary = -1, acting_primary = -1;
    osdmap->pg_to_up_acting_osds(pgid, &up_osds, &up_primary,
                                 &acting_osds, &acting_primary);
    for (int shard = 0; shard < get_instance_count(); shard++) {
      PeeringState* ps = get_peering_state(shard);
      OSDMapRef lastmap = ps->get_osdmap();
      PeeringCtx throwaway;
      ps->advance_map(osdmap, lastmap, up_osds, up_primary, acting_osds,
                      acting_primary, throwaway);
      (void)throwaway.transaction.claim_and_reset();
    }
  }

  // 2. Split each shard: create the child state, run production split_into(),
  //    then split the ObjectStore collection.
  for (int shard = 0; shard < get_instance_count(); shard++) {
    create_child_peering_state(shard, split_bits);
    auto* parent_ps = get_peering_state(shard);
    parent_ps->split_into(child_pgid, get_child_peering_state(shard), split_bits);

    // Split the ObjectStore collection
    auto* osd_fixture = get_osd_fixture(shard);
    ceph_assert(osd_fixture != nullptr);
    spg_t parent_spgid(pgid, shard_id_t(shard));
    TestPG* parent_test_pg = get_test_pg(shard, parent_spgid);
    ceph_assert(parent_test_pg != nullptr);
    ObjectStore::Transaction t;
    spg_t child_spgid(child_pgid, shard_id_t(shard));
    TestPG* child_test_pg = get_test_pg(shard, child_spgid);
    ceph_assert(child_test_pg != nullptr);
    t.split_collection(parent_test_pg->coll, split_bits, child_pgid.ps(),
                       child_test_pg->coll);
    osd_fixture->store->queue_transaction(parent_test_pg->ch, std::move(t));
  }

  // 3. Peer the child PG: advance_map/activate_map cycles, applying up_thru and
  //    pg_temp as the monitor would.  The child primary requests pg_temp for EC
  //    primaryfirst ordering and stalls in WaitActingChange without it.
  for (int shard = 0; shard < get_instance_count(); shard++) {
    auto evt = std::make_shared<PGPeeringEvent>(
      osdmap->get_epoch(), osdmap->get_epoch(), PeeringState::Initialize());
    spg_t child_spgid(child_pgid, shard_id_t(shard));
    TestPG* child_test_pg = get_test_pg(shard, child_spgid);
    ceph_assert(child_test_pg != nullptr);
    child_test_pg->get_peering_state()->handle_event(
      evt, child_test_pg->get_peering_ctx());
  }
  event_loop->run_until_idle();

  // Returns true if any up_thru or pg_temp was applied (more cycles needed).
  // Delegates to apply_new_epoch() which shares the implementation with new_epoch().
  auto child_apply_new_epoch = [this]() -> bool {
    return apply_new_epoch(child_pgid, /*if_required=*/true);
  };

  int max_cycles = 10;
  bool more = true;
  while (more && --max_cycles) {
    for (int shard = 0; shard < get_instance_count(); shard++) {
      PeeringState* ps = get_child_peering_state(shard);
      OSDMapRef lastmap = ps->get_osdmap();
      if (lastmap->get_epoch() == osdmap->get_epoch()) {
        continue;
      }
      std::vector<int> c_up_osds, c_acting_osds;
      int c_up_primary = -1, c_acting_primary = -1;
      osdmap->pg_to_up_acting_osds(child_pgid, &c_up_osds, &c_up_primary,
                                   &c_acting_osds, &c_acting_primary);
      spg_t child_spgid(child_pgid, shard_id_t(shard));
      TestPG* child_test_pg = get_test_pg(shard, child_spgid);
      ceph_assert(child_test_pg != nullptr);
      ps->advance_map(osdmap, lastmap, c_up_osds, c_up_primary, c_acting_osds,
                      c_acting_primary, *child_test_pg->get_peering_ctx());
    }
    event_loop->run_until_idle();
    for (int shard = 0; shard < get_instance_count(); shard++) {
      spg_t child_spgid(child_pgid, shard_id_t(shard));
      TestPG* child_test_pg = get_test_pg(shard, child_spgid);
      ceph_assert(child_test_pg != nullptr);
      get_child_peering_state(shard)->activate_map(*child_test_pg->get_peering_ctx());
    }
    event_loop->run_until_idle();

    more = child_apply_new_epoch();
  }

  return child_pgid;
}

void ECPeeringTestFixture::init_peering(TestPG *test_pg)
{
  pg_history_t history;
  history.same_interval_since = osdmap->get_epoch();
  history.epoch_pool_created = osdmap->get_epoch();
  history.last_epoch_clean = osdmap->get_epoch();
  history.epoch_created = osdmap->get_epoch();
  PastIntervals past_intervals;

  // Get primary from OSDMap using base class pgid member
  std::vector<int> up_osds, acting_osds;
  int up_primary = -1, acting_primary = -1;
  osdmap->pg_to_up_acting_osds(this->pgid, &up_osds, &up_primary, &acting_osds, &acting_primary);
  ObjectStore::Transaction t;
  test_pg->get_peering_state()->init(
    (test_pg->pg_whoami.osd == acting_primary) ? 0 : 1,  // role
    up_osds,
    up_primary,
    acting_osds,
    acting_primary,
    history,
    past_intervals,
    t);

  queue_transaction_helper(test_pg, std::move(t));
}

void ECPeeringTestFixture::update_osdmap_with_peering(
  std::shared_ptr<OSDMap> new_osdmap)
{
  OSDMapRef old_osdmap = osdmap;
  osdmap = new_osdmap;

  for_each_test_pg([&](int osd, TestPG* test_pg) {
    if (test_pg->has_peering_state()) {
      test_pg->get_peering_listener()->current_epoch = osdmap->get_epoch();
    }
    // Mirror PGBackendTestFixture::update_osdmap(): keep each backend
    // listener's osdmap and pool snapshot current. Without this,
    // pgb_get_osdmap()/pgb_get_osdmap_epoch() and get_pool() would keep
    // returning the SetUp-time map/pool forever on the peering path.
    if (test_pg->has_backend()) {
      MockPGBackendListener* bl = test_pg->get_backend_listener();
      if (bl) {
        bl->osdmap = new_osdmap;
        bl->pool.update(new_osdmap);
      }
    }
  });

  new_epoch_loop();
}

void ECPeeringTestFixture::new_epoch_loop() {
  int max = 10;
  do {
    ceph_assert(--max);
    new_osdmap_hook();
    event_advance_map();
    event_activate_map();
  } while (new_epoch(true));
}

bool ECPeeringTestFixture::new_epoch(bool if_required)
{
  return apply_new_epoch(this->pgid, if_required);
}

bool ECPeeringTestFixture::apply_new_epoch(pg_t which_pg, bool if_required)
{
  bool did_work = false;
  epoch_t e = osdmap->get_epoch();
  OSDMap::Incremental pending_inc(e + 1);
  pending_inc.fsid = osdmap->get_fsid();

  std::vector<int> acting_osds;
  int acting_primary = -1;
  osdmap->pg_to_acting_osds(which_pg, &acting_osds, &acting_primary);

  int s = 0;
  for (int osd : acting_osds) {
    shard_id_t shard(s++);
    // Skip failed OSDs (marked as CRUSH_ITEM_NONE)
    if (osd == CRUSH_ITEM_NONE) {
      continue;
    }
    spg_t spg(which_pg, shard_id_t(shard));
    // TestPG may not exist yet for OSDs that were just added to the acting
    // set but haven't been initialized by event_advance_map() yet.
    TestPG* test_pg = get_test_pg(osd, spg);
    if (!test_pg || !test_pg->has_peering_state()) {
      continue;
    }
    if (test_pg->get_peering_state()->get_need_up_thru()) {
      pending_inc.new_up_thru[osd] = e;
      did_work = true;
    }
  }

  if (acting_primary >= 0 && acting_primary != CRUSH_ITEM_NONE) {
    TestPG* test_pg = get_primary_test_pg(which_pg);
    if (test_pg && test_pg->has_peering_state()) {
      MockPeeringListener* listener = test_pg->get_peering_listener();
      if (listener->pg_temp_wanted && monitor_pg_temp) {
        // OSDMonitor::preprocess_pgtemp()
        const bool has_pgtemp = osdmap->has_pgtemp(which_pg);
        if (listener->next_acting.empty() ?
            !has_pgtemp :
            has_pgtemp && listener->next_acting == acting_osds) {
          listener->pg_temp_wanted = false;
        }
      }
      if (listener->pg_temp_wanted) {
        std::vector<int> up_osds;
        int up_primary = -1;
        osdmap->pg_to_up_acting_osds(which_pg, &up_osds, &up_primary, nullptr, nullptr);

        std::vector<int> acting_temp = listener->next_acting;
        if (acting_temp.empty() && !monitor_pg_temp) {
          acting_temp = up_osds;
        }

        // For EC pools with optimizations, transform to primaryfirst order before
        // storing in pg_temp.  This matches what the real monitor does and what
        // _get_temp_osds() expects when it calls pgtemp_undo_primaryfirst().
        const pg_pool_t* pool = osdmap->get_pg_pool(which_pg.pool());
        if (pool && pool->allows_ecoptimizations()) {
          acting_temp = osdmap->pgtemp_primaryfirst(*pool, acting_temp);
        }

        pending_inc.new_pg_temp[which_pg] =
        mempool::osdmap::vector<int32_t>(acting_temp.begin(), acting_temp.end());

        if (monitor_pg_temp) {
          // OSDMonitor::prepare_pgtemp() and encode_pending()
          if (osdmap->get_up_thru(acting_primary) < e) {
            pending_inc.new_up_thru[acting_primary] = e;
          }
          OSDMap next;
          next.deepish_copy_from(*osdmap);
          next.apply_incremental(pending_inc);
          OSDMap::clean_temps(g_ceph_context, *osdmap, next, &pending_inc);
        }

        listener->pg_temp_wanted = false;
        did_work = true;
      }
    }
  }

  if (!did_work && if_required) {
    return false;
  }

  osdmap->apply_incremental(pending_inc);

  for_each_peering_listener([&](int osd, TestPG* test_pg, MockPeeringListener* pl) {
    pl->current_epoch = osdmap->get_epoch();
  });

  return true;
}

int ECPeeringTestFixture::queue_transaction_helper(TestPG* test_pg, ObjectStore::Transaction&& t)
{
  if (t.empty()) {
    return 0;
  }

  ceph_assert(test_pg != nullptr && test_pg->ch);
  OsdTestFixture* osd_fixture = get_osd_fixture(test_pg->pg_whoami.osd);
  ceph_assert(osd_fixture != nullptr && osd_fixture->store);

  // The collection is in TestPG, not OsdTestFixture.  The ch passed to
  // queue_transaction is used only as a sequencer key in MemStore; the actual
  // collection for each op comes from the transaction data itself.  Use this
  // TestPG's own ch, not some other PG's, so that after a split each child
  // is sequenced against its own collection rather than a sibling's.
  return osd_fixture->store->queue_transaction(test_pg->ch, std::move(t));
}

void ECPeeringTestFixture::mark_osd_down(int osd_id)
{
  // Create new OSDMap with the OSD marked as down
  // This emulates what the real monitor does: just mark the OSD down,
  // do NOT set pg_temp. Peering will detect the change and request pg_temp.
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  OSDMapTestHelpers::mark_osd_down(new_osdmap, osd_id);
  
  update_osdmap_with_peering(new_osdmap);
}

void ECPeeringTestFixture::mark_osd_up(int osd_id)
{
  // Create new OSDMap with the OSD marked as up using OSDMapTestHelpers
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  OSDMapTestHelpers::mark_osd_up(new_osdmap, osd_id);
  
  update_osdmap_with_peering(new_osdmap);
}

void ECPeeringTestFixture::mark_osds_down(const std::vector<int>& osd_ids)
{
  // Create new OSDMap with all OSDs marked as down using OSDMapTestHelpers
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  OSDMapTestHelpers::mark_osds_down(new_osdmap, osd_ids);
  
  update_osdmap_with_peering(new_osdmap);
}

void ECPeeringTestFixture::set_pool_min_size(unsigned new_min_size)
{
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  OSDMapTestHelpers::set_pool_min_size(new_osdmap, pool_id, new_min_size);

  update_osdmap_with_peering(new_osdmap);
}

void ECPeeringTestFixture::enter_degraded_stretch_mode(int surviving_zone)
{
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  OSDMapTestHelpers::set_degraded_stretch_mode(*new_osdmap, surviving_zone);

  update_osdmap_with_peering(new_osdmap);
}

void ECPeeringTestFixture::enter_recovery_stretch_mode()
{
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  OSDMapTestHelpers::set_recovery_stretch_mode(*new_osdmap);

  update_osdmap_with_peering(new_osdmap);
}

void ECPeeringTestFixture::enter_healthy_stretch_mode()
{
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  OSDMapTestHelpers::set_healthy_stretch_mode(*new_osdmap);

  update_osdmap_with_peering(new_osdmap);
}

void ECPeeringTestFixture::advance_epoch()
{
  auto new_osdmap = std::make_shared<OSDMap>();
  new_osdmap->deepish_copy_from(*osdmap);
  OSDMapTestHelpers::advance_epoch(new_osdmap);
  
  update_osdmap_with_peering(new_osdmap);
}

void ECPeeringTestFixture::run_recovery(
  const std::string& obj_name,
  bool recover_primary,
  const std::string& expected_data)
{
  // Delegate to the parallel version with a single object
  run_parallel_recovery(
    {obj_name},
    recover_primary,
    {expected_data});
}

// Helper function that performs the actual recovery logic
// Must be called within event loop context on the primary OSD
void ECPeeringTestFixture::do_run_parallel_recovery_impl(
  const std::vector<std::string>& obj_names,
  bool recover_primary,
  const std::vector<std::string>& expected_data,
  int primary_shard)
{
  auto primary_ps = get_primary_test_pg()->get_peering_state();

  std::cout << "\n=== Starting Parallel Recovery for " << obj_names.size()
            << " objects (recover_primary=" << recover_primary << ") ===" << std::endl;

  // Step 1: Verify all objects are in the missing set and prepare recovery
  std::vector<hobject_t> hoids;
  std::vector<ObjectContextRef> obcs;
  std::vector<pg_missing_item> missing_items;

  for (size_t i = 0; i < obj_names.size(); ++i) {
    hobject_t hoid = make_test_object(obj_names[i]);
    hoids.push_back(hoid);

    pg_missing_item missing_item;

    if (recover_primary) {
      // Recovering to primary - check the primary's own missing set
      const pg_missing_t& primary_missing = primary_ps->get_pg_log().get_missing();
      ASSERT_TRUE(primary_missing.have_missing())
        << "Primary should have missing objects";

      ASSERT_TRUE(primary_missing.is_missing(hoid, &missing_item))
        << "Object " << obj_names[i] << " should be in primary's missing set";

      std::cout << "  Object " << obj_names[i] << " is in primary's missing set" << std::endl;
      obcs.push_back(ObjectContextRef());
    } else {
      // Recovering to peers - verify consistency between peer_missing_map and actual peer missing sets
      const auto& peer_missing_map = primary_ps->get_peer_missing();

      std::cout << "  Verifying missing set consistency for object " << obj_names[i] << std::endl;
      std::cout << "    peer_missing_map has " << peer_missing_map.size() << " entries" << std::endl;

      // For each peer in peer_missing_map, verify it matches the peer's actual missing set
      bool found_missing_peer = false;
      for (const auto& [peer_shard, peer_missing_from_map] : peer_missing_map) {
        std::cout << "    Checking peer " << peer_shard << std::endl;

        // Get the actual missing set from the peer's PeeringState
        auto peer_ps = get_test_pg(peer_shard)->get_peering_state();
        const pg_missing_t& peer_actual_missing = peer_ps->get_pg_log().get_missing();

        // Check if this object is in the peer_missing_map for this peer
        pg_missing_item map_missing_item;
        bool in_map = peer_missing_from_map.is_missing(hoid, &map_missing_item);

        // Check if this object is in the peer's actual missing set
        pg_missing_item actual_missing_item;
        bool in_actual = peer_actual_missing.is_missing(hoid, &actual_missing_item);

        // They should match
        ASSERT_EQ(in_map, in_actual)
          << "Mismatch for object " << obj_names[i] << " on peer " << peer_shard
          << ": in peer_missing_map=" << in_map << ", in actual missing=" << in_actual;

        if (in_map && in_actual) {
          ASSERT_EQ(map_missing_item, actual_missing_item)
            << "Missing item mismatch for object " << obj_names[i] << " on peer " << peer_shard;
          std::cout << "      ✓ Object " << obj_names[i] << " missing set consistent for peer " << peer_shard << std::endl;

          // Use the first matching peer's missing_item for recovery. (Not
          // "missing_items.size() == i": that compares against the *count*
          // pushed so far, which never changes within this inner loop, so it
          // was true on every matching peer and ended up using the *last*
          // match instead of the first.)
          if (!found_missing_peer) {
            missing_item = map_missing_item;
            found_missing_peer = true;
          }
        }
      }
      ASSERT_TRUE(found_missing_peer)
        << "Object " << obj_names[i] << " should be missing on at least one peer";

      // Get OBC for this object
      ObjectContextRef obc = get_object_context(hoid, false);
      ASSERT_TRUE(obc) << "Failed to load OBC from disk for " << obj_names[i];
      ASSERT_FALSE(obc->attr_cache.empty())
        << "OBC attr_cache must be populated for recovery of " << obj_names[i];
      obcs.push_back(obc);
    }

    missing_items.push_back(missing_item);
  }

  // Reset recovery callback tracker before starting recovery, so the
  // verification below (Step 5) reflects only this call's recoveries.
  auto* primary_listener = get_primary_listener();
  primary_listener->recovery_tracker.reset();

  // Step 2: Open a single recovery operation handle
  std::cout << "\n  Opening single recovery operation for all objects..." << std::endl;
  PGBackend::RecoveryHandle *h = get_primary_backend()->open_recovery_op();

  // Step 3: Queue ALL objects for recovery in this single operation
  // This is the key difference - all objects share the same recovery operation
  std::cout << "  Queuing all " << obj_names.size() << " objects for parallel recovery..." << std::endl;
  for (size_t i = 0; i < obj_names.size(); ++i) {
    std::cout << "    Queuing object " << obj_names[i] << " (hoid: " << hoids[i] << ")" << std::endl;
    int r = get_primary_backend()->recover_object(
      hoids[i],
      missing_items[i].need,
      ObjectContextRef(),
      obcs[i],
      h);
    ASSERT_EQ(0, r) << "recover_object should successfully queue " << obj_names[i];
  }

  // Step 4: Run the recovery operation ONCE for all objects
  // This processes all queued recoveries together in a single operation
  std::cout << "\n  Running single recovery operation for all queued objects..." << std::endl;
  get_primary_backend()->run_recovery_op(h, 10);  // priority = 10

  // Recovery callback/data verification (the old step 5) is done by the
  // caller (run_parallel_recovery()) after event_loop->run_until_idle() has
  // fully drained the queue, not here: read_object() internally calls
  // run_until_idle() itself, and calling that reentrantly while still inside
  // an event being processed by the outer run_until_idle() call (this
  // function runs inside a scheduled TRANSACTION event) can interleave with
  // still-in-flight recovery messages and duplicate an EC read tid.
}

// Helper to check recovery completion and queue appropriate events
// This mimics what PrimaryLogPG::start_recovery_ops() does when recovery completes
void ECPeeringTestFixture::check_recovery_completion_impl(int osd_id)
{
  // Find the parent PG (pgid, not child_pgid) for this OSD.
  // After a split an OSD hosts both the parent and child PGs; we must look up
  // the parent by iterating the acting set to find this OSD's shard position.
  TestPG* test_pg = nullptr;
  {
    std::vector<int> acting_osds;
    int acting_primary = -1;
    osdmap->pg_to_acting_osds(this->pgid, &acting_osds, &acting_primary);
    for (size_t shard_idx = 0; shard_idx < acting_osds.size(); ++shard_idx) {
      if (acting_osds[shard_idx] == osd_id) {
        spg_t spg(this->pgid, shard_id_t(shard_idx));
        test_pg = get_test_pg(osd_id, spg);
        break;
      }
    }
  }
  if (!test_pg) {
    return;
  }

  auto ps = test_pg->get_peering_state();
  if (!ps) {
    return;
  }

  // Check if we're in recovering state and recovery is complete
  if (ps->state_test(PG_STATE_RECOVERING) && !ps->needs_recovery()) {
    std::cout << "  OSD " << osd_id << ": Recovery complete, queuing completion event..." << std::endl;

    // Clear recovering state (mimics PrimaryLogPG.cc:13619)
    ps->state_clear(PG_STATE_RECOVERING);
    ps->state_clear(PG_STATE_FORCED_RECOVERY);

    // Check if backfill is needed
    if (ps->needs_backfill()) {
      std::cout << "  OSD " << osd_id << ": Queuing RequestBackfill event" << std::endl;
      PGPeeringEventRef evt = std::make_shared<PGPeeringEvent>(
        ps->get_osdmap_epoch(),
        ps->get_osdmap_epoch(),
        PeeringState::RequestBackfill());
      event_loop->schedule_peering_event(osd_id, test_pg, [evt, test_pg]() {
        test_pg->get_peering_state()->handle_event(evt, test_pg->get_peering_ctx());
      });
    } else {
      std::cout << "  OSD " << osd_id << ": Queuing AllReplicasRecovered event" << std::endl;
      ps->state_clear(PG_STATE_FORCED_BACKFILL);
      PGPeeringEventRef evt = std::make_shared<PGPeeringEvent>(
        ps->get_osdmap_epoch(),
        ps->get_osdmap_epoch(),
        PeeringState::AllReplicasRecovered());
      event_loop->schedule_peering_event(osd_id, test_pg, [evt, test_pg]() {
        test_pg->get_peering_state()->handle_event(evt, test_pg->get_peering_ctx());
      });
    }
  }
}

// Public interface that schedules the recovery on the primary OSD
void ECPeeringTestFixture::run_parallel_recovery(
  const std::vector<std::string>& obj_names,
  bool recover_primary,
  const std::vector<std::string>& expected_data)
{
  ++run_recovery_call_count;

  // Verify we have matching sizes
  ASSERT_EQ(obj_names.size(), expected_data.size())
    << "obj_names and expected_data must have the same size";

  // Get the actual primary from the OSDMap
  int primary_shard = get_primary_shard_from_osdmap();
  if (primary_shard < 0 || primary_shard == CRUSH_ITEM_NONE) {
    // No valid primary, cannot run recovery
    return;
  }
  
  // Schedule the recovery operation on the primary OSD.  schedule_transaction()
  // captures the current EventLoop TestPG context at call time; called from
  // plain test scope (outside any event) that context is whatever a previous
  // event happened to leave behind, so establish it explicitly via
  // run_in_pg() rather than relying on that.
  {
    TestPG* primary_test_pg = get_primary_test_pg();
    ceph_assert(primary_test_pg != nullptr);
    event_loop->run_in_pg(primary_shard, primary_test_pg, [&] {
      event_loop->schedule_transaction(primary_shard, [this, obj_names, recover_primary, expected_data, primary_shard]() {
        do_run_parallel_recovery_impl(obj_names, recover_primary, expected_data, primary_shard);
      });
    });
  }
  event_loop->run_until_idle();

  // Verify recovery callbacks and the recovered data for each object, now
  // that the queue is fully drained. (Not done inside
  // do_run_parallel_recovery_impl(): read_object() calls run_until_idle()
  // itself, and that function runs inside a scheduled TRANSACTION event
  // being processed by the run_until_idle() call just above, so calling it
  // reentrantly there can interleave with still-in-flight recovery messages
  // and duplicate an EC read tid. See review item C4/E1 — this restores the
  // verification the old pre-branch run_parallel_recovery_and_verify_callbacks()
  // did, which was dropped when this function split off of it.)
  {
    auto* primary_listener = get_primary_listener();
    for (size_t i = 0; i < obj_names.size(); ++i) {
      hobject_t hoid = make_test_object(obj_names[i]);
      bool callback_found = false;
      if (recover_primary) {
        for (const auto& obj : primary_listener->recovery_tracker.on_local_recover_objects) {
          if (obj == hoid) {
            callback_found = true;
            break;
          }
        }
        EXPECT_TRUE(callback_found)
          << "on_local_recover should be called for " << obj_names[i];
      } else {
        for (const auto& [peer, obj] : primary_listener->recovery_tracker.on_peer_recover_objects) {
          if (obj == hoid) {
            callback_found = true;
            break;
          }
        }
        EXPECT_TRUE(callback_found)
          << "on_peer_recover should be called for " << obj_names[i];
      }

      if (!expected_data[i].empty()) {
        bufferlist read_bl;
        int r = read_object(obj_names[i], 0, expected_data[i].length(), read_bl,
                             expected_data[i].length());
        EXPECT_EQ(r, (int)expected_data[i].length())
          << "Should read full object " << obj_names[i];
        if (r == (int)expected_data[i].length()) {
          std::string read_data(read_bl.c_str(), read_bl.length());
          EXPECT_EQ(read_data, expected_data[i])
            << "Recovered data should match for " << obj_names[i];
        }
      }
    }

    EXPECT_EQ((int)obj_names.size(), primary_listener->recovery_tracker.on_global_recover_calls)
      << "on_global_recover should be called once for each object";
  }

  // After recovery completes, check each OSD to see if recovery is done
  // and queue appropriate completion events (AllReplicasRecovered, RequestBackfill, etc.)
  // This mimics what PrimaryLogPG::start_recovery_ops() does when it detects completion
  std::vector<int> acting_osds;
  int acting_primary = -1;
  osdmap->pg_to_acting_osds(this->pgid, &acting_osds, &acting_primary);

  for (int osd : acting_osds) {
    if (osd == CRUSH_ITEM_NONE) {
      continue;
    }
    spg_t spgid;
    TestPG* test_pg = get_spg_for_osd(osd, &spgid) ? get_test_pg(osd, spgid) : nullptr;
    if (!test_pg) {
      continue;
    }
    event_loop->run_in_pg(osd, test_pg, [&] {
      event_loop->schedule_transaction(osd, [this, osd]() {
        check_recovery_completion_impl(osd);
      });
    });
  }
  event_loop->run_until_idle();
}
