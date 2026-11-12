// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/osd/pg_map.h"
#include "crimson/common/log.h"
#include "crimson/osd/pg.h"
#include "common/Formatter.h"

SET_SUBSYS(osd);

using std::make_pair;

namespace crimson::osd {

seastar::future<> PGShardMapping::dump_store_shards(Formatter *f) const {
  f->dump_int("this shard id", seastar::this_shard_id());
  f->dump_int("osd shard nums", seastar::this_smp_shard_count());
  f->dump_int("store_shard_nums", store_shard_nums);
  f->dump_int("num_mapped_pgs", pg_to_core.size());
  f->dump_int("num_uncounted_pgs", uncounted_pgs.size());

  for (const auto &i : core_to_num_pgs) {
    f->open_object_section("core_pgs");
    f->dump_int("core", i.first);
    f->dump_int("num_pgs", i.second);
    if (auto p = core_to_num_primaries.find(i.first);
        p != core_to_num_primaries.end()) {
      f->dump_int("num_primary_pgs", p->second);
    }
    f->close_section();
  }

  if (seastar::this_smp_shard_count() < store_shard_nums) {
    for (auto i = core_shard_to_num_pgs.begin();
         i != core_shard_to_num_pgs.end(); ++i) {
      f->open_object_section("core_store");
      f->dump_int("core", i->first);
      for (auto j = i->second.begin();
           j != i->second.end(); ++j) {
        f->open_object_section("store");
        f->dump_int("store_index", j->first);
        f->dump_int("num_pgs", j->second);
        f->close_section();
      }
      f->close_section();
    }
  }
  if(seastar::this_smp_shard_count() > store_shard_nums) {
    for (auto i = core_alien_to_num_pgs.begin();
         i != core_alien_to_num_pgs.end(); ++i) {
      f->open_object_section("core_alien");
      f->dump_int("core", i->first);
      for (auto j = i->second.begin();
           j != i->second.end(); ++j) {
        f->open_object_section("alien_core");
        f->dump_int("alien_core_id", j->first);
        f->dump_int("num_pgs", j->second);
        f->close_section();
      }
      f->close_section();
    }
  }
  f->open_array_section("pg_mappings");
  for (const auto &[pgid, placement] : pg_to_core) {
    f->open_object_section("pg_mapping");
    f->dump_stream("pgid") << pgid;
    f->dump_int("core", placement.first);
    f->dump_int("store_index", placement.second);
    f->close_section();
  }
  f->close_section();
  return seastar::now();
}

seastar::future<std::pair<core_id_t, store_index_t>> PGShardMapping::get_or_create_pg_mapping(
  spg_t pgid,
  core_id_t core_expected,
  store_index_t store_index,
  bool is_primary)
{
  LOG_PREFIX(PGShardMapping::get_or_create_pg_mapping);
  auto find_iter = pg_to_core.find(pgid);
  if (find_iter != pg_to_core.end()) {
    auto core_found = find_iter->second.first;
    assert(core_found != NULL_CORE);
    if (core_expected != NULL_CORE && core_expected != core_found) {
      ERROR("the mapping is inconsistent for pg {}: core {}, expected {}",
            pgid, core_found, core_expected);
      ceph_abort_msg("The pg mapping is inconsistent!");
    }
    return seastar::make_ready_future<std::pair<core_id_t, store_index_t>>(find_iter->second);
  } else {
    DEBUG("calling primary to add mapping for pg {} to the expected core {}",
          pgid, core_expected);
    return container().invoke_on(
        0, [pgid, core_expected, store_index, is_primary, FNAME,
            this](auto &primary_mapping) {
      auto core_to_update = core_expected;
      auto shard_index_update = store_index;
      auto find_iter = primary_mapping.pg_to_core.find(pgid);
      if (find_iter != primary_mapping.pg_to_core.end()) {
        // this pgid was already mapped within primary_mapping, assert that the
        // mapping is consistent and avoid emplacing once again.
        auto core_found = find_iter->second.first;
        auto store_index_found = find_iter->second.second;
        if (core_expected != NULL_CORE) {
          assert(store_index != NULL_STORE_INDEX);
          if (core_expected != core_found || store_index != store_index_found) {
            ERROR("the mapping is inconsistent for pg {} (primary): core {}, expected {}",
                  pgid, core_found, core_expected);
            ceph_abort_msg("The pg mapping is inconsistent!");
          }
          // core_expected == core_found
          DEBUG("mapping pg {} to core {} (primary): already mapped and expected shard_index {}",
                pgid, core_to_update, shard_index_update);
        } else { // core_expected == NULL_CORE
          assert(store_index == NULL_STORE_INDEX);
          core_to_update = core_found;
          shard_index_update = store_index_found;
          DEBUG("mapping pg {} to core {} (primary): already mapped",
                pgid, core_to_update);
        }
        // proceed to broadcast core_to_update
      } else { // find_iter == primary_mapping.pg_to_core.end()
        // this pgid isn't mapped within primary_mapping,
        // add the mapping and ajust core_to_num_pgs
        ceph_assert_always(primary_mapping.core_to_num_pgs.size() > 0);
        std::map<core_id_t, unsigned>::iterator count_iter;
        std::map<core_id_t, std::map<unsigned, unsigned>>::iterator core_shard_iter;
        std::map<unsigned, unsigned>::iterator shard_iter;
        if (core_expected == NULL_CORE && is_primary) {
          assert(store_index == NULL_STORE_INDEX);
          const auto &num_pgs = primary_mapping.core_to_num_pgs;
          auto pgs_on = [&num_pgs](core_id_t core) {
            auto iter = num_pgs.find(core);
            return iter == num_pgs.end() ? 0u : iter->second;
          };
          auto prim_iter = std::min_element(
            primary_mapping.core_to_num_primaries.begin(),
            primary_mapping.core_to_num_primaries.end(),
            [&pgs_on](const auto &left, const auto &right) {
              return std::make_pair(left.second, pgs_on(left.first)) <
                     std::make_pair(right.second, pgs_on(right.first));
            }
          );
          ceph_assert_always(
            prim_iter != primary_mapping.core_to_num_primaries.end());
          core_to_update = prim_iter->first;
          count_iter = primary_mapping.core_to_num_pgs.find(core_to_update);
        } else if (core_expected == NULL_CORE) {
          assert(store_index == NULL_STORE_INDEX);
          count_iter = std::min_element(
            primary_mapping.core_to_num_pgs.begin(),
            primary_mapping.core_to_num_pgs.end(),
            [](const auto &left, const auto &right) {
              return left.second < right.second;
            }
          );
          core_to_update = count_iter->first;
        } else { // core_expected != NULL_CORE
          count_iter = primary_mapping.core_to_num_pgs.find(core_to_update);
        }
        ceph_assert_always(primary_mapping.core_to_num_pgs.end() != count_iter);
        ++(count_iter->second);

        if(crimson::common::get_conf<bool>("seastore_require_partition_count_match_reactor_count")) {
          shard_index_update = 0;
        } else {
          if (seastar::this_smp_shard_count() > store_shard_nums ) {
            auto alien_iter = primary_mapping.core_alien_to_num_pgs.find(core_to_update);
            auto core_iter = std::min_element(
              alien_iter->second.begin(),
              alien_iter->second.end(),
              [](const auto &left, const auto &right) {
                return left.second < right.second;
              }
            );
            core_iter->second++;
            core_to_update = core_iter->first;
          }
          if (seastar::this_smp_shard_count() >= store_shard_nums) {
            shard_index_update = 0; // use the first store shard index on this core
          } else {
            core_shard_iter = primary_mapping.core_shard_to_num_pgs.find(core_to_update);
            ceph_assert_always(core_shard_iter != primary_mapping.core_shard_to_num_pgs.end());
            if (shard_index_update == NULL_STORE_INDEX) {
              // find the store shard index with the least number of pgs
              // on this core
              shard_iter = std::min_element(
                core_shard_iter->second.begin(),
                core_shard_iter->second.end(),
                [](const auto &left, const auto &right) {
                  return left.second < right.second;
                }
              );
              shard_index_update = shard_iter->first; //find the store shard index on this core
            }  else {
              shard_iter = core_shard_iter->second.find(shard_index_update);
            }
            ++(shard_iter->second);
          }
        }
        if (is_primary) {
          // core_to_update may have been remapped to an alien core above
          auto prim_iter = primary_mapping.core_to_num_primaries.find(
            primary_mapping.primary_count_core(core_to_update));
          ceph_assert_always(
            prim_iter != primary_mapping.core_to_num_primaries.end());
          ++(prim_iter->second);
          primary_mapping.primary_pgs.insert(pgid);
        }
        [[maybe_unused]] auto [insert_iter, inserted] =
          primary_mapping.pg_to_core.emplace(pgid, std::make_pair(core_to_update, shard_index_update));
        assert(inserted);
        DEBUG("mapping pg {} to core {} (primary): num_pgs {}, store_index {}",
              pgid, core_to_update, count_iter->second, shard_index_update);
      }
      assert(core_to_update != NULL_CORE);
      return primary_mapping.container().invoke_on_others(
          [pgid, core_to_update, shard_index_update, FNAME](auto &other_mapping) {
        auto find_iter = other_mapping.pg_to_core.find(pgid);
        if (find_iter == other_mapping.pg_to_core.end()) {
          DEBUG("mapping pg {} to core {} (others), store_index {}",
                pgid, core_to_update, shard_index_update);
          [[maybe_unused]] auto [insert_iter, inserted] =
            other_mapping.pg_to_core.emplace(pgid, std::make_pair(core_to_update, shard_index_update));
          assert(inserted);
        } else {
          auto core_found = find_iter->second.first;
          auto store_index_found = find_iter->second.second;
          if (core_found != core_to_update ||store_index_found != shard_index_update) {
            ERROR("the mapping is inconsistent for pg {} (others): core {}, expected {}, store_index {}",
                  pgid, core_found, core_to_update, shard_index_update);
            ceph_abort_msg("The pg mapping is inconsistent!");
          }
          DEBUG("mapping pg {} to core {} (others): already mapped",
                pgid, core_to_update);
        }
      });
    }).then([this, pgid, core_expected, store_index, FNAME] {
      auto find_iter = pg_to_core.find(pgid);
      if (find_iter == pg_to_core.end()) {
        ERROR("the mapping is inconsistent for pg {}: core not found, expected {}",
              pgid, core_expected);
        ceph_abort_msg("The pg mapping is inconsistent!");
      }
      auto core_found = find_iter->second.first;
      auto shard_index_found = find_iter->second.second;
      if (seastar::this_smp_shard_count() <= store_shard_nums) {
        if ((core_expected != NULL_CORE && core_found != core_expected) ||
          (store_index != NULL_STORE_INDEX && shard_index_found != store_index)) {
          ERROR("the mapping is inconsistent for pg {}: core {}, expected {}",
              pgid, core_found, core_expected);
          ceph_abort_msg("The pg mapping is inconsistent!");
        }
      }
      DEBUG("returning pg {} mapping to core {} after broadcasted",
            pgid, core_found);
      return seastar::make_ready_future<std::pair<core_id_t, store_index_t>>(find_iter->second);
    });
  }
}

core_id_t PGShardMapping::to_store_core(core_id_t mapped_core) const
{
  // When smp > store_shard_nums, PGs are mapped to alien cores (e.g. core 3
  // or 4 when store_shard_nums=3 and smp=5).  core_to_num_pgs only tracks
  // the store-backend cores (0 .. store_shard_nums-1), so we must derive the
  // store core from the alien core.
  if (seastar::this_smp_shard_count() > store_shard_nums) {
    return mapped_core % store_shard_nums;
  }
  return mapped_core;
}

void PGShardMapping::count_pg(const mapping_t &mapping)
{
  auto [mapped_core, store_index] = mapping;
  auto store_core = to_store_core(mapped_core);
  if (seastar::this_smp_shard_count() > store_shard_nums) {
    auto alien_iter = core_alien_to_num_pgs.find(store_core);
    ceph_assert_always(alien_iter != core_alien_to_num_pgs.end());
    auto core_iter = alien_iter->second.find(mapped_core);
    ceph_assert_always(core_iter != alien_iter->second.end());
    ++(core_iter->second);
  }

  auto count_iter = core_to_num_pgs.find(store_core);
  ceph_assert_always(count_iter != core_to_num_pgs.end());
  ++(count_iter->second);

  if (seastar::this_smp_shard_count() < store_shard_nums) {
    auto core_shard_iter = core_shard_to_num_pgs.find(store_core);
    ceph_assert_always(core_shard_iter != core_shard_to_num_pgs.end());
    auto shard_iter = core_shard_iter->second.find(store_index);
    ceph_assert_always(shard_iter != core_shard_iter->second.end());
    ++(shard_iter->second);
  }
}

void PGShardMapping::uncount_pg(const mapping_t &mapping)
{
  auto [mapped_core, store_index] = mapping;
  auto store_core = to_store_core(mapped_core);
  if (seastar::this_smp_shard_count() > store_shard_nums) {
    // Also decrement the alien-core load counter that was incremented in
    // get_or_create_pg_mapping.
    auto alien_iter = core_alien_to_num_pgs.find(store_core);
    if (alien_iter != core_alien_to_num_pgs.end()) {
      auto core_iter = alien_iter->second.find(mapped_core);
      if (core_iter != alien_iter->second.end() && core_iter->second > 0) {
        --(core_iter->second);
      }
    }
  }

  auto count_iter = core_to_num_pgs.find(store_core);
  assert(count_iter != core_to_num_pgs.end());
  assert(count_iter->second > 0);
  --(count_iter->second);

  auto core_shard_iter = core_shard_to_num_pgs.find(store_core);
  if (core_shard_iter != core_shard_to_num_pgs.end()) {
    auto shard_iter = core_shard_iter->second.find(store_index);
    if (shard_iter != core_shard_iter->second.end()) {
      if (seastar::this_smp_shard_count() < store_shard_nums) {
        assert(shard_iter->second > 0);
        --(shard_iter->second);
      }
    }
  }
}

unsigned PGShardMapping::count_primary(spg_t pgid, core_id_t mapped_core)
{
  auto prim_iter = core_to_num_primaries.find(primary_count_core(mapped_core));
  ceph_assert_always(prim_iter != core_to_num_primaries.end());
  if (primary_pgs.insert(pgid).second) {
    ++(prim_iter->second);
  }
  return prim_iter->second;
}

unsigned PGShardMapping::uncount_primary(spg_t pgid, core_id_t mapped_core)
{
  auto prim_iter = core_to_num_primaries.find(primary_count_core(mapped_core));
  ceph_assert_always(prim_iter != core_to_num_primaries.end());
  if (primary_pgs.erase(pgid)) {
    assert(prim_iter->second > 0);
    --(prim_iter->second);
  }
  return prim_iter->second;
}

seastar::future<> PGShardMapping::set_pg_primary(spg_t pgid, bool is_primary)
{
  LOG_PREFIX(PGShardMapping::set_pg_primary);
  return container().invoke_on(
      0, [pgid, is_primary, FNAME](auto &primary_mapping) {
    auto find_iter = primary_mapping.pg_to_core.find(pgid);
    if (find_iter == primary_mapping.pg_to_core.end()) {
      DEBUG("pg {} has no mapping", pgid);
      return;
    }
    auto mapped_core = find_iter->second.first;
    if (primary_mapping.uncounted_pgs.contains(pgid)) {
      // not counted, claim_pg_count() counts the role the pg is created with
      DEBUG("pg {} on core {}: primary {}, not counted",
            pgid, mapped_core, is_primary);
      return;
    }
    auto num_primaries = is_primary ?
      primary_mapping.count_primary(pgid, mapped_core) :
      primary_mapping.uncount_primary(pgid, mapped_core);
    DEBUG("pg {} on core {}: primary {}, core's primaries {}",
          pgid, mapped_core, is_primary, num_primaries);
  });
}

seastar::future<> PGShardMapping::release_pg_count(spg_t pgid)
{
  LOG_PREFIX(PGShardMapping::release_pg_count);
  return container().invoke_on(
      0, [pgid, FNAME](auto &primary_mapping) {
    auto find_iter = primary_mapping.pg_to_core.find(pgid);
    if (find_iter == primary_mapping.pg_to_core.end()) {
      DEBUG("pg {} has no mapping", pgid);
      return;
    }
    if (primary_mapping.uncounted_pgs.contains(pgid)) {
      return;
    }
    auto mapped_core = find_iter->second.first;
    primary_mapping.uncount_primary(pgid, mapped_core);
    primary_mapping.uncount_pg(find_iter->second);
    primary_mapping.uncounted_pgs.insert(pgid);
    DEBUG("pg {} mapped to core {} does not exist, not counted",
          pgid, mapped_core);
  });
}

seastar::future<> PGShardMapping::claim_pg_count(spg_t pgid, bool is_primary)
{
  LOG_PREFIX(PGShardMapping::claim_pg_count);
  return container().invoke_on(
      0, [pgid, is_primary, FNAME](auto &primary_mapping) {
    auto find_iter = primary_mapping.pg_to_core.find(pgid);
    if (find_iter == primary_mapping.pg_to_core.end()) {
      DEBUG("pg {} has no mapping", pgid);
      return;
    }
    auto mapped_core = find_iter->second.first;
    if (primary_mapping.uncounted_pgs.erase(pgid)) {
      primary_mapping.count_pg(find_iter->second);
      DEBUG("pg {} created on core {}, counted again", pgid, mapped_core);
    }
    // the role the mapping was counted with may be stale, and a pg created
    // at the current epoch does not go through on_change()
    auto num_primaries = is_primary ?
      primary_mapping.count_primary(pgid, mapped_core) :
      primary_mapping.uncount_primary(pgid, mapped_core);
    DEBUG("pg {} created on core {}: primary {}, core's primaries {}",
          pgid, mapped_core, is_primary, num_primaries);
  });
}

seastar::future<std::vector<spg_t>> PGShardMapping::get_uncounted_pgs()
{
  return container().invoke_on(
      0, [](const auto &primary_mapping) {
    return std::vector<spg_t>(primary_mapping.uncounted_pgs.begin(),
                              primary_mapping.uncounted_pgs.end());
  });
}

seastar::future<> PGShardMapping::remove_uncounted_pg_mapping(spg_t pgid)
{
  LOG_PREFIX(PGShardMapping::remove_uncounted_pg_mapping);
  return container().invoke_on(
      0, [pgid, FNAME](auto &primary_mapping) {
    if (primary_mapping.uncounted_pgs.erase(pgid) == 0) {
      // counted again, or already removed
      return seastar::now();
    }
    auto find_iter = primary_mapping.pg_to_core.find(pgid);
    ceph_assert_always(find_iter != primary_mapping.pg_to_core.end());
    primary_mapping.pg_to_core.erase(find_iter);
    DEBUG("pg {} mapping erased (primary)", pgid);
    return primary_mapping.container().invoke_on_others(
      [pgid, FNAME](auto &other_mapping) {
      auto find_iter = other_mapping.pg_to_core.find(pgid);
      if (find_iter == other_mapping.pg_to_core.end()) {
        ERROR("trying to remove non-exist mapping for pg {} (others)", pgid);
        ceph_abort_msg("The pg mapping is inconsistent!");
      }
      other_mapping.pg_to_core.erase(find_iter);
      DEBUG("pg {} mapping erased (others)", pgid);
    });
  });
}

seastar::future<> PGShardMapping::remove_pg_mapping(spg_t pgid) {
  LOG_PREFIX(PGShardMapping::remove_pg_mapping);
  auto find_iter = pg_to_core.find(pgid);
  if (find_iter == pg_to_core.end()) {
    ERROR("trying to remove non-exist mapping for pg {}", pgid);
    ceph_abort_msg("The pg mapping is inconsistent!");
  }
  DEBUG("calling primary to remove mapping for pg {}", pgid);
  return container().invoke_on(
      0, [pgid, FNAME](auto &primary_mapping) {
    auto find_iter = primary_mapping.pg_to_core.find(pgid);
    if (find_iter == primary_mapping.pg_to_core.end()) {
      ERROR("trying to remove non-exist mapping for pg {} (primary)", pgid);
      ceph_abort_msg("The pg mapping is inconsistent!");
    }
    assert(find_iter->second.first != NULL_CORE);
    if (primary_mapping.uncounted_pgs.erase(pgid) == 0) {
      primary_mapping.uncount_primary(pgid, find_iter->second.first);
      primary_mapping.uncount_pg(find_iter->second);
    }

    primary_mapping.pg_to_core.erase(find_iter);
    DEBUG("pg {} mapping erased (primary)", pgid);
    return primary_mapping.container().invoke_on_others(
      [pgid, FNAME](auto &other_mapping) {
      auto find_iter = other_mapping.pg_to_core.find(pgid);
      if (find_iter == other_mapping.pg_to_core.end()) {
        ERROR("trying to remove non-exist mapping for pg {} (others)", pgid);
        ceph_abort_msg("The pg mapping is inconsistent!");
      }
      assert(find_iter->second.first != NULL_CORE);
      other_mapping.pg_to_core.erase(find_iter);
      DEBUG("pg {} mapping erased (others)", pgid);
    });
  });
}

PGMap::PGCreationState::PGCreationState(spg_t pgid) : pgid(pgid) {}
PGMap::PGCreationState::~PGCreationState() {}

void PGMap::PGCreationState::dump_detail(Formatter *f) const
{
  f->dump_stream("pgid") << pgid;
  f->dump_bool("creating", creating);
}

PGMap::wait_for_pg_ret
PGMap::wait_for_pg(PGCreationBlockingEvent::TriggerI&& trigger, spg_t pgid)
{
  if (auto pg = get_pg(pgid)) {
    return make_pair(
      wait_for_pg_fut(wait_for_pg_ertr::ready_future_marker{}, pg),
      true);
  } else {
    auto &state = pgs_creating.emplace(pgid, pgid).first->second;
    return make_pair(
      wait_for_pg_fut(
	trigger.maybe_record_blocking(state.promise.get_shared_future(), state)
      ), state.creating);
  }
}

void PGMap::remove_pg(spg_t pgid) {
  ceph_assert(pgs.erase(pgid) == 1);
}

Ref<PG> PGMap::get_pg(spg_t pgid)
{
  if (auto pg = pgs.find(pgid); pg != pgs.end()) {
    return pg->second;
  } else {
    return nullptr;
  }
}

void PGMap::set_creating(spg_t pgid)
{
  LOG_PREFIX(PGMap::set_creating);
  DEBUG("Creating {}", pgid);
  ceph_assert(pgs.count(pgid) == 0);
  auto pg = pgs_creating.find(pgid);
  ceph_assert(pg != pgs_creating.end());
  ceph_assert(pg->second.creating == false);
  pg->second.creating = true;
}

void PGMap::pg_created(spg_t pgid, Ref<PG> pg)
{
  LOG_PREFIX(PGMap::pg_created);
  DEBUG("Created {}", pgid);
  ceph_assert(!pgs.count(pgid));
  pgs.emplace(pgid, pg);

  auto creating_iter = pgs_creating.find(pgid);
  ceph_assert(creating_iter != pgs_creating.end());
  auto promise = std::move(creating_iter->second.promise);
  pgs_creating.erase(creating_iter);
  promise.set_value(pg);
}

void PGMap::pg_loaded(spg_t pgid, Ref<PG> pg)
{
  ceph_assert(!pgs.count(pgid));
  pgs.emplace(pgid, pg);
  // An op may have called wait_for_pg() before this PG finished loading
  // from local store, parking on pgs_creating[pgid].promise. Wake any
  // such waiters now -- pg_created() does the same on the create path,
  // but the load path was missing the symmetric notification.
  if (auto creating_iter = pgs_creating.find(pgid);
      creating_iter != pgs_creating.end()) {
    auto promise = std::move(creating_iter->second.promise);
    pgs_creating.erase(creating_iter);
    promise.set_value(pg);
  }
}

void PGMap::pg_creation_canceled(spg_t pgid)
{
  LOG_PREFIX(PGMap::pg_creation_canceled);
  DEBUG("{}", pgid);
  ceph_assert(!pgs.count(pgid));

  auto creating_iter = pgs_creating.find(pgid);
  ceph_assert(creating_iter != pgs_creating.end());
  auto promise = std::move(creating_iter->second.promise);
  pgs_creating.erase(creating_iter);
  promise.set_exception(
    crimson::ct_error::ecanceled::exception_ptr()
  );
}

PGMap::~PGMap() {}

}
