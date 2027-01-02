// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <optional>
#include <tuple>
#include <utility>
#include <vector>

#include "common/dout.h"
#include "include/buffer.h"
#include "os/Transaction.h"
#include "osd/ECOmapJournal.h"
#include "osd/PGLog.h"
#include "osd/osd_types.h"

/*
 * The PG log visitors that apply the rollback info of a log entry once
 * the entry can no longer be rolled back (rollforward and trim).
 *
 * They are shared by the classic and the crimson OSD. Backend is the
 * type that holds the PG's state; it must provide:
 *
 *  - get_parent(), returning a pointer to an object with get_pool(),
 *    whoami_shard(), get_info(), get_log(), pgb_is_primary() and get_dpp()
 *  - trim_rollback_object(hoid, gen, t): remove the object stashed at gen
 *  - ec_get_sinfo()
 *  - omap_get_generation(hoid), remove_ec_omap_journal_entry(hoid, entry)
 *    and omap_trim_delete_from_journal(hoid, version): the ECOmapJournal
 *    of the PG
 *  - object_exists(ghobject): whether the object is in the store
 */
namespace pg_log_trim {

template <typename Backend>
struct TrimmerPostRemove : public ObjectModDesc::Visitor {
  const hobject_t &soid;
  Backend *pg;
  ceph::os::Transaction *t;
  const pg_log_entry_t &entry;
  TrimmerPostRemove(
    Backend *pg,
    ceph::os::Transaction *t,
    const pg_log_entry_t &entry)
    : soid(entry.soid), pg(pg), t(t), entry(entry) {}
  void rmobject(version_t old_version) override {
    pg->trim_rollback_object(
      soid,
      old_version,
      t);

    if (pg->get_parent()->get_pool().allows_ecoptimizations()
        && pg->get_parent()->get_pool().supports_omap()) {
      pg->omap_trim_delete_from_journal(soid, old_version);
    }
  }
  // try_rmobject defaults to rmobject
  void rollback_extents(
    const version_t gen,
    const std::vector<std::pair<uint64_t, uint64_t>> &extents,
    const uint64_t object_size,
    const std::vector<shard_id_set> &shards) override {
    auto dpp = pg->get_parent()->get_dpp();
    const shard_id_t rel_shard = pg->get_parent()->get_pool().get_relative_shard(
      pg->get_parent()->whoami_shard().shard);
    ceph_assert(shards.empty() || shards.size() == extents.size());
    for (unsigned int i = 0; i < extents.size(); i++) {
      if (shards.empty() ||
	  shards[i].empty() ||
          shards[i].contains(rel_shard)) {
        ldpp_dout(dpp, 30) << __func__ << " trim " << shards << " "
			   << pg->get_parent()->whoami_shard().shard << dendl;
        pg->trim_rollback_object(
          soid,
          gen,
          t);
	break;
      } else {
	ldpp_dout(dpp, 20) << __func__ << " skipping trim " << shards << " "
			   << pg->get_parent()->whoami_shard().shard << dendl;
      }
    }
  }
};

/// The generation that the next removal renamed the entry's object to, or
/// NO_GEN, and whether this shard may not have it (after a lost delete).
template <typename Backend>
std::pair<gen_t, bool> get_generation_from_log(
  Backend *pg,
  const pg_log_entry_t &entry)
{
  struct FindRemoval : public ObjectModDesc::Visitor {
    std::pair<gen_t, bool> found{ghobject_t::NO_GEN, false};
    void rmobject(version_t old_version) override {
      found = {old_version, false};
    }
    void try_rmobject(version_t old_version) override {
      found = {old_version, true};
    }
  } removal;
  // from the newest entry back, so that the oldest removal is found last
  const auto &log = pg->get_parent()->get_log().get_log().log;
  for (auto later = log.rbegin();
       later != log.rend() && later->version > entry.version;
       ++later) {
    if (later->soid == entry.soid) {
      later->mod_desc.visit(&removal);
    }
  }
  return removal.found;
}

template <typename Backend>
struct Trimmer : TrimmerPostRemove<Backend> {
  using TrimmerPostRemove<Backend>::soid;
  using TrimmerPostRemove<Backend>::pg;
  using TrimmerPostRemove<Backend>::t;
  using TrimmerPostRemove<Backend>::entry;
  Trimmer(
    Backend *pg,
    ceph::os::Transaction *t,
    const pg_log_entry_t &entry)
    : TrimmerPostRemove<Backend>(pg, t, entry) {}
  void ec_omap(bool clear_omap, std::optional<ceph::buffer::list> omap_header,
    std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> &omap_updates) override
  {
    ceph_assert(pg->get_parent()->get_pool().allows_ecoptimizations());
    ceph_assert(pg->get_parent()->get_pool().supports_omap());

    auto shard = pg->get_parent()->whoami_shard().shard;
    spg_t spg = pg->get_parent()->get_info().pgid;
    auto sinfo = pg->ec_get_sinfo();
    auto [gen, lost_delete] = pg->omap_get_generation(soid);
    const gen_t journal_gen = gen;
    if (gen == ghobject_t::NO_GEN) {
      // The journal does not know the writes of earlier intervals.
      std::tie(gen, lost_delete) = get_generation_from_log(pg, entry);
    }

    if (!sinfo.is_nonprimary_shard(shard)) {
      // If lost_delete is true, check if the object exists before performing updates
      bool should_update = true;
      if (lost_delete) {
        if (!pg->object_exists(ghobject_t(soid, gen, shard))) {
          // Object doesn't exist on this shard, skip the update
          should_update = false;
        }
      }

      if (should_update) {
        if (omap_header) {
          t->omap_setheader(
            coll_t(spg),
            ghobject_t(soid, gen, shard),
            *(omap_header));
        }

        if (clear_omap) {
          t->omap_clear(
            coll_t(spg),
            ghobject_t(soid, gen, shard));
        }

        for (auto &&up: omap_updates) {
          switch (up.first) {
            case OmapUpdateType::Remove:
              t->omap_rmkeys(
                coll_t(spg),
                ghobject_t(soid, gen, shard),
                up.second);
              break;
            case OmapUpdateType::Insert:
              t->omap_setkeys(
                coll_t(spg),
                ghobject_t(soid, gen, shard),
                up.second);
              break;
            case OmapUpdateType::RemoveRange:
              t->omap_rmkeyrange(
                coll_t(spg),
                ghobject_t(soid, gen, shard),
                up.second);
              break;
          }
        }
      }
    }

    // Only remove journal entry if its generation is NO_GEN (object not deleted)
    // If it is not, the object has been deleted and journal was already cleared
    if (journal_gen == ghobject_t::NO_GEN && pg->get_parent()->pgb_is_primary()) {
      const ECOmapJournalEntry to_remove(
        entry.version, clear_omap,
        omap_header, omap_updates
        );
      pg->remove_ec_omap_journal_entry(soid, to_remove);
    }
  }
};

/// Apply the rollback info of an entry that can no longer be rolled back
template <typename Backend>
void rollforward(
  Backend *pg,
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{
  if (!entry.can_rollback())
    return;
  Trimmer<Backend> trimmer(pg, t, entry);
  entry.mod_desc.visit(&trimmer);
}

/// Same as rollforward(): used when an entry leaves the log
template <typename Backend>
void trim(
  Backend *pg,
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{
  if (!entry.can_rollback())
    return;
  Trimmer<Backend> trimmer(pg, t, entry);
  entry.mod_desc.visit(&trimmer);
}

/// Trim an entry whose object was removed: do not apply its omap updates
template <typename Backend>
void trim_after_remove(
  Backend *pg,
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{
  if (!entry.can_rollback())
    return;
  TrimmerPostRemove<Backend> trimmer(pg, t, entry);
  entry.mod_desc.visit(&trimmer);
}

} // namespace pg_log_trim
