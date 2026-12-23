// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013,2014 Inktank Storage, Inc.
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "PGLogRollback.h"

#include "common/dout.h"
#include "osd/ECOmapJournal.h"

#define dout_subsys ceph_subsys_osd

using std::less;
using std::map;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;

ghobject_t PGLogRollback::get_ghobject(const hobject_t &hoid, gen_t gen) const
{
  return ghobject_t(hoid, gen, rollback_whoami().shard);
}

void PGLogRollback::rollback(
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{

  struct RollbackVisitor : public ObjectModDesc::Visitor {
    const hobject_t &hoid;
    PGLogRollback *pg;
    const pg_log_entry_t &entry;
    ceph::os::Transaction t;
    RollbackVisitor(
      const hobject_t &hoid,
      PGLogRollback *pg,
      const pg_log_entry_t &entry) : hoid(hoid), pg(pg), entry(entry) {}
    void append(uint64_t old_size) override {
      ceph::os::Transaction temp;
      auto dpp = pg->rollback_get_dpp();
      const uint64_t shard_size = pg->object_size_to_shard_size(old_size,
		       pg->rollback_whoami().shard);
      ldpp_dout(dpp, 20) << " entry " << entry.version
			 << " rollback append object_size " << old_size
			 << " shard_size " << shard_size << dendl;
      pg->rollback_append(hoid, shard_size, &temp);
      temp.append(t);
      temp.swap(t);
    }
    void setattrs(map<string, std::optional<bufferlist> > &attrs) override {
      auto dpp = pg->rollback_get_dpp();
      const pg_pool_t &pool = pg->rollback_get_pool();
      if (pool.is_nonprimary_shard(pg->rollback_whoami().shard)) {
        if (entry.is_written_shard(pool.get_relative_shard(pg->rollback_whoami().shard))) {
          // Written shard - only rollback OI attr
	  ldpp_dout(dpp, 20) << " entry " << entry.version
			     << " written shard OI attr rollback "
			     << pg->rollback_whoami().shard
			     << dendl;
	  ceph::os::Transaction temp;
	  pg->rollback_setattrs(hoid, attrs, &temp, true);
	  temp.append(t);
	  temp.swap(t);
	} else {
	  // Unwritten shard - nothing to rollback
	  ldpp_dout(dpp, 20) << " entry " << entry.version
			     << " unwritten shard skipping attr rollback "
			     << pg->rollback_whoami().shard
			     << dendl;
	}
      } else {
	// Primary shard - rollback all attrs
	ldpp_dout(dpp, 20) << " entry " << entry.version
			   << " primary_shard attr rollback "
			   << pg->rollback_whoami().shard
			   << dendl;
	ceph::os::Transaction temp;
	pg->rollback_setattrs(hoid, attrs, &temp, false);
	temp.append(t);
	temp.swap(t);
      }
    }
    void rmobject(version_t old_version) override {
      ceph::os::Transaction temp;
      pg->rollback_stash(hoid, old_version, &temp);
      temp.append(t);
      temp.swap(t);
    }
    void try_rmobject(version_t old_version) override {
      ceph::os::Transaction temp;
      pg->rollback_try_stash(hoid, old_version, &temp);
      temp.append(t);
      temp.swap(t);
    }
    void create() override {
      ceph::os::Transaction temp;
      pg->rollback_create(hoid, &temp);
      temp.append(t);
      temp.swap(t);
    }
    void update_snaps(const set<snapid_t> &snaps) override {
      ceph::os::Transaction temp;
      pg->rollback_set_snap_mapping(hoid, snaps, &temp);
      temp.append(t);
      temp.swap(t);
    }
    void rollback_extents(
      const version_t gen,
      const std::vector<std::pair<uint64_t, uint64_t>> &extents,
      const uint64_t object_size,
      const std::vector<shard_id_set> &shards) override {
      ceph::os::Transaction temp;
      const pg_pool_t& pool = pg->rollback_get_pool();
      ceph_assert(entry.written_shards.empty() ||
		  pool.allows_ecoptimizations());
      auto dpp = pg->rollback_get_dpp();
      bool donework = false;
      const shard_id_t rel_shard =
        pool.get_relative_shard(pg->rollback_whoami().shard);
      ceph_assert(shards.empty() || shards.size() == extents.size());
      for (unsigned int i = 0; i < extents.size(); i++) {
        if (shards.empty() ||
	    shards[i].empty() ||
            shards[i].contains(rel_shard)) {
	  // Written shard - rollback extents
	  const uint64_t shard_size = pg->object_size_to_shard_size(
					object_size,
					pg->rollback_whoami().shard);
	  ldpp_dout(dpp, 20) << " entry " << entry.version
			     << " written shard rollback_extents "
			     << entry.written_shards
			     << " shards "
			     << (shards.empty() ? shard_id_set() : shards[i])
			     << " " << pg->rollback_whoami().shard
			     << " " << object_size
			     << " " << shard_size
			     << dendl;
	  pg->rollback_extents(gen, extents[i].first, extents[i].second,
			       hoid, shard_size, &temp);
	  donework = true;
	} else {
	  // Unwritten shard - nothing to rollback
	  ldpp_dout(dpp, 20) << " entry " << entry.version
			     << " unwritten shard skipping rollback_extents "
			     << entry.written_shards
			     << " " << pg->rollback_whoami().shard
			     << dendl;
	}
      }
      if (donework) {
	t.remove(
	  pg->rollback_get_coll(),
	  pg->get_ghobject(hoid, gen));
	temp.append(t);
	temp.swap(t);
      }
    }
  };

  ceph_assert(entry.mod_desc.can_rollback());
  RollbackVisitor vis(entry.soid, this, entry);
  entry.mod_desc.visit(&vis);
  t->append(vis.t);
}

struct PGLogRollback::TrimmerPostRemove : public ObjectModDesc::Visitor {
  const hobject_t &soid;
  PGLogRollback *pg;
  ceph::os::Transaction *t;
  const pg_log_entry_t &entry;
  TrimmerPostRemove(
    PGLogRollback *pg,
    ceph::os::Transaction *t,
    const pg_log_entry_t &entry)
    : soid(entry.soid), pg(pg), t(t), entry(entry) {}
  void rmobject(version_t old_version) override {
    pg->trim_rollback_object(
      soid,
      old_version,
      t);

    if (pg->rollback_get_pool().allows_ecoptimizations()
        && pg->rollback_get_pool().supports_omap()) {
      pg->omap_trim_delete_from_journal(soid, old_version);
    }
  }
  // try_rmobject defaults to rmobject
  void rollback_extents(
    const version_t gen,
    const std::vector<std::pair<uint64_t, uint64_t>> &extents,
    const uint64_t object_size,
    const std::vector<shard_id_set> &shards) override {
    auto dpp = pg->rollback_get_dpp();
    const shard_id_t rel_shard = pg->rollback_get_pool().get_relative_shard(
      pg->rollback_whoami().shard);
    ceph_assert(shards.empty() || shards.size() == extents.size());
    for (unsigned int i = 0; i < extents.size(); i++) {
      if (shards.empty() ||
	  shards[i].empty() ||
          shards[i].contains(rel_shard)) {
        ldpp_dout(dpp, 30) << __func__ << " trim " << shards << " "
			   << pg->rollback_whoami().shard << dendl;
        pg->trim_rollback_object(
          soid,
          gen,
          t);
	break;
      } else {
	ldpp_dout(dpp, 20) << __func__ << " skipping trim " << shards << " "
			   << pg->rollback_whoami().shard << dendl;
      }
    }
  }
};

struct PGLogRollback::Trimmer : TrimmerPostRemove {
  Trimmer(
    PGLogRollback *pg,
    ceph::os::Transaction *t,
    const pg_log_entry_t &entry)
    : TrimmerPostRemove(pg, t, entry) {}
  void ec_omap(bool clear_omap, std::optional<ceph::buffer::list> omap_header,
    std::vector<std::pair<OmapUpdateType, ceph::buffer::list>> &omap_updates) override
  {
    ceph_assert(pg->rollback_get_pool().allows_ecoptimizations());
    ceph_assert(pg->rollback_get_pool().supports_omap());

    auto shard = pg->rollback_whoami().shard;
    const coll_t coll = pg->rollback_get_coll();
    const auto [gen, lost_delete] = pg->omap_get_generation(soid);

    if (!pg->rollback_get_pool().is_nonprimary_shard(shard)) {
      // If lost_delete is true, check if the object exists before performing updates
      const bool should_update = !lost_delete ||
        pg->rollback_object_exists(ghobject_t(soid, gen, shard));

      if (should_update) {
        if (omap_header) {
          t->omap_setheader(
            coll,
            ghobject_t(soid, gen, shard),
            *(omap_header));
        }

        if (clear_omap) {
          t->omap_clear(
            coll,
            ghobject_t(soid, gen, shard));
        }

        for (auto &&up: omap_updates) {
          switch (up.first) {
            case OmapUpdateType::Remove:
              t->omap_rmkeys(
                coll,
                ghobject_t(soid, gen, shard),
                up.second);
              break;
            case OmapUpdateType::Insert:
              t->omap_setkeys(
                coll,
                ghobject_t(soid, gen, shard),
                up.second);
              break;
            case OmapUpdateType::RemoveRange:
              t->omap_rmkeyrange(
                coll,
                ghobject_t(soid, gen, shard),
                up.second);
              break;
          }
        }
      }
    }

    // Only remove journal entry if generation is NO_GEN (object not deleted)
    // If gen != NO_GEN, the object has been deleted and journal was already cleared
    if (gen == ghobject_t::NO_GEN && pg->rollback_is_primary()) {
      const ECOmapJournalEntry to_remove(
        entry.version, clear_omap,
        omap_header, omap_updates
        );
      pg->remove_ec_omap_journal_entry(soid, to_remove);
    }
  }
};

void PGLogRollback::rollforward(
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{
  auto dpp = rollback_get_dpp();
  ldpp_dout(dpp, 20) << __func__ << ": entry=" << entry << dendl;
  if (!entry.can_rollback())
    return;
  Trimmer trimmer(this, t, entry);
  entry.mod_desc.visit(&trimmer);
}

void PGLogRollback::trim(
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{
  if (!entry.can_rollback())
    return;
  Trimmer trimmer(this, t, entry);
  entry.mod_desc.visit(&trimmer);
}

void PGLogRollback::trim_after_remove(
  const pg_log_entry_t &entry,
  ceph::os::Transaction *t)
{
  if (!entry.can_rollback())
    return;
  TrimmerPostRemove trimmer(this, t, entry);
  entry.mod_desc.visit(&trimmer);
}

void PGLogRollback::try_stash(
  const hobject_t &hoid,
  version_t v,
  ceph::os::Transaction *t)
{
  t->try_rename(
    rollback_get_coll(),
    get_ghobject(hoid),
    get_ghobject(hoid, v));
}

void PGLogRollback::partial_write(
   pg_info_t *info,
   eversion_t previous_version,
   const pg_log_entry_t &entry)
{
  ceph_assert(info != nullptr);
  if (entry.written_shards.empty() && info->partial_writes_last_complete.empty()) {
    return;
  }
  const pg_pool_t &pool = rollback_get_pool();
  if (pool.is_nonprimary_shard(rollback_whoami().shard)) {
    // Don't update pwlc on nonprimary shards because they only
    // observe writes that update their shard
    return;
  }
  auto dpp = rollback_get_dpp();
  ldpp_dout(dpp, 20) << __func__ << " version=" << entry.version
		     << " written_shards=" << entry.written_shards
		     << " pwlc=e" << info->partial_writes_last_complete_epoch
		     << ":" << info->partial_writes_last_complete
		     << " previous_version=" << previous_version
		     << dendl;
  for (shard_id_t shard : pool.nonprimary_shards) {
    // nonprimary_shards and partial_writes_last_complete are keyed by absolute
    // shard id, but written_shards holds relative ids.
    auto pwlc_iter = info->partial_writes_last_complete.find(shard);
    if (!entry.is_written_shard(pool.get_relative_shard(shard))) {
      if (pwlc_iter == info->partial_writes_last_complete.end()) {
	// 1st partial write since all logs were updated
	info->partial_writes_last_complete[shard] =
	  std::pair(previous_version, entry.version);
        info->partial_writes_last_complete_epoch = rollback_get_osdmap_epoch();
	continue;
      }
      auto &&[old_v,  new_v] = pwlc_iter->second;
      if (old_v == new_v) {
        if (old_v.version == eversion_t::max().version) {
	  // shard is backfilling or in async recovery, pwlc is
	  // invalid
	  ldpp_dout(dpp, 20) << __func__ << " pwlc invalid " << shard
			   << dendl;
	} else if (old_v >= entry.version) {
	  // Abnormal case - consider_adjusting_pwlc may advance pwlc
	  // during peering because all shards have updates but these
	  // have not been marked complete. At the end of peering
	  // partial_write catches up with these entries - these need
	  // to be ignored to preserve old_v.epoch
	  ldpp_dout(dpp, 20) << __func__ << " pwlc is ahead of entry " << shard
			   << dendl;
	} else {
	  old_v = previous_version;
	  new_v = entry.version;
	  info->partial_writes_last_complete_epoch = rollback_get_osdmap_epoch();
	}
      } else if (new_v == previous_version) {
	// Subsequent partial write, contiguous versions
	new_v = entry.version;
	info->partial_writes_last_complete_epoch = rollback_get_osdmap_epoch();
      } else {
	// Subsequent partial write, discontiguous versions
	ldpp_dout(dpp, 20) << __func__ << " cannot update shard " << shard
			   << dendl;
      }
    } else if (pwlc_iter != info->partial_writes_last_complete.end()) {
      auto &&[old_v,  new_v] = pwlc_iter->second;
      // Log updated or shard absent, partial write entry is a no-op
      if (old_v.version == eversion_t::max().version) {
	// shard is backfilling or in async recovery, pwlc is invalid
	ldpp_dout(dpp, 20) << __func__ << " pwlc invalid " << shard
			   << dendl;
      } else if (old_v >= entry.version) {
	// Abnormal case - see above
	ldpp_dout(dpp, 20) << __func__ << " pwlc is ahead of entry " << shard
			   << dendl;
      } else {
	old_v = new_v = entry.version;
	info->partial_writes_last_complete_epoch = rollback_get_osdmap_epoch();
      }
    }
  }
  ldpp_dout(dpp, 20) << __func__ << " after pwlc=e"
		     << info->partial_writes_last_complete_epoch
		     << ":" << info->partial_writes_last_complete << dendl;
}

void PGLogRollback::remove(
  const hobject_t &hoid,
  ceph::os::Transaction *t) {
  ceph_assert(!hoid.is_temp());
  t->remove(
    rollback_get_coll(),
    get_ghobject(hoid));
  rollback_clear_snap_mapping(hoid, t);
}

void PGLogRollback::rollback_setattrs(
  const hobject_t &hoid,
  map<string, std::optional<bufferlist> > &old_attrs,
  ceph::os::Transaction *t,
  bool only_oi) {
  map<string, bufferlist, less<>> to_set;
  ceph_assert(!hoid.is_temp());
  for (map<string, std::optional<bufferlist> >::iterator i = old_attrs.begin();
       i != old_attrs.end();
       ++i) {
    if (i->second) {
      to_set[i->first] = *(i->second);
    } else if (!only_oi) {
      t->rmattr(
	rollback_get_coll(),
	get_ghobject(hoid),
	i->first);
    }
  }
  if (only_oi) {
    auto oi_iter = to_set.find(OI_ATTR);
    ceph_assert(oi_iter != to_set.end());
    object_info_t oi;
    auto p = oi_iter->second.cbegin();
    decode(oi, p);

    shard_id_t my_shard = rollback_whoami().shard;
    const shard_id_t rel_shard = rollback_get_pool().get_relative_shard(my_shard);
    if (oi.shard_versions.contains(rel_shard) && oi.shard_versions.at(rel_shard) != oi.version) {
      oi.version = oi.shard_versions.at(rel_shard);
      std::erase_if(oi.shard_versions,
        [&oi](const auto& kv) { return kv.second >= oi.version; });
      
      bufferlist bl;
      encode(oi, bl, rollback_get_osd_features());
      
      t->setattr(
        rollback_get_coll(),
        get_ghobject(hoid),
        OI_ATTR,
        bl);
    } else {
      t->setattr(
        rollback_get_coll(),
        get_ghobject(hoid),
        OI_ATTR,
        oi_iter->second);
    }
  } else {
    t->setattrs(
      rollback_get_coll(),
      get_ghobject(hoid),
      to_set);
  }
}

void PGLogRollback::rollback_append(
  const hobject_t &hoid,
  uint64_t old_shard_size,
  ceph::os::Transaction *t) {
  ceph_assert(!hoid.is_temp());
  t->truncate(
    rollback_get_coll(),
    get_ghobject(hoid),
    old_shard_size);
}

void PGLogRollback::rollback_stash(
  const hobject_t &hoid,
  version_t old_version,
  ceph::os::Transaction *t) {
  ceph_assert(!hoid.is_temp());
  t->remove(
    rollback_get_coll(),
    get_ghobject(hoid));
  t->collection_move_rename(
    rollback_get_coll(),
    get_ghobject(hoid, old_version),
    rollback_get_coll(),
    get_ghobject(hoid));
}

void PGLogRollback::rollback_try_stash(
  const hobject_t &hoid,
  version_t old_version,
  ceph::os::Transaction *t) {
  ceph_assert(!hoid.is_temp());
  ldpp_dout(rollback_get_dpp(), 20) << __func__ << " " << hoid << " " << old_version << dendl;
  t->remove(
    rollback_get_coll(),
    get_ghobject(hoid));
  t->try_rename(
    rollback_get_coll(),
    get_ghobject(hoid, old_version),
    get_ghobject(hoid));
}

void PGLogRollback::rollback_extents(
  version_t gen,
  const uint64_t offset,
  uint64_t length,
  const hobject_t &hoid,
  const uint64_t shard_size,
  ceph::os::Transaction *t) {
  if (offset >= shard_size) {
    // extent on this shard is beyond the end of the object - nothing to do
    ldpp_dout(rollback_get_dpp(), 20) << __func__ << " " << hoid << " "
	     << offset << "~" << length << " is out of range "
	     << shard_size << dendl;
  } else {
    if (offset + length > shard_size) {
      ldpp_dout(rollback_get_dpp(), 20) << __func__ << " " << length << " is being truncated" << dendl;
      // extent on this shard goes beyond end of the object - truncate length
      length = shard_size - offset;
    }
    ldpp_dout(rollback_get_dpp(), 20) << __func__ << " " << hoid << " " << offset << "~" << length
	     << dendl;
    t->clone_range(
      rollback_get_coll(),
      get_ghobject(hoid, gen),
      get_ghobject(hoid),
      offset,
      length,
      offset);
  }
}

void PGLogRollback::trim_rollback_object(
  const hobject_t &hoid,
  version_t old_version,
  ceph::os::Transaction *t) {
  ceph_assert(!hoid.is_temp());
  ldpp_dout(rollback_get_dpp(), 20) << __func__ << " trim " << hoid << " " << old_version << dendl;
  t->remove(
    rollback_get_coll(), get_ghobject(hoid, old_version));
}

