// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <utility>

#include "include/buffer.h"
#include "os/Transaction.h"
#include "osd/osd_types.h"

class DoutPrefixProvider;
class ECOmapJournalEntry;

/**
 * PGLogRollback
 *
 * Carries out on the local shard what the rollback information of a log
 * entry (pg_log_entry_t::mod_desc) describes:
 *
 * - rollback() undoes the entry: the shard goes back to what it held before,
 * - rollforward() and trim() drop what was kept to be able to undo it,
 * - partial_write() records which shards an entry did not write to.
 *
 * What is kept to undo an entry are the old xattrs, in the entry itself, and
 * a rollback object, which has the name of the object and the version of the
 * entry as its generation.
 *
 * Both the classic OSD and crimson derive from this, so that both undo a
 * write in the same way: a PG's shards have to agree on the outcome.  All
 * functions only add to the transaction they are given.
 */
class PGLogRollback {
 public:
  virtual ~PGLogRollback() = default;

  /// Undo entry, which must be one that can be rolled back
  void rollback(
    const pg_log_entry_t &entry,
    ceph::os::Transaction *t);

  /// Entry can no longer be rolled back: drop what was kept to do that
  void rollforward(
    const pg_log_entry_t &entry,
    ceph::os::Transaction *t);

  /// Entry leaves the log: drop what was kept to roll it back
  void trim(
    const pg_log_entry_t &entry,
    ceph::os::Transaction *t);

  /// As trim(), for an object that has been removed since
  void trim_after_remove(
    const pg_log_entry_t &entry,
    ceph::os::Transaction *t);

  /// Rename the object, if there is one, to its rollback object
  void try_stash(
    const hobject_t &hoid,
    version_t v,
    ceph::os::Transaction *t);

  /// Record in info which shards entry did not write to
  void partial_write(
    pg_info_t *info,
    eversion_t previous_version,
    const pg_log_entry_t &entry);

  /// Remove the object and its snap mapping
  void remove(
    const hobject_t &hoid,
    ceph::os::Transaction *t);

  /// Remove the rollback object stashed at version gen
  void trim_rollback_object(
    const hobject_t &hoid,
    version_t gen,
    ceph::os::Transaction *t);

  /// Size on the given shard of an object with this size
  virtual uint64_t object_size_to_shard_size(
    const uint64_t size, shard_id_t shard) const = 0;

  /// @name EC omap, only called for pools that support it
  /// @{

  /// The generation to update, and whether a lost_delete entry is why
  virtual std::pair<gen_t, bool> omap_get_generation(
    const hobject_t &hoid) = 0;
  /// Entry's omap updates are in the store, or no longer needed
  virtual bool remove_ec_omap_journal_entry(
    const hobject_t &hoid, const ECOmapJournalEntry &entry) = 0;
  virtual void omap_trim_delete_from_journal(
    const hobject_t &hoid, const version_t version) = 0;
  /// @}

 protected:
  /// @name What the functions above need to know about the PG
  /// @{
  virtual DoutPrefixProvider *rollback_get_dpp() const = 0;
  virtual coll_t rollback_get_coll() const = 0;
  virtual pg_shard_t rollback_whoami() const = 0;
  virtual bool rollback_is_primary() const = 0;
  virtual const pg_pool_t &rollback_get_pool() const = 0;
  virtual epoch_t rollback_get_osdmap_epoch() const = 0;
  /// features to encode an object_info_t with
  virtual uint64_t rollback_get_osd_features() const = 0;
  virtual bool rollback_object_exists(const ghobject_t &oid) const = 0;
  virtual void rollback_set_snap_mapping(
    const hobject_t &hoid,
    const std::set<snapid_t> &snaps,
    ceph::os::Transaction *t) = 0;
  virtual void rollback_clear_snap_mapping(
    const hobject_t &hoid,
    ceph::os::Transaction *t) = 0;
  /// @}

 private:
  struct TrimmerPostRemove;
  struct Trimmer;

  /// The object on this shard, or its rollback object
  ghobject_t get_ghobject(
    const hobject_t &hoid, gen_t gen = ghobject_t::NO_GEN) const;

  /// Reapply old attributes
  void rollback_setattrs(
    const hobject_t &hoid,
    std::map<std::string, std::optional<ceph::buffer::list> > &old_attrs,
    ceph::os::Transaction *t,
    bool only_oi);

  /// Truncate object to rollback append
  void rollback_append(
    const hobject_t &hoid,
    uint64_t old_shard_size,
    ceph::os::Transaction *t);

  /// Unstash object to rollback stash
  void rollback_stash(
    const hobject_t &hoid,
    version_t old_version,
    ceph::os::Transaction *t);

  /// Unstash object, if it was stashed, to rollback try_stash
  void rollback_try_stash(
    const hobject_t &hoid,
    version_t old_version,
    ceph::os::Transaction *t);

  /// Delete object to rollback create
  void rollback_create(
    const hobject_t &hoid,
    ceph::os::Transaction *t) {
    remove(hoid, t);
  }

  /// Clone the extents back into place
  void rollback_extents(
    version_t gen,
    const uint64_t offset,
    uint64_t length,
    const hobject_t &hoid,
    const uint64_t shard_size,
    ceph::os::Transaction *t);
};
