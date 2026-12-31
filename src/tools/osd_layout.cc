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

#include "osd_layout.h"

#include <map>
#include <string>
#include <vector>

#include "common/Cond.h"
#include "common/ceph_context.h"
#include "osd/OSD.h"

namespace {

// see OSDMeta::superblock_oid() in crimson/osd/osd_meta.cc
ghobject_t make_crimson_superblock_oid()
{
  return ghobject_t{
    hobject_t{sobject_t{object_t{"osd_superblock"}, CEPH_NOSNAP}}};
}

} // anonymous namespace

OSDLayout OSDLayout::detect(ObjectStore *store)
{
  if (auto ch = store->open_collection(coll_t::meta()); ch) {
    // Crimson first: a Classic OSD never has this object. The opposite is
    // not certain, as earlier versions of ceph-objectstore-tool wrote a
    // Classic superblock into any store ('set-superblock' with
    // '--no-superblock').
    if (store->exists(ch, make_crimson_superblock_oid())) {
      return OSDLayout{true};
    }
    if (store->exists(ch, OSD_SUPERBLOCK_GOBJECT)) {
      return OSDLayout{false};
    }
  }

  // the superblock is lost. Is there a PG that has its own snap mapper?
  std::vector<coll_t> colls;
  if (store->list_collections(colls) == 0) {
    for (const auto &cid : colls) {
      spg_t pgid;
      if (!cid.is_pg(&pgid)) {
        continue;
      }
      auto ch = store->open_collection(cid);
      if (ch && store->exists(ch, pgid.make_snapmapper_oid())) {
        return OSDLayout{true};
      }
    }
  }
  return OSDLayout{false};
}

ghobject_t OSDLayout::get_superblock_oid() const
{
  return is_crimson ? make_crimson_superblock_oid() : OSD_SUPERBLOCK_GOBJECT;
}

void OSDLayout::write_superblock(
  ObjectStore::Transaction &t, const ceph::buffer::list &bl) const
{
  const auto oid = get_superblock_oid();
  t.write(coll_t::meta(), oid, 0, bl.length(), bl);
  if (!is_crimson) {
    // the backup copy, see OSD::write_superblock(). Crimson has none.
    std::map<std::string, ceph::buffer::list> attrs;
    attrs.emplace(OSD_SUPERBLOCK_OMAP_KEY, bl);
    t.omap_setkeys(coll_t::meta(), oid, attrs);
  }
}

OSDriver OSDLayout::make_snapmapper_driver(
  ObjectStore *store, const coll_t &cid) const
{
  spg_t pgid;
  if (is_crimson && cid.is_pg(&pgid)) {
    return OSDriver{store, cid, pgid.make_snapmapper_oid()};
  }
  return OSDriver{store, coll_t::meta(), OSD::make_snapmapper_oid()};
}

void OSDLayout::create_pg_snapmapper(
  ObjectStore::Transaction &t, spg_t pgid) const
{
  if (is_crimson) {
    t.touch(coll_t{pgid}, pgid.make_snapmapper_oid());
  }
}

int OSDLayout::remove_pg_collection(
  CephContext *cct, ObjectStore *store, spg_t pgid, const coll_t &cid) const
{
  if (!is_crimson) {
    OSD::recursive_remove_collection(cct, store, pgid, cid);
    return 0;
  }

  // There is no need to update the snap mapper: it is one of the objects.
  // The pgmeta object goes last, together with the collection. It has the
  // mark that tells that the PG is being removed, which must be found if
  // we do not get to the end.
  auto ch = store->open_collection(cid);
  if (!ch) {
    return -ENOENT;
  }
  const auto pgmeta_oid = pgid.make_pgmeta_oid();
  const int max = cct->_conf->osd_target_transaction_size;
  ghobject_t next;
  while (!next.is_max()) {
    std::vector<ghobject_t> objects;
    int r = store->collection_list(
      ch, next, ghobject_t::get_max(), max, &objects, &next);
    if (r < 0) {
      return r;
    }
    ObjectStore::Transaction t;
    for (const auto &oid : objects) {
      if (oid != pgmeta_oid) {
        t.remove(cid, oid);
      }
    }
    r = store->queue_transaction(ch, std::move(t));
    if (r < 0) {
      return r;
    }
  }

  ObjectStore::Transaction t;
  t.remove(cid, pgmeta_oid);
  t.remove_collection(cid);
  int r = store->queue_transaction(ch, std::move(t));
  if (r < 0) {
    return r;
  }

  C_SaferCond waiter;
  if (!ch->flush_commit(&waiter)) {
    waiter.wait();
  }
  return 0;
}
