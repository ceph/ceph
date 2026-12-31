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
