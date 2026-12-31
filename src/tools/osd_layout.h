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

#include <string_view>

#include "os/ObjectStore.h"
#include "osd/SnapMapper.h"
#include "osd/osd_types.h"

/**
 * Where an OSD keeps the metadata that Classic and Crimson OSDs store in
 * different places:
 *
 *  - the superblock is the object "osd_superblock" of the meta collection.
 *    Its snap is 0 in a Classic OSD, and CEPH_NOSNAP in a Crimson one.
 *  - the snap mapper is one object of the meta collection in a Classic OSD.
 *    In a Crimson OSD, each PG has its own, in the collection of the PG
 *    (see spg_t::make_snapmapper_oid()).
 *
 * The type of the object store does not tell the two apart, as a Crimson
 * OSD can use BlueStore. The layout is detected from the objects.
 */
class OSDLayout {
public:
  /// 'store' must be mounted
  static OSDLayout detect(ObjectStore *store);

  std::string_view get_name() const {
    return is_crimson ? "crimson" : "classic";
  }

  ghobject_t get_superblock_oid() const;

  /// write an encoded superblock, the way the OSD itself does
  void write_superblock(
    ObjectStore::Transaction &t, const ceph::buffer::list &bl) const;

  /**
   * Access to the snap mapper that covers the objects of 'cid'.
   *
   * In a Crimson OSD, the collection must exist.
   */
  OSDriver make_snapmapper_driver(ObjectStore *store, const coll_t &cid) const;

  /// create what the snap mapper of a new PG needs
  void create_pg_snapmapper(ObjectStore::Transaction &t, spg_t pgid) const;

  /**
   * Remove a PG's collection, and all that is in it. Waits for the commit.
   *
   * \param cid either the PG's main collection, or its temp one
   */
  int remove_pg_collection(
    CephContext *cct, ObjectStore *store, spg_t pgid, const coll_t &cid) const;

private:
  explicit OSDLayout(bool is_crimson) : is_crimson{is_crimson} {}

  bool is_crimson;
};
