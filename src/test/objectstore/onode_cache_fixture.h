// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <memory>
#include <string>

#include "global/global_context.h"
#include "os/bluestore/BlueStore.h"
#include "os/bluestore/BlueStore_objects.h"
#include "os/bluestore/BlueStore_components.h"
#include "os/bluestore/BlueStore_inlines.h"

/// One onode cache shard with a collection on top, driven the way BlueStore
/// drives it: onodes come in through OnodeSpace::add_onode(), a use is a
/// lookup() whose reference is dropped again (pin, then unpin), and the shard
/// trims to its limit. Used by the unit tests and by the cache benchmark, so
/// both exercise the same code path.
struct OnodeCacheFixture {
  BlueStore store{g_ceph_context, "", 4096};
  std::unique_ptr<BlueStore::OnodeCacheShard> oc;
  std::unique_ptr<BlueStore::BufferCacheShard> bc{
      BlueStore::BufferCacheShard::create(&store, "lru", NULL)};
  ceph::ref_t<BlueStore::Collection> coll;

  /// @param type the onode cache type, as OnodeCacheShard::create() takes it
  explicit OnodeCacheFixture(const std::string& type = "lru")
    : oc(BlueStore::OnodeCacheShard::create(g_ceph_context, type, NULL)) {
    coll = ceph::make_ref<BlueStore::Collection>(&store, oc.get(), bc.get(),
                                                 coll_t());
    oc->set_bin_count(64);    // the OSD's tuner configures many bins; the
                              // default of one would hide the bins' history
    oc->set_max(1ull << 40);  // no limit until a test sets one
  }
  ~OnodeCacheFixture() {
    coll->onode_space.clear();
  }
  static ghobject_t oid(uint64_t i) {
    return ghobject_t(hobject_t(object_t("o" + std::to_string(i)), "",
                                CEPH_NOSNAP, i, 0, ""));
  }
  /// bring an onode into the cache; its first use ends when the local
  /// reference is dropped, which is when the cache links it
  void create(uint64_t i) {
    BlueStore::OnodeRef o = new BlueStore::Onode(coll.get(), oid(i), "");
    o->exists = true;
    coll->onode_space.add_onode(oid(i), o);
  }
  /// a reference to a cached onode, or null; the onode stays pinned while
  /// the caller holds it. Dropping it is one use of the onode.
  BlueStore::OnodeRef get(uint64_t i) {
    return coll->onode_space.lookup(oid(i));
  }
  /// one use of an onode, cached or not; true if it was cached
  bool access(uint64_t i) {
    if (get(i)) {
      return true;
    }
    create(i);
    return false;
  }
  /// is the onode cached? The cache sees this as a use, so check at the end
  /// of a test.
  bool cached(uint64_t i) {
    return (bool)get(i);
  }
  /// set the limit, in onodes, and evict down to it
  void trim_to(uint64_t max) {
    oc->set_max(max);
    oc->trim();
  }
  struct counts { uint64_t onodes, pinned; };
  counts stats() {
    counts c{0, 0};
    oc->add_stats(&c.onodes, &c.pinned);
    return c;
  }
};
