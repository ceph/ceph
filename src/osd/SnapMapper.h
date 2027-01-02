// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef SNAPMAPPER_H
#define SNAPMAPPER_H

#include <atomic>
#include <cstring>
#include <map>
#include <set>
#include <string>
#include <utility>

#include "common/hobject.h"
#include "common/map_cacher.hpp"
#ifdef WITH_CRIMSON
#  include "crimson/os/futurized_store.h"
#  include "crimson/os/futurized_collection.h"
#endif
#include "include/buffer.h"
#include "include/encoding.h"
#include "include/object.h"
#include "os/ObjectStore.h"
#include "osd/OSDMap.h"
#include "osd/SnapMapReaderI.h"

class OSDriver : public MapCacher::StoreDriver<std::string, ceph::buffer::list> {
#ifdef WITH_CRIMSON
  using ObjectStoreT = crimson::os::BackendStore;
  using CollectionHandleT = crimson::os::FuturizedStore::Shard::CollectionRef;
  ObjectStoreT os;
#else
  using ObjectStoreT = ObjectStore;
  using CollectionHandleT = ObjectStoreT::CollectionHandle;
  ObjectStoreT *os;
#endif

  CollectionHandleT ch;
  ghobject_t hoid;

public:
  class OSTransaction : public MapCacher::Transaction<std::string, ceph::buffer::list> {
    friend class OSDriver;
    coll_t cid;
    ghobject_t hoid;
    ceph::os::Transaction *t;
    OSTransaction(
      const coll_t &cid,
      const ghobject_t &hoid,
      ceph::os::Transaction *t)
      : cid(cid), hoid(hoid), t(t) {}
  public:
    void set_keys(
      const std::map<std::string, ceph::buffer::list> &to_set) override {
      t->omap_setkeys(cid, hoid, to_set);
    }
    void remove_keys(
      const std::set<std::string> &to_remove) override {
      t->omap_rmkeys(cid, hoid, to_remove);
    }
    void remove_keys_single(
      const std::set<std::string> &to_remove) override {
      t->omap_rmkeys_single(cid, hoid, to_remove);
    }
    void add_callback(
      Context *c) override {
      t->register_on_applied(c);
    }
  };

  OSTransaction get_transaction(
    ceph::os::Transaction *t) const {
    return OSTransaction(ch->get_cid(), hoid, t);
  }

#ifndef WITH_CRIMSON
  OSDriver(ObjectStoreT *os, const coll_t& cid, const ghobject_t &hoid) :
    OSDriver(os, os->open_collection(cid), hoid) {}
#endif

#ifdef WITH_CRIMSON
  OSDriver(ObjectStoreT os, CollectionHandleT ch, const ghobject_t &hoid) :
    os(os),
    ch(ch),
    hoid(hoid) {}
#else
  OSDriver(ObjectStoreT *os, CollectionHandleT ch, const ghobject_t &hoid) :
    os(os),
    ch(ch),
    hoid(hoid) {}
#endif

  int get_keys(
    const std::set<std::string> &keys,
    std::map<std::string, ceph::buffer::list> *out) override;
  int get_next(
    const std::string &key,
    std::pair<std::string, ceph::buffer::list> *next) override;
  int get_next_or_current(
    const std::string &key,
    std::pair<std::string, ceph::buffer::list> *next_or_current) override;
};

/**
 * SnapMapper
 *
 * Manages two mappings:
 *  1) hobject_t -> {snapid}
 *  2) snapid -> {hobject_t}
 *
 * We accomplish this using two sets of keys:
 *  1) OBJECT_PREFIX + obj.str() -> encoding of object_snaps
 *  2) MAPPING_PREFIX + poolid + snapid_t + obj.str() -> encoding of std::pair<snapid_t, obj>
 *
 * The on disk strings and encodings are implemented in to_raw, to_raw_key,
 * from_raw, to_object_key.
 *
 * The object -> {snapid} mapping is primarily included so that the
 * SnapMapper state can be verified against the external PG state during
 * scrub etc.
 *
 * The 2) mapping is arranged such that all objects in a particular
 * snap will sort together, and so that all objects in a pg for a
 * particular snap will group under up to 8 prefixes.
 */
class SnapMapper : public Scrub::SnapMapReaderI {
  friend class MapperVerifier; // unit-test support
  friend class DirectMapper; // unit-test support
  friend class ScrubberRunTest; // unit-test support
  friend std::ostream& operator<<(std::ostream &lhs, const SnapMapper &sm);

public:
  CephContext* cct;
  struct object_snaps {
    hobject_t oid;
    std::set<snapid_t> snaps;
    object_snaps(hobject_t oid, const std::set<snapid_t> &snaps)
      : oid(oid), snaps(snaps) {}
    object_snaps() {}
    void encode(ceph::buffer::list &bl) const;
    void decode(ceph::buffer::list::const_iterator &bp);
    void dump(ceph::Formatter *f) const;
    static std::list<object_snaps> generate_test_instances();
  };

  struct Mapping {
    snapid_t snap;
    hobject_t hoid;
    explicit Mapping(const std::pair<snapid_t, hobject_t> &in)
      : snap(in.first), hoid(in.second) {}
    Mapping() : snap(0) {}
    void encode(ceph::buffer::list &bl) const {
      ENCODE_START(1, 1, bl);
      encode(snap, bl);
      encode(hoid, bl);
      ENCODE_FINISH(bl);
    }
    void decode(ceph::buffer::list::const_iterator &bl) {
      DECODE_START(1, bl);
      decode(snap, bl);
      decode(hoid, bl);
      DECODE_FINISH(bl);
    }
    void dump(ceph::Formatter *f) const {
      f->dump_unsigned("snap", snap);
      f->dump_stream("hoid") << hoid;
    }
    static std::list<Mapping> generate_test_instances() {
      std::list<Mapping> o;
      o.emplace_back();
      o.emplace_back();
      o.back().snap = 1;
      o.back().hoid = hobject_t(object_t("objname"), "key", 123, 456, 0, "");
      return o;
    }
  };

#ifndef WITH_CRIMSON
  struct Scrubber {
    CephContext *cct;
    ObjectStore *store;
    ObjectStore::CollectionHandle ch;
    ghobject_t mapping_hoid;
    ghobject_t purged_snaps_hoid;

    int64_t pool;
    snapid_t begin, end;

    bool _parse_p(std::string_view key, std::string_view value);

    Mapping mapping;
    shard_id_t shard;

    bool _parse_m(std::string_view key, std::string_view value);

    std::vector<std::tuple<int64_t, snapid_t, uint32_t, shard_id_t>> stray;

    /// if set (by another thread) while run() is walking the keys, run()
    /// stops early, and sets 'aborted'
    const std::atomic<bool>* abort_requested;
    /// true if run() stopped before scanning all the mapping keys: 'stray'
    /// may then be incomplete
    bool aborted{false};

    Scrubber(
      CephContext *cct,
      ObjectStore *store,
      ObjectStore::CollectionHandle& ch,
      ghobject_t mapping_hoid,
      ghobject_t purged_snaps_hoid,
      const std::atomic<bool>* abort_requested = nullptr)
      : cct(cct),
	store(store),
	ch(ch),
	mapping_hoid(mapping_hoid),
	purged_snaps_hoid(purged_snaps_hoid),
	abort_requested(abort_requested) {}

    void run();

  private:
    bool should_abort() {
      if (abort_requested &&
	  abort_requested->load(std::memory_order_relaxed)) {
	aborted = true;
      }
      return aborted;
    }
  };
#endif

  static void record_purged_snaps(
    CephContext *cct,
    OSDriver& backend,
    OSDriver::OSTransaction&& txn,
    std::map<epoch_t,mempool::osdmap::map<int64_t,snap_interval_set_t>> purged_snaps);

private:
  static int _lookup_purged_snap(
    CephContext *cct,
    OSDriver& backend,
    int64_t pool, snapid_t snap,
    snapid_t *begin, snapid_t *end);
  static void make_purged_snap_key_value(
    int64_t pool, snapid_t begin,
    snapid_t end, std::map<std::string,ceph::buffer::list> *m);
  static std::string make_purged_snap_key(int64_t pool, snapid_t last);

  // note: marked 'mutable', as functions as a cache and used in some 'const'
  // functions.
  mutable MapCacher::MapCacher<std::string, ceph::buffer::list> backend;

  static std::string get_prefix(int64_t pool, snapid_t snap);
  std::string to_raw_key(
    const std::pair<snapid_t, hobject_t> &to_map) const;

  std::string to_raw_key(snapid_t snap, const hobject_t& clone) const;

  std::pair<std::string, ceph::buffer::list> to_raw(
    const std::pair<snapid_t, hobject_t> &to_map) const;

  static std::pair<snapid_t, hobject_t> from_raw(
    const std::pair<std::string, ceph::buffer::list> &image);

  static std::pair<snapid_t, hobject_t> from_raw(
    const ceph::buffer::list& image);

  std::string to_object_key(const hobject_t &hoid) const;

  int get_snaps(const hobject_t &oid, object_snaps *out) const;

  std::set<std::string> to_raw_keys(
    const hobject_t &clone,
    const std::set<snapid_t> &snaps) const;

  void set_snaps(
    const hobject_t &oid,
    const object_snaps &out,
    MapCacher::Transaction<std::string, ceph::buffer::list> *t);

  void clear_snaps(
    const hobject_t &oid,
    MapCacher::Transaction<std::string, ceph::buffer::list> *t);

  // True if hoid belongs in this mapping based on mask_bits and match
  bool check(const hobject_t &hoid) const;

  int _remove_oid(
    const hobject_t &oid,    ///< [in] oid to remove
    MapCacher::Transaction<std::string, ceph::buffer::list> *t ///< [out] transaction
    );

  /// Get snaps (as an 'object_snaps' object) for oid
  tl::expected<object_snaps, SnapMapReaderI::result_t> get_snaps_common(
    const hobject_t &hoid) const;

  /// \returns vector with the first objects with @snap as a snap
  std::vector<hobject_t> get_objects_by_prefixes(
    snapid_t snap,
    unsigned max);

  std::set<std::string>           prefixes;
  // maintain a current active prefix
  std::set<std::string>::iterator prefix_itr;
  // associate the active prefix with a snap
  snapid_t                        prefix_itr_snap;

  // reset the prefix iterator to the first prefix hash
  void reset_prefix_itr(snapid_t snap, const char *s);
 public:
  static std::string make_shard_prefix(shard_id_t shard) {
    if (shard == shard_id_t::NO_SHARD)
      return std::string();
    char buf[20];
    int r = snprintf(buf, sizeof(buf), ".%x", (int)shard);
    ceph_assert(r < (int)sizeof(buf));
    return std::string(buf, r) + '_';
  }

  static bool is_mapping(const std::string &to_test);

  uint32_t mask_bits;
  const uint32_t match;
  std::string last_key_checked;
  const int64_t pool;
  const shard_id_t shard;
  const std::string shard_prefix;
  /// remove mapping keys with the single-delete hint while this is true
  const std::atomic<bool> *single_delete_mappings;
  bool use_single_delete() const {
    return single_delete_mappings &&
      single_delete_mappings->load(std::memory_order_relaxed);
  }
  SnapMapper(
    CephContext* cct,
    MapCacher::StoreDriver<std::string, ceph::buffer::list> *driver,
    uint32_t match,  ///< [in] pgid
    uint32_t bits,   ///< [in] current split bits
    int64_t pool,    ///< [in] pool
    shard_id_t shard, ///< [in] shard
    const std::atomic<bool> *single_delete = nullptr ///< [in] see start_single_delete
    );

#ifndef WITH_CRIMSON
  /**
   * osd_snap_mapper_single_delete applies only to an OSD created with it:
   * a mapping key removed with a regular delete and set again must not be
   * single-deleted. mkfs records the option in the store's meta. Once the
   * OSD starts without the option, or with bluestore_omap_single_delete
   * off, it removes mapping keys with regular deletes for good.
   */
  static int mkfs_single_delete(CephContext *cct, ObjectStore *store);
  static int start_single_delete(
    CephContext *cct,
    ObjectStore *store,
    bool follow_option, ///< [in] false: ignore osd_snap_mapper_single_delete
    std::atomic<bool> *single_delete ///< [out]
    );
  static int stop_single_delete(ObjectStore *store);
#endif

  /// Update bits in case of pg split or merge
  void update_bits(
    uint32_t new_bits  ///< [in] new split bits
    );

  /**
   * The key prefixes of the objects that belong to this PG. In a mapping
   * key, the prefix follows the pool and the snap (see
   * ceph::osd::purged_snaps::mapping_key_object()).
   * Crimson keeps a snap-mapper object per PG, and that object may hold
   * keys of objects that are no longer in the PG (following a PG split).
   */
  const std::set<std::string>& get_object_prefixes() const {
    return prefixes;
  }

  /**
   * The key prefixes of the objects of a PG (or of a shard of it).
   * In the keys of both mappings, one of these prefixes follows the
   * fixed part of the key (see is_key_under_prefixes()).
   */
  static std::set<std::string> make_object_prefixes(
    uint32_t bits,    ///< [in] the split bits of the PG
    uint32_t match,   ///< [in] the PG's seed
    int64_t pool,     ///< [in] pool
    shard_id_t shard  ///< [in] shard
    );

  /**
   * Is 'key' a key - of either the object-to-snaps or the snap-to-object
   * mapping - of an object under one of 'prefixes'?
   *
   * Used when a PG that has a snap-mapper object of its own (Crimson) is
   * split: the keys of the objects that move to the child PG must move
   * to the child's snap-mapper object.
   */
  static bool is_key_under_prefixes(
    std::string_view key,
    const std::set<std::string>& prefixes  ///< [in] see make_object_prefixes()
    );

  const std::set<std::string>::iterator get_prefix_itr() {
    return prefix_itr;
  }

  /// Flush pending snap-mapper writes into the provided transaction,
  /// then reset the MapCacher backend. This should be called on pg
  /// interval change to ensure in-flight snap-mapper state is persisted
  /// before the cache is cleared.
  void flush_and_reset_backend(
    MapCacher::Transaction<std::string, ceph::buffer::list> *t) {
    backend.flush_and_reset(t);
  }

  /// Update snaps for oid, empty new_snaps removes the mapping
  int update_snaps(
    const hobject_t &oid,       ///< [in] oid to update
    const std::set<snapid_t> &new_snaps, ///< [in] new snap std::set
    const std::set<snapid_t> *old_snaps, ///< [in] old snaps (for debugging)
    MapCacher::Transaction<std::string, ceph::buffer::list> *t ///< [out] transaction
    ); ///@ return error, 0 on success

  /// Add mapping for oid, must not already be mapped
  void add_oid(
    const hobject_t &oid,       ///< [in] oid to add
    const std::set<snapid_t>& new_snaps, ///< [in] snaps
    MapCacher::Transaction<std::string, ceph::buffer::list> *t ///< [out] transaction
    );

  /// Returns first object with snap as a snap
  std::optional<std::vector<hobject_t>> get_next_objects_to_trim(
    snapid_t snap,              ///< [in] snap to check
    unsigned max                ///< [in] max to get
    );  ///< @return nullopt if no more objects

  /// Remove mapping for oid
  int remove_oid(
    const hobject_t &oid,    ///< [in] oid to remove
    MapCacher::Transaction<std::string, ceph::buffer::list> *t ///< [out] transaction
    ); ///< @return error, -ENOENT if the object is not mapped

  /// Get snaps for oid
  int get_snaps(
    const hobject_t &oid,     ///< [in] oid to get snaps for
    std::set<snapid_t> *snaps ///< [out] snaps
    ) const; ///< @return error, -ENOENT if oid is not recorded

  void update_snap_map(
    const pg_log_entry_t& i,
    MapCacher::Transaction<std::string, ceph::buffer::list> *t);

  /// Get snaps for oid - alternative interface
  tl::expected<std::set<snapid_t>, SnapMapReaderI::result_t> get_snaps(
    const hobject_t &hoid) const final;

  /**
   * get_snaps_check_consistency
   *
   * Returns snaps for hoid as in get_snaps(), but additionally validates the
   * snap->hobject_t mappings ('SNA_' entries).
   */
  tl::expected<std::set<snapid_t>, SnapMapReaderI::result_t>
  get_snaps_check_consistency(const hobject_t &hoid) const final;
};
WRITE_CLASS_ENCODER(SnapMapper::object_snaps)
WRITE_CLASS_ENCODER(SnapMapper::Mapping)

inline std::ostream& operator<<(std::ostream& os, const SnapMapper& sm)
{
  os << fmt::format(" [pg_id:{:x}, match:{}, mask_bits:{}, "
                    "last_key_checked:{}, pool:{}, shard:{}, "
                    "shard_prefix: {}, prefixes: {}] ",
                    sm.match, sm.match, sm.mask_bits, sm.last_key_checked,
                    sm.pool, sm.shard.id, sm.shard_prefix, sm.prefixes);
  return os;
}

#endif
