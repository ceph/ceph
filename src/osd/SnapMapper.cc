// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "SnapMapper.h"

#include <algorithm>
#include <fmt/ranges.h>

#include "common/ceph_context.h"
#include "common/debug.h"
#include "global/global_context.h"
#include "osd/osd_types_fmt.h"
#include "SnapMapReaderI.h"
#include "osd/purged_snaps.h"

#define dout_context cct
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix *_dout << "snap_mapper "

using std::make_pair;
using std::map;
using std::pair;
using std::set;
using std::string;
using std::vector;

using ceph::decode;
using ceph::encode;
using ceph::timespan_str;
using result_t = Scrub::SnapMapReaderI::result_t;
using code_t = Scrub::SnapMapReaderI::result_t::code_t;
namespace purged_snaps = ceph::osd::purged_snaps;

static const std::string MAPPING_PREFIX{purged_snaps::mapping_prefix};
static const std::string OBJECT_PREFIX = "OBJ_";
static const std::string PURGED_SNAP_PREFIX{purged_snaps::row_prefix};

/*

  We have a bidirectional mapping, (1) from each snap+obj to object,
  sorted by snapshot, such that we can enumerate to identify all clones
  mapped to a particular snapshot, and (2) from object to snaps, so we
  can identify which reverse mappings exist for any given object (and,
  e.g., clean up on deletion).

  "SNA_"
  + ("%lld" % poolid) + "_"

  + ("%016x" % snapid) + "_"

  // shard_id formatting is skipped for shard_id_t::NO_SHARD (See: make_shard_prefix)
  + (".%x" % shard_id) + "_"

  + hobject_t::to_str() ("%llx.%8x.%lx.name...." % pool, hash, snap)

  -> SnapMapping::Mapping { snap, hoid }

  -----

  "OBJ_" +

  // shard_id formatting is skipped for shard_id_t::NO_SHARD (See: make_shard_prefix)
  + (".%x" % shard_id)

  + hobject_t::to_str()

   -> SnapMapper::object_snaps { oid, set<snapid_t> }

  -----

  Key formats when shard exists (EC):

  <SNA_><pool>_<snapid>_.<shardid>_<hobject_t::to_str()>

  <OBJ_>_.<shardid>_<hobject_t::to_str()>

  Otherwise, for shard_id_t::NO_SHARD (Replicated):

  <SNA_><pool>_<snapid>_<hobject_t::to_str()>

  <OBJ_>_<hobject_t::to_str()>


  */

#ifdef WITH_CRIMSON
#include "crimson/common/log.h"
#include "crimson/osd/pg_interval_interrupt_condition.h"
  template <typename ValuesT = void>
  using interruptible_future =
    ::crimson::interruptible::interruptible_future<
      ::crimson::osd::IOInterruptCondition, ValuesT>;
  using interruptor =
    ::crimson::interruptible::interruptor<
      ::crimson::osd::IOInterruptCondition>;

SET_SUBSYS(osd);
int OSDriver::get_keys(
  const std::set<std::string> &keys,
  std::map<std::string, ceph::buffer::list> *out)
{
  LOG_PREFIX("OSDriver::get_keys");
  DEBUG("");
  using crimson::os::FuturizedStore;
  return interruptor::green_get(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_get_values>(
    os,
    ch, hoid, keys, 0
  ).safe_then([out] (FuturizedStore::Shard::omap_values_t&& vals) {
    // just the difference in comparator (`std::less<>` in omap_values_t`)
    reinterpret_cast<FuturizedStore::Shard::omap_values_t&>(*out) = std::move(vals);
    return 0;
  }, FuturizedStore::Shard::read_errorator::all_same_way([] (auto& e) {
    ceph_assert(e.value() > 0);
    return -e.value();
  }))); // this requires seastar::thread
}

int OSDriver::get_next(
  const std::string &key,
  std::pair<std::string, ceph::buffer::list> *next)
{
  LOG_PREFIX("OSDriver::get_next");
  DEBUG("key {}", key);
  using crimson::os::FuturizedStore;
  ObjectStore::omap_iter_seek_t start_from{
    key,
    ObjectStore::omap_iter_seek_t::UPPER_BOUND
  };
  std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
    [FNAME, key, next] (std::string_view _key, std::string_view _value)
  {
    DEBUG("key {} got omap values", key);
    if (!SnapMapper::is_mapping(std::string(_key))) {
      DEBUG("key {} no more values", key);
      return ObjectStore::omap_iter_ret_t::NEXT;
    } else {
      DEBUG("returning next: {}, ", _key);
      ceph_assertf(_key > key,
        "Key order violation: input_key='%s' got_key='%s'",
         key.c_str(), std::string(_key).c_str());
      ceph::bufferlist bl;
      bl.append(_value);
      *next = std::make_pair(_key, bl);
      return ObjectStore::omap_iter_ret_t::STOP;
    }
  };
  return interruptor::green_get(
    crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_iterate>(
      os, ch, hoid, start_from, callback, 0, nullptr
    ).safe_then([FNAME, key] (auto ret) {
      if (ret == ObjectStore::omap_iter_ret_t::NEXT) {
        DEBUG("key {} no more values", key);
        return -ENOENT;
      }
      return 0; // found and Stopped
    }, FuturizedStore::Shard::read_errorator::all_same_way([FNAME] {
        DEBUG("saw error returning EINVAL");
        return -EINVAL;
      })
    )
  ); // this requires seastar::thread
}

int OSDriver::get_next_or_current(
  const std::string &key,
  std::pair<std::string, ceph::buffer::list> *next_or_current)
{
  LOG_PREFIX("OSDriver::get_next_or_current");
  DEBUG("key {}", key);
  using crimson::os::FuturizedStore;
  // let's try to get current first
  return interruptor::green_get(crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::omap_get_values>(
    os,
    ch, hoid, FuturizedStore::Shard::omap_keys_t{key}, 0
  ).safe_then([FNAME, &key, next_or_current] (FuturizedStore::Shard::omap_values_t&& vals) {
    DEBUG("returning {}", key);
    ceph_assert(vals.size() == 1);
    *next_or_current = std::make_pair(key, std::move(vals.begin()->second));
    return 0;
  }, FuturizedStore::Shard::read_errorator::all_same_way(
    [FNAME, next_or_current, &key, this] {
    DEBUG("no current, try next {}", key);
    // no current, try next
    return get_next(key, next_or_current);
  }))); // this requires seastar::thread
}
#else
int OSDriver::get_keys(
  const std::set<std::string> &keys,
  std::map<std::string, ceph::buffer::list> *out)
{
  return os->omap_get_values(ch, hoid, keys, out);
}

int OSDriver::get_next(
  const std::string &seek_key,
  std::pair<std::string, ceph::buffer::list> *next)
{
  using omap_iter_seek_t = ObjectStore::omap_iter_seek_t;
  const auto result = os->omap_iterate(
    ch, hoid,
    ObjectStore::omap_iter_seek_t{
      .seek_position = seek_key,
      .seek_type = omap_iter_seek_t::UPPER_BOUND
    },
    [next] (std::string_view key, std::string_view value) mutable {
      next->first = key;
      next->second.clear();
      next->second.append(value);
      return ObjectStore::omap_iter_ret_t::STOP;
    });
  if (result < 0) {
    ceph_abort();
  } else if (!result) {
    return -ENOENT;
  } else {
    return 0; // found and STOPped
  }
}

int OSDriver::get_next_or_current(
  const std::string &seek_key,
  std::pair<std::string, ceph::buffer::list> *next_or_current)
{
  using omap_iter_seek_t = ObjectStore::omap_iter_seek_t;
  const auto result = os->omap_iterate(
    ch, hoid,
    ObjectStore::omap_iter_seek_t{
      .seek_position = seek_key,
      .seek_type = omap_iter_seek_t::LOWER_BOUND
    },
    [next_or_current] (std::string_view key, std::string_view value) mutable {
      next_or_current->first = key;
      next_or_current->second.clear();
      next_or_current->second.append(value);
      return ObjectStore::omap_iter_ret_t::STOP;
    });
  if (result < 0) {
    ceph_abort();
  } else if (!result) {
    return -ENOENT;
  } else {
    return 0; // found and STOPped
  }
}
#endif // WITH_CRIMSON

  SnapMapper::SnapMapper(
    CephContext* cct,
    MapCacher::StoreDriver<std::string, ceph::buffer::list> *driver,
    uint32_t match,  ///< [in] pgid
    uint32_t bits,   ///< [in] current split bits
    int64_t pool,    ///< [in] pool
    shard_id_t shard, ///< [in] shard
    const std::atomic<bool> *single_delete
    )
    : cct(cct), backend(driver), mask_bits(bits), match(match), pool(pool),
      shard(shard), shard_prefix(make_shard_prefix(shard)),
      single_delete_mappings(single_delete)
  {
    dout(10) << *this << __func__ << dendl;
    update_bits(mask_bits);
  }

#ifndef WITH_CRIMSON
static const std::string single_delete_meta = "snap_mapper_single_delete";

int SnapMapper::mkfs_single_delete(CephContext *cct, ObjectStore *store)
{
  if (!cct->_conf.get_val<bool>("osd_snap_mapper_single_delete")) {
    return 0;
  }
  return store->write_meta(single_delete_meta, "1");
}

int SnapMapper::start_single_delete(
  CephContext *cct,
  ObjectStore *store,
  bool follow_option,
  std::atomic<bool> *single_delete)
{
  *single_delete = false;
  std::string val;
  if (store->read_meta(single_delete_meta, &val) < 0 || val != "1") {
    return 0;
  }
  if ((follow_option &&
       !cct->_conf.get_val<bool>("osd_snap_mapper_single_delete")) ||
      !cct->_conf->bluestore_omap_single_delete) {
    return stop_single_delete(store);
  }
  *single_delete = true;
  return 0;
}

int SnapMapper::stop_single_delete(ObjectStore *store)
{
  return store->write_meta(single_delete_meta, "0");
}
#endif

string SnapMapper::get_prefix(int64_t pool, snapid_t snap)
{
  static_assert(sizeof(pool) == 8, "assumed by the formatting code");
  return purged_snaps::make_mapping_prefix(pool, snap);
}

string SnapMapper::to_raw_key(
  const pair<snapid_t, hobject_t> &in) const
{
  return get_prefix(in.second.pool, in.first) + shard_prefix + in.second.to_str();
}

std::string SnapMapper::to_raw_key(snapid_t snap, const hobject_t &clone) const
{
  return get_prefix(clone.pool, snap) + shard_prefix + clone.to_str();
}

pair<string, ceph::buffer::list> SnapMapper::to_raw(
  const pair<snapid_t, hobject_t> &in) const
{
  ceph::buffer::list bl;
  encode(Mapping(in), bl);
  return make_pair(to_raw_key(in), bl);
}

pair<snapid_t, hobject_t> SnapMapper::from_raw(
  const pair<std::string, ceph::buffer::list> &image)
{
  using ceph::decode;
  Mapping map;
  ceph::buffer::list bl(image.second);
  auto bp = bl.cbegin();
  decode(map, bp);
  return make_pair(map.snap, map.hoid);
}

std::pair<snapid_t, hobject_t> SnapMapper::from_raw(
  const ceph::buffer::list &image)
{
  using ceph::decode;
  Mapping map;
  auto bp = image.cbegin();
  decode(map, bp);
  return make_pair(map.snap, map.hoid);
}

bool SnapMapper::is_mapping(const string &to_test)
{
  return to_test.compare(0, MAPPING_PREFIX.size(), MAPPING_PREFIX) == 0;
}

string SnapMapper::to_object_key(const hobject_t &hoid) const
{
  return OBJECT_PREFIX + shard_prefix + hoid.to_str();
}

void SnapMapper::object_snaps::encode(ceph::buffer::list &bl) const
{
  ENCODE_START(1, 1, bl);
  encode(oid, bl);
  encode(snaps, bl);
  ENCODE_FINISH(bl);
}

void SnapMapper::object_snaps::decode(ceph::buffer::list::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(oid, bl);
  decode(snaps, bl);
  DECODE_FINISH(bl);
}

void SnapMapper::object_snaps::dump(ceph::Formatter *f) const
{
  f->dump_stream("oid") << oid;
  f->dump_stream("snaps") << snaps;
}

auto SnapMapper::object_snaps::generate_test_instances() -> std::list<object_snaps>
{
  std::list<object_snaps> o;
  o.emplace_back();
  o.emplace_back();
  o.back().oid = hobject_t(sobject_t("name", CEPH_NOSNAP));
  o.back().snaps.insert(1);
  o.back().snaps.insert(2);
  return o;
}

bool SnapMapper::check(const hobject_t &hoid) const
{
  if (hoid.match(mask_bits, match)) {
    return true;
  }
  derr << __func__ << " " << hoid << " mask_bits " << mask_bits
       << " match 0x" << std::hex << match << std::dec << " is false"
       << dendl;
  return false;
}

int SnapMapper::get_snaps(const hobject_t &oid, object_snaps *out) const
{
  auto snaps = get_snaps_common(oid);
  if (snaps) {
    *out = *snaps;
    return 0;
  }
  switch (auto e = snaps.error(); e.code) {
    case code_t::backend_error:
      return e.backend_error;
    case code_t::not_found:
      return -ENOENT;
    case code_t::inconsistent:
      // As this is a legacy interface, we cannot surprise the user with
      // a new error code here.
      return -ENOENT;
    default:
      // Can't happen. Just to keep the compiler happy.
      ceph_abort("get_snaps_common() returned invalid error code");
  }
}

tl::expected<std::set<snapid_t>, Scrub::SnapMapReaderI::result_t>
SnapMapper::get_snaps(const hobject_t &oid) const
{
  auto snaps = get_snaps_common(oid);
  if (snaps) {
    return snaps->snaps;
  }
  return tl::unexpected(snaps.error());
}

tl::expected<SnapMapper::object_snaps, Scrub::SnapMapReaderI::result_t>
SnapMapper::get_snaps_common(const hobject_t &oid) const
{
  ceph_assert(check(oid));
  set<string> keys{to_object_key(oid)};
  dout(20) << fmt::format("{}: key string: {} oid:{}", __func__, keys, oid)
	   << dendl;

  map<string, ceph::buffer::list> got;
  int r = backend.get_keys(keys, &got);
  if (r < 0) {
    dout(10) << __func__ << " " << oid << " got err " << r << dendl;
    return tl::unexpected(result_t{code_t::backend_error, r});
  }
  if (got.empty()) {
    dout(10) << __func__ << " " << oid << " got.empty()" << dendl;
    return tl::unexpected(result_t{code_t::not_found, -ENOENT});
  }

  object_snaps out;
  auto bp = got.begin()->second.cbegin();
  try {
    decode(out, bp);
  } catch (...) {
    dout(1) << __func__ << ": " << oid << " decode failed" << dendl;
    return tl::unexpected(result_t{code_t::backend_error, -EIO});
  }

  dout(20) << __func__ << " " << oid << " " << out.snaps << dendl;
  if (out.snaps.empty()) {
    dout(1) << __func__ << " " << oid << " empty snapset" << dendl;
    ceph_assert(!cct->_conf->osd_debug_verify_snaps);
  }
  return out;
}

std::set<std::string> SnapMapper::to_raw_keys(
  const hobject_t &clone,
  const std::set<snapid_t> &snaps) const
{
  std::set<std::string> keys;
  for (auto snap : snaps) {
    keys.insert(to_raw_key(snap, clone));
  }
  dout(20) << fmt::format(
		"{}: clone:{} snaps:{} -> keys: {}", __func__, clone, snaps,
		keys)
	   << dendl;
  return keys;
}

tl::expected<std::set<snapid_t>, result_t>
SnapMapper::get_snaps_check_consistency(const hobject_t &hoid) const
{
  // derive the set of snaps from the 'OBJ_' entry
  auto obj_snaps = get_snaps(hoid);
  if (!obj_snaps) {
    return obj_snaps;
  }

  // make sure we have the expected set of SNA_ entries:
  // we have the clone oid and the set of snaps relevant to this clone.
  // Let's construct all expected SNA_ key, then fetch them.

  auto mapping_keys = to_raw_keys(hoid, *obj_snaps);
  map<string, ceph::buffer::list> kvmap;
  auto r = backend.get_keys(mapping_keys, &kvmap);
  if (r < 0) {
    dout(10) << fmt::format(
		  "{}: backend error ({}) for cobject {}", __func__, r, hoid)
	     << dendl;
    // that's a backend error, but for the SNA_ entries. Let's treat it as an
    // internal consistency error (although a backend error would have made
    // sense too).
    return tl::unexpected(result_t{code_t::inconsistent, r});
  }

  std::set<snapid_t> snaps_from_mapping;
  for (auto &[k, v] : kvmap) {
    dout(20) << __func__ << " " << hoid << " " << k << dendl;
    // extract the object ID from the value fetched for an SNA mapping key
    auto [sn, obj] = SnapMapper::from_raw(v);
    if (obj != hoid) {
      dout(1) << fmt::format(
		   "{}: unexpected object ID {} for key{} (expected {})",
		   __func__, obj, k, hoid)
	      << dendl;
      return tl::unexpected(result_t{code_t::inconsistent});
    }
    snaps_from_mapping.insert(sn);
  }

  if (snaps_from_mapping != *obj_snaps) {
    dout(10) << fmt::format(
		  "{}: hoid:{} -> mapper internal inconsistency ({} vs {})",
		  __func__, hoid, *obj_snaps, snaps_from_mapping)
	     << dendl;
    return tl::unexpected(result_t{code_t::inconsistent});
  }
  dout(10) << fmt::format(
		"{}: snaps for {}: {}", __func__, hoid, snaps_from_mapping)
	   << dendl;
  return obj_snaps;
}

void SnapMapper::clear_snaps(
  const hobject_t &oid,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  dout(10) << __func__ << " " << oid << dendl;
  ceph_assert(check(oid));
  set<string> to_remove;
  to_remove.insert(to_object_key(oid));
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    for (auto& i : to_remove) {
      dout(20) << __func__ << "::rm " << i << dendl;
    }
  }
  backend.remove_keys(to_remove, t);
}

void SnapMapper::set_snaps(
  const hobject_t &oid,
  const object_snaps &in,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  ceph_assert(check(oid));
  map<string, ceph::buffer::list> to_set;
  ceph::buffer::list bl;
  encode(in, bl);
  to_set[to_object_key(oid)] = bl;
  dout(20) << __func__ << " " << oid << " " << in.snaps << dendl;
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    for (auto& i : to_set) {
      dout(20) << __func__ << "::set " << i.first << dendl;
    }
  }
  backend.set_keys(to_set, t);
}

std::set<std::string> SnapMapper::make_object_prefixes(
  uint32_t bits,
  uint32_t match,
  int64_t pool,
  shard_id_t shard)
{
  const auto shard_prefix = make_shard_prefix(shard);
  std::set<std::string> prefixes;
  for (const auto& hash_prefix : hobject_t::get_prefixes(bits, match, pool)) {
    prefixes.insert(shard_prefix + hash_prefix);
  }
  return prefixes;
}

/*
 * Does this snap mapper key belong to an object of a specific PG? The
 * PG is identified by the key prefixes of its objects (see
 * make_object_prefixes()). The answer is based on the text of the key
 * alone: the value is not decoded, and is not checked against the key.
 *
 * The keys of both mappings end with the same text - the (optional)
 * shard, followed by the object (hobject_t::to_str()):
 *
 *  object -> its snaps:
 *    "OBJ_" + [shard] + object
 *    e.g. OBJ_.1_0000000000000014.76543210.14.test%uobject..
 *
 *  snap -> object:
 *    "SNA_" + pool + "_" + snap (16 hex digits) + "_" + [shard] + object
 *    e.g. SNA_20_0000000000000019_.1_0000000000000014.76543210.14.test%uobject..
 *
 * The text of an object starts with its pool (16 hex digits), a dot, and
 * the object's hash with its nibbles reversed. As the hash is reversed,
 * all the objects of a PG start with one of a small set of strings: the
 * PG's prefixes. There are up to 8 of them, as split bits that do not end
 * on a nibble boundary require multiple hex prefixes.
 *
 * For example: the hash of the object above is 0x01234567. With 5 split
 * bits, its low bits are 0x07. Thus, the key is under the prefixes of the
 * PG with seed 0x07, and is not under those of the PG with seed 0x17
 * (which is the child of PG 0x07, when splitting from 4 to 5 bits).
 *
 * Keys that are of neither mapping (e.g. the "PSN_" purged snaps
 * records), and malformed keys, are under no prefix.
 */
bool SnapMapper::is_key_under_prefixes(
  std::string_view key,
  const std::set<std::string>& prefixes)
{
  // step 1: skip the fixed part of the key. What is left is the
  // (optional) shard and the object.
  if (key.starts_with(OBJECT_PREFIX)) {
    key.remove_prefix(OBJECT_PREFIX.size());
  } else if (key.starts_with(MAPPING_PREFIX)) {
    // skip the pool and the snap. Nothing is left of a malformed key.
    key = purged_snaps::mapping_key_object(key);
    if (key.empty()) {
      return false;
    }
  } else {
    return false;
  }

  // step 2: is what is left under one of the prefixes?
  return std::ranges::any_of(prefixes, [key](const auto& prefix) {
    return key.starts_with(prefix);
  });
}

void SnapMapper::update_bits(
  uint32_t new_bits)  ///< [in] new split bits
{
    dout(20) << *this << __func__ << " new_bits: " << new_bits << dendl;
    mask_bits = new_bits;
    prefixes = make_object_prefixes(mask_bits, match, pool, shard);
    dout(20) << *this <<__func__ << " prefix updated" << dendl;

    reset_prefix_itr(CEPH_NOSNAP, "update_bits");
  }

int SnapMapper::update_snaps(
  const hobject_t &oid,
  const set<snapid_t> &new_snaps,
  const set<snapid_t> *old_snaps_check,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  dout(20) << *this << __func__ << " " << oid << " " << new_snaps
	   << " was " << (old_snaps_check ? *old_snaps_check : set<snapid_t>())
	   << dendl;
  ceph_assert(check(oid));
  if (new_snaps.empty())
    return remove_oid(oid, t);

  object_snaps out;
  int r = get_snaps(oid, &out);
  // Tolerate missing keys but not disk errors
  if (r < 0 && r != -ENOENT)
    return r;
  if (r == -ENOENT) {
    // Recently recovered replicas may observe missing snap-mapper state.
    // Avoid creating an inconsistent state (OBJ_ without matching SNA_ entries) that
    // would be detected by scrub later on - instead rebuild the mapping from scratch.
    dout(10) << fmt::format("{}: {} no existing snap mapping, creating for {}",
	       __func__, oid, new_snaps) << dendl;
    add_oid(oid, new_snaps, t);
    return 0;
  }
  if (old_snaps_check)
    ceph_assert(out.snaps == *old_snaps_check);

  object_snaps in(oid, new_snaps);
  set_snaps(oid, in, t);

  set<string> to_remove;
  for (set<snapid_t>::iterator i = out.snaps.begin();
       i != out.snaps.end();
       ++i) {
    if (!new_snaps.count(*i)) {
      to_remove.insert(to_raw_key(make_pair(*i, oid)));
    }
  }
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    for (auto& i : to_remove) {
      dout(20) << __func__ << " rm " << i << dendl;
    }
  }
  backend.remove_keys(to_remove, t, use_single_delete());
  return 0;
}

void SnapMapper::add_oid(
  const hobject_t &oid,
  const set<snapid_t>& snaps,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  dout(20) << __func__ << " " << oid << " " << snaps << dendl;
  ceph_assert(!snaps.empty());
  ceph_assert(check(oid));
  {
    object_snaps out;
    int r = get_snaps(oid, &out);
    if (r != -ENOENT) {
      derr << *this << __func__ << " found existing snaps mapped on " << oid
	   << ", removing" << dendl;
      ceph_assert(!cct->_conf->osd_debug_verify_snaps);
      remove_oid(oid, t);
    }
  }

  object_snaps _snaps(oid, snaps);
  set_snaps(oid, _snaps, t);

  map<string, ceph::buffer::list> to_add;
  for (set<snapid_t>::iterator i = snaps.begin();
       i != snaps.end();
       ++i) {
    to_add.insert(to_raw(make_pair(*i, oid)));
  }
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    for (auto& i : to_add) {
      dout(20) << *this << __func__ << " set " << i.first << dendl;
    }
  }
  backend.set_keys(to_add, t);
}

// reset the prefix iterator to the first prefix hash
void SnapMapper::reset_prefix_itr(snapid_t snap, const char *s)
{
  if (prefix_itr_snap == CEPH_NOSNAP) {
    dout(10) << *this << __func__ << "::from <CEPH_NOSNAP> to <" << snap << "> ::" << s << dendl;
  }
  else if (snap == CEPH_NOSNAP) {
    dout(10) << *this << __func__ << "::from <"<< prefix_itr_snap << "> to <CEPH_NOSNAP> ::" << s << dendl;
  }
  else if (prefix_itr_snap == snap) {
    dout(10) << *this << __func__ << "::with the same snapid <" << snap << "> ::" << s << dendl;
  }
  else {
    // This is unexpected!!
    dout(10) << *this << __func__ << "::from <"<< prefix_itr_snap << "> to <" << snap << "> ::" << s << dendl;
  }
  prefix_itr_snap = snap;
  prefix_itr      = prefixes.begin();
}

vector<hobject_t> SnapMapper::get_objects_by_prefixes(
  snapid_t snap,
  unsigned max)
{
  vector<hobject_t> out;
  out.reserve(max);

  /// maintain the prefix_itr between calls to avoid searching depleted prefixes
  for ( ; prefix_itr != prefixes.end(); prefix_itr++) {
    const string prefix(get_prefix(pool, snap) + *prefix_itr);
    string pos = prefix;
    while (out.size() < max) {
      pair<string, ceph::buffer::list> next;
      // access RocksDB (an expensive operation!)
      int r = backend.get_next(pos, &next);
      dout(20) << *this << __func__ << " get_next(" << pos << ") returns " << r
	       << " " << next.first << dendl;
      if (r != 0) {
	return out; // Done
      }

      ceph_assert(is_mapping(next.first));

      if (next.first.compare(0, prefix.size(), prefix) != 0) {
	// TBD: we access the DB twice for the first object of each iterator...
	dout(20) << fmt::format("{}: breaking, prefix expected {} got key {} with a different prefix",
	                        __func__, prefix, next.first)
	         << dendl;
	break; // Done with this prefix
      }

      dout(20) <<  *this << __func__ << " found " << next.first << dendl;
      pair<snapid_t, hobject_t> next_decoded(from_raw(next));
      ceph_assert(next_decoded.first == snap);
      ceph_assert(check(next_decoded.second));
      out.emplace_back(std::move(next_decoded.second));

      pos = next.first;
    }

    if (out.size() >= max) {
      dout(20) << *this << fmt::format("{}: reached max of: {} returning",
                                       __func__, out.size())
               << dendl;
      return out;
    }
  }
  return out;
}

std::optional<vector<hobject_t>> SnapMapper::get_next_objects_to_trim(
  snapid_t snap,
  unsigned max)
{
  dout(20) << *this << __func__ << "snapid=" << snap << dendl;

  // if max would be 0, we return ENOENT and the caller would mistakenly
  // trim the snaptrim queue
  ceph_assert(max > 0);

  // The prefix_itr is bound to a prefix_itr_snap so if we trim another snap
  // we must reset the prefix_itr (should not happen normally)
  if (prefix_itr_snap != snap) {
    if (prefix_itr_snap == CEPH_NOSNAP) {
      reset_prefix_itr(snap, "Trim begins");
    }
    else {
      reset_prefix_itr(snap, "Unexpected snap change");
    }
  }

  // when reaching the end of the DB reset the prefix_ptr and verify
  // we didn't miss objects which were added after we started trimming
  // This should never happen in reality because the snap was logically deleted
  // before trimming starts (and so no new clone-objects could be added)
  // For more info see PG::filter_snapc()
  //
  // We still like to be extra careful and run one extra loop over all prefixes
  auto objs = get_objects_by_prefixes(snap, max);
  if (unlikely(objs.size() == 0)) {
    reset_prefix_itr(snap, "Second pass trim");
    objs = get_objects_by_prefixes(snap, max);

    if (unlikely(objs.size() > 0)) {
      derr << *this << __func__ << " New Clone-Objects were added to Snap " << snap
	   << " after trimming was started" << dendl;
    }
    reset_prefix_itr(CEPH_NOSNAP, "Trim was completed successfully");
  }

  if (objs.size() == 0) {
    return std::nullopt;
  } else {
    return objs;
  }
}


int SnapMapper::remove_oid(
  const hobject_t &oid,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  dout(10) << *this << __func__ << " " << oid << dendl;
  ceph_assert(check(oid));
  return _remove_oid(oid, t);
}

int SnapMapper::_remove_oid(
  const hobject_t &oid,
  MapCacher::Transaction<std::string, ceph::buffer::list> *t)
{
  dout(20) << *this << __func__ << " " << oid << dendl;
  object_snaps out;
  int r = get_snaps(oid, &out);
  if (r < 0)
    return r;

  clear_snaps(oid, t);

  set<string> to_remove;
  for (set<snapid_t>::iterator i = out.snaps.begin();
       i != out.snaps.end();
       ++i) {
    to_remove.insert(to_raw_key(make_pair(*i, oid)));
  }
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    for (auto& i : to_remove) {
      dout(20) << *this << __func__ << "::rm " << i << dendl;
    }
  }
  backend.remove_keys(to_remove, t, use_single_delete());
  return 0;
}

int SnapMapper::get_snaps(
  const hobject_t &oid,
  std::set<snapid_t> *snaps) const
{
  ceph_assert(check(oid));
  object_snaps out;
  int r = get_snaps(oid, &out);
  if (r < 0)
    return r;
  if (snaps)
    snaps->swap(out.snaps);
  return 0;
}

void SnapMapper::update_snap_map(
  const pg_log_entry_t& i,
  MapCacher::Transaction<std::string, ceph::buffer::list> *_t)
{
  ceph_assert(i.soid.snap < CEPH_MAXSNAP);
  dout(20) << __func__ << " " << i << dendl;
  if (i.is_delete()) {
    int r = remove_oid(
      i.soid,
      _t);
    if (r)
      dout(20) << *this << __func__ << " remove_oid " << i.soid << " failed with " << r << dendl;
    // On removal tolerate missing key corruption
    ceph_assert(r == 0 || r == -ENOENT);
  } else if (i.is_update()) {
    ceph_assert(i.snaps.length() > 0);
    std::vector<snapid_t> snaps;
    bufferlist snapbl = i.snaps;
    auto p = snapbl.cbegin();
    try {
      decode(snaps, p);
    } catch (...) {
      dout(20) << *this << __func__ << " decode snaps failure on " << i << dendl;
      snaps.clear();
    }
    std::set<snapid_t> _snaps(snaps.begin(), snaps.end());

    if (i.is_clone() || i.is_promote()) {
      add_oid(
        i.soid,
        _snaps,
        _t);
    } else if (i.is_modify() || i.is_replace()) {
      int r = update_snaps(
        i.soid,
        _snaps,
        0,
        _t);
      ceph_assert(r == 0);
    } else {
      ceph_assert(i.is_clean());
    }
  }
}

// -- purged snaps --

string SnapMapper::make_purged_snap_key(int64_t pool, snapid_t last)
{
  return purged_snaps::make_key(pool, last);
}

void SnapMapper::make_purged_snap_key_value(
  int64_t pool, snapid_t begin, snapid_t end, map<string,ceph::buffer::list> *m)
{
  const purged_snaps::interval_t iv{pool, begin, end};
  (*m)[purged_snaps::make_key(iv)] = purged_snaps::encode_value(iv);
}

int SnapMapper::_lookup_purged_snap(
  CephContext *cct,
  OSDriver& backend,
  int64_t pool, snapid_t snap,
  snapid_t *begin, snapid_t *end)
{
  string k = make_purged_snap_key(pool, snap);
  std::pair<std::string, ceph::buffer::list> kv;
  if (auto ret = backend.get_next_or_current(k, &kv); ret == -ENOENT) {
    dout(20) << __func__ << " pool " << pool << " snap " << snap
	     << " key '" << k << "' lower_bound not found" << dendl;
    return -ENOENT;
  }
  if (kv.first.find(PURGED_SNAP_PREFIX) != 0) {
    dout(20) << __func__ << " pool " << pool << " snap " << snap
	     << " key '" << k << "' lower_bound got mismatched prefix '"
	     << kv.first << "'" << dendl;
    return -ENOENT;
  }
  ceph::buffer::list v = kv.second;
  auto p = v.cbegin();
  int64_t gotpool;
  decode(gotpool, p);
  decode(*begin, p);
  decode(*end, p);
  if (gotpool != pool) {
    dout(20) << __func__ << " got wrong pool " << gotpool << dendl;
    return -ENOENT;
  }
  if (snap < *begin || snap >= *end) {
    dout(20) << __func__ << " pool " << pool << " snap " << snap
	     << " found [" << *begin << "," << *end << "), no overlap" << dendl;
    return -ENOENT;
  }
  return 0;
}

void SnapMapper::record_purged_snaps(
  CephContext *cct,
  OSDriver& backend,
  OSDriver::OSTransaction&& txn,
  map<epoch_t,mempool::osdmap::map<int64_t,snap_interval_set_t>> purged_snaps)
{
  dout(10) << __func__ << " purged_snaps " << purged_snaps << dendl;
  map<string,ceph::buffer::list> m;
  set<string> rm;
  for (auto& [epoch, bypool] : purged_snaps) {
    // index by (pool, snap)
    for (auto& [pool, snaps] : bypool) {
      for (auto i = snaps.begin();
	   i != snaps.end();
	   ++i) {
	snapid_t begin = i.get_start();
	snapid_t end = i.get_end();
	snapid_t before_begin, before_end;
	snapid_t after_begin, after_end;
	int b = _lookup_purged_snap(cct, backend,
				    pool, begin - 1, &before_begin, &before_end);
	int a = _lookup_purged_snap(cct, backend,
				    pool, end, &after_begin, &after_end);
	if (!b && !a) {
	  dout(10) << __func__
		   << " [" << begin << "," << end << ") - joins ["
		   << before_begin << "," << before_end << ") and ["
		   << after_begin << "," << after_end << ")" << dendl;
	  // erase only the begin record; we'll overwrite the end one
	  rm.insert(make_purged_snap_key(pool, before_end - 1));
	  make_purged_snap_key_value(pool, before_begin, after_end, &m);
	} else if (!b) {
	  dout(10) << __func__
		   << " [" << begin << "," << end << ") - join with earlier ["
		   << before_begin << "," << before_end << ")" << dendl;
	  rm.insert(make_purged_snap_key(pool, before_end - 1));
	  make_purged_snap_key_value(pool, before_begin, end, &m);
	} else if (!a) {
	  dout(10) << __func__
		   << " [" << begin << "," << end << ") - join with later ["
		   << after_begin << "," << after_end << ")" << dendl;
	  // overwrite after record
	  make_purged_snap_key_value(pool, begin, after_end, &m);
	} else {
	  make_purged_snap_key_value(pool, begin, end, &m);
	}
      }
    }
  }
  txn.remove_keys(rm);
  txn.set_keys(m);
  dout(10) << __func__ << " rm " << rm.size() << " keys, set " << m.size()
	   << " keys" << dendl;
}


#ifndef WITH_CRIMSON
bool SnapMapper::Scrubber::_parse_p(std::string_view key, std::string_view value)
{
  if (key.find(PURGED_SNAP_PREFIX) != 0) {
    pool = -1;
    return false;
  }
  ceph::buffer::list v;
  v.append(value);
  auto p = v.cbegin();
  ceph::decode(pool, p);
  ceph::decode(begin, p);
  ceph::decode(end, p);
  dout(20) << __func__ << " purged_snaps pool " << pool
	   << " [" << begin << "," << end << ")" << dendl;
  return true;
}

bool SnapMapper::Scrubber::_parse_m(
  std::string_view key,
  std::string_view value)
{
  if (key.find(MAPPING_PREFIX) != 0) {
    return false;
  }
  ceph::bufferlist v;
  v.append(value); // create_static if decoding if anyhow visible a flamegraph
  auto p = v.cbegin();
  mapping.decode(p);

  {
    unsigned long long p, s;
    long sh;
    int r = sscanf(key.data(), "SNA_%lld_%llx_.%lx", &p, &s, &sh);
    if (r != 3) {
      shard = shard_id_t::NO_SHARD;
    } else {
      shard = shard_id_t(sh);
    }
  }
  dout(20) << __func__ << " mapping pool " << mapping.hoid.pool
	   << " snap " << mapping.snap
	   << " shard " << shard
	   << " " << mapping.hoid << dendl;
  return true;
}

namespace {
// one purged_snaps interval; sorted and merged by (pool, begin) in
// Scrubber::run()
struct purged_range_t {
  int64_t pool;
  snapid_t begin;
  snapid_t end;
  bool operator<(const purged_range_t& o) const {
    return std::tie(pool, begin) < std::tie(o.pool, o.begin);
  }
};
}

void SnapMapper::Scrubber::run()
{
  dout(10) << __func__ << dendl;
  if (should_abort()) {
    dout(10) << __func__ << " aborted" << dendl;
    return;
  }

  // Collect the purged_snaps rows up front, then walk the mapping keys
  // once: O(M log P) instead of a fresh purged_snaps omap walk per
  // mapping key, O(M*P). The on-disk key order is not numeric in the
  // pool (decimal string), so sort numerically by (pool, begin); rows
  // of one pool may overlap or touch on disk (record_purged_snaps()
  // merges a new interval only with rows already on disk, so
  // intervals carried in one call do not see each other), so merge
  // same-pool rows into disjoint ranges: one binary search per
  // mapping key, and the last row that starts at or before the snap
  // is the only one that can cover it.
  std::vector<purged_range_t> purged;
  const auto result = store->omap_iterate(
    ch, purged_snaps_hoid,
    ObjectStore::omap_iter_seek_t{
      .seek_position = PURGED_SNAP_PREFIX,
      .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND
    },
    [this, &purged] (std::string_view key, std::string_view value) mutable {
      if (should_abort() || !_parse_p(key, value)) {
        return ObjectStore::omap_iter_ret_t::STOP;
      }
      purged.push_back({pool, begin, end});
      return ObjectStore::omap_iter_ret_t::NEXT;
    });
  if (result < 0) {
    derr << "omap_iterate() on purged_snaps_hoid returns " << result << dendl;
    return;
  }
  if (aborted) {
    dout(10) << __func__ << " aborted" << dendl;
    return;
  }
  if (purged.empty()) {
    dout(10) << __func__ << " no purged_snaps, rest ok" << dendl;
    return;
  }
  std::sort(purged.begin(), purged.end());
  // merge overlapping and adjacent same-pool rows; the ranges stay
  // sorted by (pool, begin) and become disjoint
  size_t n = 0;
  for (size_t i = 1; i < purged.size(); ++i) {
    if (purged[i].pool == purged[n].pool &&
        purged[i].begin <= purged[n].end) {
      purged[n].end = std::max(purged[n].end, purged[i].end);
    } else {
      purged[++n] = purged[i];
    }
  }
  purged.resize(n + 1);

  store->omap_iterate(
    ch, mapping_hoid,
    ObjectStore::omap_iter_seek_t{
      .seek_position = MAPPING_PREFIX,
      .seek_type = ObjectStore::omap_iter_seek_t::UPPER_BOUND
    },
    [this, &purged] (std::string_view key, std::string_view value) mutable {
      if (should_abort() || !_parse_m(key, value)) {
        return ObjectStore::omap_iter_ret_t::STOP;
      }
      // O(log P): the merged rows are disjoint, so the last row that
      // starts at or before this mapping's snap is the only one that
      // can cover it
      auto it = std::upper_bound(purged.begin(), purged.end(),
                                 purged_range_t{mapping.hoid.pool,
                                                mapping.snap, 0});
      const purged_range_t *covering = nullptr;
      if (it != purged.begin()) {
        --it;
        if (it->pool == mapping.hoid.pool && mapping.snap < it->end) {
          covering = &*it;
        }
      }
      if (!covering) {
        // ok
        dout(20) << fmt::format(
                      "{} ok {} snap {} not in any purged_snaps interval",
                      __func__, mapping.hoid, mapping.snap)
                 << dendl;
      } else {
        // invalid
        dout(10) << fmt::format(
                      "{} stray {} snap {} in pool {} shard {} purged_snaps "
                      "[{}, {})",
                      __func__, mapping.hoid, mapping.snap, mapping.hoid.pool,
                      shard, covering->begin, covering->end)
                 << dendl;
        stray.emplace_back(std::tuple<int64_t,snapid_t,uint32_t,shard_id_t>(
                           mapping.hoid.pool, mapping.snap,
                           mapping.hoid.get_hash(), shard
                           ));
      }
      return ObjectStore::omap_iter_ret_t::NEXT;
    });
  dout(10) << __func__ << (aborted ? " aborted" : " end") << ", found "
	   << stray.size() << " stray" << dendl;
}
#endif // !WITH_CRIMSON
