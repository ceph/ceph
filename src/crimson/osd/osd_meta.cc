// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd_meta.h"

#include <fmt/format.h>
#include <fmt/ostream.h>

#include "common/hobject_fmt.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"
#include "os/Transaction.h"
#include "osd/OSDMap.h"

SET_SUBSYS(osd);

using std::string;
namespace purged_snaps = ceph::osd::purged_snaps;

void OSDMeta::create(ceph::os::Transaction& t)
{
  t.create_collection(coll->get_cid(), 0);
}

void OSDMeta::store_map(ceph::os::Transaction& t,
                        epoch_t e, const bufferlist& m)
{
  t.write(coll->get_cid(), osdmap_oid(e), 0, m.length(), m);
}

void OSDMeta::store_inc_map(ceph::os::Transaction& t,
                        epoch_t e, const bufferlist& m)
{
  t.write(coll->get_cid(), inc_osdmap_oid(e), 0, m.length(), m);
}

void OSDMeta::remove_map(ceph::os::Transaction& t, epoch_t e)
{
  t.remove(coll->get_cid(), osdmap_oid(e));
}

void OSDMeta::remove_inc_map(ceph::os::Transaction& t, epoch_t e)
{
  t.remove(coll->get_cid(), inc_osdmap_oid(e));
}

seastar::future<bufferlist> OSDMeta::load_map(epoch_t e)
{
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
                    store, coll,
                    osdmap_oid(e), 0, 0,
                    CEPH_OSD_OP_FLAG_FADVISE_WILLNEED).handle_error(
    read_errorator::assert_all("{} read gave enoent on {}",
                                   __func__, osdmap_oid(e)));
}

read_errorator::future<ceph::bufferlist> OSDMeta::load_inc_map(epoch_t e)
{
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
                    store, coll,
                    inc_osdmap_oid(e), 0, 0,
                    CEPH_OSD_OP_FLAG_FADVISE_WILLNEED);
}

void OSDMeta::store_superblock(ceph::os::Transaction& t,
                               const OSDSuperblock& superblock)
{
  bufferlist bl;
  encode(superblock, bl);
  t.write(coll->get_cid(), superblock_oid(), 0, bl.length(), bl);
}

OSDMeta::load_superblock_ret OSDMeta::load_superblock()
{
  LOG_PREFIX(OSDMeta::load_superblock);
  DEBUG("");
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
    store,
    coll, superblock_oid(), 0, 0, 0
  ).safe_then([FNAME] (bufferlist&& bl) {
    DEBUG("successfully read superblock");
    auto p = bl.cbegin();
    OSDSuperblock superblock;
    DEBUG("decoding superblock bufferlist");
    decode(superblock, p);
    return seastar::make_ready_future<OSDSuperblock>(std::move(superblock));
  });
}

seastar::future<std::tuple<pg_pool_t,
			   std::string,
			   OSDMeta::ec_profile_t>>
OSDMeta::load_final_pool_info(int64_t pool) {
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::read>(
                     store, coll, final_pool_info_oid(pool),
                     0, 0, 0).safe_then([] (bufferlist&& bl) {
    auto p = bl.cbegin();
    pg_pool_t pi;
    string name;
    ec_profile_t ec_profile;
    decode(pi, p);
    decode(name, p);
    decode(ec_profile, p);
    return seastar::make_ready_future<std::tuple<pg_pool_t,
						 string,
						 ec_profile_t>>(
      std::make_tuple(std::move(pi),
		      std::move(name),
		      std::move(ec_profile)));
  },read_errorator::assert_all_func([pool](const auto&) {
    throw std::runtime_error(fmt::format("read gave enoent on {}",
                                         final_pool_info_oid(pool)));
  }));
}

void OSDMeta::store_final_pool_info(
  ceph::os::Transaction &t,
  LocalOSDMapRef previous,
  std::map<epoch_t, LocalOSDMapRef> &added_map)
{
  for (auto [e, map] : added_map) {
    if (!previous) {
      previous = map;
      continue;
    }
    for (auto &[pool_id, pool] : previous->get_pools()) {
      if (!map->have_pg_pool(pool_id)) {
	ghobject_t obj = final_pool_info_oid(pool_id);
	bufferlist bl;
	encode(pool, bl, CEPH_FEATURES_ALL);
	string name = previous->get_pool_name(pool_id);
	encode(name, bl);
	std::map<string, string> profile;
	if (pool.is_erasure()) {
	  profile = previous->get_erasure_code_profile(
	    pool.erasure_code_profile);
	}
	encode(profile, bl);
	t.write(coll->get_cid(), obj, 0, bl.length(), bl);
      }
    }
    previous = map;
  }
}

ghobject_t OSDMeta::purged_snaps_oid()
{
  return ghobject_t(hobject_t(sobject_t(object_t("purged_snaps"), 0)));
}

void OSDMeta::update_purged_snaps(
  ceph::os::Transaction& t,
  const purged_snaps::row_update_t& upd)
{
  t.touch(coll->get_cid(), purged_snaps_oid());
  if (!upd.rm_keys.empty()) {
    t.omap_rmkeys(coll->get_cid(), purged_snaps_oid(), upd.rm_keys);
  }
  if (!upd.set_rows.empty()) {
    t.omap_setkeys(coll->get_cid(), purged_snaps_oid(), upd.set_rows);
  }
}

seastar::future<std::vector<purged_snaps::interval_t>>
OSDMeta::load_purged_snaps()
{
  return load_purged_rows(
    std::string{purged_snaps::row_prefix},
    std::string{purged_snaps::row_prefix},
    [](const auto&) { return false; });
}

seastar::future<std::vector<purged_snaps::interval_t>>
OSDMeta::load_purged_snaps_touching(const purged_snaps::interval_t& iv)
{
  // the first row that may touch 'iv' is the one ending at iv.begin
  const snapid_t first_last = iv.begin > 0 ? iv.begin - 1 : 0;
  return load_purged_rows(
    purged_snaps::make_key(iv.pool, first_last),
    purged_snaps::make_pool_prefix(iv.pool),
    [end = iv.end](const auto& row) { return row.begin > end; });
}

seastar::future<std::vector<purged_snaps::interval_t>>
OSDMeta::load_purged_rows(
  std::string from,
  std::string prefix,
  std::function<bool(const purged_snaps::interval_t&)> is_past)
{
  LOG_PREFIX(OSDMeta::load_purged_rows);
  std::vector<purged_snaps::interval_t> rows;
  // the callbacks may run on the store's core or thread: they only
  // collect the malformed rows, which are logged once the iteration is done
  std::size_t malformed = 0;
  std::string first_malformed;

  auto collect = [&](std::string_view key, std::string_view value) {
    if (!key.starts_with(prefix)) {
      return ObjectStore::omap_iter_ret_t::STOP;
    }
    const auto row = purged_snaps::decode_row(key, value);
    if (!row) {
      if (malformed++ == 0) {
        first_malformed = key;
      }
      return ObjectStore::omap_iter_ret_t::NEXT;
    }
    if (is_past(*row)) {
      return ObjectStore::omap_iter_ret_t::STOP;
    }
    rows.push_back(*row);
    return ObjectStore::omap_iter_ret_t::NEXT;
  };
  // on a conflict, the store restarts the iteration from 'from'
  auto restart = [&] {
    rows.clear();
    malformed = 0;
    first_malformed.clear();
    return ObjectStore::omap_iter_ret_t::NEXT;
  };

  co_await crimson::os::with_store<
    &crimson::os::FuturizedStore::Shard::omap_iterate>(
      store, coll, purged_snaps_oid(),
      ObjectStore::omap_iter_seek_t{
        std::move(from),
        ObjectStore::omap_iter_seek_t::LOWER_BOUND},
      std::move(collect), 0, std::move(restart)
  ).handle_error(
    crimson::ct_error::enoent::handle([FNAME] {
      DEBUG("no purged_snaps object");
      return ObjectStore::omap_iter_ret_t::NEXT;
    }),
    crimson::ct_error::assert_all("purged_snaps omap_iterate error"));
  if (malformed > 0) {
    WARN("ignoring {} malformed purged_snaps row(s), the first: '{}'",
         malformed, first_malformed);
  }
  DEBUG("{} rows", rows.size());
  co_return rows;
}

ghobject_t OSDMeta::osdmap_oid(epoch_t epoch)
{
  string name = fmt::format("osdmap.{}", epoch);
  return ghobject_t(hobject_t(sobject_t(object_t(name), 0)));
}

ghobject_t OSDMeta::inc_osdmap_oid(epoch_t epoch)
{
  string name = fmt::format("inc_osdmap.{}", epoch);
  return ghobject_t(hobject_t(sobject_t(object_t(name), 0)));
}

ghobject_t OSDMeta::final_pool_info_oid(int64_t pool)
{
  string name = fmt::format("final_pool_{}", pool);
  return ghobject_t(hobject_t(sobject_t(object_t(name), CEPH_NOSNAP)));
}

ghobject_t OSDMeta::superblock_oid()
{
  return ghobject_t(hobject_t(sobject_t(object_t("osd_superblock"), CEPH_NOSNAP)));
}
