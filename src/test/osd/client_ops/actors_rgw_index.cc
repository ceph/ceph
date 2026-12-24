// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: what RGW does in its index, log, gc and metadata pools.
 */

#include "cls/cmpomap/client.h"
#include "cls/lock/cls_lock_client.h"
#include "cls/lock/cls_lock_ops.h"
#include "cls/log/cls_log_client.h"
#include "cls/log/cls_log_ops.h"
#include "cls/otp/cls_otp_client.h"
#include "cls/otp/cls_otp_ops.h"
#include "cls/refcount/cls_refcount_client.h"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw_gc/cls_rgw_gc_client.h"
#include "cls/sem_set/ops.h"
#include "cls/timeindex/cls_timeindex_client.h"
#include "cls/timeindex/cls_timeindex_ops.h"
#include "cls/user/cls_user_client.h"
#include "cls/user/cls_user_ops.h"
#include "cls/version/cls_version_client.h"

#include "Actors.h"
#include "actors_rgw.h"

namespace client_ops {

using std::list;
using std::map;
using std::string;
using std::vector;
using ceph::encode;
using ceph::decode;
using ceph::real_clock;
using namespace std::chrono_literals;

rgw_bucket_dir_entry_meta entry_meta(Actor& a)
{
  rgw_bucket_dir_entry_meta meta;
  meta.category = RGWObjCategory::Main;
  meta.size = meta.accounted_size = a.rand(0, 1 << 22);
  meta.mtime = real_clock::now();
  meta.etag = a.text(32);
  meta.owner = "alice";
  meta.owner_display_name = "Alice";
  meta.content_type = "binary/octet-stream";
  return meta;
}

namespace {

/// Just after a marker of a log. The last part of a log's keys has a version of
/// the PG, that the model can only guess: do not stop in the middle of those.
string past(const string& marker, char before_version)
{
  return marker.substr(0, marker.find(before_version, 2) + 1) + "~";
}

rgw_zone_set zones_trace()
{
  rgw_zone_set zones;
  zones.insert("zone1", std::nullopt);
  return zones;
}

rados::cls::lock::Lock make_reshard_lock(Actor& a)
{
  rados::cls::lock::Lock lock("reshard_process");
  lock.set_cookie(a.text(16));
  lock.set_duration(utime_t(2, 0));     // short, as some of the holders die
  return lock;
}

Awaitable<bool> lock_ephemeral(Actor& a, Client& c, ObjectRef o, rados::cls::lock::Lock& lock)
{
  WOp op;
  lock.lock_exclusive_ephemeral(&op);
  auto reply = co_await rgw_write(a, c, o, "lock-ephemeral", std::move(op));
  co_return bool(reply);
}

Awaitable<> unlock(Actor& a, Client& c, ObjectRef o, const char *shape,
                   rados::cls::lock::Lock& lock)
{
  WOp op;
  lock.unlock(&op);
  co_await rgw_write(a, c, o, shape, std::move(op));
}

} // anonymous namespace

/*
 * The bucket index
 */

BucketIndex::BucketIndex(Actor& a, const string& name)
  : a(a), name(name), logged(a.chance(0.6)),
    reshard_lock(a.meta_object("reshard.lock." + name))
{
  all.push_back(reshard_lock);
}

size_t BucketIndex::Layout::shard_of(const string& key, size_t num) const
{
  // The upload's object goes where the object will go
  string source = key;
  if (key.starts_with("_multipart_")) {
    source = key.substr(11, key.find('.', 11) - 11);
  }
  return std::hash<string>()(source) % num;
}

Awaitable<BucketIndex::Shards> BucketIndex::make_shards(Client& c, int num, uint64_t gen)
{
  Shards shards;
  Pipeline p(a.r);
  const bool log_too = a.chance(0.7);           // else it cannot reshard online
  for (int i = 0; i < num; ++i) {
    auto o = a.meta_object(".dir." + name + "." + (gen ? std::to_string(gen) + "." : string()) +
                           std::to_string(i));
    shards.push_back(o);
    all.push_back(o);
    WOp op;
    op.create(true);
    if (log_too) {
      cls_rgw_bucket_init_index2(op);
    } else {
      cls_rgw_bucket_init_index(op);
    }
    p.add(rgw_write(a, c, o, "create-class-init", std::move(op)));
  }
  co_await p.wait();
  co_return shards;
}

Awaitable<> BucketIndex::init(int shards)
{
  auto made = co_await make_shards(a.client(), shards, 0);
  layout.current = std::move(made);
}

Awaitable<> BucketIndex::on_all(Client& c, Shards shards, const char *shape, Fill fill)
{
  Pipeline p(a.r);
  for (auto& o : shards) {
    WOp op;
    fill(op);
    p.add(rgw_write(a, c, o, shape, std::move(op)));
  }
  co_await p.wait();
}

Awaitable<Reply> BucketIndex::operate(Client& c, const string& key, const char *shape,
                                      const Fill& fill, int flags)
{
  Reply reply;
  int waits = 0;
  for (int tries = 0; tries < 10 && !a.r.stopping(); ++tries) {
    auto o = known(c).shard(key);
    WOp op;
    op.assert_exists();
    cls_rgw_guard_bucket_resharding(op, -BUSY_RESHARDING);
    fill(op);
    reply = co_await rgw_write(a, c, o, shape, std::move(op), flags);
    if (reply.rc == -ENOENT) {
      cached.erase(&c);
      continue;                 // even when it was the class that did not find it
    }
    if (reply.rc != -BUSY_RESHARDING) {
      break;
    }
    if (co_await wait_for_reshard(c, key) == 0 && ++waits < 5) {
      tries = 0;
    }
  }
  if (reply && known(c).resharding == Reshard::logrecord && a.chance(0.05)) {
    // Is the reshard still alive? RGWRados::recover_reshard_logrecord()
    cached.erase(&c);
    if (layout.resharding == Reshard::logrecord) {
      auto lock = make_reshard_lock(a);
      if (co_await lock_ephemeral(a, c, reshard_lock, lock)) {
        co_await cancel_reshard(c);
        co_await unlock(a, c, reshard_lock, "lock-ephemeral", lock);
      }
    }
  }
  co_return reply;
}

/// RGWRados::block_while_resharding()
Awaitable<int> BucketIndex::wait_for_reshard(Client& c, const string& key)
{
  for (int i = 0; i < 10 && !a.r.stopping(); ++i) {
    ROp op;
    cls_rgw_get_bucket_resharding_op get;
    op.call("rgw", "get_bucket_resharding", get);
    auto reply = co_await a.r.read(c, known(c).shard(key), "cls-omap-point-read", std::move(op));
    if (reply.rc < 0 && reply.rc != -ENOENT) {
      co_return reply.rc;
    }
    auto status = reply.get<cls_rgw_get_bucket_resharding_ret>(0);
    if (!status || !status->new_instance.resharding()) {
      cached.erase(&c);
      co_return 0;
    }
    // Whoever gets the lock knows that the reshard died
    auto lock = make_reshard_lock(a);
    const bool locked = co_await lock_ephemeral(a, c, reshard_lock, lock);
    cached.erase(&c);
    if (locked) {
      co_await cancel_reshard(c);
      co_await unlock(a, c, reshard_lock, "lock-ephemeral", lock);
    } else {
      co_await a.r.sleep(std::chrono::milliseconds(a.rand(20, 200)));
    }
  }
  co_return -BUSY_RESHARDING;
}

Awaitable<Reply> BucketIndex::get(Client& c, const string& key, const string& instance,
                                  BIIndexType type)
{
  rgw_cls_bi_get_op get;
  get.key = cls_rgw_obj_key(key, instance);
  get.type = type;
  ROp op;
  op.call("rgw", "bi_get", get);
  co_return co_await a.r.read(c, known(c).shard(key), "cls-omap-point-read", std::move(op));
}

Awaitable<> BucketIndex::list(Client& c, const HeadOf& head, bool versions, bool check_all)
{
  const Shards shards = known(c).current;
  const string prefix = a.pick({"", "", "a/"});
  const string delimiter = a.pick({"", "/"});
  const uint32_t wanted = a.chance(0.1) ? 1000 : a.rand(1, 40);
  cls_rgw_obj_key start;
  for (int page = 0; page < 5 || check_all; ++page) {
    const auto before = start;
    Pipeline p(a.r);
    for (auto& o : shards) {
      ROp op;
      rgw_cls_list_ret unused;
      cls_rgw_bucket_list_op(op, start, prefix, delimiter,
                             std::min<uint32_t>(wanted, 1 + wanted * 2 / shards.size()),
                             versions, &unused);
      p.add(a.r.read(c, o, "cls-omap-list", std::move(op)));
    }
    auto replies = co_await p.wait();
    std::multimap<string, std::pair<size_t, rgw_bucket_dir_entry>> entries;
    bool more = false;
    string end;                 // the shards have told all up to here
    for (size_t i = 0; i < replies.size(); ++i) {
      auto listed = replies[i].get<rgw_cls_list_ret>(0);
      if (!listed) {
        cached.erase(&c);
        co_return;
      }
      if (listed->is_truncated) {
        if (listed->dir.m.empty()) {
          co_return;            // all it looked at was hidden by a delimiter
        }
        const string& last = listed->dir.m.rbegin()->first;
        end = more ? std::min(end, last) : last;
        more = true;
      }
      for (auto& [key, entry] : listed->dir.m) {
        entries.emplace(key, std::make_pair(i, std::move(entry)));
      }
    }
    map<size_t, bufferlist> updates;
    uint32_t count = 0;
    for (auto& [key, found] : entries) {
      auto& [shard, entry] = found;
      if (++count > wanted || (more && key > end)) {
        more = true;
        break;
      }
      start = entry.key;
      if (versions && start.instance.empty() && (entry.flags & rgw_bucket_dir_entry::FLAG_VER)) {
        start.instance = "null";        // the name alone is before all of its versions
      }
      if (!check_all && entry.pending_map.empty() &&
          (entry.exists || entry.is_delete_marker() || entry.is_common_prefix())) {
        continue;
      }
      // RGWRados::check_disk_state()
      auto o = head(entry.key);
      if (!o) {
        continue;
      }
      auto s = co_await stat_head(a, c, o);
      const char log = logged ? CEPH_RGW_DIR_SUGGEST_LOG_OP : 0;
      entry.pending_map.clear();
      if (s.rc == -ENOENT && !entry.is_delete_marker()) {
        entry.ver = rgw_bucket_entry_ver{};
        entry.ver.pool = a.meta.id;
        cls_rgw_encode_suggestion(char(CEPH_RGW_REMOVE | log), entry, updates[shard]);
      } else if (s || s.rc == -ENOENT) {
        entry.meta.category = RGWObjCategory::Main;     // even of a part
        entry.meta.size = entry.meta.accounted_size = s.size;
        entry.meta.mtime = s.mtime;
        entry.meta.etag = s.attr("user.rgw.etag");
        entry.meta.content_type = s.attr("user.rgw.content_type");
        entry.ver.pool = a.data.id;
        entry.ver.epoch = s.version;
        if (auto tag = s.attr("user.rgw.idtag"); !tag.empty()) {
          entry.tag = tag;
        }
        entry.exists = true;
        cls_rgw_encode_suggestion(char(CEPH_RGW_UPDATE | log), entry, updates[shard]);
      }
    }
    for (auto& [shard, bl] : updates) {
      WOp op;
      op.assert_exists();
      cls_rgw_guard_bucket_resharding(op, -BUSY_RESHARDING);
      cls_rgw_suggest_changes(op, bl);
      p.add(rgw_write(a, c, shards[shard], "rgw-index-suggest", std::move(op)));
    }
    co_await p.wait();
    if (!more || start == before || a.r.stopping()) {
      break;
    }
  }
}

Awaitable<> BucketIndex::read_log(Client& c)
{
  const bool old = !old_logs.empty() && a.chance(0.5);
  Shards shards = old ? old_logs.front() : known(c).current;
  if (!old) {
    shards = {a.pick(shards)};
  }
  bool empty = true;
  for (auto& shard : shards) {
    string marker;
    bool more = true;
    for (int page = 0; more && (page < 3 || old) && !a.r.stopping(); ++page) {
      ROp op;
      cls_rgw_bi_log_list_ret unused;
      cls_rgw_bilog_list(op, marker, a.pick({1, 10, 50, 1000}), &unused);
      auto reply = co_await a.r.read(c, shard, "cls-omap-list", std::move(op));
      auto log = reply.get<cls_rgw_bi_log_list_ret>(0);
      if (!log || log->entries.empty()) {
        empty = empty && log;
        break;
      }
      marker = past(log->entries.back().id, '.');
      more = log->truncated;
    }
    if (marker.empty() || (!old && a.chance(0.5))) {
      empty = empty && marker.empty();
      continue;
    }
    for (int i = 0; i < 50 && !a.r.stopping(); ++i) {
      WOp op;
      if (a.chance(0.5)) {
        op.assert_exists();     // the sync coroutines, and not radosgw-admin
      }
      cls_rgw_bilog_trim(op, "", marker);
      auto reply = co_await rgw_write(a, c, shard, "rgw-trim-loop", std::move(op));
      if (!reply) {
        break;                  // ENODATA: nothing is left to trim
      }
    }
  }
  if (old && empty && !old_logs.empty() && old_logs.front() == shards) {
    // All zones went on to the next generation of the log
    a.keep(std::make_shared<Shards>(shards));
    old_logs.pop_front();
    co_await on_all(c, shards, "delete", [] (WOp& op) { op.remove(); });
  }
}

Awaitable<> BucketIndex::admin(Client& c, const HeadOf& head)
{
  const Shards shards = known(c).current;
  const Fill timeout = [&] (WOp& op) { cls_rgw_bucket_set_tag_timeout(op, 1); };
  const Fill no_timeout = [&] (WOp& op) { cls_rgw_bucket_set_tag_timeout(op, 0); };
  switch (a.rand(0, 5)) {
  case 0: case 1: {
    // bucket check [--fix]: the counters of the header, and what they should be
    Pipeline p(a.r);
    for (auto& o : shards) {
      ROp op;
      bufferlist unused;
      cls_rgw_bucket_check_index(op, unused);
      p.add(a.r.read(c, o, "cls-omap-list", std::move(op)));
    }
    co_await p.wait();
    if (a.chance(0.7)) {
      co_await on_all(c, shards, "rgw-index-admin",
                      [] (WOp& op) { cls_rgw_bucket_rebuild_index(op); });
    }
    break;
  }
  case 2: case 3:
    // bucket check --check-objects --fix: what is pending is soon given up
    co_await on_all(c, shards, "rgw-index-admin", timeout);
    co_await list(c, head, a.chance(0.5), true);
    co_await on_all(c, shards, "rgw-index-admin", no_timeout);
    break;
  case 4:
    // bucket sync disable, enable
    co_await on_all(c, shards, "rgw-index-admin", [] (WOp& op) { cls_rgw_bilog_stop(op); });
    co_await a.r.sleep(std::chrono::milliseconds(a.rand(0, 200)));
    co_await on_all(c, shards, "rgw-index-admin", [] (WOp& op) { cls_rgw_bilog_start(op); });
    break;
  default:
    co_await read_headers(c);
    break;
  }
}

/// For the quota and the statistics of the bucket
Awaitable<> BucketIndex::read_headers(Client& c)
{
  const bool cached = a.chance(0.3);    // RGWQuotaCache, when it refreshes them
  Pipeline p(a.r);
  for (auto& o : known(c).current) {
    ROp op;
    if (cached) {
      rgw_cls_list_ret unused;
      cls_rgw_bucket_list_op(op, cls_rgw_obj_key(), "", "", 0, false, &unused);
    } else {
      op.omap_get_header(nullptr, nullptr);
    }
    p.add(a.r.read(c, o, cached ? "cls-omap-list" : "omap-get-header", std::move(op)));
  }
  co_await p.wait();
}

Awaitable<> BucketIndex::set_status(Client& c, cls_rgw_reshard_status status)
{
  co_await on_all(c, layout.current, "rgw-reshard-state", [&] (WOp& op) {
    op.assert_exists();
    cls_rgw_set_bucket_resharding(op, status);
  });
}

Awaitable<> BucketIndex::trim_reshard_log(Client& c)
{
  const Shards shards = layout.current;
  for (auto& o : shards) {
    for (int i = 0; i < 50 && !a.r.stopping(); ++i) {
      WOp op;
      cls_rgw_bucket_reshard_log_trim(op);
      auto reply = co_await rgw_write(a, c, o, "rgw-trim-loop", std::move(op));
      if (!reply) {
        break;
      }
    }
  }
}

/// RGWBucketReshard::clear_resharding(), by whoever holds the lock
Awaitable<> BucketIndex::cancel_reshard(Client& c)
{
  co_await set_status(c, cls_rgw_reshard_status::NOT_RESHARDING);
  if (layout.target) {
    const Shards target = *layout.target;
    co_await on_all(c, target, "delete", [] (WOp& op) { op.remove(); });
    co_await trim_reshard_log(c);
    layout.target.reset();
    layout.resharding = Reshard::none;
  }
}

Awaitable<bool> BucketIndex::copy_entries(Client& c, bool log, const Fill& renew)
{
  if (!layout.target) {
    co_return false;            // too slow: somebody took it for dead
  }
  const Shards from = layout.current, to = *layout.target;
  struct Batch {
    vector<rgw_cls_bi_entry> entries;
    map<RGWObjCategory, rgw_bucket_category_stats> stats;
  };
  vector<Batch> batches(to.size());
  Pipeline p(a.r);
  auto flush = [&] (size_t target) {
    auto b = std::exchange(batches[target], {});
    WOp op;
    if (log) {
      cls_rgw_bi_put_entries(op, std::move(b.entries), true);
    } else {
      for (auto& e : b.entries) {
        cls_rgw_bi_put(op, to[target]->name, e);
      }
      cls_rgw_bucket_update_stats(op, false, b.stats);
    }
    p.add(rgw_write(a, c, to[target], log ? "rgw-reshard-put-entries" : "rgw-reshard-put-batch",
                    std::move(op)));
  };
  bool ok = true;
  for (auto& shard : from) {
    rgw_cls_bi_list_op l;
    l.max = a.pick({20, 100, 1000});
    l.reshardlog = log;
    for (bool more = true; more && !a.r.stopping(); ) {
      ROp op;
      op.call("rgw", "bi_list", l);
      auto reply = co_await a.r.read(c, shard, "cls-omap-list", std::move(op));
      auto listed = reply.get<rgw_cls_bi_list_ret>(0);
      if (!listed) {
        ok = ok && reply.rc == -ENOENT;
        break;
      }
      more = listed->is_truncated && !listed->entries.empty();
      for (auto& e : listed->entries) {
        l.marker = e.idx;
        cls_rgw_obj_key key;
        RGWObjCategory category;
        rgw_bucket_category_stats s;
        const bool account = e.get_info(&key, &category, &s);
        const size_t target = layout.shard_of(key.name, to.size());
        auto& b = batches[target];
        b.entries.push_back(e);
        if (account) {
          auto& t = b.stats[category];
          t.num_entries += s.num_entries;
          t.total_size += s.total_size;
          t.total_size_rounded += s.total_size_rounded;
          t.actual_size += s.actual_size;
        }
        if (b.entries.size() >= 64) {
          flush(target);
        }
      }
    }
  }
  for (size_t i = 0; i < batches.size(); ++i) {
    if (!batches[i].entries.empty()) {
      flush(i);
    }
  }
  for (auto& reply : co_await p.wait()) {
    ok = ok && reply;
  }
  WOp op;
  renew(op);
  auto renewed = co_await rgw_write(a, c, reshard_lock, "lock-ephemeral", std::move(op));
  co_return ok && renewed && !a.r.stopping();
}

Awaitable<bool> BucketIndex::reshard(Client& c)
{
  auto lock = make_reshard_lock(a);
  if (!co_await lock_ephemeral(a, c, reshard_lock, lock)) {
    co_return true;
  }
  const Fill renew = [&] (WOp& op) {
    lock.set_must_renew(true);
    lock.lock_exclusive_ephemeral(&op);
  };
  // OSDs of before the log that a reshard keeps make the clients wait all the time
  const bool online = a.chance(0.85);
  const uint64_t gen = ++layout.gen;
  if (layout.target) {
    const Shards dead = *layout.target;
    co_await on_all(c, dead, "delete", [] (WOp& op) { op.remove(); });
  }
  auto target = co_await make_shards(c, a.rand(1, 4), gen);
  if (!logged) {
    co_await on_all(c, target, "rgw-index-admin", [] (WOp& op) { cls_rgw_bilog_stop(op); });
  }
  layout.target = std::move(target);
  layout.resharding = online ? Reshard::logrecord : Reshard::in_progress;
  if (online) {
    co_await trim_reshard_log(c);
  }
  co_await set_status(c, online ? cls_rgw_reshard_status::IN_LOGRECORD
                      : cls_rgw_reshard_status::IN_PROGRESS);
  bool ok = co_await copy_entries(c, false, renew);
  if (a.chance(0.05)) {
    co_return false;            // a client finds out, once the lock expired
  }
  if (ok && online && layout.target && layout.gen == gen) {
    layout.resharding = Reshard::in_progress;
    co_await set_status(c, cls_rgw_reshard_status::IN_PROGRESS);
    ok = co_await copy_entries(c, true, renew);
    if (a.chance(0.05)) {
      co_return false;
    }
  }
  // Without the lock, somebody else may have cleaned up
  if (!ok || !layout.target || layout.gen != gen || a.chance(0.1)) {
    if (layout.gen == gen) {
      co_await cancel_reshard(c);
    }
  } else {
    auto old = std::exchange(layout.current, *std::exchange(layout.target, std::nullopt));
    layout.resharding = Reshard::none;
    if (logged) {
      old_logs.push_back(old);  // blocked for ever, for those who come late
    } else {
      a.keep(std::make_shared<Shards>(old));
      co_await on_all(c, old, "delete", [] (WOp& op) { op.remove(); });
    }
  }
  co_await unlock(a, c, reshard_lock, "lock-ephemeral", lock);
  co_return true;
}

UpdateIndex::UpdateIndex(BucketIndex& index, const cls_rgw_obj_key& key, uint16_t bilog_flags)
  : index(index), key(key), tag(index.a.text(32)), bilog_flags(bilog_flags) {}

Awaitable<bool> UpdateIndex::prepare(Client& c, RGWModifyOp what)
{
  const BucketIndex::Fill fill = [&] (WOp& op) {
    cls_rgw_bucket_prepare_op(op, what, tag, key, locator_of(key.name));
  };
  auto reply = co_await index.operate(c, key.name, "rgw-index-prepare", fill);
  co_return bool(reply);
}

Awaitable<> UpdateIndex::complete(Client& c, RGWModifyOp what, uint64_t version,
                                  rgw_bucket_dir_entry_meta meta)
{
  rgw_bucket_entry_ver ver;
  ver.pool = what == CLS_RGW_OP_CANCEL ? -1 : index.a.data.id;
  ver.epoch = version;
  const auto zones = zones_trace();
  const BucketIndex::Fill fill = [&] (WOp& op) {
    cls_rgw_bucket_complete_op(op, what, tag, ver, key, meta, &remove_objs, index.logged,
                               bilog_flags, &zones, locator_of(key.name));
  };
  co_await index.operate(c, key.name, "rgw-index-complete", fill);
}

Awaitable<> UpdateIndex::remove_stray(Client& c)
{
  tag.clear();
  const rgw_bucket_entry_ver ver;
  const auto zones = zones_trace();
  const BucketIndex::Fill fill = [&] (WOp& op) {
    cls_rgw_bucket_complete_op(op, CLS_RGW_OP_DEL, tag, ver, key, rgw_bucket_dir_entry_meta(),
                               nullptr, index.logged, bilog_flags, &zones);
  };
  co_await index.operate(c, key.name, "rgw-index-complete", fill);
}

Awaitable<> UpdateIndex::cancel(Client& c)
{
  co_await complete(c, CLS_RGW_OP_CANCEL, 0);
}

namespace {

/// A bucket without versions, and with small heads only: this is about the index
struct Listed {
  Actor& a;
  BucketIndex index;
  map<string, ObjectRef> heads;
  BucketIndex::HeadOf head_of;

  Listed(Actor& a, const string& bucket) : a(a), index(a, bucket) {
    head_of = [this] (const cls_rgw_obj_key& key) {
      auto p = heads.find(key.name);
      return p == heads.end() ? ObjectRef() : p->second;
    };
  }
  ObjectRef head(const string& key) {
    auto& o = heads[key];
    if (!o) {
      o = a.object(index.name + "_" + key, "", locator_of(key));
    }
    return o;
  }
  string key() { return a.pick({"a/", "b/", "", "__"}) + ("obj" + std::to_string(a.rand(0, 30))); }
  Awaitable<> retire() {
    auto all = index.all;
    for (auto& [name, o] : heads) {
      all.push_back(o);
    }
    co_await retire_all(a, std::move(all));
  }
};

/// Prepare, change the head, complete or cancel
Awaitable<> index_transaction(Listed& x, Client& c)
{
  Actor& a = x.a;
  const string name = x.key();
  auto head = x.head(name);
  const RGWModifyOp what = a.chance(0.3) ? CLS_RGW_OP_DEL : CLS_RGW_OP_ADD;
  UpdateIndex index(x.index, cls_rgw_obj_key(name));
  auto meta = entry_meta(a);
  if (what == CLS_RGW_OP_ADD && a.chance(0.03)) {
    co_await x.index.read_headers(c);
  }
  if (what == CLS_RGW_OP_ADD && a.chance(0.1)) {
    // The end of a multipart upload takes the entry of the upload out
    cls_rgw_obj_key upload("_multipart_" + name + ".2~" + a.text(8) + ".meta");
    UpdateIndex start(x.index, upload);
    if (!co_await start.prepare(c, CLS_RGW_OP_ADD)) {
      co_return;
    }
    auto info = meta;
    info.category = RGWObjCategory::MultiMeta;
    info.size = info.accounted_size = 0;
    co_await start.complete(c, CLS_RGW_OP_ADD, a.rand(1, 1000), info);
    if (a.chance(0.8)) {
      index.remove_objs.push_back(upload);
    }
  }
  if (!co_await index.prepare(c, what)) {
    co_return;
  }
  WOp op;
  if (what == CLS_RGW_OP_ADD) {
    bufferlist bl = a.data_of(a.rand(0, 5000));
    meta.size = meta.accounted_size = bl.length();
    op.write_full(std::move(bl));
    op.setxattr("user.rgw.etag", a.bl(meta.etag));
    op.setxattr("user.rgw.idtag", a.bl(index.tag));
  } else {
    meta = {};
    meta.mtime = real_clock::now();
    op.remove();
  }
  auto done = co_await rgw_write(a, c, head,
                                 what == CLS_RGW_OP_ADD ? "writefull-setxattrs" : "delete",
                                 std::move(op));
  if (a.chance(0.03)) {
    co_return;                  // died, or timed out: a pending entry stays
  }
  if (done || (what == CLS_RGW_OP_DEL && done.rc == -ENOENT)) {
    co_await index.complete(c, what, done.version, meta);
  } else {
    co_await index.cancel(c);
  }
}

/// What radosgw-admin does with single entries
Awaitable<> index_entries(Listed& x, Client& c)
{
  Actor& a = x.a;
  const string name = x.key();
  if (a.chance(0.3)) {
    // object unlink
    WOp op;
    std::set<string> keys{name};
    op.omap_rm_keys(keys);
    co_await rgw_write(a, c, x.index.layout.shard(name), "omap-rm-keys", std::move(op));
    co_return;
  }
  // bi get, bi put
  auto shard = x.index.layout.shard(name);
  auto reply = co_await x.index.get(c, name, "", BIIndexType::Plain);
  auto entry = reply.get<rgw_cls_bi_get_ret>(0);
  if (entry && a.chance(0.5)) {
    WOp put;
    cls_rgw_bi_put(put, shard->name, entry->entry);
    co_await rgw_write(a, c, shard, "rgw-index-put", std::move(put));
  }
}

Awaitable<> index_step(Listed& x, Client& c)
{
  switch (x.a.rand(0, 39)) {
  case 0: case 1: case 2: case 3: return x.index.list(c, x.head_of, false);
  case 4: case 5: case 6: return x.index.read_log(c);
  case 7: return x.index.admin(c, x.head_of);
  case 8: return index_entries(x, c);
  default: return index_transaction(x, c);
  }
}

Awaitable<> rgw_index(Actor& a)
{
  Listed x(a, "bucket.2");
  co_await x.index.init(a.rand(1, 3));
  Step step = [&x] (Client& c) { return index_step(x, c); };
  co_await crowd(a, a.rand(2, 10), a.rand(50, 300), step);
  co_await x.retire();
}

/*
 * RGWReshard: buckets that are to be resharded are queued in a log object, and
 * one gateway at a time works on it.
 */
Awaitable<> reshard_worker(Actor& a, Client& c, ObjectRef queue, BucketIndex& index)
{
  rados::cls::lock::Lock lock("reshard_process");
  lock.set_cookie(a.text(16));
  lock.set_duration(utime_t(2, 0));
  WOp take;
  lock.lock_exclusive(&take);
  auto locked = co_await rgw_write(a, c, queue, "lock", std::move(take));
  if (!locked) {
    co_return;
  }
  cls_rgw_reshard_list_op l;
  l.max = a.pick({1, 1000});
  for (bool more = true; more && !a.r.stopping(); ) {
    ROp op;
    op.call("rgw", "reshard_list", l);
    auto reply = co_await a.r.read(c, queue, "cls-omap-list", std::move(op));
    auto listed = reply.get<cls_rgw_reshard_list_ret>(0);
    if (!listed || listed->entries.empty()) {
      break;
    }
    more = listed->is_truncated;
    for (auto& entry : listed->entries) {
      entry.get_key(&l.marker);
      if (entry.bucket_name == "bucket" && !co_await index.reshard(c)) {
        co_return;              // died
      }
      WOp rm;
      cls_rgw_reshard_remove(rm, entry);
      co_await rgw_write(a, c, queue, "rgw-lc-reshard-entry", std::move(rm));
      lock.set_must_renew(true);
      WOp renew;
      lock.lock_exclusive(&renew);
      auto renewed = co_await rgw_write(a, c, queue, "lock", std::move(renew));
      if (!renewed) {
        co_return;
      }
    }
  }
  co_await unlock(a, c, queue, "lock", lock);
}

Awaitable<> queue_reshard(Actor& a, Client& c, ObjectRef queue, const BucketIndex& index)
{
  cls_rgw_reshard_entry entry;
  entry.time = real_clock::now();
  entry.bucket_name = a.pick({"bucket", "bucket", "gone"});
  entry.bucket_id = index.name;
  entry.old_num_shards = index.layout.current.size();
  entry.new_num_shards = a.rand(1, 4);
  const int what = a.rand(0, 9);
  if (what == 0) {
    // reshard cancel
    WOp rm;
    cls_rgw_reshard_remove(rm, entry);
    co_await rgw_write(a, c, queue, "rgw-lc-reshard-entry", std::move(rm));
    co_return;
  }
  WOp add;
  cls_rgw_reshard_add(add, entry, a.chance(0.5));
  co_await rgw_write(a, c, queue, "rgw-lc-reshard-entry", std::move(add));
  if (what < 4) {
    cls_rgw_reshard_get_op get;
    get.entry = entry;
    ROp op;
    op.call("rgw", "reshard_get", get);
    co_await a.r.read(c, queue, "cls-omap-point-read", std::move(op));
  }
}

Awaitable<> rgw_reshard(Actor& a)
{
  Listed x(a, "bucket.3");
  co_await x.index.init(a.rand(1, 2));
  auto queue = a.meta_object("reshard.0000000000");
  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 24)) {
    case 0: co_await reshard_worker(a, c, queue, x.index); break;
    case 1: co_await queue_reshard(a, c, queue, x.index); break;
    case 2: co_await x.index.read_log(c); break;
    default: co_await index_step(x, c); break;
    }
  };
  co_await crowd(a, a.rand(3, 8), a.rand(100, 400), step);
  x.index.all.push_back(queue);
  co_await x.retire();
}

/*
 * Garbage collection: first in omap, then as a queue that is used as a ring.
 * Gateways put the tails of what they deleted there, and one of them at a time
 * works them off.
 */
struct Garbage {
  Actor& a;
  ObjectRef log;
  const uint64_t size;
  std::map<string, vector<ObjectRef>> chains;   ///< by tag
  vector<ObjectRef> all;
  std::map<Client*, bool> transitioned;         ///< what each gateway knows
  int number = 0;

  explicit Garbage(Actor& a)
    : a(a), log(a.meta_object("gc.0")), size(a.pick({16384ul, 65536ul, 1ul << 20})) {}

  static void check(WOp& op, uint64_t ver) {
    obj_version v;
    v.ver = ver;
    cls_version_check(op, v, VER_COND_EQ);
  }
  Awaitable<> init(Client& c);
  Awaitable<> put_tails(Client& c, const string& tag);
  Awaitable<> remove_object(Client& c);
  Awaitable<> defer(Client& c);
  Awaitable<std::optional<cls_rgw_gc_list_ret>> list(Client& c, bool queue, string marker,
                                                     uint32_t max, bool expired_only);
  Awaitable<> work(Client& c);
};

/// RGWGC::initialize(): each gateway tries this when it starts
Awaitable<> Garbage::init(Client& c)
{
  WOp op;
  op.create(false);
  check(op, 0);
  // Gateways up to Tentacle left room for deferred ones
  cls_rgw_gc_queue_init(op, size, a.pick({0, 0, 20}));
  obj_version v;
  v.ver = 1;
  cls_version_set(op, v);
  co_await rgw_write(a, c, log, "rgw-gc-queue-init", std::move(op));
}

Awaitable<> Garbage::put_tails(Client& c, const string& tag)
{
  auto p = chains.find(tag);
  if (p == chains.end()) {
    co_return;
  }
  const auto tails = p->second;
  Pipeline puts(a.r);
  for (auto& o : tails) {
    WOp op;
    cls_refcount_put(op, tag, true);
    puts.add(rgw_write(a, c, o, "refcount", std::move(op)));
  }
  co_await puts.wait();
}

/// RGWRados::Object::complete_atomic_modification()
Awaitable<> Garbage::remove_object(Client& c)
{
  cls_rgw_gc_obj_info info;
  info.tag = "tag" + std::to_string(++number);
  vector<ObjectRef> tails;
  if (a.chance(0.5)) {
    Pipeline writes(a.r);
    for (int n = a.rand(1, 3); n > 0; --n) {
      auto o = a.object("bucket.6__shadow_" + info.tag + "_" + std::to_string(n));
      WOp op;
      op.write_full(a.data_of(a.pick({4096ul, 65536ul})));
      writes.add(rgw_write(a, c, o, "writefull", std::move(op)));
      tails.push_back(o);
      all.push_back(o);
      info.chain.push_obj("data", cls_rgw_obj_key(o->name), "");
    }
    co_await writes.wait();
  } else {
    // of a large object; too many to make them all
    for (int n = a.chance(0.2) ? a.rand(50, 150) : a.rand(1, 5); n > 0; --n) {
      info.chain.push_obj("data", cls_rgw_obj_key(a.text(40)), "");
    }
  }
  chains[info.tag] = tails;
  const uint32_t wait = a.pick({0, 0, 0, 3600});
  WOp op;
  check(op, 1);
  cls_rgw_gc_queue_enqueue(op, wait, info);
  auto reply = co_await rgw_write(a, c, log, "rgw-gc-queue-enqueue", std::move(op));
  if (reply.rc == -ECANCELED || reply.rc == -EPERM) {
    WOp omap;
    cls_rgw_gc_set_entry(omap, wait, info);
    reply = co_await rgw_write(a, c, log, "rgw-gc-omap", std::move(omap));
  }
  if (!reply) {
    co_await put_tails(c, info.tag);    // full: it deletes them itself
  }
}

/// A read that takes long puts the deletion off, up to Tentacle
Awaitable<> Garbage::defer(Client& c)
{
  if (chains.empty()) {
    co_return;
  }
  cls_rgw_gc_obj_info info;
  // Of an object that was deleted not long ago
  info.tag = "tag" + std::to_string(a.rand(std::max(1, number - 5), number));
  info.chain.push_obj("data", cls_rgw_obj_key(a.text(20)), "");
  if (!transitioned[&c]) {
    WOp op;
    check(op, 0);
    cls_rgw_gc_defer_entry(op, 3600, info.tag);
    auto reply = co_await rgw_write(a, c, log, "rgw-gc-omap-versioned", std::move(op));
    if (reply.rc != -ECANCELED) {
      co_return;
    }
  }
  WOp op;
  check(op, 1);
  cls_rgw_gc_queue_defer_entry(op, a.pick({0, 3600}), info);
  const vector<string> remove{info.tag};
  cls_rgw_gc_remove(op, remove);
  co_await rgw_write(a, c, log, "rgw-gc-defer2", std::move(op));
}

Awaitable<std::optional<cls_rgw_gc_list_ret>>
Garbage::list(Client& c, bool queue, string marker, uint32_t max, bool expired_only)
{
  cls_rgw_gc_list_op l;
  l.marker = marker;
  l.max = max;
  l.expired_only = expired_only;
  ROp op;
  if (queue) {
    op.call("rgw_gc", "rgw_gc_queue_list_entries", l);
  } else {
    op.call("rgw", "gc_list", l);
  }
  auto reply = co_await a.r.read(c, log, queue ? "cls-queue-read" : "cls-omap-list",
                                 std::move(op));
  co_return reply.get<cls_rgw_gc_list_ret>(0);
}

/// RGWGC::process()
Awaitable<> Garbage::work(Client& c)
{
  rados::cls::lock::Lock lock("gc_process");
  lock.set_cookie(a.text(16));
  lock.set_duration(utime_t(a.pick({1, 3600}), 0));
  WOp take;
  lock.lock_exclusive(&take);
  auto locked = co_await rgw_write(a, c, log, "lock", std::move(take));
  if (!locked) {
    co_return;
  }
  const bool expired_only = a.chance(0.8);
  const uint32_t max = a.pick({5, 100});
  string marker;
  vector<string> done;
  auto forget = [&] () -> Awaitable<> {
    // Happens a lot with nothing in it
    WOp op;
    cls_rgw_gc_remove(op, done);
    done.clear();
    co_await rgw_write(a, c, log, "rgw-gc-omap", std::move(op));
  };
  bool& queue = transitioned[&c];
  for (bool more = true; more && !a.r.stopping(); ) {
    std::optional<cls_rgw_gc_list_ret> listed;
    if (!queue) {
      listed = co_await list(c, false, marker, max, expired_only);
      ROp op;
      cls_version_read(op, nullptr);
      auto version = co_await a.r.read(c, log, "version-read", std::move(op));
      auto v = version.get<cls_version_read_ret>(0);
      if (!listed || listed->entries.empty()) {
        if (!v || v->objv.ver == 0) {
          break;
        }
        auto later = co_await list(c, false, marker, 1, false);
        if (!later || !later->entries.empty()) {
          break;
        }
        queue = true;
        marker.clear();
      }
    }
    const bool from_queue = queue;
    if (from_queue) {
      listed = co_await list(c, true, marker, max, expired_only);
    }
    if (!listed || listed->entries.empty()) {
      break;
    }
    marker = listed->next_marker;
    more = listed->truncated;
    for (auto& e : listed->entries) {
      co_await put_tails(c, e.tag);
      if (!from_queue) {
        done.push_back(e.tag);
        if (done.size() >= 16) {
          co_await forget();
        }
      }
    }
    if (a.chance(0.05)) {
      co_return;                // died: all of these are still there
    }
    if (from_queue) {
      WOp rm;
      cls_rgw_gc_queue_remove_entries(rm, listed->entries.size());
      auto removed = co_await rgw_write(a, c, log, "rgw-gc-queue-remove", std::move(rm));
      if (!removed) {
        break;
      }
    }
  }
  WOp give;
  lock.unlock(&give);
  co_await rgw_write(a, c, log, "lock", std::move(give));
  if (!queue) {
    co_await forget();
  }
}

Awaitable<> rgw_gc(Actor& a)
{
  Garbage g(a);
  const bool old_gateways = a.chance(0.3);      // they know nothing of the queue
  if (!old_gateways && a.chance(0.7)) {
    co_await g.init(a.client());
  }
  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 19)) {
    case 0:
      if (!old_gateways && a.chance(0.5)) {
        co_await g.init(c);
        g.transitioned[&c] = false;
      }
      break;
    case 1: co_await g.defer(c); break;
    case 2:
      // radosgw-admin gc list
      co_await g.list(c, a.chance(0.7), "", a.pick({10, 1000}), a.chance(0.5));
      break;
    case 3: case 4: case 5: co_await g.work(c); break;
    default: co_await g.remove_object(c); break;
    }
  };
  co_await crowd(a, a.rand(1, 6), a.rand(50, 250), step);
  g.all.push_back(g.log);
  co_await retire_all(a, g.all);
}

/*
 * Small things in omap: lifecycle, usage, users' buckets and accounts
 */
struct Lifecycle {
  Actor& a;
  ObjectRef o;
  rados::cls::lock::Lock lock{"lc_process"};

  enum { uninitial, processing, failed, complete };

  explicit Lifecycle(Actor& a) : a(a), o(a.meta_object("lc.0")) {}

  string bucket() { return ":bucket" + std::to_string(a.rand(0, 12)) + ":id"; }

  Awaitable<Reply> write(Client& c, WOp op) {
    return rgw_write(a, c, o, "rgw-lc-reshard-entry", std::move(op));
  }
  Awaitable<Reply> set_entry(Client& c, cls_rgw_lc_entry entry) {
    WOp op;
    cls_rgw_lc_set_entry(op, entry);
    return write(c, std::move(op));
  }
  Awaitable<Reply> rm_entry(Client& c, cls_rgw_lc_entry entry) {
    WOp op;
    cls_rgw_lc_rm_entry(op, entry);
    return write(c, std::move(op));
  }
  Awaitable<std::optional<cls_rgw_lc_entry>> get_entry(Client& c, string bucket) {
    ROp op;
    bufferlist unused;
    cls_rgw_lc_get_entry(op, bucket, unused);
    auto reply = co_await a.r.read(c, o, "cls-omap-point-read", std::move(op));
    auto r = reply.get<cls_rgw_lc_get_entry_ret>(0);
    co_return r ? std::optional(r->entry) : std::nullopt;
  }
  Awaitable<vector<cls_rgw_lc_entry>> list(Client& c, string marker, uint32_t max) {
    ROp op;
    bufferlist unused;
    cls_rgw_lc_list(op, marker, max, unused);
    auto reply = co_await a.r.read(c, o, "cls-omap-list", std::move(op));
    vector<cls_rgw_lc_entry> entries;
    if (auto r = reply.get<cls_rgw_lc_list_entries_ret>(0)) {
      entries = r->entries;
    }
    co_return entries;
  }
  Awaitable<bool> try_lock(Client& c, const string& cookie, int tries) {
    for (; tries > 0 && !a.r.stopping(); --tries) {
      lock.set_cookie(cookie);
      lock.set_duration(utime_t(a.pick({1, 90}), 0));
      WOp op;
      lock.lock_exclusive(&op);
      auto reply = co_await rgw_write(a, c, o, "lock", std::move(op));
      if (reply) {
        co_return true;
      }
      co_await a.r.sleep(std::chrono::milliseconds(50));
    }
    co_return false;
  }
  Awaitable<> unlock(Client& c, const string& cookie) {
    lock.set_cookie(cookie);
    WOp op;
    op.assert_exists();
    lock.unlock(&op);
    co_await rgw_write(a, c, o, "lock-exists", std::move(op));
  }
  Awaitable<bool> advance(Client& c, cls_rgw_lc_obj_head& head, const string& after);
  Awaitable<> work(Client& c);
  Awaitable<> change(Client& c);
};

/// RGWLC::update_head(). False: that was the last bucket
Awaitable<bool> Lifecycle::advance(Client& c, cls_rgw_lc_obj_head& head, const string& after)
{
  ROp op;
  bufferlist unused;
  cls_rgw_lc_get_next_entry(op, after, unused);
  auto reply = co_await a.r.read(c, o, "cls-omap-list", std::move(op));
  auto next = reply.get<cls_rgw_lc_get_next_entry_ret>(0);
  if (!next) {
    co_return false;
  }
  head.marker = next->entry.bucket;
  head.start_date = time(nullptr);
  WOp put;
  cls_rgw_lc_put_head(put, head);
  auto written = co_await write(c, std::move(put));
  if (!written) {
    co_return false;
  }
  if (head.marker.empty()) {
    head.shard_rollover_date = time(nullptr);
    WOp done;
    cls_rgw_lc_put_head(done, head);
    co_await write(c, std::move(done));
    co_return false;
  }
  co_return true;
}

/// RGWLC::process()
Awaitable<> Lifecycle::work(Client& c)
{
  const string cookie = a.text(16);
  if (!co_await try_lock(c, cookie, 10)) {
    co_return;
  }
  while (!a.r.stopping()) {
    ROp op;
    bufferlist unused;
    cls_rgw_lc_get_head(op, unused);
    auto reply = co_await a.r.read(c, o, "cls-omap-point-read", std::move(op));
    auto got = reply.get<cls_rgw_lc_get_head_ret>(0);
    if (!got) {
      break;
    }
    auto head = got->head;
    cls_rgw_lc_entry entry;
    if (head.marker.empty()) {
      auto entries = co_await list(c, "", 1);
      if (entries.empty()) {
        break;
      }
      entry = entries[0];
      head.marker = entry.bucket;
      head.start_date = time(nullptr);
      head.shard_rollover_date = 0;
    } else {
      auto found = co_await get_entry(c, head.marker);
      if (!found) {
        if (!co_await advance(c, head, head.marker)) {
          break;
        }
        continue;
      }
      entry = *found;
    }
    entry.status = processing;
    entry.start_time = time(nullptr);
    auto marked = co_await set_entry(c, entry);
    if (!marked) {
      break;
    }
    const bool more = co_await advance(c, head, entry.bucket);
    co_await unlock(c, cookie);
    if (a.chance(0.05)) {
      co_return;                // died: it says processing for a day
    }
    co_await a.r.sleep(std::chrono::milliseconds(a.rand(0, 20)));
    if (!co_await try_lock(c, cookie, 10)) {
      co_return;
    }
    if (a.chance(0.2)) {
      co_await rm_entry(c, entry);      // there is no such bucket any more
    } else {
      entry.status = a.chance(0.1) ? failed : complete;
      co_await set_entry(c, entry);
    }
    if (!more) {
      break;
    }
  }
  co_await unlock(c, cookie);
}

/// guard_lc_modify(): a bucket gets rules, or loses them
Awaitable<> Lifecycle::change(Client& c)
{
  const string cookie = a.text(16);
  if (!co_await try_lock(c, cookie, 50)) {
    co_return;
  }
  const cls_rgw_lc_entry entry(bucket(), 0, uninitial);
  if (a.chance(0.75)) {
    co_await set_entry(c, entry);
  } else {
    co_await rm_entry(c, entry);
  }
  co_await unlock(c, cookie);
}

Awaitable<> rgw_lifecycle(Actor& a)
{
  Lifecycle lc(a);
  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 7)) {
    case 0: case 1: co_await lc.work(c); break;
    case 2: co_await lc.get_entry(c, lc.bucket()); break;
    case 3: {
      string marker;
      for (int page = 0; page < 5; ++page) {
        auto entries = co_await lc.list(c, marker, a.pick({3, 100}));
        if (entries.empty()) {
          break;
        }
        marker = entries.back().bucket;
      }
      break;
    }
    default: co_await lc.change(c); break;
    }
  };
  co_await crowd(a, a.rand(1, 4), a.rand(20, 80), step);
  co_await a.r.retire(lc.o);
}

Awaitable<> rgw_usage(Actor& a)
{
  auto o = a.meta_object("usage.7");
  auto user = [&] { return "user" + std::to_string(a.rand(0, 5)); };
  auto bucket = [&] { return a.chance(0.3) ? string() : "bucket" + std::to_string(a.rand(0, 3)); };
  Step step = [&] (Client& c) -> Awaitable<> {
    const uint64_t hour = 3600;
    switch (a.rand(0, 9)) {
    case 0: case 1: case 2: case 3: case 4: {
      rgw_usage_log_info info;
      for (int i = a.chance(0.05) ? 1000 : a.rand(1, 20); i > 0; --i) {
        string u = user(), b = bucket();
        rgw_usage_log_entry e(u, b);
        e.epoch = hour * a.rand(1, 6);
        rgw_usage_data d(a.rand(0, 1 << 20), a.rand(0, 1 << 20));
        d.ops = d.successful_ops = a.rand(1, 100);
        e.add_usage(a.pick({"put_obj", "get_obj", "list_bucket"}), d);
        info.entries.push_back(e);
      }
      WOp op;
      cls_rgw_usage_log_add(op, info);
      co_await rgw_write(a, c, o, "rgw-usage-add", std::move(op));
      break;
    }
    case 5: case 6: {
      const string u = a.chance(0.5) ? user() : string();
      const string b = bucket();
      const uint64_t from = hour * a.rand(0, 3), to = hour * a.rand(3, 8);
      for (int i = 0; i < 20; ++i) {
        WOp op;
        cls_rgw_usage_log_trim(op, u, b, from, to);
        auto reply = co_await rgw_write(a, c, o, "rgw-trim-loop", std::move(op));
        if (!reply) {
          break;
        }
      }
      break;
    }
    case 7: {
      if (a.chance(0.3)) {
        WOp op;
        cls_rgw_usage_log_clear(op);
        co_await rgw_write(a, c, o, "rgw-usage-clear", std::move(op));
      }
      break;
    }
    default: {
      rgw_cls_usage_log_read_op l;
      l.start_epoch = 0;
      l.end_epoch = hour * a.rand(1, 8);
      l.owner = a.chance(0.5) ? user() : string();
      l.bucket = bucket();
      l.max_entries = a.pick({3, 1000});
      for (int page = 0; page < 5; ++page) {
        ROp op;
        op.call("rgw", "user_usage_log_read", l);
        auto reply = co_await a.r.read(c, o, "cls-omap-list", std::move(op));
        auto listed = reply.get<rgw_cls_usage_log_read_ret>(0);
        if (!listed || !listed->truncated) {
          break;
        }
        l.iter = listed->next_iter;
      }
      break;
    }
    }
  };
  co_await crowd(a, a.rand(1, 5), a.rand(20, 100), step);
  co_await a.r.retire(o);
}

Awaitable<> rgw_user(Actor& a)
{
  auto buckets = a.meta_object("alice.buckets");
  auto account = a.meta_object("RGW12345.users");
  const vector<ObjectRef> all{buckets, account};
  auto name = [&] { return "bucket" + std::to_string(a.rand(0, 30)); };
  const uint32_t limit = a.rand(3, 20);
  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 14)) {
    case 0: case 1: case 2: case 3: {
      list<cls_user_bucket_entry> entries;
      for (int i = a.chance(0.1) ? a.rand(10, 100) : 1; i > 0; --i) {
        cls_user_bucket_entry e;
        e.bucket.name = name();
        e.bucket.bucket_id = e.bucket.marker = a.text(20);
        e.size = e.size_rounded = a.rand(0, 1ul << 30);
        e.count = a.rand(0, 1000);
        e.creation_time = real_clock::now();
        e.user_stats_sync = a.chance(0.7);
        entries.push_back(e);
      }
      WOp op;
      cls_user_set_buckets(op, entries, a.chance(0.5));
      co_await rgw_write(a, c, buckets, "rgw-user-stats", std::move(op));
      break;
    }
    case 4: {
      cls_user_bucket b;
      b.name = name();
      WOp op;
      cls_user_remove_bucket(op, b);
      co_await rgw_write(a, c, buckets, "rgw-user-stats", std::move(op));
      break;
    }
    case 5: {
      // rgw_sync_all_stats(): each bucket's from its index, then that it is done
      cls_user_list_buckets_op l;
      l.max_entries = a.pick({5, 1000});
      bool ok = true;
      for (bool more = true; ok && more && !a.r.stopping(); ) {
        ROp r_op;
        r_op.call("user", "list_buckets", l);
        auto reply = co_await a.r.read(c, buckets, "cls-omap-list", std::move(r_op));
        auto r = reply.get<cls_user_list_buckets_ret>(0);
        if (!r) {
          break;
        }
        for (auto& e : r->entries) {
          cls_user_bucket_entry entry = e;
          entry.user_stats_sync = true;
          entry.size = entry.size_rounded = a.rand(0, 1ul << 30);
          entry.count = a.rand(0, 1000);
          list<cls_user_bucket_entry> one;
          one.push_back(entry);
          WOp op;
          cls_user_set_buckets(op, one, false);
          auto written = co_await rgw_write(a, c, buckets, "rgw-user-stats", std::move(op));
          ok = ok && written;
        }
        l.marker = r->marker;
        more = r->truncated;
      }
      WOp op;
      cls_user_complete_stats_sync(op);
      co_await rgw_write(a, c, buckets, "rgw-user-stats", std::move(op));
      break;
    }
    case 6: {
      if (a.chance(0.3)) {
        WOp op;
        cls_user_reset_stats(op);
        co_await rgw_write(a, c, buckets, "rgw-user-reset", std::move(op));
        break;
      }
      // In pages: only the last one changes something
      cls_user_reset_stats2_op call;
      for (int page = 0; page < 10; ++page) {
        call.time = real_clock::now();
        WOp op;
        op.call("user", "reset_user_stats2", call);
        auto reply = co_await rgw_write(a, c, buckets, "rgw-user-reset", std::move(op),
                                        librados::OPERATION_RETURNVEC);
        auto r = reply.get<cls_user_reset_stats2_ret>(0);
        if (!r || !r->truncated) {
          break;
        }
        call.marker = r->marker;
        call.acc_stats = r->acc_stats;
      }
      break;
    }
    case 7: case 8: {
      cls_user_list_buckets_op l;
      l.max_entries = a.rand(1, 20);
      if (a.chance(0.3)) {
        l.end_marker = "bucket2";
      }
      for (int page = 0; page < 10; ++page) {
        ROp op;
        op.call("user", "list_buckets", l);
        auto reply = co_await a.r.read(c, buckets, "cls-omap-list", std::move(op));
        auto r = reply.get<cls_user_list_buckets_ret>(0);
        if (!r || !r->truncated) {
          break;
        }
        l.marker = r->marker;
      }
      break;
    }
    case 9: {
      ROp op;
      cls_user_get_header(op, nullptr, nullptr);
      co_await a.r.read(c, buckets, "cls-omap-point-read", std::move(op));
      break;
    }
    case 10: case 11: {
      if (a.chance(0.5)) {
        // The number of them, for a limit that RGW checks itself
        ROp count;
        count.omap_get_header(nullptr, nullptr);
        co_await a.r.read(c, account, "omap-get-header", std::move(count));
      }
      cls_user_account_resource res;
      res.name = "User" + std::to_string(a.rand(0, 30));
      res.path = a.pick({"/", "/division/"}) + res.name;
      res.metadata = a.bl(a.text(20));
      WOp op;
      cls_user_account_resource_add(op, res, a.chance(0.7), limit);
      co_await rgw_write(a, c, account, "rgw-user-stats", std::move(op));
      break;
    }
    case 12: {
      WOp op;
      cls_user_account_resource_rm(op, "USER" + std::to_string(a.rand(0, 30)));
      co_await rgw_write(a, c, account, "rgw-user-stats", std::move(op));
      break;
    }
    case 13: {
      cls_user_account_resource unused;
      ROp op;
      cls_user_account_resource_get(op, "user" + std::to_string(a.rand(0, 30)), unused, nullptr);
      co_await a.r.read(c, account, "cls-omap-point-read", std::move(op));
      break;
    }
    default: {
      vector<cls_user_account_resource> unused;
      ROp op;
      cls_user_account_resource_list(op, a.chance(0.5) ? "" : "user2", a.pick({"", "/division/"}),
                                     a.rand(1, 20), unused, nullptr, nullptr, nullptr);
      co_await a.r.read(c, account, "cls-omap-list", std::move(op));
      break;
    }
    }
  };
  co_await crowd(a, a.rand(1, 5), a.rand(40, 200), step);
  co_await retire_all(a, all);
}

/*
 * Logs in omap that many add to while some read and trim: metadata log, data
 * log, objects to expire, sync errors.
 */
Awaitable<> rgw_logs(Actor& a)
{
  auto log = a.meta_object("meta.log.1");
  auto hint = a.meta_object("obj_delete_at_hint.0");
  auto errors = a.meta_object("error_repo");
  const vector<ObjectRef> all{log, hint, errors};
  int number = 0;
  // The keys sort by it, and the entries of one microsecond by the version
  // that the OSD gives them, which is not known here.
  auto stamp = [last = real_time()] () mutable {
    last = std::max<real_time>(real_clock::now(), last + 1us);
    return last;
  };
  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 13)) {
    case 0: case 1: case 2: case 3: {
      vector<cls::log::entry> entries;
      for (int i = a.chance(0.2) ? a.rand(2, 30) : 1; i > 0; --i) {
        bufferlist bl = a.bl(a.text(a.rand(10, 200)));
        entries.emplace_back(stamp(), "bucket", "name" + std::to_string(++number), std::move(bl));
      }
      WOp op;
      cls_log_add(op, entries, a.chance(0.8));
      co_await rgw_write(a, c, log, "rgw-log-add", std::move(op));
      break;
    }
    case 4: case 5: {
      cls::log::ops::list_op l;
      l.from_time = real_clock::now() - 1h;
      l.to_time = real_clock::now() + 1h;
      l.max_entries = a.rand(1, 50);
      string last;
      for (int page = 0; page < 5; ++page) {
        ROp op;
        op.call("log", "list", l);
        auto reply = co_await a.r.read(c, log, "cls-omap-list", std::move(op));
        auto r = reply.get<cls::log::ops::list_ret>(0);
        if (!r || r->entries.empty()) {
          break;
        }
        last = l.marker = past(r->marker, '_');
        if (!r->truncated) {
          break;
        }
      }
      if (!last.empty() && a.chance(0.4)) {
        for (int i = 0; i < 10; ++i) {
          WOp op;
          cls_log_trim(op, {}, {}, "", last);
          auto reply = co_await rgw_write(a, c, log, "rgw-trim-loop", std::move(op));
          if (!reply) {
            break;
          }
        }
      }
      break;
    }
    case 6: {
      ROp op;
      cls_log_info(op, nullptr);
      co_await a.r.read(c, log, "cls-omap-point-read", std::move(op));
      break;
    }
    case 7: case 8: {
      list<cls_timeindex_entry> entries;
      for (int i = a.rand(1, 5); i > 0; --i) {
        cls_timeindex_entry e;
        e.key_ts = utime_t(1700000000 + a.rand(0, 1000), a.rand(0, 1000));
        e.key_ext = "obj" + std::to_string(a.rand(0, 40));
        e.value = a.bl(a.text(50));
        entries.push_back(e);
      }
      WOp op;
      cls_timeindex_add(op, entries);
      co_await rgw_write(a, c, hint, "rgw-timeindex-add", std::move(op));
      break;
    }
    case 9: {
      cls_timeindex_list_op l;
      l.from_time = utime_t();
      l.to_time = utime_t(1700000000 + a.rand(0, 1100), 0);
      l.max_entries = a.rand(1, 20);
      ROp op;
      op.call("timeindex", "list", l);
      auto reply = co_await a.r.read(c, hint, "cls-omap-list", std::move(op));
      auto r = reply.get<cls_timeindex_list_ret>(0);
      if (r && !r->entries.empty()) {
        WOp trim;
        cls_timeindex_trim(trim, utime_t(), utime_t(), "", r->marker);
        co_await rgw_write(a, c, hint, "rgw-trim-loop", std::move(trim));
      }
      break;
    }
    case 10: case 11: case 12: {
      // A key's value is a time, and only a newer one replaces or removes it
      cls::cmpomap::ComparisonMap values;
      for (int i = a.rand(1, 5); i > 0; --i) {
        bufferlist v;
        encode(a.rand(1, 1000), v);
        values["bucket" + std::to_string(a.rand(0, 20))] = v;
      }
      bufferlist zero;
      encode(uint64_t(0), zero);
      WOp op;
      int r = a.chance(0.6)
        ? cls::cmpomap::cmp_set_vals(op, cls::cmpomap::Mode::U64, cls::cmpomap::Op::GT, values,
                                     zero)
        : cls::cmpomap::cmp_rm_keys(op, cls::cmpomap::Mode::U64, cls::cmpomap::Op::GTE, values);
      ceph_assert(r == 0);
      co_await rgw_write(a, c, errors, "rgw-cmpomap", std::move(op));
      break;
    }
    default: {
      ROp op;
      op.omap_get_vals2("", a.rand(1, 30), nullptr, nullptr, nullptr);
      co_await a.r.read(c, errors, "omap-get-vals", std::move(op));
      cls::cmpomap::ComparisonMap values;
      bufferlist v;
      encode(a.rand(1, 1000), v);
      values["bucket" + std::to_string(a.rand(0, 20))] = v;
      ROp cmp;
      int r = cls::cmpomap::cmp_vals(cmp, cls::cmpomap::Mode::U64, cls::cmpomap::Op::GTE, values,
                                     v);
      ceph_assert(r == 0);
      co_await a.r.read(c, errors, "cls-omap-point-read", std::move(cmp));
      break;
    }
    }
  };
  co_await crowd(a, a.rand(2, 8), a.rand(50, 250), step);
  co_await retire_all(a, all);
}

/// The data log's semaphores: which buckets have a log entry under way
Awaitable<> rgw_semaphores(Actor& a)
{
  auto o = a.meta_object("data_log.sem");
  map<string, int> held;
  Step step = [&] (Client& c) -> Awaitable<> {
    boost::container::flat_set<string> keys;
    for (int i = a.chance(0.1) ? a.rand(10, 200) : a.rand(1, 3); i > 0; --i) {
      keys.insert("bucket:" + std::to_string(a.rand(0, 250)));
    }
    switch (a.rand(0, 9)) {
    case 0: case 1: case 2: case 3: {
      WOp op;
      op.call("sem_set", "increment", cls::sem_set::increment(keys));
      co_await a.r.write(c, o, "rgw-sem-set", std::move(op));
      break;
    }
    case 4: case 5: case 6: {
      WOp op;
      op.call("sem_set", "decrement",
              cls::sem_set::decrement(keys, a.pick({0ns, 0ns, 1000000000ns})));
      co_await a.r.write(c, o, "rgw-sem-set", std::move(op));
      break;
    }
    case 7: {
      std::unordered_map<string, uint64_t> values;
      for (auto& k : keys) {
        values[k] = a.rand(0, 3);
      }
      WOp op;
      op.call("sem_set", "reset", cls::sem_set::reset(values));
      co_await a.r.write(c, o, "rgw-sem-set", std::move(op));
      break;
    }
    default: {
      cls::sem_set::list_op l;
      l.count = a.rand(1, 100);
      for (int page = 0; page < 10; ++page) {
        ROp op;
        op.call("sem_set", "list", l);
        auto reply = co_await a.r.read(c, o, "cls-omap-list", std::move(op));
        auto r = reply.get<cls::sem_set::list_ret>(0);
        if (!r || r->cursor.empty()) {
          break;
        }
        l.cursor = r->cursor;
      }
      break;
    }
    }
  };
  WOp op;
  op.create(true);
  co_await a.r.write(a.client(), o, "create-excl", std::move(op));
  co_await crowd(a, a.rand(2, 6), a.rand(30, 150), step);
  co_await a.r.retire(o);
}

/*
 * System objects: small, with a version in an xattr. Read, change, and write if
 * the version is still the same (svc_sys_obj_core.cc, config/, rgw_log_backing.cc).
 */
Awaitable<> rgw_sysobj(Actor& a)
{
  auto o = a.meta_object("bucket.meta");
  Step step = [&] (Client& c) -> Awaitable<> {
    // Read it, in one of several ways
    ROp r;
    const char *shape;
    int version = -1;
    const int kind = a.rand(0, 9);
    // The coroutines that sync zones ask for all that a length can say
    const uint64_t all = a.chance(0.3) ? UINT64_MAX : 0;
    if (kind == 0) {
      r.read(0, all, nullptr, nullptr);
      if (!all && a.chance(0.5)) {
        r.getxattrs(nullptr, nullptr);
      }
      shape = "rgw-sysobj-read-noversion";
    } else {
      if (a.chance(0.1)) {
        obj_version any(a.rand(1, 5), "");
        cls_version_check(r, any, VER_COND_GE);
      }
      version = r.size();
      cls_version_read(r, nullptr);
      if (kind == 1) {
        r.getxattrs(nullptr, nullptr);
        r.stat2(nullptr, nullptr, nullptr);
        shape = "rgw-sysobj-stat-version";
      } else if (kind == 2 && version == 1) {
        r.read(0, all, nullptr, nullptr);
        shape = "rgw-gen-read";
      } else {
        if (a.chance(0.5)) {
          r.stat2(nullptr, nullptr, nullptr);
        }
        r.read(0, 0, nullptr, nullptr);
        r.getxattrs(nullptr, nullptr);
        shape = "rgw-sysobj-read";
      }
    }
    auto reply = co_await a.r.read(c, o, shape, std::move(r));
    if (kind <= 1 || a.chance(0.2)) {
      co_return;
    }
    std::optional<cls_version_read_ret> old;
    if (version >= 0) {
      old = reply.get<cls_version_read_ret>(version);
    }

    WOp op;
    auto check = [&] {
      if (old && a.chance(0.9)) {
        cls_version_check(op, old->objv, VER_COND_EQ);
      }
      if (old && old->objv.ver && a.chance(0.7)) {
        cls_version_inc(op);
      } else {
        obj_version v(1, a.text(24));
        cls_version_set(op, v);
      }
    };
    auto attrs = [&] {
      for (int i = a.rand(0, 4); i > 0; --i) {
        op.setxattr(("user.rgw.attr" + std::to_string(a.rand(0, 9))).c_str(),
                    a.bl(a.text(a.rand(0, 300))));
      }
    };
    const bufferlist bl = a.data_of(a.chance(0.05) ? 0 : a.rand(1, a.chance(0.1) ? 200000 : 3000));
    switch (a.rand(0, 12)) {
    case 0: case 1: case 2: case 3:
      op.remove();
      op.set_op_flags2(librados::OP_FAILOK);
      op.create(false);
      check();
      op.write_full(bl);
      attrs();
      shape = "replace-objv";
      break;
    case 4: {
      op.create(true);
      obj_version v(1, a.text(24));
      cls_version_set(op, v);
      op.write_full(bl);
      attrs();
      shape = "create-objv-writefull";
      break;
    }
    case 5:
      check();
      op.write_full(bl);
      shape = "objv-writefull";
      break;
    case 6: {
      op.assert_exists();
      obj_version v = old ? old->objv : obj_version(1, "x");
      cls_version_check(op, v, VER_COND_EQ);
      cls_version_inc(op);
      op.write_full(bl);
      shape = "cfg-writefull-must-exist";
      break;
    }
    case 7: {
      obj_version v = old ? old->objv : obj_version(1, "");
      cls_version_check(op, v, VER_COND_GE);
      op.write_full(bl);
      cls_version_inc(op);
      shape = "gen-writefull";
      break;
    }
    case 8:
      op.create(false);
      if (a.chance(0.5)) {
        cls_version_inc(op);
      }
      op.write_full(bl);
      shape = "create-any-writefull";
      break;
    case 9:
      op.remove();
      op.set_op_flags2(librados::OP_FAILOK);
      op.create(false);
      op.write_full(bl);
      attrs();
      shape = "replace";
      break;
    case 10:
      if (a.chance(0.3)) {
        op.create(true);
      }
      check();
      op.rmxattr("user.rgw.attr1");
      attrs();
      shape = "rgw-sys-set-attrs";
      break;
    case 11:
      // The new version is written and goes away with the object
      check();
      op.remove();
      shape = "objv-delete";
      break;
    default:
      op.assert_exists();
      op.set_alloc_hint2(100000, 100000, 0);
      op.write_full(bl);
      shape = "guard-writefull";
      break;
    }
    co_await rgw_write(a, c, o, shape, std::move(op));
  };
  co_await crowd(a, a.rand(2, 6), a.rand(40, 200), step);
  co_await a.r.retire(o);
}

/// One time passwords: omap and a version, and results that are read later
Awaitable<> rgw_otp(Actor& a)
{
  auto o = a.meta_object("otp.user");
  using namespace rados::cls::otp;
  Step step = [&] (Client& c) -> Awaitable<> {
    const string id = "device" + std::to_string(a.rand(0, 3));
    otp_info_t config;
    config.type = OTP_TOTP;
    config.id = id;
    config.seed = "0123456789abcdef";
    config.seed_type = OTP_SEED_HEX;
    config.window = 2;
    config.step_size = 30;      // older attempts are dropped, which no read shows
    switch (a.rand(0, 7)) {
    case 0: case 1: {
      WOp op;
      const bool all = a.chance(0.4);
      if (all) {
        op.remove();
        op.set_op_flags2(librados::OP_FAILOK);
        op.create(false);
      }
      if (a.chance(0.2)) {
        obj_version v(1, "");
        cls_version_check(op, v, VER_COND_GE);
      }
      obj_version v(a.rand(1, 9), a.text(24));
      cls_version_set(op, v);
      list<otp_info_t> entries{config};
      OTP::set(&op, entries);
      co_await rgw_write(a, c, o, all ? "replace-otp" : "rgw-otp-write", std::move(op));
      break;
    }
    case 2: {
      WOp op;
      obj_version v(a.rand(1, 9), a.text(24));
      cls_version_set(op, v);
      OTP::remove(&op, id);
      co_await rgw_write(a, c, o, "rgw-otp-write", std::move(op));
      break;
    }
    case 3: case 4: {
      cls_otp_check_otp_op check;
      check.id = id;
      check.val = std::to_string(a.rand(100000, 999999));
      check.token = a.text(16);
      WOp op;
      op.call("otp", "otp_check", check);
      auto checked = co_await rgw_write(a, c, o, "rgw-otp-check", std::move(op));
      if (checked) {
        // OTP::check() sends the same again, and not a cls_otp_get_result_op
        ROp r;
        r.call("otp", "otp_get_result", check);
        co_await a.r.read(c, o, "rgw-otp-result", std::move(r));
      }
      break;
    }
    case 5: {
      cls_otp_get_otp_op get;
      get.get_all = true;
      ROp op;
      if (a.chance(0.5)) {
        op.assert_exists();
      }
      cls_version_read(op, nullptr);
      op.call("otp", "otp_get", get);
      co_await a.r.read(c, o, "rgw-otp-list", std::move(op));
      break;
    }
    default: {
      ROp op;
      cls_otp_get_current_time_op get;
      op.call("otp", "get_current_time", get);
      co_await a.r.read(c, o, "cls-no-object", std::move(op));
      break;
    }
    }
  };
  co_await crowd(a, a.rand(1, 4), a.rand(50, 150), step);
  co_await a.r.retire(o);
}

/*
 * Leases on control objects whose data, xattrs and omap change meanwhile, with
 * holders that come back too late.
 */
Awaitable<> rgw_lease(Actor& a)
{
  auto o = a.meta_object("sync-status.lock");
  const string attr = "user.rgw.epoch";
  Step step = [&] (Client& c) -> Awaitable<> {
    rados::cls::lock::Lock lock("sync_lock");
    lock.set_cookie(a.text(16));
    lock.set_tag(a.pick({"", "", "tag"}));
    lock.set_duration(utime_t(a.pick({0, 1, 1, 30}), 0));
    const bool must_exist = a.chance(0.5);
    WOp op;
    if (must_exist) {
      op.assert_exists();
    }
    if (a.chance(0.35)) {
      lock.lock_shared(&op);
    } else {
      lock.lock_exclusive(&op);
    }
    auto locked = co_await rgw_write(a, c, o, must_exist ? "lock-exists" : "lock", std::move(op));
    if (!locked) {
      switch (a.rand(0, 4)) {
      case 0: {
        cls_lock_get_info_op get;
        get.name = "sync_lock";
        ROp r;
        r.call("lock", "get_info", get);
        auto reply = co_await a.r.read(c, o, "cls-xattr-read", std::move(r));
        auto info = reply.get<cls_lock_get_info_reply>(0);
        if (info && !info->lockers.empty()) {
          auto& [id, locker] = *info->lockers.begin();
          WOp b;
          rados::cls::lock::break_lock(&b, "sync_lock", id.cookie, id.locker);
          if (auto next = std::next(info->lockers.begin());
              next != info->lockers.end() || a.chance(0.15)) {
            // all of them at once, one of whom may be gone
            const bool gone = next == info->lockers.end();
            rados::cls::lock::break_lock(&b, "sync_lock", gone ? "nobody" : next->first.cookie,
                                         gone ? id.locker : next->first.locker);
            co_await rgw_write(a, c, o, "break-lock-batch", std::move(b));
          } else {
            co_await rgw_write(a, c, o, "lock", std::move(b));
          }
        }
        break;
      }
      case 1: {
        ROp r;
        r.call("lock", "list_locks");
        co_await a.r.read(c, o, "cls-xattr-read", std::move(r));
        break;
      }
      default:
        co_await a.r.sleep(std::chrono::milliseconds(a.rand(10, 300)));
      }
      co_return;
    }
    for (int i = a.rand(0, 5); i > 0 && !a.r.stopping(); --i) {
      switch (a.rand(0, 6)) {
      case 0: {
        lock.set_may_renew(true);
        WOp renew;
        renew.assert_exists();
        lock.lock_exclusive(&renew);
        co_await rgw_write(a, c, o, "lock-exists", std::move(renew));
        break;
      }
      case 1: {
        WOp w;
        w.assert_exists();
        w.omap_set({{"key" + std::to_string(a.rand(0, 9)), a.bl(a.text(20))}});
        if (a.chance(0.5)) {
          cls_version_inc(w);
          co_await rgw_write(a, c, o, "guard-omap-version-inc", std::move(w));
        } else {
          co_await rgw_write(a, c, o, "guard-omap-set", std::move(w));
        }
        break;
      }
      case 2: {
        WOp w;
        w.write_full(a.data_of(a.rand(1, 2000)));
        co_await rgw_write(a, c, o, "writefull", std::move(w));
        break;
      }
      case 3: {
        // Compare and swap of an xattr that may not be there
        ROp r;
        r.getxattr(attr.c_str(), nullptr, nullptr);
        auto reply = co_await a.r.read(c, o, "getxattr", std::move(r));
        WOp w;
        w.cmpxattr(attr.c_str(), LIBRADOS_CMPXATTR_OP_EQ, reply ? reply.outs[0] : bufferlist());
        w.setxattr(attr.c_str(), a.bl(a.text(16)));
        co_await rgw_write(a, c, o, "cmpxattr-setxattr-cas", std::move(w));
        break;
      }
      case 4: {
        // Bucket logging lists what to commit, as long as it has the lock
        ROp r;
        r.assert_exists();
        lock.assert_locked_exclusive(&r);
        r.omap_get_vals2("", 1000, nullptr, nullptr, nullptr);
        r.getxattr(attr.c_str(), nullptr, nullptr);
        co_await a.r.read(c, o, "rgw-bl-list-locked", std::move(r));
        break;
      }
      case 5: {
        WOp w;
        w.create(false);
        w.omap_set({{"commit" + std::to_string(a.rand(0, 9)), a.bl(a.text(20))}});
        if (a.chance(0.5)) {
          w.setxattr("user.rgw.bl_target", a.bl(a.text(20)));
        }
        co_await rgw_write(a, c, o, "rgw-bl-commit-add", std::move(w));
        break;
      }
      default:
        co_await a.r.sleep(std::chrono::milliseconds(a.pick({1, 10, 100, 1100})));
      }
    }
    if (a.chance(0.2)) {
      co_return;                // died: the lock stays until it expires
    }
    if (a.chance(0.1)) {
      WOp rm;
      lock.assert_locked_exclusive(&rm);
      rm.remove();
      co_await rgw_write(a, c, o, "locked-delete", std::move(rm));
      co_return;
    }
    const bool exists = a.chance(0.5);
    WOp unlock;
    if (exists) {
      unlock.assert_exists();
    }
    lock.unlock(&unlock);
    co_await rgw_write(a, c, o, exists ? "lock-exists" : "lock", std::move(unlock));
  };
  co_await crowd(a, a.rand(2, 5), a.rand(20, 100), step);
  // Generation 0 of a log is emptied, not deleted
  WOp op;
  op.omap_set_header(bufferlist());
  op.omap_clear();
  op.truncate(0);
  co_await a.r.write(a.client(), o, "rgw-log-gen0-clean", std::move(op));
  co_await a.r.audit(o);
  WOp header;
  header.omap_clear();
  co_await a.r.write(a.client(), o, "omap-clear", std::move(header));
  co_await a.r.retire(o);
}

/*
 * A scan for objects with the same content: gateways share the work by locks on
 * tokens and pass tables to each other (rgw_dedup_cluster.cc).
 */
struct DedupScan {
  Actor& a;
  ObjectRef epoch;
  vector<ObjectRef> tokens, slabs, all;

  explicit DedupScan(Actor& a) : a(a), epoch(a.meta_object("dedup.epoch.token")) {
    for (int i = 0; i < 6; ++i) {
      const string n = std::to_string(i);
      tokens.push_back(a.meta_object((i < 3 ? "WRK.TK." : "MD5.TK.") + n));
      slabs.push_back(a.meta_object("SLB." + n));
    }
    all = tokens;
    all.insert(all.end(), slabs.begin(), slabs.end());
    all.push_back(epoch);
  }
  Awaitable<> restart(Client& c);
  Awaitable<> join(Client& c);
  Awaitable<> progress(Client& c, ObjectRef token) {
    WOp op;
    op.setxattr("shard_progress", a.bl(a.text(60)));
    co_await rgw_write(a, c, token, "setxattr", std::move(op));
  }
};

/// cluster::set_epoch(), and swap_epoch() for a new scan
Awaitable<> DedupScan::restart(Client& c)
{
  const char *attr = "rgw.dedup.attr.epoch";
  ROp r;
  r.getxattr(attr, nullptr, nullptr);
  auto old = co_await a.r.read(c, epoch, "getxattr", std::move(r));
  if (old.rc == -ENOENT) {
    WOp create;
    create.create(true);
    co_await rgw_write(a, c, epoch, "create-excl", std::move(create));
  }
  WOp op;
  op.cmpxattr(attr, LIBRADOS_CMPXATTR_OP_EQ, old ? old.outs[0] : bufferlist());
  op.setxattr(attr, a.bl(a.text(40)));
  auto won = co_await rgw_write(a, c, epoch, "cmpxattr-setxattr-cas", std::move(op));
  if (!won) {
    co_return;
  }
  // cleanup_prev_run() and create_shard_tokens()
  for (auto& o : tokens) {
    ROp stat;
    stat.stat2(nullptr, nullptr, nullptr);
    auto found = co_await a.r.read(c, o, "stat", std::move(stat));
    if (found) {
      WOp rm;
      rm.remove();
      co_await rgw_write(a, c, o, "delete", std::move(rm));
    }
  }
  for (auto& o : tokens) {
    WOp create;
    create.create(true);
    co_await rgw_write(a, c, o, "create-excl", std::move(create));
  }
}

Awaitable<> DedupScan::join(Client& c)
{
  const string cookie = a.text(16);
  for (size_t i = 0; i < tokens.size() && !a.r.stopping(); ++i) {
    auto token = tokens[i];
    rados::cls::lock::Lock lock(token->name);
    lock.set_cookie(cookie);
    lock.set_description("dedup_shard_token");  // and it never expires
    WOp take;
    take.assert_exists();
    lock.lock_exclusive(&take);
    auto locked = co_await rgw_write(a, c, token, "lock-exists", std::move(take));
    if (!locked) {
      continue;
    }
    co_await progress(c, token);
    for (auto& slab : slabs) {
      constexpr uint64_t block = 8192;
      if (i < 3) {
        WOp op;
        op.write_full(a.data_of(block * a.rand(1, 32)));
        co_await rgw_write(a, c, slab, "writefull", std::move(op));
      } else {
        ROp op;
        const bool whole = a.chance(0.5);
        op.read(whole ? 0 : block * a.rand(0, 31), whole ? 0 : block, nullptr, nullptr);
        co_await a.r.read(c, slab, whole ? "read-whole" : "read", std::move(op));
      }
      if (a.chance(0.3)) {
        co_await progress(c, token);
      }
      if (a.chance(0.01)) {
        co_return;              // died, and nobody can take over
      }
    }
    co_await progress(c, token);
  }
}

Awaitable<> rgw_dedup_scan(Actor& a)
{
  DedupScan d(a);
  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 5)) {
    case 0: co_await d.restart(c); break;
    case 1: case 2: co_await d.join(c); break;
    default:
      // Is the shard done, or is whoever has it alive?
      for (auto& o : d.tokens) {
        ROp op;
        op.getxattr("shard_progress", nullptr, nullptr);
        co_await a.r.read(c, o, "getxattr", std::move(op));
      }
      break;
    }
  };
  co_await d.restart(a.client());
  co_await crowd(a, a.rand(2, 4), a.rand(20, 60), step);
  co_await retire_all(a, d.all);
}

} // anonymous namespace

void add_rgw_index_actors(vector<ActorType>& types)
{
  const unsigned meta = ActorType::omap | ActorType::class_reads;
  types.push_back({"rgw-index", 10, meta, rgw_index});
  types.push_back({"rgw-reshard", 4, meta, rgw_reshard});
  types.push_back({"rgw-gc", 5, meta, rgw_gc});
  types.push_back({"rgw-lifecycle", 1, meta, rgw_lifecycle});
  types.push_back({"rgw-usage", 2, meta, rgw_usage});
  types.push_back({"rgw-user", 3, meta, rgw_user});
  types.push_back({"rgw-logs", 4, meta, rgw_logs});
  types.push_back({"rgw-semaphores", 2, meta, rgw_semaphores});
  types.push_back({"rgw-sysobj", 5, ActorType::nothing, rgw_sysobj});
  types.push_back({"rgw-otp", 1, meta, rgw_otp});
  types.push_back({"rgw-lease", 4, meta, rgw_lease});
  types.push_back({"rgw-dedup-scan", 1, meta, rgw_dedup_scan});
  add_rgw_queue_actors(types);
}

} // namespace client_ops
