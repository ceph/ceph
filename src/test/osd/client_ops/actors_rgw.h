// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_types.h"
#include "cls/version/cls_version_types.h"

#include "Runner.h"

namespace client_ops {

/// RGW sets FULL_TRY on every write
Awaitable<Reply> rgw_write(Actor& a, Client& c, ObjectRef o, const char *shape,
                           WOp op, int flags = 0,
                           std::optional<ceph::real_time> mtime = {});

/// A head as RGWRados::get_obj_state() sees it
struct HeadState {
  int rc = 0;
  std::map<std::string, bufferlist> attrs;
  uint64_t size = 0;
  ceph::real_time mtime;
  uint64_t version = 0;
  obj_version objv;

  explicit operator bool() const { return rc >= 0; }
  bool has(const std::string& name) const { return attrs.contains(name); }
  /// Empty when there is none
  std::string attr(const std::string& name) const {
    auto p = attrs.find(name);
    return p == attrs.end() ? std::string() : p->second.to_str();
  }
};
Awaitable<HeadState> stat_head(Actor& a, Client& c, ObjectRef o, bool raw = false);

// --- the bucket index ---

/// What a gateway gets while an index shard is resharded
constexpr int BUSY_RESHARDING = 2300;

/// The index of a bucket, in shards that a reshard replaces by others. What
/// RGW keeps of it in the bucket's metadata is only in memory here.
struct BucketIndex {
  using Shards = std::vector<ObjectRef>;
  using Fill = std::function<void(WOp&)>;
  /// The object that an entry stands for, or null when it is not known
  using HeadOf = std::function<ObjectRef(const cls_rgw_obj_key&)>;
  enum class Reshard { none, logrecord, in_progress };

  struct Layout {
    Shards current;
    std::optional<Shards> target;
    Reshard resharding = Reshard::none;
    uint64_t gen = 0;
    size_t shard_of(const std::string& key, size_t num) const;
    ObjectRef shard(const std::string& key) const {
      return current[shard_of(key, current.size())];
    }
  };

  Actor& a;
  const std::string name;
  bool logged;                  ///< other zones read the log in the index
  Layout layout;
  std::map<Client*, Layout> cached;     ///< what each gateway knows of it
  std::deque<Shards> old_logs;  ///< replaced shards, of which the log is still read
  ObjectRef reshard_lock;
  std::vector<ObjectRef> all;

  BucketIndex(Actor& a, const std::string& name);
  Awaitable<> init(int shards);

  /// RGWRados::guard_reshard(): send a write to the shard of a key, and again
  /// when that shard was replaced
  Awaitable<Reply> operate(Client& c, const std::string& key, const char *shape,
                           const Fill& fill, int flags = 0);
  /// A lone call, that does not care whether the shard was replaced
  Awaitable<Reply> get(Client& c, const std::string& key, const std::string& instance,
                       BIIndexType type);
  /// RGWRados::cls_bucket_list_ordered(): list all shards, look at the heads of
  /// entries that somebody left pending, and tell the index what is right
  Awaitable<> list(Client& c, const HeadOf& head, bool versions, bool check_all = false);
  /// Another zone reads the log, and what all have read is trimmed
  Awaitable<> read_log(Client& c);
  /// radosgw-admin bucket check, bilog and bucket sync commands
  Awaitable<> admin(Client& c, const HeadOf& head);
  Awaitable<> read_headers(Client& c);
  /// Move all entries to new shards while the others go on. False: it died.
  Awaitable<bool> reshard(Client& c);

private:
  Layout& known(Client& c) { return cached.try_emplace(&c, layout).first->second; }
  Awaitable<Shards> make_shards(Client& c, int num, uint64_t gen);
  Awaitable<> on_all(Client& c, Shards shards, const char *shape, Fill fill);
  Awaitable<int> wait_for_reshard(Client& c, const std::string& key);
  Awaitable<> set_status(Client& c, cls_rgw_reshard_status status);
  Awaitable<bool> copy_entries(Client& c, bool log, const Fill& renew);
  Awaitable<> trim_reshard_log(Client& c);
  Awaitable<> cancel_reshard(Client& c);
};

/// rgw_obj_key::get_loc(), by the key in the index: only an object whose name
/// starts with '_' has a locator, that is its name. The key has one more '_'.
inline std::string locator_of(const std::string& key)
{
  return key.starts_with("__") ? key.substr(1) : "";
}

/// RGWRados::Bucket::UpdateIndex: what goes around the change of a head
struct UpdateIndex {
  BucketIndex& index;
  const cls_rgw_obj_key key;
  std::string tag;
  uint16_t bilog_flags = 0;
  std::list<cls_rgw_obj_key> remove_objs;

  UpdateIndex(BucketIndex& index, const cls_rgw_obj_key& key, uint16_t bilog_flags = 0);
  Awaitable<bool> prepare(Client& c, RGWModifyOp what);
  /// version: what the head has now
  Awaitable<> complete(Client& c, RGWModifyOp what, uint64_t version,
                       rgw_bucket_dir_entry_meta meta = {});
  /// The entry of a part that a finished upload has. Nobody prepared this.
  Awaitable<> remove_stray(Client& c);
  Awaitable<> cancel(Client& c);
};
rgw_bucket_dir_entry_meta entry_meta(Actor& a);

/// What RGW does in its index, log and metadata pools
void add_rgw_index_actors(std::vector<ActorType>& types);
/// The queues that RGW keeps for notifications, and its logs
void add_rgw_queue_actors(std::vector<ActorType>& types);

} // namespace client_ops
