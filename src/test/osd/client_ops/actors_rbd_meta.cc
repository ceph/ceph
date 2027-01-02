// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: what librbd and rbd-mirror keep besides the data: headers,
 * directories, trash, groups, mirroring and journals.
 */

#include "cls/journal/cls_journal_client.h"
#include "cls/journal/cls_journal_types.h"
#include "cls/lock/cls_lock_client.h"
#include "cls/rbd/cls_rbd_client.h"
#include "include/rbd/features.h"
#include "include/rbd_types.h"

#include "ClsHost.h"
#include "actors_rbd.h"

namespace client_ops {

using std::string;
using std::vector;
using ceph::encode;
using namespace std::chrono_literals;
namespace cls_client = librbd::cls_client;

namespace {

/// The arguments of a class method
template <typename... T>
bufferlist args(const T&... t)
{
  bufferlist bl;
  (encode(t, bl), ...);
  return bl;
}

/*
 * One image header, that many clients refresh while others change it
 */
struct Header {
  Actor& a;
  ObjectRef o;
  vector<uint64_t> snaps;               ///< the ids may be of any pool: nothing is written with them
  uint64_t next_snap = 1;
};

uint64_t any_snap(Header& h)
{
  return h.snaps.empty() || h.a.chance(0.05) ? h.a.rand(1, 50) : h.a.pick(h.snaps);
}

Awaitable<> refresh(Header& h, Client& c)
{
  // librbd/image/RefreshRequest.cc and OpenRequest.cc
  Actor& a = h.a;
  auto send = [&] (const char *shape, ROp op) { return a.r.read(c, h.o, shape, std::move(op)); };
  if (a.chance(0.3)) {
    ROp op;
    cls_client::get_size_start(&op, CEPH_NOSNAP);
    cls_client::get_object_prefix_start(&op);
    cls_client::get_features_start(&op, a.chance(0.5));
    co_await send("cls-batch-read-header", std::move(op));
    ROp stamps;
    cls_client::get_access_timestamp_start(&stamps);
    cls_client::get_modify_timestamp_start(&stamps);
    co_await send("cls-batch-read-timestamps", std::move(stamps));
    ROp one;
    if (a.chance(0.2)) {
      // the features that this version of the class knows
      ROp all;
      all.call("rbd", "get_all_features");
      co_await send("cls-get-all-features", std::move(all));
    }
    switch (a.rand(0, 5)) {
    case 0: cls_client::get_data_pool_start(&one); break;
    case 1: cls_client::get_stripe_unit_count_start(&one); break;
    case 2: cls_client::get_create_timestamp_start(&one); break;
    case 3: cls_client::op_features_get_start(&one); break;
    case 4: cls_client::snapshot_get_limit_start(&one); break;
    default: one.call("rbd", "image_group_get"); break;
    }
    co_await send("cls-omap-point-read", std::move(one));
  }
  ROp op;
  cls_client::get_size_start(&op, CEPH_NOSNAP);
  cls_client::get_features_start(&op, false);
  cls_client::get_flags_start(&op, CEPH_NOSNAP);
  cls_client::get_snapcontext_start(&op);
  rados::cls::lock::get_lock_info_start(&op, "rbd_lock");
  auto reply = co_await send("cls-batch-refresh", std::move(op));
  if (!reply) {
    co_return;
  }
  ROp parent;
  cls_client::parent_get_start(&parent);
  cls_client::parent_overlap_get_start(&parent, CEPH_NOSNAP);
  co_await send("cls-batch-refresh-parent", std::move(parent));
  ::SnapContext snapc;
  auto p = reply.outs[3].cbegin();
  if (cls_client::get_snapcontext_finish(&p, &snapc) < 0 || snapc.snaps.empty()) {
    co_return;
  }
  // Each snapshot. One that went since makes all of it fail
  ROp each;
  const int kind = a.rand(0, 2);
  for (auto id : snapc.snaps) {
    if (kind == 0) {
      cls_client::snapshot_get_start(&each, id);
      cls_client::parent_overlap_get_start(&each, id);
      cls_client::get_flags_start(&each, id);
      cls_client::get_protection_status_start(&each, id);
    } else if (kind == 1) {
      cls_client::get_snapshot_name_start(&each, id);
      cls_client::get_size_start(&each, id);
      cls_client::get_snapshot_timestamp_start(&each, id);
      cls_client::get_parent_start(&each, id);
      cls_client::get_flags_start(&each, id);
      cls_client::get_protection_status_start(&each, id);
    } else {
      cls_client::snapshot_get_start(&each, id);
    }
  }
  co_await send(kind == 0 ? "cls-batch-refresh-snaps" : kind == 1 ? "cls-batch-refresh-snaps-legacy"
                : "cls-batch-snapshot-get", std::move(each));
  ROp pool;
  for (auto id : snapc.snaps) {
    cls_client::get_size_start(&pool, id);
  }
  cls_client::get_snapcontext_start(&pool);
  co_await send("cls-batch-pool-stat", std::move(pool));
}

cls::rbd::ParentImageSpec parent_spec(Actor& a)
{
  return cls::rbd::ParentImageSpec(a.data.id, a.pick({"", "ns"}), "parent" + std::to_string(a.rand(0, 2)),
                                   a.rand(1, 5));
}

Awaitable<> change_header(Header& h, Client& c)
{
  Actor& a = h.a;
  WOp op;
  const char *shape = "rbd-header-set";
  switch (a.rand(0, 25)) {
  case 0: cls_client::set_size(&op, a.rand(1, 1ull << 30)); break;
  case 1: cls_client::set_flags(&op, a.chance(0.5) ? snapid_t(CEPH_NOSNAP) : snapid_t(any_snap(h)),
                                a.rand(0, 3), 3); break;
  case 2: {
    const uint64_t f = a.pick({RBD_FEATURE_EXCLUSIVE_LOCK, RBD_FEATURE_OBJECT_MAP, RBD_FEATURE_FAST_DIFF,
                               RBD_FEATURE_JOURNALING});
    cls_client::set_features(&op, a.chance(0.5) ? f : 0, f);
    break;
  }
  case 3: cls_client::op_features_set(&op, a.rand(0, 7), 7); break;
  case 4: case 5: case 6: case 7:
    if (a.chance(0.5)) {
      cls_client::set_modify_timestamp(&op);
    } else {
      cls_client::set_access_timestamp(&op);
    }
    shape = "rbd-header-timestamp";
    break;
  case 8: case 9: case 10: {
    std::map<string, bufferlist> kv;
    for (int i = a.rand(1, 5); i > 0; --i) {
      kv["conf_rbd_cache" + std::to_string(a.rand(0, 20))] = a.bl(a.text(a.rand(1, 100)));
    }
    shape = "rbd-metadata";
    if (a.chance(0.3)) {
      // rbd-mirror gives the image the metadata of the other one
      for (int i = a.rand(1, 4); i > 0; --i) {
        cls_client::metadata_remove(&op, "conf_rbd_cache" + std::to_string(a.rand(0, 20)));
      }
      cls_client::metadata_set(&op, kv);
      shape = "rbd-metadata-batch";
    } else if (a.chance(0.6)) {
      cls_client::metadata_set(&op, kv);
    } else {
      cls_client::metadata_remove(&op, kv.begin()->first);
    }
    break;
  }
  case 11: case 12: case 13: case 14: {
    const uint64_t id = h.next_snap++;
    const string name = "snap" + std::to_string(a.rand(0, 20));
    cls::rbd::SnapshotNamespace ns = cls::rbd::UserSnapshotNamespace();
    if (a.chance(0.3)) {
      ns = cls::rbd::MirrorSnapshotNamespace(cls::rbd::MIRROR_SNAPSHOT_STATE_PRIMARY, {"peer1", "peer2"},
                                             "", CEPH_NOSNAP);
    } else if (a.chance(0.2)) {
      ns = cls::rbd::GroupSnapshotNamespace(a.data.id, "group", "gsnap" + std::to_string(id));
    }
    rados::cls::lock::assert_locked(&op, "rbd_lock", ClsLockType::EXCLUSIVE, "auto " + c.name, "internal");
    const bool locked = a.chance(0.5);
    if (!locked) {
      op = WOp();
    }
    cls_client::snapshot_add(&op, id, name, ns);
    if (co_await a.r.write(c, h.o, "rbd-snapshot-write", std::move(op))) {
      h.snaps.push_back(id);
    }
    co_return;
  }
  case 15: cls_client::snapshot_rename(&op, any_snap(h), "snap" + std::to_string(a.rand(0, 20)));
    shape = "rbd-snapshot-write"; break;
  case 16: cls_client::snapshot_trash_add(&op, any_snap(h)); shape = "rbd-snapshot-write"; break;
  case 17: case 18: {
    const uint64_t id = any_snap(h);
    cls_client::snapshot_remove(&op, id);
    if (co_await a.r.write(c, h.o, "rbd-snapshot-write", std::move(op))) {
      std::erase(h.snaps, id);
    }
    co_return;
  }
  case 19: cls_client::set_protection_status(&op, any_snap(h), a.rand(0, 2)); shape = "rbd-snapshot-write"; break;
  case 20: cls_client::snapshot_set_limit(&op, a.pick({3ull, 10ull, ~0ull})); shape = "rbd-snapshot-write"; break;
  case 21:
    if (a.chance(0.5)) {
      cls_client::mirror_image_snapshot_unlink_peer(&op, any_snap(h), a.pick({"peer1", "peer2"}));
    } else {
      cls_client::mirror_image_snapshot_set_copy_progress(&op, any_snap(h), a.chance(0.3), a.rand(0, 1000));
    }
    shape = "rbd-snapshot-write";
    break;
  case 22: case 23: {
    shape = "rbd-parent-child";
    cls::rbd::ChildImageSpec child(a.data.id, "", "child" + std::to_string(a.rand(0, 5)));
    switch (a.rand(0, 5)) {
    case 0: cls_client::parent_attach(&op, parent_spec(a), a.rand(1, 1 << 20), a.chance(0.3)); break;
    case 1: cls_client::parent_detach(&op); break;
    case 2: {
      // Older than namespaces: the client function has an assert against them
      auto parent = parent_spec(a);
      parent.pool_namespace.clear();
      cls_client::set_parent(&op, parent, a.rand(1, 1 << 20));
      break;
    }
    case 3: cls_client::remove_parent(&op); break;
    default: {
      const auto snap = any_snap(h);
      ROp list;
      cls_client::children_list_start(&list, snap);
      auto reply = co_await a.r.read(c, h.o, "cls-omap-list", std::move(list));
      const auto known = reply.get<cls::rbd::ChildImageSpecs>(0);
      if (known && !known->empty() && a.chance(0.5)) {
        cls_client::child_detach(&op, snap, *known->begin());
      } else {
        cls_client::child_attach(&op, snap, child);
      }
      break;
    }
    }
    break;
  }
  case 24: {
    shape = "rbd-parent-child";
    cls::rbd::GroupSpec group("group1", a.data.id);
    op.call("rbd", a.chance(0.6) ? "image_group_add" : "image_group_remove", args(group));
    break;
  }
  default: {
    shape = "rbd-v2-migration";
    switch (a.rand(0, 2)) {
    case 0: {
      cls::rbd::MigrationSpec spec;
      spec.pool_id = a.data.id;
      spec.image_name = "image";
      spec.image_id = "id";
      spec.state = cls::rbd::MIGRATION_STATE_PREPARING;
      cls_client::migration_set(&op, spec);
      break;
    }
    case 1: cls_client::migration_set_state(&op, cls::rbd::MIGRATION_STATE_EXECUTING, a.text(10)); break;
    default: cls_client::migration_remove(&op); break;
    }
    break;
  }
  }
  co_await a.r.write(c, h.o, shape, std::move(op));
}

Awaitable<> rbd_header(Actor& a)
{
  Header h{a, a.meta_object("rbd_header.x")};
  WOp op;
  op.create(true);
  const bool stripes = a.chance(0.4);
  cls_client::create_image(&op, 1 << 30, 22,
                           RBD_FEATURES_DEFAULT | (stripes ? RBD_FEATURE_STRIPINGV2 : 0),
                           "rbd_data.x", -1);
  co_await a.r.write(a.client(), h.o, "create-rbd-header", std::move(op));
  if (stripes) {
    WOp set;
    cls_client::set_stripe_unit_count(&set, 65536, a.rand(1, 8));
    co_await a.r.write(a.client(), h.o, "rbd-header-set", std::move(set));
  }
  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 9)) {
    case 0: case 1: case 2: co_await refresh(h, c); break;
    case 3: {
      ROp list;
      const char *shape = "cls-omap-list";
      switch (a.rand(0, 3)) {
      case 0: cls_client::metadata_list_start(&list, a.pick({"", "conf_rbd_cache1"}), a.rand(1, 64)); break;
      case 1: cls_client::children_list_start(&list, any_snap(h)); break;
      case 2: cls_client::metadata_get_start(&list, "conf_rbd_cache" + std::to_string(a.rand(0, 20)));
        shape = "cls-omap-point-read"; break;
      default: cls_client::migration_get_start(&list); shape = "cls-sync-read"; break;
      }
      co_await a.r.read(c, h.o, shape, std::move(list));
      break;
    }
    case 4: {
      WOp lock;
      if (a.chance(0.5)) {
        rados::cls::lock::lock(&lock, "rbd_lock", ClsLockType::EXCLUSIVE, "auto " + c.name, "internal", "",
                               utime_t(), 0);
      } else {
        rados::cls::lock::unlock(&lock, "rbd_lock", "auto " + c.name);
      }
      co_await a.r.write(c, h.o, "lock", std::move(lock));
      break;
    }
    default: co_await change_header(h, c); break;
    }
  };
  co_await crowd(a, a.rand(1, 6), a.rand(40, 250), step);
  co_await a.r.retire(h.o);
}

/*
 * A pool's directories, trash and groups. Images come, go, are renamed, and go to the trash and
 * back, by several clients at a time.
 */
Awaitable<> rbd_directory(Actor& a)
{
  const auto directory = a.meta_object("rbd_directory"), trash = a.meta_object("rbd_trash"),
    children = a.meta_object("rbd_children"), groups = a.meta_object("rbd_group_directory"),
    group = a.meta_object("rbd_group_header.g"), names = a.meta_object("rbd_namespace"),
    info = a.meta_object("rbd_info");
  vector<ObjectRef> all{directory, trash, children, groups, group, names, info};
  std::map<string, ObjectRef> ids;
  auto id_object = [&] (const string& name) {
    auto& o = ids[name];
    if (!o) {
      o = a.meta_object("rbd_id." + name);
      all.push_back(o);
    }
    return o;
  };
  auto num = [&] (int max) { return std::to_string(a.rand(0, max)); };
  // The directory of a namespace has a state, that of a pool has none
  const bool in_namespace = a.chance(0.6);
  auto make_namespace = [&] (Client& c) -> Awaitable<> {
    if (in_namespace) {
      WOp op;
      op.create(false);
      co_await a.r.write(c, trash, "create", std::move(op));
      WOp set;
      cls_client::dir_state_set(&set, cls::rbd::DIRECTORY_STATE_READY);
      co_await a.r.write(c, directory, "rbd-directory-write", std::move(set));
    }
  };
  co_await make_namespace(a.client());
  auto id_of = [&] (Client& c, const string& name) -> Awaitable<std::optional<string>> {
    ROp get;
    cls_client::get_id_start(&get);
    auto reply = co_await a.r.read(c, id_object(name), "cls-sync-read", std::move(get));
    co_return reply.get<string>(0);
  };
  auto remove_image = [&] (Client& c, const string& name, const string& id) -> Awaitable<> {
    WOp op, rm;
    cls_client::dir_remove_image(&op, name, id);
    co_await a.r.write(c, directory, "rbd-directory-write", std::move(op));
    rm.remove();
    co_await a.r.write(c, id_object(name), "delete", std::move(rm));
  };
  Step step = [&] (Client& c) -> Awaitable<> {
    const string name = "image" + num(9), id = "id" + num(9);
    WOp op;
    ROp r;
    switch (a.rand(0, 23)) {
    case 0: case 1: case 2: {
      // CreateRequest.cc
      if (in_namespace) {
        cls_client::dir_state_assert(&op, cls::rbd::DIRECTORY_STATE_READY);
      }
      cls_client::dir_add_image(&op, name, id);
      auto added = co_await a.r.write(
        c, directory, in_namespace ? "rbd-directory-add-guarded" : "rbd-directory-write",
        std::move(op));
      if (added) {
        WOp set;
        set.create(true);
        cls_client::set_id(&set, id);
        co_await a.r.write(c, id_object(name), "create-setid", std::move(set));
      }
      break;
    }
    case 3: {
      const auto known = co_await id_of(c, name);
      if (!known) {
        break;
      }
      co_await remove_image(c, name, *known);
      break;
    }
    case 4: {
      const string to = "image" + num(9);
      const auto known = co_await id_of(c, name);
      if (!known || to == name) {
        break;
      }
      WOp set;
      set.create(true);
      cls_client::set_id(&set, *known);
      co_await a.r.write(c, id_object(to), "create-setid", std::move(set));
      cls_client::dir_rename_image(&op, name, to, *known);
      co_await a.r.write(c, directory, "rbd-directory-write", std::move(op));
      WOp rm;
      rm.remove();
      co_await a.r.write(c, id_object(name), "delete", std::move(rm));
      break;
    }
    case 5: {
      cls_client::dir_get_id_start(&r, name);
      co_await a.r.read(c, directory, "cls-omap-point-read", std::move(r));
      ROp n;
      cls_client::dir_get_name_start(&n, id);
      co_await a.r.read(c, directory, "cls-omap-point-read", std::move(n));
      ROp get;
      cls_client::get_id_start(&get);
      co_await a.r.read(c, id_object(name), "cls-sync-read", std::move(get));
      break;
    }
    case 6: {
      cls_client::dir_list_start(&r, a.chance(0.5) ? "" : name, a.rand(1, 20));
      co_await a.r.read(c, directory, "cls-omap-list", std::move(r));
      break;
    }
    case 7: {
      // Namespace.cc: only without images, and none can be added any more
      if (in_namespace && a.chance(0.5)) {
        if (a.chance(0.8)) {
          cls_client::dir_list_start(&r, "", 64);
          auto reply = co_await a.r.read(c, directory, "cls-omap-list", std::move(r));
          const auto images = reply.get<std::map<string, string>>(0);
          for (auto& [image, image_id] : images.value_or(std::map<string, string>())) {
            co_await remove_image(c, image, image_id);
          }
        }
        cls_client::dir_state_set(&op, cls::rbd::DIRECTORY_STATE_ADD_DISABLED);
        op.remove();
        auto gone = co_await a.r.write(c, directory, "ns-dir-delete", std::move(op));
        if (gone.rc == -EBUSY) {
          WOp back;
          cls_client::dir_state_set(&back, cls::rbd::DIRECTORY_STATE_READY);
          co_await a.r.write(c, directory, "rbd-directory-write", std::move(back));
        } else if (gone) {
          co_await make_namespace(c);
        }
      } else {
        cls_client::dir_state_assert(&op, cls::rbd::DIRECTORY_STATE_READY);
        co_await a.r.write(c, directory, "rbd-directory-assert", std::move(op));
      }
      break;
    }
    case 8: case 9: {
      cls::rbd::TrashImageSpec spec(cls::rbd::TRASH_IMAGE_SOURCE_USER, name, utime_t(1700000000, 0),
                                    utime_t(1700000000 + a.rand(0, 1000), 0));
      cls_client::trash_add(&op, id, spec);
      co_await a.r.write(c, trash, "rbd-directory-write", std::move(op));
      break;
    }
    case 10: {
      cls_client::trash_state_set(&op, id, a.pick({cls::rbd::TRASH_IMAGE_STATE_REMOVING,
                                                   cls::rbd::TRASH_IMAGE_STATE_RESTORING}),
                                  cls::rbd::TRASH_IMAGE_STATE_NORMAL);
      co_await a.r.write(c, trash, "rbd-directory-write", std::move(op));
      break;
    }
    case 11: {
      cls_client::trash_remove(&op, id);
      co_await a.r.write(c, trash, "rbd-directory-write", std::move(op));
      break;
    }
    case 12: {
      if (a.chance(0.5)) {
        cls_client::trash_list_start(&r, a.chance(0.5) ? "" : id, a.rand(1, 20));
        co_await a.r.read(c, trash, "cls-omap-list", std::move(r));
      } else {
        cls_client::trash_get_start(&r, id);
        co_await a.r.read(c, trash, "cls-omap-point-read", std::move(r));
      }
      break;
    }
    case 13: case 14: {
      cls::rbd::ParentImageSpec parent(a.data.id, "", "parent" + num(2), a.rand(1, 3));
      cls_client::get_children_start(&r, parent);
      auto reply = co_await a.r.read(c, children, "cls-omap-point-read", std::move(r));
      const auto known = reply.get<std::set<string>>(0);
      if (known && !known->empty() && a.chance(0.5)) {
        const auto child = std::next(known->begin(), a.rand(0, known->size() - 1));
        cls_client::remove_child(&op, parent, *child);
      } else {
        cls_client::add_child(&op, parent, id);
      }
      co_await a.r.write(c, children, "rbd-parent-child", std::move(op));
      break;
    }
    case 15: case 16: {
      const string g = "group" + num(5);
      if (a.chance(0.25)) {
        r.call("rbd", "group_dir_list", args(string(), uint64_t(a.rand(1, 10))));
        co_await a.r.read(c, groups, "cls-omap-list", std::move(r));
        co_return;
      }
      cls_client::dir_get_id_start(&r, g);
      auto reply = co_await a.r.read(c, groups, "cls-omap-point-read", std::move(r));
      const auto gid = reply.get<string>(0);
      if (!gid) {
        op.call("rbd", "group_dir_add", args(g, "gid" + a.text(8)));
      } else if (a.chance(0.5)) {
        op.call("rbd", "group_dir_remove", args(g, *gid));
      } else {
        op.call("rbd", "group_dir_rename", args(g, "group" + num(5), *gid));
      }
      co_await a.r.write(c, groups, "rbd-directory-write", std::move(op));
      break;
    }
    case 17: case 18: {
      cls::rbd::GroupImageSpec spec(id, a.data.id);
      if (a.chance(0.6)) {
        cls::rbd::GroupImageStatus status(spec, a.pick({cls::rbd::GROUP_IMAGE_LINK_STATE_INCOMPLETE,
                                                        cls::rbd::GROUP_IMAGE_LINK_STATE_ATTACHED}));
        op.call("rbd", "group_image_set", args(status));
      } else {
        op.call("rbd", "group_image_remove", args(spec));
      }
      co_await a.r.write(c, group, "rbd-parent-child", std::move(op));
      r.call("rbd", "group_image_list", args(cls::rbd::GroupImageSpec(), uint64_t(a.rand(1, 20))));
      co_await a.r.read(c, group, "cls-omap-list", std::move(r));
      break;
    }
    case 19: case 20: {
      const string snap = "gs" + num(5);
      if (a.chance(0.6)) {
        cls::rbd::GroupSnapshot gs(snap, "name" + num(5), a.pick({cls::rbd::GROUP_SNAPSHOT_STATE_INCOMPLETE,
                                                                  cls::rbd::GROUP_SNAPSHOT_STATE_COMPLETE}));
        op.call("rbd", "group_snap_set", args(gs));
      } else {
        op.call("rbd", "group_snap_remove", args(snap));
      }
      co_await a.r.write(c, group, "rbd-snapshot-write", std::move(op));
      if (a.chance(0.3)) {
        ROp get;
        get.call("rbd", "group_snap_get_by_id", args(snap));
        co_await a.r.read(c, group, "cls-omap-point-read", std::move(get));
      }
      if (a.chance(0.5)) {
        cls_client::group_snap_list_start(&r, cls::rbd::GroupSnapshot(), a.rand(1, 10));
      } else {
        cls_client::group_snap_list_order_start(&r, "", a.rand(1, 10));
      }
      co_await a.r.read(c, group, "cls-omap-list", std::move(r));
      break;
    }
    case 21: {
      const string ns = "ns" + num(5);
      if (a.chance(0.5)) {
        cls_client::namespace_add(&op, ns);
      } else {
        cls_client::namespace_remove(&op, ns);
      }
      co_await a.r.write(c, names, "rbd-directory-write", std::move(op));
      cls_client::namespace_list_start(&r, "", a.rand(1, 10));
      co_await a.r.read(c, names, "cls-omap-list", std::move(r));
      break;
    }
    case 22: {
      // ValidatePoolRequest.cc
      ROp get;
      get.read(0, 0, nullptr, nullptr);
      auto reply = co_await a.r.read(c, info, "read-whole", std::move(get));
      const string old = reply ? reply.outs[0].to_str() : string();
      if (old == "overwrite validated") {
        break;
      }
      if (old != "validate") {
        // Another client may do the same: EEXIST is no error
        WOp make;
        make.create(true);
        make.write(0, a.bl("validate"));
        co_await a.r.write(c, info, "create-write", std::move(make));
      }
      op.write(0, a.bl("overwrite validated"));
      co_await a.r.write(c, info, "write-info-overwrite", std::move(op));
      break;
    }
    default: {
      op.create(false);
      co_await a.r.write(c, a.pick(all), "create-any", std::move(op));
      break;
    }
    }
  };
  co_await crowd(a, a.rand(2, 8), a.rand(60, 300), step);
  co_await retire_all(a, all);
}

/// The rbd_mirroring and rbd_mirror_leader objects of a pool
Awaitable<> rbd_mirror(Actor& a)
{
  const auto o = a.meta_object("rbd_mirroring"), leader = a.meta_object("rbd_mirror_leader");
  const vector<ObjectRef> all{o, leader};
  auto num = [&] (int max) { return std::to_string(a.rand(0, max)); };
  std::set<string> images, peers;       // unless another client was faster
  auto one_of = [&] (const std::set<string>& there, int max) {
    return there.empty() || a.chance(0.3) ? num(max)
      : *std::next(there.begin(), a.rand(0, there.size() - 1));
  };
  Step step = [&] (Client& c) -> Awaitable<> {
    WOp op;
    ROp r;
    const int what = a.rand(0, 18);
    const bool make = what == 4 || what == 5;
    const string number = make ? num(20) : one_of(images, 20);
    const string image = "id" + number, global = "global" + number;
    const char *w = "rbd-mirror-write";
    switch (what) {
    case 0: op.call("rbd", "mirror_uuid_set", args(string("uuid" + num(1)))); w = "rbd-mirror-write"; break;
    case 1: op.call("rbd", "mirror_mode_set", args(uint32_t(a.pick({0, 1, 2, 2, 2})))); w = "rbd-mirror-write"; break;
    case 2: {
      const string n = num(2);
      cls::rbd::MirrorPeer peer("peer" + n, cls::rbd::MIRROR_PEER_DIRECTION_RX_TX, "site" + num(2),
                                "client", "fsid" + num(2));
      cls_client::mirror_peer_add(&op, peer);
      if (co_await a.r.write(c, o, w, std::move(op))) {
        peers.insert(n);
      }
      co_return;
    }
    case 3: {
      const string n = one_of(peers, 2), peer = "peer" + n;
      switch (a.rand(0, 5)) {
      case 0:
        op.call("rbd", "mirror_peer_remove", args(peer));
        peers.erase(n);
        break;
      case 1: op.call("rbd", "mirror_peer_set_client", args(peer, string("client2"))); break;
      case 2: op.call("rbd", "mirror_peer_set_direction", args(peer, uint8_t(a.rand(0, 2)))); break;
      case 3: op.call("rbd", "mirror_peer_set_cluster", args(peer, string("site" + num(2)))); break;
      case 4: op.call("rbd", "mirror_remote_namespace_set", args(string("ns" + num(2)))); break;
      default: cls_client::mirror_peer_ping(&op, "site" + num(2), "fsid" + num(2)); break;
      }
      break;
    }
    case 4: case 5: {
      cls::rbd::MirrorImage m(a.pick({cls::rbd::MIRROR_IMAGE_MODE_JOURNAL, cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT}),
                              global, a.pick({cls::rbd::MIRROR_IMAGE_STATE_DISABLING,
                                              cls::rbd::MIRROR_IMAGE_STATE_ENABLED,
                                              cls::rbd::MIRROR_IMAGE_STATE_CREATING}));
      cls_client::mirror_image_set(&op, image, m);
      if (co_await a.r.write(c, o, w, std::move(op))) {
        images.insert(number);
      }
      co_return;
    }
    case 6: {
      // It must be on its way out before it can go
      cls_client::mirror_image_get_start(&r, image);
      auto reply = co_await a.r.read(c, o, "cls-omap-point-read", std::move(r));
      auto m = reply.get<cls::rbd::MirrorImage>(0);
      if (!m) {
        co_return;
      }
      m->state = cls::rbd::MIRROR_IMAGE_STATE_DISABLING;
      WOp disable;
      cls_client::mirror_image_set(&disable, image, *m);
      co_await a.r.write(c, o, "rbd-mirror-write", std::move(disable));
      cls_client::mirror_image_remove(&op, image);
      images.erase(number);
      break;
    }
    case 7: case 8: {
      // A batch of one call for each image
      for (int i = a.pick({1, 10, 100}); i > 0; --i) {
        cls::rbd::MirrorImageSiteStatus status("", a.pick({cls::rbd::MIRROR_IMAGE_STATUS_STATE_SYNCING,
                                                           cls::rbd::MIRROR_IMAGE_STATUS_STATE_REPLAYING}),
                                               a.text(20));
        status.up = true;
        cls_client::mirror_image_status_set(&op, "global" + num(20), status);
        if (a.chance(0.1)) {
          op.call("rbd", "mirror_image_status_remove", args("global" + num(20)));
        }
      }
      w = "rbd-mirror-status-batch";
      break;
    }
    case 9: {
      for (int i = a.pick({1, 10, 256}); i > 0; --i) {
        cls::rbd::MirrorImageMap m("instance" + num(3), utime_t(1700000000, 0), a.bl(a.text(30)));
        if (a.chance(0.7)) {
          cls_client::mirror_image_map_update(&op, "global" + num(300), m);
        } else {
          cls_client::mirror_image_map_remove(&op, "global" + num(300));
        }
      }
      w = "rbd-mirror-map-batch";
      break;
    }
    case 10: cls_client::mirror_image_status_remove_down(&op); w = "rbd-mirror-status-remove-down"; break;
    case 11:
      if (a.chance(0.5)) {
        cls_client::mirror_instances_add(&op, "instance" + num(3));
      } else {
        cls_client::mirror_instances_remove(&op, "instance" + num(3));
      }
      co_await a.r.write(c, leader, "rbd-mirror-write", std::move(op));
      cls_client::mirror_instances_list_start(&r);
      co_await a.r.read(c, leader, "cls-omap-list", std::move(r));
      co_return;
    case 12: case 13: {
      // The leader's lock: taken from a dead one
      const string cookie = "auto " + c.name;
      rados::cls::lock::lock(&op, "rbd_lock", ClsLockType::EXCLUSIVE, cookie, "internal", "", utime_t(), 0);
      auto reply = co_await a.r.write(c, leader, "lock", std::move(op));
      if (reply.rc == -ENOENT) {
        WOp make;
        make.create(false);
        co_await a.r.write(c, leader, "create-any", std::move(make));
      } else if (reply && a.chance(0.8)) {
        string held = cookie;
        if (a.chance(0.3)) {
          // the watch was lost, and the new one has another number
          held += "2";
          WOp set;
          rados::cls::lock::set_cookie(&set, "rbd_lock", ClsLockType::EXCLUSIVE, cookie, "internal",
                                       held);
          co_await a.r.write(c, leader, "lock", std::move(set));
        }
        WOp give;
        rados::cls::lock::unlock(&give, "rbd_lock", held);
        co_await a.r.write(c, leader, "lock", std::move(give));
      }
      co_return;
    }
    case 14: case 15: {
      // These ask who watches the object: a daemon that does not is down
      switch (a.rand(0, 4)) {
      case 0: cls_client::mirror_image_status_get_start(&r, global); break;
      case 1: cls_client::mirror_image_status_list_start(&r, a.chance(0.5) ? "" : image, a.rand(1, 64)); break;
      case 2: cls_client::mirror_image_status_get_summary_start(&r, {}); break;
      case 3: cls_client::mirror_image_instance_get_start(&r, global); break;
      default: cls_client::mirror_image_instance_list_start(&r, "", a.rand(1, 64)); break;
      }
      co_await a.r.read(c, o, "cls-list-watchers-nested", std::move(r));
      co_return;
    }
    default: {
      const char *shape = "cls-omap-list";
      const int which = a.rand(0, 8);
      if (which > 6 && a.chance(0.3)) {
        op.call("rbd", "mirror_remote_namespace_set", args(string("ns" + num(2))));
        co_await a.r.write(c, o, w, std::move(op));
      }
      switch (which) {
      case 0: cls_client::mirror_uuid_get_start(&r); shape = "cls-omap-point-read"; break;
      case 1: cls_client::mirror_mode_get_start(&r); shape = "cls-omap-point-read"; break;
      case 2: cls_client::mirror_peer_list_start(&r); break;
      case 3: cls_client::mirror_image_list_start(&r, a.chance(0.5) ? "" : image, a.rand(1, 64)); break;
      case 4: cls_client::mirror_image_get_start(&r, image); shape = "cls-omap-point-read"; break;
      case 5: cls_client::mirror_image_get_image_id_start(&r, global); shape = "cls-omap-point-read"; break;
      case 6: cls_client::mirror_image_map_list_start(&r, "", a.rand(1, 64)); break;
      default: r.call("rbd", "mirror_remote_namespace_get"); shape = "cls-omap-point-read"; break;
      }
      co_await a.r.read(c, o, shape, std::move(r));
      co_return;
    }
    }
    co_await a.r.write(c, o, w, std::move(op));
  };
  co_await crowd(a, a.rand(1, 6), a.rand(40, 200), step);
  co_await retire_all(a, all);
}

/*
 * A journal: entries are appended to the data objects of the active set until one is full, which
 * the class says. Then the next set is made active, and old ones go when all clients have read
 * them.
 */
Awaitable<> rbd_journal(Actor& a)
{
  const auto header = a.meta_object("journal.x");
  const int splay = a.rand(1, 4);
  const uint64_t soft_max = a.pick({16384ul, 65536ul, 262144ul});
  std::map<uint64_t, ObjectRef> data;
  vector<ObjectRef> all{header};
  uint64_t active = 0, minimum = 0, entry = 0, tag_tid = 0;
  std::optional<uint64_t> tag_class;
  auto object = [&] (uint64_t n) {
    auto& o = data[n];
    if (!o) {
      o = a.meta_object("journal_data.x." + std::to_string(n));
      all.push_back(o);
    }
    return o;
  };
  namespace jc = cls::journal::client;
  WOp op;
  jc::create(&op, 12, splay, -1);
  co_await a.r.write(a.client(), header, "journal-header-write", std::move(op));
  // Not with the create: a method does not see what the op wrote before it
  for (auto& [id, data] : {std::pair{"", "local"}, std::pair{"mirror", "peer"}}) {
    WOp reg;
    jc::client_register(&reg, id, a.bl(data));
    co_await a.r.write(a.client(), header, "journal-header-write", std::move(reg));
  }

  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 19)) {
    case 0: {
      ROp r;
      r.call("journal", "get_minimum_set");
      r.call("journal", "get_active_set");
      co_await a.r.read(c, header, "cls-batch-journal-mutable", std::move(r));
      ROp i;
      i.call("journal", "get_order");
      i.call("journal", "get_splay_width");
      i.call("journal", "get_pool_id");
      co_await a.r.read(c, header, "cls-batch-journal-immutable", std::move(i));
      ROp clients;
      clients.call("journal", "client_list", args(string(), uint64_t(a.rand(1, 64))));
      co_await a.r.read(c, header, "cls-omap-list", std::move(clients));
      break;
    }
    case 1: case 2: {
      // Who gets the exclusive lock makes a tag, of the class that the image has. Another client
      // may take the number first. A new class is for a new image, or when it is promoted.
      const bool new_class = !tag_class || a.chance(0.1);
      for (int tries = 0; tries < 5 && !a.r.stopping(); ++tries) {
        ROp next;
        jc::get_next_tag_tid_start(&next);
        auto reply = co_await a.r.read(c, header, "cls-omap-point-read", std::move(next));
        const auto tid = reply.get<uint64_t>(0);
        if (!tid) {
          break;
        }
        WOp w;
        const uint64_t of = new_class ? cls::journal::Tag::TAG_CLASS_NEW : *tag_class;
        jc::tag_create(&w, *tid, of, a.bl(a.text(20)));
        auto done = co_await a.r.write(c, header, "journal-tag-create", std::move(w));
        if (done.rc == -ESTALE || done.rc == -EEXIST) {
          continue;
        }
        if (done) {
          tag_tid = std::max(tag_tid, *tid);
        }
        ROp get;
        jc::get_tag_start(&get, *tid);
        auto got = co_await a.r.read(c, header, "cls-omap-point-read", std::move(get));
        if (auto tag = got.get<cls::journal::Tag>(0)) {
          tag_class = tag->tag_class;
        }
        break;
      }
      break;
    }
    case 3: {
      const string id = a.pick({"", "mirror"});
      ROp r;
      jc::get_client_start(&r, id);
      co_await a.r.read(c, header, "cls-omap-point-read", std::move(r));
      // all tags, page by page
      uint64_t after = 0;
      const uint64_t max = a.pick({1, 4, 64});
      boost::optional<uint64_t> of;
      if (tag_class && a.chance(0.6)) {
        of = *tag_class;
      }
      for (int page = 0; page < 10; ++page) {
        ROp list;
        jc::tag_list_start(&list, after, max, id, of);
        auto reply = co_await a.r.read(c, header, "cls-omap-list", std::move(list));
        const auto tags = reply.get<std::set<cls::journal::Tag>>(0);
        if (!tags || tags->size() < max) {
          break;
        }
        after = tags->rbegin()->tid;
      }
      break;
    }
    case 4: case 5: {
      cls::journal::ObjectPositions positions;
      for (int i = 0; i < splay; ++i) {
        positions.push_back(cls::journal::ObjectPosition(active * splay + i, tag_tid, entry));
      }
      WOp w;
      jc::client_commit(&w, a.pick({"", "mirror"}), cls::journal::ObjectSetPosition(positions));
      co_await a.r.write(c, header, "journal-header-write", std::move(w));
      break;
    }
    case 6: {
      WOp w;
      const string id = "client" + std::to_string(a.rand(0, 2));
      switch (a.rand(0, 3)) {
      case 0: jc::client_register(&w, id, a.bl("data")); break;
      case 1: jc::client_unregister(&w, id); break;
      case 2: jc::client_update_data(&w, id, a.bl(a.text(30))); break;
      default: jc::client_update_state(&w, id, cls::journal::CLIENT_STATE_DISCONNECTED); break;
      }
      co_await a.r.write(c, header, "journal-header-write", std::move(w));
      break;
    }
    case 7: {
      // replay
      auto o = object(a.rand(minimum, active) * splay + a.rand(0, splay - 1));
      uint64_t off = 0;
      for (int i = 0; i < 10; ++i) {
        ROp r;
        const uint64_t len = soft_max / 4;
        r.read(off, len, nullptr, nullptr);
        r.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
        auto reply = co_await a.r.read(c, o, "read-fadvise", std::move(r));
        if (!reply || reply.outs[0].length() < len) {
          break;
        }
        off += len;
      }
      break;
    }
    default: {
      // Several appends to one object, before the reply to the first
      const uint64_t set = active;
      const int which = a.rand(0, splay - 1);
      Pipeline p(a.r);
      auto next = [&] {
        ++entry;
        return a.data_of(a.pick({100ul, 1000ul, 4096ul, 9000ul}));
      };
      for (int i = a.pick({1, 2, 5, 16}); i > 0; --i) {
        bufferlist bl = next();
        WOp w;
        if (get_osd_limits().min_alloc_size && a.chance(0.8)) {       // it pads to that
          jc::append(&w, soft_max, bl);
          p.add(a.r.write(c, object(set * splay + which), "journal-append", std::move(w)));
        } else {
          // Only before Octopus: each entry that waits has its own APPEND, up to soft_max
          jc::guard_append(&w, soft_max);
          uint64_t bytes = 0;
          for (int n = a.rand(1, 5); n > 0 && bytes + bl.length() <= soft_max; --n, bl = next()) {
            bytes += bl.length();
            w.append(bl);
            w.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
          }
          p.add(a.r.write(c, object(set * splay + which), "journal-append-compat", std::move(w)));
        }
      }
      bool full = false;
      for (auto& reply : co_await p.wait()) {
        full = full || reply.rc == -EOVERFLOW;
      }
      if (full && active == set) {
        ++active;
        WOp w;
        jc::set_active_set(&w, active);
        co_await a.r.write(c, header, "journal-header-write", std::move(w));
        if (active > minimum + 2) {
          const uint64_t old = minimum++;
          Pipeline rm(a.r);
          for (int i = 0; i < splay; ++i) {
            WOp d;
            d.remove();
            rm.add(a.r.write(c, object(old * splay + i), "delete", std::move(d),
                             SendOptions{.flags = librados::OPERATION_FULL_FORCE |
                                                  librados::OPERATION_FULL_TRY}));
          }
          co_await rm.wait();
          WOp m;
          jc::set_minimum_set(&m, old + 1);
          co_await a.r.write(c, header, "journal-header-write", std::move(m));
        }
      }
    }
    }
  };
  co_await crowd(a, a.rand(1, 6), a.rand(40, 200), step);
  co_await retire_all(a, all);
}

/*
 * Format 1: the header of an image is data, and the class reads and writes all of it. The names of
 * the images are in the data of rbd_directory, which the OSD changes itself: TMAPUP.
 */
Awaitable<> rbd_v1(Actor& a)
{
  const auto directory = a.meta_object("rbd_directory");
  std::map<string, ObjectRef> headers;
  vector<ObjectRef> all{directory};
  auto header = [&] (const string& name) {
    auto& o = headers[name];
    if (!o) {
      o = a.meta_object(name + ".rbd");
      all.push_back(o);
    }
    return o;
  };
  auto any_name = [&] { return "image" + std::to_string(a.rand(0, 5)); };
  auto update_directory = [&] (Client& c, const string& add,
                               const string& remove) -> Awaitable<Reply> {
    bufferlist commands;
    if (!add.empty()) {
      encode(__u8(CEPH_OSD_TMAP_SET), commands);
      encode(add, commands);
      encode(bufferlist(), commands);
    }
    if (!remove.empty()) {
      encode(__u8(CEPH_OSD_TMAP_RM), commands);
      encode(remove, commands);
    }
    WOp op;
    op.tmap_update(commands);
    co_return co_await a.r.write(c, directory, "tmap-directory", std::move(op));
  };
  auto exists = [&] (Client& c, const string& name) -> Awaitable<bool> {
    ROp r;
    r.stat2(nullptr, nullptr, nullptr);
    auto reply = co_await a.r.read(c, header(name), "stat-plain", std::move(r));
    co_return bool(reply);
  };
  auto create = [&] (Client& c, const string& name) -> Awaitable<> {
    if (co_await exists(c, name)) {
      co_return;
    }
    rbd_obj_header_ondisk h{};
    strcpy(h.text, RBD_HEADER_TEXT);
    strcpy(h.block_name, "rb.0.x");
    strcpy(h.signature, RBD_HEADER_SIGNATURE);
    strcpy(h.version, RBD_HEADER_VERSION);
    h.options.order = 22;
    h.image_size = 1 << 30;
    bufferlist bl;
    bl.append(reinterpret_cast<const char*>(&h), sizeof(h));
    co_await update_directory(c, name, "");
    WOp op;
    op.write(0, bl);
    co_await a.r.write(c, header(name), "write-v1-header", std::move(op));
  };
  for (int i = a.rand(1, 4); i > 0; --i) {
    co_await create(a.client(), any_name());
  }
  uint64_t next = 1;
  std::map<string, std::map<uint64_t, string>> snaps;
  Step step = [&] (Client& c) -> Awaitable<> {
    const string name = any_name();
    const auto o = header(name);
    const auto known = snaps[name];
    WOp op;
    ROp r;
    switch (a.rand(0, 11)) {
    case 0: case 1: {
      const uint64_t id = next++;
      const string snap = "snap" + std::to_string(a.rand(0, 20));
      op.call("rbd", "snap_add", args(snap, id));
      if (co_await a.r.write(c, o, "rbd-v1-snap", std::move(op))) {
        snaps[name][id] = snap;
      }
      break;
    }
    case 2: case 3: {
      if (known.empty()) {
        break;
      }
      const auto [id, snap] = *std::next(known.begin(), a.rand(0, known.size() - 1));
      const bool rename = a.chance(0.4);
      const string to = "renamed" + std::to_string(a.rand(0, 20));
      if (rename) {
        cls_client::old_snapshot_rename(&op, id, to);
      } else {
        op.call("rbd", "snap_remove", args(snap));
      }
      if (co_await a.r.write(c, o, "rbd-v1-snap", std::move(op))) {
        snaps[name].erase(id);
        if (rename) {
          snaps[name][id] = to;
        }
      }
      break;
    }
    case 4: {
      // resize: only of an image that is open
      if (co_await exists(c, name)) {
        const uint64_t bytes = a.rand(1, 1000) << 22;
        bufferlist size;
        size.append(reinterpret_cast<const char*>(&bytes), sizeof(bytes));
        op.write(offsetof(rbd_obj_header_ondisk, image_size), size);
        co_await a.r.write(c, o, "write-v1-header", std::move(op));
      }
      break;
    }
    case 5: case 6:
      // the kernel reads again with more room when there are more snapshots
      r.read(0, sizeof(rbd_obj_header_ondisk) + 16 * a.rand(0, 8), nullptr, nullptr);
      co_await a.r.read(c, o, "read-v1-header-loop", std::move(r));
      break;
    case 7:
      co_await create(c, name);
      break;
    case 8:
      op.remove();
      snaps.erase(name);
      co_await a.r.write(c, o, "delete", std::move(op));
      co_await update_directory(c, "", name);
      break;
    case 9: {
      const string to = any_name();
      if (to == name) {
        break;
      }
      r.read(0, 0, nullptr, nullptr);
      auto old = co_await a.r.read(c, o, "read-whole", std::move(r));
      if (!old) {
        break;
      }
      op.create(true);
      op.write_full(old.outs[0]);
      if (co_await a.r.write(c, header(to), "create-writefull", std::move(op))) {
        snaps[to] = known;
        snaps.erase(name);
        co_await update_directory(c, to, name);
        WOp d;
        d.remove();
        co_await a.r.write(c, o, "delete", std::move(d));
      }
      break;
    }
    case 10:
      r.read(0, 0, nullptr, nullptr);
      co_await a.r.read(c, directory, "read-whole", std::move(r));
      break;
    default:
      r.call("rbd", "snap_list");
      rados::cls::lock::get_lock_info_start(&r, "rbd_lock");
      co_await a.r.read(c, o, "cls-v1-snap-list", std::move(r));
      break;
    }
  };
  co_await crowd(a, a.rand(1, 4), a.rand(20, 80), step);
  co_await retire_all(a, all);
}

} // anonymous namespace

void add_rbd_meta_actors(vector<ActorType>& types)
{
  const unsigned meta = ActorType::omap | ActorType::class_reads;
  types.push_back({"rbd-header", 8, meta, rbd_header});
  types.push_back({"rbd-directory", 5, meta, rbd_directory});
  types.push_back({"rbd-mirror", 3, meta, rbd_mirror});
  types.push_back({"rbd-journal", 6, meta, rbd_journal});
  types.push_back({"rbd-v1", 2, meta | ActorType::replicated_meta, rbd_v1});
}

} // namespace client_ops
