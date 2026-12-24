// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * ceph_test_rados_client_ops: what RGW does to the objects in its data pools.
 *
 * The vectors are those of rgw/driver/rados/rgw_rados.cc and its neighbours.
 * Several gateways work on the same few names at a time, as the interesting
 * part is what one sees of another's half finished work.
 */

#include "cls/lock/cls_lock_client.h"
#include "cls/refcount/cls_refcount_client.h"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/version/cls_version_client.h"

#include "Actors.h"
#include "actors_rgw.h"

namespace client_ops {

using std::map;
using std::string;
using std::vector;
using ceph::encode;
using ceph::decode;

Awaitable<Reply> rgw_write(Actor& a, Client& c, ObjectRef o, const char *shape,
                           WOp op, int flags, std::optional<ceph::real_time> mtime)
{
  SendOptions so;
  so.flags = librados::OPERATION_FULL_TRY | flags;
  so.mtime = mtime;
  co_return co_await a.r.write(c, std::move(o), shape, std::move(op), std::move(so));
}

namespace {

const string ID_TAG = "user.rgw.idtag";
const string TAIL_TAG = "user.rgw.tail_tag";
const string MANIFEST = "user.rgw.manifest";
const string ETAG = "user.rgw.etag";
const string COMPRESSION = "user.rgw.compression";
const string PG_VER = "user.rgw.pg_ver";
const string SOURCE_ZONE = "user.rgw.source_zone";
const string REPLICATION_TRACE = "user.rgw.replication-trace";
const string BLAKE3 = "user.rgw.blake3";
const string SHARE_MANIFEST = "user.rgw.shared_manifest";
const string OLH_PREFIX = "user.rgw.olh.";
const string OLH_ID_TAG = "user.rgw.olh.idtag";
const string OLH_INFO = "user.rgw.olh.info";
const string OLH_VER = "user.rgw.olh.ver";
const string OLH_PENDING = "user.rgw.olh.pending.";

} // anonymous namespace

Awaitable<HeadState> stat_head(Actor& a, Client& c, ObjectRef o, bool raw)
{
  // raw_obj_stat() alone does not look at the version
  const bool prefetch = !raw && a.chance(0.3);
  ROp op;
  if (!raw) {
    cls_version_read(op, nullptr);
  }
  const int at = op.size();
  op.getxattrs(nullptr, nullptr);
  op.stat2(nullptr, nullptr, nullptr);
  if (prefetch) {
    op.read(0, 4 << 20, nullptr, nullptr);
  }
  auto reply = co_await a.r.read(c, std::move(o), raw ? "rgw-head-stat-nocall"
                                 : prefetch ? "rgw-head-stat-prefetch" : "rgw-head-stat",
                                 std::move(op));
  HeadState s;
  s.rc = reply.rc;
  s.version = reply.version;
  if (auto attrs = reply.get<map<string, bufferlist>>(at)) {
    s.attrs = std::move(*attrs);
  }
  if (auto stat = reply.get<std::pair<uint64_t, utime_t>>(at + 1)) {
    s.size = stat->first;
    s.mtime = stat->second.to_real_time();
  }
  if (!raw) {
    if (auto v = reply.get<cls_version_read_ret>(0)) {
      s.objv = v->objv;
    }
  }
  co_return s;
}

namespace {

map<string, bufferlist> object_attrs(Actor& a, bool compressed)
{
  map<string, bufferlist> m;
  m[ETAG] = a.bl(a.text(32));
  m["user.rgw.acl"] = a.bl(a.text(a.rand(100, 400)));
  m["user.rgw.content_type"] = a.bl("binary/octet-stream");
  m[MANIFEST] = a.bl(a.text(a.rand(150, 600)));
  if (a.chance(0.2)) {
    m[REPLICATION_TRACE] = a.bl(a.text(80));
  }
  if (compressed) {
    m[COMPRESSION] = a.bl(a.text(60));
  }
  for (int i = a.chance(0.1) ? a.rand(10, 40) : a.rand(0, 3); i > 0; --i) {
    m["user.rgw.x-amz-meta-" + std::to_string(a.rand(0, 40))] =
      a.bl(a.text(a.chance(0.1) ? a.rand(0, 2000) : a.rand(0, 30)));
  }
  return m;
}

/// RadosWriter::add_write_hint(), for all that is written before the head
void add_write_hint(WOp& op, bool compressed)
{
  op.set_alloc_hint2(0, 0, compressed ? librados::ALLOC_HINT_FLAG_INCOMPRESSIBLE : 0);
}

uint64_t head_size(Actor& a)
{
  switch (a.rand(0, 9)) {
  case 0: return 0;
  case 1: case 2: return a.rand(1, 100);
  case 3: case 4: case 5: return a.rand(101, 70000);
  case 6: case 7: return a.pick({4096ul, 65536ul, 131072ul, 524288ul});
  case 8: return a.rand(70000, 1 << 20);
  default: return 4 << 20;
  }
}

/// What several gateways share: a few names, and the tails they point at
struct Bucket {
  Actor& a;
  vector<ObjectRef> heads;
  vector<string> keys;          ///< of the heads, in the index
  /// By tail tag. A tail that is not shared any more is never used again.
  map<string, vector<ObjectRef>> tails;
  vector<ObjectRef> all;
  map<string, ObjectRef> by_name;

  Bucket(Actor& a, int names) : a(a) {
    for (int i = names; i > 0; --i) {
      keys.push_back(a.pick({"key", "key", "key", "__key"}) + std::to_string(i));
      heads.push_back(a.object("bucket.1_" + keys.back(), "", locator_of(keys.back())));
    }
    all = heads;
  }

  /// RadosWriter::process(): the first chunk makes the object, and the others do
  /// not wait for it
  Awaitable<> write_stripe(Client& c, ObjectRef o, uint64_t chunks, bool compressed) {
    const uint64_t align = std::max<uint64_t>(a.data.required_alignment, 1);
    const uint64_t chunk = align > 1 ? align * a.rand(1, 32) : a.pick({4096ul, 65536ul, 262144ul});
    Pipeline p(a.r);
    for (uint64_t i = 0; i < chunks; ++i) {
      WOp op;
      add_write_hint(op, compressed);
      auto bl = a.data_of(i + 1 == chunks ? a.rand(1, chunk) : chunk);
      if (i == 0) {
        op.write_full(std::move(bl));
      } else {
        op.write(i * chunk, std::move(bl));
      }
      p.add(rgw_write(a, c, o, i ? "write-tail-at-offset" : "writefull-hint", std::move(op)));
    }
    co_await p.wait();
  }

  Awaitable<> write_tails(Client& c, const string& head, const string& tag, bool compressed) {
    Group g(a.r);
    for (int i = a.rand(0, 3); i > 0; --i) {
      auto o = a.object("bucket.1__shadow_" + head + "." + tag + "_" + std::to_string(i));
      tails[tag].push_back(o);
      all.push_back(o);
      g.start(write_stripe(c, o, a.data.overwrites || a.data.required_alignment
                           ? a.rand(1, 4) : 1, compressed));
    }
    co_await g.wait();
  }

  /// Of a name that several clients may come up with
  ObjectRef object(const string& name) {
    auto& o = by_name[name];
    if (!o) {
      o = a.object(name);
      all.push_back(o);
    }
    return o;
  }

  /// One more object that has these tails. False: they are going.
  Awaitable<bool> share_tails(Client& c, vector<ObjectRef> objects, string tag, string old) {
    Pipeline gets(a.r);
    for (auto& o : objects) {
      WOp op;
      cls_refcount_get(op, tag, true, old);
      gets.add(rgw_write(a, c, o, "refcount", std::move(op)));
    }
    bool ok = true;
    vector<ObjectRef> shared;
    for (size_t i = 0; auto& r : co_await gets.wait()) {
      if (r) {
        shared.push_back(objects[i]);
      }
      ok = ok && r;
      ++i;
    }
    if (!ok) {
      co_await unshare_tails(c, std::move(shared), std::move(tag));
    }
    co_return ok;
  }

  Awaitable<> unshare_tails(Client& c, vector<ObjectRef> objects, string tag) {
    Pipeline puts(a.r);
    for (auto& o : objects) {
      WOp op;
      cls_refcount_put(op, tag, true);
      puts.add(rgw_write(a, c, o, "refcount", std::move(op)));
    }
    co_await puts.wait();
  }

  /// What the garbage collector does with the tails of an old head
  Awaitable<> drop_tails(Client& c, string tag) {
    auto p = tails.find(tag);
    if (p == tails.end()) {
      co_return;
    }
    const auto objects = p->second;
    co_await unshare_tails(c, objects, tag);
    if (a.chance(0.2)) {
      co_await unshare_tails(c, objects, tag);  // it died before it wrote that down
    }
  }

  /// ~RadosWriter(): nobody else has seen them
  Awaitable<> remove_tails(Client& c, string tag) {
    Pipeline p(a.r);
    for (const auto objects = tails[tag]; auto& o : objects) {
      WOp op;
      op.remove();
      p.add(rgw_write(a, c, o, "delete", std::move(op)));
    }
    co_await p.wait();
  }
};

/// RGWRados::Object::Write::_do_write_meta()
struct HeadWrite {
  string tag, tail_tag;
  bool guard = true;            ///< false: a version, that nobody else writes
  bool has_data = true;         ///< false: all of it is in the tails
  bool compressed = false;      ///< by this request
  const HeadState *seen = nullptr;      ///< it must still be this one
  bool keeps_tail = false;      ///< of the object before, whose tag is in more_attrs
  map<string, bufferlist> more_attrs;

  // what became of it
  int rc = 0;
  uint64_t version = 0;
  bool was_olh = false;
  string replaced;              ///< the tail tag of the object before
  rgw_bucket_dir_entry_meta meta;       ///< for the index
};

/// False: nothing was written
Awaitable<bool> write_head(Bucket& b, Client& c, ObjectRef o, HeadWrite& w)
{
  Actor& a = b.a;
  const uint64_t size = w.has_data ? head_size(a) : 0;
  const bool data = w.has_data && (size || a.chance(0.5));
  const bufferlist bl = a.data_of(size);
  auto attrs = object_attrs(a, w.compressed);
  attrs.insert(w.more_attrs.begin(), w.more_attrs.end());
  w.meta = entry_meta(a);
  w.meta.size = w.meta.accounted_size = size;
  w.meta.etag = attrs.at(ETAG).to_str();
  // as told by an earlier request
  bool exists = w.seen ? bool(*w.seen) : a.chance(0.3);
  string old_tag, olh_tag;
  for (int tries = 0; tries < 6; ++tries) {
    WOp op;
    if (exists) {
      HeadState s;
      if (w.seen) {
        s = *w.seen;
      } else {
        s = co_await stat_head(a, c, o);
      }
      exists = bool(s);
      w.was_olh = s.has(OLH_ID_TAG);
      old_tag = s.attr(ID_TAG);
      olh_tag = s.attr(OLH_ID_TAG);
      w.replaced = s.attr(TAIL_TAG);
    }
    if (exists) {
      if (w.guard && !old_tag.empty()) {
        // meta.id_tag_guard is one more, for who reuses what it read
        for (int i = w.keeps_tail ? 2 : 1; i > 0; --i) {
          op.cmpxattr(ID_TAG.c_str(), LIBRADOS_CMPXATTR_OP_EQ, a.bl(old_tag));
        }
      }
      op.create(false);
      std::list<string> keep{OLH_PREFIX};
      cls_rgw_remove_obj(op, keep);
      if (w.was_olh) {
        op.setxattr(OLH_ID_TAG.c_str(), a.bl(olh_tag));
      }
    } else {
      op.create(true);
    }
    op.setxattr(ID_TAG.c_str(), a.bl(w.tag));
    if (!w.keeps_tail) {
      op.setxattr(TAIL_TAG.c_str(), a.bl(w.tail_tag));
    }
    if (data) {
      op.write_full(bl);
      if (w.compressed) {
        op.set_alloc_hint2(0, 0, librados::ALLOC_HINT_FLAG_INCOMPRESSIBLE);
      }
    }
    for (auto& [name, value] : attrs) {
      op.setxattr(name.c_str(), value);
    }
    cls_rgw_obj_store_pg_ver(op, PG_VER);
    op.setxattr(SOURCE_ZONE.c_str(), a.bl("zone"));
    const char *shape = w.keeps_tail ? "rgw-head-put-idtag-guard"
      : exists ? "rgw-head-overwrite" : "rgw-head-new";
    auto reply = co_await rgw_write(a, c, o, shape, std::move(op), 0, w.meta.mtime);
    w.rc = reply.rc;
    if (reply) {
      w.version = reply.version;
      co_return true;
    }
    if (reply.rc == -EEXIST) {
      exists = true;
      w.seen = nullptr;
    } else if (w.seen || (reply.rc != -ECANCELED && reply.rc != -ENOENT)) {
      break;
    } else if (a.chance(0.3)) {
      break;                            // somebody else's write wins
    }
  }
  w.replaced.clear();
  co_return false;
}

Awaitable<> put_object(Bucket& b, Client& c, ObjectRef o)
{
  HeadWrite w;
  w.tag = w.tail_tag = b.a.text(24);
  w.compressed = b.a.chance(0.2);
  co_await b.write_tails(c, o->name.substr(o->name.rfind('_') + 1), w.tag, w.compressed);
  if (co_await write_head(b, c, o, w)) {
    co_await b.drop_tails(c, w.replaced);
  } else {
    co_await b.remove_tails(c, w.tag);
  }
}

/// AppendObjectProcessor: each append is a tail of its own, and a new head
/// without data that says so
Awaitable<> append_object(Bucket& b, Client& c, ObjectRef o)
{
  Actor& a = b.a;
  const string PART_NUM = "user.rgw.append_part_num";
  const auto s = co_await stat_head(a, c, o);
  if ((!s && s.rc != -ENOENT) || (s && !s.has(PART_NUM))) {
    co_return;                  // it was not made by an append
  }
  HeadWrite w;
  w.tag = a.text(24);
  w.tail_tag = s ? s.attr(TAIL_TAG) : a.text(24);
  w.has_data = false;
  w.seen = &s;
  const int num = s ? std::stoi(s.attr(PART_NUM)) + 1 : 1;
  w.more_attrs[PART_NUM] = a.bl(std::to_string(num));
  auto tail = b.object("bucket.1__shadow_append." + w.tail_tag + "." + std::to_string(num));
  WOp op;
  op.create(true);
  add_write_hint(op, false);
  op.write_full(a.data_of(a.pick({4096ul, 65536ul, 262144ul})));
  auto written = co_await rgw_write(a, c, tail, "create-writefull", std::move(op));
  if (!written) {
    co_return;                  // somebody else appends
  }
  if (co_await write_head(b, c, o, w)) {
    b.tails[w.tail_tag].push_back(tail);
    if (w.replaced != w.tail_tag) {
      co_await b.drop_tails(c, w.replaced);
    }
  } else {
    WOp rm;
    rm.remove();
    co_await rgw_write(a, c, tail, "delete", std::move(rm));
  }
}

/// RGWRados::copy_obj() of an object onto itself, for other attributes
Awaitable<> copy_onto_itself(Bucket& b, Client& c, ObjectRef o)
{
  for (int attempt = 0; attempt < 3; ++attempt) {
    const auto s = co_await stat_head(b.a, c, o);
    const string tail_tag = s.attr(TAIL_TAG);
    if (!s || !b.tails.contains(tail_tag)) {
      co_return;                // it has no tails: that is a put with the same data
    }
    HeadWrite w;
    w.tag = b.a.text(24);
    w.seen = &s;
    w.keeps_tail = true;
    w.more_attrs[TAIL_TAG] = b.a.bl(tail_tag);
    if (s.has(COMPRESSION)) {
      w.more_attrs[COMPRESSION] = s.attrs.at(COMPRESSION);
    }
    const bool ok = co_await write_head(b, c, o, w);
    if (ok || w.rc != -ECANCELED) {
      co_return;
    }
  }
}

Awaitable<> copy_object(Bucket& b, Client& c, ObjectRef from, ObjectRef to)
{
  if (from == to) {
    co_await copy_onto_itself(b, c, to);
    co_return;
  }
  // The copy shares the tails: RGWRados::copy_obj()
  Actor& a = b.a;
  auto s = co_await stat_head(a, c, from);
  const string old = s.attr(TAIL_TAG);
  auto p = b.tails.find(old);
  if (!s || p == b.tails.end()) {
    co_return;
  }
  HeadWrite w;
  w.tag = w.tail_tag = a.text(24);
  const auto shared = p->second;
  if (!co_await b.share_tails(c, shared, w.tag, old)) {
    co_return;
  }
  b.tails[w.tag] = shared;
  if (s.has(COMPRESSION)) {
    w.more_attrs[COMPRESSION] = s.attrs.at(COMPRESSION);
  }
  const bool ok = co_await write_head(b, c, to, w);
  co_await b.drop_tails(c, ok ? w.replaced : w.tag);
}

Awaitable<> get_object(Bucket& b, Client& c, ObjectRef o)
{
  Actor& a = b.a;
  auto s = co_await stat_head(a, c, o);
  if (s.rc < 0) {
    co_return;
  }
  Pipeline p(a.r);
  ROp op;
  if (a.chance(0.8)) {
    op.cmpxattr(ID_TAG.c_str(), LIBRADOS_CMPXATTR_OP_EQ, a.bl(s.attr(ID_TAG)));
  }
  op.read(a.chance(0.7) ? 0 : a.rand(0, 100000), a.pick({4096ul, 524288ul, 4194304ul}),
          nullptr, nullptr);
  const bool guarded = op.size() == 2;
  p.add(a.r.read(c, o, guarded ? "rgw-head-read-guarded" : "read-range", std::move(op)));
  if (auto t = b.tails.find(s.attr(TAIL_TAG)); t != b.tails.end()) {
    for (auto& tail : t->second) {
      ROp r;
      if (a.chance(0.8)) {
        r.read(0, 4 << 20, nullptr, nullptr);
        p.add(a.r.read(c, tail, "read-range", std::move(r)));
      } else {
        r.read(a.rand(0, 300000), a.rand(1, 100000), nullptr, nullptr);
        p.add(a.r.read(c, tail, "read-range", std::move(r)));
      }
    }
  }
  co_await p.wait();
}

Awaitable<> delete_object(Bucket& b, Client& c, ObjectRef o)
{
  Actor& a = b.a;
  auto s = co_await stat_head(a, c, o);
  if (!s && !a.chance(0.1)) {
    co_return;                  // unless it is forced
  }
  WOp op;
  const bool precise = a.chance(0.5);
  if (a.chance(0.3)) {
    // delete if not modified since
    cls_rgw_obj_check_mtime(op, ceph::real_clock::now(), precise, CLS_RGW_CHECK_TIME_MTIME_LE);
  }
  if (s && a.chance(0.3)) {
    // last_mod_time_match, which DeleteObjects has alone
    cls_rgw_obj_check_mtime(op, s.mtime, precise, CLS_RGW_CHECK_TIME_MTIME_EQ);
  }
  std::list<string> keep;
  if (a.chance(0.5)) {
    keep.push_back(OLH_PREFIX);
  }
  cls_rgw_remove_obj(op, keep);
  const bool plain = op.size() == 1;
  if (a.chance(0.1)) {
    // The version is only checked after the object went: fails, and undoes it
    obj_version v(1, a.text(16));
    cls_version_check(op, v, VER_COND_EQ);
  }
  const char* shape = plain && op.size() == 1 ? "rgw-obj-remove" : "rgw-head-delete";
  auto reply = co_await rgw_write(a, c, o, shape, std::move(op));
  if (reply) {
    co_await b.drop_tails(c, s.attr(TAIL_TAG));
  }
}

/// delete_obj() without versions, with the index around it. s has what it was.
Awaitable<int> delete_head(Actor& a, UpdateIndex index, Client& c, ObjectRef o, HeadState& s)
{
  s = co_await stat_head(a, c, o);
  if (!s) {
    co_return s.rc;
  }
  if (!co_await index.prepare(c, CLS_RGW_OP_DEL)) {
    co_return -EIO;
  }
  WOp op;
  std::list<string> keep{OLH_PREFIX};
  cls_rgw_remove_obj(op, keep);
  auto reply = co_await rgw_write(a, c, o, "rgw-obj-remove", std::move(op));
  if (reply || reply.rc == -ENOENT) {
    rgw_bucket_dir_entry_meta meta;
    meta.mtime = s.mtime;
    co_await index.complete(c, CLS_RGW_OP_DEL, reply.version, meta);
  } else if (reply.rc != -ETIMEDOUT) {
    co_await index.cancel(c);
  }
  co_return reply.rc;
}

/// RGWRados::set_attrs(). The head gets a new tag, so that all who saw the old
/// attributes start over.
Awaitable<Reply> write_attrs(Actor& a, Client& c, ObjectRef o, const HeadState& s, string tag)
{
  WOp op;
  const bool guard = !s.attr(ID_TAG).empty();
  if (guard) {
    op.cmpxattr(ID_TAG.c_str(), LIBRADOS_CMPXATTR_OP_EQ, a.bl(s.attr(ID_TAG)));
  }
  for (int i = a.rand(0, 3); i > 0; --i) {
    op.rmxattr(("user.rgw.x-amz-meta-" + std::to_string(a.rand(0, 40))).c_str());
  }
  op.setxattr("user.rgw.acl", a.bl(a.text(200)));
  op.setxattr("user.rgw.x-amz-tagging", a.bl(a.text(40)));
  op.rmxattr(REPLICATION_TRACE.c_str());
  op.setxattr(ID_TAG.c_str(), a.bl(tag));
  co_return co_await rgw_write(a, c, o, guard ? "rgw-set-attrs" : "rgw-set-attrs-noguard",
                               std::move(op), 0, s.mtime);
}

Awaitable<> set_attrs(Bucket& b, Client& c, ObjectRef o)
{
  auto s = co_await stat_head(b.a, c, o);
  if (s) {
    co_await write_attrs(b.a, c, o, s, b.a.text(24));
  }
}

Awaitable<> odd_head_ops(Bucket& b, Client& c, ObjectRef o)
{
  Actor& a = b.a;
  switch (a.rand(1, a.data.overwrites ? 7 : 5)) {
  case 1: {
    WOp op;
    op.assert_exists();
    op.setxattr("user.rgw.cloudtier_storage_class", a.bl(a.text(10)));
    co_await rgw_write(a, c, o, "guard-setxattr", std::move(op));
    break;
  }
  case 2: {
    WOp op;
    op.setxattr("user.rgw.torrent", a.bl(a.text(100)));
    co_await rgw_write(a, c, o, "setxattrs", std::move(op));
    break;
  }
  case 3: {
    ROp op;
    op.getxattr("user.rgw.acl", nullptr, nullptr);
    co_await a.r.read(c, o, "getxattr", std::move(op));
    ROp all;
    all.getxattrs(nullptr, nullptr);
    co_await a.r.read(c, o, "getxattrs", std::move(all));
    break;
  }
  case 4: {
    ROp op;
    op.stat2(nullptr, nullptr, nullptr);
    op.getxattrs(nullptr, nullptr);
    co_await a.r.read(c, o, "rgw-head-stat-aio", std::move(op));
    ROp whole;
    whole.read(0, 0, nullptr, nullptr);
    co_await a.r.read(c, o, "read-whole", std::move(whole));
    break;
  }
  case 5: {
    // A head without data is read all the same
    ROp op;
    auto s = co_await stat_head(a, c, o);
    const string tag = s.attr(ID_TAG);
    op.cmpxattr(ID_TAG.c_str(), LIBRADOS_CMPXATTR_OP_EQ, a.bl(a.chance(0.8) ? tag : "nothing"));
    op.read(0, 1, nullptr, nullptr);
    co_await a.r.read(c, o, "rgw-head-read-empty", std::move(op));
    break;
  }
  case 6: {
    // radosgw-admin object rewrite, for objects at the wrong place
    ROp r;
    r.getxattrs(nullptr, nullptr);
    r.stat2(nullptr, nullptr, nullptr);
    r.read(0, 1 << 20, nullptr, nullptr);
    auto reply = co_await a.r.read(c, o, "rgw-fixloc-read", std::move(r));
    auto attrs = reply.get<map<string, bufferlist>>(0);
    if (attrs && !attrs->empty()) {
      WOp op;
      for (auto& [name, value] : *attrs) {
        op.setxattr(name.c_str(), value);
      }
      op.write(0, reply.outs[2]);
      co_await rgw_write(a, c, o, "rgw-fixloc-write", std::move(op));
    }
    break;
  }
  case 7: {
    WOp op;
    op.create(a.chance(0.8));
    op.write(a.rand(0, 200000), a.data_of(a.rand(1, 50000)));
    co_await rgw_write(a, c, o, "create-write-anywhere", std::move(op));
    break;
  }
  }
}

Awaitable<> rgw_objects(Actor& a)
{
  Bucket b(a, a.rand(1, 3));
  Step step = [&b, &a] (Client& c) -> Awaitable<> {
    auto o = a.pick(b.heads);
    switch (a.rand(0, 13)) {
    case 0: case 1: case 2: case 3: co_await put_object(b, c, o); break;
    case 4: case 5: case 6: co_await get_object(b, c, o); break;
    case 7: co_await copy_object(b, c, o, a.pick(b.heads)); break;
    case 8: co_await delete_object(b, c, o); break;
    case 9: case 10: co_await set_attrs(b, c, o); break;
    case 11: {
      for (int i = a.rand(1, 4); i > 0; --i) {
        co_await append_object(b, c, o);
      }
      break;
    }
    default: co_await odd_head_ops(b, c, o); break;
    }
  };
  co_await crowd(a, a.rand(1, 6), a.rand(20, 100), step);
  co_await retire_all(a, b.all);
}

/*
 * Versioned objects. The plain name holds the OLH: attributes that say which
 * version is the current one. It may have the data of the null version as well,
 * that is of an object from before the bucket had versions, or of a time when
 * they were suspended. The index keeps a log per name of what is to happen to
 * the OLH, and whoever made an entry applies what is in there.
 */

/// rgw_olh_pending_timeout_sec: attributes of changes that nobody finished
constexpr std::chrono::seconds OLH_PENDING_TIMEOUT{2};

struct Key {
  string name;                  ///< in the index
  ObjectRef olh;
  /// By instance, that is "" for the null version. Delete markers have no object.
  map<string, ObjectRef> versions;
};

struct Versioned {
  enum Status { off, enabled, suspended };
  Actor& a;
  BucketIndex index;
  Bucket bucket;                ///< for the tails
  Status status = off;
  std::deque<Key> keys;
  BucketIndex::HeadOf head_of;

  explicit Versioned(Actor& a) : a(a), index(a, "bucket.1"), bucket(a, 0) {
    for (int i = a.pick({1, 1, 2, 4}); i > 0; --i) {
      auto& k = keys.emplace_back();
      k.name = a.pick({"key", "key", "key", "__key"}) + std::to_string(i);
      k.olh = a.object("bucket.1_" + k.name, "", locator_of(k.name));
      bucket.all.push_back(k.olh);
    }
    head_of = [this] (const cls_rgw_obj_key& key) {
      for (auto& k : keys) {
        if (k.name == key.name) {
          auto p = k.versions.find(key.instance);
          return key.instance.empty() ? k.olh : p == k.versions.end() ? ObjectRef() : p->second;
        }
      }
      return ObjectRef();
    };
  }
};

/// RGWOLHInfo: the instance, and whether it is a delete marker
bufferlist olh_info(const string& instance, bool removed)
{
  bufferlist bl;
  encode(std::make_pair(instance, removed), bl);
  return bl;
}

std::optional<std::pair<string, bool>> decode_olh_info(const HeadState& s)
{
  auto p = s.attrs.find(OLH_INFO);
  if (p == s.attrs.end()) {
    return std::nullopt;
  }
  std::pair<string, bool> info;
  auto i = p->second.cbegin();
  decode(info, i);
  return info;
}

void guard_olh(Actor& a, WOp& op, const string& olh_tag)
{
  op.cmpxattr(OLH_ID_TAG.c_str(), LIBRADOS_CMPXATTR_OP_EQ, a.bl(olh_tag));
}

/// Announce a change of the OLH, and make it if need be. s has what it is then.
Awaitable<int> olh_init_modification(Versioned& v, Client& c, Key& k, HeadState& s,
                                     string *op_tag)
{
  Actor& a = v.a;
  const bool has_tag = s && s.has(OLH_ID_TAG);
  const char *shape;
  WOp op;
  if (!s) {
    op.create(true);
    shape = "rgw-olh-init-new";
  } else {
    op.assert_exists();
    if (has_tag) {
      guard_olh(a, op, s.attr(OLH_ID_TAG));
      shape = "rgw-olh-init-existing";
    } else {
      // An object from before: it becomes its own current version
      op.cmpxattr(OLH_ID_TAG.c_str(), LIBRADOS_CMPXATTR_OP_EQ, bufferlist());
      op.setxattr(OLH_INFO.c_str(), olh_info("", false));
      shape = "rgw-olh-init-convert";
    }
  }
  if (!has_tag) {
    s.attrs[ID_TAG] = a.bl(a.text(32));
    s.attrs[OLH_ID_TAG] = a.bl(a.text(32));
    op.setxattr(ID_TAG.c_str(), s.attrs[ID_TAG]);
    op.setxattr(OLH_ID_TAG.c_str(), s.attrs[OLH_ID_TAG]);
    op.setxattr(OLH_VER.c_str(), bufferlist());
  }
  const auto now = ceph::real_clock::now();
  char buf[32];
  snprintf(buf, sizeof(buf), "%016llx", (unsigned long long)ceph::real_clock::to_time_t(now));
  *op_tag = buf + a.text(16);
  bufferlist pending;
  encode(now, pending);
  op.setxattr((OLH_PENDING + *op_tag).c_str(), pending);
  std::optional<ceph::real_time> mtime;
  if (s) {
    mtime = s.mtime;
  }
  auto reply = co_await rgw_write(a, c, k.olh, shape, std::move(op), 0, mtime);
  if (reply) {
    s.rc = 0;
    s.attrs[OLH_PENDING + *op_tag] = pending;
  }
  co_return reply.rc == -EEXIST ? -ECANCELED : reply.rc;
}

/// Take back what olh_init_modification() did
Awaitable<> olh_cancel_modification(Versioned& v, Client& c, Key& k, const HeadState& s,
                                    const string& op_tag)
{
  Actor& a = v.a;
  const string olh_tag = s.attr(OLH_ID_TAG);
  Reply reply;
  auto now = s;
  for (int tries = 0; tries < 4; ++tries) {
    WOp op;
    guard_olh(a, op, olh_tag);
    op.cmpxattr(ID_TAG.c_str(), LIBRADOS_CMPXATTR_OP_EQ, a.bl(now.attr(ID_TAG)));
    op.rmxattr((OLH_PENDING + op_tag).c_str());
    reply = co_await rgw_write(a, c, k.olh, "rgw-olh-cancel", std::move(op), 0, now.mtime);
    if (reply.rc != -ECANCELED) {
      break;
    }
    // The object was replaced, which keeps the attributes of the OLH
    now = co_await stat_head(a, c, k.olh, true);
    if (!now || now.attr(OLH_ID_TAG) != olh_tag) {
      break;
    }
  }
  if (reply && !s.has(OLH_INFO)) {
    // It was made for this only, unless others are at it
    WOp op;
    guard_olh(a, op, olh_tag);
    op.cmpxattr(OLH_INFO.c_str(), LIBRADOS_CMPXATTR_OP_EQ, bufferlist());
    cls_rgw_obj_check_attrs_prefix(op, OLH_PENDING, true);
    op.remove();
    co_await rgw_write(a, c, k.olh, "rgw-olh-cancel-delete", std::move(op));
  }
}

/// remove_olh_pending_entries(): what has been pending for too long
Awaitable<bool> prune_pending(Versioned& v, Client& c, Key& k, HeadState& s)
{
  Actor& a = v.a;
  const auto old = ceph::real_clock::now() - OLH_PENDING_TIMEOUT;
  vector<string> names;
  for (auto p = s.attrs.lower_bound(OLH_PENDING);
       p != s.attrs.end() && p->first.starts_with(OLH_PENDING); ++p) {
    ceph::real_time time;
    auto i = p->second.cbegin();
    decode(time, i);
    if (time < old) {
      names.push_back(p->first);
    }
  }
  if (names.empty()) {
    co_return true;
  }
  auto now = co_await stat_head(a, c, k.olh, true);
  if (!now) {
    co_return false;
  }
  WOp op;
  guard_olh(a, op, s.attr(OLH_ID_TAG));
  op.cmpxattr(ID_TAG.c_str(), LIBRADOS_CMPXATTR_OP_EQ, a.bl(now.attr(ID_TAG)));
  for (auto& name : names) {
    op.rmxattr(name.c_str());
    s.attrs.erase(name);
  }
  auto reply = co_await rgw_write(a, c, k.olh, "rgw-olh-pending-gc", std::move(op), 0, now.mtime);
  co_return bool(reply);
}

Awaitable<> clear_olh(Versioned& v, Client& c, Key& k, HeadState& s, const string& olh_tag,
                      uint64_t ver)
{
  Actor& a = v.a;
  if (s && !co_await prune_pending(v, c, k, s)) {
    co_return;
  }
  WOp op;
  guard_olh(a, op, olh_tag);
  op.cmpxattr(OLH_VER.c_str(), LIBRADOS_CMPXATTR_OP_EQ, ver);
  cls_rgw_obj_check_attrs_prefix(op, OLH_PENDING, true);
  op.remove();
  auto reply = co_await rgw_write(a, c, k.olh, "rgw-olh-clear", std::move(op));
  if (reply.rc == -ECANCELED || a.chance(0.05)) {
    co_return;                  // somebody is at it again, or this one died
  }
  const BucketIndex::Fill clear = [&] (WOp& op) {
    cls_rgw_clear_olh(op, cls_rgw_obj_key(k.name), olh_tag);
  };
  co_await v.index.operate(c, k.name, "rgw-index-olh-maint", clear);
}

/// Of a version that the log says is to go, or of a plain object. The data of a
/// null version leaves the OLH behind.
Awaitable<int> remove_object(Versioned& v, Client& c, Key& k, const string& instance,
                             uint16_t bilog_flags)
{
  auto p = k.versions.find(instance);
  auto o = instance.empty() ? k.olh : p == k.versions.end() ? nullptr : p->second;
  if (!o) {
    co_return -ENOENT;
  }
  HeadState s;
  UpdateIndex index(v.index, cls_rgw_obj_key(k.name, instance), bilog_flags);
  const int r = co_await delete_head(v.a, std::move(index), c, o, s);
  if (s && (r == 0 || r == -ENOENT)) {
    co_await v.bucket.drop_tails(c, s.attr(TAIL_TAG));
  }
  co_return r;
}

/// Apply one page of the index's log to the OLH
Awaitable<int> apply_olh_log(Versioned& v, Client& c, Key& k, HeadState& s,
                             const rgw_cls_read_olh_log_ret& log, uint64_t last)
{
  Actor& a = v.a;
  const string olh_tag = s.attr(OLH_ID_TAG);
  WOp op;
  guard_olh(a, op, olh_tag);
  op.cmpxattr(OLH_VER.c_str(), LIBRADOS_CMPXATTR_OP_GTE, last);
  op.setxattr(OLH_VER.c_str(), a.bl(std::to_string(last)));

  uint64_t epoch = strtoull(s.attr(OLH_VER).c_str(), nullptr, 10);
  auto current = decode_olh_info(s).value_or(std::make_pair(string(), false));
  bool link = false, unlink = false;
  std::set<string> remove;
  for (auto& [at, entries] : log.log) {
    for (auto& e : entries) {
      switch (e.op) {
      case CLS_RGW_OLH_OP_REMOVE_INSTANCE:
        remove.insert(e.key.instance);
        break;
      case CLS_RGW_OLH_OP_LINK_OLH:
        if (unlink || epoch < e.epoch || current.first.empty() || current.first > e.key.instance) {
          if (unlink) {
            remove.erase(e.key.instance);
          }
          link = true;
          unlink = false;
          epoch = e.epoch;
          current = {e.key.instance, e.delete_marker};
        }
        break;
      case CLS_RGW_OLH_OP_UNLINK_OLH:
        unlink = true;
        link = false;
        break;
      default:
        break;
      }
      op.rmxattr((OLH_PENDING + e.op_tag).c_str());
      s.attrs.erase(OLH_PENDING + e.op_tag);
    }
  }
  const bufferlist info = olh_info(current.first, current.second);
  if (link) {
    op.setxattr(OLH_INFO.c_str(), info);
  }
  for (auto& instance : remove) {
    const int r = co_await remove_object(v, c, k, instance, RGW_BILOG_FLAG_VERSIONED_OP);
    if (r < 0 && r != -ENOENT) {
      co_return r;
    }
  }
  auto reply = co_await rgw_write(a, c, k.olh, "rgw-olh-apply", std::move(op), 0, s.mtime);
  if (!reply) {
    co_return reply.rc;
  }
  s.attrs[OLH_VER] = a.bl(std::to_string(last));
  if (link) {
    s.attrs[OLH_INFO] = info;
  }
  if (unlink) {
    co_await clear_olh(v, c, k, s, olh_tag, last);
  } else {
    const BucketIndex::Fill trim = [&] (WOp& op) {
      cls_rgw_trim_olh_log(op, cls_rgw_obj_key(k.name), last, olh_tag);
    };
    co_await v.index.operate(c, k.name, "rgw-index-olh-maint", trim);
  }
  co_return 0;
}

Awaitable<> update_olh(Versioned& v, Client& c, Key& k, HeadState& s)
{
  Actor& a = v.a;
  uint64_t marker = 0;
  for (bool more = true; more && !a.r.stopping(); ) {
    ROp op;
    rgw_cls_read_olh_log_ret unused;
    int unused_rc;
    cls_rgw_get_olh_log(op, cls_rgw_obj_key(k.name), marker, s.attr(OLH_ID_TAG), unused,
                        unused_rc);
    auto reply = co_await a.r.read(c, v.index.layout.shard(k.name), "cls-omap-list",
                                   std::move(op));
    auto log = reply.get<rgw_cls_read_olh_log_ret>(0);
    if (!log) {
      co_return;
    }
    more = log->is_truncated;
    if (!log->log.empty()) {
      marker = log->log.rbegin()->first;
      const int r = co_await apply_olh_log(v, c, k, s, *log, marker);
      if (r < 0) {
        co_return;
      }
    }
  }
}

/// The index has another tag for the name than the head: the index is right
Awaitable<int> repair_olh(Versioned& v, Client& c, Key& k, const HeadState& s)
{
  Actor& a = v.a;
  auto reply = co_await v.index.get(c, k.name, "", BIIndexType::OLH);
  auto got = reply.get<rgw_cls_bi_get_ret>(0);
  if (!got) {
    co_return reply.rc;
  }
  rgw_bucket_olh_entry olh;
  auto p = got->entry.data.cbegin();
  decode(olh, p);
  if (olh.tag == s.attr(OLH_ID_TAG)) {
    co_return 0;
  }
  WOp op;
  guard_olh(a, op, s.attr(OLH_ID_TAG));
  op.setxattr(OLH_ID_TAG.c_str(), a.bl(olh.tag));
  op.setxattr(OLH_INFO.c_str(), olh_info(olh.key.instance, olh.delete_marker));
  auto fixed = co_await rgw_write(a, c, k.olh, "rgw-olh-repair", std::move(op), 0, s.mtime);
  co_return fixed.rc;
}

/// What becomes of a version in the index
enum class Change { link, link_marker, unlink };

/// set_olh() and unlink_obj_instance(). skip_update: many are deleted at once,
/// and the last one updates the OLH.
Awaitable<int> change_olh(Versioned& v, Client& c, Key& k, string instance, Change what,
                          bool skip_update = false)
{
  Actor& a = v.a;
  cls_rgw_obj_key key(k.name, instance);
  rgw_zone_set zones;
  zones.insert("zone1", std::nullopt);
  // A change that another zone made comes with the time that it has there. All of
  // these are from before this bucket: the OSD's clock decides about later ones,
  // and that is only known to a few milliseconds.
  const uint64_t epoch = a.chance(0.9) ? 0
    : (ceph::real_clock::now() - std::chrono::seconds(a.rand(600, 3000)))
        .time_since_epoch().count();
  for (int tries = 0; tries < 12 && !a.r.stopping(); ++tries) {
    auto s = co_await stat_head(a, c, k.olh);
    if (!s && s.rc != -ENOENT) {
      co_return s.rc;
    }
    string op_tag;
    int r = co_await olh_init_modification(v, c, k, s, &op_tag);
    if (r == -ECANCELED) {
      continue;
    } else if (r < 0) {
      co_return r;
    }
    if (a.chance(0.02)) {
      co_return -ETIMEDOUT;     // died
    }
    const string olh_tag = s.attr(OLH_ID_TAG);
    const BucketIndex::Fill fill = [&] (WOp& op) {
      if (what == Change::unlink) {
        const uint16_t flags = RGW_BILOG_FLAG_VERSIONED_OP |
          (instance.empty() ? RGW_BILOG_NULL_VERSION : 0);
        cls_rgw_bucket_unlink_instance(op, key, op_tag, olh_tag, epoch, v.index.logged, flags,
                                       zones);
      } else if (what == Change::link) {
        cls_rgw_bucket_link_olh(op, key, a.bl(olh_tag), false, op_tag, nullptr, epoch,
                                ceph::real_time(), false, v.index.logged, zones);
      } else {
        rgw_bucket_dir_entry_meta meta;
        meta.owner = "alice";
        meta.owner_display_name = "Alice";
        meta.mtime = ceph::real_clock::now();
        cls_rgw_bucket_link_olh(op, key, a.bl(olh_tag), true, op_tag, &meta, epoch,
                                ceph::real_time(), false, v.index.logged, zones);
      }
    };
    auto reply = co_await v.index.operate(
      c, k.name, what == Change::unlink ? "rgw-index-unlink-instance" : "rgw-index-link-olh",
      fill, librados::OPERATION_RETURNVEC);
    if (reply) {
      if (!skip_update && a.chance(0.97)) {
        co_await update_olh(v, c, k, s);
      }
      co_return 0;
    }
    co_await olh_cancel_modification(v, c, k, s, op_tag);
    if (reply.rc != -ECANCELED) {
      if (!skip_update) {
        // It may have kept somebody from clearing the OLH
        co_await update_olh(v, c, k, s);
      }
      co_return reply.rc;
    }
    if (what != Change::unlink) {
      r = co_await repair_olh(v, c, k, s);
      if (r < 0 && r != -ECANCELED) {
        co_return r;
      }
    }
  }
  co_return -EIO;
}

Awaitable<> put_version(Versioned& v, Client& c, Key& k)
{
  Actor& a = v.a;
  HeadWrite w;
  w.tag = w.tail_tag = a.text(24);
  w.compressed = a.chance(0.2);
  string instance;
  auto o = k.olh;
  if (v.status == Versioned::enabled) {
    instance = a.text(16);
    const string locator = locator_of(k.name);
    o = a.object("bucket.1__:" + instance + "_" + (locator.empty() ? k.name : locator), "",
                 locator);
    v.bucket.all.push_back(o);
    w.guard = false;
  }
  co_await v.bucket.write_tails(c, k.name + instance, w.tail_tag, w.compressed);
  UpdateIndex index(v.index, cls_rgw_obj_key(k.name, instance),
                    instance.empty() ? 0 : RGW_BILOG_FLAG_VERSIONED_OP);
  if (!co_await index.prepare(c, CLS_RGW_OP_ADD)) {
    co_await v.bucket.remove_tails(c, w.tail_tag);
    co_return;
  }
  const bool written = co_await write_head(v.bucket, c, o, w);
  if (w.was_olh) {
    index.bilog_flags = RGW_BILOG_FLAG_VERSIONED_OP;
  }
  if (!written) {
    if (w.rc != -ETIMEDOUT) {
      co_await index.cancel(c);
    }
    co_await v.bucket.remove_tails(c, w.tail_tag);
    co_return;
  }
  k.versions[instance] = o;
  co_await index.complete(c, CLS_RGW_OP_ADD, w.version, w.meta);
  co_await v.bucket.drop_tails(c, w.replaced);
  if (!instance.empty() || w.was_olh) {
    co_await change_olh(v, c, k, instance, Change::link);
  }
}

/// DELETE without a version
Awaitable<> delete_current(Versioned& v, Client& c, Key& k)
{
  if (v.status == Versioned::off) {
    if (co_await remove_object(v, c, k, "", 0) == 0) {
      k.versions.erase("");
    }
    co_return;
  }
  const string instance = v.status == Versioned::enabled ? v.a.text(16) : string();
  if (co_await change_olh(v, c, k, instance, Change::link_marker) == 0) {
    k.versions[instance] = nullptr;
  }
}

/// DELETE of a version, or of a delete marker
Awaitable<> delete_version(Versioned& v, Client& c, Key& k, string instance, bool skip_update)
{
  auto entry = co_await v.index.get(c, k.name, instance, BIIndexType::Instance);
  if (!entry) {
    if (entry.rc == -ENOENT) {
      k.versions.erase(instance);
    }
    co_return;
  }
  if (v.a.chance(0.25)) {
    // The client lost patience and asked another gateway, which was faster
    co_await delete_version(v, v.a.client(), k, instance, skip_update);
  }
  const int r = co_await change_olh(v, c, k, instance, Change::unlink, skip_update);
  if (r == 0 && v.a.chance(0.8)) {
    // Else others will find that it is gone
    k.versions.erase(instance);
  }
}

/// Several versions at once: only the last one updates the OLH
Awaitable<> multi_delete(Versioned& v, Client& c, Key& k)
{
  Actor& a = v.a;
  vector<string> instances;
  const double some = a.pick({0.5, 1.0});
  for (auto& [instance, o] : k.versions) {
    if (a.chance(some)) {
      instances.push_back(instance);
    }
  }
  if (instances.empty()) {
    co_return;
  }
  Group g(a.r);
  for (size_t i = 0; i + 1 < instances.size(); ++i) {
    g.start(delete_version(v, c, k, instances[i], true));
  }
  co_await g.wait();
  co_await delete_version(v, c, k, instances.back(), false);
  auto s = co_await stat_head(a, c, k.olh);
  if (s && s.has(OLH_ID_TAG)) {
    co_await update_olh(v, c, k, s);
  }
}

Awaitable<> get_current(Versioned& v, Client& c, Key& k)
{
  // RGWRados::follow_olh()
  Actor& a = v.a;
  auto s = co_await stat_head(a, c, k.olh);
  if (!s || !s.has(OLH_ID_TAG)) {
    co_await get_object(v.bucket, c, k.olh);
    co_return;
  }
  if (!co_await prune_pending(v, c, k, s)) {
    co_return;
  }
  if (auto p = s.attrs.lower_bound(OLH_PENDING);
      p != s.attrs.end() && p->first.starts_with(OLH_PENDING)) {
    co_await update_olh(v, c, k, s);
  }
  if (auto info = decode_olh_info(s); info && !info->second) {
    auto p = k.versions.find(info->first);
    if (p != k.versions.end() && p->second) {
      co_await get_object(v.bucket, c, p->second);
    }
  }
}

Awaitable<> set_version_attrs(Versioned& v, Client& c, Key& k)
{
  Actor& a = v.a;
  auto p = k.versions.begin();
  std::advance(p, a.rand(0, k.versions.size() - 1));
  const auto [instance, o] = *p;
  if (!o) {
    co_return;
  }
  UpdateIndex index(v.index, cls_rgw_obj_key(k.name, instance),
                    instance.empty() ? 0 : RGW_BILOG_FLAG_VERSIONED_OP);
  auto s = co_await stat_head(a, c, o);
  if (!s || !co_await index.prepare(c, CLS_RGW_OP_ADD)) {
    co_return;
  }
  auto reply = co_await write_attrs(a, c, o, s, index.tag);
  if (!reply) {
    co_await index.cancel(c);
    co_return;
  }
  auto meta = entry_meta(a);
  meta.size = meta.accounted_size = s.size;
  meta.etag = s.attr(ETAG);
  meta.mtime = s.mtime;
  co_await index.complete(c, CLS_RGW_OP_ADD, reply.version, meta);
  if (!instance.empty()) {
    // The entry in the list of versions has a copy of this
    const BucketIndex::Fill fill = [&] (WOp& op) {
      cls_rgw_bucket_refresh_instance(op, cls_rgw_obj_key(k.name, instance));
    };
    co_await v.index.operate(c, k.name, "rgw-index-olh-maint", fill);
  }
}

/// radosgw-admin bucket check olh --fix
Awaitable<> check_olh(Versioned& v, Client& c)
{
  Actor& a = v.a;
  const auto shards = v.index.layout.current;
  for (auto& shard : shards) {
    rgw_cls_bi_list_op l;
    l.marker = "\x80" "1001_";
    l.max = 1000;
    ROp op;
    op.call("rgw", "bi_list", l);
    auto reply = co_await a.r.read(c, shard, "cls-omap-list", std::move(op));
    auto listed = reply.get<rgw_cls_bi_list_ret>(0);
    if (!listed) {
      continue;
    }
    for (auto& entry : listed->entries) {
      if (entry.type != BIIndexType::OLH) {
        break;
      }
      rgw_bucket_olh_entry olh;
      auto i = entry.data.cbegin();
      decode(olh, i);
      auto k = std::find_if(v.keys.begin(), v.keys.end(),
                            [&] (const Key& k) { return k.name == olh.key.name; });
      if (olh.exists || !olh.pending_removal || k == v.keys.end()) {
        continue;
      }
      auto s = co_await stat_head(a, c, k->olh);
      if (olh.pending_log.empty()) {
        co_await clear_olh(v, c, *k, s, olh.tag, olh.epoch);
      } else if (s) {
        co_await update_olh(v, c, *k, s);
      }
    }
  }
}

Awaitable<> versioned_step(Versioned& v, Client& c)
{
  Actor& a = v.a;
  auto& k = a.pick(v.keys);
  switch (a.rand(0, 39)) {
  case 0:
    if (v.status == Versioned::off || a.chance(0.3)) {
      v.status = v.status == Versioned::enabled ? Versioned::suspended : Versioned::enabled;
    }
    break;
  case 1: co_await multi_delete(v, c, k); break;
  case 2: co_await v.index.list(c, v.head_of, true); break;
  case 3: co_await v.index.list(c, v.head_of, a.chance(0.5), a.chance(0.1)); break;
  case 4: co_await v.index.read_log(c); break;
  case 5: co_await check_olh(v, c); break;
  case 6: {
    if (v.status != Versioned::off && a.chance(0.3)) {
      // Gateways of the past could leave another tag than the index has
      auto s = co_await stat_head(a, c, k.olh);
      if (s && s.has(OLH_ID_TAG)) {
        WOp op;
        guard_olh(a, op, s.attr(OLH_ID_TAG));
        op.setxattr(OLH_ID_TAG.c_str(), a.bl(a.text(32)));
        co_await rgw_write(a, c, k.olh, "cmpxattr-setxattr-cas", std::move(op));
      }
    }
    break;
  }
  case 7: case 8: case 9: case 10: case 11: case 12: case 13: case 14:
    co_await get_current(v, c, k);
    break;
  case 15: case 16: case 17: case 18:
    co_await delete_current(v, c, k);
    break;
  case 19: case 20: case 21:
    if (!k.versions.empty()) {
      co_await set_version_attrs(v, c, k);
    }
    break;
  case 22: case 23: case 24: case 25: case 26: case 27: case 28: case 29: case 30:
    if (!k.versions.empty()) {
      // Often the same one that somebody else is at
      auto p = k.versions.begin();
      if (a.chance(0.7)) {
        std::advance(p, a.rand(0, k.versions.size() - 1));
      }
      if (v.status != Versioned::off) {
        co_await delete_version(v, c, k, p->first, false);
      }
    }
    break;
  default:
    co_await put_version(v, c, k);
    break;
  }
}

Awaitable<> rgw_versions(Actor& a)
{
  Versioned v(a);
  co_await v.index.init(a.rand(1, 3));
  int reshards = a.chance(0.4) ? a.rand(1, 3) : 0;
  Step step = [&] (Client& c) -> Awaitable<> {
    if (reshards > 0 && a.chance(0.03)) {
      --reshards;
      co_await v.index.reshard(c);
    } else {
      co_await versioned_step(v, c);
    }
  };
  co_await crowd(a, a.rand(1, 6), a.rand(40, 200), step);
  // Nothing is to be left of a name when the last of its versions went
  v.status = std::max(v.status, Versioned::enabled);
  for (auto& k : v.keys) {
    for (auto versions = k.versions; auto& [instance, o] : versions) {
      co_await delete_version(v, a.client(), k, instance, false);
    }
  }
  auto all = v.index.all;
  all.insert(all.end(), v.bucket.all.begin(), v.bucket.all.end());
  co_await retire_all(a, all);
}

/*
 * Multipart uploads: the parts register themselves in the omap of the upload's
 * object, while somebody may complete or abort the upload.
 */

struct Upload {
  string id;
  ObjectRef meta;
  cls_rgw_obj_key entry;                ///< in the index
};

struct Uploads {
  Actor& a;
  BucketIndex index;
  Bucket bucket;
  std::shared_ptr<Upload> current;      ///< the latest, that most requests are for
  vector<std::shared_ptr<Upload>> others;       ///< of the same object
  map<string, vector<ObjectRef>> parts; ///< by manifest prefix and number
  map<string, ObjectRef> heads;         ///< by key in the index
  std::list<cls_rgw_obj_key> completed; ///< the parts of the last one
  string name;                          ///< of the object that all are for

  explicit Uploads(Actor& a) : a(a), index(a, "bucket.4"), bucket(a, 1) {
    heads[key()] = target();
    name = locator_of(key()).empty() ? key() : locator_of(key());
  }

  ObjectRef target() { return bucket.heads[0]; }
  const string& key() { return bucket.keys[0]; }
  std::shared_ptr<Upload> any() {
    return others.empty() || a.chance(0.8) ? current : a.pick(others);
  }
  void begun(std::shared_ptr<Upload> up) {
    if (current) {
      others.push_back(current);
    }
    current = std::move(up);
  }
  /// Its lock may stay for longer than the activity
  void left_behind(const std::shared_ptr<Upload>& up) {
    if (up == current) {
      others.push_back(std::exchange(current, nullptr));
    }
  }
  void removed(const std::shared_ptr<Upload>& up) {
    if (up == current) {
      current = nullptr;
    }
    std::erase(others, up);
  }
  static cls_rgw_obj_key part_key(const string& prefix, int num) {
    return cls_rgw_obj_key("_multipart_" + prefix + "." + std::to_string(num));
  }
  /// The first is made when somebody writes the part, the others are its stripes
  vector<ObjectRef>& part(const string& prefix, int num, int stripes = 1) {
    const string name = prefix + "." + std::to_string(num);
    auto& objects = parts[name];
    while (int(objects.size()) < stripes) {
      const int n = objects.size();
      objects.push_back(a.object(n ? "bucket.4__shadow_" + name + "_" + std::to_string(n)
                                 : "bucket.4__multipart_" + name));
      bucket.all.push_back(objects.back());
    }
    heads[part_key(prefix, num).name] = objects[0];
    return objects;
  }
};

/// RadosMultipartUpload::init()
Awaitable<> start_upload(Uploads& u, Client& c)
{
  Actor& a = u.a;
  auto up = std::make_shared<Upload>();
  up->id = "2~" + a.text(16);
  up->entry.name = "_multipart_" + u.name + "." + up->id + ".meta";
  up->meta = a.meta_object("bucket.4_" + up->entry.name);
  u.bucket.all.push_back(up->meta);
  u.heads[up->entry.name] = up->meta;
  UpdateIndex index(u.index, up->entry);
  if (!co_await index.prepare(c, CLS_RGW_OP_ADD)) {
    co_return;
  }
  WOp op;
  op.create(false);
  std::list<string> keep{OLH_PREFIX};
  cls_rgw_remove_obj(op, keep);
  op.write_full(a.data_of(a.rand(50, 2000)));
  for (auto& [name, value] : object_attrs(a, false)) {
    op.setxattr(name.c_str(), value);
  }
  cls_rgw_obj_store_pg_ver(op, PG_VER);
  op.setxattr(SOURCE_ZONE.c_str(), a.bl("zone"));
  auto reply = co_await rgw_write(a, c, up->meta, "rgw-head-nonatomic", std::move(op));
  if (!reply) {
    co_await index.cancel(c);
    co_return;
  }
  auto meta = entry_meta(a);
  meta.category = RGWObjCategory::MultiMeta;
  meta.size = meta.accounted_size = 0;
  co_await index.complete(c, CLS_RGW_OP_ADD, reply.version, meta);
  u.begun(up);
}

/// ~RadosWriter(): the stripes, and at the end the head, as if it were an object
Awaitable<> remove_part(Uploads& u, Client& c, string prefix, int num)
{
  const auto objects = u.part(prefix, num);
  for (size_t i = 1; i < objects.size(); ++i) {
    WOp op;
    op.remove();
    co_await rgw_write(u.a, c, objects[i], "delete", std::move(op));
  }
  HeadState s;
  UpdateIndex index(u.index, Uploads::part_key(prefix, num));
  co_await delete_head(u.a, std::move(index), c, objects[0], s);
}

/// MultipartObjectProcessor
Awaitable<> upload_part(Uploads& u, Client& c, std::shared_ptr<Upload> up, int num)
{
  Actor& a = u.a;
  const bool aligned = a.data.required_alignment || !a.data.overwrites;
  const uint64_t chunk = a.data.required_alignment ? a.data.required_alignment * a.rand(1, 16)
    : a.pick({4096ul, 65536ul, 262144ul});
  const int stripes = a.pick({1, 1, 2, 3});
  const int chunks = aligned ? 1 : a.rand(1, 3);
  const bool compressed = a.chance(0.2);
  string prefix = u.name + "." + up->id;
  vector<ObjectRef> objects;
  uint64_t size = a.chance(0.05) ? 0 : a.rand(1, chunk);
  for (bool again = false; ; again = true) {
    auto head = u.part(prefix, num)[0];
    WOp op;
    op.create(true);
    add_write_hint(op, compressed);
    op.write_full(a.data_of(stripes > 1 || chunks > 1 ? chunk : size));
    auto reply = co_await rgw_write(a, c, head, "create-writefull", std::move(op));
    if (reply) {
      break;
    }
    if (reply.rc != -EEXIST || again) {
      co_return;
    }
    // The part was uploaded before, and may be again: it gets a name of its own
    prefix = u.name + "." + a.text(32);
  }
  objects = u.part(prefix, num, stripes);
  Pipeline p(a.r);
  for (int i = 0; i < stripes; ++i) {
    for (int n = i ? 0 : 1; n < chunks; ++n) {
      const bool last = i + 1 == stripes && n + 1 == chunks;
      WOp op;
      add_write_hint(op, compressed);
      auto bl = a.data_of(last ? std::max<uint64_t>(size, 1) : chunk);
      if (n == 0) {
        op.write_full(std::move(bl));
      } else {
        op.write(n * chunk, std::move(bl));
      }
      p.add(rgw_write(a, c, objects[i], n ? "write-tail-at-offset" : "writefull-hint",
                      std::move(op)));
    }
  }
  bool ok = true;
  for (auto& reply : co_await p.wait()) {
    ok = ok && reply;
  }
  size += (chunks * stripes - 1) * chunk;
  auto attrs = object_attrs(a, compressed);
  attrs.erase(MANIFEST);        // that goes into the part info
  auto meta = entry_meta(a);
  meta.category = RGWObjCategory::MultiPart;
  meta.size = meta.accounted_size = size;
  meta.etag = attrs.at(ETAG).to_str();
  UpdateIndex index(u.index, Uploads::part_key(prefix, num));
  if (!ok || !co_await index.prepare(c, CLS_RGW_OP_ADD)) {
    co_await remove_part(u, c, prefix, num);
    co_return;
  }
  WOp head;
  for (auto& [name, value] : attrs) {
    head.setxattr(name.c_str(), value);
  }
  cls_rgw_obj_store_pg_ver(head, PG_VER);
  head.setxattr(SOURCE_ZONE.c_str(), a.bl("zone"));
  auto written = co_await rgw_write(a, c, objects[0], "rgw-mp-part-head", std::move(head), 0,
                                    meta.mtime);
  if (a.chance(0.02)) {
    co_return;                  // died: the entry stays pending
  }
  if (!written) {
    if (written.rc != -ETIMEDOUT) {
      co_await index.cancel(c);
    }
    co_await remove_part(u, c, prefix, num);
    co_return;
  }
  co_await index.complete(c, CLS_RGW_OP_ADD, written.version, meta);
  if (a.chance(0.03)) {
    co_return;                  // died: the upload does not know of it
  }
  RGWUploadPartInfo info;
  info.num = num;
  info.size = info.accounted_size = size;
  info.etag = meta.etag;
  info.modified = ceph::real_clock::now();
  info.manifest.set_trivial_rule(0, chunk * chunks);
  info.manifest.set_prefix(prefix);
  char key[32];
  snprintf(key, sizeof(key), "part.%08d", num);
  WOp op;
  op.assert_exists();
  cls_rgw_mp_upload_part_info_update(op, key, info);
  cls_version_inc(op);
  auto reply = co_await rgw_write(a, c, up->meta, "rgw-mp-part-info", std::move(op));
  if (!reply && reply.rc != -ETIMEDOUT) {
    // The upload is gone, and nobody else knows of the part
    co_await remove_part(u, c, prefix, num);
  }
}

/// RadosMultipartUpload::list_parts(), until all are known
Awaitable<std::optional<vector<RGWUploadPartInfo>>> list_parts(Uploads& u, Client& c, Upload& up)
{
  Actor& a = u.a;
  vector<RGWUploadPartInfo> parts;
  string marker = "part.00000000";
  const uint64_t page = a.pick({2, 5, 1001});
  bool sorted = true;
  for (bool more = true; more && !a.r.stopping(); ) {
    ROp op;
    op.omap_get_vals2(marker, page, nullptr, nullptr, nullptr);
    auto reply = co_await a.r.read(c, up.meta, "omap-get-vals", std::move(op));
    auto m = reply.get<map<string, bufferlist>>(0);
    if (!m) {
      co_return std::nullopt;
    }
    more = m->size() == page;
    for (auto& [key, value] : *m) {
      RGWUploadPartInfo info;
      auto p = value.cbegin();
      decode(info, p);
      if (sorted && info.num != parts.size() + 1) {
        // One is missing, or it is an old upload: read all there is
        sorted = false;
        more = true;
        parts.clear();
        marker.clear();
        break;
      }
      marker = key;
      parts.push_back(info);
    }
  }
  co_return parts;
}

/// MPRadosSerializer: the lock of an upload, that is renewed while a request works
struct UploadLock {
  rados::cls::lock::Lock lock{"RGWCompleteMultipart"};  ///< no cookie: one per gateway
  bool locked = false;
  bool done = false;            ///< with the request
  bool hangs = false;           ///< the gateway does, until the lock expired
};

/// RGW waits for half of the duration, that is minutes. So it can be at any time
/// of a request.
Awaitable<> renew_lock(Actor& a, Client& c, ObjectRef o, UploadLock& l)
{
  auto lock = l.lock;
  lock.set_must_renew(true);
  for (bool first = true; ; first = false) {
    int wait = first && l.hangs ? 2100 : a.pick({0, 5, 20, 100, 1000});
    for (; wait > 0 && !l.done; wait -= 5) {
      co_await a.r.sleep(std::chrono::milliseconds(5));
    }
    if (l.done) {
      break;
    }
    WOp op;
    op.assert_exists();
    lock.lock_exclusive(&op);
    if (!co_await rgw_write(a, c, o, "lock-exists", std::move(op))) {
      l.locked = false;
      break;
    }
  }
}

enum class UploadEnd { kept, removed, died };

/// RGWCompleteMultipart or RGWAbortMultipart, once it has the lock
Awaitable<UploadEnd> finish_locked(Uploads& u, Client& c, std::shared_ptr<Upload> up,
                                   bool complete, const UploadLock& l)
{
  Actor& a = u.a;
  auto meta_entry = std::make_unique<UpdateIndex>(u.index, up->entry);
  bool written = !complete;
  for (int tries = 0; tries < 15 && !a.r.stopping(); ++tries) {
    auto s = co_await stat_head(a, c, up->meta);
    if (!s || (!written && !l.locked)) {
      break;                    // it is not safe to write the head without the lock
    }
    auto parts = co_await list_parts(u, c, *up);
    if (!parts) {
      break;
    }
    vector<ObjectRef> tails;
    std::list<cls_rgw_obj_key> entries;
    for (auto& part : *parts) {
      auto add = [&] (const string& prefix, bool past) {
        for (auto& o : u.part(prefix, part.num)) {
          (past ? u.bucket.tails[up->id] : tails).push_back(o);
        }
        entries.push_back(Uploads::part_key(prefix, part.num));
      };
      add(part.manifest.get_prefix(), false);
      for (auto& prefix : part.past_prefixes) {
        add(prefix, true);
      }
    }
    if (!written) {
      if (parts->empty()) {
        break;                  // InvalidPart
      }
      HeadWrite w;
      w.tag = w.tail_tag = a.text(24);
      w.has_data = false;
      w.compressed = a.chance(0.2);     // as its parts are
      UpdateIndex index(u.index, cls_rgw_obj_key(u.key()));
      index.remove_objs = entries;
      u.bucket.tails[w.tail_tag] = tails;
      if (!co_await index.prepare(c, CLS_RGW_OP_ADD)) {
        break;
      }
      if (!co_await write_head(u.bucket, c, u.target(), w)) {
        if (w.rc != -ETIMEDOUT) {
          co_await index.cancel(c);
        }
        break;
      }
      u.completed = entries;
      if (a.chance(0.05)) {
        co_return UploadEnd::died;      // a listing finds the object, and removes its parts
      }
      co_await index.complete(c, CLS_RGW_OP_ADD, w.version, w.meta);
      co_await u.bucket.drop_tails(c, w.replaced);
      written = true;
      if (a.chance(0.05)) {
        co_return UploadEnd::died;
      }
    } else if (!complete) {
      auto& all = u.bucket.tails[up->id];
      all.insert(all.end(), tails.begin(), tails.end());
      meta_entry->remove_objs = entries;
    }
    // Old parts, or all of them
    co_await u.bucket.drop_tails(c, up->id);
    u.bucket.tails.erase(up->id);

    if (!co_await meta_entry->prepare(c, CLS_RGW_OP_DEL)) {
      break;
    }
    WOp op;
    std::list<string> keep{OLH_PREFIX};
    cls_rgw_remove_obj(op, keep);
    if (s.objv.ver) {
      cls_version_check(op, s.objv, VER_COND_EQ);
    }
    auto reply = co_await rgw_write(a, c, up->meta, "rgw-head-delete", std::move(op));
    if (reply || reply.rc == -ENOENT) {
      rgw_bucket_dir_entry_meta gone;
      gone.mtime = s.mtime;
      co_await meta_entry->complete(c, CLS_RGW_OP_DEL, reply.version, gone);
      co_return UploadEnd::removed;
    }
    co_await meta_entry->cancel(c);
    if (reply.rc != -ECANCELED) {
      break;
    }
    // A part came late: all of it again
    meta_entry = std::make_unique<UpdateIndex>(u.index, up->entry);
  }
  co_return UploadEnd::kept;
}

Awaitable<> finish_upload(Uploads& u, Client& c, std::shared_ptr<Upload> up, bool complete)
{
  Actor& a = u.a;
  UploadLock l;
  const int seconds = a.pick({2, 600});
  l.lock.set_duration(utime_t(seconds, 0));
  WOp take;
  take.assert_exists();
  l.lock.lock_exclusive(&take);
  auto taken = co_await rgw_write(a, c, up->meta, "lock-exists", std::move(take));
  if (!taken) {
    co_return;
  }
  l.locked = true;
  l.hangs = seconds == 2 && a.chance(0.1);
  Group renewal(a.r);
  renewal.start(renew_lock(a, c, up->meta, l));
  if (l.hangs) {
    co_await a.r.sleep(std::chrono::milliseconds(2100));
  }
  const auto end = co_await finish_locked(u, c, up, complete, l);
  l.done = true;
  co_await renewal.wait();
  if (end == UploadEnd::died) {
    u.left_behind(up);
    co_return;
  }
  if (end == UploadEnd::removed) {
    const bool next = up == u.current;
    u.removed(up);
    if (next) {
      co_await start_upload(u, c);
    }
  }
  if (complete && (end == UploadEnd::removed || !l.locked)) {
    co_return;
  }
  WOp op;
  op.assert_exists();
  l.lock.unlock(&op);
  co_await rgw_write(a, c, up->meta, "lock-exists", std::move(op));
}

Awaitable<> rgw_multipart(Actor& a)
{
  Uploads u(a);
  co_await u.index.init(a.rand(1, 2));
  co_await start_upload(u, a.client());
  const int max = a.pick({3, 8, 30});
  const BucketIndex::HeadOf head_of = [&] (const cls_rgw_obj_key& key) {
    auto p = u.heads.find(key.name);
    return p == u.heads.end() ? ObjectRef() : p->second;
  };
  Step step = [&] (Client& c) -> Awaitable<> {
    if (!u.current || a.chance(0.02)) {
      co_await start_upload(u, c);
      co_return;
    }
    const auto up = u.any();
    switch (a.rand(0, 29)) {
    case 0: case 1: co_await finish_upload(u, c, up, true); break;
    case 2: co_await finish_upload(u, c, up, false); break;
    case 3: case 4: co_await get_object(u.bucket, c, u.target()); break;
    case 5: {
      co_await u.index.list(c, head_of, false);
      if (a.chance(0.3)) {
        const auto parts = u.completed;
        for (auto& key : parts) {
          UpdateIndex index(u.index, key);
          co_await index.remove_stray(c);
        }
      }
      break;
    }
    case 6: co_await list_parts(u, c, *up); break;
    default: co_await upload_part(u, c, up, a.rand(1, max)); break;
    }
  };
  co_await crowd(a, a.rand(2, 8), a.rand(40, 200), step);
  auto all = u.index.all;
  all.insert(all.end(), u.bucket.all.begin(), u.bucket.all.end());
  co_await retire_all(a, all);
}

/*
 * Deduplication: objects with the same content end up with the same tails
 * (rgw_dedup.cc). It works next to clients that replace the objects.
 */

/// The object is what it was when it was looked at
void dedup_guard(Actor& a, WOp& op, const HeadState& s, bool hashed)
{
  op.cmpxattr(ETAG.c_str(), LIBRADOS_CMPXATTR_OP_EQ, a.bl(s.attr(ETAG)));
  const string& tag = s.has(TAIL_TAG) ? TAIL_TAG : ID_TAG;
  op.cmpxattr(tag.c_str(), LIBRADOS_CMPXATTR_OP_EQ, a.bl(s.attr(tag)));
  if (s.has(BLAKE3) && !hashed) {
    op.cmpxattr(BLAKE3.c_str(), LIBRADOS_CMPXATTR_OP_EQ, a.bl(s.attr(BLAKE3)));
  }
}

/// Background::split_head_object(): the data goes to a tail of its own
Awaitable<ObjectRef> split_head(Bucket& b, Client& c, ObjectRef o, const HeadState& s)
{
  Actor& a = b.a;
  ROp op;
  op.read(0, 0, nullptr, nullptr);
  auto data = co_await a.r.read(c, o, "read-whole", std::move(op));
  if (!data || data.outs[0].length() != s.size) {
    co_return nullptr;
  }
  auto tail = b.object("bucket.1__shadow_split." + s.attr(TAIL_TAG) + "_0");
  WOp create;
  create.create(true);
  auto made = co_await rgw_write(a, c, tail, "create-excl", std::move(create));
  if (!made) {
    co_return nullptr;
  }
  WOp write;
  write.write_full(data.outs[0]);
  auto written = co_await rgw_write(a, c, tail, "writefull", std::move(write));
  if (!written) {
    WOp rm;
    rm.remove();
    co_await rgw_write(a, c, tail, "delete", std::move(rm));
    co_return nullptr;
  }
  co_return tail;
}

/// Background::dedup_object()
Awaitable<> dedup_pair(Bucket& b, Client& c, ObjectRef source, ObjectRef target)
{
  Actor& a = b.a;
  auto s = co_await stat_head(a, c, source);
  auto t = co_await stat_head(a, c, target);
  if (!s || !t || !s.has(TAIL_TAG) || !t.has(TAIL_TAG)) {
    co_return;
  }
  const string source_tag = s.attr(TAIL_TAG), target_tag = t.attr(TAIL_TAG);
  if (source_tag == target_tag) {
    co_return;
  }
  const bool can_split = a.data.overwrites;
  const bool hashed = a.chance(0.5);
  auto tails = b.tails[source_tag];
  ObjectRef tail;
  if (can_split && s.size) {
    tail = co_await split_head(b, c, source, s);
    if (!tail) {
      co_return;
    }
    tails.push_back(tail);
  } else if (tails.empty()) {
    co_return;
  }
  auto drop_split = [&] () -> Awaitable<> {
    if (tail) {
      WOp op;
      op.remove();
      co_await rgw_write(a, c, tail, "delete", std::move(op));
    }
  };
  if (!co_await b.share_tails(c, tails, target_tag, source_tag)) {
    co_await drop_split();
    co_return;
  }
  const bufferlist manifest = a.bl(a.text(300)), manifest_hash = a.bl(a.text(8));
  if (tail || !s.has(SHARE_MANIFEST)) {
    WOp op;
    dedup_guard(a, op, s, hashed);
    op.setxattr(SHARE_MANIFEST.c_str(), manifest_hash);
    if (hashed) {
      op.setxattr(BLAKE3.c_str(), a.bl(a.text(32)));
    }
    if (tail) {
      op.setxattr(MANIFEST.c_str(), manifest);
      op.truncate(0);
    }
    auto reply = co_await rgw_write(a, c, source, "rgw-dedup-src", std::move(op), 0, s.mtime);
    if (!reply) {
      co_await b.unshare_tails(c, tails, target_tag);
      co_await drop_split();
      co_return;
    }
    b.tails[source_tag] = tails;
  }
  WOp op;
  dedup_guard(a, op, t, hashed);
  op.setxattr(SHARE_MANIFEST.c_str(), manifest_hash);
  op.setxattr(MANIFEST.c_str(), manifest);
  if (hashed) {
    op.setxattr(BLAKE3.c_str(), a.bl(a.text(32)));
  }
  if (s.has(COMPRESSION)) {
    op.setxattr(COMPRESSION.c_str(), a.bl(s.attr(COMPRESSION)));
  } else if (t.has(COMPRESSION)) {
    op.rmxattr(COMPRESSION.c_str());
  }
  if (can_split && t.size) {
    op.truncate(0);
  }
  auto reply = co_await rgw_write(a, c, target, "rgw-dedup-tgt", std::move(op), 0, t.mtime);
  if (!reply) {
    co_await b.unshare_tails(c, tails, target_tag);
    co_return;
  }
  auto old = std::exchange(b.tails[target_tag], tails);
  std::erase_if(old, [&] (const ObjectRef& o) {
    return std::find(tails.begin(), tails.end(), o) != tails.end();
  });
  co_await b.unshare_tails(c, old, target_tag);
}

Awaitable<> rgw_dedup(Actor& a)
{
  Bucket b(a, a.rand(2, 5));
  Step step = [&] (Client& c) -> Awaitable<> {
    auto o = a.pick(b.heads);
    switch (a.rand(0, 9)) {
    case 0: case 1: case 2: co_await put_object(b, c, o); break;
    case 3: case 4: co_await get_object(b, c, o); break;
    case 5: co_await delete_object(b, c, o); break;
    case 6: {
      // The hash alone, as there was nothing to share
      auto s = co_await stat_head(a, c, o);
      if (s && s.has(TAIL_TAG)) {
        WOp op;
        dedup_guard(a, op, s, true);
        op.setxattr(BLAKE3.c_str(), a.bl(a.text(32)));
        co_await rgw_write(a, c, o, "rgw-dedup-hash", std::move(op));
      }
      break;
    }
    default:
      if (auto from = a.pick(b.heads); from != o) {
        co_await dedup_pair(b, c, from, o);
        co_await get_object(b, c, o);
      }
      break;
    }
  };
  co_await crowd(a, a.rand(1, 4), a.rand(20, 80), step);
  co_await retire_all(a, b.all);
}

/*
 * Bucket logging: many gateways append records to one object until it is full or
 * old. Then it is put on a list of what is to be committed, and the gateway that
 * owns the list gives it its final name.
 */
struct Logging {
  Actor& a;
  const bool ec_bucket;         ///< the records gather in another pool then
  const bool lists;             ///< the pool for lists has omap
  Bucket bucket;
  ObjectRef name;               ///< says which object the records go to
  ObjectRef list, global_list;
  vector<ObjectRef> all;
  map<string, ObjectRef> temps;
  int number = 0;

  explicit Logging(Actor& a)
    : a(a), ec_bucket(a.data.erasure), lists(a.meta.supports_omap && a.meta.class_reads()),
      bucket(a, 0), name(a.object("bucket.5_log/")), list(a.meta_object("bucket.5_log/_list")),
      global_list(a.meta_object("bucket_logging_global_list")) {
    all = {name, list, global_list};
  }
  ObjectRef temp(const string& log) {
    auto& o = temps[log];
    if (!o) {
      const string oid = "bucket.5__shadow_" + log + "0";
      o = ec_bucket && lists ? a.meta_object(oid) : a.object(oid);
      all.push_back(o);
    }
    return o;
  }
  Awaitable<> append(Client& c);
  Awaitable<> roll(Client& c);
  Awaitable<bool> commit(Client& c, const string& log);
  Awaitable<> work(Client& c);
};

Awaitable<> Logging::append(Client& c)
{
  ROp r;
  cls_version_read(r, nullptr);
  r.read(0, 0, nullptr, nullptr);
  auto reply = co_await a.r.read(c, name, "log-name-read", std::move(r));
  if (!reply || !reply.outs[1].length()) {
    co_await roll(c);
    co_return;
  }
  auto o = temp(reply.outs[1].to_str());
  ROp pool;
  pool.getxattr("user.rgw.logging-ec-pool", nullptr, nullptr);
  auto known = co_await a.r.read(c, name, "getxattr", std::move(pool));
  if (!known) {
    WOp op;
    op.assert_exists();
    op.setxattr("user.rgw.logging-ec-pool", a.bl(ec_bucket ? "\1" : string(1, '\0')));
    co_await rgw_write(a, c, name, "guard-setxattr", std::move(op));
  }
  // Records come at any time, and nobody waits for the reply
  Pipeline p(a.r);
  const uint64_t align = o->pool.required_alignment;
  for (int i = a.rand(1, 10); i > 0; --i) {
    WOp op;
    op.append(a.data_of(align ? align * a.rand(1, 2) : a.rand(50, 3000)));
    p.add(rgw_write(a, c, o, "append", std::move(op)));
  }
  co_await p.wait();
}

Awaitable<> Logging::roll(Client& c)
{
  ROp r;
  cls_version_read(r, nullptr);
  r.read(0, 0, nullptr, nullptr);
  auto reply = co_await a.r.read(c, name, "log-name-read", std::move(r));
  auto version = reply.get<cls_version_read_ret>(0);
  const string next = "log" + std::to_string(++number) + "-" + a.text(8);
  WOp op;
  if (!version) {
    op.create(true);
    obj_version first(1, a.text(24));
    cls_version_set(op, first);
  } else {
    cls_version_check(op, version->objv, VER_COND_EQ);
    cls_version_inc(op);
  }
  op.write_full(a.bl(next));
  auto rolled = co_await rgw_write(a, c, name, "log-name-write", std::move(op));
  if (!rolled || !version) {
    co_return;                  // another gateway was faster
  }
  const string old = reply.outs[1].to_str();
  if (old.empty()) {
    co_return;                  // a wrong answer: RGW, too, stops at an empty name
  }
  if (!lists) {
    co_await commit(c, old);
    co_return;
  }
  WOp add;
  add.create(false);
  add.omap_set({{old, bufferlist()}});
  add.setxattr("temp_logging_pool", a.bl("pool"));
  co_await rgw_write(a, c, list, "rgw-bl-commit-add", std::move(add));
  WOp global;
  global.create(false);
  global.omap_set({{list->name, bufferlist()}});
  co_await rgw_write(a, c, global_list, "rgw-bl-global-add", std::move(global));
}

/// RadosBucket::commit_logging_object()
Awaitable<bool> Logging::commit(Client& c, const string& log)
{
  auto o = temp(log);
  ROp r;
  r.stat2(nullptr, nullptr, nullptr);
  r.read(0, 0, nullptr, nullptr);
  r.getxattrs(nullptr, nullptr);
  auto data = co_await a.r.read(c, o, "rgw-bl-read-temp", std::move(r));
  if (!data && data.rc != -ENOENT) {
    co_return false;
  }
  if (data && ec_bucket) {
    auto copy = bucket.object("bucket.5__shadow_" + log + "0-ec");
    WOp w;
    w.create(true);
    w.write_full(data.outs[1]);
    w.setxattr(ETAG.c_str(), a.bl(a.text(32)));
    auto written = co_await rgw_write(a, c, copy, "create-writefull-setxattrs", std::move(w));
    if (!written && written.rc != -EEXIST) {
      co_return false;
    }
    WOp rm;
    rm.remove();
    co_await rgw_write(a, c, o, "delete", std::move(rm));
  }
  auto head = bucket.object("bucket.5_log/" + log);
  HeadWrite w;
  w.tag = w.tail_tag = a.text(24);
  w.has_data = false;
  if (!co_await write_head(bucket, c, head, w)) {
    co_return false;
  }
  WOp op;
  op.assert_exists();
  op.setxattr("user.rgw.committed-logging-obj", a.bl(log));
  co_await rgw_write(a, c, name, "guard-setxattr", std::move(op));
  co_return true;
}

/// BucketLoggingManager: whoever has the lock of a list works on it
Awaitable<> Logging::work(Client& c)
{
  ROp lists_op;
  lists_op.omap_get_keys2("", 1024, nullptr, nullptr, nullptr);
  auto found = co_await a.r.read(c, global_list, "omap-get-keys", std::move(lists_op));
  auto names = found.get<std::set<string>>(0);
  if (!names || names->empty()) {
    co_return;
  }
  rados::cls::lock::Lock lock("commit_list_lock");
  lock.set_cookie(a.text(16));
  lock.set_duration(utime_t(a.pick({1, 30}), 0));
  lock.set_may_renew(true);
  WOp take;
  take.assert_exists();
  lock.lock_exclusive(&take);
  auto locked = co_await rgw_write(a, c, list, "lock-exists", std::move(take));
  if (!locked) {
    co_return;
  }
  ROp r;
  r.assert_exists();
  lock.assert_locked_exclusive(&r);
  r.omap_get_vals2("", 1024, nullptr, nullptr, nullptr);
  r.getxattr("temp_logging_pool", nullptr, nullptr);
  auto reply = co_await a.r.read(c, list, "rgw-bl-list-locked", std::move(r));
  auto entries = reply.get<map<string, bufferlist>>(2);
  std::set<string> done;
  if (entries) {
    for (auto& [log, value] : *entries) {
      if (co_await commit(c, log)) {
        done.insert(log);
      }
    }
  }
  if (!done.empty()) {
    // Even without the lock, as it is done
    WOp op;
    op.omap_rm_keys(done);
    co_await rgw_write(a, c, list, "omap-rm-keys", std::move(op));
  }
  if (a.chance(0.1)) {
    // The log bucket was deleted
    WOp op;
    lock.assert_locked_exclusive(&op);
    op.remove();
    auto removed = co_await rgw_write(a, c, list, "locked-delete", std::move(op));
    if (removed) {
      WOp rm;
      std::set<string> key{list->name};
      rm.omap_rm_keys(key);
      co_await rgw_write(a, c, global_list, "omap-rm-keys", std::move(rm));
      co_return;
    }
  }
  WOp give;
  give.assert_exists();
  lock.unlock(&give);
  co_await rgw_write(a, c, list, "lock-exists", std::move(give));
}

Awaitable<> rgw_bucket_logging(Actor& a)
{
  Logging log(a);
  Step step = [&] (Client& c) -> Awaitable<> {
    switch (a.rand(0, 19)) {
    case 0: co_await log.roll(c); break;
    case 1:
      if (log.lists) {
        co_await log.work(c);
      }
      break;
    case 2:
      if (a.chance(0.1)) {
        // The configuration changed
        WOp op;
        cls_version_inc(op);
        op.remove();
        co_await rgw_write(a, c, log.name, "log-name-delete", std::move(op));
      }
      break;
    default: co_await log.append(c); break;
    }
  };
  co_await crowd(a, a.rand(2, 8), a.rand(40, 200), step);
  auto all = log.all;
  all.insert(all.end(), log.bucket.all.begin(), log.bucket.all.end());
  co_await retire_all(a, all);
}

} // anonymous namespace

void add_rgw_actors(vector<ActorType>& types)
{
  types.push_back({"rgw-objects", 12, ActorType::nothing, rgw_objects});
  types.push_back({"rgw-versions", 6, ActorType::omap | ActorType::class_reads, rgw_versions});
  types.push_back({"rgw-multipart", 5, ActorType::omap | ActorType::class_reads, rgw_multipart});
  types.push_back({"rgw-dedup", 2, ActorType::nothing, rgw_dedup});
  types.push_back({"rgw-bucket-logging", 3, ActorType::nothing, rgw_bucket_logging});
  add_rgw_index_actors(types);
}

} // namespace client_ops
