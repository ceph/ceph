// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Model.h"

#include <charconv>
#include <sstream>

#include "common/Checksummer.h"
#include "common/errno.h"
#include "include/err.h"
#include "include/rados/rados_types.hpp"
#include "osd/ClassHandler.h"

#include "ClsHost.h"

namespace client_ops {

using std::string;
using std::vector;
using ceph::decode;
using ceph::encode;

namespace {

// Limits the OSD reads from its configuration. The values are the defaults;
// see set_osd_limits().
OsdLimits limits;

int check_offset_and_length(uint64_t offset, uint64_t length)
{
  const uint64_t max = limits.max_object_size;
  if (offset >= max || length > max || offset + length > max) {
    return -EFBIG;
  }
  return 0;
}

template <typename U, typename V>
int cmp_xattr(int op, const U& lhs, const V& rhs)
{
  switch (op) {
  case CEPH_OSD_CMPXATTR_OP_EQ:  return lhs == rhs;
  case CEPH_OSD_CMPXATTR_OP_NE:  return lhs != rhs;
  case CEPH_OSD_CMPXATTR_OP_GT:  return lhs > rhs;
  case CEPH_OSD_CMPXATTR_OP_GTE: return lhs >= rhs;
  case CEPH_OSD_CMPXATTR_OP_LT:  return lhs < rhs;
  case CEPH_OSD_CMPXATTR_OP_LTE: return lhs <= rhs;
  default: return -EINVAL;
  }
}

} // anonymous namespace

void set_osd_limits(const OsdLimits& l)
{
  limits = l;
}

const OsdLimits& get_osd_limits()
{
  return limits;
}

Exec::Exec(const World& in, const vector<OSDOp>& ops, const OpEnv& env)
  : in(in), orig_ops(ops), env(env), snapset(in.ss), trimming(in.trimming), random(env.seed)
{}

ceph::real_time Exec::clock()
{
  made_up = result.used_clock = true;
  return env.now + clock_reads++ * std::chrono::microseconds(1);
}

void Exec::random_bytes(char *buf, size_t len, bool same)
{
  made_up = used_random = true;
  for (size_t i = 0; i < len; ++i) {
    buf[i] = (random() >> 8) ^ (same ? 0 : random_mask);
  }
}

static int classify(const vector<OSDOp>& orig_ops, OpResult& result)
{
  // OpInfo::set_from_op
  for (auto& o : orig_ops) {
    if (o.op.op == CEPH_OSD_OP_CALL) {
      string cname, mname;
      auto bp = o.indata.cbegin();
      bp.copy(o.op.cls.class_len, cname);
      bp.copy(o.op.cls.method_len, mname);
      ClassHandler::ClassData *cls;
      int r = ClassHandler::get_instance().open_class(cname, &cls);
      if (r) {
        return r == -ENOENT ? -EOPNOTSUPP : r == -EPERM ? r : -EIO;
      }
      const int flags = cls->get_method_flags(mname);
      if (flags < 0) {
        return flags == -ENOENT ? -EOPNOTSUPP : flags;
      }
      result.may_read |= bool(flags & CLS_METHOD_RD);
      result.may_write |= bool(flags & CLS_METHOD_WR);
      continue;
    }
    if (o.op.op == CEPH_OSD_OP_WATCH &&
        o.op.watch.op == CEPH_OSD_WATCH_OP_PING) {
      result.may_read = true;
      continue;
    }
    result.may_write |= ceph_osd_op_mode_modify(o.op.op);
    result.may_read |= ceph_osd_op_mode_read(o.op.op);
  }
  return 0;
}

bool may_write(const vector<OSDOp>& ops)
{
  OpResult result;
  classify(ops, result);
  return result.may_write;
}

int Exec::find_object()
{
  static const Obj missing;
  bool is_head = true;
  if (env.snap == CEPH_NOSNAP || env.snap == CEPH_SNAPDIR) {
    pre = &in.head;
  } else {
    ceph_assert(!result.may_write);   // librados refuses with EROFS
    pre = in.at_snap(env.snap, &is_head);
  }
  if (!pre) {
    pre = &missing;
  }
  now = *pre;
  if (!result.may_write &&
      (!pre->exists || (env.snap != CEPH_SNAPDIR && pre->whiteout))) {
    return -ENOENT;
  }
  return 0;
}

OpResult Exec::run(uint64_t version, World *out)
{
  vector<OSDOp> ops = orig_ops;
  int r = classify(orig_ops, result);
  if (r < 0) {
    result.rc = r;
    return result;
  }
  r = find_object();
  if (r < 0) {
    result.rc = r;
    result.rvals.assign(ops.size(), 0);
    result.outs.resize(ops.size());
    return result;
  }
  if (result.may_write && !in.removed_snaps.empty()) {
    // PrimaryLogPG::filter_snapc(). An OSD that did not have the map yet makes
    // a clone for a snapshot that it then trims.
    auto& snaps = env.snapc.snaps;
    auto makes_clone = [&] {
      return in.head.visible() && !snaps.empty() && snaps[0] > in.ss.seq;
    };
    const bool before = makes_clone();
    std::erase_if(snaps, [&] (snapid_t s) { return in.removed_snaps.count(s); });
    if (before && !makes_clone()) {
      trimming.insert(env.snapc.seq);
    }
  }
  if (result.may_write && env.ordersnap && env.snapc.seq < in.ss.seq) {
    result.rc = -EOLDSNAPC;
    return result;
  }
  if (result.may_write && !env.snapc.is_valid()) {
    result.rc = -EINVAL;
    return result;
  }

  r = do_ops(ops);
  for (auto& o : ops) {
    Out one;
    one.bl = o.outdata;
    if (auto k = out_kinds.find(&o); k != out_kinds.end()) {
      one.kind = k->second;
    }
    if (auto times = joined.find(&o); times != joined.end()) {
      one.joined = std::move(times->second);
    }
    result.outs.push_back(std::move(one));
    result.rvals.push_back(o.rval);
  }
  result.rc = r;
  if (r < 0 || (!transaction && !modify)) {
    result.user_modify = false;
    return result;
  }

  if (env.returnvec) {
    for (size_t i = 0; i < ops.size(); ++i) {
      if (result.outs[i].bl.length() > limits.max_write_op_reply_len) {
        result.outs[i].bl.clear();
        result.rvals[i] = result.rc = -EOVERFLOW;
      }
    }
    if (result.rc < 0) {
      result.user_modify = false;
      return result;
    }
  } else {
    for (auto& o : result.outs) {
      o.bl.clear();
    }
    result.rc = 0;
  }

  // the content is only defined for as long as the object has a size
  make_writeable();
  if (copied || result.user_modify) {
    now.user_version = version;
    now.version_guess = false;
  }
  if (now.exists && !env.mtime.is_zero() && !copied) {
    now.mtime = env.mtime;
    now.other_mtimes.clear();
  }
  result.modified = true;
  if (out) {
    auto clones = in.clones;
    if (rollback_clone) {
      clones[snapset.clones.back()] = rollback_clone;
    }
    if (now.exists) {
      out->head = std::move(now);
      out->ss = std::move(snapset);
      out->trimming = std::move(trimming);
    } else {
      out->head = Obj();
      out->ss = SnapSet();
      out->trimming.clear();
      clones.clear();
    }
    out->clones = std::move(clones);
    out->version = std::max(in.version, version);
    out->removed_snaps = in.removed_snaps;
    out->watched = in.watched;
    out->soft = in.soft;
    out->slack = in.slack;
    out->clock = env.now + clock_reads * std::chrono::microseconds(1);
    out->ahead = in.ahead;
    out->asked = in.soft ? in.asked : decltype(in.asked)();
  }
  return result;
}

int Exec::do_ops(vector<OSDOp>& ops)
{
  int r = 0;
  ++depth;
  for (auto& osd_op : ops) {
    one_op(osd_op, r);
    osd_op.rval = r;
    if (r < 0 && (osd_op.op.flags & CEPH_OSD_OP_FLAG_FAILOK) &&
        r != -EAGAIN && r != -EINPROGRESS) {
      r = 0;
    }
    if (r < 0) {
      break;
    }
    ++processed;
  }
  --depth;
  return r;
}

void Exec::set_out(OSDOp& osd_op, bufferlist& bl, Out::Kind kind)
{
  osd_op.outdata.claim_append(bl);
  if (kind != Out::exact) {
    out_kinds[&osd_op] = kind;
  }
}

void Exec::create_if_missing()
{
  if (!now.exists) {
    if (pre->exists) {
      deleted_first = true;
    }
    now.exists = true;
    fresh = true;
    transaction = true;
  } else {
    now.whiteout = false;
  }
}

int Exec::get_xattr(const string& name, bufferlist *bl)
{
  auto p = pre->xattrs->find(name);
  if (p == pre->xattrs->end()) {
    return pre->exists ? -ENODATA : -ENOENT;
  }
  *bl = p->second->bl;
  return 0;
}

// Leaves result alone where do_osd_ops() does: a STAT after a CALL that
// returned 5 has rval 5.
void Exec::one_op(OSDOp& osd_op, int& result)
{
  ceph_osd_op& op = osd_op.op;
  auto bp = osd_op.indata.cbegin();

  switch (op.op) {
  case CEPH_OSD_OP_WATCH:
  case CEPH_OSD_OP_COPY_FROM:
  case CEPH_OSD_OP_COPY_FROM2:
    break;
  default:
    if (op.op & CEPH_OSD_OP_MODE_WR) {
      this->result.user_modify = true;
    }
  }

  if (ceph_osd_op_uses_extent(op.op) &&
      op.extent.truncate_seq == 1 && op.extent.truncate_size == (-1ULL)) {
    op.extent.truncate_size = 0;
    op.extent.truncate_seq = 0;
  }

  if (op.op == CEPH_OSD_OP_ZERO && now.exists &&
      op.extent.offset < limits.max_object_size &&
      op.extent.length >= 1 &&
      op.extent.length <= limits.max_object_size &&
      op.extent.offset + op.extent.length >= now.size) {
    if (op.extent.offset >= now.size) {
      return;
    }
    op.op = CEPH_OSD_OP_TRUNCATE;
  }

  switch (op.op) {
  case CEPH_OSD_OP_SYNC_READ:
    if (env.pool->erasure && !env.pool->ec_optimizations) {
      result = -EOPNOTSUPP;
      break;
    }
    [[fallthrough]];
  case CEPH_OSD_OP_READ:
    op_read(osd_op, result);
    break;

  case CEPH_OSD_OP_SPARSE_READ:
    op_sparse_read(osd_op, result);
    break;

  case CEPH_OSD_OP_CMPEXT:
    op_cmpext(osd_op, result);
    break;

  case CEPH_OSD_OP_CHECKSUM:
    op_checksum(osd_op, result);
    break;

  case CEPH_OSD_OP_CALL:
    op_call(osd_op, result);
    break;

  case CEPH_OSD_OP_STAT:
    if (now.visible()) {
      bufferlist bl;
      encode(now.size, bl);
      encode(now.mtime, bl);
      set_out(osd_op, bl, Out::stat);
    } else {
      result = -ENOENT;
    }
    break;

  case CEPH_OSD_OP_GETXATTR:
    {
      string name;
      bp.copy(op.xattr.name_len, name);
      bufferlist bl;
      result = get_xattr(name, &bl);
      if (result == 0) {
        set_out(osd_op, bl);
      }
    }
    break;

  case CEPH_OSD_OP_GETXATTRS:
    {
      std::map<string, bufferlist> all;
      for (auto& [k, v] : *pre->xattrs) {
        all[k] = v->bl;
      }
      result = (pre->exists || env.pool->erasure) ? 0 : -ENOENT;
      bufferlist bl;
      encode(all, bl);
      set_out(osd_op, bl);
    }
    break;

  case CEPH_OSD_OP_CMPXATTR:
    {
      string name;
      bp.copy(op.xattr.name_len, name);
      bufferlist xattr;
      result = get_xattr(name, &xattr);
      if (result < 0 && result != -EEXIST && result != -ENODATA) {
        break;
      }
      switch (op.xattr.cmp_mode) {
      case CEPH_OSD_CMPXATTR_MODE_STRING:
        {
          string val;
          bp.copy(op.xattr.value_len, val);
          result = cmp_xattr(op.xattr.cmp_op, val, xattr.to_str());
        }
        break;
      case CEPH_OSD_CMPXATTR_MODE_U64:
        {
          uint64_t val = 0, have = 0;
          decode(val, bp);
          if (xattr.length()) {
            const string s = xattr.to_str();
            if (auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), have);
                ec != std::errc()) {
              result = -EINVAL;
              return;
            }
          }
          result = cmp_xattr(op.xattr.cmp_op, val, have);
        }
        break;
      default:
        result = -EINVAL;
      }
      if (!result) {
        result = -ECANCELED;
      }
    }
    break;

  case CEPH_OSD_OP_ASSERT_VER:
    if (!op.assert_ver.ver) {
      result = -EINVAL;
    } else if (op.assert_ver.ver < now.user_version) {
      result = -ERANGE;
    } else if (op.assert_ver.ver > now.user_version) {
      result = -EOVERFLOW;
    }
    break;

  case CEPH_OSD_OP_LIST_WATCHERS:
    {
      bufferlist bl;
      obj_list_watch_response_t().encode(bl, CEPH_FEATURES_SUPPORTED_DEFAULT);
      set_out(osd_op, bl, Out::watchers);
      result = 0;
    }
    break;

  case CEPH_OSD_OP_LIST_SNAPS:
    op_list_snaps(osd_op, result);
    break;

  case CEPH_OSD_OP_SETALLOCHINT:
    result = 0;
    create_if_missing();
    transaction = true;
    break;

  case CEPH_OSD_OP_WRITE:
    op_write(osd_op, result);
    break;

  case CEPH_OSD_OP_WRITEFULL:
    if (op.extent.length != osd_op.indata.length()) {
      result = -EINVAL;
      break;
    }
    result = check_offset_and_length(0, op.extent.length);
    if (result < 0) {
      break;
    }
    create_if_missing();
    transaction = true;
    if (now.size) {
      modified_ranges.union_insert(0, now.size);
    }
    now.data.clear();
    now.data.write(0, store(osd_op.indata));
    now.size = op.extent.length;
    break;

  case CEPH_OSD_OP_WRITESAME:
    {
      result = 0;
      if (!op.writesame.length) {
        break;
      }
      if (!op.writesame.data_length ||
          op.writesame.length % op.writesame.data_length ||
          op.writesame.data_length != osd_op.indata.length()) {
        result = -EINVAL;
        break;
      }
      vector<OSDOp> write(1);
      write[0].op.op = CEPH_OSD_OP_WRITE;
      write[0].op.extent.offset = op.writesame.offset;
      write[0].op.extent.length = op.writesame.length;
      for (uint64_t n = 0; n < op.writesame.length; n += op.writesame.data_length) {
        write[0].indata.append(osd_op.indata);
      }
      result = do_ops(write);
    }
    break;

  case CEPH_OSD_OP_APPEND:
    {
      vector<OSDOp> write(1);
      write[0].op.op = CEPH_OSD_OP_WRITE;
      write[0].op.extent.offset = now.size;
      write[0].op.extent.length = op.extent.length;
      write[0].op.extent.truncate_seq = now.truncate_seq;
      write[0].indata = osd_op.indata;
      result = do_ops(write);
    }
    break;

  case CEPH_OSD_OP_TMAPUP:
    op_tmapup(osd_op, result);
    break;

  case CEPH_OSD_OP_ROLLBACK:
    op_rollback(osd_op, result);
    break;

  case CEPH_OSD_OP_ZERO:
    if (!env.pool->overwrites) {
      result = -EOPNOTSUPP;
      break;
    }
    result = check_offset_and_length(op.extent.offset, op.extent.length);
    if (result < 0) {
      break;
    }
    if (op.extent.length && now.visible()) {
      now.data.zero(op.extent.offset, op.extent.length);
      modified_ranges.union_insert(op.extent.offset, op.extent.length);
      transaction = true;
    }
    break;

  case CEPH_OSD_OP_CREATE:
    if (now.visible() && (op.flags & CEPH_OSD_OP_FLAG_EXCL)) {
      result = -EEXIST;
    } else {
      result = 0;
      create_if_missing();
      transaction = true;
    }
    break;

  case CEPH_OSD_OP_TRIMTRUNC:
    op.extent.offset = op.extent.truncate_size;
    [[fallthrough]];
  case CEPH_OSD_OP_TRUNCATE:
    op_truncate(osd_op, result);
    break;

  case CEPH_OSD_OP_DELETE:
    result = delete_head();
    break;

  case CEPH_OSD_OP_WATCH:
    // Watches are not part of the state: only existence matters here
    result = now.exists ? 0 : -ENOENT;
    if (result == 0) {
      transaction = true;
    }
    break;

  case CEPH_OSD_OP_SETXATTR:
    if (limits.max_attr_size && op.xattr.value_len > limits.max_attr_size) {
      result = -EFBIG;
      break;
    }
    if (op.xattr.name_len > limits.max_attr_name_len) {
      result = -ENAMETOOLONG;
      break;
    }
    {
      result = 0;
      create_if_missing();
      transaction = true;
      string name;
      bufferlist bl;
      bp.copy(op.xattr.name_len, name);
      bp.copy(op.xattr.value_len, bl);
      now.xattrs.write()[name] = store(std::move(bl));
    }
    break;

  case CEPH_OSD_OP_RMXATTR:
    if (!now.visible()) {
      result = -ENOENT;
      break;
    }
    {
      result = 0;
      transaction = true;
      string name;
      bp.copy(op.xattr.name_len, name);
      now.xattrs.write().erase(name);
    }
    break;

  case CEPH_OSD_OP_OMAPGETKEYS:
  case CEPH_OSD_OP_OMAPGETVALS:
  case CEPH_OSD_OP_OMAPGETHEADER:
  case CEPH_OSD_OP_OMAPGETVALSBYKEYS:
  case CEPH_OSD_OP_OMAP_CMP:
    op_omap_read(osd_op, result);
    break;

  case CEPH_OSD_OP_OMAPSETVALS:
  case CEPH_OSD_OP_OMAPSETHEADER:
  case CEPH_OSD_OP_OMAPCLEAR:
  case CEPH_OSD_OP_OMAPRMKEYS:
  case CEPH_OSD_OP_OMAPRMKEYRANGE:
    op_omap_write(osd_op, result);
    break;

  case CEPH_OSD_OP_COPY_FROM:
  case CEPH_OSD_OP_COPY_FROM2:
    op_copy_from(osd_op, result);
    break;

  default:
    undefined(string("the model has no op ") + ceph_osd_op_name(op.op));
    result = -EOPNOTSUPP;
  }
}

void Exec::op_read(OSDOp& osd_op, int& result)
{
  auto& op = osd_op.op;
  uint64_t size = now.size;
  if (now.truncate_seq < op.extent.truncate_seq &&
      op.extent.offset + op.extent.length > op.extent.truncate_size &&
      size > op.extent.truncate_size) {
    size = op.extent.truncate_size;
  }
  if (op.extent.length == 0) {
    op.extent.length = size;
  }
  if (op.extent.offset >= size) {
    op.extent.length = 0;
  } else if (op.extent.offset + op.extent.length > size) {
    op.extent.length = size - op.extent.offset;
  }
  result = 0;
  if (op.extent.length == 0) {
    return;
  }
  if (!pre->exists || op.extent.offset + op.extent.length > pre->size) {
    undefined("a read of data that the same vector wrote");
    result = pre->exists ? 0 : -ENOENT;
  }
  if (result == 0) {
    bufferlist bl = read_data(op.extent.offset, op.extent.length);
    if (depth > 1) {
      bl.rebuild();             // cls_rbd changes the header it has read in place
    } else if (in.soft) {
      joined[&osd_op] = pre->data.joined_times(op.extent.offset, op.extent.length);
    }
    set_out(osd_op, bl);
  }
}

void Exec::op_sparse_read(OSDOp& osd_op, int& result)
{
  auto& op = osd_op.op;
  uint64_t size = now.size;
  uint64_t length = op.extent.length;
  if (now.truncate_seq < op.extent.truncate_seq &&
      op.extent.offset + op.extent.length > op.extent.truncate_size &&
      size > op.extent.truncate_size) {
    size = op.extent.truncate_size;
  }
  if (op.extent.offset > size) {
    length = 0;
  } else if (op.extent.offset + length > size) {
    length = size - op.extent.offset;
  }
  if (length && (!pre->exists || op.extent.offset + length > pre->size)) {
    undefined("a sparse read of data that the same vector wrote");
  }
  std::map<uint64_t, uint64_t> extents;
  bufferlist data;
  if (length) {
    extents[op.extent.offset] = length;
    data = read_data(op.extent.offset, length);
    if (in.soft && depth == 1) {
      joined[&osd_op] = pre->data.joined_times(op.extent.offset, length);
    }
  }
  bufferlist bl;
  encode(extents, bl);
  encode(data, bl);
  set_out(osd_op, bl, Out::sparse);
  result = 0;
}

void Exec::op_checksum(OSDOp& osd_op, int& result)
{
  auto& op = osd_op.op.checksum;
  auto trim = [&] {
    return op.chunk_size > 0 && op.length % op.chunk_size != 0;
  };
  if (op.chunk_size > 0 && (op.length == 0 || trim())) {
    result = -EINVAL;
    return;
  }
  if (op.offset == 0 && op.length == 0) {
    op.length = now.size;
  } else if (op.offset >= now.size) {
    result = 0;
    return;
  } else if (op.offset + op.length > now.size) {
    op.length = now.size - op.offset;
    if (trim()) {
      result = -EINVAL;
      return;
    }
  }
  bufferlist data;
  if (op.length) {
    if (!pre->exists || op.offset + op.length > pre->size) {
      undefined("a checksum of data that the same vector wrote");
      result = pre->exists ? 0 : -ENOENT;
      return;
    }
    data = pre->data.read(op.offset, op.length);
  }
  auto sums = [&] <typename Alg> () {
    typename Alg::init_value_t init;
    auto p = osd_op.indata.cbegin();
    try {
      decode(init, p);
    } catch (ceph::buffer::error& e) {
      result = -EINVAL;
      return;
    }
    const size_t chunk = op.chunk_size ? size_t(op.chunk_size) : data.length();
    const uint32_t count = chunk ? data.length() / chunk : 0;
    bufferlist bl;
    encode(count, bl);
    if (count) {
      ceph::bufferptr values(ceph::buffer::create(sizeof(typename Alg::value_t) * count));
      values.zero();
      Checksummer::calculate<Alg>(init, chunk, 0, data.length(), data, &values);
      bl.append(values);
    }
    set_out(osd_op, bl);
    result = 0;
  };
  switch (op.type) {
  case CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH32:
    sums.operator()<Checksummer::xxhash32>();
    break;
  case CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH64:
    sums.operator()<Checksummer::xxhash64>();
    break;
  case CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C:
    sums.operator()<Checksummer::crc32c>();
    break;
  default:
    result = -EINVAL;
  }
}

void Exec::op_cmpext(OSDOp& osd_op, int& result)
{
  auto& op = osd_op.op;
  uint64_t size = now.size;
  if (now.truncate_seq < op.extent.truncate_seq &&
      op.extent.offset + op.extent.length > op.extent.truncate_size) {
    size = op.extent.truncate_size;
  }
  uint64_t length = op.extent.length;
  if (op.extent.offset >= size) {
    length = 0;
  } else if (op.extent.offset + length > size) {
    length = size - op.extent.offset;
  }
  bufferlist have;
  if (length && pre->visible()) {
    if (env.pool->erasure == false && op.extent.offset + length > pre->size) {
      undefined("a compare with data that the same vector wrote");
    }
    have = pre->data.read(op.extent.offset, length);
  }
  auto want = osd_op.indata.begin();
  auto got = have.begin();
  for (uint64_t idx = 0; !want.end(); ++idx, ++want) {
    char c = 0;
    if (!got.end()) {
      c = *got;
      ++got;
    }
    if (*want != c) {
      result = -MAX_ERRNO - idx;
      return;
    }
  }
  result = 0;
}

void Exec::op_call(OSDOp& osd_op, int& result)
{
  auto& op = osd_op.op;
  string cname, mname;
  bufferlist indata;
  auto bp = osd_op.indata.cbegin();
  try {
    bp.copy(op.cls.class_len, cname);
    bp.copy(op.cls.method_len, mname);
    bp.copy(op.cls.indata_len, indata);
  } catch (ceph::buffer::error& e) {
    result = -EINVAL;
    return;
  }
  ClassHandler::ClassData *cls;
  result = ClassHandler::get_instance().open_class(cname, &cls);
  if (result < 0) {
    return;
  }
  auto method = cls->get_method(mname);
  if (!method) {
    result = -EOPNOTSUPP;
    return;
  }
  if (method->get_flags() & CLS_METHOD_WR) {
    this->result.user_modify = true;
  }
  bufferlist outdata;
  result = call_method(*this, *method, indata, outdata);
  set_out(osd_op, outdata);
}

void Exec::op_list_snaps(OSDOp& osd_op, int& result)
{
  obj_list_snap_response_t resp;
  for (auto c : snapset.clones) {
    clone_info ci;
    ci.cloneid = c;
    auto& snaps = snapset.clone_snaps[c];
    for (auto q = snaps.rbegin(); q != snaps.rend(); ++q) {
      ci.snaps.push_back(*q);
    }
    auto& overlap = snapset.clone_overlap[c];
    for (auto r = overlap.begin(); r != overlap.end(); ++r) {
      ci.overlap.push_back({r.get_start(), r.get_len()});
    }
    ci.size = snapset.clone_size[c];
    resp.clones.push_back(ci);
  }
  if (!pre->whiteout) {
    clone_info ci;
    ci.cloneid = CEPH_NOSNAP;
    ci.size = now.size;
    resp.clones.push_back(ci);
  }
  resp.seq = snapset.seq;
  bufferlist bl;
  resp.encode(bl);
  set_out(osd_op, bl, Out::snaps);
  result = 0;
}

void Exec::op_write(OSDOp& osd_op, int& result)
{
  auto& op = osd_op.op;
  const uint32_t seq = now.truncate_seq;
  result = 0;
  if (op.extent.length != osd_op.indata.length()) {
    result = -EINVAL;
    return;
  }
  if (!env.pool->overwrites) {
    if (op.extent.offset % env.pool->required_alignment ||
        op.extent.offset != (now.exists ? now.size : 0)) {
      result = -EOPNOTSUPP;
      return;
    }
  }
  bufferlist data = osd_op.indata;
  uint64_t length = op.extent.length;
  if (seq && seq > op.extent.truncate_seq &&
      op.extent.offset + length > now.size) {
    // old write, arrived after trimtrunc
    length = op.extent.offset > now.size ? 0 : now.size - op.extent.offset;
    bufferlist cut;
    cut.substr_of(data, 0, length);
    data.swap(cut);
  }
  if (op.extent.truncate_seq > seq) {
    // write arrives before trimtrunc
    now.truncate_seq = op.extent.truncate_seq;
    now.truncate_size = op.extent.truncate_size;
    if (now.visible()) {
      transaction = true;
      now.data.truncate(op.extent.truncate_size);
      if (now.size > op.extent.truncate_size) {
        modified_ranges.union_insert(op.extent.truncate_size,
                                     now.size - op.extent.truncate_size);
      }
      now.size = op.extent.truncate_size;
    }
  }
  result = check_offset_and_length(op.extent.offset, length);
  if (result < 0) {
    return;
  }
  create_if_missing();
  if (length == 0) {
    if (op.extent.offset <= now.size) {
      transaction = true;
    } else if (!(seq && seq > op.extent.truncate_seq)) {
      transaction = true;
      now.size = op.extent.offset;
    }                           // else it is too late for this write
    return;
  }
  transaction = true;
  now.data.write(op.extent.offset, store(std::move(data)));
  touched.back().by_class = depth > 1;
  modified_ranges.union_insert(op.extent.offset, length);
  now.size = std::max<uint64_t>(now.size, op.extent.offset + length);
}

void Exec::op_truncate(OSDOp& osd_op, int& result)
{
  auto& op = osd_op.op;
  if (!env.pool->overwrites) {
    result = -EOPNOTSUPP;
    return;
  }
  result = 0;
  if (!now.visible()) {
    return;
  }
  result = check_offset_and_length(op.extent.offset, op.extent.length);
  if (result < 0) {
    return;
  }
  if (op.extent.truncate_seq) {
    if (op.extent.offset != op.extent.truncate_size) {
      undefined("a TRUNCATE with a truncate_size other than its offset");
    }
    if (op.extent.truncate_seq <= now.truncate_seq) {
      return;
    }
    now.truncate_seq = op.extent.truncate_seq;
    now.truncate_size = op.extent.truncate_size;
  }
  transaction = true;
  now.data.truncate(op.extent.offset);
  if (now.size > op.extent.offset) {
    modified_ranges.union_insert(op.extent.offset, now.size - op.extent.offset);
  }
  now.size = op.extent.offset;
}

// The data is a header and a sorted map. A command for each key that changes.
void Exec::op_tmapup(OSDOp& osd_op, int& result)
{
  if (env.pool->erasure) {
    result = -EOPNOTSUPP;
    return;
  }
  result = 0;
  auto bp = osd_op.indata.cbegin();
  if (bp.end()) {
    return;
  }
  vector<OSDOp> ops(1);
  ops[0].op.op = CEPH_OSD_OP_READ;
  result = do_ops(ops);
  bufferlist header;
  std::map<string, bufferlist> entries;
  if (ops[0].outdata.length()) {
    auto p = ops[0].outdata.cbegin();
    decode(header, p);
    decode(entries, p);
  }
  while (!bp.end()) {
    __u8 command;
    string key;
    decode(command, bp);
    decode(key, bp);
    if (command == CEPH_OSD_TMAP_SET) {
      decode(entries[key], bp);
    } else if (command != CEPH_OSD_TMAP_RM) {
      undefined("the model only has SET and RM in a TMAPUP");
    } else if (!entries.erase(key)) {
      result = -ENOENT;
      return;
    }
  }
  bufferlist data;
  encode(header, data);
  encode(entries, data);
  ops[0] = OSDOp();
  ops[0].op.op = CEPH_OSD_OP_WRITEFULL;
  ops[0].op.extent.length = data.length();
  ops[0].indata = data;
  do_ops(ops);
}

int Exec::delete_head()
{
  const bool whiteout = should_whiteout(snapset, env.snapc) || !trimming.empty();
  if (!now.exists || (now.whiteout && whiteout)) {
    return -ENOENT;
  }
  if (fresh && !whiteout) {
    // PGTransaction::remove() forgets all about the object
    if (deleted_first) {
      undefined("an object that the same vector deletes twice");
    }
    transaction = false;
    fresh = false;
  } else {
    transaction = true;
  }
  if (now.size) {
    modified_ranges.union_insert(0, now.size);
  }
  now.size = 0;
  now.data.clear();
  now.xattrs.reset();
  now.omap.reset();
  now.omap_header.reset();
  now.soft_keys.clear();
  // truncate_seq and the omap flag stay until the vector ends
  if (whiteout) {
    now.whiteout = true;
  } else {
    now.whiteout = false;
    now.exists = false;
  }
  return 0;
}

void Exec::op_rollback(OSDOp& osd_op, int& result)
{
  const snapid_t snap = uint64_t(osd_op.op.snap.snapid);
  bool is_head;
  const Obj *from = in.at_snap(snap, &is_head);
  result = 0;
  if (!from || from->whiteout) {
    delete_head();        // its ENOENT is ignored
    return;
  }
  if (is_head) {
    modify = true;
    return;
  }
  transaction = true;
  // the ranges that may differ: everything no clone since then still shares
  auto iter = snapset.clone_overlap.lower_bound(snap);
  interval_set<uint64_t> overlaps = iter->second;
  for (; iter != snapset.clone_overlap.end(); ++iter) {
    overlaps.intersection_of(iter->second);
  }
  if (now.size > 0) {
    interval_set<uint64_t> modified;
    modified.insert(0, now.size);
    overlaps.intersection_of(modified);
    modified.subtract(overlaps);
    modified_ranges.union_of(modified);
  }
  now.exists = true;
  now.whiteout = false;
  now.size = from->size;
  now.data = from->data;
  now.xattrs = from->xattrs;
  now.omap = from->omap;
  now.omap_header = from->omap_header;
  now.omap_flag = from->omap_flag;
  now.soft_keys = from->soft_keys;
}

void Exec::op_copy_from(OSDOp& osd_op, int& result)
{
  auto& op = osd_op.op;
  object_t src_name;
  object_locator_t src_oloc;
  uint32_t truncate_seq = 0;
  uint64_t truncate_size = 0;
  bool have_truncate = false;
  auto bp = osd_op.indata.cbegin();
  decode(src_name, bp);
  decode(src_oloc, bp);
  if (op.op == CEPH_OSD_OP_COPY_FROM2 &&
      (op.copy_from.flags & CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ)) {
    decode(truncate_seq, bp);
    decode(truncate_size, bp);
    have_truncate = true;
    if (truncate_seq == 1 && truncate_size == (-1ULL)) {
      truncate_seq = 0;
      truncate_size = 0;
    }
  }
  const Obj *src = env.source ?
    env.source(src_name.name, uint64_t(op.copy_from.snapid)) : nullptr;
  if (!src || !src->visible()) {
    result = -ENOENT;
    return;
  }
  if (op.copy_from.src_version && op.copy_from.src_version != src->user_version) {
    result = op.copy_from.src_version < src->user_version ? -ERANGE : -EOVERFLOW;
    return;
  }
  if (env.source_changed) {
    result = -ERANGE;
    return;
  }
  result = 0;
  transaction = true;
  copied = true;
  if (now.size) {
    modified_ranges.union_insert(0, now.size);
  }
  now.exists = true;
  now.whiteout = false;
  now.size = src->size;
  now.data = src->data;
  now.xattrs = src->xattrs;
  if (env.pool->supports_omap) {
    now.omap = src->omap;
    now.omap_header = src->omap_header;
    now.omap_flag = src->omap_flag;
    now.soft_keys = src->soft_keys;
  } else {
    now.omap.reset();
    now.omap_header.reset();
    now.omap_flag = false;
  }
  now.mtime = src->mtime;
  now.other_mtimes.clear();
  now.truncate_seq = have_truncate ? truncate_seq : src->truncate_seq;
  now.truncate_size = have_truncate ? truncate_size : src->truncate_size;
}

void Exec::op_omap_read(OSDOp& osd_op, int& result)
{
  auto& op = osd_op.op;
  auto bp = osd_op.indata.cbegin();
  bufferlist bl;

  if (op.op == CEPH_OSD_OP_OMAP_CMP && !now.visible()) {
    result = -ENOENT;
    return;
  }
  // Reads see what is on disk: nothing, when the same vector made the object
  const bool have_omap = now.omap_flag && pre->exists;
  auto get = [&] (const string& key) -> const bufferlist* {
    if (!have_omap) {
      return nullptr;
    }
    auto p = pre->omap->find(key);
    if (p == pre->omap->end()) {
      return nullptr;
    }
    return &p->second->bl;
  };

  switch (op.op) {
  case CEPH_OSD_OP_OMAPGETKEYS:
  case CEPH_OSD_OP_OMAPGETVALS:
    {
      const bool vals = op.op == CEPH_OSD_OP_OMAPGETVALS;
      string start_after, prefix;
      uint64_t max_return;
      decode(start_after, bp);
      decode(max_return, bp);
      if (vals) {
        decode(prefix, bp);
      }
      max_return = std::min(max_return, limits.max_omap_entries_per_request);
      uint32_t num = 0;
      bool truncated = false;
      if (have_omap) {
        auto p = prefix > start_after ? pre->omap->lower_bound(prefix)
                                      : pre->omap->upper_bound(start_after);
        for (; p != pre->omap->end(); ++p) {
          if (p->first.compare(0, prefix.size(), prefix) != 0) {
            break;
          }
          if (num >= max_return || bl.length() >= limits.max_omap_bytes_per_request) {
            truncated = true;
            break;
          }
          encode(p->first, bl);
          if (vals) {
            encode(p->second->bl, bl);
          }
          ++num;
        }
      }
      bufferlist all;
      encode(num, all);
      all.claim_append(bl);
      encode(truncated, all);
      set_out(osd_op, all);
    }
    break;

  case CEPH_OSD_OP_OMAPGETHEADER:
    if (have_omap && pre->omap_header) {
      bl = pre->omap_header->bl;
      set_out(osd_op, bl);
    }
    break;

  case CEPH_OSD_OP_OMAPGETVALSBYKEYS:
    {
      std::set<string> keys;
      std::map<string, bufferlist> out;
      decode(keys, bp);
      for (auto& k : keys) {
        if (auto v = get(k); v) {
          out[k] = *v;
        }
      }
      encode(out, bl);
      set_out(osd_op, bl);
    }
    break;

  case CEPH_OSD_OP_OMAP_CMP:
    {
      std::map<string, std::pair<bufferlist, int>> assertions;
      decode(assertions, bp);
      for (auto& [k, want] : assertions) {
        auto v = get(k);
        const bufferlist have = v ? *v : bufferlist();
        bool ok;
        switch (want.second) {
        case CEPH_OSD_CMPXATTR_OP_EQ: ok = have == want.first; break;
        case CEPH_OSD_CMPXATTR_OP_LT: ok = have < want.first; break;
        case CEPH_OSD_CMPXATTR_OP_GT: ok = have > want.first; break;
        default: result = -EINVAL; return;
        }
        if (!ok) {
          result = -ECANCELED;
          return;
        }
      }
    }
    break;
  }
}

void Exec::op_omap_write(OSDOp& osd_op, int& result)
{
  auto& op = osd_op.op;
  auto bp = osd_op.indata.cbegin();
  if (!env.pool->supports_omap) {
    result = -EOPNOTSUPP;
    return;
  }
  result = 0;
  switch (op.op) {
  case CEPH_OSD_OP_OMAPSETVALS:
    {
      create_if_missing();
      transaction = true;
      std::map<string, bufferlist> vals;
      decode(vals, bp);
      auto& omap = now.omap.write();
      for (auto& [k, v] : vals) {
        auto value = make_value(std::move(v));
        touched.push_back({k, value});
        omap[k] = value;
        now.soft_keys.erase(k);         // see run_model()
      }
      now.omap_flag = true;
    }
    return;
  case CEPH_OSD_OP_OMAPSETHEADER:
    create_if_missing();
    transaction = true;
    now.omap_header = store(osd_op.indata);
    now.omap_flag = true;
    return;
  }

  if (!now.visible()) {
    result = -ENOENT;
    return;
  }
  auto erase = [this] (auto begin, auto end) {
    auto& omap = now.omap.write();
    for (auto p = begin; p != end; ++p) {
      now.soft_keys.erase(p->first);
    }
    omap.erase(begin, end);
  };
  switch (op.op) {
  case CEPH_OSD_OP_OMAPCLEAR:
    if (now.omap_flag) {
      now.omap.reset();
      now.omap_header.reset();
      now.omap_flag = false;
      now.soft_keys.clear();
      transaction = true;
    }
    break;
  case CEPH_OSD_OP_OMAPRMKEYS:
    {
      std::set<string> keys;
      decode(keys, bp);
      auto& omap = now.omap.write();
      for (auto& k : keys) {
        omap.erase(k);
        now.soft_keys.erase(k);
      }
      transaction = true;
    }
    break;
  case CEPH_OSD_OP_OMAPRMKEYRANGE:
    {
      string begin, end;
      decode(begin, bp);
      decode(end, bp);
      auto& omap = now.omap.write();
      if (begin < end) {
        erase(omap.lower_bound(begin), omap.lower_bound(end));
      }
      transaction = true;
    }
    break;
  }
}

void Exec::make_writeable()
{
  auto& snapc = env.snapc;
  if (in.head.visible() && !snapc.snaps.empty() &&
      snapc.snaps[0] > snapset.seq) {
    const snapid_t coid = snapc.seq;
    vector<snapid_t> snaps;
    for (auto s : snapc.snaps) {
      if (s <= snapset.seq) {
        break;
      }
      snaps.push_back(s);
    }
    rollback_clone = std::make_shared<Obj>(in.head);
    snapset.clones.push_back(coid);
    snapset.clone_size[coid] = in.head.size;
    snapset.clone_snaps[coid] = snaps;
    snapset.clone_overlap[coid];
    if (in.head.size) {
      snapset.clone_overlap[coid].insert(0, in.head.size);
    }
  }
  if (!snapset.clones.empty()) {
    auto& newest = snapset.clone_overlap.rbegin()->second;
    modified_ranges.intersection_of(newest);
    newest.subtract(modified_ranges);
  }
  if (snapc.seq > snapset.seq) {
    snapset.seq = snapc.seq;
  }
}

int Exec::get_snapset_seq(uint64_t *seq) const
{
  if (!now.exists || (now.whiteout && in.ss.clones.empty() && in.trimming.empty())) {
    return -ENOENT;
  }
  *seq = in.ss.seq;
  return 0;
}

const object_info_t& Exec::get_object_info()
{
  if (!oi) {
    oi = std::make_unique<object_info_t>(
      hobject_t(object_t(env.oid), "", CEPH_NOSNAP, 0, env.pool->id, ""));
    oi->size = pre->size;
    oi->user_version = pre->user_version;
    oi->mtime = pre->mtime;
  }
  return *oi;
}

OpResult run_model(const World& in, const vector<OSDOp>& ops,
                   const OpEnv& env, uint64_t version, World *out)
{
  Exec first(in, ops, env);
  auto result = first.run(version, out);
  if (!first.has_made_up() && !in.soft) {
    return result;
  }
  // A moment later, unless just then something expires
  std::unique_ptr<Exec> second;
  OpResult other;
  for (auto later : {other_clock, -other_clock}) {
    OpEnv other_env = env;
    other_env.now += later;
    // 0 is no guess if the real one cannot be higher
    std::optional<uint64_t> guess;
    if (env.cls_version || env.slack.above) {
      guess = env.cls_version;
      other_env.cls_version = other_version(*guess);
    }
    auto run = std::make_unique<Exec>(in.other(), ops, other_env);
    run->other_run(guess);
    auto r = run->run(version, nullptr);
    if (r.rc != result.rc || r.rvals != result.rvals || r.modified != result.modified ||
        first.touched.size() != run->touched.size()) {
      continue;
    }
    // What has expired is perhaps only missing in a list
    auto out_size = [] (auto& o) { return o.bl.length(); };
    auto value_size = [] (auto& t) { return t.value->bl.length(); };
    const bool same_sizes = !result.used_clock ||
      (std::ranges::equal(result.outs, r.outs, {}, out_size, out_size) &&
       std::ranges::equal(first.touched, run->touched, {}, value_size, value_size));
    if (same_sizes || !second) {
      second = std::move(run);
      other = std::move(r);
    }
    if (same_sizes) {
      break;
    }
  }
  if (!second) {
    return result;
  }
  for (size_t i = 0; i < result.outs.size(); ++i) {
    if (!result.outs[i].bl.contents_equal(other.outs[i].bl)) {
      result.outs[i].other = other.outs[i].bl;
    }
  }
  if (!result.modified || !out) {
    return result;
  }
  auto& head = out->head;
  for (size_t i = 0; i < first.touched.size(); ++i) {
    auto& [key, value, by_class] = first.touched[i];
    auto& [other_key, other_value, other_by_class] = second->touched[i];
    if (!value->bl.contents_equal(other_value->bl)) {
      value->other = other_value->bl;
      out->soft = true;
    }
    if (i && by_class && first.touched[i - 1].by_class) {
      mark_cut_time(*first.touched[i - 1].value, *value);
    }
    if (auto p = head.omap->find(key);
        !key.empty() && p != head.omap->end() && p->second == value) {
      if (key != other_key) {
        head.soft_keys[key] = other_key;
        result.random_name |= first.has_random();
        out->soft = true;
      } else {
        head.soft_keys.erase(key);
      }
    }
  }
  if (out->soft) {
    out->slack.widen(env.slack);
  }
  return result;
}

string show_difference(const bufferlist& model, const bufferlist& real, size_t at)
{
  std::ostringstream ss;
  // All of it if it is short: a lock, a header, an entry of an index
  const bool all = std::max(real.length(), model.length()) <= 1024;
  auto show = [at, all] (const bufferlist& bl) {
    const unsigned from = !all && at > 16 ? at - 16 : 0;
    bufferlist part;
    if (bl.length() > from) {
      part.substr_of(bl, from, std::min(all ? 1024u : 48u, bl.length() - from));
    }
    std::ostringstream h;
    part.hexdump(h);
    return h.str();
  };
  ss << "length " << real.length() << ", expected " << model.length();
  if (at < std::max(real.length(), model.length())) {
    ss << "; first difference at " << at;
  } else {
    ss << "; no byte differs, but it does not fit what the model made up";
  }
  ss << "\nread:\n" << show(real) << "\nexpected:\n" << show(model);
  return ss.str();
}

namespace {

string compare_sparse(const Out& model, const bufferlist& real,
                      const Slack& slack, Learned& learned)
{
  // expand both to plain bytes; what the extents leave out must be zero
  std::map<uint64_t, uint64_t> extents, real_extents;
  bufferlist data, real_data;
  auto p = model.bl.cbegin();
  decode(extents, p);
  decode(data, p);
  std::optional<bufferlist> other;
  if (model.other) {
    std::map<uint64_t, uint64_t> same_extents;
    p = model.other->cbegin();
    decode(same_extents, p);
    decode(other.emplace(), p);
  }
  auto q = real.cbegin();
  try {
    decode(real_extents, q);
    decode(real_data, q);
  } catch (ceph::buffer::error& e) {
    return string("cannot decode a sparse read: ") + e.what();
  }
  const uint64_t start = extents.empty() ? 0 : extents.begin()->first;
  const uint64_t end = start + data.length();
  bufferlist expanded;
  uint64_t pos = start;
  uint64_t used = 0;
  for (auto [off, len] : real_extents) {
    if (!len) {
      continue;
    }
    if (off < pos || off + len > end || used + len > real_data.length()) {
      std::ostringstream ss;
      ss << "extent " << off << "~" << len << " is outside " << start << "~"
         << data.length() << " or out of order";
      return ss.str();
    }
    expanded.append_zero(off - pos);
    bufferlist part;
    part.substr_of(real_data, used, len);
    expanded.claim_append(part);
    used += len;
    pos = off + len;
  }
  if (used != real_data.length()) {
    return "a sparse read returned more data than its extents cover";
  }
  expanded.append_zero(end - pos);
  size_t where;
  if (same(data, other, expanded, slack, learned, &where, model.joined)) {
    return {};
  }
  return show_difference(data, expanded, where);
}

string compare_snaps(const Out& model, const bufferlist& real, const World& state)
{
  obj_list_snap_response_t want, got;
  auto p = model.bl.cbegin();
  want.decode(p);
  auto q = real.cbegin();
  try {
    got.decode(q);
  } catch (ceph::buffer::error& e) {
    return string("cannot decode list_snaps: ") + e.what();
  }
  // Clones that wait to be trimmed may still be there
  std::set<snapid_t> before_trimmed;
  if (!state.removed_snaps.empty()) {
    snapid_t last = 0;
    for (auto c = got.clones.begin(); c != got.clones.end(); ) {
      if (c->cloneid != CEPH_NOSNAP) {
        std::erase_if(c->snaps, [&] (snapid_t s) {
          return state.removed_snaps.count(s);
        });
        if (c->snaps.empty()) {
          before_trimmed.insert(last);
          c = got.clones.erase(c);
          continue;
        }
      }
      last = c->cloneid;
      ++c;
    }
  }
  std::ostringstream ss;
  if (want.seq != got.seq || want.clones.size() != got.clones.size()) {
    auto show = [&ss] (const obj_list_snap_response_t& l) {
      ss << "seq " << l.seq << " {";
      for (auto& c : l.clones) {
        ss << " " << c.cloneid << "=" << c.snaps << "/" << c.size;
      }
      ss << " }";
    };
    ss << "snapset ";
    show(got);
    ss << ", expected ";
    show(want);
    ss << ", deleted snaps " << state.removed_snaps;
    return ss.str();
  }
  for (size_t i = 0; i < want.clones.size(); ++i) {
    auto& w = want.clones[i];
    auto& g = got.clones[i];
    if (w.cloneid != g.cloneid || w.snaps != g.snaps || w.size != g.size) {
      ss << "clone " << g.cloneid << " snaps " << g.snaps << " size " << g.size
         << ", expected " << w.cloneid << " " << w.snaps << " " << w.size;
      return ss.str();
    }
    if (w.overlap == g.overlap || g.cloneid == CEPH_NOSNAP ||
        before_trimmed.count(g.cloneid)) {
      continue;
    }
    // What a client may rely on: a range reported as shared with the next
    // newer clone (or the head) is identical there.
    auto older = state.clones.find(g.cloneid);
    auto newer = state.clones.upper_bound(g.cloneid);
    const Obj& next = newer == state.clones.end() ? state.head : *newer->second;
    for (auto [off, len] : g.overlap) {
      if (older == state.clones.end() || off + len > older->second->size ||
          !older->second->data.read(off, len).contents_equal(
            next.data.read(off, len))) {
        ss << "clone " << g.cloneid << " reports " << off << "~" << len
           << " as shared, but the content differs";
        return ss.str();
      }
    }
  }
  return {};
}

} // anonymous namespace

string compare_out(const Out& model, const bufferlist& real,
                   const World& state, const OpEnv& env, Learned& learned)
{
  Slack slack = env.slack;
  slack.widen(state.slack);
  switch (model.kind) {
  case Out::watchers:
    return {};
  case Out::sparse:
    return compare_sparse(model, real, slack, learned);
  case Out::snaps:
    return compare_snaps(model, real, state);
  case Out::stat:
    if (state.watched && model.bl.length() == real.length()) {
      bufferlist want, got;
      want.substr_of(model.bl, 0, sizeof(uint64_t));
      got.substr_of(real, 0, sizeof(uint64_t));
      if (want.contents_equal(got)) {
        return {};
      }
    }
    break;
  case Out::exact:
    break;
  }
  size_t where;
  if (same(model.bl, model.other, real, slack, learned, &where, model.joined)) {
    return {};
  }
  return show_difference(model.bl, real, where);
}

} // namespace client_ops
