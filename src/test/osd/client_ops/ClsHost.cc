// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ClsHost.h"

#include <cstdarg>
#include <dlfcn.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include "common/ceph_context.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/strtol.h"
#include "global/global_context.h"
#include "include/rados/rados_types.hpp"
#include "include/uuid.h"
#include "objclass/objclass.h"

#include "Model.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_objclass

using client_ops::Exec;
using ceph::decode;
using ceph::encode;
using std::map;
using std::set;
using std::string;
using std::vector;

// While a class method runs, its clock and its random numbers are those of the
// op it is part of. The methods call ceph::real_clock::now() inline, so both are
// replaced where all of them get them from.
namespace {
thread_local Exec *running = nullptr;

/// Not for a class method: the log, for one, asks for the time as well
struct NotRunning {
  Exec *const saved = std::exchange(running, nullptr);
  ~NotRunning() { running = saved; }
};
}

extern "C" int clock_gettime(clockid_t id, struct timespec *tp) noexcept
{
  if (running && (id == CLOCK_REALTIME || id == CLOCK_REALTIME_COARSE)) {
    *tp = ceph::real_clock::to_timespec(running->clock());
    return 0;
  }
  using fn_t = int (*)(clockid_t, struct timespec*);
  static const fn_t real = reinterpret_cast<fn_t>(dlsym(RTLD_NEXT, "clock_gettime"));
  return real ? real(id, tp) : syscall(SYS_clock_gettime, id, tp);
}

extern "C" int getentropy(void *buf, size_t len)
{
  if (running) {
    running->random_bytes(static_cast<char*>(buf), len);
    return 0;
  }
  using fn_t = int (*)(void*, size_t);
  static const fn_t real = reinterpret_cast<fn_t>(dlsym(RTLD_NEXT, "getentropy"));
  if (real) {
    return real(buf, len);
  }
  errno = ENOSYS;
  return -1;
}

void uuid_d::generate_random()
{
  if (!running) {
    using fn_t = void (*)(uuid_d*);
    static const fn_t real =
      reinterpret_cast<fn_t>(dlsym(RTLD_NEXT, "_ZN6uuid_d15generate_randomEv"));
    ceph_assert(real);
    real(this);
    return;
  }
  // They name omap keys, so both runs of the model must sort them alike
  char b[16];
  running->random_bytes(b, 8, true);
  running->random_bytes(b + 8, 8);
  b[6] = (b[6] & 0x0f) | 0x40;          // that it is a random one
  b[8] = (b[8] & 0x3f) | 0x80;
  memcpy(&uuid, b, sizeof(b));
}

namespace client_ops {

const std::vector<std::pair<const char*, uint64_t OsdLimits::*>> OsdLimits::options = {
  {"osd_max_object_size", &OsdLimits::max_object_size},
  {"osd_max_attr_size", &OsdLimits::max_attr_size},
  {"osd_max_attr_name_len", &OsdLimits::max_attr_name_len},
  {"osd_max_omap_entries_per_request", &OsdLimits::max_omap_entries_per_request},
  {"osd_max_omap_bytes_per_request", &OsdLimits::max_omap_bytes_per_request},
  {"osd_max_write_op_reply_len", &OsdLimits::max_write_op_reply_len},
};

int init_classes(const string& class_dir)
{
  auto& conf = g_ceph_context->_conf;
  string dir = class_dir;
  if (dir.empty()) {
    conf.get_val_from_conf_file({"osd", "global"}, "osd_class_dir", dir, true);
  }
  if (!dir.empty()) {
    conf.set_val_or_die("osd_class_dir", dir);
  }
  conf.set_val_or_die("osd_class_load_list", "*");
  conf.set_val_or_die("osd_class_default_list", "*");
  conf.apply_changes(nullptr);

  OsdLimits limits = get_osd_limits();
  for (auto& [name, value] : OsdLimits::options) {
    string s;
    if (conf.get_val_from_conf_file({"osd", "global"}, name, s, true) == 0) {
      limits.*value = strict_iecstrtoll(s, &s);
    }
  }
  set_osd_limits(limits);

  ClassHandler::ClassData *cls;
  return ClassHandler::get_instance().open_class("lock", &cls);
}

int call_method(Exec& exec, ClassHandler::ClassMethod& method,
                bufferlist& in, bufferlist& out)
{
  Exec *e = &exec;
  const auto saved = std::exchange(running, &exec);
  const int r = method.exec(static_cast<cls_method_context_t>(&e), in, out);
  running = saved;
  return r;
}

} // namespace client_ops

namespace {

Exec& exec_of(cls_method_context_t hctx)
{
  return **static_cast<Exec**>(hctx);
}

/// Run one op as part of the vector; returns its result
int one(cls_method_context_t hctx, OSDOp& op)
{
  vector<OSDOp> ops(1);
  ops[0] = op;
  const int r = exec_of(hctx).do_ops(ops);
  op = std::move(ops[0]);
  return r;
}

OSDOp extent_op(int code, uint64_t ofs, uint64_t len, uint32_t flags = 0)
{
  OSDOp op;
  op.op.op = code;
  op.op.extent.offset = ofs;
  op.op.extent.length = len;
  op.op.flags = flags;
  return op;
}

OSDOp simple_op(int code)
{
  OSDOp op;
  op.op.op = code;
  return op;
}

OSDOp xattr_op(int code, const char *name, const bufferlist *value = nullptr)
{
  OSDOp op;
  op.op.op = code;
  op.op.xattr.name_len = strlen(name);
  op.indata.append(name, op.op.xattr.name_len);
  if (value) {
    op.op.xattr.value_len = value->length();
    op.indata.append(*value);
  }
  return op;
}

template <typename... T>
int decode_out(const OSDOp& op, T&... t)
{
  auto iter = op.outdata.cbegin();
  try {
    (decode(t, iter), ...);
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }
  return 0;
}

int to_c_buffer(const bufferlist& bl, char **outdata, int *outdatalen)
{
  *outdata = static_cast<char*>(malloc(bl.length()));
  if (!*outdata) {
    return -ENOMEM;
  }
  bl.begin().copy(bl.length(), *outdata);
  *outdatalen = bl.length();
  return 0;
}

} // anonymous namespace

// The C interface

int cls_call(cls_method_context_t hctx, const char *cls, const char *method,
             char *indata, int datalen, char **outdata, int *outdatalen)
{
  OSDOp op;
  op.op.op = CEPH_OSD_OP_CALL;
  op.op.cls.class_len = strlen(cls);
  op.op.cls.method_len = strlen(method);
  op.op.cls.indata_len = datalen;
  op.indata.append(cls, op.op.cls.class_len);
  op.indata.append(method, op.op.cls.method_len);
  op.indata.append(indata, datalen);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  return to_c_buffer(op.outdata, outdata, outdatalen);
}

int cls_getxattr(cls_method_context_t hctx, const char *name,
                 char **outdata, int *outdatalen)
{
  OSDOp op = xattr_op(CEPH_OSD_OP_GETXATTR, name);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  return to_c_buffer(op.outdata, outdata, outdatalen);
}

int cls_setxattr(cls_method_context_t hctx, const char *name,
                 const char *value, int val_len)
{
  bufferlist bl;
  bl.append(value, val_len);
  OSDOp op = xattr_op(CEPH_OSD_OP_SETXATTR, name, &bl);
  return one(hctx, op);
}

int cls_read(cls_method_context_t hctx, int ofs, int len,
             char **outdata, int *outdatalen)
{
  OSDOp op = extent_op(CEPH_OSD_OP_SYNC_READ, ofs, len);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  if (int r = to_c_buffer(op.outdata, outdata, outdatalen); r < 0) {
    return r;
  }
  return *outdatalen;
}

int cls_get_request_origin(cls_method_context_t hctx, entity_inst_t *origin)
{
  *origin = exec_of(hctx).get_env().client;
  return 0;
}

// The C++ interface: object and data

int cls_cxx_create(cls_method_context_t hctx, bool exclusive)
{
  OSDOp op = simple_op(CEPH_OSD_OP_CREATE);
  op.op.flags = exclusive ? CEPH_OSD_OP_FLAG_EXCL : 0;
  return one(hctx, op);
}

int cls_cxx_remove(cls_method_context_t hctx)
{
  OSDOp op = simple_op(CEPH_OSD_OP_DELETE);
  return one(hctx, op);
}

int cls_cxx_stat2(cls_method_context_t hctx, uint64_t *size, ceph::real_time *mtime)
{
  OSDOp op = simple_op(CEPH_OSD_OP_STAT);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  uint64_t s;
  ceph::real_time t;
  if (int r = decode_out(op, s, t); r < 0) {
    return r;
  }
  if (size) {
    *size = s;
  }
  if (mtime) {
    *mtime = t;
  }
  return 0;
}

int cls_cxx_stat(cls_method_context_t hctx, uint64_t *size, time_t *mtime)
{
  ceph::real_time t;
  const int r = cls_cxx_stat2(hctx, size, &t);
  if (r == 0 && mtime) {
    *mtime = ceph::real_clock::to_time_t(t);
  }
  return r;
}

int cls_cxx_read2(cls_method_context_t hctx, int ofs, int len,
                  bufferlist *outbl, uint32_t op_flags)
{
  OSDOp op = extent_op(CEPH_OSD_OP_SYNC_READ, ofs, len, op_flags);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  *outbl = std::move(op.outdata);
  return outbl->length();
}

int cls_cxx_write2(cls_method_context_t hctx, int ofs, int len,
                   bufferlist *inbl, uint32_t op_flags)
{
  OSDOp op = extent_op(CEPH_OSD_OP_WRITE, ofs, len, op_flags);
  op.indata = *inbl;
  return one(hctx, op);
}

int cls_cxx_write_full(cls_method_context_t hctx, bufferlist *inbl)
{
  OSDOp op = extent_op(CEPH_OSD_OP_WRITEFULL, 0, inbl->length());
  op.indata = *inbl;
  return one(hctx, op);
}

int cls_cxx_replace(cls_method_context_t hctx, int ofs, int len, bufferlist *inbl)
{
  vector<OSDOp> ops(2);
  ops[0] = extent_op(CEPH_OSD_OP_TRUNCATE, 0, 0);
  ops[1] = extent_op(CEPH_OSD_OP_WRITE, ofs, len);
  ops[1].indata = *inbl;
  return exec_of(hctx).do_ops(ops);
}

int cls_cxx_truncate(cls_method_context_t hctx, int ofs)
{
  OSDOp op = extent_op(CEPH_OSD_OP_TRUNCATE, ofs, 0);
  return one(hctx, op);
}

int cls_cxx_write_zero(cls_method_context_t hctx, int ofs, int len)
{
  OSDOp op = extent_op(CEPH_OSD_OP_ZERO, ofs, len);
  return one(hctx, op);
}

int cls_cxx_snap_revert(cls_method_context_t hctx, snapid_t snapid)
{
  OSDOp op = simple_op(CEPH_OSD_OP_ROLLBACK);
  op.op.snap.snapid = snapid;
  return one(hctx, op);
}

int cls_cxx_chunk_write_and_set(cls_method_context_t hctx, int ofs, int len,
                                bufferlist *write_inbl, uint32_t op_flags,
                                bufferlist *set_inbl, int set_len)
{
  const string cname = "cas";
  const string method = "chunk_set";
  vector<OSDOp> ops(2);
  ops[0] = extent_op(CEPH_OSD_OP_WRITE, ofs, len, op_flags);
  ops[0].indata = *write_inbl;
  ops[1].op.op = CEPH_OSD_OP_CALL;
  ops[1].op.cls.class_len = cname.size();
  ops[1].op.cls.method_len = method.size();
  ops[1].op.cls.indata_len = set_len;
  ops[1].indata.append(cname);
  ops[1].indata.append(method);
  ops[1].indata.append(*set_inbl);
  return exec_of(hctx).do_ops(ops);
}

// xattrs

int cls_cxx_getxattr(cls_method_context_t hctx, const char *name, bufferlist *outbl)
{
  OSDOp op = xattr_op(CEPH_OSD_OP_GETXATTR, name);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  *outbl = std::move(op.outdata);
  return outbl->length();
}

int cls_cxx_getxattrs(cls_method_context_t hctx, map<string, bufferlist> *attrset)
{
  OSDOp op = simple_op(CEPH_OSD_OP_GETXATTRS);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  return decode_out(op, *attrset);
}

int cls_cxx_setxattr(cls_method_context_t hctx, const char *name, bufferlist *inbl)
{
  OSDOp op = xattr_op(CEPH_OSD_OP_SETXATTR, name, inbl);
  return one(hctx, op);
}

// omap

int cls_cxx_map_get_vals(cls_method_context_t hctx, const string& start_after,
                         const string& filter_prefix, uint64_t max_to_get,
                         map<string, bufferlist> *vals, bool *more)
{
  OSDOp op = simple_op(CEPH_OSD_OP_OMAPGETVALS);
  encode(start_after, op.indata);
  encode(max_to_get, op.indata);
  encode(filter_prefix, op.indata);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  if (int r = decode_out(op, *vals, *more); r < 0) {
    return r;
  }
  return vals->size();
}

int cls_cxx_map_get_all_vals(cls_method_context_t hctx,
                             map<string, bufferlist> *vals, bool *more)
{
  return cls_cxx_map_get_vals(hctx, string(), string(), uint64_t(-1), vals, more);
}

int cls_cxx_map_get_keys(cls_method_context_t hctx, const string& start_after,
                         uint64_t max_to_get, set<string> *keys, bool *more)
{
  OSDOp op = simple_op(CEPH_OSD_OP_OMAPGETKEYS);
  encode(start_after, op.indata);
  encode(max_to_get, op.indata);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  if (int r = decode_out(op, *keys, *more); r < 0) {
    return r;
  }
  return keys->size();
}

int cls_cxx_map_read_header(cls_method_context_t hctx, bufferlist *outbl)
{
  OSDOp op = simple_op(CEPH_OSD_OP_OMAPGETHEADER);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  *outbl = std::move(op.outdata);
  return 0;
}

int cls_cxx_map_get_vals_by_keys(cls_method_context_t hctx, const set<string>& keys,
                                 map<string, bufferlist> *vals)
{
  OSDOp op = simple_op(CEPH_OSD_OP_OMAPGETVALSBYKEYS);
  encode(keys, op.indata);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  return decode_out(op, *vals);
}

int cls_cxx_map_get_val(cls_method_context_t hctx, const string& key, bufferlist *outbl)
{
  map<string, bufferlist> m;
  if (int r = cls_cxx_map_get_vals_by_keys(hctx, {key}, &m); r < 0) {
    return r;
  }
  if (m.empty()) {
    return -ENOENT;
  }
  *outbl = m.begin()->second;
  return 0;
}

int cls_cxx_map_set_vals(cls_method_context_t hctx, const map<string, bufferlist> *vals)
{
  OSDOp op = simple_op(CEPH_OSD_OP_OMAPSETVALS);
  encode(*vals, op.indata);
  return one(hctx, op);
}

int cls_cxx_map_set_val(cls_method_context_t hctx, const string& key, bufferlist *inbl)
{
  map<string, bufferlist> m;
  m[key] = *inbl;
  return cls_cxx_map_set_vals(hctx, &m);
}

int cls_cxx_map_clear(cls_method_context_t hctx)
{
  OSDOp op = simple_op(CEPH_OSD_OP_OMAPCLEAR);
  return one(hctx, op);
}

int cls_cxx_map_write_header(cls_method_context_t hctx, bufferlist *inbl)
{
  OSDOp op = simple_op(CEPH_OSD_OP_OMAPSETHEADER);
  op.indata = std::move(*inbl);
  return one(hctx, op);
}

int cls_cxx_map_remove_range(cls_method_context_t hctx, const string& key_begin,
                             const string& key_end)
{
  OSDOp op = simple_op(CEPH_OSD_OP_OMAPRMKEYRANGE);
  encode(key_begin, op.indata);
  encode(key_end, op.indata);
  return one(hctx, op);
}

int cls_cxx_map_remove_key(cls_method_context_t hctx, const string& key)
{
  OSDOp op = simple_op(CEPH_OSD_OP_OMAPRMKEYS);
  encode(set<string>{key}, op.indata);
  return one(hctx, op);
}

// The rest

int cls_cxx_list_watchers(cls_method_context_t hctx, obj_list_watch_response_t *watchers)
{
  // The model does not know who watches: shapes keep watches off the objects
  // whose methods ask.
  OSDOp op = simple_op(CEPH_OSD_OP_LIST_WATCHERS);
  if (int r = one(hctx, op); r < 0) {
    return r;
  }
  return decode_out(op, *watchers);
}

uint64_t cls_current_version(cls_method_context_t hctx)
{
  return exec_of(hctx).current_version();
}

int cls_current_subop_num(cls_method_context_t hctx)
{
  return exec_of(hctx).current_subop_num();
}

/// The one in class_api.cc: see CMakeLists.txt
void cls_cxx_subop_version_of_osd(cls_method_context_t hctx, string *s);

void cls_cxx_subop_version(cls_method_context_t hctx, string *s)
{
  cls_cxx_subop_version_of_osd(hctx, s);
  if (auto guess = exec_of(hctx).get_guessed_version(); s && guess) {
    s->replace(0, s->find('.'), client_ops::other_version_text(*guess));
  }
}

uint64_t cls_get_features(cls_method_context_t hctx)
{
  return CEPH_FEATURES_SUPPORTED_DEFAULT;
}

uint64_t cls_get_client_features(cls_method_context_t hctx)
{
  return CEPH_FEATURES_SUPPORTED_DEFAULT;
}

ceph_release_t cls_get_required_osd_release(cls_method_context_t hctx)
{
  return client_ops::get_osd_limits().require_osd_release;
}

ceph_release_t cls_get_min_compatible_client(cls_method_context_t hctx)
{
  return client_ops::get_osd_limits().min_compat_client;
}

const ConfigValues& cls_get_config_values(cls_method_context_t hctx)
{
  return *g_ceph_context->_conf.operator->();
}

const object_info_t& cls_get_object_info(cls_method_context_t hctx)
{
  return exec_of(hctx).get_object_info();
}

int cls_get_snapset_seq(cls_method_context_t hctx, uint64_t *snap_seq)
{
  return exec_of(hctx).get_snapset_seq(snap_seq);
}

int cls_get_manifest_ref_count(cls_method_context_t hctx, string fp_oid)
{
  exec_of(hctx).undefined("the model has no manifest objects");
  return 0;
}

uint64_t cls_get_osd_min_alloc_size(cls_method_context_t hctx)
{
  const uint64_t size = client_ops::get_osd_limits().min_alloc_size;
  if (!size) {
    exec_of(hctx).undefined("the OSDs do not have the same min_alloc_size");
  }
  return size;
}

uint64_t cls_get_pool_stripe_width(cls_method_context_t hctx)
{
  return exec_of(hctx).get_env().pool->stripe_width;
}

int cls_cxx_gather(cls_method_context_t hctx, const set<string>& src_objs,
                   const string& pool, const char *cls, const char *method,
                   bufferlist& inbl)
{
  exec_of(hctx).undefined("the model cannot gather from other objects");
  return -EOPNOTSUPP;
}

int cls_cxx_get_gathered_data(cls_method_context_t hctx, map<string, bufferlist> *results)
{
  results->clear();
  return 0;
}

int cls_log(int level, const char *format, ...)
{
  if (!g_ceph_context->_conf->subsys.should_gather(dout_subsys, level)) {
    return 0;
  }
  NotRunning log;
  char buf[8192];
  va_list ap;
  va_start(ap, format);
  const int n = vsnprintf(buf, sizeof(buf), format, ap);
  va_end(ap);
  dout(ceph::dout::need_dynamic(level)) << "model: " << buf << dendl;
  return n;
}
