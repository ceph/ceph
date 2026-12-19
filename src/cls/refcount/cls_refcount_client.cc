// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/refcount/cls_refcount_client.h"
#include "cls/refcount/cls_refcount_ops.h"
#include "include/rados/librados.hpp"

using std::list;
using std::string;

using ceph::bufferlist;
using namespace cls::refcount;

void cls_refcount_get(librados::ObjectWriteOperation& op, const string& tag, bool implicit_ref,
                      const string& src_tag)
{
  bufferlist in;
  cls_refcount_get_op call;
  call.tag = tag;
  call.implicit_ref = implicit_ref;
  call.src_tag = src_tag;
  encode(call, in);
  op.exec(method::get, in);
}

void cls_refcount_put(librados::ObjectWriteOperation& op, const string& tag, bool implicit_ref)
{
  bufferlist in;
  cls_refcount_put_op call;
  call.tag = tag;
  call.implicit_ref = implicit_ref;
  encode(call, in);
  op.exec(method::put, in);
}

void cls_refcount_set(librados::ObjectWriteOperation& op, list<string>& refs)
{
  bufferlist in;
  cls_refcount_set_op call;
  call.refs = refs;
  encode(call, in);
  op.exec(method::set, in);
}

void cls_refcount_read(librados::ObjectOperation& op,
                       bool implicit_ref, bufferlist& bl)
{
  bufferlist in;
  cls_refcount_read_op call;
  call.implicit_ref = implicit_ref;
  encode(call, in);
  op.exec(method::read, in, &bl, nullptr);
}

int cls_refcount_read_decode(const bufferlist& bl,
                             std::list<std::string> &refs)
{
  cls_refcount_read_ret ret;
  try {
    auto iter = bl.cbegin();
    decode(ret, iter);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  refs = std::move(ret.refs);
  return 0;
}

int cls_refcount_read(librados::IoCtx& io_ctx, string& oid, list<string> *refs, bool implicit_ref)
{
  bufferlist bl;
  librados::ObjectReadOperation op;
  cls_refcount_read(op, implicit_ref, bl);

  int r = io_ctx.operate(oid, &op, nullptr);
  if (r < 0)
    return r;

  return cls_refcount_read_decode(bl, *refs);
}
