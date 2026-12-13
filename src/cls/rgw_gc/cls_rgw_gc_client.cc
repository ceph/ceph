// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/rgw_gc/cls_rgw_gc_client.h"
#include "cls/rgw/cls_rgw_gc_protocol.h"
#include "cls/queue/cls_queue_protocol.h"
#include "cls/typed_status_client.h"

using std::list;
using std::string;

using namespace librados;
using namespace cls::rgw_gc;

void cls_rgw_gc_queue_init(ObjectWriteOperation& op, uint64_t size, uint64_t num_deferred_entries)
{
  cls_rgw_gc_queue_init_op call;
  call.size = size;
  call.num_deferred_entries = num_deferred_entries;
  ::cls::append(op, ::cls::rgw_gc::init_protocol {}, call);
}

int cls_rgw_gc_queue_get_capacity(IoCtx& io_ctx, const string& oid, uint64_t& size)
{
  ::ceph::buffer::list in, out;
  int r = io_ctx.exec(oid, cls::queue::method::get_capacity, in, out);
  if (r < 0)
    return r;

  auto result = ::cls::decode_reply<::cls::queue::capacity_protocol>(0, out);
  if (!result) {
    return result.error();
  }
  size = result->queue_capacity;
  return 0;
}

void cls_rgw_gc_queue_enqueue(ObjectWriteOperation& op, uint32_t expiration_secs, const cls_rgw_gc_obj_info& info)
{
  ::cls::append(op, ::cls::rgw_gc::enqueue_protocol {},
                ::cls::rgw::gc_entry_view {expiration_secs, info});
}

int cls_rgw_gc_queue_list_entries(IoCtx& io_ctx, const string& oid, const string& marker, uint32_t max, bool expired_only,
                                  list<cls_rgw_gc_obj_info>& entries, bool& truncated, string& next_marker)
{
  ::ceph::buffer::list in, out;
  ::cls::rgw_gc::list_protocol::wire_type::encode_request(
    ::cls::rgw::gc_list_view {marker, max, expired_only}, in);

  int r = io_ctx.exec(oid, method::list_entries, in, out);
  if (r < 0)
    return r;

  return ::cls::rgw::decode_gc_page(out, entries, truncated, next_marker);
}

void cls_rgw_gc_queue_remove_entries(ObjectWriteOperation& op, uint32_t num_entries)
{
  cls_rgw_gc_queue_remove_entries_op request;
  request.num_entries = num_entries;
  ::cls::append(op, ::cls::rgw_gc::remove_protocol {}, request);
}

void cls_rgw_gc_queue_defer_entry(ObjectWriteOperation& op, uint32_t expiration_secs, const cls_rgw_gc_obj_info& info)
{
  ::cls::append(op, ::cls::rgw_gc::defer_protocol {},
                ::cls::rgw::gc_entry_view {expiration_secs, info});
}
