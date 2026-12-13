// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/queue/cls_queue_client.h"
#include "cls/queue/cls_queue_protocol.h"
#include "cls/typed_status_client.h"
#include <limits>

using namespace std;
using namespace librados;
using namespace cls::queue;

void cls_queue_init(ObjectWriteOperation& op, const string& queue_name, uint64_t size)
{
  cls_queue_init_op call;
  call.max_urgent_data_size = 0;
  call.queue_size = size;
  ::cls::append(op, ::cls::queue::init_protocol {}, call);
}

int cls_queue_get_capacity(IoCtx& io_ctx, const string& oid, uint64_t& size)
{
  ::ceph::buffer::list in, out;
  int r = io_ctx.exec(oid, method::get_capacity, in, out);
  if (r < 0)
    return r;

  auto result = ::cls::decode_reply<::cls::queue::capacity_protocol>(0, out);
  if (!result) {
    return result.error();
  }
  size = result->queue_capacity;
  return 0;
}

void cls_queue_enqueue(ObjectWriteOperation& op, uint32_t expiration_secs, vector<::ceph::buffer::list> bl_data_vec)
{
  ::cls::append(op, ::cls::queue::enqueue_protocol {},
                std::span<const ::ceph::buffer::list> {bl_data_vec});
}

int cls_queue_list_entries_inner(IoCtx& io_ctx, const string& oid, vector<cls_queue_entry>& entries,
                                 bool *truncated, string& next_marker, ::ceph::buffer::list& in, ::ceph::buffer::list& out)
{
  int r = io_ctx.exec(oid, method::list_entries, in, out);
  if (r < 0)
    return r;

  return ::cls::queue::decode_page(out, entries, truncated, next_marker);
}

int cls_queue_list_entries(IoCtx& io_ctx, const string& oid, const string& marker, uint32_t max,
                            vector<cls_queue_entry>& entries,
                            bool *truncated, string& next_marker)
{
  ::ceph::buffer::list in, out;
  ::cls::queue::list_protocol::wire_type::encode_request(
    ::cls::queue::list_view {max, marker, {}}, in);

  return cls_queue_list_entries_inner(io_ctx, oid, entries, truncated, next_marker, in, out);
}

int cls_queue_list_entries(IoCtx& io_ctx, const string& oid, const string& marker, const string& end_marker,
                           vector<cls_queue_entry>& entries,
                           bool *truncated, string& next_marker)
{
  ::ceph::buffer::list in, out;
  ::cls::queue::list_protocol::wire_type::encode_request(
    ::cls::queue::list_view {std::numeric_limits<uint64_t>::max(), marker, end_marker}, in);

  return cls_queue_list_entries_inner(io_ctx, oid, entries, truncated, next_marker, in, out);
}

void cls_queue_remove_entries(ObjectWriteOperation& op, const string& end_marker)
{
  ::cls::append(op, ::cls::queue::remove_protocol {}, std::string_view {end_marker});
}
