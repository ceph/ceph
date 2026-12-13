// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/2pc_queue/cls_2pc_queue_client.h"
#include "cls/2pc_queue/cls_2pc_queue_ops.h"
#include "cls/2pc_queue/cls_2pc_queue_const.h"
#include "cls/queue/cls_queue_ops.h"
#include "cls/queue/cls_queue_protocol.h"
#include "cls/typed_client.h"
#include "cls/typed_status_client.h"
#include "cls/queue/cls_queue_const.h"

using namespace librados;
using namespace cls::tpc_queue;

void cls_2pc_queue_init(ObjectWriteOperation& op, const std::string& queue_name, uint64_t size) {
  cls_queue_init_op call;
  call.queue_size = size;
  ::cls::append(op, ::cls::tpc_queue::init_protocol {}, call);
}

int cls_2pc_queue_get_capacity_result(const ::ceph::buffer::list& bl, uint64_t& size) {
  auto result = ::cls::decode_reply<::cls::tpc_queue::capacity_protocol>(0, bl);
  if (!result) {
    return result.error();
  }
  size = result->queue_capacity;
  return 0;
}

int cls_2pc_queue_get_topic_stats_result(const ::ceph::buffer::list& bl, uint32_t& committed_entries, uint64_t& size) {
  auto result = ::cls::decode_reply<::cls::tpc_queue::stats_protocol>(0, bl);
  if (!result) {
    return result.error();
  }
  committed_entries = result->queue_entries;
  size = result->queue_size;
  return 0;
}

#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_2pc_queue_get_capacity(IoCtx& io_ctx, const std::string& queue_name, uint64_t& size) {
  ::ceph::buffer::list in, out;
  const auto r = io_ctx.exec(queue_name, method::get_capacity, in, out);
  if (r < 0 ) {
    return r;
  }

  return cls_2pc_queue_get_capacity_result(out, size);
}
#endif

// optionally async method for getting capacity (bytes)
// after answer is received, call cls_2pc_queue_get_capacity_result() to parse the results
void cls_2pc_queue_get_capacity(ObjectReadOperation& op, ::ceph::buffer::list *obl, int *prval) {
  ::cls::append_raw(op, ::cls::tpc_queue::capacity_protocol {}, ::cls::empty_request {}, obl, prval);
}

#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_2pc_queue_get_topic_stats(IoCtx& io_ctx, const std::string& queue_name, uint32_t& committed_entries, uint64_t& size) {
  ::ceph::buffer::list in, out;
  const auto r = io_ctx.exec(queue_name, method::get_topic_stats, in, out);
  if (r < 0 ) {
    return r;
  }

  return cls_2pc_queue_get_topic_stats_result(out, committed_entries, size);
}
#endif

// optionally async method for getting number of commited entries and size (bytes)
// after answer is received, call cls_2pc_queue_get_topic_stats_result() to parse the results
void cls_2pc_queue_get_topic_stats(ObjectReadOperation& op, ::ceph::buffer::list *obl, int *prval) {
  ::cls::append_raw(op, ::cls::tpc_queue::stats_protocol {}, ::cls::empty_request {}, obl, prval);
}


int cls_2pc_queue_reserve_result(const ::ceph::buffer::list& bl, cls_2pc_reservation::id_t& res_id) {
  auto result = ::cls::decode_reply<::cls::tpc_queue::reserve_protocol>(0, bl);
  if (!result) {
    return result.error();
  }
  res_id = result->id;
  return 0;
}

int cls_2pc_queue_reserve(IoCtx& io_ctx, const std::string& queue_name,
        uint64_t res_size, uint32_t entries, cls_2pc_reservation::id_t& res_id) {
  ::ceph::buffer::list in, out;
  cls_2pc_queue_reserve_op reserve_op;
  reserve_op.size = res_size;
  reserve_op.entries = entries;

  encode(reserve_op, in);
  int rval;
  ObjectWriteOperation op;
  op.exec(method::reserve, in, &out, &rval);
  const auto r = io_ctx.operate(queue_name, &op, librados::OPERATION_RETURNVEC);

  if (r < 0) {
    return r;
  }

  return cls_2pc_queue_reserve_result(out, res_id);
}

void cls_2pc_queue_reserve(ObjectWriteOperation& op, uint64_t res_size,
    uint32_t entries, ::ceph::buffer::list *obl, int *prval) {
  ::cls::append_raw(op, ::cls::tpc_queue::reserve_protocol {},
                    ::cls_2pc_queue_reserve_op {res_size, entries}, obl, prval);
}

void cls_2pc_queue_commit(ObjectWriteOperation& op, std::vector<::ceph::buffer::list> bl_data_vec,
        cls_2pc_reservation::id_t res_id) {
  ::cls::append(op, ::cls::tpc_queue::commit_protocol {},
                ::cls::tpc_queue::commit_view {res_id, bl_data_vec});
}

void cls_2pc_queue_abort(ObjectWriteOperation& op, cls_2pc_reservation::id_t res_id) {
  ::cls::append(op, ::cls::tpc_queue::abort_protocol {}, ::cls_2pc_queue_abort_op {res_id});
}

int cls_2pc_queue_list_entries_result(const ::ceph::buffer::list& bl, std::vector<cls_queue_entry>& entries,
                            bool *truncated, std::string& next_marker) {
  return ::cls::queue::decode_page(bl, entries, truncated, next_marker);
}

#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_2pc_queue_list_entries(IoCtx& io_ctx,
                               const std::string& queue_name,
                               const std::string& marker, uint32_t max,
                               std::vector<cls_queue_entry>& entries,
                               bool *truncated, std::string& next_marker) {
  ::ceph::buffer::list in, out;
  ::cls::tpc_queue::list_protocol::wire_type::encode_request(
    ::cls::queue::list_view {max, marker, {}}, in);

  const auto r  = io_ctx.exec(queue_name, method::list_entries, in, out);
  if (r < 0) {
    return r;
  }
  return cls_2pc_queue_list_entries_result(out, entries, truncated, next_marker);
}
#endif

void cls_2pc_queue_list_entries(ObjectReadOperation& op, const std::string& marker, uint32_t max, ::ceph::buffer::list *obl, int *prval) {
  ::cls::append_raw(op, ::cls::tpc_queue::list_protocol {},
                    ::cls::queue::list_view {max, marker, {}}, obl, prval);
}

void cls_2pc_queue_list_entries(ObjectWriteOperation& op, const std::string& marker, uint32_t max, ::ceph::buffer::list *obl, int *prval) {
  ::cls::append_raw(op, ::cls::tpc_queue::list_protocol {},
                    ::cls::queue::list_view {max, marker, {}}, obl, prval);
}

int cls_2pc_queue_list_reservations_result(const ::ceph::buffer::list& bl, cls_2pc_reservations& reservations) {
  auto result = ::cls::decode_reply<::cls::tpc_queue::reservations_protocol>(0, bl);
  if (!result) {
    return result.error();
  }
  reservations = std::move(result->reservations);
  return 0;
}

#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_2pc_queue_list_reservations(IoCtx& io_ctx, const std::string& queue_name, cls_2pc_reservations& reservations) {
  ::ceph::buffer::list in, out;

  const auto r = io_ctx.exec(queue_name, method::list_reservations, in, out);
  if (r < 0) {
    return r;
  }
  return cls_2pc_queue_list_reservations_result(out, reservations);
}
#endif

void cls_2pc_queue_list_reservations(ObjectReadOperation& op, ::ceph::buffer::list *obl, int *prval) {
  ::cls::append_raw(op, ::cls::tpc_queue::reservations_protocol {}, ::cls::empty_request {}, obl, prval);
}

void cls_2pc_queue_remove_entries(ObjectWriteOperation& op, const std::string& end_marker, uint64_t entries_to_remove) {
  ::cls::append(op, ::cls::tpc_queue::remove_protocol {},
                ::cls::tpc_queue::remove_view {end_marker, static_cast<uint32_t>(entries_to_remove)});
}

void cls_2pc_queue_expire_reservations(librados::ObjectWriteOperation& op, ceph::coarse_real_time stale_time) {
  ::cls::append(op, ::cls::tpc_queue::expire_protocol {}, ::cls_2pc_queue_expire_op {stale_time});
}

