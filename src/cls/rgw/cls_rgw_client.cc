// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/rgw/cls_rgw_const.h"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw/cls_rgw_protocol.h"
#include "cls/rgw/cls_rgw_gc_protocol.h"
#include "cls/rgw/cls_rgw_data_protocol.h"
#include "cls/typed_status_client.h"
#include "cls/typed_client.h"
#include "rgw/datum/adapters/cls/write.h"

#include "common/debug.h"

using std::list;
using std::map;
using std::pair;
using std::string;
using std::vector;

using ceph::real_time;

using namespace librados;
using namespace cls::rgw;

const string BucketIndexShardsManager::KEY_VALUE_SEPARATOR = "#";
const string BucketIndexShardsManager::SHARDS_SEPARATOR = ",";

void cls_rgw_bucket_init_index(ObjectWriteOperation& o)
{
  bufferlist in;
  o.exec(method::bucket_init_index, in);
}

void cls_rgw_bucket_init_index2(ObjectWriteOperation& o)
{
  bufferlist in;
  o.exec(method::bucket_init_index2, in);
}

void cls_rgw_bucket_init_index_with_generation(
  ObjectWriteOperation& op,
  const uint64_t active_generation)
{
  bufferlist input;
  ceph::encode(active_generation, input);
  op.exec(method::bucket_init_index_with_generation, input);
}

void cls_rgw_bucket_set_tag_timeout(librados::ObjectWriteOperation& op,
                                    uint64_t timeout)
{
  const auto call = rgw_cls_tag_timeout_op{.tag_timeout = timeout};
  bufferlist in;
  encode(call, in);
  op.exec(method::bucket_set_tag_timeout, in);
}

void cls_rgw_bucket_update_stats(librados::ObjectWriteOperation& o,
				 bool absolute,
                                 const map<RGWObjCategory, rgw_bucket_category_stats>& stats,
                                 const map<RGWObjCategory, rgw_bucket_category_stats>* dec_stats)
{
  rgw_cls_bucket_update_stats_op call;
  call.absolute = absolute;
  call.stats = stats;
  if (dec_stats != NULL)
    call.dec_stats = *dec_stats;
  bufferlist in;
  encode(call, in);
  o.exec(method::bucket_update_stats, in);
}

void cls_rgw_bucket_prepare_op(ObjectWriteOperation& o, RGWModifyOp op, const string& tag,
                               const cls_rgw_obj_key& key, const string& locator,
                               const std::optional<rgw_cls_salad_source_identity>& salad_source,
                               const std::optional<::rgw::multipart::listing_descriptor>& multipart,
                               const int64_t source_pool, const std::string& source_namespace,
                               const bool require_catalog_reply)
{
  auto in = write_datum::encode_prepare(
    op, tag, key, locator, salad_source, multipart, source_pool, source_namespace,
    require_catalog_reply);
  o.exec(method::bucket_prepare_op, in);
}

void cls_rgw_bucket_prepare_op(ObjectWriteOperation& operation, const RGWModifyOp kind,
                              const std::string& tag, const cls_rgw_obj_key& key,
                              const std::string& locator,
                              const rgw_cls_salad_source_identity& source,
                              const bool require_catalog_reply)
{
  auto input = write_datum::encode_prepare(
    kind, tag, key, locator, &source, std::nullopt, -1, {}, require_catalog_reply);
  operation.exec(method::bucket_prepare_op, input);
}

void cls_rgw_bucket_complete_op(ObjectWriteOperation& o, RGWModifyOp op, const string& tag,
                                const rgw_bucket_entry_ver& ver,
                                const cls_rgw_obj_key& key,
                                const rgw_bucket_dir_entry_meta& dir_meta,
				const list<cls_rgw_obj_key> *remove_objs, bool log_op,
                                uint16_t bilog_flags,
                                const rgw_zone_set *zones_trace,
				const std::string& obj_locator,
                                const rgw_cls_salad_outbox_entry* salad_outbox,
                                const std::optional<rgw_cls_multipart_publication> multipart,
                                ceph::buffer::list *salad_reply)
{
  if (salad_reply) {
    salad_reply->clear();
  }

  auto in = write_datum::encode(write_datum::complete_view {
    .operation = complete_modify_op(op),
    .operation_tag = tag,
    .locator = obj_locator,
    .key = key,
    .version = ver,
    .metadata = dir_meta,
    .removed_keys = remove_objs,
    .zones_trace = zones_trace,
    .log = log_op,
    .bilog_flags = bilog_flags,
    .salad_outbox = salad_outbox,
    .multipart = multipart ? &multipart->descriptor : nullptr,
    .creation_tag = multipart ? multipart->creation_tag : std::string_view {},
    .source_fenced = CLS_RGW_OP_PUBLISH_FENCED == op,
    .source_namespace = multipart ? multipart->source_namespace : std::nullopt,
    .catalog_reply = nullptr != salad_reply
  });
  if (CLS_RGW_OP_INITIALIZE == op || CLS_RGW_OP_CANCEL_INITIALIZE == op) {
    o.exec(method::bucket_complete_multipart_initialize, in);
    return;
  }
  if (CLS_RGW_OP_CREATE == op || CLS_RGW_OP_CANCEL_CREATE == op) {
    o.exec(method::bucket_complete_multipart_create, in);
    return;
  }
  if (CLS_RGW_OP_RETIRE == op || CLS_RGW_OP_CANCEL_RETIRE == op) {
    o.exec(method::bucket_complete_multipart_retire, in);
    return;
  }
  if (CLS_RGW_OP_OBSERVE == op) {
    // The method boundary requires the stored pending role, even after a crash.
    o.exec(method::bucket_cancel_multipart_observer, in);
    return;
  }
  if (multipart) {
    o.exec(method::bucket_complete_op, in, &multipart->reply, nullptr);
    return;
  }
  if (salad_reply) {
    o.exec(method::bucket_complete_op, in, salad_reply, nullptr);
    return;
  }
  o.exec(method::bucket_complete_op, in);
}

void CLSRGWCompleteModifyOpBase::complete_op(librados::ObjectWriteOperation& o,
                                             const rgw_bucket_entry_ver& ver,
                                             const rgw_bucket_dir_entry_meta& dir_meta,
                                             const std::list<cls_rgw_obj_key>* remove_objs,
                                             const std::string& locator,
                                             const rgw_cls_salad_outbox_entry*
                                               salad_outbox,
                                             const std::optional<rgw_cls_multipart_publication> multipart,
                                             ceph::buffer::list *salad_reply) const {
  cls_rgw_bucket_complete_op(o, op, op_tag, ver, key, dir_meta,
                             remove_objs, log_op, bilog_flags,
                             &zones_trace, locator, salad_outbox, multipart, salad_reply);
}

auto cls_rgw_decode_multipart_reply(
  const int status, const ceph::buffer::list& output,
  const rgw_bucket_entry_ver& observed)
  -> std::expected<rgw_cls_multipart_complete_ret, int>
{
  if (0 > status) {
    return std::unexpected {status};
  }
  try {
    rgw_cls_multipart_complete_ret decoded;
    auto position = output.cbegin();
    decode(decoded, position);
    if (!position.end() || decoded.ver.pool != observed.pool ||
        decoded.ver.epoch < observed.epoch ||
        (decoded.published && decoded.ver.epoch != observed.epoch)) {
      return std::unexpected {-EIO};
    }
    return decoded;
  } catch (const ceph::buffer::error&) {
    return std::unexpected {-EIO};
  }
}

void CLSRGWLinkOLHBase::link_olh(librados::ObjectWriteOperation& o,
                                  const ceph::bufferlist& olh_tag,
                                  bool delete_marker,
                                  const rgw_bucket_dir_entry_meta* meta,
                                  uint64_t olh_epoch,
                                  ceph::real_time unmod_since,
                                  bool high_precision_time,
                                  ceph::bufferlist* epoch_out_bl,
                                  const rgw_cls_salad_outbox_entry*
                                    salad_outbox, const bool catalog_reply) const {
  cls_rgw_bucket_link_olh(o, key, olh_tag, delete_marker, op_tag, meta,
                          olh_epoch, unmod_since, high_precision_time,
                          log_op, zones_trace, epoch_out_bl, salad_outbox, catalog_reply);
}

void CLSRGWUnlinkInstance::unlink_instance(librados::ObjectWriteOperation& o,
                                           const std::string& olh_tag,
                                           uint64_t olh_epoch,
                                           ceph::bufferlist* epoch_out_bl,
                                           const rgw_cls_salad_outbox_entry*
                                             salad_outbox, const bool catalog_reply) const {
  cls_rgw_bucket_unlink_instance(o, key, op_tag, olh_tag, olh_epoch,
                                 log_op, bilog_flags, zones_trace,
                                 epoch_out_bl, salad_outbox, catalog_reply);
}

void cls_rgw_bucket_list_op(librados::ObjectReadOperation& op,
                            const cls_rgw_obj_key& start_obj,
                            const std::string& filter_prefix,
                            const std::string& delimiter,
                            uint32_t num_entries,
                            bool list_versions,
                            rgw_cls_list_ret* result,
                            std::optional<uint64_t> expected_generation)
{
  rgw_cls_list_op call;
  call.start_obj = start_obj;
  call.filter_prefix = filter_prefix;
  call.delimiter = delimiter;
  call.num_entries = num_entries;
  call.list_versions = list_versions;
  ceph_assert(result);
  static_assert(std::is_nothrow_move_assignable_v<rgw_cls_list_ret>);
  const auto publish = [result](bucket_page&& page) noexcept {
    *result = std::move(page.reply);
  };
  if (expected_generation) {
    cls::append_reply(op, guarded_bucket_list,
      guarded_bucket_list_request {*expected_generation, std::move(call)}, publish, nullptr);
    return;
  }
  cls::append_reply(op, bucket_list, call, publish, nullptr);
}

void cls_rgw_remove_obj(librados::ObjectWriteOperation& o, list<string>& keep_attr_prefixes)
{
  bufferlist in;
  rgw_cls_obj_remove_op call;
  call.keep_attr_prefixes = keep_attr_prefixes;
  encode(call, in);
  o.exec(method::obj_remove, in);
}

void cls_rgw_obj_store_pg_ver(librados::ObjectWriteOperation& o, const string& attr)
{
  auto in = write_datum::encode_store_pg_ver(attr, false);
  o.exec(method::obj_store_pg_ver, in);
}

void cls_rgw_obj_store_pg_ver(librados::ObjectWriteOperation& operation,
                              const std::string& attr, ceph::buffer::list& output)
{
  auto input = write_datum::encode_store_pg_ver(attr, true);
  operation.exec(method::obj_store_pg_ver, input, &output, nullptr);
}

void cls_rgw_obj_check_attrs_prefix(librados::ObjectOperation& o, const string& prefix, bool fail_if_exist)
{
  bufferlist in;
  rgw_cls_obj_check_attrs_prefix call;
  call.check_prefix = prefix;
  call.fail_if_exist = fail_if_exist;
  encode(call, in);
  o.exec(method::obj_check_attrs_prefix, in);
}

void cls_rgw_obj_check_mtime(librados::ObjectOperation& o, const real_time& mtime, bool high_precision_time, RGWCheckMTimeType type)
{
  bufferlist in;
  rgw_cls_obj_check_mtime call;
  call.mtime = mtime;
  call.high_precision_time = high_precision_time;
  call.type = type;
  encode(call, in);
  o.exec(method::obj_check_mtime, in);
}

int cls_rgw_bi_get(librados::IoCtx& io_ctx, const string oid,
                   BIIndexType index_type, const cls_rgw_obj_key& key,
                   rgw_cls_bi_entry *entry)
{
  bufferlist in, out;
  rgw_cls_bi_get_op call;
  call.key = key;
  call.type = index_type;
  encode(call, in);
  int r = io_ctx.exec(oid, method::bi_get, in, out);
  if (r < 0)
    return r;

  rgw_cls_bi_get_ret op_ret;
  auto iter = out.cbegin();
  try {
    decode(op_ret, iter);
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }

  *entry = op_ret.entry;

  return 0;
}

int cls_rgw_bi_put(librados::IoCtx& io_ctx, const string oid, const rgw_cls_bi_entry& entry)
{
  bufferlist in, out;
  rgw_cls_bi_put_op call;
  call.entry = entry;
  encode(call, in);
  librados::ObjectWriteOperation op;
  op.exec(method::bi_put, in);
  int r = io_ctx.operate(oid, &op);
  if (r < 0)
    return r;

  return 0;
}

void cls_rgw_bi_put(ObjectWriteOperation& op, const string oid, const rgw_cls_bi_entry& entry)
{
  bufferlist in, out;
  rgw_cls_bi_put_op call;
  call.entry = entry;
  encode(call, in);
  op.exec(method::bi_put, in);
}

void cls_rgw_bi_put_entries(librados::ObjectWriteOperation& op,
                            std::vector<rgw_cls_bi_entry> entries,
                            bool check_existing, const bool multipart_replay)
{
  const auto call = rgw_cls_bi_put_entries_op{
    .entries = std::move(entries),
    .check_existing = check_existing,
    .multipart_replay = multipart_replay
  };

  bufferlist in;
  encode(call, in);

  op.exec(method::bi_put_entries, in);
}

/* nb: any entries passed in are replaced with the results of the cls
 * call, so caller does not need to clear entries between calls
 */
int cls_rgw_bi_list(librados::IoCtx& io_ctx, const std::string& oid,
		    const std::string& name_filter, const std::string& marker, uint32_t max,
		    std::list<rgw_cls_bi_entry> *entries, bool *is_truncated, bool reshardlog)
{
  bufferlist in, out;
  rgw_cls_bi_list_op call;
  call.name_filter = name_filter;
  call.marker = marker;
  call.max = max;
  call.reshardlog = reshardlog;
  encode(call, in);
  int r = io_ctx.exec(oid, method::bi_list, in, out);
  if (r < 0)
    return r;

  rgw_cls_bi_list_ret op_ret;
  auto iter = out.cbegin();
  try {
    decode(op_ret, iter);
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }

  entries->swap(op_ret.entries);
  *is_truncated = op_ret.is_truncated;

  return 0;
}

int cls_rgw_bucket_link_olh(librados::IoCtx& io_ctx, const string& oid,
                            const cls_rgw_obj_key& key, const bufferlist& olh_tag,
                            bool delete_marker, const string& op_tag, const rgw_bucket_dir_entry_meta *meta,
                            uint64_t olh_epoch, ceph::real_time unmod_since,
                            bool high_precision_time, bool log_op,
                            const rgw_zone_set& zones_trace,
                            const rgw_cls_salad_outbox_entry* salad_outbox)
{
  librados::ObjectWriteOperation op;
  cls_rgw_bucket_link_olh(op, key, olh_tag, delete_marker, op_tag, meta,
                          olh_epoch, unmod_since, high_precision_time, log_op,
                          zones_trace, nullptr, salad_outbox);

  return io_ctx.operate(oid, &op);
}


void cls_rgw_bucket_link_olh(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& key,
                            const bufferlist& olh_tag, bool delete_marker,
                            const string& op_tag, const rgw_bucket_dir_entry_meta *meta,
                            uint64_t olh_epoch, ceph::real_time unmod_since,
                            bool high_precision_time, bool log_op,
                            const rgw_zone_set& zones_trace,
                            bufferlist* epoch_out_bl,
                            const rgw_cls_salad_outbox_entry* salad_outbox, const bool catalog_reply)
{
  auto in = write_datum::encode(write_datum::link_view {
    .key = key,
    .olh_tag = olh_tag,
    .operation_tag = op_tag,
    .metadata = meta,
    .zones_trace = zones_trace,
    .olh_epoch = olh_epoch,
    .unmodified_since = unmod_since,
    .delete_marker = delete_marker,
    .high_precision_time = high_precision_time,
    .log = log_op,
    .salad_outbox = salad_outbox,
    .catalog_reply = catalog_reply
  });
  if (epoch_out_bl) {
    op.exec(method::bucket_link_olh, in, epoch_out_bl, nullptr);
    return;
  }
  op.exec(method::bucket_link_olh, in);
}

void cls_rgw_bucket_refresh_instance(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& key)
{
  bufferlist in;
  rgw_cls_refresh_instance_op call;
  call.key = key;
  encode(call, in);
  op.exec(method::bucket_refresh_instance, in);
}

int cls_rgw_bucket_unlink_instance(librados::IoCtx& io_ctx, const string& oid,
                                   const cls_rgw_obj_key& key,
                                   const string& op_tag,
                                   const string& olh_tag,
                                   uint64_t olh_epoch, bool log_op,
                                   uint16_t bilog_flags,
                                   const rgw_zone_set& zones_trace,
                                   const rgw_cls_salad_outbox_entry*
                                     salad_outbox)
{
  librados::ObjectWriteOperation op;
  cls_rgw_bucket_unlink_instance(op, key, op_tag, olh_tag, olh_epoch,
                                 log_op, bilog_flags, zones_trace,
                                 nullptr, salad_outbox);
  int r = io_ctx.operate(oid, &op);
  if (r < 0)
    return r;

  return 0;
}

void cls_rgw_bucket_unlink_instance(librados::ObjectWriteOperation& op,
                                    const cls_rgw_obj_key& key,
                                    const string& op_tag,
                                    const string& olh_tag,
                                    uint64_t olh_epoch, bool log_op,
                                    uint16_t bilog_flags,
                                    const rgw_zone_set& zones_trace,
                                    bufferlist* epoch_out_bl,
                                    const rgw_cls_salad_outbox_entry*
                                      salad_outbox, const bool catalog_reply)
{
  auto in = write_datum::encode_unlink(
    key, op_tag, olh_tag, olh_epoch, log_op, bilog_flags, zones_trace, salad_outbox, catalog_reply);
  if (epoch_out_bl) {
    op.exec(method::bucket_unlink_instance, in, epoch_out_bl, nullptr);
    return;
  }
  op.exec(method::bucket_unlink_instance, in);
}

int cls_rgw_bucket_salad_outbox_list(
  librados::IoCtx& io_ctx, const std::string& oid,
  const std::string& marker, const uint32_t maximum,
  rgw_cls_salad_outbox_list_ret& result)
{
  rgw_cls_salad_outbox_range_op call {
    .marker = marker,
    .maximum = maximum
  };
  bufferlist input;
  bufferlist output;
  encode(call, input);

  const auto status = io_ctx.exec(
    oid, method::bucket_salad_outbox_list, input, output);
  if (status < 0) {
    return status;
  }

  auto encoded = output.cbegin();
  try {
    decode(result, encoded);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  return 0;
}

int cls_rgw_bucket_salad_outbox_ack(
  librados::IoCtx& io_ctx, const std::string& oid,
  const std::string& marker, const uint32_t maximum)
{
  rgw_cls_salad_outbox_ack_ret result;
  return cls_rgw_bucket_salad_outbox_ack(
    io_ctx, oid, marker, maximum, result);
}

int cls_rgw_bucket_salad_outbox_ack(
  librados::IoCtx& io_ctx, const std::string& oid,
  const std::string& marker, const uint32_t maximum,
  rgw_cls_salad_outbox_ack_ret& result)
{
  rgw_cls_salad_outbox_range_op call {
    .marker = marker,
    .maximum = maximum
  };
  bufferlist input;
  bufferlist output;
  encode(call, input);

  librados::ObjectWriteOperation write;
  auto method_status = 0;
  write.exec(
    method::bucket_salad_outbox_ack,
    input,
    &output,
    &method_status);
  const auto status = io_ctx.operate(
    oid, &write, librados::OPERATION_RETURNVEC);

  if (status < 0) {
    return status;
  }

  if (method_status < 0) {
    return method_status;
  }

  auto encoded = output.cbegin();
  try {
    decode(result, encoded);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  return 0;
}

static int apply_salad_retention(
  librados::IoCtx& io_ctx,
  const std::string& oid,
  const std::string& capture,
  const auto& method)
{
  const rgw_cls_salad_retention_op call { .capture = capture };
  bufferlist input;
  encode(call, input);

  librados::ObjectWriteOperation write;
  write.assert_exists();
  write.exec(method, input);

  return io_ctx.operate(oid, &write);
}

static int decode_salad_retention_update(
  const bufferlist& output,
  const std::string& capture,
  rgw_cls_salad_retention& result) try
{
  rgw_cls_salad_retention_update_ret update;
  auto encoded = output.cbegin();
  decode(update, encoded);

  result = {
    .capture = capture,
    .event_lower = update.event_lower,
    .state = update.state
  };

  return 0;
} catch (const ceph::buffer::error&) {
  return -EIO;
}

int cls_rgw_bucket_salad_retention_get(
  librados::IoCtx& io_ctx,
  const std::string& oid,
  const std::string& capture,
  rgw_cls_salad_retention& result) try
{
  const rgw_cls_salad_retention_op call { .capture = capture };
  bufferlist input;
  bufferlist output;
  encode(call, input);

  const auto status = io_ctx.exec(
    oid, method::bucket_salad_retention_get, input, output);
  if (status < 0) {
    return status;
  }

  auto encoded = output.cbegin();
  decode(result, encoded);

  return 0;
} catch (const ceph::buffer::error&) {
  return -EIO;
}

int cls_rgw_bucket_salad_retention_pin(
  librados::IoCtx& io_ctx,
  const std::string& oid,
  const std::string& capture,
  rgw_cls_salad_retention& result)
{
  const rgw_cls_salad_retention_op call { .capture = capture };
  bufferlist input;
  bufferlist output;
  encode(call, input);

  librados::ObjectWriteOperation write;
  write.assert_exists();
  auto method_status = 0;
  write.exec(
    method::bucket_salad_retention_pin,
    input,
    &output,
    &method_status);
  const auto status = io_ctx.operate(
    oid, &write, librados::OPERATION_RETURNVEC);

  if (status < 0) {
    return status;
  }

  if (method_status < 0) {
    return method_status;
  }

  return decode_salad_retention_update(output, capture, result);
}

int cls_rgw_bucket_salad_retention_advance(
  librados::IoCtx& io_ctx,
  const std::string& oid,
  const std::string& capture,
  const uint64_t event_lower,
  rgw_cls_salad_retention& result)
{
  const rgw_cls_salad_retention_advance_op call {
    .capture = capture,
    .event_lower = event_lower
  };
  bufferlist input;
  bufferlist output;
  encode(call, input);

  librados::ObjectWriteOperation write;
  write.assert_exists();
  auto method_status = 0;
  write.exec(
    method::bucket_salad_retention_advance,
    input,
    &output,
    &method_status);
  const auto status = io_ctx.operate(
    oid, &write, librados::OPERATION_RETURNVEC);

  if (status < 0) {
    return status;
  }

  if (method_status < 0) {
    return method_status;
  }

  return decode_salad_retention_update(output, capture, result);
}

int cls_rgw_bucket_salad_retention_release(
  librados::IoCtx& io_ctx,
  const std::string& oid,
  const std::string& capture)
{
  const auto status = apply_salad_retention(
    io_ctx, oid, capture, method::bucket_salad_retention_release);

  return -ENOENT == status ? 0 : status;
}

int cls_rgw_bucket_salad_source_get(
  librados::IoCtx& io_ctx,
  const std::string& oid,
  rgw_cls_salad_source_partition& result) try
{
  bufferlist input;
  bufferlist output;
  const auto status = io_ctx.exec(
    oid, method::bucket_salad_source_get, input, output);

  if (status < 0) {
    return status;
  }

  auto encoded = output.cbegin();
  decode(result, encoded);

  return 0;
} catch (const ceph::buffer::error&) {
  return -EIO;
}

void cls_rgw_bucket_salad_source_bind(
  librados::ObjectWriteOperation& op,
  const std::string_view previous_epoch,
  const std::string_view source_epoch,
  bufferlist& output,
  int& result)
{
  const rgw_cls_salad_source_bind_op call {
    .previous_epoch = std::string {previous_epoch},
    .source_epoch = std::string {source_epoch}
  };
  bufferlist input;
  encode(call, input);
  op.exec(method::bucket_salad_source_bind, input, &output, &result);
}

int cls_rgw_bucket_salad_source_bind(
  librados::IoCtx& io_ctx,
  const std::string& oid,
  const std::string_view previous_epoch,
  const std::string_view source_epoch)
{
  bufferlist output;
  librados::ObjectWriteOperation op;
  auto method_status = 0;
  cls_rgw_bucket_salad_source_bind(
    op, previous_epoch, source_epoch, output, method_status);
  const auto status = io_ctx.operate(
    oid, &op, librados::OPERATION_RETURNVEC);

  if (status < 0) {
    return status;
  }

  if (method_status < 0) {
    return method_status;
  }

  return 0;
}

void cls_rgw_bucket_salad_source_retire(
  librados::ObjectWriteOperation& op)
{
  bufferlist input;
  op.assert_exists();
  op.exec(method::bucket_salad_source_retire, input);
}

int cls_rgw_bucket_salad_source_work_list(
  librados::IoCtx& io_ctx, const std::string& oid,
  const uint64_t after, const uint32_t maximum,
  rgw_cls_salad_source_work_list_ret& result)
{
  rgw_cls_salad_source_work_range_op call {
    .after = after,
    .maximum = maximum
  };
  bufferlist input;
  bufferlist output;
  encode(call, input);

  const auto status = io_ctx.exec(
    oid, method::bucket_salad_source_work_list, input, output);
  if (status < 0) {
    return status;
  }

  auto encoded = output.cbegin();
  try {
    decode(result, encoded);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  return 0;
}

static int get_salad_source_work(
  librados::IoCtx& io_ctx, const std::string& oid,
  const std::string& token,
  const bool include_staged,
  const bool include_event,
  rgw_cls_salad_source_work_get_ret& result)
{
  rgw_cls_salad_source_work_get_op call {
    .token = token,
    .include_staged = include_staged,
    .include_event = include_event
  };
  bufferlist input;
  bufferlist output;
  encode(call, input);

  const auto status = io_ctx.exec(
    oid, method::bucket_salad_source_work_get, input, output);
  if (status < 0) {
    return status;
  }

  auto encoded = output.cbegin();
  try {
    decode(result, encoded);
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  return 0;
}

int cls_rgw_bucket_salad_source_work_get(
  librados::IoCtx& io_ctx, const std::string& oid,
  const std::string& token,
  rgw_cls_salad_source_work_get_ret& result,
  const bool include_event)
{
  return get_salad_source_work(
    io_ctx, oid, token, true, include_event, result);
}

static bool salad_source_resolution_visible(
  const rgw_cls_salad_source_resolve_op& resolution,
  const std::optional<rgw_cls_salad_source_work>& work)
{
  if (!work) {
    return false;
  }

  switch (resolution.resolution) {
  default:
    return false;
  case rgw_cls_salad_source_resolution::publish:
    return resolution.expected_attempts == work->attempts &&
           rgw_cls_salad_source_work_state::published == work->state &&
           resolution.event && resolution.event->source == work->identity;
  case rgw_cls_salad_source_resolution::invalidate:
    return resolution.expected_attempts == work->attempts &&
           rgw_cls_salad_source_work_state::invalidated == work->state &&
           resolution.invalidation_reason == work->invalidation_reason;
  case rgw_cls_salad_source_resolution::defer:
    return 1 + resolution.expected_attempts == work->attempts &&
           resolution.retry_after == work->retry_after;
  }
}

int cls_rgw_bucket_salad_source_resolve(
  librados::IoCtx& io_ctx, const std::string& oid,
  const rgw_cls_salad_source_resolve_op& resolution,
  rgw_cls_salad_source_resolve_ret& result)
{
  rgw_cls_salad_source_work_get_ret before;
  const auto before_status = get_salad_source_work(
    io_ctx, oid, resolution.token, false, false, before);
  if (before_status < 0) {
    return before_status;
  }

  bufferlist input;
  encode(resolution, input);

  librados::ObjectWriteOperation write;
  write.exec(method::bucket_salad_source_resolve, input);
  const auto status = io_ctx.operate(oid, &write);
  if (status < 0) {
    return status;
  }

  rgw_cls_salad_source_work_get_ret after;
  const auto after_status = get_salad_source_work(
    io_ctx, oid, resolution.token, false, false, after);
  if (after_status < 0) {
    return after_status;
  }

  if (!after.work) {
    return -EIO;
  }

  result = {
    .partition = std::move(after.partition),
    .work = std::move(*after.work),
    .replayed = salad_source_resolution_visible(resolution, before.work)
  };

  return 0;
}

void cls_rgw_bucket_salad_source_invalidate(
  librados::ObjectWriteOperation& op,
  const std::string_view reason)
{
  const rgw_cls_salad_source_invalidate_op call {
    .reason = std::string { reason }
  };
  bufferlist input;
  encode(call, input);
  op.exec(method::bucket_salad_source_invalidate, input);
}

void cls_rgw_bucket_salad_catalog_guard(
  librados::ObjectOperation& op,
  const uint64_t expected_generation)
{
  bufferlist input;
  const rgw_cls_salad_catalog_guard_op guard {expected_generation};
  encode(guard, input);
  op.exec(method::bucket_salad_catalog_guard, input);
}

void cls_rgw_bucket_salad_catalog_transition(
  librados::ObjectWriteOperation& op,
  std::optional<uint64_t> expected_generation,
  std::optional<uint64_t> desired_generation,
  const uint64_t execution_epoch,
  std::optional<rgw_cls_salad_catalog_preparation> preparation,
  const bool unconditional_disable)
{
  const rgw_cls_salad_catalog_transition_op transition {
    .expected_generation = expected_generation,
    .desired_generation = desired_generation,
    .execution_epoch = execution_epoch,
    .preparation = std::move(preparation),
    .unconditional_disable = unconditional_disable
  };
  bufferlist input;
  encode(transition, input);
  op.exec(method::bucket_salad_catalog_transition, input);
}

void cls_rgw_get_olh_log(librados::ObjectReadOperation& op, const cls_rgw_obj_key& olh, uint64_t ver_marker, const string& olh_tag, rgw_cls_read_olh_log_ret& log_ret, int& op_ret)
{
  rgw_cls_read_olh_log_op call;
  call.olh = olh;
  call.ver_marker = ver_marker;
  call.olh_tag = olh_tag;
  call.get_stales = true;
  ::cls::rgw::append_read_olh_log(op, call, log_ret, op_ret);
}

int cls_rgw_get_olh_log(IoCtx& io_ctx, string& oid, const cls_rgw_obj_key& olh, uint64_t ver_marker,
                        const string& olh_tag,
                        rgw_cls_read_olh_log_ret& log_ret)
{
  int op_ret = 0;
  librados::ObjectReadOperation op;
  cls_rgw_get_olh_log(op, olh, ver_marker, olh_tag, log_ret, op_ret);
  int r = io_ctx.operate(oid, &op, NULL);
  if (r < 0) {
    return r;
  }
  if (op_ret < 0) {
    return op_ret;
  }

 return r;
}

void cls_rgw_trim_olh_log(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& olh, uint64_t ver, const string& olh_tag)
{
  bufferlist in;
  rgw_cls_trim_olh_log_op call;
  call.olh = olh;
  call.ver = ver;
  call.olh_tag = olh_tag;
  encode(call, in);
  op.exec(method::bucket_trim_olh_log, in);
}

int cls_rgw_clear_olh(IoCtx& io_ctx, string& oid, const cls_rgw_obj_key& olh, const string& olh_tag)
{
  librados::ObjectWriteOperation op;
  cls_rgw_clear_olh(op, olh, olh_tag);

  return io_ctx.operate(oid, &op);
}

void cls_rgw_clear_olh(librados::ObjectWriteOperation& op, const cls_rgw_obj_key& olh, const string& olh_tag)
{
  bufferlist in;
  rgw_cls_bucket_clear_olh_op call;
  call.key = olh;
  call.olh_tag = olh_tag;
  encode(call, in);
  op.exec(method::bucket_clear_olh, in);
}

void cls_rgw_bilog_list(librados::ObjectReadOperation& op,
                        const std::string& marker, uint32_t max,
                        cls_rgw_bi_log_list_ret *pdata, int *ret)
{
  cls_rgw_bi_log_list_op call;
  call.marker = marker;
  call.max = max;

  ceph_assert(pdata);
  ::cls::rgw::append_bilog_list(op, call, *pdata, ret);
}

void cls_rgw_bilog_trim(librados::ObjectWriteOperation& op,
                        const std::string& start_marker,
                        const std::string& end_marker)
{
  cls_rgw_bi_log_trim_op call;
  call.start_marker = start_marker;
  call.end_marker = end_marker;

  bufferlist in;
  encode(call, in);
  op.exec(method::bi_log_trim, in);
}

void cls_rgw_bucket_reshard_log_trim(librados::ObjectWriteOperation& op)
{
  bufferlist in;
  op.exec(method::reshard_log_trim, in);
}

void cls_rgw_bucket_check_index(librados::ObjectReadOperation& op,
                                bufferlist& out)
{
  bufferlist in;
  op.exec(method::bucket_check_index, in, &out, nullptr);
}

void cls_rgw_bucket_check_index_decode(const bufferlist& out,
                                       rgw_cls_check_index_ret& result)
{
  auto p = out.cbegin();
  decode(result, p);
}

void cls_rgw_bucket_rebuild_index(librados::ObjectWriteOperation& op)
{
  bufferlist in;
  op.exec(method::bucket_rebuild_index, in);
}

void cls_rgw_encode_suggestion(char op, rgw_bucket_dir_entry& dirent, bufferlist& updates)
{
  updates.append(op);
  encode(dirent, updates);
}

void cls_rgw_suggest_changes(ObjectWriteOperation& o, bufferlist& updates)
{
  o.exec(method::dir_suggest_changes, updates);
}

void cls_rgw_bilog_start(ObjectWriteOperation& op)
{
  bufferlist in;
  op.exec(method::bi_log_resync, in);
}

void cls_rgw_bilog_stop(ObjectWriteOperation& op)
{
  bufferlist in;
  op.exec(method::bi_log_stop, in);
}

class GetDirHeaderCompletion : public ObjectOperationCompletion {
  boost::intrusive_ptr<RGWGetDirHeader_CB> cb;
public:
  explicit GetDirHeaderCompletion(boost::intrusive_ptr<RGWGetDirHeader_CB> cb)
    : cb(std::move(cb)) {}

  void handle_completion(int r, bufferlist& outbl) override {
    rgw_cls_list_ret ret;
    try {
      auto iter = outbl.cbegin();
      decode(ret, iter);
    } catch (ceph::buffer::error& err) {
      r = -EIO;
    }
    cb->handle_response(r, ret.dir.header);
  }
};

int cls_rgw_get_dir_header_async(IoCtx& io_ctx, const string& oid,
                                 boost::intrusive_ptr<RGWGetDirHeader_CB> cb)
{
  bufferlist in, out;
  rgw_cls_list_op call;
  call.num_entries = 0;
  encode(call, in);
  ObjectReadOperation op;
  op.exec(method::bucket_list, in,
          new GetDirHeaderCompletion(std::move(cb)));
  AioCompletion *c = librados::Rados::aio_create_completion(nullptr, nullptr);
  int r = io_ctx.aio_operate(oid, c, &op, NULL);
  c->release();
  if (r < 0)
    return r;

  return 0;
}

int cls_rgw_usage_log_read(IoCtx& io_ctx, const string& oid, const string& user, const string& bucket,
                           uint64_t start_epoch, uint64_t end_epoch, uint32_t max_entries,
                           string& read_iter, map<rgw_user_bucket, rgw_usage_log_entry>& usage,
                           bool *is_truncated)
{
  if (is_truncated) {
    *is_truncated = false;
  }
  auto in = ::cls::encode_request(::cls::rgw::usage_read_protocol {},
    ::cls::rgw::usage_read_view {start_epoch, end_epoch, user, bucket, read_iter, max_entries});
  ::ceph::buffer::list out;
  const int status = io_ctx.exec(oid, method::user_usage_log_read, in, out);
  if (status < 0) {
    return status;
  }
  return ::cls::rgw::decode_usage_page(out, read_iter, usage, is_truncated);
}

int cls_rgw_usage_log_trim(IoCtx& io_ctx, const string& oid, const string& user, const string& bucket,
			   uint64_t start_epoch, uint64_t end_epoch)
{
  bufferlist in;
  rgw_cls_usage_log_trim_op call;
  call.start_epoch = start_epoch;
  call.end_epoch = end_epoch;
  call.user = user;
  call.bucket = bucket;
  encode(call, in);

  bool done = false;
  do {
    ObjectWriteOperation op;
    op.exec(method::user_usage_log_trim, in);
    int r = io_ctx.operate(oid, &op);
    if (r == -ENODATA)
      done = true;
    else if (r < 0)
      return r;
  } while (!done);

  return 0;
}

void cls_rgw_usage_log_trim(librados::ObjectWriteOperation& op, const string& user, const string& bucket, uint64_t start_epoch, uint64_t end_epoch)
{
  bufferlist in;
  rgw_cls_usage_log_trim_op call;
  call.start_epoch = start_epoch;
  call.end_epoch = end_epoch;
  call.user = user;
  call.bucket = bucket;
  encode(call, in);

  op.exec(method::user_usage_log_trim, in);
}

void cls_rgw_usage_log_clear(ObjectWriteOperation& op)
{
  bufferlist in;
  op.exec(method::usage_log_clear, in);
}

void cls_rgw_usage_log_add(ObjectWriteOperation& op, rgw_usage_log_info& info)
{
  ::cls::append(op, ::cls::rgw::usage_add_protocol {}, std::cref(info));
}

/* garbage collection */

void cls_rgw_gc_set_entry(ObjectWriteOperation& op, uint32_t expiration_secs, cls_rgw_gc_obj_info& info)
{
  ::cls::append(op, ::cls::rgw::gc_set_protocol {},
                ::cls::rgw::gc_entry_view {expiration_secs, info});
}

void cls_rgw_gc_defer_entry(ObjectWriteOperation& op, uint32_t expiration_secs, const string& tag)
{
  ::cls::append(op, ::cls::rgw::gc_defer_protocol {},
                ::cls::rgw::gc_defer_view {expiration_secs, tag});
}

void cls_rgw_gc_list(ObjectReadOperation& op, const string& marker,
                     uint32_t max, bool expired_only, ::ceph::buffer::list& out)
{
  ::cls::append_raw(op, ::cls::rgw::gc_list_protocol {},
                    ::cls::rgw::gc_list_view {marker, max, expired_only}, &out, nullptr);
}

int cls_rgw_gc_list_decode(const ::ceph::buffer::list& out,
                           std::list<cls_rgw_gc_obj_info>& entries,
                           bool& truncated, std::string& next_marker)
{
  return ::cls::rgw::decode_gc_page(out, entries, truncated, next_marker);
}

void cls_rgw_gc_remove(librados::ObjectWriteOperation& op, const vector<string>& tags)
{
  ::cls::append(op, ::cls::rgw::gc_remove_protocol {}, std::span<const std::string> {tags});
}

void cls_rgw_lc_get_head(ObjectReadOperation& op, bufferlist& out)
{
  bufferlist in;
  op.exec(method::lc_get_head, in, &out, nullptr);
}

int cls_rgw_lc_get_head_decode(const bufferlist& out, cls_rgw_lc_obj_head& head)
{
  cls_rgw_lc_get_head_ret ret;
  try {
    auto iter = out.cbegin();
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }
  head = std::move(ret.head);

  return 0;
}

void cls_rgw_lc_put_head(ObjectWriteOperation& op, const cls_rgw_lc_obj_head& head)
{
  bufferlist in;
  cls_rgw_lc_put_head_op call;
  call.head = head;
  encode(call, in);
  op.exec(method::lc_put_head, in);
}

void cls_rgw_lc_get_next_entry(ObjectReadOperation& op, const string& marker,
                               bufferlist& out)
{
  bufferlist in;
  cls_rgw_lc_get_next_entry_op call;
  call.marker = marker;
  encode(call, in);
  op.exec(method::lc_get_next_entry, in, &out, nullptr);
}

int cls_rgw_lc_get_next_entry_decode(const bufferlist& out, cls_rgw_lc_entry& entry)
{
  cls_rgw_lc_get_next_entry_ret ret;
  try {
    auto iter = out.cbegin();
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }
  entry = std::move(ret.entry);

  return 0;
}

void cls_rgw_lc_rm_entry(ObjectWriteOperation& op,
                         const cls_rgw_lc_entry& entry)
{
  bufferlist in;
  cls_rgw_lc_rm_entry_op call;
  call.entry = entry;
  encode(call, in);
  op.exec(method::lc_rm_entry, in);
}

void cls_rgw_lc_set_entry(ObjectWriteOperation& op,
                          const cls_rgw_lc_entry& entry)
{
  bufferlist in, out;
  cls_rgw_lc_set_entry_op call;
  call.entry = entry;
  encode(call, in);
  op.exec(method::lc_set_entry, in);
}

void cls_rgw_lc_get_entry(ObjectReadOperation& op, const std::string& marker,
                          bufferlist& out)
{
  bufferlist in;
  cls_rgw_lc_get_entry_op call{marker};
  encode(call, in);
  op.exec(method::lc_get_entry, in, &out, nullptr);
}

int cls_rgw_lc_get_entry_decode(const bufferlist& out, cls_rgw_lc_entry& entry)
{
  cls_rgw_lc_get_entry_ret ret;
  try {
    auto iter = out.cbegin();
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }

  entry = std::move(ret.entry);
  return 0;
}

void cls_rgw_lc_list(ObjectReadOperation& op, const string& marker,
                     uint32_t max_entries, bufferlist& out)
{
  bufferlist in;
  cls_rgw_lc_list_entries_op call;
  call.marker = marker;
  call.max_entries = max_entries;

  encode(call, in);

  op.exec(method::lc_list_entries, in, &out, nullptr);
}

int cls_rgw_lc_list_decode(const bufferlist& out, std::vector<cls_rgw_lc_entry>& entries)
{
  cls_rgw_lc_list_entries_ret ret;
  try {
    auto iter = out.cbegin();
    decode(ret, iter);
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }

  std::sort(std::begin(ret.entries), std::end(ret.entries),
	    [](const cls_rgw_lc_entry& a, const cls_rgw_lc_entry& b)
	      { return a.bucket < b.bucket; });
  entries = std::move(ret.entries);
  return 0;
}

void cls_rgw_mp_upload_part_info_update(librados::ObjectWriteOperation& op,
                                        const std::string& part_key,
                                        const RGWUploadPartInfo& info)
{
  cls_rgw_mp_upload_part_info_update_op call;
  call.part_key = part_key;
  call.info     = info;

  buffer::list in;
  encode(call, in);

  op.exec(method::mp_upload_part_info_update, in);
}

void cls_rgw_reshard_add(librados::ObjectWriteOperation& op,
			 const cls_rgw_reshard_entry& entry,
			 const bool create_only)
{
  ::cls::append(op, ::cls::rgw::reshard_add_protocol {},
                ::cls::rgw::reshard_add_view {entry, create_only});
}

int cls_rgw_reshard_list(librados::IoCtx& io_ctx, const string& oid, string& marker, uint32_t max,
                         list<cls_rgw_reshard_entry>& entries, bool* is_truncated)
{
  auto in = ::cls::encode_request(::cls::rgw::reshard_list_protocol {},
    ::cls::rgw::reshard_list_view {max, marker});
  ::ceph::buffer::list out;
  const int status = io_ctx.exec(oid, method::reshard_list, in, out);
  if (status < 0) {
    return status;
  }
  return ::cls::rgw::decode_reshard_page(out, entries, is_truncated);
}

int cls_rgw_reshard_get(librados::IoCtx& io_ctx, const string& oid, cls_rgw_reshard_entry& entry)
{
  auto in = ::cls::encode_request(::cls::rgw::reshard_get_protocol {}, std::cref(entry));
  ::ceph::buffer::list out;
  const int status = io_ctx.exec(oid, method::reshard_get, in, out);
  if (status < 0) {
    return status;
  }
  return ::cls::rgw::decode_reshard_entry(out, entry);
}

void cls_rgw_reshard_remove(librados::ObjectWriteOperation& op, const cls_rgw_reshard_entry& entry)
{
  ::cls::append(op, ::cls::rgw::reshard_remove_protocol {}, std::cref(entry));
}

void cls_rgw_clear_bucket_resharding(librados::ObjectWriteOperation& op)
{
  bufferlist in;
  cls_rgw_clear_bucket_resharding_op call;
  encode(call, in);
  op.exec(method::clear_bucket_resharding, in);
}

void cls_rgw_get_bucket_resharding(librados::ObjectReadOperation& op,
                                   bufferlist& out)
{
  bufferlist in;
  cls_rgw_get_bucket_resharding_op call;
  encode(call, in);
  op.exec(method::get_bucket_resharding, in, &out, nullptr);
}

void cls_rgw_get_bucket_resharding_decode(const bufferlist& out,
                                          cls_rgw_bucket_instance_entry& entry)
{
  cls_rgw_get_bucket_resharding_ret op_ret;
  auto iter = out.cbegin();
  decode(op_ret, iter);

  entry = std::move(op_ret.new_instance);
}

void cls_rgw_guard_bucket_resharding(librados::ObjectOperation& op, int ret_err)
{
  bufferlist in, out;
  cls_rgw_guard_bucket_resharding_op call;
  call.ret_err = ret_err;
  encode(call, in);
  op.exec(method::guard_bucket_resharding, in);
}

void cls_rgw_set_bucket_resharding(librados::ObjectWriteOperation& op,
                                   cls_rgw_reshard_status status)
{
  bufferlist in;
  cls_rgw_set_bucket_resharding_op call;
  call.entry.reshard_status = status;
  encode(call, in);

  op.assert_exists(); // the shard must exist; if not fail rather than recreate
  op.exec(method::set_bucket_resharding, in);
}
