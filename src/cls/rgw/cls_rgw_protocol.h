// RGW CLS: Nominal native protocols and explicit bucket scan outcomes
// Wire framing, retry status and cursor policy belong at this CLS boundary.
// Please keep these native types and policies outside Datum's pure data core.
#pragma once

#include "cls/typed.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_salad_completion.h"
#include "include/rados/librados_fwd.hpp"

namespace cls::rgw {
enum struct bucket_scan_action { deliver, advance_and_retry };
struct bucket_page final {
    ::rgw_cls_list_ret reply;
    bucket_scan_action action;
};

struct bucket_list_protocol final
    : ::cls::native_read_protocol<::rgw_cls_list_op, ::rgw_cls_list_ret> {
    using completion_type = std::expected<bucket_page, int>;
    static constexpr auto method = ::cls::rgw::method::bucket_list;
    static completion_type decode_completion(int status, const ::ceph::buffer::list& bytes);
};
inline constexpr bucket_list_protocol bucket_list {};

// A separate method makes generation fencing mandatory even for older servers:
struct guarded_bucket_list_request final {
    uint64_t expected_generation = 0;
    rgw_cls_list_op listing;

    void encode(ceph::buffer::list& bytes) const {
        using ceph::encode;
        ENCODE_START(1, 1, bytes);
        encode(expected_generation, bytes);
        encode(listing, bytes);
        ENCODE_FINISH(bytes);
    }

    void decode(ceph::buffer::list::const_iterator& bytes) {
        using ceph::decode;
        DECODE_START(1, bytes);
        decode(expected_generation, bytes);
        decode(listing, bytes);
        DECODE_FINISH(bytes);
    }
};
WRITE_CLASS_ENCODER(guarded_bucket_list_request)

namespace method {
inline constexpr auto bucket_list_guarded = ClsMethod<RdTag, ClassId>("bucket_list_guarded");
}

struct guarded_bucket_list_protocol final
    : native_read_protocol<guarded_bucket_list_request, rgw_cls_list_ret> {
    using completion_type = bucket_list_protocol::completion_type;
    static constexpr auto method = cls::rgw::method::bucket_list_guarded;
    static completion_type decode_completion(int status, const ceph::buffer::list& bytes) {
        return bucket_list_protocol::decode_completion(status, bytes);
    }
};
inline constexpr guarded_bucket_list_protocol guarded_bucket_list {};

struct bilog_list_protocol final
    : ::cls::native_read_protocol<::cls_rgw_bi_log_list_op, ::cls_rgw_bi_log_list_ret> {
    static constexpr auto method = ::cls::rgw::method::bi_log_list;
};
inline constexpr bilog_list_protocol bilog_list {};

struct read_olh_log_protocol final
    : ::cls::native_read_protocol<::rgw_cls_read_olh_log_op, ::rgw_cls_read_olh_log_ret> {
    static constexpr auto method = ::cls::rgw::method::bucket_read_olh_log;
};
inline constexpr read_olh_log_protocol read_olh_log {};

// Source protocols retain native replies; callers choose execution and RETURNVEC flags:
namespace salad {

struct source_get_protocol final
    : native_read_protocol<empty_request, rgw_cls_salad_source_partition> {
    static constexpr auto method = cls::rgw::method::bucket_salad_source_get;
};
inline constexpr source_get_protocol source_get {};

struct source_work_get_protocol final
    : native_read_protocol<rgw_cls_salad_source_work_get_op,
                           rgw_cls_salad_source_work_get_ret> {
    static constexpr auto method = cls::rgw::method::bucket_salad_source_work_get;
};
inline constexpr source_work_get_protocol source_work_get {};

struct source_publication_protocol final
    : native_reply_protocol<rgw_cls_salad_source_resolve_op, publication_reply> {
    static constexpr auto method = cls::rgw::method::bucket_salad_source_resolve;
};
inline constexpr source_publication_protocol source_publication {};

struct outbox_list_protocol final
    : native_read_protocol<rgw_cls_salad_outbox_range_op, rgw_cls_salad_outbox_list_ret> {
    static constexpr auto method = cls::rgw::method::bucket_salad_outbox_list;
};
inline constexpr outbox_list_protocol outbox_list {};

struct retention_advance_protocol final
    : native_reply_protocol<rgw_cls_salad_retention_advance_op,
                            rgw_cls_salad_retention_update_ret> {
    static constexpr auto method = cls::rgw::method::bucket_salad_retention_advance;
};
inline constexpr retention_advance_protocol retention_advance {};

struct outbox_ack_protocol final
    : native_reply_protocol<rgw_cls_salad_outbox_range_op, rgw_cls_salad_outbox_ack_ret> {
    static constexpr auto method = cls::rgw::method::bucket_salad_outbox_ack;
};
inline constexpr outbox_ack_protocol outbox_ack {};

} // namespace salad

// Native output owners and optional status storage must survive completion.
void append_bilog_list(::librados::ObjectReadOperation& operation,
                       const ::cls_rgw_bi_log_list_op& request,
                       ::cls_rgw_bi_log_list_ret& reply, int *status);
void append_read_olh_log(::librados::ObjectReadOperation& operation,
                         const ::rgw_cls_read_olh_log_op& request,
                         ::rgw_cls_read_olh_log_ret& reply, int& status);
} // namespace cls::rgw
