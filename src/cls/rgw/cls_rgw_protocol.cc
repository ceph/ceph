// RGW CLS: Decode native bucket pages with their permitted retry outcome.
// Owning candidates are published only after native decoding succeeds.
// Please keep status and wire policy at this boundary, outside Datum's core.
#include "cls/rgw/cls_rgw_protocol.h"
#include "cls/rgw/cls_rgw_const.h"
#include "cls/typed_client.h"

namespace cls::rgw {
namespace {
template <::cls::read_protocol Protocol>
void append_page(::librados::ObjectReadOperation& operation,
                 const typename Protocol::request_type& request,
                 typename Protocol::reply_type& reply, int *status) {
    static_assert(std::is_nothrow_move_assignable_v<typename Protocol::reply_type>);
    ::cls::append_reply(operation, Protocol {}, request,
        [&reply](typename Protocol::reply_type&& value) noexcept { reply = std::move(value); }, status);
}
} // namespace

bucket_list_protocol::completion_type bucket_list_protocol::decode_completion(
    const int status, const ::ceph::buffer::list& bytes) {
    if (status < 0 && RGWBIAdvanceAndRetryError != status) {
        return std::unexpected(status);
    }
    return bucket_page {wire_type::decode_reply(bytes),
        RGWBIAdvanceAndRetryError == status ? bucket_scan_action::advance_and_retry
                                          : bucket_scan_action::deliver};
}

void append_bilog_list(::librados::ObjectReadOperation& operation,
                       const ::cls_rgw_bi_log_list_op& request,
                       ::cls_rgw_bi_log_list_ret& reply, int *status) {
    append_page<bilog_list_protocol>(operation, request, reply, status);
}

void append_read_olh_log(::librados::ObjectReadOperation& operation,
                         const ::rgw_cls_read_olh_log_op& request,
                         ::rgw_cls_read_olh_log_ret& reply, int& status) {
    append_page<read_olh_log_protocol>(operation, request, reply, &status);
}
} // namespace cls::rgw
