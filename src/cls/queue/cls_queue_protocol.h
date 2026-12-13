// Queue CLS: Nominal native reads, mutation receipts and borrowed inputs.
// Ring layout, reservation authority and RETURNVEC remain caller/server policy.
// Please keep these native types and policies outside Datum's data core.
#pragma once
#include "cls/typed_status.h"
#include "cls/queue/cls_queue_ops.h"
#include "cls/2pc_queue/cls_2pc_queue_ops.h"
#include <span>
#include <string_view>

namespace cls::queue {
struct init_protocol final : ::cls::native_status_protocol<::cls_queue_init_op> {
    static constexpr auto method = ::cls::queue::method::init;
};
struct list_view final {
    uint64_t max;
    std::string_view start_marker;
    std::string_view end_marker;
};
struct list_wire final : ::cls::native_wire<::cls_queue_list_op, ::cls_queue_list_ret> {
    static void encode_request(const list_view& input, ::ceph::buffer::list& output);
};
struct list_protocol final : ::cls::native_read_protocol<::cls_queue_list_op, ::cls_queue_list_ret> {
    using input_type = list_view;
    using wire_type = list_wire;
    static constexpr auto method = ::cls::queue::method::list_entries;
};
struct capacity_protocol final : ::cls::native_read_protocol<::cls::empty_request, ::cls_queue_get_capacity_ret> {
    static constexpr auto method = ::cls::queue::method::get_capacity;
};
struct enqueue_wire final : ::cls::native_request_wire<::cls_queue_enqueue_op> {
    static void encode_request(std::span<const ::ceph::buffer::list> input, ::ceph::buffer::list& output);
};
struct enqueue_protocol final : ::cls::native_status_protocol<::cls_queue_enqueue_op> {
    using input_type = std::span<const ::ceph::buffer::list>;
    using wire_type = enqueue_wire;
    static constexpr auto method = ::cls::queue::method::enqueue;
};
struct remove_wire final : ::cls::native_request_wire<::cls_queue_remove_op> {
    static void encode_request(std::string_view marker, ::ceph::buffer::list& output);
};
struct remove_protocol final : ::cls::native_status_protocol<::cls_queue_remove_op> {
    using input_type = std::string_view;
    using wire_type = remove_wire;
    static constexpr auto method = ::cls::queue::method::remove_entries;
};
// Publication preserves the native required truncated pointer and field names.
int decode_page(const ::ceph::buffer::list& bytes, std::vector<::cls_queue_entry>& entries,
                bool *truncated, std::string& marker);
} // namespace cls::queue

namespace cls::tpc_queue {
struct init_protocol final : ::cls::native_status_protocol<::cls_queue_init_op> {
    static constexpr auto method = ::cls::tpc_queue::method::init;
};
struct abort_protocol final : ::cls::native_status_protocol<::cls_2pc_queue_abort_op> {
    static constexpr auto method = ::cls::tpc_queue::method::abort;
};
struct expire_protocol final : ::cls::native_status_protocol<::cls_2pc_queue_expire_op> {
    static constexpr auto method = ::cls::tpc_queue::method::expire_reservations;
};
struct capacity_protocol final : ::cls::native_read_protocol<::cls::empty_request, ::cls_queue_get_capacity_ret> {
    static constexpr auto method = ::cls::tpc_queue::method::get_capacity;
};
struct stats_protocol final : ::cls::native_read_protocol<::cls::empty_request, ::cls_queue_get_stats_ret> {
    static constexpr auto method = ::cls::tpc_queue::method::get_topic_stats;
};
struct reserve_protocol final : ::cls::native_reply_protocol<::cls_2pc_queue_reserve_op, ::cls_2pc_queue_reserve_ret> {
    static constexpr auto method = ::cls::tpc_queue::method::reserve;
};
struct list_protocol final : ::cls::native_read_protocol<::cls_queue_list_op, ::cls_queue_list_ret> {
    using input_type = ::cls::queue::list_view;
    using wire_type = ::cls::queue::list_wire;
    static constexpr auto method = ::cls::tpc_queue::method::list_entries;
};
struct reservations_protocol final : ::cls::native_read_protocol<::cls::empty_request, ::cls_2pc_queue_reservations_ret> {
    static constexpr auto method = ::cls::tpc_queue::method::list_reservations;
};
struct commit_view final {
    ::cls_2pc_reservation::id_t id;
    std::span<const ::ceph::buffer::list> entries;
};
struct commit_wire final : ::cls::native_request_wire<::cls_2pc_queue_commit_op> {
    static void encode_request(const commit_view& input, ::ceph::buffer::list& output);
};
struct commit_protocol final : ::cls::native_status_protocol<::cls_2pc_queue_commit_op> {
    using input_type = commit_view;
    using wire_type = commit_wire;
    static constexpr auto method = ::cls::tpc_queue::method::commit;
};
struct remove_view final {
    std::string_view end_marker;
    uint32_t entries_to_remove;
};
struct remove_wire final : ::cls::native_request_wire<::cls_2pc_queue_remove_op> {
    static void encode_request(const remove_view& input, ::ceph::buffer::list& output);
};
struct remove_protocol final : ::cls::native_status_protocol<::cls_2pc_queue_remove_op> {
    using input_type = remove_view;
    using wire_type = remove_wire;
    static constexpr auto method = ::cls::tpc_queue::method::remove_entries;
};
} // namespace cls::tpc_queue
