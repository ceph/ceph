// GC CLS: Borrowed wire inputs and owning native pages for both GC stores.
// Index keys, expiry, deferred state and cursors remain native storage policy.
// Please keep these Ceph types and policies outside Datum's pure data core.
#pragma once

#include "cls/typed_status.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw_gc/cls_rgw_gc_ops.h"
#include <span>
#include <string_view>

namespace cls::rgw {
struct gc_entry_view final {
    const uint32_t expiration_secs;
    const ::cls_rgw_gc_obj_info& info;

public:
    constexpr gc_entry_view(uint32_t expiry, const ::cls_rgw_gc_obj_info& entry) noexcept
        : expiration_secs(expiry), info(entry) {}
    gc_entry_view(uint32_t, ::cls_rgw_gc_obj_info&&) = delete;
    gc_entry_view(uint32_t, const ::cls_rgw_gc_obj_info&&) = delete;
};
struct gc_defer_view final {
    uint32_t expiration_secs;
    std::string_view tag;
};
struct gc_list_view final {
    std::string_view marker;
    uint32_t max;
    bool expired_only;
};

struct gc_entry_wire final : ::cls::native_request_wire<::cls_rgw_gc_set_entry_op> {
    static void encode_request(const gc_entry_view& input, ::ceph::buffer::list& output);
};
struct gc_set_protocol final : ::cls::native_status_protocol<::cls_rgw_gc_set_entry_op> {
    using input_type = gc_entry_view;
    using wire_type = gc_entry_wire;
    static constexpr auto method = ::cls::rgw::method::gc_set_entry;
};
struct gc_defer_wire final : ::cls::native_request_wire<::cls_rgw_gc_defer_entry_op> {
    static void encode_request(const gc_defer_view& input, ::ceph::buffer::list& output);
};
struct gc_defer_protocol final : ::cls::native_status_protocol<::cls_rgw_gc_defer_entry_op> {
    using input_type = gc_defer_view;
    using wire_type = gc_defer_wire;
    static constexpr auto method = ::cls::rgw::method::gc_defer_entry;
};
struct gc_remove_wire final : ::cls::native_request_wire<::cls_rgw_gc_remove_op> {
    static void encode_request(std::span<const std::string> tags, ::ceph::buffer::list& output);
};
struct gc_remove_protocol final : ::cls::native_status_protocol<::cls_rgw_gc_remove_op> {
    using input_type = std::span<const std::string>;
    using wire_type = gc_remove_wire;
    static constexpr auto method = ::cls::rgw::method::gc_remove;
};
struct gc_list_wire final : ::cls::native_wire<::cls_rgw_gc_list_op, ::cls_rgw_gc_list_ret> {
    static void encode_request(const gc_list_view& input, ::ceph::buffer::list& output);
};
struct gc_list_protocol final : ::cls::native_read_protocol<::cls_rgw_gc_list_op, ::cls_rgw_gc_list_ret> {
    using input_type = gc_list_view;
    using wire_type = gc_list_wire;
    static constexpr auto method = ::cls::rgw::method::gc_list;
};

int decode_gc_page(const ::ceph::buffer::list& bytes,
                   std::list<::cls_rgw_gc_obj_info>& entries,
                   bool& truncated, std::string& next_marker);
} // namespace cls::rgw

namespace cls::rgw_gc {
struct init_protocol final : ::cls::native_status_protocol<::cls_rgw_gc_queue_init_op> {
    static constexpr auto method = ::cls::rgw_gc::method::init;
};
struct remove_protocol final : ::cls::native_status_protocol<::cls_rgw_gc_queue_remove_entries_op> {
    static constexpr auto method = ::cls::rgw_gc::method::remove_entries;
};
struct enqueue_protocol final : ::cls::native_status_protocol<::cls_rgw_gc_set_entry_op> {
    using input_type = ::cls::rgw::gc_entry_view;
    using wire_type = ::cls::rgw::gc_entry_wire;
    static constexpr auto method = ::cls::rgw_gc::method::enqueue;
};
struct defer_wire final : ::cls::native_request_wire<::cls_rgw_gc_queue_defer_entry_op> {
    static void encode_request(const ::cls::rgw::gc_entry_view& input, ::ceph::buffer::list& output) {
        ::cls::rgw::gc_entry_wire::encode_request(input, output);
    }
};
struct defer_protocol final : ::cls::native_status_protocol<::cls_rgw_gc_queue_defer_entry_op> {
    using input_type = ::cls::rgw::gc_entry_view;
    using wire_type = defer_wire;
    static constexpr auto method = ::cls::rgw_gc::method::update_entry;
};
struct list_protocol final : ::cls::native_read_protocol<::cls_rgw_gc_list_op, ::cls_rgw_gc_list_ret> {
    using input_type = ::cls::rgw::gc_list_view;
    using wire_type = ::cls::rgw::gc_list_wire;
    static constexpr auto method = ::cls::rgw_gc::method::list_entries;
};
} // namespace cls::rgw_gc
