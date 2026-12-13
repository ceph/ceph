// RGW data CLS: Borrowed usage/reshard inputs and owning page publication.
// Native time slices, record versions, error codes and reshard policy stay here.
// Please keep these native types and policies outside Datum's data core.
#pragma once
#include "cls/typed_status.h"
#include "cls/rgw/cls_rgw_ops.h"
#include <functional>
#include <string_view>

namespace cls::rgw {
struct usage_read_view final {
    uint64_t start_epoch;
    uint64_t end_epoch;
    std::string_view owner;
    std::string_view bucket;
    std::string_view iter;
    uint32_t max_entries;
};
struct usage_read_wire final : ::cls::native_wire<::rgw_cls_usage_log_read_op, ::rgw_cls_usage_log_read_ret> {
    static void encode_request(const usage_read_view& input, ::ceph::buffer::list& output);
};
struct usage_read_protocol final : ::cls::native_read_protocol<::rgw_cls_usage_log_read_op, ::rgw_cls_usage_log_read_ret> {
    using input_type = usage_read_view;
    using wire_type = usage_read_wire;
    static constexpr auto method = ::cls::rgw::method::user_usage_log_read;
};
struct usage_add_wire final : ::cls::native_request_wire<::rgw_cls_usage_log_add_op> {
    static void encode_request(std::reference_wrapper<const ::rgw_usage_log_info> input,
                               ::ceph::buffer::list& output);
};
struct usage_add_protocol final : ::cls::native_status_protocol<::rgw_cls_usage_log_add_op> {
    using input_type = std::reference_wrapper<const ::rgw_usage_log_info>;
    using wire_type = usage_add_wire;
    static constexpr auto method = ::cls::rgw::method::user_usage_log_add;
};
struct reshard_add_view final {
    const ::cls_rgw_reshard_entry& entry;
    const bool create_only;

public:
    constexpr reshard_add_view(const ::cls_rgw_reshard_entry& entry, const bool only_new) noexcept
        : entry(entry), create_only(only_new) {}
    reshard_add_view(::cls_rgw_reshard_entry&&, bool) = delete;
    reshard_add_view(const ::cls_rgw_reshard_entry&&, bool) = delete;
};
struct reshard_add_wire final : ::cls::native_request_wire<::cls_rgw_reshard_add_op> {
    static void encode_request(const reshard_add_view& input, ::ceph::buffer::list& output);
};
struct reshard_add_protocol final : ::cls::native_status_protocol<::cls_rgw_reshard_add_op> {
    using input_type = reshard_add_view;
    using wire_type = reshard_add_wire;
    static constexpr auto method = ::cls::rgw::method::reshard_add;
};
struct reshard_list_view final { uint32_t max; std::string_view marker; };
struct reshard_list_wire final : ::cls::native_wire<::cls_rgw_reshard_list_op, ::cls_rgw_reshard_list_ret> {
    static void encode_request(const reshard_list_view& input, ::ceph::buffer::list& output);
};
struct reshard_list_protocol final : ::cls::native_read_protocol<::cls_rgw_reshard_list_op, ::cls_rgw_reshard_list_ret> {
    using input_type = reshard_list_view;
    using wire_type = reshard_list_wire;
    static constexpr auto method = ::cls::rgw::method::reshard_list;
};
struct reshard_get_wire final : ::cls::native_wire<::cls_rgw_reshard_get_op, ::cls_rgw_reshard_get_ret> {
    static void encode_request(std::reference_wrapper<const ::cls_rgw_reshard_entry> input,
                               ::ceph::buffer::list& output);
};
struct reshard_get_protocol final : ::cls::native_read_protocol<::cls_rgw_reshard_get_op, ::cls_rgw_reshard_get_ret> {
    using input_type = std::reference_wrapper<const ::cls_rgw_reshard_entry>;
    using wire_type = reshard_get_wire;
    static constexpr auto method = ::cls::rgw::method::reshard_get;
};
struct reshard_remove_wire final : ::cls::native_request_wire<::cls_rgw_reshard_remove_op> {
    static void encode_request(std::reference_wrapper<const ::cls_rgw_reshard_entry> input,
                               ::ceph::buffer::list& output);
};
struct reshard_remove_protocol final : ::cls::native_status_protocol<::cls_rgw_reshard_remove_op> {
    using input_type = std::reference_wrapper<const ::cls_rgw_reshard_entry>;
    using wire_type = reshard_remove_wire;
    static constexpr auto method = ::cls::rgw::method::reshard_remove;
};
int decode_usage_page(const ::ceph::buffer::list& bytes, std::string& iter,
                      std::map<::rgw_user_bucket, ::rgw_usage_log_entry>& usage, bool *truncated);
int decode_reshard_page(const ::ceph::buffer::list& bytes,
                        std::list<::cls_rgw_reshard_entry>& entries, bool *truncated);
int decode_reshard_entry(const ::ceph::buffer::list& bytes, ::cls_rgw_reshard_entry& entry);
} // namespace cls::rgw
