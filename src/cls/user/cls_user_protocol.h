// User CLS: Nominal read/status protocols associate native methods and records.
// The chosen codec preserves existing frames and compatibility rules.
// Please keep user-specific wire and pagination policy outside Datum's data core.

#pragma once

#include "cls/typed_status.h"
#include "cls/user/cls_user_ops.h"
#include "include/rados/librados_fwd.hpp"
#include <string_view>

namespace cls::user {

struct list_buckets_protocol final
    : ::cls::native_read_protocol<::cls_user_list_buckets_op, ::cls_user_list_buckets_ret> {
    static constexpr auto method = ::cls::user::method::list_buckets;
};

inline constexpr list_buckets_protocol list_buckets {};

struct account_resource_get_wire final
    : ::cls::native_wire<::cls_user_account_resource_get_op, ::cls_user_account_resource_get_ret> {
    static void encode_request(std::string_view name, ::ceph::buffer::list& output);
};

struct account_resource_get_protocol final
    : ::cls::native_read_protocol<::cls_user_account_resource_get_op,
                                  ::cls_user_account_resource_get_ret> {
    static constexpr auto method = ::cls::user::method::account_resource_get;
    using input_type = std::string_view;
    using wire_type = account_resource_get_wire;
};

struct account_resource_list_protocol final
    : ::cls::native_read_protocol<::cls_user_account_resource_list_op,
                                  ::cls_user_account_resource_list_ret> {
    static constexpr auto method = ::cls::user::method::account_resource_list;
};

inline constexpr account_resource_get_protocol get_account_resource {};
inline constexpr account_resource_list_protocol list_account_resources {};

// Native destination owners and optional status storage survive completion.
void append_account_resource_get(::librados::ObjectReadOperation& operation,
                                 std::string_view name,
                                 ::cls_user_account_resource& entry, int *status);
void append_account_resource_list(::librados::ObjectReadOperation& operation,
                                  const ::cls_user_account_resource_list_op& request,
                                  std::vector<::cls_user_account_resource>& entries,
                                  bool *truncated, std::string *next_marker, int *status);

struct account_resource_add_view final {
    const ::cls_user_account_resource& entry;
    const bool exclusive;
    const uint32_t limit;

    constexpr account_resource_add_view(const ::cls_user_account_resource& resource,
                                       const bool only_new, const uint32_t maximum) noexcept
        : entry(resource), exclusive(only_new), limit(maximum) {}
    account_resource_add_view(::cls_user_account_resource&&, bool, uint32_t) = delete;
    account_resource_add_view(const ::cls_user_account_resource&&, bool, uint32_t) = delete;
};

struct account_resource_add_wire final
    : ::cls::native_request_wire<::cls_user_account_resource_add_op> {
    static void encode_request(const account_resource_add_view& input,
                               ::ceph::buffer::list& output);
};

struct account_resource_add_protocol final
    : ::cls::native_status_protocol<::cls_user_account_resource_add_op> {
    using input_type = account_resource_add_view;
    using wire_type = account_resource_add_wire;
    static constexpr auto method = ::cls::user::method::account_resource_add;
};

inline constexpr account_resource_add_protocol add_account_resource {};

struct account_resource_remove_wire final
    : ::cls::native_request_wire<::cls_user_account_resource_rm_op> {
    static void encode_request(std::string_view name, ::ceph::buffer::list& output);
};

struct account_resource_remove_protocol final
    : ::cls::native_status_protocol<::cls_user_account_resource_rm_op> {
    using input_type = std::string_view;
    using wire_type = account_resource_remove_wire;
    static constexpr auto method = ::cls::user::method::account_resource_rm;
};
inline constexpr account_resource_remove_protocol remove_account_resource {};

} // namespace cls::user
