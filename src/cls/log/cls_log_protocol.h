// Log CLS: Nominal native protocols for owning pages and header reads.
// Native timestamp, corruption and continuation policy belongs to the server.
// Please keep these transport types and policies outside Datum's data core.
#pragma once

#include "cls/typed.h"
#include "cls/log/cls_log_ops.h"
#include "include/rados/librados_fwd.hpp"

namespace cls::log {
struct list_protocol final : ::cls::native_read_protocol<ops::list_op, ops::list_ret> {
    static constexpr auto method = ::cls::log::method::list;
};
struct info_protocol final : ::cls::native_read_protocol<ops::info_op, ops::info_ret> {
    static constexpr auto method = ::cls::log::method::info;
};
inline constexpr list_protocol list_entries {};
inline constexpr info_protocol read_info {};

// Native owners and optional output storage survive operation completion.
void append_list(::librados::ObjectReadOperation& operation, const ops::list_op& request,
                 std::vector<entry>& entries, std::string *marker, bool *truncated);
void append_info(::librados::ObjectReadOperation& operation, const ops::info_op& request,
                 header *destination);
} // namespace cls::log
