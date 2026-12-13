// Log CLS: Publish complete native replies through the shared typed boundary.
// Compatibility helpers retain optional outputs and their native error channel.
// Please keep native lifetimes and publication policy outside Datum.
#include "cls/log/cls_log_protocol.h"
#include "cls/typed_client.h"

namespace cls::log {
void append_list(::librados::ObjectReadOperation& operation, const ops::list_op& request,
                 std::vector<entry>& entries, std::string *marker, bool *truncated) {
    ::cls::append_reply(operation, list_entries, request,
        ::cls::page_destination {entries, marker, truncated}, nullptr);
}
void append_info(::librados::ObjectReadOperation& operation, const ops::info_op& request,
                 header *destination) {
    static_assert(std::is_nothrow_move_assignable_v<header>);
    ::cls::append_reply(operation, read_info, request,
        [destination](ops::info_ret&& reply) noexcept {
            if (destination) {
                *destination = std::move(reply.header);
            }
        }, nullptr);
}
} // namespace cls::log
