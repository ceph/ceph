// Timeindex CLS: Publish a complete owning page without a second list copy.
// Compatibility helpers retain optional outputs and their native error channel.
// Please keep native lifetimes and publication policy outside Datum.
#include "cls/timeindex/cls_timeindex_protocol.h"
#include "cls/typed_client.h"
#include "cls/timeindex/cls_timeindex_client.h"

void TimeindexListCtx::handle_completion(const int status, ::ceph::buffer::list& bytes) {
    auto result = ::cls::detail::decode_completion<::cls::timeindex::list_protocol>(status, bytes);
    if (!result) {
        return;
    }
    if (entries) {
        *entries = std::move(result->entries);
    }
    if (marker) {
        *marker = std::move(result->marker);
    }
    if (truncated) {
        *truncated = result->truncated;
    }
}

namespace cls::timeindex {
void encode_add(const std::list<::cls_timeindex_entry>& entries,
                ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode(entries, output);
    ENCODE_FINISH(output);
}

void encode_add(const ::cls_timeindex_entry& entry, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode(uint32_t {1}, output);
    entry.encode(output);
    ENCODE_FINISH(output);
}

void encode_add(const ::utime_t& timestamp, const std::string& name,
                const ::ceph::buffer::list& value, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode(uint32_t {1}, output);
    {
        ENCODE_START(1, 1, output);
        encode(timestamp, output);
        encode(name, output);
        encode(value, output);
        ENCODE_FINISH(output);
    }
    ENCODE_FINISH(output);
}

void append_list(::librados::ObjectReadOperation& operation,
                 const ::cls_timeindex_list_op& request,
                 std::list<::cls_timeindex_entry>& entries,
                 std::string *marker, bool *truncated) {
    ::cls::append_reply(operation, list_entries, request,
        ::cls::page_destination {entries, marker, truncated}, nullptr);
}
} // namespace cls::timeindex
