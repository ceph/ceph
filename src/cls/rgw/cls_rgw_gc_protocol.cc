// GC CLS: Native framing for borrowed chains, tags and scan requests.
// Encoding finishes synchronously; reply publication transfers complete owners.
// Please keep native wire, errors and cursor policy at this boundary.
#include "cls/rgw/cls_rgw_gc_protocol.h"
#include "cls/rgw/cls_rgw_gc_datum.h"
#include <algorithm>

namespace cls::rgw {
void gc_entry_wire::encode_request(const gc_entry_view& input, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode(input.expiration_secs, output);
#ifdef WITH_CLS_GC_DATUM
    datum_adapter::encode_gc_info(input.info, output);
#else
    input.info.encode(output);
#endif
    ENCODE_FINISH(output);
}
void gc_defer_wire::encode_request(const gc_defer_view& input, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode(input.expiration_secs, output);
    encode(input.tag, output);
    ENCODE_FINISH(output);
}
void gc_remove_wire::encode_request(const std::span<const std::string> tags, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode(static_cast<uint32_t>(tags.size()), output);
    std::ranges::for_each(tags, [&output](const std::string& tag) { encode(tag, output); });
    ENCODE_FINISH(output);
}
void gc_list_wire::encode_request(const gc_list_view& input, ::ceph::buffer::list& output) {
    ENCODE_START(2, 1, output);
    encode(input.marker, output);
    encode(input.max, output);
    encode(input.expired_only, output);
    ENCODE_FINISH(output);
}
int decode_gc_page(const ::ceph::buffer::list& bytes,
                   std::list<::cls_rgw_gc_obj_info>& entries,
                   bool& truncated, std::string& next_marker) {
    auto result = ::cls::decode_reply<gc_list_protocol>(0, bytes);
    if (!result) {
        return result.error();
    }
    entries = std::move(result->entries);
    truncated = result->truncated;
    next_marker = std::move(result->next_marker);
    return 0;
}
} // namespace cls::rgw
