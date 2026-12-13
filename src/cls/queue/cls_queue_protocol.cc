// Queue CLS: Preserve native frames while encoding borrowed payloads and cursors.
// Complete owning replies publish by move; no execution or storage policy lives here.
// Please keep native codecs and buffers at this boundary, outside Datum.
#include "cls/queue/cls_queue_protocol.h"
#include <algorithm>

namespace {
void encode_entries(const std::span<const ::ceph::buffer::list> entries,
                    ::ceph::buffer::list& output) {
    encode(static_cast<uint32_t>(entries.size()), output);
    std::ranges::for_each(entries, [&output](const auto& entry) { encode(entry, output); });
}
}
namespace cls::queue {
void list_wire::encode_request(const list_view& input, ::ceph::buffer::list& output) {
    ENCODE_START(2, 1, output);
    encode(input.max, output);
    encode(input.start_marker, output);
    encode(input.end_marker, output);
    ENCODE_FINISH(output);
}
void enqueue_wire::encode_request(const std::span<const ::ceph::buffer::list> input, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode_entries(input, output);
    ENCODE_FINISH(output);
}
void remove_wire::encode_request(const std::string_view marker, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode(marker, output);
    ENCODE_FINISH(output);
}
int decode_page(const ::ceph::buffer::list& bytes, std::vector<::cls_queue_entry>& entries,
                bool *truncated, std::string& marker) {
    auto result = ::cls::decode_reply<list_protocol>(0, bytes);
    if (!result) {
        return result.error();
    }
    entries = std::move(result->entries);
    *truncated = result->is_truncated;
    marker = std::move(result->next_marker);
    return 0;
}
} // namespace cls::queue
namespace cls::tpc_queue {
void commit_wire::encode_request(const commit_view& input, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    encode(input.id, output);
    encode_entries(input.entries, output);
    ENCODE_FINISH(output);
}
void remove_wire::encode_request(const remove_view& input, ::ceph::buffer::list& output) {
    ENCODE_START(2, 1, output);
    encode(input.end_marker, output);
    encode(input.entries_to_remove, output);
    ENCODE_FINISH(output);
}
} // namespace cls::tpc_queue
