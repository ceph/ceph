// FIFO CLS: Borrowed push input and the native accepted-prefix receipt.
// Part framing, admission and execution remain FIFO/neorados policy.
// Please keep these native types and status rules outside Datum's data core.
#pragma once
#include "cls/typed_status.h"
#include "cls/fifo/cls_fifo_ops.h"
#include <functional>
#include <ranges>
#include <string_view>

namespace rados::cls::fifo {
struct push_view final {
    const std::deque<::ceph::buffer::list>& entries;

public:
    constexpr explicit push_view(const std::deque<::ceph::buffer::list>& values) noexcept
        : entries(values) {}
    push_view(std::deque<::ceph::buffer::list>&&) = delete;
    push_view(const std::deque<::ceph::buffer::list>&&) = delete;
};
struct accepted_prefix final { int count; };
struct push_wire final : ::cls::native_request_wire<op::push_part> {
    static void encode_request(const push_view& input, ::ceph::buffer::list& output) {
        const auto lengths = input.entries | std::views::transform(
            [](const auto& entry) { return entry.length(); });
        const auto total = std::ranges::fold_left(lengths, uint64_t {0}, std::plus<> {});
        ENCODE_START(1, 1, output);
        encode(std::string_view {}, output); // Required native, unused tag field.
        encode(input.entries, output);
        encode(total, output);
        ENCODE_FINISH(output);
    }
};
struct push_protocol final {
    using input_type = push_view;
    using request_type = op::push_part;
    using reply_type = void;
    using wire_type = push_wire;
    using completion_type = std::expected<accepted_prefix, int>;
    static constexpr auto method = ::rados::cls::fifo::method::push_part;

    static constexpr completion_type decode_completion(
        const int status, const ::ceph::buffer::list&) noexcept {
        if (status < 0) { return std::unexpected(status); }
        return accepted_prefix {status};
    }
};
} // namespace rados::cls::fifo
