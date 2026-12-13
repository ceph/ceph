// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_multipart_marker.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <climits>
#include <concepts>
#include <iterator>
#include <limits>
#include <new>
#include <span>
#include <stdexcept>

#include "common/armor.h"
#include "datum/bytes.h"

namespace rgw::multipart {

namespace datum = ceph::salad::datum;

namespace {

constexpr std::uint8_t inclusive_flag = 1;
constexpr std::uint8_t raw_bound_flag = 2;
constexpr std::uint8_t allowed_flags = inclusive_flag | raw_bound_flag;
constexpr std::size_t fixed_payload_bytes = 13;

constexpr int url_sextet(const char value) noexcept
{
    if ('A' <= value && 'Z' >= value) {
        return value - 'A';
    }
    if ('a' <= value && 'z' >= value) {
        return 26 + value - 'a';
    }
    if ('0' <= value && '9' >= value) {
        return 52 + value - '0';
    }
    if ('-' == value) {
        return 62;
    }
    if ('_' == value) {
        return 63;
    }

    return -1;
}

auto decode_payload(const std::string_view text) -> std::expected<std::string, int>
{
    if (text.size() > INT_MAX) {
        return std::unexpected {-E2BIG};
    }
    const auto remainder = text.size() % 4;
    if (text.empty() || 1 == remainder ||
        !std::ranges::all_of(text, [](const char value) { return 0 <= url_sextet(value); })) {
        return std::unexpected {-EINVAL};
    }
    const auto unused_mask = 2 == remainder ? 0xF : 3 == remainder ? 0x3 : 0;
    if (url_sextet(text.back()) & unused_mask) {
        return std::unexpected {-EINVAL};
    }
    const auto padded_size = text.size() + (4 - remainder) % 4;
    if (padded_size > INT_MAX) {
        return std::unexpected {-E2BIG};
    }
    const auto decoded_size = text.size() / 4 * 3 + (remainder ? remainder - 1 : 0);
    if (fixed_payload_bytes > decoded_size) {
        return std::unexpected {-EINVAL};
    }
    std::string padded {text};
    padded.resize(padded_size, '=');
    std::string payload(decoded_size, '\0');
    const auto count = ::ceph_unarmor(
        payload.data(), payload.data() + payload.size(),
        padded.data(), padded.data() + padded.size());
    if (0 > count || decoded_size != static_cast<std::size_t>(count)) {
        return std::unexpected {-EINVAL};
    }

    return payload;
}

template <std::unsigned_integral Integer>
void append_integer(std::string& bytes, const Integer value)
{
    for (std::size_t index = 0; sizeof(Integer) > index; ++index) {
        const auto shift = 8 * (sizeof(Integer) - index - 1);
        bytes.push_back(std::bit_cast<char>(static_cast<std::uint8_t>(value >> shift)));
    }
}

template <std::unsigned_integral Integer, typename Cursor>
auto read_integer(Cursor& cursor) -> Integer
{
    std::array<char, sizeof(Integer)> bytes;
    cursor.read_into(std::span {bytes});
    Integer value = 0;
    for (const auto byte : bytes) {
        value = (value << 8) | static_cast<unsigned char>(byte);
    }

    return value;
}

auto read_string(auto& cursor) -> std::string
{
    const auto length = read_integer<std::uint32_t>(cursor);
    if (length > cursor.remaining()) {
        throw std::length_error {"multipart marker field exceeds payload"};
    }
    std::string value(length, '\0');
    cursor.read_into(std::span {value.data(), value.size()});

    return value;
}

} // anonymous namespace

auto parse_upload_marker(const std::string_view key,
                         const std::string_view upload_id) noexcept
    -> std::expected<upload_marker, int>
try
{
    if (key.empty()) {
        return listing_start {};
    }
    if (upload_id.empty()) {
        return key_marker {.key = std::string {key}};
    }
    const auto version = upload_marker_version(upload_id);
    if (!version) {
        return upload_id_selection {
            .key = std::string {key}, .upload_id = std::string {upload_id}
        };
    }
    if ("1" != *version) {
        return std::unexpected {-EINVAL};
    }
    auto payload = decode_payload(upload_id.substr(continuation_prefix.size()));
    if (!payload) {
        return std::unexpected {payload.error()};
    }
    const std::array blocks {std::span<const char> {payload->data(), payload->size()}};
    datum::byte_cursor cursor {blocks};
    const auto flags = read_integer<std::uint8_t>(cursor);
    if (flags & ~allowed_flags) {
        return std::unexpected {-EINVAL};
    }
    upload_continuation continuation {
        .key = std::string {key},
        .initiated_ns = read_integer<std::uint64_t>(cursor),
        .upload_id = read_string(cursor),
        .inclusive = 0 != (flags & inclusive_flag)
    };
    if (flags & raw_bound_flag) {
        continuation.raw_id_bound = read_string(cursor);
    }
    if (0 != cursor.remaining()) {
        return std::unexpected {-EINVAL};
    }

    return continuation;
}
catch (const std::bad_alloc&)
{
    return std::unexpected {-ENOMEM};
}
catch (const std::length_error&)
{
    return std::unexpected {-EINVAL};
}
catch (...)
{
    return std::unexpected {-EIO};
}

auto encode_upload_continuation(const upload_continuation& continuation,
                                const std::size_t maximum_bytes) noexcept
    -> std::expected<std::string, int>
try
{
    if (continuation.key.empty()) {
        return std::unexpected {-EINVAL};
    }
    const auto id_size = continuation.upload_id.size();
    const auto raw_size = continuation.raw_id_bound ? continuation.raw_id_bound->size() : 0;
    if (id_size > std::numeric_limits<std::uint32_t>::max() ||
        raw_size > std::numeric_limits<std::uint32_t>::max()) {
        return std::unexpected {-E2BIG};
    }
    const auto payload_size = std::uint64_t {fixed_payload_bytes} + id_size +
        (continuation.raw_id_bound ? std::uint64_t {4} + raw_size : 0);
    const auto padded_size = (payload_size + 2) / 3 * 4;
    const auto wire_size = continuation_prefix.size() + padded_size - (3 - payload_size % 3) % 3;
    if (padded_size > INT_MAX || wire_size > maximum_bytes) {
        return std::unexpected {-E2BIG};
    }
    std::string payload;
    payload.reserve(payload_size);
    append_integer(payload, static_cast<std::uint8_t>(
        (continuation.inclusive ? inclusive_flag : 0) |
        (continuation.raw_id_bound ? raw_bound_flag : 0)));
    append_integer(payload, continuation.initiated_ns);
    append_integer(payload, static_cast<std::uint32_t>(id_size));
    payload.append(continuation.upload_id);
    if (continuation.raw_id_bound) {
        append_integer(payload, static_cast<std::uint32_t>(raw_size));
        payload.append(*continuation.raw_id_bound);
    }
    std::string encoded {continuation_prefix};
    encoded.resize(continuation_prefix.size() + padded_size);
    const auto count = ::ceph_armor(
        encoded.data() + continuation_prefix.size(), encoded.data() + encoded.size(),
        payload.data(), payload.data() + payload.size());
    if (0 > count || padded_size != static_cast<std::size_t>(count)) {
        return std::unexpected {-EIO};
    }
    encoded.resize(wire_size);
    std::ranges::transform(encoded, std::begin(encoded), [](const char value) {
        return '+' == value ? '-' : '/' == value ? '_' : value;
    });

    return encoded;
}
catch (const std::bad_alloc&)
{
    return std::unexpected {-ENOMEM};
}
catch (const std::length_error&)
{
    return std::unexpected {-E2BIG};
}
catch (...)
{
    return std::unexpected {-EIO};
}

std::size_t continuation_request_budget(const std::string_view target, const std::size_t target_limit) noexcept
{
    if (!target_limit || target.size() > target_limit) { return 0; }
    const auto query = target.find('?');
    auto remaining = target_limit;
    auto consume = [&remaining](const std::size_t count) {
        if (count > remaining) { return false; }
        remaining -= count;
        return true;
    };
    if (!consume(target.substr(0, query).size()) ||
        !consume(std::string_view {"?key-marker=&upload-id-marker="}.size())) { return 0; }
    if (query == std::string_view::npos) { return remaining; }
    auto arguments = target.substr(query + 1);
    for (;;) {
        const auto separator = arguments.find('&');
        const auto argument = arguments.substr(0, separator);
        // Noncanonical spellings stay in overhead, so the budget is conservative.
        const auto name = argument.substr(0, argument.find('='));
        if (name != "key-marker" && name != "upload-id-marker" &&
            (!consume(1) || !consume(argument.size()))) { return 0; }
        if (separator == std::string_view::npos) { break; }
        arguments.remove_prefix(separator + 1);
    }
    return remaining;
}

} // namespace rgw::multipart
