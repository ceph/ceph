// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_MULTIPART_MARKER_H
 #define CEPH_RGW_MULTIPART_MARKER_H

#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>
#include <variant>

namespace rgw::multipart {

inline constexpr std::string_view continuation_prefix = "MPUv1.";

// Recognition is backend independent and needs no native cursor codec.
[[nodiscard]] constexpr auto upload_marker_version(const std::string_view text) noexcept
    -> std::optional<std::string_view>
{
    if (!text.starts_with("MPUv")) {
        return std::nullopt;
    }
    const auto separator = text.find('.', 4);
    if (std::string_view::npos == separator) {
        return std::nullopt;
    }
    const auto version = text.substr(4, separator - 4);
    if (version.empty() || '0' == version.front()) {
        return std::nullopt;
    }
    for (const char digit : version) {
        if ('0' > digit || '9' < digit) {
            return std::nullopt;
        }
    }
    return version;
}

struct listing_start final {
    bool operator==(const listing_start&) const = default;
};

struct key_marker final
{
    std::string key;

public:
    bool operator==(const key_marker&) const = default;

};

struct upload_id_selection final
{
    std::string key;
    std::string upload_id;

public:
    bool operator==(const upload_id_selection&) const = default;

};

struct upload_continuation final
{
    std::string key;
    std::uint64_t initiated_ns = 0;
    std::string upload_id;
    bool inclusive = false;
    std::optional<std::string> raw_id_bound;

public:
    bool operator==(const upload_continuation&) const = default;

};

using upload_marker = std::variant<listing_start, key_marker,
                                   upload_id_selection, upload_continuation>;

// Resolve before constructing a physical metadata name. A missing key ignores
// every upload-ID marker, including malformed versioned input.
[[nodiscard]] auto parse_upload_marker(
    std::string_view key, std::string_view upload_id) noexcept
    -> std::expected<upload_marker, int>;

// The key remains in NextKeyMarker. The caller supplies the available request
// budget for the encoded ID component; this operation grants no authority.
[[nodiscard]] auto encode_upload_continuation(
    const upload_continuation& continuation, std::size_t maximum_bytes) noexcept
    -> std::expected<std::string, int>;

// Preserve other request-target bytes, replace both marker arguments, and return
// the available encoded key/ID payload within the frontend's actual target limit.
[[nodiscard]] std::size_t continuation_request_budget(
    std::string_view request_target, std::size_t target_limit) noexcept;

} // namespace rgw::multipart

#endif
