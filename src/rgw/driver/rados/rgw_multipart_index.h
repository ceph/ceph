#ifndef CEPH_RGW_MULTIPART_INDEX_H
 #define CEPH_RGW_MULTIPART_INDEX_H

#include <cstdint>
#include <expected>
#include <string>
#include <string_view>

namespace rgw::multipart {

inline constexpr std::string_view ordered_upload_prefix = "\x80" "3008_";

struct upload_order_position final
{
    std::string key;
    std::uint64_t initiated_ns = 0;
    std::string upload_id;

public:
    bool operator==(const upload_order_position&) const = default;
};

[[nodiscard]] auto encode_upload_order(
    std::string_view key, std::uint64_t initiated_ns, std::string_view upload_id) noexcept
    -> std::expected<std::string, int>;

// Accept only the canonical native tuple spelling.
[[nodiscard]] auto decode_upload_order(std::string_view storage_key) noexcept
    -> std::expected<upload_order_position, int>;

// Physical OMAP prefix and lower bound.
struct upload_order_scan final
{
    std::string prefix;
    std::string after;
    bool inclusive = false;
};

// A logical-key bound skips or includes the whole key group; a native tuple
// bound addresses one upload. The two bounds are mutually exclusive. Consume
// an owned tuple cursor so a decoded request can transfer its storage.
// skip_key_prefix excludes the entire key_marker prefix and forbids inclusion.
[[nodiscard]] auto compile_upload_order_scan(
    std::string_view prefix, std::string_view key_marker,
    std::string after, bool inclusive, bool skip_key_prefix = false) noexcept
    -> std::expected<upload_order_scan, int>;

} // namespace rgw::multipart

#endif
