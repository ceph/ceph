#include "driver/rados/rgw_multipart_index.h"

#include <cerrno>
#include <new>
#include <stdexcept>
#include <tuple>
#include <utility>

#include "datum/key.h"

namespace rgw::multipart {

namespace {

// A common first byte admits every binary value into Datum's segmented profile.
auto binary_segment(const std::string_view value) -> std::string
{
    std::string segment(1, '\x01');
    segment.append(value);
    return segment;
}

} // anonymous namespace

auto encode_upload_order(const std::string_view key, const std::uint64_t initiated_ns,
                         const std::string_view upload_id) noexcept
    -> std::expected<std::string, int>
try
{
    namespace storage = ceph::salad::datum::key;
    return storage::take_key(storage::compose(
        ordered_upload_prefix, binary_segment(key),
        storage::fixed_width_hexadecimal_segment(initiated_ns), binary_segment(upload_id)));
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

auto decode_upload_order(const std::string_view storage_key) noexcept
    -> std::expected<upload_order_position, int>
try
{
    namespace key = ceph::salad::datum::key;
    auto segments = key::decode<std::string, std::string, std::string, std::string>(storage_key);
    if (!segments) {
        return std::unexpected {-EINVAL};
    }
    auto& [space, object, time_segment, id] = *segments;
    const auto initiated = key::decode_fixed_width_hexadecimal_segment<std::uint64_t>(time_segment);
    if (ordered_upload_prefix != space || !object.starts_with('\x01') ||
        !id.starts_with('\x01') || !initiated) {
        return std::unexpected {-EINVAL};
    }
    object.erase(0, 1);
    id.erase(0, 1);
    return upload_order_position {
        .key = std::move(object), .initiated_ns = *initiated, .upload_id = std::move(id)
    };
}
catch (const std::bad_alloc&)
{
    return std::unexpected {-ENOMEM};
}
catch (...)
{
    return std::unexpected {-EINVAL};
}

auto compile_upload_order_scan(const std::string_view prefix,
                               const std::string_view key_marker,
                               std::string after, const bool inclusive,
                               const bool skip_key_prefix) noexcept
    -> std::expected<upload_order_scan, int>
try
{
    namespace key = ceph::salad::datum::key;
    if ((!key_marker.empty() && !after.empty()) ||
        (inclusive && key_marker.empty() && after.empty()) ||
        (skip_key_prefix && (key_marker.empty() || inclusive))) {
        return std::unexpected {-EINVAL};
    }
    upload_order_scan scan {.prefix = std::string {ordered_upload_prefix}};
    if (!prefix.empty()) {
        scan.prefix = key::prefix(key::keyspace(ordered_upload_prefix),
                                  binary_segment(prefix)).lower().key();
    }
    if (skip_key_prefix) {
        scan.after = key::prefix(key::keyspace(ordered_upload_prefix),
                                  binary_segment(key_marker)).upper().key();
        return scan;
    }
    if (!key_marker.empty()) {
        const auto object = key::compose(ordered_upload_prefix, binary_segment(key_marker));
        // Neither segment boundary is a complete Q key, so an exclusive OMAP
        // seek also includes the first upload at the chosen boundary.
        // Bound the time field, not the object prefix: that prefix also covers
        // keys extended by an escaped NUL.
        scan.after = inclusive ? std::string {key::key_view(object)} :
            key::prefix(object / key::fixed_width_hexadecimal_segment(UINT64_MAX)).upper().key();
        return scan;
    }
    if (!after.empty()) {
        const auto decoded = decode_upload_order(after);
        if (!decoded) {
            return std::unexpected {decoded.error()};
        }
        if (decoded->key.empty() || decoded->upload_id.empty()) {
            return std::unexpected {-EINVAL};
        }
        scan.after = std::move(after);
        scan.inclusive = inclusive;
    }
    return scan;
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

} // namespace rgw::multipart
