// RGW CLS: Borrowed native record observations and encoded-key coverage.
// Datum supplies pure geometry and reflection; CLS chooses records and policy.
// Please keep this native enrollment at the boundary, outside Datum's core.
#pragma once

#include "cls/rgw/cls_rgw_types.h"
#include "datum/record.h"
#include "datum/key.h"
#include <optional>
#include <string>

namespace cls::rgw::datum_adapter {
namespace datum = ceph::salad::datum;

struct bucket_entry_view : datum::view_of<::rgw_bucket_dir_entry> {
    using datum::view_of<::rgw_bucket_dir_entry>::view_of;
};

struct olh_entry_view : datum::view_of<::rgw_bucket_olh_entry> {
    using datum::view_of<::rgw_bucket_olh_entry>::view_of;
};

// The native prefix survives this view. Only its exclusive upper key is owned.
struct index_prefix_view final {
    using domain_type = datum::key::byte_string_domain;
    using boundary = datum::interval::boundary_ref<domain_type>;

    const std::string& prefix;
    std::optional<std::string> upper_key;

    constexpr explicit index_prefix_view(const std::string& prefix)
        : prefix(prefix), upper_key(domain_type::prefix_upper_bound(prefix)) {}
    index_prefix_view(std::string&&) = delete;
    index_prefix_view(const std::string&&) = delete;

    constexpr boundary lower() const & noexcept { return boundary::closed(prefix); }
    constexpr boundary upper() const & noexcept {
        return upper_key ? boundary::open(*upper_key) : boundary::positive_infinity();
    }
    boundary lower() const && = delete;
    boundary upper() const && = delete;
};

} // namespace cls::rgw::datum_adapter
