// Cmpomap CLS: Nominal status-only profiles for native comparison requests.
// ADL encoding preserves the existing comparison and versioned-wire policy.
// Please keep native comparison types and effects outside Datum's data core.

#pragma once

#include "cls/typed_status.h"
#include "cls/cmpomap/ops.h"

namespace cls::cmpomap {

struct cmp_vals_protocol final : ::cls::native_status_protocol<cmp_vals_op> {
    static constexpr auto method = ::cls::cmpomap::method::cmp_vals;
};
struct cmp_set_vals_protocol final : ::cls::native_status_protocol<cmp_set_vals_op> {
    static constexpr auto method = ::cls::cmpomap::method::cmp_set_vals;
};
struct cmp_rm_keys_protocol final : ::cls::native_status_protocol<cmp_rm_keys_op> {
    static constexpr auto method = ::cls::cmpomap::method::cmp_rm_keys;
};

inline constexpr cmp_vals_protocol compare_values {};
inline constexpr cmp_set_vals_protocol compare_and_set {};
inline constexpr cmp_rm_keys_protocol compare_and_remove {};

} // namespace cls::cmpomap
