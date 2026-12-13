// FoundationDB selector adaptation. Execution, budgets, and key formats remain native.
#ifndef CEPH_RGW_DATUM_ADAPTERS_FDB_DATUM_H
#define CEPH_RGW_DATUM_ADAPTERS_FDB_DATUM_H

#include "datum/key.h"
#include "rgw/fdb/base.h"

#include <concepts>
#include <type_traits>

#include <stdexcept>

namespace ceph::salad::datum::fdb {

// Finite bounds are explicit: unbounded catalog authority is a consumer decision.
// Native options are preserved, including result_limit == 0 meaning unlimited.
template <interval::interval_view IntervalT>
requires std::same_as<typename std::remove_cvref_t<IntervalT>::domain_type, key::byte_string_domain>
auto select(const IntervalT& interval, const ::ceph::libfdb::query::query_options options = {})
    -> ::ceph::libfdb::select
{
    if (!interval::is_finite(interval.lower()) || !interval::is_finite(interval.upper())) {
        throw std::invalid_argument {"FDB selection requires finite byte-key bounds"};
    }
    auto result =
        ::ceph::libfdb::select {interval.lower().key(), interval.upper().key(),
                                interval.lower().inclusive(), interval.upper().inclusive()};
    result.options = options;

    return result;
}

} // namespace ceph::salad::datum::fdb

#endif // CEPH_RGW_DATUM_ADAPTERS_FDB_DATUM_H
