// Timeindex CLS: Nominal native protocol for an owning timestamp-index page.
// Native timestamp, opaque payload and cursor policies remain server choices.
// Please keep these transport types and policies outside Datum's data core.
#pragma once

#include "cls/typed.h"
#include "cls/timeindex/cls_timeindex_ops.h"
#include "include/rados/librados_fwd.hpp"

namespace cls::timeindex {
// These inputs are encoded synchronously; no intermediate native owner is built.
void encode_add(const std::list<::cls_timeindex_entry>& entries,
                ::ceph::buffer::list& output);
void encode_add(const ::cls_timeindex_entry& entry, ::ceph::buffer::list& output);
void encode_add(const ::utime_t& timestamp, const std::string& name,
                const ::ceph::buffer::list& value, ::ceph::buffer::list& output);

struct list_protocol final
    : ::cls::native_read_protocol<::cls_timeindex_list_op, ::cls_timeindex_list_ret> {
    static constexpr auto method = ::cls::timeindex::method::list;
};
inline constexpr list_protocol list_entries {};

// Native owners and optional output storage survive operation completion.
void append_list(::librados::ObjectReadOperation& operation,
                 const ::cls_timeindex_list_op& request,
                 std::list<::cls_timeindex_entry>& entries,
                 std::string *marker, bool *truncated);
} // namespace cls::timeindex
