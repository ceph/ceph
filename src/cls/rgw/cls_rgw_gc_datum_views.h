// GC CLS: Generated borrowing views and explicit native wire lenses.
// Datum supplies reflection; GC owns the non-aggregate record and field order.
// Please keep native type enrollment and version policy outside Datum's core.
#pragma once
#include "cls/rgw/cls_rgw_types.h"
#include "datum/record.h"

namespace cls::rgw::datum_adapter {
namespace datum = ceph::salad::datum;
struct gc_info_view : datum::view_of<::cls_rgw_gc_obj_info> {
public:
    using datum::view_of<::cls_rgw_gc_obj_info>::view_of;
};
using gc_fields = datum::field_order<
    datum::member_lens<&::cls_rgw_gc_obj_info::tag> {},
    datum::member_lens<&::cls_rgw_gc_obj_info::chain> {},
    datum::member_lens<&::cls_rgw_gc_obj_info::time> {}>;
} // namespace cls::rgw::datum_adapter
