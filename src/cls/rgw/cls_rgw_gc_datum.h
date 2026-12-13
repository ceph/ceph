// GC CLS: A native entry into the private C++26 Datum field adapter.
// Ordinary callers do not import reflection; CLS owns framing and field order.
// Please keep native buffers and GC policy outside Datum's pure mechanisms.
#pragma once
#include "include/buffer.h"
struct cls_rgw_gc_obj_info;
namespace cls::rgw::datum_adapter {
void encode_gc_info(const ::cls_rgw_gc_obj_info& info, ::ceph::buffer::list& output);
}
