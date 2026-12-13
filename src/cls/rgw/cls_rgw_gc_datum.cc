// GC CLS: Compile-time Datum lenses observe a borrowed native chain record.
// This non-aggregate native record has an explicitly selected wire field order.
// Please keep version envelopes and native types here, outside Datum's core.
#include "cls/rgw/cls_rgw_gc_datum.h"
#include "cls/rgw/cls_rgw_gc_datum_views.h"

namespace cls::rgw::datum_adapter {
void encode_gc_info(const ::cls_rgw_gc_obj_info& info, ::ceph::buffer::list& output) {
    ENCODE_START(1, 1, output);
    gc_fields::observe(info, [&output](const auto& field) {
        using ::ceph::encode;
        encode(field, output);
    });
    ENCODE_FINISH(output);
}
} // namespace cls::rgw::datum_adapter
