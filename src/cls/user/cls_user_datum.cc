// User CLS: Encode a borrowed Datum resource view into the existing CLS frame.
// This private C++26 adapter leaves method execution and storage policy native.
// Please keep native buffers, version envelopes and metadata out of Datum.

#include "cls/user/cls_user_datum.h"
#include "cls/user/cls_user_datum_views.h"

namespace cls::user::datum_adapter {

void encode_account_resource(const ::cls_user_account_resource& entry,
                              ::ceph::buffer::list& output)
{
    ENCODE_START(1, 1, output);
    account_resource_wire::fields::observe(entry, [&output](const auto& field) {
        using ::ceph::encode;
        encode(field, output);
    });
    ENCODE_FINISH(output);
}

void encode_account_resource_add(const ::cls_user_account_resource& entry,
                                 const bool exclusive, const uint32_t limit,
                                 ::ceph::buffer::list& output)
{
    ENCODE_START(1, 1, output);
    encode_account_resource(entry, output);
    encode(exclusive, output);
    encode(limit, output);
    ENCODE_FINISH(output);
}

} // namespace cls::user::datum_adapter
