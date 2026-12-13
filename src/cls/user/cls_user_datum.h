// User CLS: A thin native entry for the private Datum wire adapter.
// C++23 callers need neither reflection nor Datum's generated view definitions.
// Please keep native buffers and wire policy at this boundary, outside Datum.

#pragma once

#include "include/buffer.h"
#include <cstdint>

struct cls_user_account_resource;

namespace cls::user::datum_adapter {

void encode_account_resource(const ::cls_user_account_resource& entry,
                              ::ceph::buffer::list& output);

void encode_account_resource_add(const ::cls_user_account_resource& entry,
                                 bool exclusive, uint32_t limit,
                                 ::ceph::buffer::list& output);

} // namespace cls::user::datum_adapter
