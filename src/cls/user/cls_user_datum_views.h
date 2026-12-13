// User CLS: Borrowed resource views and explicit native wire field selection.
// Datum provides reflection and field traversal; CLS owns framing and policy.
// Please keep this native enrollment outside Datum's pure data mechanisms.

#pragma once

#include "cls/user/cls_user_types.h"
#include "datum/record.h"

namespace cls::user::datum_adapter {
namespace datum = ceph::salad::datum;

struct account_resource_view : datum::view_of<::cls_user_account_resource> {
    using datum::view_of<::cls_user_account_resource>::view_of;
};

// Adding a native member requires an explicit wire compatibility review.
using account_resource_wire = datum::checked_binary_schema<
    ::cls_user_account_resource,
    &::cls_user_account_resource::name,
    &::cls_user_account_resource::path,
    &::cls_user_account_resource::metadata>;

} // namespace cls::user::datum_adapter
