// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_CLS_RGW_SALAD_INDEX_H
 #define CEPH_CLS_RGW_SALAD_INDEX_H

#include "cls_rgw_ops.h"
#include "rgw/salad/include/codec/index_mutation.h"

namespace rgw::salad::index {

inline constexpr auto initialize_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_index_init_v6"};
inline constexpr auto fence_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_index_fence_v6"};
inline constexpr auto mutate_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_index_mutate_v6"};
inline constexpr auto prune_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_index_prune_v6"};
inline constexpr std::uint64_t minimum_native_reply_bytes = 11;

using native_completion = std::pair<std::int32_t, reply>;

} // namespace rgw::salad::index

#endif // CEPH_CLS_RGW_SALAD_INDEX_H
