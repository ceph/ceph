#ifndef CEPH_CLS_RGW_SALAD_PUBLICATION_H
 #define CEPH_CLS_RGW_SALAD_PUBLICATION_H

#include "cls_rgw_ops.h"

namespace rgw::salad::publication {

inline constexpr auto initialize_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_direct_init_v1"};
inline constexpr auto prepare_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_direct_prepare_v1"};
inline constexpr auto publish_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_direct_publish_v1"};
inline constexpr auto erase_batch_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_direct_erase_v1"};
inline constexpr auto claim_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_direct_claim_v1"};
inline constexpr auto list_method = ClsMethod<RdTag, cls::rgw::ClassId> {"salad_direct_list_v1"};
inline constexpr auto metadata_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_direct_metadata_v1"};
inline constexpr auto retire_method = ClsMethod<RdWrTag, cls::rgw::ClassId> {"salad_direct_retire_v1"};

} // namespace rgw::salad::publication

#endif // CEPH_CLS_RGW_SALAD_PUBLICATION_H
