// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "delete_bucket_metadata.h"

#include "rgw_bucket.h"
#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "rgw_zone.h"
#include "salad/implementation/policy.h"

#ifdef WITH_RADOSGW_RADOS
#include "salad/attachment/rados/rgw_bucket_public_access.h"
#include "salad/attachment/rados/rgw_bucket_tags.h"
#endif

namespace rgw::salad::attachment::s3 {

template <bucket_metadata_field Field>
int delete_bucket_metadata<Field>::verify_permission(optional_yield y)
{
  constexpr auto action = Field == bucket_metadata_field::tagging
    ? IAM::s3PutBucketTagging : IAM::s3PutBucketPublicAccessBlock;
  return domain::rgw::authorize_bucket(*this, *s, action);
}

template <bucket_metadata_field Field>
void delete_bucket_metadata<Field>::pre_exec()
{
  // DeletePublicAccessBlock historically has no bucket pre-execution hook:
  if constexpr (Field == bucket_metadata_field::tagging) {
    rgw_bucket_object_pre_exec(s);
  }
}

template <bucket_metadata_field Field>
bool delete_bucket_metadata<Field>::prepare_request(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
    nullptr, nullptr, s->info, s->err, y);
  return 0 <= op_ret;
}

#ifdef WITH_RADOSGW_RADOS
template <bucket_metadata_field Field>
void delete_bucket_metadata<Field>::execute_native(const optional_yield y,
  const std::optional<direct::bucket_binding>& binding)
{
  if (!prepare_request(y)) {
    return;
  }

  auto& rados = s->penv.salad_rados->get();
  if constexpr (Field == bucket_metadata_field::tagging) {
    const auto updated = integration::update_rados_bucket_tags(*this, rados,
      {*s->salad_native_bucket, s->bucket_attrs, std::nullopt}, y, binding);
    op_ret = updated ? 0 : updated.error();
  }

  if constexpr (Field == bucket_metadata_field::public_access) {
    const auto updated = integration::update_rados_bucket_public_access(*this, rados,
      {*s->salad_native_bucket, s->bucket_attrs, std::nullopt}, y, binding);
    op_ret = updated ? 0 : updated.error();
  }
}
#endif

template <bucket_metadata_field Field>
void delete_bucket_metadata<Field>::send_response()
{
  if (!op_ret) {
    op_ret = STATUS_NO_CONTENT;
  }
  set_req_state_err(s, op_ret);
  dump_errno(s);

  if constexpr (Field == bucket_metadata_field::tagging) {
    end_header(s, this, to_mime_type(s->format));
    dump_start(s);
  }

  if constexpr (Field == bucket_metadata_field::public_access) {
    end_header(s, this);
  }
}

template class delete_bucket_metadata<bucket_metadata_field::tagging>;
template class delete_bucket_metadata<bucket_metadata_field::public_access>;

} // namespace rgw::salad::attachment::s3
