// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/s3/put_bucket_metadata.h"
#include "salad/attachment/s3/delete_bucket_metadata.h"

#include "rgw_process_env.h"
#include "salad/implementation/bucket_versioning.h"

#include <utility>

namespace rgw::salad::attachment::s3 {

template <bucket_metadata_field Field>
void delete_bucket_metadata<Field>::execute(optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket && s->penv.salad_rados) {
    execute_native(y);
    return;
  }
#endif
  if (!prepare_request(y)) {
    return;
  }

  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    constexpr auto attribute = Field == bucket_metadata_field::tagging
      ? RGW_ATTR_TAGS : RGW_ATTR_PUBLIC_ACCESS;
    s->bucket->get_attrs().erase(attribute);
    return s->bucket->put_info(this, false, real_time(), y);
  }, y);
}

template void delete_bucket_metadata<bucket_metadata_field::tagging>::execute(optional_yield);
template void delete_bucket_metadata<bucket_metadata_field::public_access>::execute(optional_yield);

void put_bucket_tagging::execute(optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket && s->penv.salad_rados) {
    execute_native(y);
    return;
  }
#endif
  const auto tags = prepare_request(y);
  if (!tags) {
    return;
  }

  bufferlist encoded;
  tags->encode(encoded);
  rgw::sal::Attrs attrs;
  attrs.emplace(RGW_ATTR_TAGS, std::move(encoded));
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [&] {
    return s->bucket->merge_and_store_attrs(this, attrs, y);
  }, y);
}

void put_public_access_block::execute(optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket && s->penv.salad_rados) {
    execute_native(y);
    return;
  }
#endif
  const auto configuration = prepare_request(y);
  if (!configuration) {
    return;
  }

  bufferlist encoded;
  configuration->encode(encoded);
  rgw::sal::Attrs attrs;
  attrs.emplace(RGW_ATTR_PUBLIC_ACCESS, std::move(encoded));
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [&] {
    return s->bucket->merge_and_store_attrs(this, attrs, y);
  }, y);
}

void put_bucket_versioning::execute(optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket && s->penv.salad_rados) {
    execute_native(y);
    return;
  }
#endif
  const auto change = prepare_request(s->get_bucket_info(), y);
  if (!change) {
    return;
  }

  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [&] {
    auto& bucket = s->bucket->get_info();
    const auto refreshed = operation::plan_bucket_versioning_change(
      domain::rgw::bucket_versioning_snapshot_for(bucket), *change, s->mfa_verified);
    if (!refreshed) {
      return reject(refreshed.error());
    }
    if (!refreshed->write_required) {
      return 0;
    }

    const auto& next = refreshed->next;
    bucket.flags &= ~(BUCKET_VERSIONED | BUCKET_VERSIONS_SUSPENDED | BUCKET_MFA_ENABLED);
    if (operation::versioned(next)) { bucket.flags |= BUCKET_VERSIONED; }
    if (next.state == operation::bucket_versioning_state::suspended) {
      bucket.flags |= BUCKET_VERSIONS_SUSPENDED;
    }
    if (next.mfa_delete) { bucket.flags |= BUCKET_MFA_ENABLED; }
    return s->bucket->put_info(this, false, real_time(), y);
  }, y);
}

} // namespace rgw::salad::attachment::s3
