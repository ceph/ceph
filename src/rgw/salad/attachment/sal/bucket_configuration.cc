// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/s3/bucket_configuration.h"

#include "rgw_process_env.h"
#include "rgw_acl_s3.h"
#include "salad/implementation/policy.h"

namespace rgw::salad::attachment::s3 {

template <bucket_configuration_field Field, bool Remove>
void bucket_configuration<Field, Remove>::execute(const optional_yield y)
{
#ifdef WITH_RADOSGW_RADOS
  if (s->salad_native_bucket && s->penv.salad_rados) {
    execute_native(y);
    return;
  }
#endif
  const auto parse = [&](const std::string_view document, RGWAccessControlPolicy& policy) {
    if (!s->canned_acl.empty() || s->has_acl_header) {
      if (s->canned_acl.find("bucket") != std::string::npos) {
        s->canned_acl.clear();
      }
      return domain::rgw::create_s3_acl(*s, driver, policy, s->bucket_acl.get_owner());
    }
    return rgw::s3::parse_policy(this, y, driver, document, policy, s->err.message);
  };
  const auto change = prepare_request(y, parse);
  if (!change) {
    return;
  }
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [&] {
    auto& bucket = s->bucket->get_info();
    auto& attrs = s->bucket->get_attrs();
    if (const auto *attributes = std::get_if<domain::rgw::bucket_attribute_change>(&*change)) {
      if (const auto status = domain::rgw::check_bucket_public_access(*this, bucket, attrs, *attributes);
          status < 0) { return status; }
    }
    const auto ret = domain::rgw::apply_bucket_configuration(*change, bucket, attrs, s->err.message);
    if (ret < 0) {
      return ret;
    }
    if constexpr (Remove || Field == bucket_configuration_field::ownership ||
                  Field == bucket_configuration_field::website ||
                  Field == bucket_configuration_field::object_lock) {
      return s->bucket->put_info(this, false, real_time(), y);
    }
    return s->bucket->merge_and_store_attrs(this, attrs, y);
  }, y);
}

template void bucket_configuration<bucket_configuration_field::policy>::execute(optional_yield);
template void bucket_configuration<bucket_configuration_field::policy, true>::execute(optional_yield);
template void bucket_configuration<bucket_configuration_field::acl>::execute(optional_yield);
template void bucket_configuration<bucket_configuration_field::encryption>::execute(optional_yield);
template void bucket_configuration<bucket_configuration_field::encryption, true>::execute(optional_yield);
template void bucket_configuration<bucket_configuration_field::ownership>::execute(optional_yield);
template void bucket_configuration<bucket_configuration_field::ownership, true>::execute(optional_yield);
template void bucket_configuration<bucket_configuration_field::website>::execute(optional_yield);
template void bucket_configuration<bucket_configuration_field::website, true>::execute(optional_yield);
template void bucket_configuration<bucket_configuration_field::object_lock>::execute(optional_yield);

} // namespace rgw::salad::attachment::s3
