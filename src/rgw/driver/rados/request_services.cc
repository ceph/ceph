// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/integration/request_services.h"
#include "salad/integration/request_user.h"

#include "rgw_auth.h"
#include "rgw_rados.h"
#include "rgw_user.h"
#include "services/svc_zone.h"
#include "services/svc_zone_utils.h"

namespace rgw::salad {

request_services bind_request_services(RGWRados& rados)
{
  return {
    .user = [&rados](const DoutPrefixProvider *dpp, const optional_yield& y,
                    const std::string& key, request_user& result) {
      if (!rados.ctl.user) {
        return -EIO;
      }

      const int ret = rados.ctl.user->get_info_by_access_key(
        dpp, key, &result.info, y,
        RGWUserCtl::GetParams().set_attrs(&result.attrs));

      if (ret < 0) {
        return -ERR_INVALID_ACCESS_KEY;
      }

      const int policies = auth::load_account_and_policies(
        dpp, y, rados, result.info, result.attrs, result.account, result.account_attrs,
        result.policies);
      return policies < 0 ? -EPERM : 0;
    },
    .ids = [&rados](const std::uint64_t id) {
      return request_ids {rados.svc.zone_utils->unique_id(id),
        rados.svc.zone_utils->unique_trans_id(id), rados.host_id};
    },
    .limits = [&rados](RGWRateLimitInfo& bucket, RGWRateLimitInfo& user,
                       RGWRateLimitInfo& account, RGWRateLimitInfo& anonymous) {
      const auto& config = rados.svc.zone->get_current_period().get_config();
      bucket = config.bucket_ratelimit;
      user = config.user_ratelimit;
      account = config.account_ratelimit;
      anonymous = config.anon_ratelimit;
    }
  };
}

} // namespace rgw::salad
