// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "salad/attachment/rados/rgw_object_acl.h"

#include "driver/rados/account.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_user.h"
#include "services/svc_user.h"
#include "services/svc_zone.h"
#include "rgw_acl_s3.h"
#include "rgw_auth.h"
#include "rgw_common.h"

namespace rgw::salad::integration {

int object_acl_policy_for(const DoutPrefixProvider& dpp, RGWRados& rados,
                          req_state& request, const ACLOwner& owner,
                          const std::string_view document,
                          RGWAccessControlPolicy& policy, const optional_yield y)
{
  if (request.has_acl_header && !request.canned_acl.empty()) {
    return -ERR_INVALID_REQUEST;
  }

  if (!request.has_acl_header && !request.canned_acl.empty()) {
    return rgw::s3::create_canned_acl(
      owner, request.bucket_owner, request.bucket_object_ownership,
      request.canned_acl, policy, request.err.message);
  }

  const auto display_name = [&](const rgw_owner& id, std::string& name) {
    // Authentication already established this principal's existence and name:
    if (request.auth.identity && !request.auth.identity->is_anonymous() &&
        !request.owner.empty() && request.owner.id == id) {
      name = request.owner.display_name;
      return 0;
    }
    return std::visit(fu2::overload(
      [&](const rgw_user& uid) {
        RGWUserInfo info;
        const auto ret = rados.ctl.user->get_info_by_uid(&dpp, uid, &info, y);
        if (ret >= 0) {
          name = std::move(info.display_name);
        }
        return ret;
      },
      [&](const rgw_account_id& account_id) {
        RGWAccountInfo info;
        std::map<std::string, buffer::list> attrs;
        RGWObjVersionTracker version;
        ceph::real_time mtime;
        const auto ret = rgwrados::account::read(
          &dpp, y, *rados.svc.sysobj, rados.svc.zone->get_zone_params(),
          account_id, info, attrs, mtime, version);
        if (ret >= 0) {
          name = std::move(info.name);
        }
        return ret;
      }), id);
  };
  const auto by_email = [&](const std::string_view email, ACLOwner& grantee) {
    RGWUID uid;
    const auto ret = rados.svc.user->read_email_index(&dpp, y, email, uid);
    if (ret < 0) {
      return ret;
    }
    grantee.id = parse_owner(uid.id);
    return display_name(grantee.id, grantee.display_name);
  };
  const rgw::s3::acl_identity_source identities {display_name, by_email};

  if (request.has_acl_header) {
    return rgw::s3::create_policy_from_headers(
      identities, owner, *request.info.env, policy);
  }
  return rgw::s3::parse_policy(
    &dpp, identities, document, policy, request.err.message);
}

int bucket_acl_policy_for(const DoutPrefixProvider& dpp, RGWRados& rados,
  req_state& request, const ACLOwner& owner, const std::string_view document,
  RGWAccessControlPolicy& policy, const optional_yield y)
{
  // Bucket-specific canned ACLs retain the existing private bucket policy:
  if (request.canned_acl.find("bucket") != std::string::npos) {
    request.canned_acl.clear();
    if (!request.has_acl_header) {
      return rgw::s3::create_canned_acl(owner, request.bucket_owner,
        request.bucket_object_ownership, request.canned_acl, policy, request.err.message);
    }
  }
  return object_acl_policy_for(dpp, rados, request, owner, document, policy, y);
}

} // namespace rgw::salad::integration
