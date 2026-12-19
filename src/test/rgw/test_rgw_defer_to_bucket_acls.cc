// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <optional>
#include <string>
#include <utility>
#include <variant>

#include <boost/intrusive_ptr.hpp>

#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "rgw_acl.h"
#include "rgw_acl_types.h"
#include "rgw_auth.h"
#include "rgw_common.h"
#include "rgw_iam_policy.h"

using rgw::auth::Identity;
using rgw::auth::Principal;

namespace {

constexpr const char* OWNER = "bucket-owner";
constexpr const char* GRANTEE = "grantee";

constexpr uint32_t OBJECT_PERMS[] = {
  RGW_PERM_READ, RGW_PERM_WRITE, RGW_PERM_READ_ACP, RGW_PERM_WRITE_ACP
};

// A local user: what an ACL grants it is looked up by its id.
class TestUser : public Identity {
  const std::string id;
public:
  explicit TestUser(std::string id) : id(std::move(id)) {}

  ACLOwner get_aclowner() const override { return {}; }
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider*,
                                  const aclspec_t& aclspec) const override {
    const auto iter = aclspec.find(id);
    return (iter != aclspec.end()) ? iter->second : 0;
  }
  bool is_admin() const override { return false; }
  bool is_owner_of(const rgw_owner& o) const override {
    const auto* user = std::get_if<rgw_user>(&o);
    return user && *user == rgw_user(id);
  }
  bool is_root() const override { return false; }
  uint32_t get_perm_mask() const override { return RGW_PERM_FULL_CONTROL; }
  void to_str(std::ostream& out) const override { out << id; }
  bool is_identity(const Principal&) const override { return false; }
  uint32_t get_identity_type() const override { return TYPE_RGW; }
  std::optional<rgw::ARN> get_caller_identity() const override {
    return std::nullopt;
  }
  std::string get_acct_name() const override { return {}; }
  std::string get_subuser() const override { return {}; }
  const std::string& get_tenant() const override {
    static const std::string no_tenant;
    return no_tenant;
  }
  const std::optional<RGWAccountInfo>& get_account() const override {
    static const std::optional<RGWAccountInfo> no_account;
    return no_account;
  }
};

class DeferToBucketAcls : public ::testing::Test {
protected:
  boost::intrusive_ptr<CephContext> cct;
  RGWBucketInfo bucket_info;
  // the object's ACL grants nothing beyond its owner's full control
  RGWAccessControlPolicy object_acl;

  DeferToBucketAcls() {
    cct.reset(new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
    object_acl.create_default(rgw_user(OWNER), OWNER);
  }

  static RGWAccessControlPolicy bucket_acl_granting(const char* user,
                                                    uint32_t perm) {
    RGWAccessControlPolicy acl;
    acl.create_default(rgw_user(OWNER), OWNER);
    ACLGrant grant;
    grant.set_canon(rgw_user(user), user, perm);
    acl.get_acl().add_grant(grant);
    return acl;
  }

  bool object_allowed(Identity& identity, uint8_t mode,
                      const RGWAccessControlPolicy& bucket_acl,
                      const RGWAccessControlPolicy& obj_acl, uint32_t perm,
                      uint32_t perm_mask = RGW_PERM_FULL_CONTROL) {
    const rgw::IAM::Environment env;
    perm_state ps(cct.get(), env, &identity, bucket_info,
                  rgw::s3::ObjectOwnership::ObjectWriter, perm_mask, mode,
                  nullptr /* referer */, false /* request_payer */);
    const NoDoutPrefix dpp(cct.get(), ceph_subsys_rgw);
    return verify_object_permission_no_policy(&dpp, &ps, {} /* user_acl */,
                                              bucket_acl, obj_acl, perm);
  }
};

} // anonymous namespace

TEST_F(DeferToBucketAcls, ConfigValueSelectsMode)
{
  const std::pair<std::string, int> cases[] = {
    {"", 0},
    {"recurse", RGW_DEFER_TO_BUCKET_ACLS_RECURSE},
    {"full_control", RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL},
    {"full-control", 0},
  };
  for (const auto& [value, mode] : cases) {
    cct->_conf.set_val_or_die("rgw_defer_to_bucket_acls", value);
    RGWEnv env;
    env.init(cct.get());
    EXPECT_EQ(mode, env.get_defer_to_bucket_acls()) << "'" << value << "'";
  }
}

TEST_F(DeferToBucketAcls, PermStateKeepsFullControlMode)
{
  TestUser grantee(GRANTEE);
  const rgw::IAM::Environment env;
  perm_state ps(cct.get(), env, &grantee, bucket_info,
                rgw::s3::ObjectOwnership::ObjectWriter, RGW_PERM_FULL_CONTROL,
                RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL, nullptr, false);
  EXPECT_EQ(RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL, ps.defer_to_bucket_acls);
}

TEST_F(DeferToBucketAcls, FullControlModeNeedsBucketFullControl)
{
  TestUser grantee(GRANTEE);
  // a bucket grant of one permission does not reach the objects
  for (const auto granted : OBJECT_PERMS) {
    const auto bucket_acl = bucket_acl_granting(GRANTEE, granted);
    EXPECT_FALSE(object_allowed(grantee, RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL,
                                bucket_acl, object_acl, granted))
        << "bucket grant " << granted;
  }
  // a bucket grant of full control reaches every object permission
  const auto full = bucket_acl_granting(GRANTEE, RGW_PERM_FULL_CONTROL);
  for (const auto perm : OBJECT_PERMS) {
    EXPECT_TRUE(object_allowed(grantee, RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL,
                               full, object_acl, perm))
        << "perm " << perm;
  }
}

TEST_F(DeferToBucketAcls, FullControlModeIgnoresPublicReadBucket)
{
  TestUser anonymous(RGW_USER_ANON_ID);
  RGWAccessControlPolicy bucket_acl;
  bucket_acl.create_default(rgw_user(OWNER), OWNER);
  ACLGrant grant;
  grant.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ);
  bucket_acl.get_acl().add_grant(grant);
  EXPECT_FALSE(object_allowed(anonymous, RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL,
                              bucket_acl, object_acl, RGW_PERM_READ));
  // the recurse mode lets the bucket's grant decide
  EXPECT_TRUE(object_allowed(anonymous, RGW_DEFER_TO_BUCKET_ACLS_RECURSE,
                             bucket_acl, object_acl, RGW_PERM_READ));
}

TEST_F(DeferToBucketAcls, FullControlModeNeedsFullMask)
{
  // a user whose mask is narrower than full control does not hold the
  // bucket's full control grant
  TestUser grantee(GRANTEE);
  const auto full = bucket_acl_granting(GRANTEE, RGW_PERM_FULL_CONTROL);
  EXPECT_FALSE(object_allowed(grantee, RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL,
                              full, object_acl, RGW_PERM_READ, RGW_PERM_READ));
}

TEST_F(DeferToBucketAcls, RecurseModeChecksRequestedPermission)
{
  TestUser grantee(GRANTEE);
  for (const auto granted : OBJECT_PERMS) {
    const auto bucket_acl = bucket_acl_granting(GRANTEE, granted);
    for (const auto perm : OBJECT_PERMS) {
      EXPECT_EQ(perm == granted,
                object_allowed(grantee, RGW_DEFER_TO_BUCKET_ACLS_RECURSE,
                               bucket_acl, object_acl, perm))
          << "bucket grant " << granted << ", perm " << perm;
    }
  }
}

TEST_F(DeferToBucketAcls, OffByDefault)
{
  TestUser grantee(GRANTEE);
  const auto full = bucket_acl_granting(GRANTEE, RGW_PERM_FULL_CONTROL);
  for (const auto perm : OBJECT_PERMS) {
    EXPECT_FALSE(object_allowed(grantee, 0, full, object_acl, perm))
        << "perm " << perm;
  }
}

TEST_F(DeferToBucketAcls, ObjectAclStillApplies)
{
  TestUser grantee(GRANTEE);
  RGWAccessControlPolicy readable;
  readable.create_default(rgw_user(OWNER), OWNER);
  ACLGrant grant;
  grant.set_canon(rgw_user(GRANTEE), GRANTEE, RGW_PERM_READ);
  readable.get_acl().add_grant(grant);
  RGWAccessControlPolicy bucket_acl;
  bucket_acl.create_default(rgw_user(OWNER), OWNER);
  for (const uint8_t mode : {uint8_t(0),
                             uint8_t(RGW_DEFER_TO_BUCKET_ACLS_RECURSE),
                             uint8_t(RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL)}) {
    EXPECT_TRUE(object_allowed(grantee, mode, bucket_acl, readable,
                               RGW_PERM_READ)) << "mode " << int(mode);
    EXPECT_FALSE(object_allowed(grantee, mode, bucket_acl, readable,
                                RGW_PERM_WRITE_ACP)) << "mode " << int(mode);
  }
}
