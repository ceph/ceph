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

#include <cstdint>
#include <optional>
#include <string>

#include <boost/intrusive_ptr.hpp>
#include <boost/optional.hpp>

#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "rgw_acl.h"
#include "rgw_auth.h"
#include "rgw_common.h"
#include "rgw_iam_policy.h"

using rgw::auth::Identity;
using rgw::auth::Principal;
using namespace rgw::IAM;

namespace {

constexpr const char* OWNER = "owner";
constexpr const char* GRANTEE = "grantee";
constexpr const char* ACCOUNT = "RGW11111111111111111";

// A requester whose id is what ACL grants name and the one owner it matches.
class TestIdentity : public Identity {
  const std::string id;
  const std::optional<RGWAccountInfo> account;
public:
  explicit TestIdentity(std::string id,
                        std::optional<RGWAccountInfo> account = std::nullopt)
    : id(std::move(id)), account(std::move(account)) {}

  ACLOwner get_aclowner() const override { return {}; }
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider*,
                                  const aclspec_t& aclspec) const override {
    const auto iter = aclspec.find(id);
    return (iter != aclspec.end()) ? iter->second : 0;
  }
  bool is_admin() const override { return false; }
  bool is_owner_of(const rgw_owner& o) const override {
    return to_string(o) == id;
  }
  bool is_root() const override { return false; }
  uint32_t get_perm_mask() const override { return RGW_PERM_FULL_CONTROL; }
  void to_str(std::ostream& out) const override { out << id; }
  bool is_identity(const Principal& p) const override {
    return p.is_wildcard();
  }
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
    return account;
  }
};

bool is_acl_action(uint64_t op) {
  switch (op) {
  case s3GetBucketAcl:
  case s3PutBucketAcl:
  case s3GetObjectAcl:
  case s3GetObjectVersionAcl:
  case s3PutObjectAcl:
  case s3PutObjectVersionAcl:
    return true;
  }
  return false;
}

// An ACL owned by `owner`, with the owner's FULL_CONTROL grant, plus `perm`
// granted to `grantee`.
RGWAccessControlPolicy make_acl(const std::string& owner,
                                const std::string& grantee, uint32_t perm) {
  RGWAccessControlPolicy acl;
  acl.create_default(rgw_user(owner), owner);
  ACLGrant grant;
  grant.set_canon(rgw_user(grantee), grantee, perm);
  acl.get_acl().add_grant(grant);
  return acl;
}

} // anonymous namespace

class OwnerReservedTest : public ::testing::Test {
protected:
  boost::intrusive_ptr<CephContext> cct;
  const std::string no_tenant;
  rgw_bucket bucket;
  RGWBucketInfo bucket_info;

  OwnerReservedTest() {
    cct.reset(new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
    bucket.name = "testbucket";
    bucket_info.bucket = bucket;
    bucket_info.owner = rgw_user(OWNER);
  }

  Policy bucket_policy(const std::string& effect, const std::string& action) {
    const std::string text = R"({
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": ")" + effect + R"(",
        "Principal": "*",
        "Action": ")" + action + R"(",
        "Resource": ["arn:aws:s3:::testbucket", "arn:aws:s3:::testbucket/*"]
      }]
    })";
    return Policy(cct.get(), &no_tenant, text, true);
  }

  bool bucket_allowed(Identity& identity,
                      const RGWAccessControlPolicy& bucket_acl, uint64_t op,
                      const boost::optional<Policy>& policy = boost::none,
                      uint32_t perm_mask = RGW_PERM_FULL_CONTROL,
                      bool cross_account = false) {
    const Environment env;
    perm_state ps(cct.get(), env, &identity, bucket_info,
                  rgw::s3::ObjectOwnership::ObjectWriter, perm_mask,
                  false /* defer_to_bucket_acls */, nullptr /* referer */,
                  false /* request_payer */);
    const NoDoutPrefix dpp(cct.get(), ceph_subsys_rgw);
    return verify_bucket_permission(&dpp, &ps, rgw::ARN(bucket),
                                    false /* account_root */,
                                    {} /* user_acl */, bucket_acl, policy,
                                    {}, {}, op, cross_account);
  }

  bool object_allowed(Identity& identity,
                      const RGWAccessControlPolicy& object_acl, uint64_t op) {
    const Environment env;
    perm_state ps(cct.get(), env, &identity, bucket_info,
                  rgw::s3::ObjectOwnership::ObjectWriter,
                  RGW_PERM_FULL_CONTROL, false /* defer_to_bucket_acls */,
                  nullptr /* referer */, false /* request_payer */);
    const NoDoutPrefix dpp(cct.get(), ceph_subsys_rgw);
    RGWAccessControlPolicy bucket_acl;
    bucket_acl.create_default(rgw_user(OWNER), OWNER);
    return verify_object_permission(&dpp, &ps, rgw_obj(bucket, "obj"),
                                    false /* account_root */,
                                    {} /* user_acl */, bucket_acl, object_acl,
                                    boost::none, {}, {}, op,
                                    false /* cross_account */, nullptr);
  }
};

TEST_F(OwnerReservedTest, BucketAclGrantsCoverOnlyTheAcl)
{
  TestIdentity grantee(GRANTEE);
  EXPECT_TRUE(bucket_allowed(grantee, make_acl(OWNER, GRANTEE, RGW_PERM_WRITE_ACP),
                             s3PutBucketAcl));
  EXPECT_FALSE(bucket_allowed(grantee, make_acl(OWNER, GRANTEE, RGW_PERM_WRITE_ACP),
                              s3PutBucketPolicy));
  EXPECT_TRUE(bucket_allowed(grantee, make_acl(OWNER, GRANTEE, RGW_PERM_READ_ACP),
                             s3GetBucketAcl));
  EXPECT_FALSE(bucket_allowed(grantee, make_acl(OWNER, GRANTEE, RGW_PERM_READ_ACP),
                              s3GetBucketPolicy));
}

// Every s3 action that op_to_perm() maps to READ_ACP or WRITE_ACP, other
// than the ACL actions, configures the bucket: a FULL_CONTROL grant doesn't
// authorize it, the bucket owner may perform it.
TEST_F(OwnerReservedTest, BucketConfigurationIsOwnerOnlyWithoutPolicy)
{
  TestIdentity grantee(GRANTEE);
  TestIdentity owner(OWNER);
  const auto bucket_acl = make_acl(OWNER, GRANTEE, RGW_PERM_FULL_CONTROL);
  for (uint64_t op = 0; op < s3All; ++op) {
    const int perm = op_to_perm(op);
    if (perm != RGW_PERM_READ_ACP && perm != RGW_PERM_WRITE_ACP) {
      continue;
    }
    SCOPED_TRACE("action " + std::to_string(op));
    EXPECT_EQ(is_acl_action(op), bucket_allowed(grantee, bucket_acl, op));
    EXPECT_TRUE(bucket_allowed(owner, bucket_acl, op));
  }
}

TEST_F(OwnerReservedTest, PermMaskStillLimitsTheOwner)
{
  TestIdentity owner(OWNER);
  const auto bucket_acl = make_acl(OWNER, GRANTEE, RGW_PERM_READ);
  constexpr uint32_t read_only = RGW_PERM_READ | RGW_PERM_READ_ACP;
  EXPECT_TRUE(bucket_allowed(owner, bucket_acl, s3GetBucketPolicy,
                             boost::none, read_only));
  EXPECT_FALSE(bucket_allowed(owner, bucket_acl, s3PutBucketPolicy,
                              boost::none, read_only));
}

TEST_F(OwnerReservedTest, PolicyStillDecides)
{
  TestIdentity grantee(GRANTEE);
  TestIdentity owner(OWNER);
  const auto bucket_acl = make_acl(OWNER, GRANTEE, RGW_PERM_FULL_CONTROL);
  EXPECT_TRUE(bucket_allowed(grantee, bucket_acl, s3PutBucketVersioning,
                             bucket_policy("Allow", "s3:PutBucketVersioning")));
  EXPECT_FALSE(bucket_allowed(owner, bucket_acl, s3PutBucketVersioning,
                              bucket_policy("Deny", "s3:PutBucketVersioning")));
}

// The resource side of a cross-account request, after the other account's
// identity side has allowed it.
TEST_F(OwnerReservedTest, CrossAccountGrantCoversOnlyTheAcl)
{
  RGWAccountInfo info;
  info.id = ACCOUNT;
  TestIdentity other_account(ACCOUNT, info);
  const auto bucket_acl = make_acl(OWNER, ACCOUNT, RGW_PERM_WRITE_ACP);
  EXPECT_TRUE(bucket_allowed(other_account, bucket_acl, s3PutBucketAcl,
                             boost::none, RGW_PERM_FULL_CONTROL, true));
  EXPECT_FALSE(bucket_allowed(other_account, bucket_acl, s3PutBucketPolicy,
                              boost::none, RGW_PERM_FULL_CONTROL, true));
  EXPECT_FALSE(bucket_allowed(other_account, bucket_acl,
                              s3PutBucketPublicAccessBlock,
                              boost::none, RGW_PERM_FULL_CONTROL, true));
}

TEST_F(OwnerReservedTest, ObjectWriteGrantDoesntCoverRetentionOrLegalHold)
{
  TestIdentity grantee(GRANTEE);
  const auto object_acl = make_acl(OWNER, GRANTEE, RGW_PERM_WRITE);
  EXPECT_TRUE(object_allowed(grantee, object_acl, s3PutObjectTagging));
  EXPECT_FALSE(object_allowed(grantee, object_acl, s3PutObjectRetention));
  EXPECT_FALSE(object_allowed(grantee, object_acl, s3PutObjectLegalHold));

  // the canned ACL public-read-write
  TestIdentity anonymous(RGW_USER_ANON_ID);
  RGWAccessControlPolicy public_acl;
  public_acl.create_default(rgw_user(OWNER), OWNER);
  ACLGrant grant;
  grant.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ | RGW_PERM_WRITE);
  public_acl.get_acl().add_grant(grant);
  EXPECT_TRUE(object_allowed(anonymous, public_acl, s3PutObjectTagging));
  EXPECT_FALSE(object_allowed(anonymous, public_acl, s3PutObjectRetention));
  EXPECT_FALSE(object_allowed(anonymous, public_acl, s3PutObjectLegalHold));
}

// PutObject gives the writer FULL_CONTROL on the object's ACL.
TEST_F(OwnerReservedTest, ObjectWriterNeedsPolicyForRetentionAndLegalHold)
{
  TestIdentity writer(GRANTEE);
  TestIdentity owner(OWNER);
  RGWAccessControlPolicy object_acl;
  object_acl.create_default(rgw_user(GRANTEE), GRANTEE);
  EXPECT_TRUE(object_allowed(writer, object_acl, s3PutObjectTagging));
  EXPECT_TRUE(object_allowed(writer, object_acl, s3GetObjectRetention));
  EXPECT_FALSE(object_allowed(writer, object_acl, s3PutObjectRetention));
  EXPECT_FALSE(object_allowed(writer, object_acl, s3PutObjectLegalHold));
  EXPECT_TRUE(object_allowed(owner, object_acl, s3PutObjectRetention));
  EXPECT_TRUE(object_allowed(owner, object_acl, s3PutObjectLegalHold));
}
