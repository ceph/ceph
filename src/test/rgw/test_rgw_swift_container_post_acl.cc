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
#include <ostream>
#include <string>
#include <variant>

#include <boost/intrusive_ptr.hpp>

#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "driver/rados/rgw_sal_rados.h"
#include "rgw_acl.h"
#include "rgw_acl_swift.h"
#include "rgw_acl_types.h"
#include "rgw_auth.h"
#include "rgw_common.h"
#include "rgw_iam_policy.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_rest_swift.h"

using rgw::auth::Identity;
using rgw::auth::Principal;

namespace {

// A local user without an account: ACL grants match its user id, and it owns
// that id.
class UserIdentity : public Identity {
  const rgw_user id;
public:
  explicit UserIdentity(const std::string& id) : id(id) {}

  ACLOwner get_aclowner() const override {
    ACLOwner owner;
    owner.id = id;
    return owner;
  }
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider*,
                                  const aclspec_t& aclspec) const override {
    const auto iter = aclspec.find(id.to_str());
    return (iter != aclspec.end()) ? iter->second : 0;
  }
  bool is_admin() const override { return false; }
  bool is_owner_of(const rgw_owner& o) const override {
    const auto* uid = std::get_if<rgw_user>(&o);
    return uid && *uid == id;
  }
  bool is_root() const override { return false; }
  uint32_t get_perm_mask() const override { return RGW_PERM_FULL_CONTROL; }
  void to_str(std::ostream& out) const override { out << id.to_str(); }
  bool is_identity(const Principal& p) const override {
    return p.is_wildcard();
  }
  uint32_t get_identity_type() const override { return TYPE_RGW; }
  std::optional<rgw::ARN> get_caller_identity() const override {
    return std::nullopt;
  }
  std::string get_acct_name() const override { return {}; }
  std::string get_subuser() const override { return {}; }
  const std::string& get_tenant() const override { return id.tenant; }
  const std::optional<RGWAccountInfo>& get_account() const override {
    static const std::optional<RGWAccountInfo> no_account;
    return no_account;
  }
};

constexpr uint32_t admin = RGW_PERM_FULL_CONTROL;
constexpr uint32_t read_write = RGW_PERM_READ_OBJS | RGW_PERM_WRITE_OBJS;
constexpr uint32_t read_only = RGW_PERM_READ_OBJS;

// The Swift account ACL of user `owner` as X-Account-Access-Control stores
// it: the owner with full control, and one grant.
RGWAccessControlPolicy account_acl(const std::string& owner,
                                   const std::string& grantee, uint32_t perm)
{
  RGWAccessControlPolicy policy;
  policy.create_default(rgw_user{owner}, owner);
  ACLGrant grant;
  grant.set_canon(rgw_user{grantee}, grantee, perm);
  policy.get_acl().add_grant(grant);
  return policy;
}

class SwiftContainerAclSetter : public ::testing::Test {
protected:
  boost::intrusive_ptr<CephContext> cct{
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false};
  const NoDoutPrefix dpp{cct.get(), ceph_subsys_rgw};
  const rgw_owner bucket_owner = rgw_user{"owner"};

  bool may_set(const std::string& user,
               const RGWAccessControlPolicy& acct_acl) const {
    return rgw::swift::may_set_container_acls(&dpp, UserIdentity{user},
                                              bucket_owner, acct_acl);
  }
};

} // anonymous namespace

TEST_F(SwiftContainerAclSetter, BucketOwner)
{
  EXPECT_TRUE(may_set("owner", account_acl("owner", "other", read_only)));
  // with the account ACL of another user, or none (an S3 request)
  EXPECT_TRUE(may_set("owner", account_acl("other", "third", admin)));
  EXPECT_TRUE(may_set("owner", RGWAccessControlPolicy{}));
}

TEST_F(SwiftContainerAclSetter, AdminOfOwnersAccount)
{
  EXPECT_TRUE(may_set("other", account_acl("owner", "other", admin)));
}

TEST_F(SwiftContainerAclSetter, OtherGrantsOfOwnersAccount)
{
  EXPECT_FALSE(may_set("other", account_acl("owner", "other", read_write)));
  EXPECT_FALSE(may_set("other", account_acl("owner", "other", read_only)));
}

TEST_F(SwiftContainerAclSetter, UserWithoutAccountGrant)
{
  EXPECT_FALSE(may_set("other", account_acl("owner", "third", admin)));
  EXPECT_FALSE(may_set("other", RGWAccessControlPolicy{}));
  EXPECT_FALSE(may_set(RGW_USER_ANON_ID, account_acl("owner", "other", admin)));
}

TEST_F(SwiftContainerAclSetter, AccountAclOfAnotherUser)
{
  // the account ACL of a user other than the bucket's owner, as a request
  // carries when the container's ACL names that user as its owner: neither
  // that user nor its admins qualify
  EXPECT_FALSE(may_set("other", account_acl("other", "third", admin)));
  EXPECT_FALSE(may_set("third", account_acl("other", "third", admin)));
}

namespace {

// The container metadata POST, with whether the request sets the ACL given.
class ContainerPost : public RGWPutMetadataBucket {
  const bool acl;
public:
  explicit ContainerPost(bool acl) : acl(acl) {}
  bool sets_acl() const override { return acl; }
  int get_params(optional_yield) override { return 0; }
  void send_response() override {}
};

// The Swift container POST, with the ACL it builds exposed.
class SwiftContainerPost : public RGWPutMetadataBucket_ObjStore_SWIFT {
public:
  const RGWAccessControlPolicy& acl() const { return policy; }
  bool acl_given() const { return has_policy; }
};

// A request on container "c" of user "owner", whose stored ACL grants
// "other" Swift write and whose owner's account ACL is the default one.
class ContainerPostRequest : public ::testing::Test {
protected:
  boost::intrusive_ptr<CephContext> cct{
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false};
  const NoDoutPrefix dpp{cct.get(), ceph_subsys_rgw};
  RGWProcessEnv penv;
  RGWEnv env;
  req_state s{cct.get(), penv, &env, 0};

  void SetUp() override {
    RGWBucketInfo info;
    info.bucket.name = "c";
    info.owner = rgw_user{"owner"};
    s.bucket.reset(new rgw::sal::RadosBucket(nullptr, info));
    s.bucket_acl.create_default(rgw_user{"owner"}, "owner");
    ACLGrant grant;
    grant.set_canon(rgw_user{"other"}, "other", RGW_PERM_WRITE_OBJS);
    s.bucket_acl.get_acl().add_grant(grant);
    s.bucket_owner = s.bucket_acl.get_owner();
    s.user_acl.create_default(rgw_user{"owner"}, "owner");
    s.dialect = "swift";
  }

  void as(const std::string& user, uint32_t perm_mask = RGW_PERM_FULL_CONTROL) {
    s.auth.identity = std::make_unique<UserIdentity>(user);
    s.owner.id = rgw_user{user};
    s.owner.display_name = user;
    s.perm_mask = perm_mask;
  }

  int verify(bool sets_acl) {
    ContainerPost op{sets_acl};
    op.init(nullptr, &s, nullptr);
    return op.verify_permission(null_yield);
  }

  void bucket_policy(const std::string& effect, const std::string& condition) {
    const std::string tenant;
    s.iam_policy.emplace(cct.get(), &tenant,
        "{\"Version\": \"2012-10-17\", \"Statement\": [{\"Effect\": \"" +
        effect + "\", \"Principal\": \"*\", \"Action\": \"s3:PutBucketAcl\", "
        "\"Resource\": \"arn:aws:s3:::c\"" + condition + "}]}", false);
  }
};

} // anonymous namespace

TEST_F(ContainerPostRequest, WriteGranteeSetsMetadataButNotTheAcl)
{
  as("other");
  EXPECT_EQ(0, verify(false));
  EXPECT_EQ(-EACCES, verify(true));
}

TEST_F(ContainerPostRequest, OwnerSetsTheAcl)
{
  as("owner");
  EXPECT_EQ(0, verify(true));
}

TEST_F(ContainerPostRequest, SubuserNeedsFullAccessForTheAcl)
{
  as("owner", RGW_PERM_READ | RGW_PERM_WRITE);
  EXPECT_EQ(0, verify(false));
  EXPECT_EQ(-EACCES, verify(true));
}

TEST_F(ContainerPostRequest, AdminOfOwnersAccountSetsTheAcl)
{
  ACLGrant grant;
  grant.set_canon(rgw_user{"third"}, "third", RGW_PERM_FULL_CONTROL);
  s.user_acl.get_acl().add_grant(grant);
  as("third");
  EXPECT_EQ(0, verify(true));
}

TEST_F(ContainerPostRequest, PolicyDenyBindsTheAclOnly)
{
  bucket_policy("Deny", "");
  as("owner");
  EXPECT_EQ(0, verify(false));
  EXPECT_EQ(-EACCES, verify(true));
}

TEST_F(ContainerPostRequest, PolicyDenyOnCannedAclBindsTheAcl)
{
  // denies any ACL change but a canned "private" one, as S3 PutBucketAcl
  // without a canned ACL is denied
  bucket_policy("Deny", ", \"Condition\": {\"StringNotEquals\": "
                "{\"s3:x-amz-acl\": \"private\"}}");
  as("owner");
  EXPECT_EQ(-EACCES, verify(true));
}

TEST_F(ContainerPostRequest, PolicyAllowDoesNotWidenTheRule)
{
  bucket_policy("Allow", "");
  as("other");
  EXPECT_EQ(-EACCES, verify(true));
}

TEST_F(ContainerPostRequest, SwiftHeadersSetTheAcl)
{
  SwiftContainerPost op;
  op.init(nullptr, &s, nullptr);
  env.set("HTTP_X_CONTAINER_META_COLOR", "red");
  EXPECT_FALSE(op.sets_acl());
  env.set("HTTP_X_CONTAINER_WRITE", "");
  EXPECT_TRUE(op.sets_acl());
}

TEST_F(ContainerPostRequest, NewAclBelongsToTheBucketOwner)
{
  as("other");
  env.set("HTTP_X_CONTAINER_READ", ".r:*");
  SwiftContainerPost op;
  op.init(nullptr, &s, nullptr);
  ASSERT_EQ(0, op.get_params(null_yield));
  ASSERT_TRUE(op.acl_given());
  EXPECT_TRUE(op.acl().get_owner().id == rgw_owner{rgw_user{"owner"}});
  EXPECT_EQ(static_cast<uint32_t>(RGW_PERM_FULL_CONTROL),
            op.acl().get_perm(&dpp, UserIdentity{"owner"},
                              RGW_PERM_FULL_CONTROL, nullptr));
  EXPECT_EQ(0u, op.acl().get_perm(&dpp, UserIdentity{"other"},
                                  RGW_PERM_FULL_CONTROL, nullptr));
}
