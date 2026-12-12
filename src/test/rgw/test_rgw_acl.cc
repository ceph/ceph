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
#include "rgw_acl.h"
#include "rgw_acl_types.h"
#include "rgw_auth.h"
#include "rgw_common.h"

using rgw::auth::Identity;
using rgw::auth::Principal;

namespace {

// An identity with one user id. With RGW_USER_ANON_ID it stands for the
// identity rgw::auth::AnonymousEngine gives an unauthenticated request:
// ACL grants match its user id, and it owns that id, so is_anonymous()
// holds.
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

// The grants a Swift container ACL stores: X-Container-Read: .r:<spec>
// becomes a referrer grant with the Swift read bit (.r:* is also
// registered as an AllUsers grant), and a bare user name becomes a grant
// to that user id, whether or not the user exists.
ACLGrant referrer_grant(const std::string& url_spec, uint32_t perm)
{
  ACLGrant grant;
  grant.set_referer(url_spec, perm);
  return grant;
}

ACLGrant user_grant(const std::string& uid, uint32_t perm)
{
  ACLGrant grant;
  grant.set_canon(rgw_user(uid), "", perm);
  return grant;
}

// the bucket ACL of a container: the owner's default grant plus one more
RGWAccessControlPolicy container_acl(const ACLGrant& grant)
{
  RGWAccessControlPolicy policy;
  policy.create_default(rgw_user("owner"), "owner");
  policy.get_acl().add_grant(grant);
  return policy;
}

constexpr const char* REFERER = "http://www.example.com/page";

class SwiftContainerAcl : public ::testing::Test {
protected:
  boost::intrusive_ptr<CephContext> cct{
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false};
  const NoDoutPrefix dpp{cct.get(), ceph_subsys_rgw};
  const rgw::IAM::Environment env{};
  const RGWBucketInfo bucket_info{};
  const RGWAccessControlPolicy no_acl{};

  UserIdentity anonymous{RGW_USER_ANON_ID};
  UserIdentity alice{"alice"};

  // ListObjects: READ on the bucket, as RGWListBucket checks it when no
  // bucket policy applies
  bool can_list(Identity& identity, const RGWAccessControlPolicy& bucket_acl,
                bool ignore_public_acls, const char* referer = nullptr) {
    perm_state ps(cct.get(), env, &identity, bucket_info,
                  rgw::s3::ObjectOwnership::ObjectWriter,
                  identity.get_perm_mask(), false /* defer_to_bucket_acls */,
                  referer, false /* request_payer */);
    ps.public_access_block.IgnorePublicAcls = ignore_public_acls;
    return verify_bucket_permission_no_policy(&dpp, &ps, no_acl, bucket_acl,
                                              RGW_PERM_READ);
  }

  // GetObject: READ on an object whose own ACL grants nothing, so the
  // container ACL decides through the Swift fallback
  bool can_get(Identity& identity, const RGWAccessControlPolicy& bucket_acl,
               bool ignore_public_acls, const char* referer = nullptr) {
    perm_state ps(cct.get(), env, &identity, bucket_info,
                  rgw::s3::ObjectOwnership::ObjectWriter,
                  identity.get_perm_mask(), false /* defer_to_bucket_acls */,
                  referer, false /* request_payer */);
    ps.public_access_block.IgnorePublicAcls = ignore_public_acls;
    return verify_object_permission_no_policy(&dpp, &ps, no_acl, bucket_acl,
                                              no_acl, RGW_PERM_READ);
  }
};

} // anonymous namespace

TEST_F(SwiftContainerAcl, AnonymousUserGrantIgnoredByIgnorePublicAcls)
{
  // X-Container-Read: anonymous
  const auto acl = container_acl(user_grant(RGW_USER_ANON_ID,
                                            RGW_PERM_READ_OBJS));
  EXPECT_TRUE(can_list(anonymous, acl, false));
  EXPECT_TRUE(can_get(anonymous, acl, false));

  EXPECT_FALSE(can_list(anonymous, acl, true));
  EXPECT_FALSE(can_get(anonymous, acl, true));
}

TEST_F(SwiftContainerAcl, ReferrerWildcardIgnoredByIgnorePublicAcls)
{
  // X-Container-Read: .r:*
  const auto acl = container_acl(referrer_grant("*", RGW_PERM_READ_OBJS));
  EXPECT_TRUE(can_get(anonymous, acl, false));
  EXPECT_TRUE(can_list(anonymous, acl, false, REFERER));

  EXPECT_FALSE(can_get(anonymous, acl, true));
  EXPECT_FALSE(can_get(anonymous, acl, true, REFERER));
  EXPECT_FALSE(can_list(anonymous, acl, true));
  EXPECT_FALSE(can_list(anonymous, acl, true, REFERER));
}

TEST_F(SwiftContainerAcl, ReferrerGrantIgnoredByIgnorePublicAcls)
{
  // X-Container-Read: .r:.example.com. Any client can send that Referer,
  // so the grant is ignored for authenticated requesters as well.
  const auto acl = container_acl(referrer_grant(".example.com",
                                                RGW_PERM_READ_OBJS));
  EXPECT_TRUE(can_list(anonymous, acl, false, REFERER));
  EXPECT_TRUE(can_get(anonymous, acl, false, REFERER));
  EXPECT_TRUE(can_get(alice, acl, false, REFERER));

  EXPECT_FALSE(can_list(anonymous, acl, true, REFERER));
  EXPECT_FALSE(can_get(anonymous, acl, true, REFERER));
  EXPECT_FALSE(can_get(alice, acl, true, REFERER));
}

TEST_F(SwiftContainerAcl, NamedUserGrantKeptByIgnorePublicAcls)
{
  // X-Container-Read: alice
  const auto acl = container_acl(user_grant("alice", RGW_PERM_READ_OBJS));
  EXPECT_TRUE(can_list(alice, acl, true));
  EXPECT_TRUE(can_get(alice, acl, true));
  EXPECT_FALSE(can_get(anonymous, acl, false));
}

TEST_F(SwiftContainerAcl, IsPublicCountsGrantsToEveryClient)
{
  EXPECT_TRUE(container_acl(referrer_grant("*", RGW_PERM_READ_OBJS))
              .is_public(&dpp));
  EXPECT_TRUE(container_acl(referrer_grant(".example.com",
                                           RGW_PERM_READ_OBJS))
              .is_public(&dpp));
  EXPECT_TRUE(container_acl(user_grant(RGW_USER_ANON_ID, RGW_PERM_READ_OBJS))
              .is_public(&dpp));
  // X-Container-Write: anonymous
  EXPECT_TRUE(container_acl(user_grant(RGW_USER_ANON_ID,
                                       RGW_PERM_WRITE_OBJS))
              .is_public(&dpp));
}

TEST_F(SwiftContainerAcl, IsPublicUnchangedForOtherGrants)
{
  RGWAccessControlPolicy owner_only;
  owner_only.create_default(rgw_user("owner"), "owner");
  EXPECT_FALSE(owner_only.is_public(&dpp));
  EXPECT_FALSE(container_acl(user_grant("alice", RGW_PERM_READ_OBJS))
               .is_public(&dpp));
  // X-Container-Read: .r:-.example.com, a negative referrer grant
  EXPECT_FALSE(container_acl(referrer_grant(".example.com", 0))
               .is_public(&dpp));

  ACLGrant all_users;
  all_users.set_group(ACL_GROUP_ALL_USERS, RGW_PERM_READ);
  EXPECT_TRUE(container_acl(all_users).is_public(&dpp));
  ACLGrant authenticated_users;
  authenticated_users.set_group(ACL_GROUP_AUTHENTICATED_USERS, RGW_PERM_READ);
  EXPECT_TRUE(container_acl(authenticated_users).is_public(&dpp));
}
