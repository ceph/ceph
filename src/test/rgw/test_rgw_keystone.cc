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

#include <initializer_list>
#include <memory>
#include <optional>
#include <string>

#include <boost/intrusive_ptr.hpp>
#include <boost/optional.hpp>

#include <gtest/gtest.h>

#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "common/dout.h"
#include "rgw_acl_types.h"
#include "rgw_auth.h"
#include "rgw_common.h"
#include "rgw_iam_policy.h"
#include "rgw_keystone.h"
#include "rgw_log.h"
#include "rgw_process_env.h"
#include "rgw_sal_store.h"
// after the sal headers: its templates use rgw::sal::Driver and User
#include "rgw_auth_filters.h"

using rgw::auth::Identity;
using rgw::auth::Principal;

// ---------------------------------------------------------------------
// Part 1: from roles to permission mask.
//
// These tests check how the roles on a Keystone token become a
// permission mask. update_roles() resolves the token's roles to a single
// permission tier (TokenEnvelope::perm_tier): a normal user gets full
// control; a user whose only accepted role is the reader role gets
// read-only; a user whose only accepted role is an implicit-deny role gets
// no permissions at all (mask 0); a user with no accepted role is not
// admitted at all. effective_perm_mask() returns that tier (or
// RGW_PERM_NONE), and admitted() reports whether any accepted role was
// present. A role that is in no list must have no effect.
// ---------------------------------------------------------------------

// Make a test token with the given role names, then flag the roles
// with fixed config lists, like the auth engines do.
static rgw::keystone::TokenEnvelope make_keystone_token(
    std::initializer_list<std::string> role_names)
{
  rgw::keystone::TokenEnvelope t;
  for (const auto& name : role_names) {
    rgw::keystone::TokenEnvelope::Role r;
    r.name = name;
    t.roles.push_back(std::move(r));
  }
  // same lists the auth engines read from the config; an admin role
  // also counts as accepted
  t.update_roles({"member", "objectstore_viewer", "objectstore_authed",
                  "admin"},                                  // plain
                 {"admin"},                                  // admin
                 {},                                         // system_reader
                 {"objectstore_viewer"},                     // project_reader
                 {"objectstore_authed"});                    // implicit_deny
  return t;
}

TEST(KeystoneProjectReader, UpdateRolesFlags)
{
  auto t = make_keystone_token({"objectstore_viewer", "member", "admin",
                                "objectstore_authed", "unlisted_role"});
  // Only the admin/system-reader personas survive as per-role flags; the
  // permission tier is now a single token-level result.
  for (const auto& r : t.roles) {
    EXPECT_EQ(r.name == "admin", r.is_admin);
    EXPECT_FALSE(r.is_system_reader);   // no system_reader role in the lists
  }
  // the token carries accepted roles (member, admin) -> admitted, full control
  EXPECT_TRUE(t.admitted());
  EXPECT_EQ(RGW_PERM_FULL_CONTROL, t.effective_perm_mask());
}

TEST(KeystoneProjectReader, ReaderOnly)
{
  // only the reader role: the user is read-only (data + config reads)
  EXPECT_EQ(RGW_PERM_READ | RGW_PERM_READ_ACP,
            make_keystone_token({"objectstore_viewer"}).effective_perm_mask());
}

TEST(KeystoneProjectReader, UnrelatedRoleIgnored)
{
  // an extra unknown role must not turn off the read-only cap
  EXPECT_EQ(RGW_PERM_READ | RGW_PERM_READ_ACP,
            make_keystone_token({"objectstore_viewer", "unlisted_role"})
                .effective_perm_mask());
}

TEST(KeystoneProjectReader, MemberWins)
{
  // member is a normal accepted role: it gives full control, so the
  // reader cap does not apply
  EXPECT_EQ(RGW_PERM_FULL_CONTROL,
            make_keystone_token({"objectstore_viewer", "member"})
                .effective_perm_mask());
}

TEST(KeystoneProjectReader, AdminWins)
{
  EXPECT_EQ(RGW_PERM_FULL_CONTROL,
            make_keystone_token({"objectstore_viewer", "admin"})
                .effective_perm_mask());
}

TEST(KeystoneProjectReader, NoReaderRole)
{
  // a plain accepted role (member) grants full control
  auto member = make_keystone_token({"member"});
  EXPECT_TRUE(member.admitted());
  EXPECT_EQ(RGW_PERM_FULL_CONTROL, member.effective_perm_mask());
  // No accepted role (or no roles at all) -> not admitted, zero permissions.
  // We fail closed: deny by default, never full control. In a real request a
  // user with no accepted role is already rejected at login before this runs,
  // so this is just a safety net.
  auto unlisted = make_keystone_token({"unlisted_role"});
  EXPECT_FALSE(unlisted.admitted());
  EXPECT_EQ(RGW_PERM_NONE, unlisted.effective_perm_mask());
  auto none = make_keystone_token({});
  EXPECT_FALSE(none.admitted());
  EXPECT_EQ(RGW_PERM_NONE, none.effective_perm_mask());
}

TEST(KeystoneImplicitDeny, AuthedOnly)
{
  // only the implicit-deny role: admitted (it is an accepted role) but with
  // no permissions at all -- distinct from an unadmitted token.
  auto t = make_keystone_token({"objectstore_authed"});
  EXPECT_TRUE(t.admitted());
  EXPECT_EQ(RGW_PERM_NONE, t.effective_perm_mask());
}

TEST(KeystoneImplicitDeny, UnrelatedRoleIgnored)
{
  // an extra unknown role must not lift the cap
  EXPECT_EQ(RGW_PERM_NONE,
            make_keystone_token({"objectstore_authed", "unlisted_role"})
                .effective_perm_mask());
}

TEST(KeystoneImplicitDeny, ReaderWins)
{
  // the most permissive accepted role wins: reader beats implicit-deny
  EXPECT_EQ(RGW_PERM_READ | RGW_PERM_READ_ACP,
            make_keystone_token({"objectstore_authed", "objectstore_viewer"})
                .effective_perm_mask());
}

TEST(KeystoneImplicitDeny, MemberWins)
{
  EXPECT_EQ(RGW_PERM_FULL_CONTROL,
            make_keystone_token({"objectstore_authed", "member"})
                .effective_perm_mask());
}

TEST(KeystoneImplicitDeny, AdminWins)
{
  EXPECT_EQ(RGW_PERM_FULL_CONTROL,
            make_keystone_token({"objectstore_authed", "admin"})
                .effective_perm_mask());
}

// ---------------------------------------------------------------------
// Part 2: enforcement of the mask.
//
// Part 1 proved which mask a token gets. The tests below prove what
// that mask does during a request, using the real
// verify_bucket_permission(): the bucket policy is checked first and
// can override the mask; without a policy match the mask limits what
// the ACL can give.
// ---------------------------------------------------------------------

// A fake user identity, like the one the Keystone auth code builds for
// a capped user: the type is Keystone, the perm_mask is fixed, and it
// is not an admin and not an owner. The Identity interface requires
// every method below. Only three of them matter for the tests:
//   get_perm_mask()        -> the cap we are testing
//   get_identity_type()    -> Keystone by default; overridable so a
//                             non-Keystone identity can be tested too
//   get_perms_from_aclspec -> what a bucket ACL gives this user
// An identity of an account user can be built too (in_account).
class CappedKeystoneIdentity : public Identity {
  const std::string id;
  const uint32_t perm_mask;
  const uint32_t itype;
  const bool owns;
  std::optional<RGWAccountInfo> account;
public:
  CappedKeystoneIdentity(std::string id, uint32_t perm_mask,
                         uint32_t itype = TYPE_KEYSTONE, bool owns = false,
                         bool in_account = false)
    : id(std::move(id)), perm_mask(perm_mask), itype(itype), owns(owns) {
    if (in_account) {
      account.emplace();
      account->id = "RGW11111111111111111";
    }
  }

  ACLOwner get_aclowner() const override { return {}; }
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider*,
                                  const aclspec_t& aclspec) const override {
    const auto iter = aclspec.find(id);
    return (iter != aclspec.end()) ? iter->second : 0;
  }
  bool is_admin() const override { return false; }
  bool is_owner_of(const rgw_owner&) const override { return owns; }
  bool is_root() const override { return false; }
  uint32_t get_perm_mask() const override { return perm_mask; }
  void to_str(std::ostream& out) const override { out << id; }
  bool is_identity(const Principal& p) const override {
    return p.is_wildcard();
  }
  uint32_t get_identity_type() const override { return itype; }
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

// Shared setup for the tests below: a CephContext and a helper that
// runs one PutObject permission check through the real
// verify_bucket_permission(). Each test picks its own inputs.
class KeystoneCapEnforcement : public ::testing::Test {
protected:
  static constexpr const char* USERID = "6d2c1863b0a94379b4f5ab5d78546f45";

  boost::intrusive_ptr<CephContext> cct;
  const std::string arbitrary_tenant;
  RGWBucketInfo bucket_info;  // requester_pays is false by default

  KeystoneCapEnforcement() {
    cct.reset(new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  }

  // bucket policy: allow s3:PutObject on testbucket/* only for USERID
  rgw::IAM::Policy allow_put_for_userid() {
    static const std::string text = R"({
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Principal": "*",
        "Action": "s3:PutObject",
        "Resource": "arn:aws:s3:::testbucket/*",
        "Condition": {"StringEquals": {"keystone:userid": ")"
        + std::string(USERID) + R"("}}
      }]
    })";
    return rgw::IAM::Policy(cct.get(), &arbitrary_tenant, text, true);
  }

  // Check if PutObject on testbucket/obj is allowed with the given
  // mask, request environment, bucket policy and bucket ACL.
  // perm_state holds the request data the permission code reads; in
  // the real server it is filled in after authentication.
  bool put_allowed(uint32_t perm_mask, const rgw::IAM::Environment& env,
                   const boost::optional<rgw::IAM::Policy>& bucket_policy,
                   const RGWAccessControlPolicy& bucket_acl = {}) {
    CappedKeystoneIdentity identity(USERID, perm_mask);
    perm_state ps(cct.get(), env, &identity, bucket_info,
                  rgw::s3::ObjectOwnership::ObjectWriter,
                  perm_mask, false /* defer_to_bucket_acls */,
                  nullptr /* referer */, false /* request_payer */);
    const NoDoutPrefix ndp(cct.get(), ceph_subsys_rgw);
    rgw_bucket b;
    b.name = "testbucket";
    return verify_bucket_permission(&ndp, &ps, rgw::ARN(b, "obj"), false,
                                    {} /* user_acl */, bucket_acl,
                                    bucket_policy, {}, {},
                                    rgw::IAM::s3PutObject,
                                    false /* cross_account */);
  }
};

TEST_F(KeystoneCapEnforcement, MaskDeniesWriteWithoutPolicy)
{
  const rgw::IAM::Environment env = {{"keystone:userid", USERID}};
  // no policy: the read-only mask blocks the write, and the
  // implicit-deny mask (0) blocks it too
  EXPECT_FALSE(put_allowed(RGW_PERM_READ, env, boost::none));
  EXPECT_FALSE(put_allowed(RGW_PERM_NONE, env, boost::none));
}

TEST_F(KeystoneCapEnforcement, PolicyAllowOverridesMask)
{
  const rgw::IAM::Environment env = {{"keystone:userid", USERID}};
  // the policy allows this user, so the write works even though the
  // mask is read-only: the policy is checked before the mask
  EXPECT_TRUE(put_allowed(RGW_PERM_READ, env, allow_put_for_userid()));
  EXPECT_TRUE(put_allowed(RGW_PERM_NONE, env, allow_put_for_userid()));
}

TEST_F(KeystoneCapEnforcement, PolicyGrantIsScopedToNamedUser)
{
  // a different user id: the policy does not match, so the mask blocks
  // the write as usual
  const rgw::IAM::Environment env = {{"keystone:userid", "someone-else"}};
  EXPECT_FALSE(put_allowed(RGW_PERM_READ, env, allow_put_for_userid()));
  EXPECT_FALSE(put_allowed(RGW_PERM_NONE, env, allow_put_for_userid()));
}

TEST_F(KeystoneCapEnforcement, AclGrantCannotExceedMask)
{
  const rgw::IAM::Environment env = {{"keystone:userid", USERID}};
  // an ACL that grants full control must not beat the read-only mask
  RGWAccessControlPolicy bucket_acl;
  ACLGrant grant;
  grant.set_canon(rgw_user(USERID), "display", RGW_PERM_FULL_CONTROL);
  bucket_acl.get_acl().add_grant(grant);
  EXPECT_FALSE(put_allowed(RGW_PERM_READ, env, boost::none, bucket_acl));
  EXPECT_FALSE(put_allowed(RGW_PERM_NONE, env, boost::none, bucket_acl));
  // sanity check: with a full mask the same ACL does allow the write
  EXPECT_TRUE(put_allowed(RGW_PERM_FULL_CONTROL, env, boost::none,
                          bucket_acl));
}

// The account-scoped default-allow path: verify_user_permission_no_policy()
// returns true for an empty user ACL (the "you own the account" shortcut that
// CreateBucket and Swift account-metadata writes rely on). The
// is_capped_identity() gate must block a capped Keystone identity and a
// subuser below full control there, and must NOT touch any other identity.
TEST_F(KeystoneCapEnforcement, GateBlocksAccountScopedWriteForCappedKeystone)
{
  CappedKeystoneIdentity reader(USERID, RGW_PERM_READ, TYPE_KEYSTONE);
  const rgw::IAM::Environment env;
  perm_state ps(cct.get(), env, &reader, bucket_info,
                rgw::s3::ObjectOwnership::ObjectWriter,
                RGW_PERM_READ, false, nullptr, false);
  const NoDoutPrefix ndp(cct.get(), ceph_subsys_rgw);
  const RGWAccessControlPolicy empty_user_acl;
  // a write the read-only mask lacks is denied even with an empty user ACL
  EXPECT_FALSE(verify_user_permission_no_policy(&ndp, &ps, empty_user_acl,
                                                RGW_PERM_WRITE));
}

TEST_F(KeystoneCapEnforcement, LocalSubuserReducedMaskCapped)
{
  // A subuser of a local user with the read access level (or a session token
  // of one) is capped like a Keystone reader: the account-scoped shortcut
  // grants it what its mask allows and nothing more. This is what keeps a
  // read-only subuser from creating buckets or topics in its user's name.
  const NoDoutPrefix ndp(cct.get(), ceph_subsys_rgw);
  const RGWAccessControlPolicy empty_user_acl;
  const rgw::IAM::Environment env;
  for (uint32_t type : {TYPE_RGW, TYPE_NONE, TYPE_LDAP}) {
    CappedKeystoneIdentity local_subuser(USERID, RGW_PERM_READ, type);
    perm_state ps(cct.get(), env, &local_subuser, bucket_info,
                  rgw::s3::ObjectOwnership::ObjectWriter,
                  RGW_PERM_READ, false, nullptr, false);
    EXPECT_FALSE(verify_user_permission_no_policy(&ndp, &ps, empty_user_acl,
                                                  RGW_PERM_WRITE));
    EXPECT_TRUE(verify_user_permission_no_policy(&ndp, &ps, empty_user_acl,
                                                 RGW_PERM_READ));
  }
  // a subuser with no access level at all gets nothing from the shortcut
  CappedKeystoneIdentity none(USERID, RGW_PERM_NONE, TYPE_RGW);
  perm_state ps_none(cct.get(), env, &none, bucket_info,
                     rgw::s3::ObjectOwnership::ObjectWriter,
                     RGW_PERM_NONE, false, nullptr, false);
  EXPECT_FALSE(verify_user_permission_no_policy(&ndp, &ps_none, empty_user_acl,
                                                RGW_PERM_READ));
}

// The 2024 attempt to apply the mask here refused every action that
// op_to_perm() does not map (RGW_PERM_INVALID) for every identity. The gate
// only checks capped identities: one with full control, a role, a web
// identity and an account identity with a reduced mask answer as before,
// whatever the action maps to.
TEST_F(KeystoneCapEnforcement, UncappedIdentitiesKeepAccountShortcut)
{
  const NoDoutPrefix ndp(cct.get(), ceph_subsys_rgw);
  const RGWAccessControlPolicy empty_user_acl;
  const rgw::IAM::Environment env;
  struct Case { uint32_t mask; uint32_t type; bool in_account; };
  for (const Case& c : {Case{RGW_PERM_FULL_CONTROL, TYPE_RGW, false},
                        Case{RGW_PERM_FULL_CONTROL, TYPE_NONE, false},
                        Case{RGW_PERM_FULL_CONTROL, TYPE_KEYSTONE, false},
                        Case{RGW_PERM_FULL_CONTROL, TYPE_LDAP, false},
                        Case{RGW_PERM_FULL_CONTROL, TYPE_ROOT, true},
                        Case{RGW_PERM_READ, TYPE_RGW, true},
                        Case{RGW_PERM_READ, TYPE_ROOT, true},
                        Case{RGW_PERM_NONE, TYPE_WEB, false}}) {
    CappedKeystoneIdentity id(USERID, c.mask, c.type, false, c.in_account);
    EXPECT_FALSE(is_capped_identity(c.mask, id));
    perm_state ps(cct.get(), env, &id, bucket_info,
                  rgw::s3::ObjectOwnership::ObjectWriter,
                  c.mask, false, nullptr, false);
    for (int perm : {RGW_PERM_WRITE, RGW_PERM_WRITE_ACP, RGW_PERM_INVALID}) {
      EXPECT_TRUE(verify_user_permission_no_policy(&ndp, &ps, empty_user_acl,
                                                   perm));
    }
  }
  // roles are refused here before any mask is looked at, as before
  CappedKeystoneIdentity role(USERID, RGW_PERM_NONE, TYPE_ROLE);
  EXPECT_FALSE(is_capped_identity(RGW_PERM_NONE, role));
  perm_state ps_role(cct.get(), env, &role, bucket_info,
                     rgw::s3::ObjectOwnership::ObjectWriter,
                     RGW_PERM_NONE, false, nullptr, false);
  EXPECT_FALSE(verify_user_permission_no_policy(&ndp, &ps_role, empty_user_acl,
                                                RGW_PERM_READ));
}

TEST(CappedIdentity, Kinds)
{
  const CappedKeystoneIdentity rgw_read("u", RGW_PERM_READ, TYPE_RGW);
  EXPECT_TRUE(is_capped_local_identity(RGW_PERM_READ, rgw_read));
  EXPECT_TRUE(is_capped_identity(RGW_PERM_READ, rgw_read));
  EXPECT_FALSE(is_capped_keystone_identity(RGW_PERM_READ, rgw_read));

  const CappedKeystoneIdentity rgw_rw("u", RGW_PERM_READ | RGW_PERM_WRITE,
                                      TYPE_RGW);
  EXPECT_TRUE(is_capped_local_identity(RGW_PERM_READ | RGW_PERM_WRITE, rgw_rw));

  // a subuser of a user that the LDAP engine provisioned (stored as
  // TYPE_LDAP) authenticates with its own local key; an LDAP user itself
  // carries full control
  const CappedKeystoneIdentity ldap_sub("u", RGW_PERM_READ, TYPE_LDAP);
  EXPECT_TRUE(is_capped_local_identity(RGW_PERM_READ, ldap_sub));
  EXPECT_TRUE(is_capped_identity(RGW_PERM_READ, ldap_sub));
  const CappedKeystoneIdentity ldap_user("u", RGW_PERM_FULL_CONTROL, TYPE_LDAP);
  EXPECT_FALSE(is_capped_identity(RGW_PERM_FULL_CONTROL, ldap_user));

  const CappedKeystoneIdentity keystone_reader(
      "u", RGW_PERM_READ | RGW_PERM_READ_ACP, TYPE_KEYSTONE);
  EXPECT_FALSE(is_capped_local_identity(RGW_PERM_READ | RGW_PERM_READ_ACP,
                                        keystone_reader));
  EXPECT_TRUE(is_capped_identity(RGW_PERM_READ | RGW_PERM_READ_ACP,
                                 keystone_reader));

  // account identities and identities without a mask of their own are left
  // to policy
  const CappedKeystoneIdentity account_user("u", RGW_PERM_READ, TYPE_RGW,
                                            false, true);
  EXPECT_FALSE(is_capped_local_identity(RGW_PERM_READ, account_user));
  const CappedKeystoneIdentity account_root("u", RGW_PERM_READ, TYPE_ROOT,
                                            false, true);
  EXPECT_FALSE(is_capped_local_identity(RGW_PERM_READ, account_root));
  const CappedKeystoneIdentity role("u", RGW_PERM_NONE, TYPE_ROLE);
  EXPECT_FALSE(is_capped_local_identity(RGW_PERM_NONE, role));
  const CappedKeystoneIdentity web("u", RGW_PERM_NONE, TYPE_WEB);
  EXPECT_FALSE(is_capped_local_identity(RGW_PERM_NONE, web));
}

// Every action that reaches the account-scoped shortcut without a mandatory
// policy, and every topic action, maps to a permission a mask can grant, so
// a capped identity is refused only what its mask lacks.
TEST(CappedIdentity, ShortcutActionsMapped)
{
  using namespace rgw::IAM;
  for (uint64_t op : {s3ListAllMyBuckets, s3CreateBucket,
                      s3PutBucketOwnershipControls,
                      s3vectorsCreateVectorBucket, s3vectorsListVectorBuckets,
                      snsCreateTopic, snsDeleteTopic, snsGetTopicAttributes,
                      snsSetTopicAttributes, snsListTopics, snsPublish}) {
    const int perm = op_to_perm(op);
    EXPECT_NE(RGW_PERM_INVALID, perm) << op;
    EXPECT_EQ(perm, perm & RGW_PERM_FULL_CONTROL) << op;
  }
}

// ---------------------------------------------------------------------
// Part 3: the shared owner-grant primitive, verify_owner_permission().
//
// A capped identity owns its project's resources, so ownership alone must
// not let it perform a write while read-class operations still pass. This
// is the single place an owner-based grant consults the cap; the SNS topic
// path (verify_topic_permission) and bucket mdsearch both funnel through
// it, so these tests cover the SNS Set/Delete/CreateTopic-overwrite bypass
// and the mdsearch owner gates at once.
// ---------------------------------------------------------------------

// op_to_perm() must classify the SNS actions that reach the owner grant,
// otherwise they would fall through to RGW_PERM_INVALID and the primitive
// could not tell a topic read from a topic write. A topic is notification
// configuration, so reading and changing it take the ACP permissions, as
// s3:GetBucketNotification and s3:PutBucketNotification do.
TEST(KeystoneOwnerCap, SnsOpsClassified)
{
  using namespace rgw::IAM;
  EXPECT_EQ(RGW_PERM_READ_ACP,  op_to_perm(snsGetTopicAttributes));
  EXPECT_EQ(RGW_PERM_READ_ACP,  op_to_perm(snsListTopics));
  EXPECT_EQ(RGW_PERM_WRITE_ACP, op_to_perm(snsCreateTopic));
  EXPECT_EQ(RGW_PERM_WRITE_ACP, op_to_perm(snsSetTopicAttributes));
  EXPECT_EQ(RGW_PERM_WRITE_ACP, op_to_perm(snsDeleteTopic));
  EXPECT_EQ(RGW_PERM_WRITE,     op_to_perm(snsPublish));
  EXPECT_EQ(op_to_perm(s3GetBucketNotification),
            op_to_perm(snsGetTopicAttributes));
  EXPECT_EQ(op_to_perm(s3PutBucketNotification),
            op_to_perm(snsSetTopicAttributes));
}

// With the permissions op_to_perm() gives the topic actions, the owner grant
// of verify_owner_permission() lets a subuser read or change a topic only
// with full control, as only full control reads or changes a bucket's
// notification configuration; publishing needs write. (The topic API's own
// check of a subuser compares the same permissions in
// verify_topic_permission(), which needs a req_state and is not tested here.)
TEST(KeystoneOwnerCap, SubuserOwnerGrantForTopicActions)
{
  using namespace rgw::IAM;
  const rgw_owner owner;
  for (uint32_t mask : {RGW_PERM_NONE, RGW_PERM_READ, RGW_PERM_WRITE,
                        RGW_PERM_READ | RGW_PERM_WRITE}) {
    CappedKeystoneIdentity sub("u", mask, TYPE_RGW, true /* owns */);
    for (uint64_t op : {snsGetTopicAttributes, snsCreateTopic,
                        snsSetTopicAttributes, snsDeleteTopic}) {
      EXPECT_FALSE(verify_owner_permission(sub, mask, owner, op_to_perm(op)))
          << mask << " " << op;
    }
    // publishing to its user's topic follows the write level
    EXPECT_EQ(bool(mask & RGW_PERM_WRITE),
              verify_owner_permission(sub, mask, owner,
                                      op_to_perm(snsPublish))) << mask;
  }
  CappedKeystoneIdentity full("u", RGW_PERM_FULL_CONTROL, TYPE_RGW,
                              true /* owns */);
  EXPECT_TRUE(verify_owner_permission(full, RGW_PERM_FULL_CONTROL, owner,
                                      op_to_perm(snsSetTopicAttributes)));
}

TEST(KeystoneOwnerCap, ReaderOwnerReadAllowedWriteDenied)
{
  using namespace rgw::IAM;
  const rgw_owner owner;
  const uint32_t mask = RGW_PERM_READ | RGW_PERM_READ_ACP;
  // a project reader (Keystone, read-only mask) that owns the resource
  CappedKeystoneIdentity reader("u", mask, TYPE_KEYSTONE, true /* owns */);

  // reads through ownership pass ...
  EXPECT_TRUE(verify_owner_permission(reader, mask, owner,
                                      op_to_perm(snsGetTopicAttributes)));
  // ... writes do not: this is the SNS owner-fallback bypass being fixed
  EXPECT_FALSE(verify_owner_permission(reader, mask, owner,
                                       op_to_perm(snsSetTopicAttributes)));
  EXPECT_FALSE(verify_owner_permission(reader, mask, owner,
                                       op_to_perm(snsDeleteTopic)));
  EXPECT_FALSE(verify_owner_permission(reader, mask, owner,
                                       op_to_perm(snsCreateTopic)));
  // Publish is a write too: a read-only owner may not publish through the
  // topic owner fallback (verify_topic_permission gates the publish
  // default-allow on the cap).
  EXPECT_FALSE(verify_owner_permission(reader, mask, owner,
                                       op_to_perm(snsPublish)));
}

TEST(KeystoneOwnerCap, NonOwnerDenied)
{
  const rgw_owner owner;
  const uint32_t mask = RGW_PERM_READ | RGW_PERM_READ_ACP;
  // the same reader, but it does not own the resource: denied even a read
  CappedKeystoneIdentity reader("u", mask, TYPE_KEYSTONE, false /* owns */);
  EXPECT_FALSE(verify_owner_permission(reader, mask, owner, RGW_PERM_READ));
}

TEST(KeystoneOwnerCap, FullControlOwnerWriteAllowed)
{
  const rgw_owner owner;
  // a normal (uncapped) owner: full control, so the write passes
  CappedKeystoneIdentity user("u", RGW_PERM_FULL_CONTROL, TYPE_KEYSTONE,
                              true /* owns */);
  EXPECT_TRUE(verify_owner_permission(user, RGW_PERM_FULL_CONTROL, owner,
                                      RGW_PERM_WRITE));
}

TEST(KeystoneOwnerCap, ImplicitDenyOwnerGetsNothing)
{
  const rgw_owner owner;
  // implicit-deny mask (0): even a read is refused through ownership alone
  CappedKeystoneIdentity authed("u", RGW_PERM_NONE, TYPE_KEYSTONE,
                                true /* owns */);
  EXPECT_FALSE(verify_owner_permission(authed, RGW_PERM_NONE, owner,
                                       RGW_PERM_READ));
}

TEST(KeystoneOwnerCap, LocalSubuserOwnerCapped)
{
  const rgw_owner owner;
  // a subuser below full control owns its user's resources, but ownership
  // grants it only what its access level allows
  CappedKeystoneIdentity local("u", RGW_PERM_READ, TYPE_RGW, true /* owns */);
  EXPECT_FALSE(verify_owner_permission(local, RGW_PERM_READ, owner,
                                       RGW_PERM_WRITE));
  EXPECT_TRUE(verify_owner_permission(local, RGW_PERM_READ, owner,
                                      RGW_PERM_READ));
  CappedKeystoneIdentity none("u", RGW_PERM_NONE, TYPE_RGW, true /* owns */);
  EXPECT_FALSE(verify_owner_permission(none, RGW_PERM_NONE, owner,
                                       RGW_PERM_READ));
  // a full-control subuser, like its user, grants by ownership as before
  CappedKeystoneIdentity full("u", RGW_PERM_FULL_CONTROL, TYPE_RGW,
                              true /* owns */);
  EXPECT_TRUE(verify_owner_permission(full, RGW_PERM_FULL_CONTROL, owner,
                                      RGW_PERM_WRITE_ACP));
}

// ---------------------------------------------------------------------
// Part 4: the privileges of a user need its full control.
//
// The admin and system flags are the user's, not its keys'. A key of a
// subuser below full control, or a session token issued to one, does
// not carry them, whatever its user holds.
// ---------------------------------------------------------------------

// A user record held in memory; nothing here reads or writes a store.
class MemoryUser : public rgw::sal::StoreUser {
  using StoreUser::StoreUser;
  std::unique_ptr<User> clone() override {
    return std::make_unique<MemoryUser>(*this);
  }
  int read_attrs(const DoutPrefixProvider*, optional_yield) override {
    return -ENOTSUP;
  }
  int merge_and_store_attrs(const DoutPrefixProvider*, rgw::sal::Attrs&,
                            optional_yield) override {
    return -ENOTSUP;
  }
  int read_usage(const DoutPrefixProvider*, uint64_t, uint64_t, uint32_t,
                 bool*, RGWUsageIter&,
                 std::map<rgw_user_bucket, rgw_usage_log_entry>&) override {
    return -ENOTSUP;
  }
  int trim_usage(const DoutPrefixProvider*, uint64_t, uint64_t,
                 optional_yield) override {
    return -ENOTSUP;
  }
  int load_user(const DoutPrefixProvider*, optional_yield) override {
    return -ENOTSUP;
  }
  int store_user(const DoutPrefixProvider*, optional_yield, bool,
                 RGWUserInfo*) override {
    return -ENOTSUP;
  }
  int remove_user(const DoutPrefixProvider*, optional_yield) override {
    return -ENOTSUP;
  }
  int verify_mfa(const std::string&, bool*, const DoutPrefixProvider*,
                 optional_yield) override {
    return -ENOTSUP;
  }
  int list_groups(const DoutPrefixProvider*, optional_yield, std::string_view,
                  uint32_t, rgw::sal::GroupList&) override {
    return -ENOTSUP;
  }
};

// A user with one subuser of each access level: <id>:r, <id>:w, <id>:rw
// and <id>:f.
static RGWUserInfo make_user_with_subusers(const std::string& id)
{
  RGWUserInfo info;
  info.user_id = rgw_user(id);
  info.type = TYPE_RGW;
  const std::pair<const char*, uint32_t> levels[] = {
    {"r", RGW_PERM_READ}, {"w", RGW_PERM_WRITE},
    {"rw", RGW_PERM_READ | RGW_PERM_WRITE}, {"f", RGW_PERM_FULL_CONTROL}};
  for (const auto& [name, mask] : levels) {
    RGWSubUser sub;
    sub.name = id + ":" + name;
    sub.perm_mask = mask;
    info.subusers[sub.name] = sub;
  }
  return info;
}

// The identity of a key of the user: the user's own key when subuser is
// empty, otherwise a key of that subuser; with token_mask, a session token
// issued with that mask.
static rgw::auth::LocalApplier make_local(
    CephContext* cct, const RGWUserInfo& info, const std::string& subuser,
    std::optional<uint32_t> token_mask = std::nullopt,
    std::optional<RGWAccountInfo> account = std::nullopt)
{
  return rgw::auth::LocalApplier(
      cct, std::make_unique<MemoryUser>(info), std::move(account), {},
      subuser.empty() ? rgw::auth::LocalApplier::NO_SUBUSER : subuser,
      token_mask, "access-key");
}

TEST(UserPrivileges, KeyMask)
{
  const RGWUserInfo info = make_user_with_subusers("par");
  using rgw::auth::LocalApplier;
  EXPECT_EQ(RGW_PERM_FULL_CONTROL, LocalApplier::get_perm_mask("", info));
  EXPECT_EQ(RGW_PERM_FULL_CONTROL, LocalApplier::get_perm_mask("par:f", info));
  EXPECT_EQ(RGW_PERM_READ, LocalApplier::get_perm_mask("par:r", info));
  EXPECT_EQ(RGW_PERM_READ | RGW_PERM_WRITE,
            LocalApplier::get_perm_mask("par:rw", info));
  // a key that names a subuser that no longer exists gets nothing
  EXPECT_EQ(RGW_PERM_NONE, LocalApplier::get_perm_mask("par:gone", info));
}

TEST(UserPrivileges, AdminAndSystemFlagsNeedFullControl)
{
  boost::intrusive_ptr<CephContext> cct(
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  for (const bool system : {false, true}) {
    RGWUserInfo info = make_user_with_subusers("par");
    if (system) {
      info.system = 1;
    } else {
      info.admin = 1;
    }
    EXPECT_TRUE(make_local(cct.get(), info, "").is_admin()) << system;
    EXPECT_TRUE(make_local(cct.get(), info, "par:f").is_admin()) << system;
    for (const char* sub : {"par:r", "par:w", "par:rw", "par:gone"}) {
      EXPECT_FALSE(make_local(cct.get(), info, sub).is_admin())
          << system << " " << sub;
    }
    // a session token keeps the mask it was issued with
    EXPECT_FALSE(make_local(cct.get(), info, "", RGW_PERM_READ).is_admin())
        << system;
    EXPECT_TRUE(make_local(cct.get(), info, "",
                           RGW_PERM_FULL_CONTROL).is_admin()) << system;
  }
  const RGWUserInfo plain = make_user_with_subusers("par");
  EXPECT_FALSE(make_local(cct.get(), plain, "").is_admin());
  EXPECT_FALSE(make_local(cct.get(), plain, "par:f").is_admin());
}

// The system flag and admin caps follow the key's own mask; Keystone tokens,
// which name no subuser, keep answering by the Keystone role rules.
TEST(UserPrivileges, LimitedKey)
{
  boost::intrusive_ptr<CephContext> cct(
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  RGWUserInfo info = make_user_with_subusers("par");
  EXPECT_FALSE(rgw::auth::is_limited_key(make_local(cct.get(), info, "")));
  EXPECT_FALSE(rgw::auth::is_limited_key(make_local(cct.get(), info, "par:f")));
  EXPECT_TRUE(rgw::auth::is_limited_key(make_local(cct.get(), info, "par:r")));
  EXPECT_TRUE(rgw::auth::is_limited_key(
      make_local(cct.get(), info, "", RGW_PERM_READ)));
  // a subuser's key of a user that Keystone provisioned is a key too
  info.type = TYPE_KEYSTONE;
  EXPECT_TRUE(rgw::auth::is_limited_key(make_local(cct.get(), info, "par:r")));
  // a Keystone token below full control (a project reader, an implicit-deny
  // role) and an LDAP session token of a subuser
  const CappedKeystoneIdentity reader("u", RGW_PERM_READ | RGW_PERM_READ_ACP,
                                      TYPE_KEYSTONE);
  EXPECT_FALSE(rgw::auth::is_limited_key(reader));
  const CappedKeystoneIdentity deny("u", RGW_PERM_NONE, TYPE_KEYSTONE);
  EXPECT_FALSE(rgw::auth::is_limited_key(deny));
  const CappedKeystoneIdentity ldap_token("u", RGW_PERM_READ, TYPE_LDAP);
  EXPECT_TRUE(rgw::auth::is_limited_key(ldap_token));
}

// A key of a system user makes a system request (radosgw then honors the
// rgwx- parameters and the admin override); a key of one of its subusers
// below full control makes an ordinary request.
TEST(UserPrivileges, SystemRequestNeedsFullControl)
{
  boost::intrusive_ptr<CephContext> cct(
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  const NoDoutPrefix ndp(cct.get(), ceph_subsys_rgw);
  RGWUserInfo info = make_user_with_subusers("sys");
  info.system = 1;
  struct Case {
    std::string subuser;
    std::optional<uint32_t> token_mask;
    bool system;
  };
  for (const Case& c : {Case{"", std::nullopt, true},
                        Case{"sys:f", std::nullopt, true},
                        Case{"sys:r", std::nullopt, false},
                        Case{"sys:w", std::nullopt, false},
                        Case{"sys:rw", std::nullopt, false},
                        Case{"sys:gone", std::nullopt, false},
                        Case{"", RGW_PERM_READ, false},
                        Case{"", RGW_PERM_FULL_CONTROL, true}}) {
    RGWProcessEnv penv;
    RGWEnv env;
    req_state s(cct.get(), penv, &env, 0);
    auto apl = rgw::auth::add_sysreq(
        cct.get(), nullptr, &s,
        make_local(cct.get(), info, c.subuser, c.token_mask));
    const auto user = apl.load_acct_info(&ndp);
    apl.modify_request_state(&ndp, &s);
    EXPECT_EQ(c.system, s.system_request) << c.subuser;
    EXPECT_EQ(c.system, apl.is_admin()) << c.subuser;
  }
}

// The admin capabilities of a user are used by its own keys and a full
// subuser's; a key of a subuser below full control and a session token
// issued to one use none. A Keystone token keeps its project user's caps.
TEST(UserPrivileges, AdminCapsNeedFullControl)
{
  boost::intrusive_ptr<CephContext> cct(
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  RGWUserInfo info = make_user_with_subusers("cap");
  ASSERT_EQ(0, info.caps.add_from_string("users=*;buckets=read"));
  struct Case { uint32_t mask; uint32_t type; bool caps; };
  for (const Case& c : {Case{RGW_PERM_FULL_CONTROL, TYPE_RGW, true},
                        Case{RGW_PERM_FULL_CONTROL, TYPE_KEYSTONE, true},
                        Case{RGW_PERM_READ, TYPE_RGW, false},
                        Case{RGW_PERM_WRITE, TYPE_RGW, false},
                        Case{RGW_PERM_READ | RGW_PERM_WRITE, TYPE_RGW, false},
                        Case{RGW_PERM_NONE, TYPE_RGW, false},
                        Case{RGW_PERM_READ, TYPE_LDAP, false},
                        Case{RGW_PERM_READ, TYPE_ROOT, false},
                        Case{RGW_PERM_READ | RGW_PERM_READ_ACP,
                             TYPE_KEYSTONE, true},
                        Case{RGW_PERM_NONE, TYPE_KEYSTONE, true}}) {
    RGWProcessEnv penv;
    RGWEnv env;
    req_state s(cct.get(), penv, &env, 0);
    std::unique_ptr<rgw::sal::User> user = std::make_unique<MemoryUser>(info);
    s.set_user(user);
    s.auth.identity = std::make_unique<CappedKeystoneIdentity>(
        "cap", c.mask, c.type, false, c.type == TYPE_ROOT);
    const int expected = c.caps ? 0 : -EPERM;
    EXPECT_EQ(expected, get_request_caps(&s).check_cap("users", RGW_CAP_WRITE))
        << c.mask << " " << c.type;
    EXPECT_EQ(expected, get_request_caps(&s).check_cap("buckets", RGW_CAP_READ))
        << c.mask << " " << c.type;
  }
}

// An account root's subuser below full control is not the account root.
TEST(UserPrivileges, AccountRootNeedsFullControl)
{
  boost::intrusive_ptr<CephContext> cct(
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  RGWUserInfo info = make_user_with_subusers("root");
  info.type = TYPE_ROOT;
  info.account_id = "RGW11111111111111111";
  RGWAccountInfo account;
  account.id = info.account_id;
  const rgw_owner owner = account.id;
  struct Case {
    std::string subuser;
    std::optional<uint32_t> token_mask;
    bool root;
  };
  for (const Case& c : {Case{"", std::nullopt, true},
                        Case{"root:f", std::nullopt, true},
                        Case{"root:r", std::nullopt, false},
                        Case{"root:w", std::nullopt, false},
                        Case{"root:rw", std::nullopt, false},
                        Case{"root:gone", std::nullopt, false},
                        Case{"", RGW_PERM_READ, false},
                        Case{"", RGW_PERM_FULL_CONTROL, true}}) {
    const auto apl = make_local(cct.get(), info, c.subuser, c.token_mask,
                                account);
    EXPECT_EQ(c.root, apl.is_root()) << c.subuser;
    EXPECT_EQ(c.root, apl.is_root_of(owner)) << c.subuser;
    // it still belongs to the account
    EXPECT_TRUE(apl.is_owner_of(owner)) << c.subuser;
  }
  // an account user that is not the root is no root at any level
  RGWUserInfo user = make_user_with_subusers("user");
  user.account_id = account.id;
  EXPECT_FALSE(make_local(cct.get(), user, "", std::nullopt, account).is_root());
}

// The account root's implicit grant reaches a key below full control only
// for the actions its access level covers, as an owner's grant does;
// actions that no access level describes (IAM, STS) need full control.
TEST(UserPrivileges, AccountRootGrantFollowsAccessLevel)
{
  using namespace rgw::IAM;
  boost::intrusive_ptr<CephContext> cct(
      new CephContext(CEPH_ENTITY_TYPE_CLIENT), false);
  const NoDoutPrefix ndp(cct.get(), ceph_subsys_rgw);
  const Environment env;
  rgw_bucket b;
  b.name = "bucket";
  const rgw::ARN arn(b, "obj");
  for (uint32_t mask : {RGW_PERM_FULL_CONTROL, RGW_PERM_READ, RGW_PERM_WRITE,
                        RGW_PERM_READ | RGW_PERM_WRITE, RGW_PERM_NONE}) {
    const CappedKeystoneIdentity root("root", mask, TYPE_ROOT, true, true);
    for (uint64_t op : {s3GetObject, s3ListBucket, s3PutObject,
                        s3DeleteObject, s3GetBucketPolicy, s3PutBucketPolicy,
                        s3PutObjectAcl, iamCreateUser, iamCreateAccessKey,
                        iamAttachUserPolicy, stsAssumeRole,
                        stsGetSessionToken}) {
      const uint32_t perm = op_to_perm(op);
      const bool allowed = mask == RGW_PERM_FULL_CONTROL ||
                           (perm & mask) == perm;
      EXPECT_EQ(allowed ? Effect::Allow : Effect::Pass,
                evaluate_iam_policies(&ndp, env, root, true, op, arn, arn,
                                      boost::none, {}, {}, false))
          << mask << " " << op;
      // the grant is the root's: without it nothing is allowed
      EXPECT_EQ(Effect::Pass,
                evaluate_iam_policies(&ndp, env, root, false, op, arn, arn,
                                      boost::none, {}, {}, false))
          << mask << " " << op;
    }
  }
  // what the read level covers and what it does not
  const CappedKeystoneIdentity read("root", RGW_PERM_READ, TYPE_ROOT, true,
                                    true);
  EXPECT_EQ(Effect::Allow,
            evaluate_iam_policies(&ndp, env, read, true, s3GetObject, arn, arn,
                                  boost::none, {}, {}, false));
  for (uint64_t op : {s3PutObject, iamCreateUser, stsAssumeRole}) {
    EXPECT_EQ(Effect::Pass,
              evaluate_iam_policies(&ndp, env, read, true, op, arn, arn,
                                    boost::none, {}, {}, false)) << op;
  }
}

// No identity below full control assumes a role: a capped identity, and a
// subuser below full of an account user or root, or a session token of one.
// The users' own keys, full subusers and identities without a mask of their
// own (roles are refused as role chaining, web identities) are not refused
// here.
TEST(UserPrivileges, AssumeRoleNeedsFullControl)
{
  struct Case { uint32_t mask; uint32_t type; bool in_account; bool refused; };
  for (const Case& c : {Case{RGW_PERM_READ, TYPE_RGW, false, true},
                        Case{RGW_PERM_READ | RGW_PERM_WRITE, TYPE_NONE, false, true},
                        Case{RGW_PERM_READ, TYPE_LDAP, false, true},
                        Case{RGW_PERM_READ | RGW_PERM_READ_ACP, TYPE_KEYSTONE,
                             false, true},
                        Case{RGW_PERM_READ, TYPE_RGW, true, true},
                        Case{RGW_PERM_WRITE, TYPE_RGW, true, true},
                        Case{RGW_PERM_NONE, TYPE_RGW, true, true},
                        Case{RGW_PERM_READ, TYPE_ROOT, true, true},
                        Case{RGW_PERM_FULL_CONTROL, TYPE_RGW, true, false},
                        Case{RGW_PERM_FULL_CONTROL, TYPE_ROOT, true, false},
                        Case{RGW_PERM_FULL_CONTROL, TYPE_RGW, false, false},
                        Case{RGW_PERM_FULL_CONTROL, TYPE_KEYSTONE, false, false},
                        Case{RGW_PERM_NONE, TYPE_WEB, false, false}}) {
    const CappedKeystoneIdentity id("u", c.mask, c.type, false, c.in_account);
    EXPECT_EQ(c.refused, may_not_assume_role(c.mask, id))
        << c.mask << " " << c.type << " " << c.in_account;
  }
}
