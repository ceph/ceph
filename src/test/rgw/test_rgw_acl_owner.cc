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

#include <algorithm>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "include/function2.hpp"
#include "rgw_acl.h"
#include "rgw_acl_s3.h"
#include "rgw_auth.h"
#include "rgw_common.h"

using rgw::auth::Identity;
using rgw::auth::Principal;

namespace {

const rgw_account_id ACCOUNT{"RGW11111111111111111"};
const rgw_account_id OTHER_ACCOUNT{"RGW22222222222222222"};

std::optional<RGWAccountInfo> make_account(
    const std::optional<rgw_account_id>& id)
{
  if (!id) {
    return std::nullopt;
  }
  RGWAccountInfo info;
  info.id = *id;
  return info;
}

// Owns its user ids and, like an account user, the id of its account. A local
// user owns one user id, a Keystone user may own two spellings of it, and an
// account role's session owns only the account.
class TestIdentity : public Identity {
  const std::vector<rgw_user> users;
  const std::optional<RGWAccountInfo> account;
  const uint32_t type;
public:
  TestIdentity(std::vector<rgw_user> users,
               const std::optional<rgw_account_id>& account_id,
               uint32_t type = TYPE_RGW)
    : users(std::move(users)), account(make_account(account_id)), type(type) {}

  ACLOwner get_aclowner() const override {
    if (account) {
      return {account->id, ""};
    }
    return {users.front(), ""};
  }
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider*,
                                  const aclspec_t&) const override {
    return 0;
  }
  bool is_admin() const override { return false; }
  bool is_owner_of(const rgw_owner& o) const override {
    return std::visit(fu2::overload(
        [this] (const rgw_user& u) {
          return std::find(users.begin(), users.end(), u) != users.end();
        },
        [this] (const rgw_account_id& a) {
          return account && a == account->id;
        }), o);
  }
  bool is_root() const override { return type == TYPE_ROOT; }
  uint32_t get_perm_mask() const override { return RGW_PERM_FULL_CONTROL; }
  void to_str(std::ostream& out) const override { out << get_aclowner().id; }
  bool is_identity(const Principal&) const override { return false; }
  uint32_t get_identity_type() const override { return type; }
  std::optional<rgw::ARN> get_caller_identity() const override {
    return std::nullopt;
  }
  std::string get_acct_name() const override { return {}; }
  std::string get_subuser() const override { return {}; }
  const std::string& get_tenant() const override {
    static const std::string no_tenant;
    return users.empty() ? no_tenant : users.front().tenant;
  }
  const std::optional<RGWAccountInfo>& get_account() const override {
    return account;
  }
};

ACLOwner owner_of(const rgw_owner& id) {
  return ACLOwner{id, to_string(id)};
}

// A replacement policy as parse_policy() returns it: the owner the request
// names, with a FULL_CONTROL grant to that owner.
RGWAccessControlPolicy requested(const rgw_owner& id) {
  RGWAccessControlPolicy policy;
  policy.create_default(id, to_string(id));
  return policy;
}

const rgw_user ALICE{"alice"};
const rgw_user USER1{"RGW-user-1"};
const rgw_user USER2{"RGW-user-2"};
const rgw_user ROOT_USER{"RGW-root"};

} // anonymous namespace

TEST(CheckAclOwner, SameOwner)
{
  const TestIdentity user{{ALICE}, std::nullopt};
  auto policy = requested(ALICE);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(user, owner_of(ALICE), policy));
  EXPECT_EQ(rgw_owner{ALICE}, policy.get_owner().id);
}

TEST(CheckAclOwner, OtherUser)
{
  const TestIdentity user{{ALICE}, std::nullopt};
  auto policy = requested(rgw_user("bob"));
  EXPECT_EQ(-EPERM, rgw::s3::check_acl_owner(user, owner_of(ALICE), policy));
}

TEST(CheckAclOwner, UserNamesItselfOnAnotherUsersAcl)
{
  const TestIdentity user{{rgw_user("bob")}, std::nullopt};
  auto policy = requested(rgw_user("bob"));
  EXPECT_EQ(-EPERM, rgw::s3::check_acl_owner(user, owner_of(ALICE), policy));
}

TEST(CheckAclOwner, AccountUserNamesItsUserIdOnAccountAcl)
{
  const TestIdentity user{{USER1}, ACCOUNT};
  auto policy = requested(USER1);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(user, owner_of(ACCOUNT), policy));
  EXPECT_EQ(rgw_owner{ACCOUNT}, policy.get_owner().id);
}

TEST(CheckAclOwner, AccountRootNamesItsUserIdOnAccountAcl)
{
  const TestIdentity root{{ROOT_USER}, ACCOUNT, TYPE_ROOT};
  auto policy = requested(ROOT_USER);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(root, owner_of(ACCOUNT), policy));
  EXPECT_EQ(rgw_owner{ACCOUNT}, policy.get_owner().id);
}

TEST(CheckAclOwner, AccountUserNamesAccount)
{
  const TestIdentity user{{USER1}, ACCOUNT};
  auto policy = requested(ACCOUNT);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(user, owner_of(ACCOUNT), policy));
  EXPECT_EQ(rgw_owner{ACCOUNT}, policy.get_owner().id);
}

TEST(CheckAclOwner, MigratedUserNamesAccountOnItsOwnAcl)
{
  // an object written before its owner was migrated into the account
  const TestIdentity user{{ALICE}, ACCOUNT};
  auto policy = requested(ACCOUNT);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(user, owner_of(ALICE), policy));
  EXPECT_EQ(rgw_owner{ACCOUNT}, policy.get_owner().id);
}

TEST(CheckAclOwner, MigratedUserNamesItsUserIdOnAccountAcl)
{
  const TestIdentity user{{ALICE}, ACCOUNT};
  auto policy = requested(ALICE);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(user, owner_of(ACCOUNT), policy));
  EXPECT_EQ(rgw_owner{ACCOUNT}, policy.get_owner().id);
}

TEST(CheckAclOwner, AccountRootMovesItsUserIdAclToAccount)
{
  const TestIdentity root{{ROOT_USER}, ACCOUNT, TYPE_ROOT};
  auto policy = requested(ACCOUNT);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(root, owner_of(ROOT_USER), policy));
  EXPECT_EQ(rgw_owner{ACCOUNT}, policy.get_owner().id);
}

TEST(CheckAclOwner, KeepsGrantsWhenKeepingOwner)
{
  const TestIdentity user{{USER1}, ACCOUNT};
  auto policy = requested(USER1);
  const auto grants = policy.get_acl().get_grant_map();
  ASSERT_EQ(0, rgw::s3::check_acl_owner(user, owner_of(ACCOUNT), policy));
  EXPECT_EQ(grants, policy.get_acl().get_grant_map());
}

TEST(CheckAclOwner, KeepsGrantsWhenMovingToAccount)
{
  const TestIdentity user{{USER1}, ACCOUNT};
  auto policy = requested(ACCOUNT);
  const auto grants = policy.get_acl().get_grant_map();
  ASSERT_EQ(0, rgw::s3::check_acl_owner(user, owner_of(USER1), policy));
  EXPECT_EQ(grants, policy.get_acl().get_grant_map());
}

TEST(CheckAclOwner, AccountUserNamesAnotherUserOfItsAccount)
{
  const TestIdentity user{{USER1}, ACCOUNT};
  auto policy = requested(USER2);
  EXPECT_EQ(-EPERM, rgw::s3::check_acl_owner(user, owner_of(ACCOUNT), policy));
}

TEST(CheckAclOwner, AccountUserNamesAccountOnAnotherUsersAcl)
{
  const TestIdentity user{{USER1}, ACCOUNT};
  auto policy = requested(ACCOUNT);
  EXPECT_EQ(-EPERM, rgw::s3::check_acl_owner(user, owner_of(USER2), policy));
}

TEST(CheckAclOwner, AccountUserNamesItsUserIdOnAnotherAccountsAcl)
{
  const TestIdentity user{{USER1}, ACCOUNT};
  auto policy = requested(USER1);
  EXPECT_EQ(-EPERM, rgw::s3::check_acl_owner(user, owner_of(OTHER_ACCOUNT),
                                             policy));
}

TEST(CheckAclOwner, AccountUserNamesAnotherAccount)
{
  const TestIdentity user{{USER1}, ACCOUNT};
  auto policy = requested(OTHER_ACCOUNT);
  EXPECT_EQ(-EPERM, rgw::s3::check_acl_owner(user, owner_of(ACCOUNT), policy));
  policy = requested(OTHER_ACCOUNT);
  EXPECT_EQ(-EPERM, rgw::s3::check_acl_owner(user, owner_of(USER1), policy));
}

TEST(CheckAclOwner, TenantedAccountUser)
{
  const rgw_user bob{"tenant", "bob"};
  const TestIdentity user{{bob}, ACCOUNT};
  auto policy = requested(bob);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(user, owner_of(ACCOUNT), policy));
  EXPECT_EQ(rgw_owner{ACCOUNT}, policy.get_owner().id);
  policy = requested(ACCOUNT);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(user, owner_of(bob), policy));
  EXPECT_EQ(rgw_owner{ACCOUNT}, policy.get_owner().id);
}

TEST(CheckAclOwner, TwoUserIdsWithoutAccount)
{
  // a Keystone user owns its id with and without the tenant spelled out
  const rgw_user tenanted{"alice", "alice"};
  const TestIdentity user{{ALICE, tenanted}, std::nullopt};
  auto policy = requested(tenanted);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(user, owner_of(ALICE), policy));
  EXPECT_EQ(rgw_owner{ALICE}, policy.get_owner().id);
}

TEST(CheckAclOwner, RoleSessionOwnsOnlyItsAccount)
{
  const TestIdentity role{{}, ACCOUNT, TYPE_ROLE};
  auto policy = requested(ACCOUNT);
  EXPECT_EQ(-EPERM, rgw::s3::check_acl_owner(role, owner_of(USER1), policy));
  policy = requested(USER1);
  EXPECT_EQ(-EPERM, rgw::s3::check_acl_owner(role, owner_of(ACCOUNT), policy));
}

TEST(CheckAclOwner, NoExistingOwner)
{
  const TestIdentity user{{ALICE}, std::nullopt};
  auto policy = requested(ALICE);
  EXPECT_EQ(0, rgw::s3::check_acl_owner(user, ACLOwner{}, policy));
  EXPECT_EQ(rgw_owner{ALICE}, policy.get_owner().id);
}
