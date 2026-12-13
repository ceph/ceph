#ifndef CEPH_RGW_PERMISSIONS_H
 #define CEPH_RGW_PERMISSIONS_H

#include "rgw_iam_policy.h"
#include "rgw_object_ownership.h"
#include "rgw_public_access.h"

#include <cstdint>
#include <span>
#include <tuple>
#include <vector>

class DoutPrefixProvider;
class RGWAccessControlPolicy;
struct rgw_obj;

// Environment and identity are borrowed; owner facts survive asynchronous replication:
struct permission_context final
{
  const rgw::IAM::Environment& env;

  const rgw::auth::Identity& identity;

  rgw_owner bucket_owner;

  rgw::s3::ObjectOwnership bucket_object_ownership = rgw::s3::ObjectOwnership::ObjectWriter;

  int perm_mask = 0;

  std::uint8_t defer_to_bucket_acls = 0;

  PublicAccessBlockConfiguration public_access_block;

  bool requester_pays = false;

  bool requester_payer = false;

  bool enforce_swift_acls = false;

  const char *referer = nullptr;

};

// Independent resource contexts retain account-aware native IAM and ACL semantics:
bool verify_bucket_permission(const DoutPrefixProvider* dpp, const permission_context& state,
  const rgw::ARN& arn, const RGWAccessControlPolicy& user_acl,
  const RGWAccessControlPolicy& bucket_acl, const boost::optional<rgw::IAM::Policy>& policy,
  const std::vector<rgw::IAM::Policy>& identity_policies,
  const std::vector<rgw::IAM::Policy>& session_policies, uint64_t action,
  bool* granted_by_acl = nullptr);
bool verify_object_permission(const DoutPrefixProvider* dpp, const permission_context& state,
  const rgw_obj& object, const RGWAccessControlPolicy& user_acl,
  const RGWAccessControlPolicy& bucket_acl, const RGWAccessControlPolicy& object_acl,
  const boost::optional<rgw::IAM::Policy>& policy,
  const std::vector<rgw::IAM::Policy>& identity_policies,
  const std::vector<rgw::IAM::Policy>& session_policies, uint64_t action,
  bool* granted_by_acl = nullptr);

bool verify_bucket_permission_no_policy(const DoutPrefixProvider* dpp,
  const permission_context& state, const RGWAccessControlPolicy& user_acl,
  const RGWAccessControlPolicy& bucket_acl, int permission, bool* granted_by_acl = nullptr);
bool verify_user_permission_no_policy(const DoutPrefixProvider* dpp,
  const permission_context& state, const RGWAccessControlPolicy& user_acl, int permission);
bool verify_object_permission_no_policy(const DoutPrefixProvider* dpp,
  const permission_context& state, const RGWAccessControlPolicy& user_acl,
  const RGWAccessControlPolicy& bucket_acl, const RGWAccessControlPolicy& object_acl,
  int permission, bool* granted_by_acl = nullptr);

// Replication supplies its own account classification from the retained bucket ACL:
bool verify_bucket_permission(const DoutPrefixProvider* dpp, const permission_context& state,
  const rgw::ARN& arn, bool account_root, const RGWAccessControlPolicy& user_acl,
  const RGWAccessControlPolicy& bucket_acl, const boost::optional<rgw::IAM::Policy>& policy,
  const std::vector<rgw::IAM::Policy>& identity_policies,
  const std::vector<rgw::IAM::Policy>& session_policies, uint64_t action, bool cross_account,
  bool* granted_by_acl = nullptr);

std::tuple<bool, bool> rgw_check_policy_condition(
  const boost::optional<rgw::IAM::Policy>& policy,
  std::span<const rgw::IAM::Policy> identity_policies,
  std::span<const rgw::IAM::Policy> session_policies, bool check_object_tags = true);

#endif // CEPH_RGW_PERMISSIONS_H
