// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "common/dout.h"
#include "rgw_basic_types.h"
#include "rgw_iam_policy.h"
#include "rgw_iceberg_types.h"

struct req_state;
class CephContext;
namespace rgw::auth { class Identity; }

namespace rgw::iceberg {

struct CallerContext {
  std::string account_id;
  std::string tenant;
  std::string user_id;
  rgw_owner owner;
  std::string owner_display_name;
  std::string principal_arn;
  bool is_root = false;
  bool is_admin = false;
  bool is_anonymous = false;
  bool has_account = false;

  const rgw::auth::Identity* identity = nullptr;
  std::shared_ptr<const rgw::auth::Identity> owned_identity;
  rgw::IAM::Environment base_env;
  std::vector<rgw::IAM::Policy> identity_policies;
  std::vector<rgw::IAM::Policy> session_policies;

  static CallerContext from_req_state(const req_state* s);
};

struct S3TablesAuthRequest {
  uint64_t action = 0;
  std::string resource_arn;
  std::string resource_owner_account_id;
  rgw_owner resource_owner;
  std::string ns_name;
  std::string table_name;
  std::string table_bucket_policy_json;
  std::string table_policy_json;
};

struct VendedCredentials {
  std::string access_key_id;
  std::string secret_access_key;
  std::string session_token;
  std::string expiration_iso8601;
  uint64_t expiration_epoch_ms = 0;
  bool can_read = false;
  bool can_write = false;
};

// Format namespace levels for s3tables:namespace IAM condition key
// (single-level ["sales"] -> "sales"; multi-level ["a","b"] -> "a.b").
std::string format_condition_namespace(const std::vector<std::string>& levels);

// Evaluate S3 Tables authorization combining identity policies, session policies,
// Table Bucket resource policy, and Table resource policy with s3tables:* condition keys.
bool authorize_s3tables(const DoutPrefixProvider* dpp,
                        CephContext* cct,
                        const CallerContext& caller,
                        const S3TablesAuthRequest& req);

// Validate an S3 Tables Table Bucket or Table resource policy JSON document.
bool validate_resource_policy_json(CephContext* cct,
                                   const std::string& owner_account_id,
                                   const std::string& policy_json,
                                   std::string* err = nullptr);

// Build the compact least-privilege S3 policy JSON for a managed table prefix.
std::string build_vended_table_policy_json(const std::string& tenant,
                                           const std::string& backing_bucket_name,
                                           const std::string& table_uuid,
                                           bool allow_write);

// Check whether a CLS rule principal string (IAM ARN, user ID, account wildcard,
// glob pattern, or '*' / 'PUBLIC') matches the caller.
bool cls_principal_matches(std::string_view rule_principal,
                           const CallerContext& caller);

// Check whether the caller is subject to any column-level restriction or masking
// on `entity` (fail-closed on malformed cls_policy_json).
// Used to deny direct S3 credential vending when raw Parquet access would bypass CLS.
bool is_caller_column_restricted(const CallerContext& caller,
                                 const TableBucketRecord& tb,
                                 const EntityRecord& entity);

// Check s3tables:GetTableData / s3tables:PutTableData and mint locked-down vended STS
// credentials scoped strictly to s3://<backing_bucket>/<table_uuid>/*.
// Returns 0 on success, -EACCES if neither GetTableData nor PutTableData is permitted,
// or -EPERM if direct S3 vending is blocked by active column-level security/masking.
int mint_table_credentials(const DoutPrefixProvider* dpp,
                           CephContext* cct,
                           const CallerContext& caller,
                           const TableBucketRecord& tb,
                           const std::vector<std::string>& ns_levels,
                           const std::string& table_name,
                           const EntityRecord& entity,
                           uint64_t ttl_secs,
                           VendedCredentials& out);

// Check if signing service name is permitted by rgw_iceberg_signing_names CSV config.
bool is_signing_service_allowed(CephContext* cct, std::string_view service);

// Stateless HMAC-SHA256 bearer token for Phase B Flight SQL (minted by POST /v1/flight-token).
struct FlightTokenClaims {
  std::string account_id;
  std::string tenant;
  std::string user_id;
  std::string principal_arn;
  bool is_root = false;
  bool is_admin = false;
  bool has_account = false;
  uint64_t expires_at_epoch_sec = 0;
};

std::string mint_flight_bearer_token(CephContext* cct,
                                     const CallerContext& caller,
                                     uint64_t ttl_secs,
                                     uint64_t* out_expires_epoch_sec = nullptr);

std::optional<FlightTokenClaims> verify_flight_bearer_token(CephContext* cct,
                                                            std::string_view token);

} // namespace rgw::iceberg
