// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_iceberg_auth.h"

#include <chrono>
#include <fmt/format.h>
#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <sstream>

#include "common/ceph_json.h"
#include "common/errno.h"
#include "rgw_auth.h"
#include "rgw_b64.h"
#include "rgw_common.h"
#include "rgw_sal.h"
#include "rgw_sts.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::iceberg {

namespace {

using rgw::ARN;
using rgw::IAM::Effect;
using rgw::IAM::Policy;
using rgw::IAM::PolicyParseException;

Effect eval_identity_policies(const DoutPrefixProvider* dpp,
                              const std::vector<Policy>& policies,
                              const rgw::IAM::Environment& env,
                              uint64_t action,
                              const ARN& resource_arn) {
  Effect result = Effect::Pass;
  boost::optional<rgw::auth::Principal> unused_princ;
  for (const auto& p : policies) {
    Effect e = p.eval(dpp, env, boost::none, action, resource_arn, unused_princ);
    if (e == Effect::Deny) {
      return Effect::Deny;
    }
    if (e == Effect::Allow) {
      result = Effect::Allow;
    }
  }
  return result;
}

Effect eval_single_resource_policy(const DoutPrefixProvider* dpp,
                                   CephContext* cct,
                                   const std::string& owner_account_id,
                                   const std::string& policy_json,
                                   const rgw::IAM::Environment& env,
                                   const rgw::auth::Identity* identity,
                                   uint64_t action,
                                   const ARN& resource_arn,
                                   boost::optional<rgw::auth::Principal>& matched_principal) {
  if (policy_json.empty()) {
    return Effect::Pass;
  }
  try {
    const std::string* scope = owner_account_id.empty() ? nullptr : &owner_account_id;
    Policy p(cct, scope, policy_json, false);
    if (identity) {
      return p.eval(dpp, env, *identity, action, resource_arn, matched_principal);
    }
    return p.eval(dpp, env, boost::none, action, resource_arn, matched_principal);
  } catch (const PolicyParseException& e) {
    ldpp_dout(dpp, 2) << "iceberg: failed to parse stored resource policy: "
                      << e.what() << dendl;
    return Effect::Pass;
  }
}

std::string hmac_sha256_b64url(const std::string& key, const std::string& data) {
  unsigned char mac[EVP_MAX_MD_SIZE];
  unsigned int mac_len = 0;
  HMAC(EVP_sha256(),
       key.data(), static_cast<int>(key.size()),
       reinterpret_cast<const unsigned char*>(data.data()), data.size(),
       mac, &mac_len);
  std::string raw(reinterpret_cast<const char*>(mac), mac_len);
  std::string b64 = rgw::to_base64(raw);
  for (char& c : b64) {
    if (c == '+') c = '-';
    else if (c == '/') c = '_';
  }
  while (!b64.empty() && b64.back() == '=') {
    b64.pop_back();
  }
  return b64;
}

std::string b64url_encode(const std::string& raw) {
  std::string b64 = rgw::to_base64(raw);
  for (char& c : b64) {
    if (c == '+') c = '-';
    else if (c == '/') c = '_';
  }
  while (!b64.empty() && b64.back() == '=') {
    b64.pop_back();
  }
  return b64;
}

std::optional<std::string> b64url_decode(std::string_view encoded) {
  std::string b64(encoded);
  for (char& c : b64) {
    if (c == '-') c = '+';
    else if (c == '_') c = '/';
    else if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
               (c >= '0' && c <= '9') || c == '=')) {
      return std::nullopt;
    }
  }
  while (b64.size() % 4 != 0) {
    b64.push_back('=');
  }
  try {
    return rgw::from_base64(b64);
  } catch (...) {
    return std::nullopt;
  }
}

std::string flight_signing_secret(CephContext* cct) {
  std::string key = cct ? cct->_conf->rgw_sts_key : std::string();
  if (key.empty()) {
    key = "rgw-iceberg-default-sts-key";
  }
  return "rgw-iceberg-flight-v1:" + key;
}

} // anonymous namespace

std::string format_condition_namespace(const std::vector<std::string>& levels) {
  std::string out;
  for (size_t i = 0; i < levels.size(); ++i) {
    if (i > 0) out.push_back('.');
    out.append(levels[i]);
  }
  return out;
}

CallerContext CallerContext::from_req_state(const req_state* s) {
  CallerContext ctx;
  if (!s || !s->auth.identity) {
    ctx.is_anonymous = true;
    return ctx;
  }
  ctx.identity = s->auth.identity.get();
  ctx.is_anonymous = s->auth.identity->is_anonymous();
  ctx.is_root = s->auth.identity->is_root();
  ctx.is_admin = s->auth.identity->is_admin();
  ctx.tenant = s->auth.identity->get_tenant();
  ctx.base_env = s->env;
  ctx.identity_policies = s->iam_identity_policies;

  if (auto caller_arn = s->auth.identity->get_caller_identity()) {
    ctx.principal_arn = caller_arn->to_string();
  } else {
    std::ostringstream oss;
    s->auth.identity->to_str(oss);
    ctx.principal_arn = oss.str();
  }

  if (s->user && !rgw::sal::User::empty(s->user)) {
    ctx.user_id = s->user->get_id().id;
  }

  if (const auto& acct = s->auth.identity->get_account(); acct.has_value()) {
    ctx.has_account = true;
    ctx.account_id = acct->id;
    ctx.owner = acct->id;
    ctx.owner_display_name = acct->name;
    if (ctx.tenant.empty()) {
      ctx.tenant = acct->tenant;
    }
  } else if (s->user && !rgw::sal::User::empty(s->user)) {
    const rgw_user& uid = s->user->get_id();
    ctx.owner = uid;
    ctx.owner_display_name = s->user->get_display_name();
    ctx.tenant = uid.tenant;
    ctx.account_id = uid.tenant.empty() ? uid.id : uid.to_str();
  } else {
    ctx.owner = s->owner.id;
    ctx.owner_display_name = s->owner.display_name;
    if (std::holds_alternative<rgw_account_id>(s->owner.id)) {
      ctx.account_id = std::get<rgw_account_id>(s->owner.id);
    } else {
      const auto& uid = std::get<rgw_user>(s->owner.id);
      ctx.account_id = uid.tenant.empty() ? uid.id : uid.to_str();
    }
  }

  ctx.session_policies = s->session_policies;

  return ctx;
}

bool authorize_s3tables(const DoutPrefixProvider* dpp,
                        CephContext* cct,
                        const CallerContext& caller,
                        const S3TablesAuthRequest& req) {
  if (caller.is_anonymous) {
    return false;
  }

  auto parsed_arn = ARN::parse(req.resource_arn, false);
  if (!parsed_arn) {
    ldpp_dout(dpp, 4) << "iceberg: invalid resource ARN in authorize_s3tables: "
                      << req.resource_arn << dendl;
    return false;
  }

  // Build evaluation environment enriched with s3tables:* condition keys.
  rgw::IAM::Environment env = caller.base_env;
  if (!req.ns_name.empty()) {
    env.emplace("s3tables:namespace", req.ns_name);
    env.emplace("s3tables:tablenamespace", req.ns_name);
  }
  if (!req.table_name.empty()) {
    env.emplace("s3tables:tableName", req.table_name);
    env.emplace("s3tables:tablename", req.table_name);
  }

  // 1. Identity policies
  const Effect id_eff = eval_identity_policies(
      dpp, caller.identity_policies, env, req.action, *parsed_arn);
  if (id_eff == Effect::Deny) {
    return false;
  }

  // 2. Session policies (when present, intersection applies)
  Effect sess_eff = Effect::Pass;
  const bool has_session_policies = !caller.session_policies.empty();
  if (has_session_policies) {
    sess_eff = eval_identity_policies(
        dpp, caller.session_policies, env, req.action, *parsed_arn);
    if (sess_eff == Effect::Deny) {
      return false;
    }
  }

  // 3. Resource policies (Table Bucket policy + Table policy)
  boost::optional<rgw::auth::Principal> tb_princ;
  const Effect tb_eff = eval_single_resource_policy(
      dpp, cct, req.resource_owner_account_id, req.table_bucket_policy_json,
      env, caller.identity, req.action, *parsed_arn, tb_princ);
  if (tb_eff == Effect::Deny) {
    return false;
  }

  boost::optional<rgw::auth::Principal> tbl_princ;
  const Effect tbl_eff = eval_single_resource_policy(
      dpp, cct, req.resource_owner_account_id, req.table_policy_json,
      env, caller.identity, req.action, *parsed_arn, tbl_princ);
  if (tbl_eff == Effect::Deny) {
    return false;
  }

  const bool same_account =
      req.resource_owner_account_id.empty() ||
      caller.account_id == req.resource_owner_account_id;

  // Determine whether resource policy granted a direct principal Allow
  // (a same-account root-account principal grant in a resource policy still
  // delegates to IAM identity policies for IAM users within that account).
  auto direct_resource_allow = [&](Effect eff,
                                   const boost::optional<rgw::auth::Principal>& p) {
    if (eff != Effect::Allow) return false;
    if (same_account && p && p->is_account()) {
      return false;
    }
    return true;
  };
  const bool res_allow_direct =
      direct_resource_allow(tb_eff, tb_princ) ||
      direct_resource_allow(tbl_eff, tbl_princ);
  const bool res_allow_any = (tb_eff == Effect::Allow || tbl_eff == Effect::Allow);

  // Account root (or legacy non-account RGW user owning the resource).
  const bool is_same_account_root =
      same_account &&
      (caller.is_root || !caller.has_account) &&
      (!caller.identity || caller.identity->is_owner_of(req.resource_owner) ||
       caller.account_id == req.resource_owner_account_id);

  if (same_account) {
    if (has_session_policies) {
      return sess_eff == Effect::Allow &&
             (id_eff == Effect::Allow || res_allow_direct || is_same_account_root);
    }
    if (res_allow_direct || id_eff == Effect::Allow || is_same_account_root) {
      return true;
    }
    return false;
  }

  // Cross-account access requires BOTH caller-side allow AND resource policy allow.
  if (!res_allow_any) {
    return false;
  }
  const bool caller_is_own_root = (caller.is_root || !caller.has_account);
  const bool caller_side_allow =
      has_session_policies
          ? (sess_eff == Effect::Allow && (id_eff == Effect::Allow || caller_is_own_root))
          : (id_eff == Effect::Allow || caller_is_own_root);
  return caller_side_allow;
}

bool validate_resource_policy_json(CephContext* cct,
                                   const std::string& owner_account_id,
                                   const std::string& policy_json,
                                   std::string* err) {
  if (policy_json.empty()) {
    if (err) *err = "Resource policy must not be empty";
    return false;
  }
  try {
    const std::string* scope = owner_account_id.empty() ? nullptr : &owner_account_id;
    Policy p(cct, scope, policy_json, false);
    if (p.statements.empty()) {
      if (err) *err = "Resource policy must contain at least one Statement";
      return false;
    }
    return true;
  } catch (const PolicyParseException& e) {
    if (err) *err = e.what();
    return false;
  } catch (const std::exception& e) {
    if (err) *err = e.what();
    return false;
  }
}

std::string build_vended_table_policy_json(const std::string& tenant,
                                           const std::string& backing_bucket_name,
                                           const std::string& table_uuid,
                                           bool allow_write) {
  // RGW S3 ARN format (see rgw_arn.cc): arn:aws:s3:::<tenant>:<bucket>[/<key>]
  // when tenanted, or arn:aws:s3:::<bucket>[/<key>] when untenanted.
  const std::string bucket_arn = tenant.empty()
      ? fmt::format("arn:aws:s3:::{}", backing_bucket_name)
      : fmt::format("arn:aws:s3::{}:{}", tenant, backing_bucket_name);
  const std::string prefix_arn = fmt::format("{}/{}/*", bucket_arn, table_uuid);

  if (allow_write) {
    return fmt::format(
        R"({{"Version":"2012-10-17","Statement":[)"
        R"({{"Effect":"Allow","Action":["s3:ListBucket","s3:ListBucketMultipartUploads"],"Resource":"{}","Condition":{{"StringLike":{{"s3:prefix":["{}","{}/*"]}}}}}},)"
        R"({{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion","s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],"Resource":"{}"}})"
        R"(]}})",
        bucket_arn, table_uuid, table_uuid, prefix_arn);
  }
  return fmt::format(
      R"({{"Version":"2012-10-17","Statement":[)"
      R"({{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":"{}","Condition":{{"StringLike":{{"s3:prefix":["{}","{}/*"]}}}}}},)"
      R"({{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"{}"}})"
      R"(]}})",
      bucket_arn, table_uuid, table_uuid, prefix_arn);
}

namespace {

bool ascii_iequals(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) return false;
  for (size_t i = 0; i < a.size(); ++i) {
    unsigned char ca = static_cast<unsigned char>(a[i]);
    unsigned char cb = static_cast<unsigned char>(b[i]);
    if (ca >= 'A' && ca <= 'Z') ca = static_cast<unsigned char>(ca - 'A' + 'a');
    if (cb >= 'A' && cb <= 'Z') cb = static_cast<unsigned char>(cb - 'A' + 'a');
    if (ca != cb) return false;
  }
  return true;
}

bool wildcard_match(std::string_view pat, std::string_view str) {
  size_t pi = 0, si = 0;
  size_t star_p = std::string_view::npos;
  size_t star_s = 0;
  while (si < str.size()) {
    if (pi < pat.size() && (pat[pi] == '?' || pat[pi] == str[si])) {
      ++pi;
      ++si;
    } else if (pi < pat.size() && pat[pi] == '*') {
      star_p = pi++;
      star_s = si;
    } else if (star_p != std::string_view::npos) {
      pi = star_p + 1;
      si = ++star_s;
    } else {
      return false;
    }
  }
  while (pi < pat.size() && pat[pi] == '*') ++pi;
  return pi == pat.size();
}

} // anonymous namespace

bool cls_principal_matches(std::string_view rule_principal,
                           const CallerContext& caller) {
  if (rule_principal.empty()) return false;
  if (rule_principal == "*" || ascii_iequals(rule_principal, "PUBLIC")) {
    return true;
  }

  // Account-wide ARN shorthands: arn:aws:iam::<acct>:root or arn:aws:iam::<acct>:*
  if (!caller.account_id.empty()) {
    const std::string acct_root = fmt::format("arn:aws:iam::{}:root", caller.account_id);
    const std::string acct_star = fmt::format("arn:aws:iam::{}:*", caller.account_id);
    if (rule_principal == acct_root || rule_principal == acct_star) {
      return true;
    }
  }

  std::vector<std::string> candidates;
  if (!caller.principal_arn.empty()) {
    candidates.push_back(caller.principal_arn);
  }
  if (!caller.user_id.empty()) {
    candidates.push_back(caller.user_id);
    if (!caller.tenant.empty()) {
      candidates.push_back(fmt::format("{}${}", caller.tenant, caller.user_id));
    }
  }
  if (std::holds_alternative<rgw_user>(caller.owner)) {
    const auto& u = std::get<rgw_user>(caller.owner);
    if (!u.id.empty()) {
      candidates.push_back(u.to_str());
      candidates.push_back(u.id);
    }
  }

  const bool has_glob = (rule_principal.find('*') != std::string_view::npos ||
                         rule_principal.find('?') != std::string_view::npos);
  for (const auto& cand : candidates) {
    if (cand == rule_principal) return true;
    if (has_glob && wildcard_match(rule_principal, cand)) return true;
  }
  return false;
}

bool is_caller_column_restricted(const CallerContext& caller,
                                 const TableBucketRecord& tb,
                                 const EntityRecord& entity) {
  if (entity.cls_policy_json.empty()) {
    return false;
  }
  const bool same_account =
      tb.account_id.empty() || caller.account_id == tb.account_id;
  if (caller.is_admin || (same_account && (caller.is_root || !caller.has_account))) {
    return false;
  }

  JSONParser jp;
  if (!jp.parse(entity.cls_policy_json.data(),
                static_cast<int>(entity.cls_policy_json.size())) ||
      !jp.is_object()) {
    // Fail closed on corrupt CLS policy JSON.
    return true;
  }

  // If ANY column masking policy is attached to the table, non-admin callers
  // cannot read raw Parquet files directly from S3.
  if (JSONObj* masks = jp.find_obj("column_masks"); masks && masks->is_object()) {
    auto it = masks->find_first();
    if (!it.end()) {
      return true;
    }
  }

  // Inspect grants array.
  JSONObj* grants = jp.find_obj("grants");
  if (!grants || !grants->is_array()) {
    return false;
  }

  bool any_allow_rule_on_table = false;
  bool caller_has_all_columns_allow = false;
  bool caller_has_any_deny = false;

  for (auto it = grants->find_first(); !it.end(); ++it) {
    JSONObj* g = *it;
    if (!g || !g->is_object()) continue;
    std::string principal, effect;
    bool all_columns = false;
    std::vector<int32_t> field_ids;
    (void)JSONDecoder::decode_json("principal", principal, g);
    (void)JSONDecoder::decode_json("effect", effect, g);
    (void)JSONDecoder::decode_json("all_columns", all_columns, g);
    (void)JSONDecoder::decode_json("field_ids", field_ids, g);

    const bool is_allow = ascii_iequals(effect, "ALLOW");
    const bool is_deny = ascii_iequals(effect, "DENY");
    if (is_allow && (all_columns || !field_ids.empty())) {
      any_allow_rule_on_table = true;
    }
    if (!cls_principal_matches(principal, caller)) {
      continue;
    }
    if (is_deny && (all_columns || !field_ids.empty())) {
      caller_has_any_deny = true;
    }
    if (is_allow && all_columns) {
      caller_has_all_columns_allow = true;
    }
  }

  if (caller_has_any_deny) {
    return true;
  }
  if (any_allow_rule_on_table && !caller_has_all_columns_allow) {
    return true;
  }
  return false;
}

int mint_table_credentials(const DoutPrefixProvider* dpp,
                           CephContext* cct,
                           const CallerContext& caller,
                           const TableBucketRecord& tb,
                           const std::vector<std::string>& ns_levels,
                           const std::string& table_name,
                           const EntityRecord& entity,
                           uint64_t ttl_secs,
                           VendedCredentials& out) {
  if (is_caller_column_restricted(caller, tb, entity)) {
    return -EPERM;
  }

  S3TablesAuthRequest base_req;
  base_req.resource_arn = entity.table_arn;
  base_req.resource_owner_account_id = tb.account_id;
  base_req.resource_owner = tb.owner;
  base_req.ns_name = format_condition_namespace(ns_levels);
  base_req.table_name = table_name;
  base_req.table_bucket_policy_json = tb.policy_json;
  base_req.table_policy_json = entity.policy_json;

  base_req.action = rgw::IAM::s3tablesGetTableData;
  const bool can_read = authorize_s3tables(dpp, cct, caller, base_req);

  base_req.action = rgw::IAM::s3tablesPutTableData;
  const bool can_write = authorize_s3tables(dpp, cct, caller, base_req);

  if (!can_read && !can_write) {
    return -EACCES;
  }

  const std::string policy_json = build_vended_table_policy_json(
      tb.tenant, tb.backing_bucket_name, entity.table_uuid, can_write);

  std::string vended_acct_id;
  rgw_user vended_user;
  if (std::holds_alternative<rgw_account_id>(tb.owner)) {
    vended_acct_id = std::get<rgw_account_id>(tb.owner);
    vended_user.tenant = tb.tenant;
  } else {
    vended_user = std::get<rgw_user>(tb.owner);
  }

  const uint64_t clamped_ttl = std::clamp<uint64_t>(ttl_secs, 900, 43200);
  const std::string session_name = fmt::format("s3t-{}", entity.table_uuid.substr(0, 12));

  STS::Credentials creds;
  int ret = creds.generateVendedTableCredentials(
      dpp, cct, clamped_ttl, policy_json, vended_acct_id, vended_user, session_name);
  if (ret < 0) {
    return ret;
  }

  out.access_key_id = creds.getAccessKeyId();
  out.secret_access_key = creds.getSecretAccessKey();
  out.session_token = creds.getSessionToken();
  out.expiration_iso8601 = creds.getExpiration();
  out.expiration_epoch_ms = now_epoch_ms() + clamped_ttl * 1000ULL;
  out.can_read = can_read;
  out.can_write = can_write;
  return 0;
}

bool is_signing_service_allowed(CephContext* cct, std::string_view service) {
  if (service.empty()) {
    return true;
  }
  const std::string allowlist = cct
      ? cct->_conf.get_val<std::string>("rgw_iceberg_signing_names")
      : std::string("s3tables,execute-api,s3");
  size_t pos = 0;
  while (pos <= allowlist.size()) {
    size_t comma = allowlist.find(',', pos);
    std::string_view item = (comma == std::string::npos)
        ? std::string_view(allowlist).substr(pos)
        : std::string_view(allowlist).substr(pos, comma - pos);
    while (!item.empty() && (item.front() == ' ' || item.front() == '\t')) item.remove_prefix(1);
    while (!item.empty() && (item.back() == ' ' || item.back() == '\t')) item.remove_suffix(1);
    if (item == service) {
      return true;
    }
    if (comma == std::string::npos) break;
    pos = comma + 1;
  }
  return false;
}

std::string mint_flight_bearer_token(CephContext* cct,
                                     const CallerContext& caller,
                                     uint64_t ttl_secs,
                                     uint64_t* out_expires_epoch_sec) {
  const uint64_t now_s = now_epoch_ms() / 1000ULL;
  const uint64_t exp_s = now_s + std::clamp<uint64_t>(ttl_secs, 60, 3600);
  if (out_expires_epoch_sec) {
    *out_expires_epoch_sec = exp_s;
  }

  std::string user_id_str = caller.user_id;
  if (user_id_str.empty() && std::holds_alternative<rgw_user>(caller.owner)) {
    user_id_str = std::get<rgw_user>(caller.owner).id;
  }

  ceph::buffer::list bl;
  ENCODE_START(1, 1, bl);
  encode(caller.account_id, bl);
  encode(caller.tenant, bl);
  encode(user_id_str, bl);
  encode(caller.principal_arn, bl);
  encode(caller.is_root, bl);
  encode(caller.is_admin, bl);
  encode(caller.has_account, bl);
  encode(exp_s, bl);
  ENCODE_FINISH(bl);

  const std::string payload_b64 = b64url_encode(bl.to_str());
  const std::string sig = hmac_sha256_b64url(flight_signing_secret(cct), payload_b64);
  return fmt::format("{}.{}", payload_b64, sig);
}

std::optional<FlightTokenClaims> verify_flight_bearer_token(CephContext* cct,
                                                            std::string_view token) {
  const size_t dot = token.find('.');
  if (dot == std::string_view::npos || dot == 0 || dot + 1 >= token.size()) {
    return std::nullopt;
  }
  const std::string payload_b64(token.substr(0, dot));
  const std::string given_sig(token.substr(dot + 1));
  const std::string expected_sig =
      hmac_sha256_b64url(flight_signing_secret(cct), payload_b64);
  if (given_sig.size() != expected_sig.size() ||
      CRYPTO_memcmp(given_sig.data(), expected_sig.data(), expected_sig.size()) != 0) {
    return std::nullopt;
  }

  auto raw = b64url_decode(payload_b64);
  if (!raw) {
    return std::nullopt;
  }
  try {
    ceph::buffer::list bl;
    bl.append(raw->data(), raw->size());
    auto it = bl.cbegin();
    FlightTokenClaims claims;
    DECODE_START(1, it);
    decode(claims.account_id, it);
    decode(claims.tenant, it);
    decode(claims.user_id, it);
    decode(claims.principal_arn, it);
    decode(claims.is_root, it);
    decode(claims.is_admin, it);
    decode(claims.has_account, it);
    decode(claims.expires_at_epoch_sec, it);
    DECODE_FINISH(it);
    if (!it.end()) {
      return std::nullopt;
    }
    if (claims.expires_at_epoch_sec < (now_epoch_ms() / 1000ULL)) {
      return std::nullopt;
    }
    return claims;
  } catch (...) {
    return std::nullopt;
  }
}

} // namespace rgw::iceberg
