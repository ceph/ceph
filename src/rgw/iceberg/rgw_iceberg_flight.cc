// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_iceberg_flight.h"
#include "rgw_s3tables_rest.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>

#include <fmt/format.h>
#include <openssl/crypto.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>

#include "common/ceph_json.h"
#include "common/dout.h"
#include "common/errno.h"
#include "rgw_auth.h"
#include "rgw_common.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::iceberg {

namespace {

char* dup_cstr(const std::string& s) {
  char* p = static_cast<char*>(std::malloc(s.size() + 1));
  if (p) {
    std::memcpy(p, s.data(), s.size());
    p[s.size()] = '\0';
  }
  return p;
}

std::string to_hex_lower(const unsigned char* data, size_t len) {
  static constexpr char hex[] = "0123456789abcdef";
  std::string out;
  out.reserve(len * 2);
  for (size_t i = 0; i < len; ++i) {
    out.push_back(hex[(data[i] >> 4) & 0xF]);
    out.push_back(hex[data[i] & 0xF]);
  }
  return out;
}

std::string sha256_hex(std::string_view data) {
  unsigned char digest[SHA256_DIGEST_LENGTH];
  SHA256(reinterpret_cast<const unsigned char*>(data.data()), data.size(), digest);
  return to_hex_lower(digest, SHA256_DIGEST_LENGTH);
}

std::string hmac_sha256_raw(std::string_view key, std::string_view msg) {
  unsigned char mac[EVP_MAX_MD_SIZE];
  unsigned int len = 0;
  HMAC(EVP_sha256(),
       key.data(), static_cast<int>(key.size()),
       reinterpret_cast<const unsigned char*>(msg.data()), msg.size(),
       mac, &len);
  return std::string(reinterpret_cast<const char*>(mac), len);
}

std::string trim_sv(std::string_view s) {
  while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
  while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) s.remove_suffix(1);
  return std::string(s);
}

struct ParsedSigV4Header {
  std::string access_key;
  std::string date_stamp;
  std::string region;
  std::string service;
  std::string signed_headers;
  std::string signature;
};

bool parse_sigv4_auth_header(std::string_view auth, ParsedSigV4Header& out) {
  constexpr std::string_view prefix = "AWS4-HMAC-SHA256 ";
  if (!auth.starts_with(prefix)) return false;
  std::string_view rest = auth.substr(prefix.size());
  while (!rest.empty()) {
    size_t comma = rest.find(',');
    std::string_view part = (comma == std::string_view::npos) ? rest : rest.substr(0, comma);
    if (auto eq = part.find('='); eq != std::string_view::npos) {
      std::string k = trim_sv(part.substr(0, eq));
      std::string v = trim_sv(part.substr(eq + 1));
      if (k == "Credential") {
        std::vector<std::string> fields;
        size_t p = 0;
        while (p <= v.size()) {
          size_t sl = v.find('/', p);
          if (sl == std::string::npos) {
            fields.push_back(v.substr(p));
            break;
          }
          fields.push_back(v.substr(p, sl - p));
          p = sl + 1;
        }
        if (fields.size() != 5 || fields[4] != "aws4_request") return false;
        out.access_key = std::move(fields[0]);
        out.date_stamp = std::move(fields[1]);
        out.region = std::move(fields[2]);
        out.service = std::move(fields[3]);
      } else if (k == "SignedHeaders") {
        out.signed_headers = std::move(v);
      } else if (k == "Signature") {
        out.signature = std::move(v);
      }
    }
    if (comma == std::string_view::npos) break;
    rest = rest.substr(comma + 1);
  }
  return !out.access_key.empty() && !out.date_stamp.empty() &&
         !out.region.empty() && !out.service.empty() &&
         !out.signed_headers.empty() && !out.signature.empty();
}

std::string format_string_array_json(const std::vector<std::string>& vals) {
  std::string out = "[";
  for (size_t i = 0; i < vals.size(); ++i) {
    if (i > 0) out.push_back(',');
    out.append(json_quote(vals[i]));
  }
  out.push_back(']');
  return out;
}

std::string format_string_map_json(const std::map<std::string, std::string>& m) {
  std::string out = "{";
  bool first = true;
  for (const auto& [k, v] : m) {
    if (!first) out.push_back(',');
    first = false;
    out.append(fmt::format("{}:{}", json_quote(k), json_quote(v)));
  }
  out.push_back('}');
  return out;
}

void decode_json_string_map(JSONObj* parent, const char* field,
                            std::map<std::string, std::string>& out) {
  if (!parent) return;
  JSONObj* obj = parent->find_obj(field);
  if (!obj || !obj->is_object()) return;
  auto iter = obj->find_first();
  for (; !iter.end(); ++iter) {
    JSONObj* child = *iter;
    if (child) {
      std::string v;
      decode_json_obj(v, child);
      out[child->get_name()] = std::move(v);
    }
  }
}

} // anonymous namespace

FlightServerHost::FlightServerHost(CephContext* cct,
                                   const DoutPrefixProvider* dpp,
                                   CatalogService* catalog)
    : cct_(cct), dpp_(dpp), catalog_(catalog) {}

FlightServerHost::~FlightServerHost() {
  stop();
}

int FlightServerHost::start(const std::string& bind_addr,
                            const std::string& tls_cert_path,
                            const std::string& tls_key_path,
                            uint64_t txn_idle_timeout_secs) {
  if (server_ || bind_addr.empty()) {
    return 0;
  }

  RgwIcebergCatalogCallbacks cbs{};
  cbs.user_data = this;
  cbs.authenticate = &FlightServerHost::cb_authenticate;
  cbs.catalog_call = &FlightServerHost::cb_catalog_call;
  cbs.free_cb_string = &FlightServerHost::cb_free_string;

  char* err_msg = nullptr;
  int32_t rc = rgw_iceberg_flight_start(
      bind_addr.c_str(),
      tls_cert_path.empty() ? nullptr : tls_cert_path.c_str(),
      tls_key_path.empty() ? nullptr : tls_key_path.c_str(),
      txn_idle_timeout_secs,
      cbs,
      &server_,
      &err_msg);
  if (rc != RGW_ICEBERG_OK || !server_) {
    ldpp_dout(dpp_, 1) << "iceberg-flight: failed to start Flight SQL server on "
                       << bind_addr << ": " << (err_msg ? err_msg : "unknown error") << dendl;
    rgw_iceberg_free_string(err_msg);
    server_ = nullptr;
    return -EIO;
  }
  rgw_iceberg_free_string(err_msg);
  ldpp_dout(dpp_, 5) << "iceberg-flight: Arrow Flight SQL server listening on "
                     << bind_addr << dendl;
  return 0;
}

void FlightServerHost::stop() {
  if (server_) {
    rgw_iceberg_flight_stop(server_);
    server_ = nullptr;
  }
}

void FlightServerHost::cb_free_string(char* s) {
  std::free(s);
}

int32_t FlightServerHost::cb_authenticate(void* user_data,
                                          const char* auth_header,
                                          const char* x_amz_date,
                                          const char* x_amz_security_token,
                                          const char* x_amz_content_sha256,
                                          const char* authority,
                                          const char* grpc_path,
                                          char** out_caller_json,
                                          char** out_err_msg) {
  auto* self = static_cast<FlightServerHost*>(user_data);
  if (!self) return -EINVAL;
  std::string caller_json, err;
  int32_t rc = self->handle_authenticate(
      auth_header ? auth_header : "",
      x_amz_date ? x_amz_date : "",
      x_amz_security_token ? x_amz_security_token : "",
      x_amz_content_sha256 ? x_amz_content_sha256 : "",
      authority ? authority : "",
      grpc_path ? grpc_path : "",
      caller_json, err);
  if (out_caller_json && !caller_json.empty()) *out_caller_json = dup_cstr(caller_json);
  if (out_err_msg && !err.empty()) *out_err_msg = dup_cstr(err);
  return rc;
}

int32_t FlightServerHost::cb_catalog_call(void* user_data,
                                          const char* caller_json,
                                          const char* action,
                                          const char* req_json,
                                          char** out_resp_json,
                                          char** out_err_msg) {
  auto* self = static_cast<FlightServerHost*>(user_data);
  if (!self) return 500;
  std::string resp_json, err;
  int32_t rc = self->handle_catalog_call(
      caller_json ? caller_json : "",
      action ? action : "",
      req_json ? req_json : "",
      resp_json, err);
  if (out_resp_json && !resp_json.empty()) *out_resp_json = dup_cstr(resp_json);
  if (out_err_msg && !err.empty()) *out_err_msg = dup_cstr(err);
  return rc;
}

int32_t FlightServerHost::handle_authenticate(std::string_view auth_header,
                                              std::string_view x_amz_date,
                                              std::string_view x_amz_security_token,
                                              std::string_view x_amz_content_sha256,
                                              std::string_view authority,
                                              std::string_view grpc_path,
                                              std::string& out_caller_json,
                                              std::string& out_err) {
  if (auth_header.empty()) {
    out_err = "Missing authorization metadata header";
    return -EACCES;
  }

  // Path 1: Bearer token minted via POST /<prefix>/v1/flight-token or Handshake
  if (auth_header.size() > 7 &&
      (auth_header.starts_with("Bearer ") || auth_header.starts_with("bearer "))) {
    std::string_view tok = auth_header.substr(7);
    auto claims = verify_flight_bearer_token(cct_, tok);
    if (!claims) {
      out_err = "Invalid or expired Flight SQL bearer token";
      return -EACCES;
    }
    out_caller_json = fmt::format(
        "{{\"account_id\":{},\"tenant\":{},\"user_id\":{},\"principal\":{},"
        "\"is_root\":{},\"is_admin\":{},\"has_account\":{}}}",
        json_quote(claims->account_id),
        json_quote(claims->tenant),
        json_quote(claims->user_id),
        json_quote(claims->principal_arn),
        claims->is_root ? "true" : "false",
        claims->is_admin ? "true" : "false",
        claims->has_account ? "true" : "false");
    return 0;
  }

  // Path 2: Direct AWS SigV4 in gRPC metadata
  ParsedSigV4Header v4;
  if (!parse_sigv4_auth_header(auth_header, v4)) {
    out_err = "Unsupported authorization scheme; expected Bearer or AWS4-HMAC-SHA256";
    return -EACCES;
  }
  if (!is_signing_service_allowed(cct_, v4.service)) {
    out_err = fmt::format("Disallowed SigV4 signing service '{}'", v4.service);
    return -EACCES;
  }
  if (x_amz_date.empty()) {
    out_err = "Missing x-amz-date metadata header for SigV4";
    return -EACCES;
  }

  auto* driver = catalog_ ? catalog_->driver() : nullptr;
  if (!driver) {
    out_err = "RGW storage driver unavailable";
    return -EIO;
  }

  std::unique_ptr<rgw::sal::User> user;
  int r = driver->get_user_by_access_key(dpp_, v4.access_key, null_yield, &user);
  if (r < 0 || !user) {
    out_err = "Invalid access key";
    return -EACCES;
  }
  const auto& uinfo = user->get_info();
  auto key_it = uinfo.access_keys.find(v4.access_key);
  if (key_it == uinfo.access_keys.end()) {
    out_err = "Access key not found";
    return -EACCES;
  }
  const std::string& secret_key = key_it->second.key;

  // Build canonical headers map for the signed headers present in gRPC metadata.
  std::map<std::string, std::string> hdr_map;
  if (!authority.empty()) hdr_map["host"] = std::string(authority);
  if (!x_amz_date.empty()) hdr_map["x-amz-date"] = std::string(x_amz_date);
  if (!x_amz_security_token.empty()) hdr_map["x-amz-security-token"] = std::string(x_amz_security_token);
  if (!x_amz_content_sha256.empty()) hdr_map["x-amz-content-sha256"] = std::string(x_amz_content_sha256);

  std::string canonical_headers;
  {
    size_t pos = 0;
    while (pos <= v4.signed_headers.size()) {
      size_t semi = v4.signed_headers.find(';', pos);
      std::string h = (semi == std::string::npos)
          ? v4.signed_headers.substr(pos)
          : v4.signed_headers.substr(pos, semi - pos);
      if (!h.empty()) {
        auto it = hdr_map.find(h);
        canonical_headers.append(h);
        canonical_headers.push_back(':');
        if (it != hdr_map.end()) canonical_headers.append(it->second);
        canonical_headers.push_back('\n');
      }
      if (semi == std::string::npos) break;
      pos = semi + 1;
    }
  }

  const std::string payload_hash = x_amz_content_sha256.empty()
      ? "UNSIGNED-PAYLOAD"
      : std::string(x_amz_content_sha256);
  const std::string uri = grpc_path.empty() ? "/" : std::string(grpc_path);
  const std::string canonical_req = fmt::format(
      "POST\n{}\n\n{}\n{}\n{}",
      uri, canonical_headers, v4.signed_headers, payload_hash);

  const std::string scope = fmt::format(
      "{}/{}/{}/aws4_request", v4.date_stamp, v4.region, v4.service);
  const std::string string_to_sign = fmt::format(
      "AWS4-HMAC-SHA256\n{}\n{}\n{}",
      x_amz_date, scope, sha256_hex(canonical_req));

  std::string k_date = hmac_sha256_raw("AWS4" + secret_key, v4.date_stamp);
  std::string k_region = hmac_sha256_raw(k_date, v4.region);
  std::string k_service = hmac_sha256_raw(k_region, v4.service);
  std::string k_signing = hmac_sha256_raw(k_service, "aws4_request");
  std::string sig_raw = hmac_sha256_raw(k_signing, string_to_sign);
  std::string expected_sig = to_hex_lower(
      reinterpret_cast<const unsigned char*>(sig_raw.data()), sig_raw.size());

  if (expected_sig.size() != v4.signature.size() ||
      CRYPTO_memcmp(expected_sig.data(), v4.signature.data(), expected_sig.size()) != 0) {
    out_err = "SigV4 signature mismatch";
    return -EACCES;
  }

  const bool has_acct = !uinfo.account_id.empty();
  const std::string account_id = has_acct
      ? uinfo.account_id
      : (uinfo.user_id.tenant.empty() ? uinfo.user_id.id : uinfo.user_id.to_str());
  const bool is_root = !has_acct || (uinfo.type == TYPE_ROOT);
  const std::string principal = has_acct
      ? fmt::format("arn:aws:iam::{}:user/{}", uinfo.account_id, uinfo.display_name)
      : uinfo.user_id.to_str();

  out_caller_json = fmt::format(
      "{{\"account_id\":{},\"tenant\":{},\"user_id\":{},\"principal\":{},"
      "\"is_root\":{},\"is_admin\":{},\"has_account\":{}}}",
      json_quote(account_id),
      json_quote(uinfo.user_id.tenant),
      json_quote(uinfo.user_id.id),
      json_quote(principal),
      is_root ? "true" : "false",
      uinfo.admin ? "true" : "false",
      has_acct ? "true" : "false");
  return 0;
}

bool FlightServerHost::rebuild_caller_context(std::string_view caller_json,
                                              CallerContext& out_ctx,
                                              std::string& out_err) {
  JSONParser jp;
  if (caller_json.empty() ||
      !jp.parse(caller_json.data(), static_cast<int>(caller_json.size()))) {
    out_err = "Invalid caller context JSON";
    return false;
  }
  std::string user_id;
  (void)JSONDecoder::decode_json("account_id", out_ctx.account_id, &jp);
  (void)JSONDecoder::decode_json("tenant", out_ctx.tenant, &jp);
  (void)JSONDecoder::decode_json("user_id", user_id, &jp);
  (void)JSONDecoder::decode_json("principal", out_ctx.principal_arn, &jp);
  (void)JSONDecoder::decode_json("is_root", out_ctx.is_root, &jp);
  (void)JSONDecoder::decode_json("is_admin", out_ctx.is_admin, &jp);
  (void)JSONDecoder::decode_json("has_account", out_ctx.has_account, &jp);

  if (out_ctx.has_account) {
    out_ctx.owner = rgw_account_id(out_ctx.account_id);
  } else {
    out_ctx.owner = rgw_user(out_ctx.tenant, user_id.empty() ? out_ctx.account_id : user_id);
  }

  // Load user & IAM identity policies from SAL so Flight SQL enforces full IAM.
  if (auto* driver = catalog_ ? catalog_->driver() : nullptr; driver && !user_id.empty()) {
    auto user = driver->get_user(rgw_user(out_ctx.tenant, user_id));
    if (user && user->load_user(dpp_, null_yield) == 0) {
      out_ctx.owner_display_name = user->get_display_name();
      std::optional<RGWAccountInfo> acct;
      try {
        (void)rgw::auth::load_account_and_policies(
            dpp_, null_yield, driver, user->get_info(), user->get_attrs(),
            acct, out_ctx.identity_policies);
      } catch (...) {
        // Policy parse failure falls back to implicit deny for non-root users
      }
      if (acct) {
        out_ctx.has_account = true;
        out_ctx.account_id = acct->id;
        out_ctx.owner = rgw_account_id(acct->id);
        out_ctx.owner_display_name = acct->name;
      }
    }
  }
  return true;
}

int32_t FlightServerHost::handle_catalog_call(std::string_view caller_json,
                                              std::string_view action,
                                              std::string_view req_json,
                                              std::string& out_resp_json,
                                              std::string& out_err) {
  if (!catalog_) {
    out_err = "CatalogService unavailable";
    return 503;
  }
  CallerContext caller;
  if (!rebuild_caller_context(caller_json, caller, out_err)) {
    return 401;
  }

  JSONParser jp;
  if (!req_json.empty()) {
    (void)jp.parse(req_json.data(), static_cast<int>(req_json.size()));
  }

  if (action == "mint_flight_token") {
    const uint64_t ttl = cct_->_conf.get_val<uint64_t>("rgw_iceberg_credentials_duration");
    const std::string tok = mint_flight_bearer_token(cct_, caller, std::clamp<uint64_t>(ttl, 60, 3600));
    out_resp_json = fmt::format("{{\"access_token\":{}}}", json_quote(tok));
    return 200;
  }

  if (action == "list_table_buckets") {
    std::vector<TableBucketRecord> buckets;
    std::string next_tok;
    auto err = catalog_->list_table_buckets(dpp_, caller, "", "", 1000, null_yield, buckets, next_tok);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    std::string out = "{\"table_buckets\":[";
    for (size_t i = 0; i < buckets.size(); ++i) {
      if (i > 0) out.push_back(',');
      out.append(fmt::format(
          "{{\"name\":{},\"arn\":{},\"table_bucket_id\":{}}}",
          json_quote(buckets[i].name), json_quote(buckets[i].arn),
          json_quote(buckets[i].table_bucket_uuid)));
    }
    out.append("]}");
    out_resp_json = std::move(out);
    return 200;
  }

  std::string tb_ref;
  (void)JSONDecoder::decode_json("table_bucket", tb_ref, &jp);

  if (action == "list_namespaces") {
    std::vector<NamespaceRecord> nss;
    std::string next_tok;
    auto err = catalog_->list_namespaces(dpp_, caller, tb_ref, {}, "", "", 1000, null_yield, nss, next_tok);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    std::string out = "{\"namespaces\":[";
    for (size_t i = 0; i < nss.size(); ++i) {
      if (i > 0) out.push_back(',');
      out.append(fmt::format(
          "{{\"levels\":{},\"namespace_id\":{},\"properties\":{}}}",
          format_string_array_json(nss[i].levels),
          json_quote(nss[i].namespace_id),
          format_string_map_json(nss[i].properties)));
    }
    out.append("]}");
    out_resp_json = std::move(out);
    return 200;
  }

  if (action == "create_namespace") {
    std::vector<std::string> levels;
    std::map<std::string, std::string> props;
    (void)JSONDecoder::decode_json("namespace", levels, &jp);
    decode_json_string_map(&jp, "properties", props);
    NamespaceRecord rec;
    auto err = catalog_->create_namespace(dpp_, caller, tb_ref, levels, props, null_yield, rec);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  if (action == "drop_namespace") {
    std::vector<std::string> levels;
    (void)JSONDecoder::decode_json("namespace", levels, &jp);
    auto err = catalog_->delete_namespace(dpp_, caller, tb_ref, levels, null_yield);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  if (action == "list_tables") {
    std::optional<std::vector<std::string>> ns_opt;
    std::vector<std::string> ns;
    if (JSONDecoder::decode_json("namespace", ns, &jp) && !ns.empty()) {
      ns_opt = std::move(ns);
    }
    std::vector<TableSummaryEntry> tables;
    std::string next_tok;
    auto err = catalog_->list_tables(dpp_, caller, tb_ref, ns_opt, "", "", 1000, null_yield, tables, next_tok);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    std::string out = "{\"tables\":[";
    for (size_t i = 0; i < tables.size(); ++i) {
      if (i > 0) out.push_back(',');
      const auto& e = tables[i].entity;
      out.append(fmt::format(
          "{{\"ns_levels\":{},\"name\":{},\"table_arn\":{},\"warehouse_location\":{},"
          "\"metadata_location\":{},\"format\":{},\"format_version\":{}}}",
          format_string_array_json(tables[i].ns_levels),
          json_quote(tables[i].name),
          json_quote(e.table_arn),
          json_quote(e.warehouse_location),
          json_quote(e.metadata_location),
          json_quote(e.format),
          e.format_version));
    }
    out.append("]}");
    out_resp_json = std::move(out);
    return 200;
  }

  if (action == "load_table") {
    std::vector<std::string> ns;
    std::string name;
    (void)JSONDecoder::decode_json("namespace", ns, &jp);
    (void)JSONDecoder::decode_json("name", name, &jp);
    LoadTableResult res;
    auto err = catalog_->load_table(dpp_, caller, tb_ref, ns, name, "all", "", false, null_yield, res);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = fmt::format(
        "{{\"metadata_location\":{},\"metadata_json\":{},\"table_arn\":{},\"warehouse_location\":{}}}",
        json_quote(res.metadata_location),
        json_quote(res.metadata_json),
        json_quote(res.entity.table_arn),
        json_quote(res.entity.warehouse_location));
    return 200;
  }

  if (action == "create_table") {
    std::vector<std::string> ns;
    std::string create_req_json;
    (void)JSONDecoder::decode_json("namespace", ns, &jp);
    (void)JSONDecoder::decode_json("create_req_json", create_req_json, &jp);
    LoadTableResult res;
    auto err = catalog_->create_table_iceberg(
        dpp_, caller, tb_ref, ns, create_req_json, false, false, null_yield, res);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  if (action == "commit_table") {
    std::vector<std::string> ns;
    std::string name, commit_req_json;
    (void)JSONDecoder::decode_json("namespace", ns, &jp);
    (void)JSONDecoder::decode_json("name", name, &jp);
    (void)JSONDecoder::decode_json("commit_req_json", commit_req_json, &jp);
    CommitTableResult res;
    auto err = catalog_->commit_table(dpp_, caller, tb_ref, ns, name, commit_req_json, null_yield, res);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  if (action == "commit_transaction") {
    std::string changes_json;
    (void)JSONDecoder::decode_json("table_changes_json", changes_json, &jp);
    JSONParser cjp;
    if (changes_json.empty() || !cjp.parse(changes_json.data(), static_cast<int>(changes_json.size())) || !cjp.is_array()) {
      out_err = "Invalid table_changes_json";
      return 400;
    }
    std::vector<MultiTableCommitItem> items;
    for (auto it = cjp.find_first(); !it.end(); ++it) {
      JSONObj* ch = *it;
      JSONObj* ident = ch->find_obj("identifier");
      if (!ident) {
        out_err = "Missing identifier in transaction change";
        return 400;
      }
      MultiTableCommitItem item;
      (void)JSONDecoder::decode_json("namespace", item.ns_levels, ident);
      (void)JSONDecoder::decode_json("name", item.table_name, ident);
      JSONObj* reqs = ch->find_obj("requirements");
      JSONObj* upds = ch->find_obj("updates");
      item.commit_req_json = fmt::format(
          "{{\"requirements\":{},\"updates\":{}}}",
          reqs ? reqs->get_data() : "[]",
          upds ? upds->get_data() : "[]");
      items.push_back(std::move(item));
    }
    auto err = catalog_->commit_transaction(dpp_, caller, tb_ref, items, null_yield);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  if (action == "drop_table") {
    std::vector<std::string> ns;
    std::string name;
    (void)JSONDecoder::decode_json("namespace", ns, &jp);
    (void)JSONDecoder::decode_json("name", name, &jp);
    auto err = catalog_->drop_table(dpp_, caller, tb_ref, ns, name, false, "", null_yield);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  if (action == "rename_table") {
    std::vector<std::string> src_ns, dst_ns;
    std::string src_name, dst_name;
    (void)JSONDecoder::decode_json("src_namespace", src_ns, &jp);
    (void)JSONDecoder::decode_json("src_name", src_name, &jp);
    (void)JSONDecoder::decode_json("dst_namespace", dst_ns, &jp);
    (void)JSONDecoder::decode_json("dst_name", dst_name, &jp);
    auto err = catalog_->rename_table(dpp_, caller, tb_ref, src_ns, src_name, dst_ns, dst_name, "", null_yield);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  out_err = fmt::format("Unknown Flight SQL catalog action '{}'", action);
  return 400;
}

} // namespace rgw::iceberg
