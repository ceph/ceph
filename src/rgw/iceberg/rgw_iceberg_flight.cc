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
#include "rgw_b64.h"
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

std::string format_masking_policies_json(const std::vector<MaskingPolicyRecord>& policies) {
  std::string out = "[";
  for (size_t i = 0; i < policies.size(); ++i) {
    if (i > 0) out.push_back(',');
    const auto& p = policies[i];
    out.append(fmt::format(
        "{{\"ns_levels\":{},\"name\":{},\"param_name\":{},\"param_type\":{},"
        "\"return_type\":{},\"body_expr\":{},\"created_by\":{}}}",
        format_string_array_json(p.ns_levels),
        json_quote(p.name),
        json_quote(p.param_name),
        json_quote(p.param_type),
        json_quote(p.return_type),
        json_quote(p.body_expr),
        json_quote(p.created_by)));
  }
  out.push_back(']');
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

class FlightCallerIdentity : public rgw::auth::Identity {
  rgw_owner owner_;
  std::string tenant_;
  std::string user_id_;
  std::string display_name_;
  std::optional<rgw::ARN> caller_arn_;
  std::optional<RGWAccountInfo> account_;
  bool root_ = false;
  bool admin_ = false;

public:
  FlightCallerIdentity(rgw_owner owner,
                       std::string tenant,
                       std::string user_id,
                       std::string display_name,
                       std::optional<rgw::ARN> caller_arn,
                       std::optional<RGWAccountInfo> account,
                       bool root,
                       bool admin)
      : owner_(std::move(owner)),
        tenant_(std::move(tenant)),
        user_id_(std::move(user_id)),
        display_name_(std::move(display_name)),
        caller_arn_(std::move(caller_arn)),
        account_(std::move(account)),
        root_(root),
        admin_(admin) {}

  ACLOwner get_aclowner() const override { return ACLOwner(owner_, display_name_); }
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider*, const aclspec_t&) const override {
    return 0;
  }
  bool is_admin() const override { return admin_; }
  bool is_owner_of(const rgw_owner& o) const override { return o == owner_; }
  bool is_root() const override { return root_; }
  uint32_t get_perm_mask() const override { return RGW_PERM_FULL_CONTROL; }
  void to_str(std::ostream& out) const override {
    if (caller_arn_) {
      out << caller_arn_->to_string();
    } else {
      out << user_id_;
    }
  }
  bool is_identity(const rgw::auth::Principal& p) const override {
    if (p.is_wildcard()) return true;
    if (p.is_account()) {
      return account_ && p.get_account() == account_->id;
    }
    if (p.is_user()) {
      if (account_) {
        if (p.get_account() != account_->id) return false;
        const std::string_view pid = p.get_id();
        if (pid == user_id_ || (!display_name_.empty() && pid == display_name_)) {
          return true;
        }
        if (caller_arn_ && caller_arn_->resource == std::string("user/") + std::string(pid)) {
          return true;
        }
        return false;
      }
      return p.get_account() == tenant_ && p.get_id() == user_id_;
    }
    if (p.is_role()) {
      return account_ && p.get_account() == account_->id && caller_arn_ &&
             caller_arn_->resource == std::string("role/") + std::string(p.get_id());
    }
    return false;
  }
  uint32_t get_identity_type() const override { return root_ ? TYPE_ROOT : TYPE_RGW; }
  std::optional<rgw::ARN> get_caller_identity() const override { return caller_arn_; }
  std::string get_acct_name() const override { return account_ ? account_->name : display_name_; }
  std::string get_subuser() const override { return ""; }
  const std::string& get_tenant() const override { return tenant_; }
  const std::optional<RGWAccountInfo>& get_account() const override { return account_; }
};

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

  stream_mgr_ = std::make_unique<StreamManager>(cct_, catalog_);
  if (int sr = stream_mgr_->init(); sr < 0) {
    ldpp_dout(dpp_, 2) << "iceberg-flight: StreamManager::init failed: "
                       << cpp_strerror(-sr) << dendl;
    stream_mgr_.reset();
  } else {
    flusher_ = std::make_unique<StreamFlusher>(cct_, dpp_, stream_mgr_.get());
    flusher_->start();
  }

  RgwIcebergCatalogCallbacks cbs{};
  cbs.user_data = this;
  cbs.authenticate = &FlightServerHost::cb_authenticate;
  cbs.catalog_call = &FlightServerHost::cb_catalog_call;
  cbs.free_cb_string = &FlightServerHost::cb_free_string;
  cbs.stream_call = &FlightServerHost::cb_stream_call;
  cbs.free_cb_bytes = &FlightServerHost::cb_free_bytes;

  const std::string ipc_comp = cct_->_conf.get_val<std::string>("rgw_stream_ipc_compression");
  std::string hmac_key = cct_->_conf->rgw_sts_key;
  if (hmac_key.empty()) {
    hmac_key = "rgw-iceberg-flight-default-secret";
  }

  RgwStreamFlightConfig scfg{};
  scfg.io_threads = static_cast<uint32_t>(
      std::max<uint64_t>(1, cct_->_conf.get_val<uint64_t>("rgw_stream_io_threads")));
  scfg.ipc_compression = ipc_comp.c_str();
  scfg.max_append_bytes = cct_->_conf.get_val<Option::size_t>("rgw_stream_max_append_bytes");
  scfg.read_task_bytes = cct_->_conf.get_val<Option::size_t>("rgw_stream_read_task_bytes");
  scfg.feed_poll_ms = static_cast<uint32_t>(cct_->_conf.get_val<uint64_t>("rgw_stream_feed_poll_ms"));
  scfg.feed_heartbeat_secs = static_cast<uint32_t>(
      cct_->_conf.get_val<std::chrono::seconds>("rgw_stream_feed_heartbeat").count());
  scfg.ticket_hmac_key = hmac_key.c_str();

  char* err_msg = nullptr;
  int32_t rc = rgw_iceberg_flight_start(
      bind_addr.c_str(),
      tls_cert_path.empty() ? nullptr : tls_cert_path.c_str(),
      tls_key_path.empty() ? nullptr : tls_key_path.c_str(),
      txn_idle_timeout_secs,
      cbs,
      &scfg,
      &server_,
      &err_msg);
  if (rc != RGW_ICEBERG_OK || !server_) {
    ldpp_dout(dpp_, 1) << "iceberg-flight: failed to start Flight SQL server on "
                       << bind_addr << ": " << (err_msg ? err_msg : "unknown error") << dendl;
    rgw_iceberg_free_string(err_msg);
    server_ = nullptr;
    if (flusher_) { flusher_->stop(); flusher_.reset(); }
    if (stream_mgr_) { stream_mgr_->shutdown(); stream_mgr_.reset(); }
    return -EIO;
  }
  rgw_iceberg_free_string(err_msg);
  ldpp_dout(dpp_, 5) << "iceberg-flight: Arrow Flight SQL + Streaming server listening on "
                     << bind_addr << dendl;
  return 0;
}

void FlightServerHost::stop() {
  if (server_) {
    rgw_iceberg_flight_stop(server_);
    server_ = nullptr;
  }
  if (flusher_) {
    flusher_->stop();
    flusher_.reset();
  }
  if (stream_mgr_) {
    stream_mgr_->shutdown();
    stream_mgr_.reset();
  }
}

void FlightServerHost::cb_free_string(char* s) {
  std::free(s);
}

void FlightServerHost::cb_free_bytes(void* p) {
  std::free(p);
}

int32_t FlightServerHost::cb_stream_call(void* user_data,
                                         const char* caller_json,
                                         const char* action,
                                         const char* req_json,
                                         const uint8_t* req_bin,
                                         size_t req_bin_len,
                                         char** out_resp_json,
                                         uint8_t** out_resp_bin,
                                         size_t* out_resp_bin_len,
                                         char** out_err_msg) {
  auto* self = static_cast<FlightServerHost*>(user_data);
  if (!self) return 13;
  std::string resp_json, resp_bin, err;
  int32_t rc = self->handle_stream_call(
      caller_json ? caller_json : "",
      action ? action : "",
      req_json ? req_json : "",
      (req_bin && req_bin_len > 0)
          ? std::string_view(reinterpret_cast<const char*>(req_bin), req_bin_len)
          : std::string_view{},
      resp_json, resp_bin, err);
  if (out_resp_json && !resp_json.empty()) *out_resp_json = dup_cstr(resp_json);
  if (out_resp_bin && out_resp_bin_len && !resp_bin.empty()) {
    uint8_t* raw = static_cast<uint8_t*>(std::malloc(resp_bin.size()));
    if (raw) {
      std::memcpy(raw, resp_bin.data(), resp_bin.size());
      *out_resp_bin = raw;
      *out_resp_bin_len = resp_bin.size();
    }
  }
  if (out_err_msg && !err.empty()) *out_err_msg = dup_cstr(err);
  return rc;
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
  out_ctx.user_id = user_id;
  (void)JSONDecoder::decode_json("principal", out_ctx.principal_arn, &jp);
  (void)JSONDecoder::decode_json("is_root", out_ctx.is_root, &jp);
  (void)JSONDecoder::decode_json("is_admin", out_ctx.is_admin, &jp);
  (void)JSONDecoder::decode_json("has_account", out_ctx.has_account, &jp);

  if (out_ctx.has_account) {
    out_ctx.owner = rgw_account_id(out_ctx.account_id);
  } else {
    out_ctx.owner = rgw_user(out_ctx.tenant, user_id.empty() ? out_ctx.account_id : user_id);
  }

  // Load user & IAM identity policies from SAL so Flight SQL enforces full IAM,
  // including Table Bucket & Table resource policy Principal matching.
  std::optional<RGWAccountInfo> acct;
  std::string loaded_display_name;
  if (auto* driver = catalog_ ? catalog_->driver() : nullptr; driver && !user_id.empty()) {
    auto user = driver->get_user(rgw_user(out_ctx.tenant, user_id));
    if (user && user->load_user(dpp_, null_yield) == 0) {
      loaded_display_name = user->get_display_name();
      out_ctx.owner_display_name = loaded_display_name;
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
  if (!acct && out_ctx.has_account && !out_ctx.account_id.empty()) {
    RGWAccountInfo synth;
    synth.id = out_ctx.account_id;
    synth.tenant = out_ctx.tenant;
    acct = std::move(synth);
  }
  std::optional<rgw::ARN> parsed_caller_arn;
  if (!out_ctx.principal_arn.empty()) {
    if (auto a = rgw::ARN::parse(out_ctx.principal_arn, false)) {
      parsed_caller_arn = std::move(*a);
    }
  }
  out_ctx.owned_identity = std::make_shared<FlightCallerIdentity>(
      out_ctx.owner, out_ctx.tenant, user_id, loaded_display_name,
      parsed_caller_arn, acct, out_ctx.is_root, out_ctx.is_admin);
  out_ctx.identity = out_ctx.owned_identity.get();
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

  if (action == "get_table_bucket") {
    TableBucketRecord rec;
    auto err = catalog_->get_table_bucket(dpp_, caller, tb_ref, null_yield, rec);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = fmt::format(
        "{{\"name\":{},\"arn\":{},\"table_bucket_id\":{}}}",
        json_quote(rec.name), json_quote(rec.arn), json_quote(rec.table_bucket_uuid));
    return 200;
  }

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
    std::vector<MaskingPolicyRecord> mps;
    if (!res.entity.cls_policy_json.empty()) {
      int mr = catalog_->load_all_masking_policies_snapshot(res.table_bucket.table_bucket_uuid, mps);
      if (mr < 0) {
        out_err = fmt::format("Failed to load masking policies: {}", cpp_strerror(-mr));
        return 500;
      }
    }
    out_resp_json = fmt::format(
        "{{\"metadata_location\":{},\"metadata_json\":{},\"table_arn\":{},\"warehouse_location\":{},"
        "\"owner_account_id\":{},\"cls_policy_json\":{},\"masking_policies\":{}}}",
        json_quote(res.metadata_location),
        json_quote(res.metadata_json),
        json_quote(res.entity.table_arn),
        json_quote(res.entity.warehouse_location),
        json_quote(res.table_bucket.account_id),
        json_quote(res.entity.cls_policy_json),
        format_masking_policies_json(mps));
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

  if (action == "put_table_cls") {
    std::vector<std::string> ns, req_mp_keys;
    std::string name, cls_policy_json;
    (void)JSONDecoder::decode_json("namespace", ns, &jp);
    (void)JSONDecoder::decode_json("name", name, &jp);
    (void)JSONDecoder::decode_json("cls_policy_json", cls_policy_json, &jp);
    (void)JSONDecoder::decode_json("required_masking_policy_keys", req_mp_keys, &jp);
    auto err = catalog_->put_table_cls_policy(
        dpp_, caller, tb_ref, ns, name, cls_policy_json, req_mp_keys, null_yield);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  if (action == "create_masking_policy") {
    MaskingPolicyRecord rec;
    bool or_replace = false;
    bool if_not_exists = false;
    (void)JSONDecoder::decode_json("ns_levels", rec.ns_levels, &jp);
    (void)JSONDecoder::decode_json("name", rec.name, &jp);
    (void)JSONDecoder::decode_json("param_name", rec.param_name, &jp);
    (void)JSONDecoder::decode_json("param_type", rec.param_type, &jp);
    (void)JSONDecoder::decode_json("return_type", rec.return_type, &jp);
    (void)JSONDecoder::decode_json("body_expr", rec.body_expr, &jp);
    (void)JSONDecoder::decode_json("or_replace", or_replace, &jp);
    (void)JSONDecoder::decode_json("if_not_exists", if_not_exists, &jp);
    auto err = catalog_->create_masking_policy(
        dpp_, caller, tb_ref, rec, or_replace, if_not_exists, null_yield);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  if (action == "alter_masking_policy") {
    std::vector<std::string> ns_levels;
    std::string name, body_expr;
    (void)JSONDecoder::decode_json("ns_levels", ns_levels, &jp);
    (void)JSONDecoder::decode_json("name", name, &jp);
    (void)JSONDecoder::decode_json("body_expr", body_expr, &jp);
    auto err = catalog_->alter_masking_policy(
        dpp_, caller, tb_ref, ns_levels, name, body_expr, null_yield);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  if (action == "drop_masking_policy") {
    std::vector<std::string> ns_levels;
    std::string name;
    bool if_exists = false;
    (void)JSONDecoder::decode_json("ns_levels", ns_levels, &jp);
    (void)JSONDecoder::decode_json("name", name, &jp);
    (void)JSONDecoder::decode_json("if_exists", if_exists, &jp);
    auto err = catalog_->drop_masking_policy(
        dpp_, caller, tb_ref, ns_levels, name, if_exists, null_yield);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = "{}";
    return 200;
  }

  if (action == "list_masking_policies") {
    std::optional<std::vector<std::string>> ns_opt;
    std::vector<std::string> ns_levels;
    if (JSONDecoder::decode_json("ns_levels", ns_levels, &jp) && !ns_levels.empty()) {
      ns_opt = std::move(ns_levels);
    }
    std::vector<MaskingPolicyRecord> policies;
    auto err = catalog_->list_masking_policies(dpp_, caller, tb_ref, ns_opt, null_yield, policies);
    if (!err.ok()) {
      out_err = err.message;
      return err.http_status;
    }
    out_resp_json = fmt::format("{{\"masking_policies\":{}}}", format_masking_policies_json(policies));
    return 200;
  }

  out_err = fmt::format("Unknown Flight SQL catalog action '{}'", action);
  return 400;
}

namespace {

TableRefInput decode_table_ref(JSONObj* jp) {
  TableRefInput ref;
  if (!jp) return ref;
  JSONObj* tbl = jp->find_obj("table");
  JSONObj* src = (tbl && tbl->is_object()) ? tbl : jp;
  (void)JSONDecoder::decode_json("table_arn", ref.table_arn, src);
  if (ref.table_arn.empty()) {
    (void)JSONDecoder::decode_json("tableARN", ref.table_arn, src);
  }
  if (ref.table_arn.empty() && tbl && !tbl->is_object()) {
    ref.table_arn = tbl->get_data();
  }
  (void)JSONDecoder::decode_json("table_bucket_arn", ref.table_bucket_arn, src);
  if (ref.table_bucket_arn.empty()) {
    (void)JSONDecoder::decode_json("tableBucketARN", ref.table_bucket_arn, src);
  }
  if (JSONObj* nso = src->find_obj("namespace")) {
    if (nso->is_array()) {
      (void)JSONDecoder::decode_json("namespace", ref.ns_levels, src);
    } else {
      std::string ns_str;
      (void)JSONDecoder::decode_json("namespace", ns_str, src);
      if (!ns_str.empty()) {
        size_t pos = 0;
        while (pos <= ns_str.size()) {
          size_t dot = ns_str.find('.', pos);
          if (dot == std::string::npos) {
            ref.ns_levels.push_back(ns_str.substr(pos));
            break;
          }
          ref.ns_levels.push_back(ns_str.substr(pos, dot - pos));
          pos = dot + 1;
        }
      }
    }
  }
  (void)JSONDecoder::decode_json("table_name", ref.table_name, src);
  if (ref.table_name.empty()) {
    (void)JSONDecoder::decode_json("name", ref.table_name, src);
  }
  return ref;
}

} // anonymous namespace

int32_t FlightServerHost::handle_stream_call(std::string_view caller_json,
                                             std::string_view action,
                                             std::string_view req_json,
                                             std::string_view req_bin,
                                             std::string& out_resp_json,
                                             std::string& out_resp_bin,
                                             std::string& out_err) {
  if (!stream_mgr_) {
    out_err = "Streaming tier is not initialized";
    return 14; // UNAVAILABLE
  }

  JSONParser jp;
  if (!req_json.empty()) {
    if (!jp.parse(req_json.data(), static_cast<int>(req_json.size()))) {
      out_err = "Invalid stream request JSON";
      return 3; // INVALID_ARGUMENT
    }
  }

  // Internal storage helpers used by Rust server-mode readers (session already verified).
  if (action == "read_segment_bytes") {
    std::string seg_oid;
    uint64_t byte_limit = 0;
    (void)JSONDecoder::decode_json("seg_oid", seg_oid, &jp);
    (void)JSONDecoder::decode_json("byte_limit", byte_limit, &jp);
    int r = stream_mgr_->read_segment_bytes(seg_oid, byte_limit, out_resp_bin);
    if (r == -ENOENT) {
      out_err = fmt::format("Segment {} not found", seg_oid);
      return 5; // NOT_FOUND
    }
    if (r < 0) {
      out_err = fmt::format("read_segment_bytes({}) failed: {}", seg_oid, cpp_strerror(-r));
      return 13;
    }
    out_resp_json = "{}";
    return 0;
  }

  if (action == "sal_stat") {
    std::string tenant, bucket, key;
    (void)JSONDecoder::decode_json("tenant", tenant, &jp);
    (void)JSONDecoder::decode_json("bucket", bucket, &jp);
    (void)JSONDecoder::decode_json("key", key, &jp);
    uint64_t sz = 0;
    int r = catalog_->obj_store()->stat_object(dpp_, tenant, bucket, key, sz, null_yield);
    if (r == -ENOENT) {
      out_err = fmt::format("Object {}/{} not found", bucket, key);
      return 5;
    }
    if (r < 0) {
      out_err = fmt::format("sal_stat failed: {}", cpp_strerror(-r));
      return 13;
    }
    out_resp_json = fmt::format("{{\"size\":{}}}", sz);
    return 0;
  }

  if (action == "sal_read_range") {
    std::string tenant, bucket, key;
    uint64_t offset = 0, length = 0;
    (void)JSONDecoder::decode_json("tenant", tenant, &jp);
    (void)JSONDecoder::decode_json("bucket", bucket, &jp);
    (void)JSONDecoder::decode_json("key", key, &jp);
    (void)JSONDecoder::decode_json("offset", offset, &jp);
    (void)JSONDecoder::decode_json("length", length, &jp);
    int r = catalog_->obj_store()->read_object_range(
        dpp_, tenant, bucket, key, offset, length, out_resp_bin, null_yield);
    if (r < 0) {
      out_err = fmt::format("sal_read_range failed: {}", cpp_strerror(-r));
      return 13;
    }
    out_resp_json = "{}";
    return 0;
  }

  CallerContext caller;
  if (!rebuild_caller_context(caller_json, caller, out_err)) {
    return 16; // UNAUTHENTICATED
  }

  if (action == "CreateWriteStream") {
    TableRefInput ref = decode_table_ref(&jp);
    std::string type_str = "COMMITTED";
    (void)JSONDecoder::decode_json("type", type_str, &jp);
    StreamType st = StreamType::COMMITTED;
    if (!stream_type_from_str(type_str, st)) {
      out_err = fmt::format("Invalid stream type '{}'", type_str);
      return 3;
    }
    CreateWriteStreamResult res;
    auto err = stream_mgr_->create_write_stream(dpp_, caller, ref, st, res);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    out_resp_json = fmt::format(
        "{{\"stream_id\":{},\"table_uuid\":{},\"type\":{},\"schema_id\":{},\"arrow_schema_b64\":{}}}",
        json_quote(res.stream_id),
        json_quote(res.table_uuid),
        json_quote(stream_type_to_str(res.type)),
        res.schema_id,
        json_quote(rgw::to_base64(res.arrow_schema_ipc)));
    return 0;
  }

  if (action == "GetWriteStream") {
    std::string stream_id;
    (void)JSONDecoder::decode_json("stream_id", stream_id, &jp);
    GetWriteStreamResult res;
    auto err = stream_mgr_->get_write_stream(dpp_, caller, stream_id, res);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    out_resp_json = fmt::format(
        "{{\"stream_id\":{},\"table_uuid\":{},\"type\":{},\"state\":{},\"schema_id\":{},"
        "\"next_offset\":{},\"visible_rows\":{},\"final_rows\":{},\"arrow_schema_b64\":{}}}",
        json_quote(res.stream_id),
        json_quote(res.table_uuid),
        json_quote(stream_type_to_str(res.type)),
        json_quote(stream_state_to_str(res.state)),
        res.schema_id,
        res.next_offset,
        res.visible_rows,
        res.final_rows,
        json_quote(rgw::to_base64(res.arrow_schema_ipc)));
    return 0;
  }

  if (action == "append_frame") {
    std::string stream_id;
    bool has_offset = false;
    uint64_t offset = 0;
    uint32_t row_count = 0;
    (void)JSONDecoder::decode_json("stream_id", stream_id, &jp);
    (void)JSONDecoder::decode_json("has_offset", has_offset, &jp);
    (void)JSONDecoder::decode_json("offset", offset, &jp);
    (void)JSONDecoder::decode_json("row_count", row_count, &jp);
    AppendFrameResult res;
    auto err = stream_mgr_->append_frame(
        dpp_, caller, stream_id, has_offset, offset, row_count,
        std::string(req_bin), res);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    if (res.has_commit_ts) {
      out_resp_json = fmt::format(
          "{{\"offset\":{},\"rows\":{},\"commit_ts\":{}}}",
          res.offset, res.rows, res.commit_ts);
    } else {
      out_resp_json = fmt::format(
          "{{\"offset\":{},\"rows\":{}}}", res.offset, res.rows);
    }
    return 0;
  }

  if (action == "FinalizeWriteStream") {
    std::string stream_id;
    (void)JSONDecoder::decode_json("stream_id", stream_id, &jp);
    uint64_t final_rows = 0;
    auto err = stream_mgr_->finalize_write_stream(dpp_, caller, stream_id, final_rows);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    out_resp_json = fmt::format("{{\"final_rows\":{}}}", final_rows);
    return 0;
  }

  if (action == "AbortWriteStream") {
    std::string stream_id;
    (void)JSONDecoder::decode_json("stream_id", stream_id, &jp);
    auto err = stream_mgr_->abort_write_stream(dpp_, caller, stream_id);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    out_resp_json = "{}";
    return 0;
  }

  if (action == "FlushRows") {
    std::string stream_id;
    uint64_t offset = 0;
    (void)JSONDecoder::decode_json("stream_id", stream_id, &jp);
    (void)JSONDecoder::decode_json("offset", offset, &jp);
    uint64_t vis = 0, cts = 0;
    auto err = stream_mgr_->flush_rows(dpp_, caller, stream_id, offset, vis, cts);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    out_resp_json = fmt::format("{{\"visible_rows\":{},\"commit_ts\":{}}}", vis, cts);
    return 0;
  }

  if (action == "BatchCommitWriteStreams") {
    std::vector<std::string> sids;
    (void)JSONDecoder::decode_json("stream_ids", sids, &jp);
    if (sids.empty()) {
      (void)JSONDecoder::decode_json("streams", sids, &jp);
    }
    uint64_t cts = 0;
    auto err = stream_mgr_->batch_commit_write_streams(dpp_, caller, sids, cts);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    out_resp_json = fmt::format("{{\"commit_ts\":{}}}", cts);
    return 0;
  }

  if (action == "CreateReadSession") {
    TableRefInput ref = decode_table_ref(&jp);
    uint64_t req_ts = 0;
    std::vector<std::string> columns;
    std::string filter;
    (void)JSONDecoder::decode_json("read_ts", req_ts, &jp);
    (void)JSONDecoder::decode_json("columns", columns, &jp);
    (void)JSONDecoder::decode_json("filter", filter, &jp);

    ReadSessionPlanState plan;
    auto err = stream_mgr_->create_read_session(dpp_, caller, ref, req_ts, columns, filter, plan);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }

    std::string tails_json = "[";
    for (size_t i = 0; i < plan.tail_slices.size(); ++i) {
      if (i > 0) tails_json.push_back(',');
      const auto& ts = plan.tail_slices[i];
      std::string lims_json = "[";
      for (size_t j = 0; j < ts.segment_byte_limits.size(); ++j) {
        if (j > 0) lims_json.push_back(',');
        lims_json.append(std::to_string(ts.segment_byte_limits[j]));
      }
      lims_json.push_back(']');
      tails_json.append(fmt::format(
          "{{\"stream_id\":{},\"arrow_schema_b64\":{},\"start_row\":{},\"end_row\":{},"
          "\"segment_oids\":{},\"segment_byte_limits\":{}}}",
          json_quote(ts.stream_id),
          json_quote(rgw::to_base64(ts.arrow_schema_ipc)),
          ts.start_row,
          ts.end_row,
          format_string_array_json(ts.segment_oids),
          lims_json));
    }
    tails_json.push_back(']');

    out_resp_json = fmt::format(
        "{{\"session_id\":{},\"table_uuid\":{},\"table_bucket_uuid\":{},\"owner_account_id\":{},\"tenant\":{},"
        "\"backing_bucket_name\":{},\"read_ts\":{},\"expires_ms\":{},\"principal\":{},"
        "\"metadata_json\":{},\"cls_policy_json\":{},\"masking_policies\":{},\"tail_slices\":{}}}",
        json_quote(plan.session_id),
        json_quote(plan.table_uuid),
        json_quote(plan.table_bucket_uuid),
        json_quote(plan.owner_account_id),
        json_quote(plan.tenant),
        json_quote(plan.backing_bucket_name),
        plan.read_ts,
        plan.expires_ms,
        json_quote(StreamManager::caller_principal_id(caller)),
        json_quote(plan.metadata_json),
        json_quote(plan.cls_policy_json),
        format_masking_policies_json(plan.masking_policies),
        tails_json);
    return 0;
  }

  if (action == "validate_read_session") {
    std::string session_id, ticket_principal;
    (void)JSONDecoder::decode_json("session_id", session_id, &jp);
    (void)JSONDecoder::decode_json("ticket_principal", ticket_principal, &jp);
    const std::string caller_id = StreamManager::caller_principal_id(caller);
    if (!ticket_principal.empty() && ticket_principal != caller_id) {
      out_err = "Read ticket principal does not match authenticated caller";
      return 7; // PERMISSION_DENIED
    }
    ReadSessionRecord rec;
    auto err = stream_mgr_->validate_read_session(session_id, caller_id, rec);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    out_resp_json = "{}";
    return 0;
  }

  if (action == "RenewReadSession") {
    std::string session_id;
    (void)JSONDecoder::decode_json("session_id", session_id, &jp);
    uint64_t new_exp = 0;
    auto err = stream_mgr_->renew_read_session(caller, session_id, new_exp);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    out_resp_json = fmt::format("{{\"expires_ms\":{}}}", new_exp);
    return 0;
  }

  if (action == "CloseReadSession") {
    std::string session_id;
    (void)JSONDecoder::decode_json("session_id", session_id, &jp);
    auto err = stream_mgr_->close_read_session(caller, session_id);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    out_resp_json = "{}";
    return 0;
  }

  if (action == "FlushTable") {
    if (!flusher_) {
      out_err = "Stream flusher is not running";
      return 14;
    }
    TableRefInput ref = decode_table_ref(&jp);
    TableBucketRecord tb;
    EntityRecord ent;
    std::vector<std::string> ns;
    std::string tname;
    auto aerr = stream_mgr_->resolve_and_authorize_table(
        dpp_, caller, ref, rgw::IAM::s3tablesPutTableData, tb, ent, ns, tname);
    if (!aerr.ok()) {
      out_err = aerr.message;
      return aerr.grpc_code;
    }
    FlushCycleSummary sum;
    int fr = flusher_->flush_table_once(ent.table_uuid, /*force=*/true, &sum);
    if (fr < 0) {
      out_err = fmt::format("FlushTable failed: {}", cpp_strerror(-fr));
      return 13;
    }
    out_resp_json = fmt::format(
        "{{\"flushed\":{},\"rows_flushed\":{},\"bytes_written\":{},\"snapshot_id\":{},"
        "\"commit_ts\":{},\"segments_deleted\":{}}}",
        sum.flushed ? "true" : "false",
        sum.rows_flushed,
        sum.bytes_written,
        sum.snapshot_id,
        sum.commit_ts,
        sum.segments_deleted);
    return 0;
  }

  if (action == "feed_init") {
    TableRefInput ref = decode_table_ref(&jp);
    uint64_t start_ts = 0;
    (void)JSONDecoder::decode_json("start_ts", start_ts, &jp);
    ChangeFeedInitState init_st;
    auto err = stream_mgr_->init_change_feed(dpp_, caller, ref, start_ts, init_st);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }
    out_resp_json = fmt::format(
        "{{\"table_uuid\":{},\"owner_account_id\":{},\"num_shards\":{},\"start_ts\":{},"
        "\"metadata_json\":{},\"cls_policy_json\":{},\"masking_policies\":{}}}",
        json_quote(init_st.table_uuid),
        json_quote(init_st.owner_account_id),
        init_st.num_shards,
        init_st.start_ts,
        json_quote(init_st.metadata_json),
        json_quote(init_st.cls_policy_json),
        format_masking_policies_json(init_st.masking_policies));
    return 0;
  }

  if (action == "feed_poll") {
    std::string table_uuid;
    uint32_t num_shards = 8;
    uint64_t prev_resolved_ts = 0;
    std::map<std::string, uint64_t> known_rows;
    (void)JSONDecoder::decode_json("table_uuid", table_uuid, &jp);
    (void)JSONDecoder::decode_json("num_shards", num_shards, &jp);
    (void)JSONDecoder::decode_json("prev_resolved_ts", prev_resolved_ts, &jp);
    if (JSONObj* kr = jp.find_obj("stream_prev_rows")) {
      if (kr->is_object()) {
        for (auto it = kr->find_first(); !it.end(); ++it) {
          JSONObj* child = *it;
          if (!child) continue;
          uint64_t v = 0;
          try {
            v = std::stoull(child->get_data());
          } catch (...) {
            continue;
          }
          known_rows[child->get_name()] = v;
        }
      }
    }
    ChangeFeedPollState poll_st;
    auto err = stream_mgr_->poll_change_feed(
        table_uuid, num_shards, prev_resolved_ts, known_rows, poll_st);
    if (!err.ok()) {
      out_err = err.message;
      return err.grpc_code;
    }

    std::string evs_json = "[";
    for (size_t i = 0; i < poll_st.events.size(); ++i) {
      if (i > 0) evs_json.push_back(',');
      const auto& ev = poll_st.events[i];
      std::string oids_json = "[";
      for (size_t j = 0; j < ev.segment_oids.size(); ++j) {
        if (j > 0) oids_json.push_back(',');
        oids_json += json_quote(ev.segment_oids[j]);
      }
      oids_json.push_back(']');
      std::string lims_json = "[";
      for (size_t j = 0; j < ev.segment_byte_limits.size(); ++j) {
        if (j > 0) lims_json.push_back(',');
        lims_json += std::to_string(ev.segment_byte_limits[j]);
      }
      lims_json.push_back(']');
      evs_json += fmt::format(
          "{{\"commit_ts\":{},\"stream_id\":{},\"arrow_schema_b64\":{},"
          "\"first_row\":{},\"end_row\":{},\"segment_oids\":{},\"segment_byte_limits\":{}}}",
          ev.commit_ts,
          json_quote(ev.stream_id),
          json_quote(rgw::to_base64(ev.arrow_schema_ipc)),
          ev.first_row,
          ev.end_row,
          oids_json,
          lims_json);
    }
    evs_json.push_back(']');

    std::string prev_json = "{";
    bool first_p = true;
    for (const auto& [sid, rows] : poll_st.stream_prev_rows) {
      if (!first_p) prev_json.push_back(',');
      first_p = false;
      prev_json += fmt::format("{}:{}", json_quote(sid), rows);
    }
    prev_json.push_back('}');

    out_resp_json = fmt::format(
        "{{\"resolved_ts\":{},\"events\":{},\"stream_prev_rows\":{}}}",
        poll_st.resolved_ts, evs_json, prev_json);
    return 0;
  }

  out_err = fmt::format("Unknown streaming action '{}'", action);
  return 12; // UNIMPLEMENTED
}

} // namespace rgw::iceberg
