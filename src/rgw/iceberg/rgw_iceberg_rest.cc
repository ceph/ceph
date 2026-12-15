// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_iceberg_rest.h"
#include "rgw_iceberg_catalog.h"
#include "rgw_s3tables_rest.h"

#include <charconv>

#include <fmt/format.h>

#include "common/ceph_json.h"
#include "common/dout.h"
#include "rgw_auth_s3.h"
#include "rgw_common.h"
#include "rgw_log.h"
#include "rgw_op.h"
#include "rgw_rest_s3.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::iceberg {

namespace {

std::string normalized_iceberg_prefix(const CephContext* cct) {
  std::string prefix = cct
      ? cct->_conf.get_val<std::string>("rgw_iceberg_prefix")
      : std::string("iceberg");
  while (!prefix.empty() && prefix.front() == '/') prefix.erase(prefix.begin());
  while (!prefix.empty() && prefix.back() == '/') prefix.pop_back();
  if (prefix.empty()) prefix = "iceberg";
  return prefix;
}

std::string format_iceberg_error_json(const CatalogError& err) {
  return fmt::format(
      "{{\"error\":{{\"message\":{},\"type\":{},\"code\":{}}}}}",
      json_quote(err.message),
      json_quote(err.error_type.empty() ? "InternalServerError" : err.error_type),
      err.http_status);
}

std::string format_string_array(const std::vector<std::string>& vals) {
  std::string out = "[";
  for (size_t i = 0; i < vals.size(); ++i) {
    if (i > 0) out.push_back(',');
    out.append(json_quote(vals[i]));
  }
  out.push_back(']');
  return out;
}

std::string format_string_map(const std::map<std::string, std::string>& m) {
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

std::string detect_s3_endpoint(const req_state* s) {
  if (!s || !s->info.env) return {};
  const char* host = s->info.env->get("HTTP_HOST");
  if (!host || !*host) return {};
  const char* https = s->info.env->get("HTTPS");
  const bool is_https = https && (std::string_view(https) == "on" || std::string_view(https) == "1");
  return fmt::format("{}://{}", is_https ? "https" : "http", host);
}

bool wants_vended_credentials(const req_state* s) {
  if (!s || !s->info.env) return false;
  const char* hdr = s->info.env->get("HTTP_X_ICEBERG_ACCESS_DELEGATION");
  if (!hdr) return false;
  std::string_view v(hdr);
  return v.find("vended-credentials") != std::string_view::npos;
}

std::string format_vended_config_fields(const VendedCredentials& vc,
                                        const std::string& region,
                                        const std::string& endpoint) {
  std::string out = fmt::format(
      "\"s3.access-key-id\":{},\"s3.secret-access-key\":{},\"s3.session-token\":{},"
      "\"s3.session-token-expires-at-ms\":{},\"s3.region\":{},\"s3.path-style-access\":\"true\"",
      json_quote(vc.access_key_id),
      json_quote(vc.secret_access_key),
      json_quote(vc.session_token),
      json_quote(std::to_string(vc.expiration_epoch_ms)),
      json_quote(region));
  if (!endpoint.empty()) {
    out.append(fmt::format(",\"s3.endpoint\":{}", json_quote(endpoint)));
  }
  return out;
}

std::string format_load_table_result_json(const LoadTableResult& res,
                                          const std::string& region,
                                          const std::string& endpoint) {
  std::string out = "{";
  if (!res.metadata_location.empty()) {
    out.append(fmt::format("\"metadata-location\":{},", json_quote(res.metadata_location)));
  }
  out.append("\"metadata\":");
  out.append(res.metadata_json);

  out.append(",\"config\":{");
  if (res.vended_credentials) {
    out.append(format_vended_config_fields(*res.vended_credentials, region, endpoint));
  } else {
    out.append(fmt::format("\"s3.region\":{},\"s3.path-style-access\":\"true\"",
                           json_quote(region)));
    if (!endpoint.empty()) {
      out.append(fmt::format(",\"s3.endpoint\":{}", json_quote(endpoint)));
    }
  }
  out.push_back('}');

  if (res.vended_credentials) {
    out.append(fmt::format(
        ",\"storage-credentials\":[{{\"prefix\":{},\"config\":{{{}}}}}]",
        json_quote(res.entity.warehouse_location),
        format_vended_config_fields(*res.vended_credentials, region, endpoint)));
  }
  out.push_back('}');
  return out;
}

enum class IcebergRoute {
  UNKNOWN,
  GET_CONFIG,
  MINT_FLIGHT_TOKEN,
  LIST_NAMESPACES,
  CREATE_NAMESPACE,
  GET_NAMESPACE,
  NAMESPACE_EXISTS,
  DROP_NAMESPACE,
  UPDATE_NAMESPACE_PROPERTIES,
  LIST_TABLES,
  CREATE_TABLE,
  LOAD_TABLE,
  TABLE_EXISTS,
  COMMIT_TABLE,
  DROP_TABLE,
  RENAME_TABLE,
  COMMIT_TRANSACTION,
  GET_TABLE_CREDENTIALS,
  REPORT_METRICS,
};

struct ResolvedIcebergRoute {
  IcebergRoute route = IcebergRoute::UNKNOWN;
  RGWOpType op_type = RGW_OP_UNKNOWN;
  std::string prefix; // Table Bucket ARN or bucket name
  std::vector<std::string> ns_levels;
  std::string table_name;
};

ResolvedIcebergRoute resolve_iceberg_route(http_op method,
                                           const std::vector<std::string>& all_segs,
                                           const std::string& configured_prefix) {
  ResolvedIcebergRoute r;
  // Strip leading <configured_prefix> segments + "v1"
  auto prefix_segs = split_and_decode_uri_segments(configured_prefix);
  if (all_segs.size() < prefix_segs.size() + 2) {
    return r;
  }
  for (size_t i = 0; i < prefix_segs.size(); ++i) {
    if (all_segs[i] != prefix_segs[i]) return r;
  }
  if (all_segs[prefix_segs.size()] != "v1") {
    return r;
  }

  std::vector<std::string> segs(all_segs.begin() + prefix_segs.size() + 1, all_segs.end());
  if (segs.empty()) return r;

  // Unprefixed v1 routes
  if (segs.size() == 1 && segs[0] == "config" && method == OP_GET) {
    r.route = IcebergRoute::GET_CONFIG;
    r.op_type = RGW_OP_ICEBERG_GET_CONFIG;
    return r;
  }
  if (segs.size() == 1 && segs[0] == "flight-token" && method == OP_POST) {
    r.route = IcebergRoute::MINT_FLIGHT_TOKEN;
    r.op_type = RGW_OP_ICEBERG_FLIGHT_TOKEN;
    return r;
  }

  // Prefixed routes: /v1/{prefix}/...
  if (segs.size() < 2) return r;
  r.prefix = segs[0];

  if (segs[1] == "namespaces") {
    if (segs.size() == 2) {
      if (method == OP_GET) {
        r.route = IcebergRoute::LIST_NAMESPACES;
        r.op_type = RGW_OP_ICEBERG_LIST_NAMESPACES;
      } else if (method == OP_POST) {
        r.route = IcebergRoute::CREATE_NAMESPACE;
        r.op_type = RGW_OP_ICEBERG_CREATE_NAMESPACE;
      }
      return r;
    }
    r.ns_levels = decode_iceberg_namespace_segment(segs[2]);
    if (segs.size() == 3) {
      if (method == OP_GET) {
        r.route = IcebergRoute::GET_NAMESPACE;
        r.op_type = RGW_OP_ICEBERG_LOAD_NAMESPACE;
      } else if (method == OP_HEAD) {
        r.route = IcebergRoute::NAMESPACE_EXISTS;
        r.op_type = RGW_OP_ICEBERG_NAMESPACE_EXISTS;
      } else if (method == OP_DELETE) {
        r.route = IcebergRoute::DROP_NAMESPACE;
        r.op_type = RGW_OP_ICEBERG_DROP_NAMESPACE;
      }
      return r;
    }
    if (segs.size() == 4 && segs[3] == "properties" && method == OP_POST) {
      r.route = IcebergRoute::UPDATE_NAMESPACE_PROPERTIES;
      r.op_type = RGW_OP_ICEBERG_UPDATE_NAMESPACE_PROPERTIES;
      return r;
    }
    if (segs.size() == 4 && segs[3] == "tables") {
      if (method == OP_GET) {
        r.route = IcebergRoute::LIST_TABLES;
        r.op_type = RGW_OP_ICEBERG_LIST_TABLES;
      } else if (method == OP_POST) {
        r.route = IcebergRoute::CREATE_TABLE;
        r.op_type = RGW_OP_ICEBERG_CREATE_TABLE;
      }
      return r;
    }
    if (segs.size() == 5 && segs[3] == "tables") {
      r.table_name = segs[4];
      if (method == OP_GET) {
        r.route = IcebergRoute::LOAD_TABLE;
        r.op_type = RGW_OP_ICEBERG_LOAD_TABLE;
      } else if (method == OP_HEAD) {
        r.route = IcebergRoute::TABLE_EXISTS;
        r.op_type = RGW_OP_ICEBERG_TABLE_EXISTS;
      } else if (method == OP_POST) {
        r.route = IcebergRoute::COMMIT_TABLE;
        r.op_type = RGW_OP_ICEBERG_UPDATE_TABLE;
      } else if (method == OP_DELETE) {
        r.route = IcebergRoute::DROP_TABLE;
        r.op_type = RGW_OP_ICEBERG_DROP_TABLE;
      }
      return r;
    }
    if (segs.size() == 6 && segs[3] == "tables") {
      r.table_name = segs[4];
      if (segs[5] == "credentials" && method == OP_GET) {
        r.route = IcebergRoute::GET_TABLE_CREDENTIALS;
        r.op_type = RGW_OP_ICEBERG_LOAD_CREDENTIALS;
      } else if (segs[5] == "metrics" && method == OP_POST) {
        r.route = IcebergRoute::REPORT_METRICS;
        r.op_type = RGW_OP_ICEBERG_REPORT_METRICS;
      }
      return r;
    }
  } else if (segs.size() == 3 && segs[1] == "tables" && segs[2] == "rename" && method == OP_POST) {
    r.route = IcebergRoute::RENAME_TABLE;
    r.op_type = RGW_OP_ICEBERG_RENAME_TABLE;
    return r;
  } else if (segs.size() == 3 && segs[1] == "transactions" && segs[2] == "commit" && method == OP_POST) {
    r.route = IcebergRoute::COMMIT_TRANSACTION;
    r.op_type = RGW_OP_ICEBERG_COMMIT_TRANSACTION;
    return r;
  }

  return r;
}

class RGWIcebergOp : public RGWOp {
  ResolvedIcebergRoute route_;
  std::string req_body_;
  CatalogError result_ = CatalogError::success();
  std::string resp_body_;
  std::string resp_etag_;
  AuditInfo audit_;

public:
  RGWIcebergOp(ResolvedIcebergRoute route, std::string body)
      : route_(std::move(route)), req_body_(std::move(body)) {}

  int verify_permission(optional_yield /*y*/) override { return 0; }

  void execute(optional_yield y) override {
    CatalogService* svc = CatalogService::instance();
    if (!svc) {
      result_ = CatalogError::unavailable("Iceberg REST catalog service is not enabled");
      return;
    }

    const CallerContext caller = CallerContext::from_req_state(s);
    if (caller.is_anonymous) {
      result_ = CatalogError::forbidden("SigV4 authentication is required for Iceberg REST catalog");
      return;
    }

    const std::string endpoint = detect_s3_endpoint(s);

    switch (route_.route) {
      case IcebergRoute::GET_CONFIG: {
        std::string warehouse = s->info.args.get("warehouse");
        if (warehouse.empty()) {
          result_ = CatalogError::bad_request(
              "Query parameter 'warehouse' (Table Bucket ARN or name) is required");
          return;
        }
        TableBucketRecord tb;
        result_ = svc->get_table_bucket(this, caller, warehouse, y, tb);
        if (!result_.ok()) return;

        audit_.table_bucket = tb.name;
        const std::string encoded_prefix = url_encode_component(tb.arn);
        std::string defaults = fmt::format(
            "\"io-impl\":\"org.apache.iceberg.aws.s3.S3FileIO\","
            "\"s3.region\":{},\"s3.path-style-access\":\"true\"",
            json_quote(svc->region()));
        if (!endpoint.empty()) {
          defaults.append(fmt::format(",\"s3.endpoint\":{}", json_quote(endpoint)));
        }

        // Note: View endpoints are intentionally omitted in pass 1.
        resp_body_ = fmt::format(
            "{{\"defaults\":{{{}}},"
            "\"overrides\":{{\"prefix\":{}}},"
            "\"endpoints\":["
            "\"GET /v1/{{prefix}}/namespaces\","
            "\"POST /v1/{{prefix}}/namespaces\","
            "\"GET /v1/{{prefix}}/namespaces/{{namespace}}\","
            "\"HEAD /v1/{{prefix}}/namespaces/{{namespace}}\","
            "\"DELETE /v1/{{prefix}}/namespaces/{{namespace}}\","
            "\"POST /v1/{{prefix}}/namespaces/{{namespace}}/properties\","
            "\"GET /v1/{{prefix}}/namespaces/{{namespace}}/tables\","
            "\"POST /v1/{{prefix}}/namespaces/{{namespace}}/tables\","
            "\"GET /v1/{{prefix}}/namespaces/{{namespace}}/tables/{{table}}\","
            "\"HEAD /v1/{{prefix}}/namespaces/{{namespace}}/tables/{{table}}\","
            "\"POST /v1/{{prefix}}/namespaces/{{namespace}}/tables/{{table}}\","
            "\"DELETE /v1/{{prefix}}/namespaces/{{namespace}}/tables/{{table}}\","
            "\"POST /v1/{{prefix}}/tables/rename\","
            "\"POST /v1/{{prefix}}/transactions/commit\","
            "\"GET /v1/{{prefix}}/namespaces/{{namespace}}/tables/{{table}}/credentials\","
            "\"POST /v1/{{prefix}}/namespaces/{{namespace}}/tables/{{table}}/metrics\""
            "]}}",
            defaults, json_quote(encoded_prefix));
        return;
      }

      case IcebergRoute::MINT_FLIGHT_TOKEN: {
        const uint64_t ttl = s->cct->_conf.get_val<uint64_t>("rgw_iceberg_credentials_duration");
        const uint64_t clamped_ttl = std::clamp<uint64_t>(ttl, 60, 3600);
        uint64_t exp_sec = 0;
        const std::string tok = mint_flight_bearer_token(s->cct, caller, clamped_ttl, &exp_sec);
        resp_body_ = fmt::format(
            "{{\"access_token\":{},\"token_type\":\"Bearer\",\"expires_in\":{},\"expires_at\":{}}}",
            json_quote(tok), clamped_ttl, exp_sec);
        return;
      }

      case IcebergRoute::LIST_NAMESPACES: {
        std::vector<std::string> parent;
        if (std::string p = s->info.args.get("parent"); !p.empty()) {
          parent = decode_iceberg_namespace_segment(p);
        }
        std::string page_tok = s->info.args.get("pageToken");
        uint32_t page_size = 100;
        if (std::string ps = s->info.args.get("pageSize"); !ps.empty()) {
          unsigned long v = 0;
          auto [ptr, ec] = std::from_chars(ps.data(), ps.data() + ps.size(), v);
          if (ec != std::errc{} || ptr != ps.data() + ps.size() || v == 0 || v > 1000) {
            result_ = CatalogError::bad_request("Invalid pageSize parameter");
            return;
          }
          page_size = static_cast<uint32_t>(v);
        }
        std::vector<NamespaceRecord> nss;
        std::string next_tok;
        result_ = svc->list_namespaces(
            this, caller, route_.prefix, parent, "", page_tok, page_size, y, nss, next_tok, &audit_);
        if (result_.ok()) {
          std::string out = "{\"namespaces\":[";
          for (size_t i = 0; i < nss.size(); ++i) {
            if (i > 0) out.push_back(',');
            out.append(format_string_array(nss[i].levels));
          }
          out.push_back(']');
          if (!next_tok.empty()) {
            out.append(fmt::format(",\"next-page-token\":{}", json_quote(next_tok)));
          }
          out.push_back('}');
          resp_body_ = std::move(out);
        }
        return;
      }

      case IcebergRoute::CREATE_NAMESPACE: {
        JSONParser jp;
        std::vector<std::string> levels;
        if (req_body_.empty() ||
            !jp.parse(req_body_.c_str(), static_cast<int>(req_body_.size())) ||
            !JSONDecoder::decode_json("namespace", levels, &jp)) {
          result_ = CatalogError::bad_request("CreateNamespaceRequest missing 'namespace'");
          return;
        }
        std::map<std::string, std::string> props;
        decode_json_string_map(&jp, "properties", props);

        NamespaceRecord rec;
        result_ = svc->create_namespace(
            this, caller, route_.prefix, levels, props, y, rec, &audit_);
        if (result_.ok()) {
          resp_body_ = fmt::format(
              "{{\"namespace\":{},\"properties\":{}}}",
              format_string_array(rec.levels), format_string_map(rec.properties));
        }
        return;
      }

      case IcebergRoute::GET_NAMESPACE: {
        NamespaceRecord rec;
        result_ = svc->get_namespace(
            this, caller, route_.prefix, route_.ns_levels, y, rec, &audit_);
        if (result_.ok()) {
          resp_body_ = fmt::format(
              "{{\"namespace\":{},\"properties\":{}}}",
              format_string_array(rec.levels), format_string_map(rec.properties));
        }
        return;
      }

      case IcebergRoute::NAMESPACE_EXISTS: {
        NamespaceRecord rec;
        result_ = svc->get_namespace(
            this, caller, route_.prefix, route_.ns_levels, y, rec, &audit_);
        if (result_.ok()) {
          result_.http_status = 204;
        }
        return;
      }

      case IcebergRoute::DROP_NAMESPACE: {
        result_ = svc->delete_namespace(
            this, caller, route_.prefix, route_.ns_levels, y, &audit_);
        return;
      }

      case IcebergRoute::UPDATE_NAMESPACE_PROPERTIES: {
        JSONParser jp;
        if (req_body_.empty() ||
            !jp.parse(req_body_.c_str(), static_cast<int>(req_body_.size()))) {
          result_ = CatalogError::bad_request("Invalid UpdateNamespaceProperties JSON");
          return;
        }
        std::vector<std::string> removals;
        std::map<std::string, std::string> updates;
        (void)JSONDecoder::decode_json("removals", removals, &jp);
        decode_json_string_map(&jp, "updates", updates);

        NamespacePropertiesUpdateResult ures;
        result_ = svc->update_namespace_properties(
            this, caller, route_.prefix, route_.ns_levels, removals, updates, y, ures, &audit_);
        if (result_.ok()) {
          resp_body_ = fmt::format(
              "{{\"updated\":{},\"removed\":{},\"missing\":{}}}",
              format_string_array(ures.updated),
              format_string_array(ures.removed),
              format_string_array(ures.missing));
        }
        return;
      }

      case IcebergRoute::LIST_TABLES: {
        std::string page_tok = s->info.args.get("pageToken");
        uint32_t page_size = 100;
        if (std::string ps = s->info.args.get("pageSize"); !ps.empty()) {
          unsigned long v = 0;
          auto [ptr, ec] = std::from_chars(ps.data(), ps.data() + ps.size(), v);
          if (ec != std::errc{} || ptr != ps.data() + ps.size() || v == 0 || v > 1000) {
            result_ = CatalogError::bad_request("Invalid pageSize parameter");
            return;
          }
          page_size = static_cast<uint32_t>(v);
        }
        std::vector<TableSummaryEntry> tables;
        std::string next_tok;
        result_ = svc->list_tables(
            this, caller, route_.prefix, route_.ns_levels, "", page_tok, page_size,
            y, tables, next_tok, &audit_);
        if (result_.ok()) {
          std::string out = "{\"identifiers\":[";
          for (size_t i = 0; i < tables.size(); ++i) {
            if (i > 0) out.push_back(',');
            out.append(fmt::format(
                "{{\"namespace\":{},\"name\":{}}}",
                format_string_array(tables[i].ns_levels),
                json_quote(tables[i].name)));
          }
          out.push_back(']');
          if (!next_tok.empty()) {
            out.append(fmt::format(",\"next-page-token\":{}", json_quote(next_tok)));
          }
          out.push_back('}');
          resp_body_ = std::move(out);
        }
        return;
      }

      case IcebergRoute::CREATE_TABLE: {
        bool stage_create = false;
        JSONParser jp;
        if (!req_body_.empty() && jp.parse(req_body_.c_str(), static_cast<int>(req_body_.size()))) {
          (void)JSONDecoder::decode_json("stage-create", stage_create, &jp);
        }
        LoadTableResult lres;
        result_ = svc->create_table_iceberg(
            this, caller, route_.prefix, route_.ns_levels, req_body_,
            stage_create, wants_vended_credentials(s), y, lres, &audit_);
        if (result_.ok()) {
          if (lres.commit_ts > 0) {
            resp_etag_ = std::to_string(lres.commit_ts);
          }
          resp_body_ = format_load_table_result_json(lres, svc->region(), endpoint);
        }
        return;
      }

      case IcebergRoute::LOAD_TABLE: {
        std::string snapshots = s->info.args.get("snapshots");
        std::string inm;
        if (const char* h = s->info.env->get("HTTP_IF_NONE_MATCH"); h && *h) {
          inm = h;
        }
        LoadTableResult lres;
        result_ = svc->load_table(
            this, caller, route_.prefix, route_.ns_levels, route_.table_name,
            snapshots, inm, wants_vended_credentials(s), y, lres, &audit_);
        if (result_.ok()) {
          if (lres.commit_ts > 0) {
            resp_etag_ = std::to_string(lres.commit_ts);
          }
          if (!lres.not_modified) {
            resp_body_ = format_load_table_result_json(lres, svc->region(), endpoint);
          }
        }
        return;
      }

      case IcebergRoute::TABLE_EXISTS: {
        EntityRecord ent;
        TableBucketRecord tb;
        result_ = svc->get_table_record(
            this, caller, route_.prefix, route_.ns_levels, route_.table_name,
            y, ent, tb, &audit_);
        if (result_.ok()) {
          result_.http_status = 204;
        }
        return;
      }

      case IcebergRoute::COMMIT_TABLE: {
        CommitTableResult cres;
        result_ = svc->commit_table(
            this, caller, route_.prefix, route_.ns_levels, route_.table_name,
            req_body_, y, cres, &audit_);
        if (result_.ok()) {
          if (cres.commit_ts > 0) {
            resp_etag_ = std::to_string(cres.commit_ts);
          }
          resp_body_ = fmt::format(
              "{{\"metadata-location\":{},\"metadata\":{}}}",
              json_quote(cres.metadata_location), cres.metadata_json);
        }
        return;
      }

      case IcebergRoute::DROP_TABLE: {
        std::string pr = s->info.args.get("purgeRequested");
        bool purge_requested = (pr == "true" || pr == "1" || pr == "TRUE");
        result_ = svc->drop_table(
            this, caller, route_.prefix, route_.ns_levels, route_.table_name,
            purge_requested, "", y, &audit_);
        return;
      }

      case IcebergRoute::RENAME_TABLE: {
        JSONParser jp;
        if (req_body_.empty() ||
            !jp.parse(req_body_.c_str(), static_cast<int>(req_body_.size()))) {
          result_ = CatalogError::bad_request("Invalid RenameTableRequest JSON");
          return;
        }
        JSONObj* src = jp.find_obj("source");
        JSONObj* dst = jp.find_obj("destination");
        if (!src || !dst) {
          result_ = CatalogError::bad_request("RenameTableRequest requires 'source' and 'destination'");
          return;
        }
        std::vector<std::string> src_ns, dst_ns;
        std::string src_name, dst_name;
        if (!JSONDecoder::decode_json("namespace", src_ns, src) ||
            !JSONDecoder::decode_json("name", src_name, src) ||
            !JSONDecoder::decode_json("namespace", dst_ns, dst) ||
            !JSONDecoder::decode_json("name", dst_name, dst)) {
          result_ = CatalogError::bad_request("Invalid table identifiers in RenameTableRequest");
          return;
        }
        result_ = svc->rename_table(
            this, caller, route_.prefix, src_ns, src_name, dst_ns, dst_name, "", y, &audit_);
        return;
      }

      case IcebergRoute::COMMIT_TRANSACTION: {
        JSONParser jp;
        if (req_body_.empty() ||
            !jp.parse(req_body_.c_str(), static_cast<int>(req_body_.size()))) {
          result_ = CatalogError::bad_request("Invalid CommitTransactionRequest JSON");
          return;
        }
        JSONObj* changes = jp.find_obj("table-changes");
        if (!changes || !changes->is_array()) {
          result_ = CatalogError::bad_request("CommitTransactionRequest missing 'table-changes' array");
          return;
        }
        std::vector<MultiTableCommitItem> items;
        auto iter = changes->find_first();
        for (; !iter.end(); ++iter) {
          JSONObj* ch = *iter;
          JSONObj* ident = ch->find_obj("identifier");
          if (!ident) {
            result_ = CatalogError::bad_request("table-changes entry missing 'identifier'");
            return;
          }
          MultiTableCommitItem item;
          if (!JSONDecoder::decode_json("namespace", item.ns_levels, ident) ||
              !JSONDecoder::decode_json("name", item.table_name, ident)) {
            result_ = CatalogError::bad_request("Invalid identifier in table-changes entry");
            return;
          }
          JSONObj* reqs = ch->find_obj("requirements");
          JSONObj* upds = ch->find_obj("updates");
          std::string reqs_raw = reqs ? reqs->get_data() : "[]";
          std::string upds_raw = upds ? upds->get_data() : "[]";
          item.commit_req_json = fmt::format(
              "{{\"requirements\":{},\"updates\":{}}}", reqs_raw, upds_raw);
          items.push_back(std::move(item));
        }
        result_ = svc->commit_transaction(this, caller, route_.prefix, items, y, &audit_);
        return;
      }

      case IcebergRoute::GET_TABLE_CREDENTIALS: {
        VendedCredentials vc;
        std::string location;
        result_ = svc->get_table_credentials(
            this, caller, route_.prefix, route_.ns_levels, route_.table_name,
            y, vc, location, &audit_);
        if (result_.ok()) {
          resp_body_ = fmt::format(
              "{{\"storage-credentials\":[{{\"prefix\":{},\"config\":{{{}}}}}]}}",
              json_quote(location),
              format_vended_config_fields(vc, svc->region(), endpoint));
        }
        return;
      }

      case IcebergRoute::REPORT_METRICS: {
        ldpp_dout(this, 15) << "iceberg: metrics report for "
                            << format_condition_namespace(route_.ns_levels)
                            << "." << route_.table_name << dendl;
        result_ = CatalogError::success(204);
        return;
      }

      default:
        result_ = CatalogError::not_found("NotFoundException", "Unknown Iceberg REST endpoint");
        return;
    }
  }

  void send_response() override {
    s->err.http_ret = result_.http_status;
    if (!result_.ok()) {
      const std::string err_body = format_iceberg_error_json(result_);
      dump_errno(s, result_.http_status);
      end_header(s, this, "application/json", err_body.size(), true, true);
      dump_body(s, err_body);
      return;
    }

    dump_errno(s, result_.http_status);
    if (!resp_etag_.empty()) {
      dump_etag(s, resp_etag_, /*quoted=*/true);
    }
    if (result_.http_status == 204 || result_.http_status == 304 || resp_body_.empty()) {
      end_header(s, this, "application/json", 0, true, true);
      return;
    }
    end_header(s, this, "application/json", resp_body_.size(), true, true);
    dump_body(s, resp_body_);
  }

  void write_ops_log_entry(rgw_log_entry& entry) const override {
    if (!audit_.table_bucket.empty() || !audit_.table_name.empty()) {
      iceberg_audit_meta m;
      m.table_bucket_arn = audit_.table_bucket;
      m.ns = audit_.ns;
      m.table_name = audit_.table_name;
      m.table_uuid = audit_.table_uuid;
      m.commit_ts = audit_.commit_ts;
      entry.iceberg_meta = std::move(m);
    }
  }

  const char* name() const override { return "iceberg_rest_op"; }
  RGWOpType get_type() override { return route_.op_type; }
};

class RGWHandler_REST_Iceberg : public RGWHandler_REST {
  const rgw::auth::StrategyRegistry& auth_registry_;
  std::string body_;

  RGWOp* make_op() {
    auto segs = split_and_decode_uri_segments(s->info.request_uri);
    auto resolved = resolve_iceberg_route(s->op, segs, normalized_iceberg_prefix(s->cct));
    if (resolved.route == IcebergRoute::UNKNOWN) {
      return nullptr;
    }
    return new RGWIcebergOp(std::move(resolved), body_);
  }

  RGWOp* op_get() override { return make_op(); }
  RGWOp* op_put() override { return make_op(); }
  RGWOp* op_post() override { return make_op(); }
  RGWOp* op_delete() override { return make_op(); }
  RGWOp* op_head() override { return make_op(); }

public:
  explicit RGWHandler_REST_Iceberg(const rgw::auth::StrategyRegistry& auth_registry)
      : auth_registry_(auth_registry) {}

  int init(rgw::sal::Driver* driver, req_state* s, rgw::io::BasicClient* cio) override {
    s->dialect = "iceberg";
    s->prot_flags = RGW_REST_S3;
    s->info.args.set(s->info.request_params);
    s->info.args.parse(s);
    int r = RGWHandler_REST::allocate_formatter(s, RGWFormat::JSON, true);
    if (r < 0) return r;
    r = RGWHandler_REST::init(driver, s, cio);
    if (r < 0) return r;

    if (s->op == OP_POST || s->op == OP_PUT || s->content_length > 0) {
      const auto max_size = s->cct->_conf->rgw_max_put_param_size;
      auto [ret, bl] = rgw_rest_read_all_input(s, max_size, false);
      if (ret < 0) return ret;
      body_ = bl.to_str();
    }
    if (!s->info.args.exists("PayloadHash")) {
      const auto ph = rgw::auth::s3::calc_v4_payload_hash(body_);
      s->info.args.append("PayloadHash", ph);
    }
    return 0;
  }

  int authorize(const DoutPrefixProvider* dpp, optional_yield y) override {
    const std::string service = rgw::auth::s3::extract_v4_service(s->info);
    if (!service.empty() && !is_signing_service_allowed(s->cct, service)) {
      ldpp_dout(dpp, 4) << "iceberg: rejecting disallowed SigV4 signing service '"
                        << service << "'" << dendl;
      return -EACCES;
    }
    return RGW_Auth_S3::authorize(dpp, driver, auth_registry_, s, y);
  }

  int postauth_init(optional_yield /*y*/) override { return 0; }
};

} // anonymous namespace

bool is_iceberg_rest_request(const req_state* s, std::string_view uri) {
  if (!s || !s->cct || !s->cct->_conf.get_val<bool>("rgw_iceberg_enabled")) {
    return false;
  }
  const std::string root = "/" + normalized_iceberg_prefix(s->cct) + "/v1";
  return uri == root || uri.starts_with(root + "/");
}

} // namespace rgw::iceberg

RGWHandler_REST* RGWRESTMgr_Iceberg::get_handler(
    rgw::sal::Driver* /*driver*/,
    req_state* /*s*/,
    const rgw::auth::StrategyRegistry& auth_registry,
    const std::string& /*frontend_prefix*/) {
  return new rgw::iceberg::RGWHandler_REST_Iceberg(auth_registry);
}
