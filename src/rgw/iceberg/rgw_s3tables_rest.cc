// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_s3tables_rest.h"
#include "rgw_iceberg_catalog.h"

#include <charconv>
#include <cstdio>
#include <sstream>

#include <fmt/format.h>

#include "common/Formatter.h"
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

int hex_val(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

std::string percent_decode_segment(std::string_view seg) {
  std::string out;
  out.reserve(seg.size());
  for (size_t i = 0; i < seg.size(); ++i) {
    if (seg[i] == '%' && i + 2 < seg.size()) {
      int hi = hex_val(seg[i + 1]);
      int lo = hex_val(seg[i + 2]);
      if (hi >= 0 && lo >= 0) {
        out.push_back(static_cast<char>((hi << 4) | lo));
        i += 2;
        continue;
      }
    }
    out.push_back(seg[i]);
  }
  return out;
}

std::string format_s3tables_error_json(std::string_view msg) {
  return fmt::format("{{\"message\":{}}}", json_quote(msg));
}

// Parse a JSON body into JSONParser (returns false on error).
bool parse_json_body(const std::string& body, JSONParser& jp) {
  if (body.empty()) return false;
  return jp.parse(body.c_str(), static_cast<int>(body.size()));
}

// Extract raw sub-JSON string for a top-level field (e.g. `metadata` in CreateTable).
std::string extract_raw_json_field(const std::string& body, const char* field_name) {
  JSONParser jp;
  if (!parse_json_body(body, jp)) return {};
  JSONObj* obj = jp.find_obj(field_name);
  if (!obj) return {};
  return obj->get_data();
}

} // anonymous namespace

std::vector<std::string> split_and_decode_uri_segments(std::string_view raw_uri) {
  if (auto q = raw_uri.find('?'); q != std::string_view::npos) {
    raw_uri = raw_uri.substr(0, q);
  }
  std::vector<std::string> segs;
  size_t pos = 0;
  while (pos < raw_uri.size()) {
    while (pos < raw_uri.size() && raw_uri[pos] == '/') ++pos;
    if (pos >= raw_uri.size()) break;
    size_t next = raw_uri.find('/', pos);
    if (next == std::string_view::npos) {
      segs.push_back(percent_decode_segment(raw_uri.substr(pos)));
      break;
    }
    segs.push_back(percent_decode_segment(raw_uri.substr(pos, next - pos)));
    pos = next + 1;
  }
  return segs;
}

std::string json_quote(std::string_view s) {
  std::string out;
  out.reserve(s.size() + 2);
  out.push_back('"');
  for (unsigned char c : s) {
    switch (c) {
      case '"':  out.append("\\\""); break;
      case '\\': out.append("\\\\"); break;
      case '\b': out.append("\\b"); break;
      case '\f': out.append("\\f"); break;
      case '\n': out.append("\\n"); break;
      case '\r': out.append("\\r"); break;
      case '\t': out.append("\\t"); break;
      default:
        if (c < 0x20) {
          char buf[8];
          std::snprintf(buf, sizeof(buf), "\\u%04x", static_cast<unsigned>(c));
          out.append(buf);
        } else {
          out.push_back(static_cast<char>(c));
        }
        break;
    }
  }
  out.push_back('"');
  return out;
}

std::string url_encode_component(std::string_view s) {
  static constexpr char hex[] = "0123456789ABCDEF";
  std::string out;
  out.reserve(s.size() * 2);
  for (unsigned char c : s) {
    if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
        (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '~') {
      out.push_back(static_cast<char>(c));
    } else {
      out.push_back('%');
      out.push_back(hex[(c >> 4) & 0xF]);
      out.push_back(hex[c & 0xF]);
    }
  }
  return out;
}

std::vector<std::string> decode_iceberg_namespace_segment(std::string_view decoded_seg) {
  if (decoded_seg.empty()) return {};
  return decode_namespace_key_part(decoded_seg);
}

bool is_s3tables_control_plane_request(const req_state* s, std::string_view uri) {
  if (!s || !s->cct || !s->cct->_conf.get_val<bool>("rgw_iceberg_enabled")) {
    return false;
  }
  const std::string service = rgw::auth::s3::extract_v4_service(s->info);
  if (service != "s3tables") {
    return false;
  }
  if (auto q = uri.find('?'); q != std::string_view::npos) {
    uri = uri.substr(0, q);
  }
  // Do not intercept Iceberg REST routes signed with s3tables
  std::string prefix = s->cct->_conf.get_val<std::string>("rgw_iceberg_prefix");
  while (!prefix.empty() && prefix.front() == '/') prefix.erase(prefix.begin());
  while (!prefix.empty() && prefix.back() == '/') prefix.pop_back();
  const std::string iceberg_root = "/" + prefix + "/v1";
  if (uri == iceberg_root || uri.starts_with(iceberg_root + "/")) {
    return false;
  }
  return uri == "/buckets" || uri.starts_with("/buckets/") ||
         uri.starts_with("/namespaces/") ||
         uri.starts_with("/tables/") ||
         uri == "/get-table";
}

namespace {

enum class S3TablesRoute {
  UNKNOWN,
  CREATE_TABLE_BUCKET,
  LIST_TABLE_BUCKETS,
  GET_TABLE_BUCKET,
  DELETE_TABLE_BUCKET,
  PUT_TABLE_BUCKET_POLICY,
  GET_TABLE_BUCKET_POLICY,
  DELETE_TABLE_BUCKET_POLICY,
  CREATE_NAMESPACE,
  LIST_NAMESPACES,
  GET_NAMESPACE,
  DELETE_NAMESPACE,
  CREATE_TABLE,
  LIST_TABLES,
  GET_TABLE,
  GET_TABLE_QUERY,
  GET_TABLE_METADATA_LOCATION,
  UPDATE_TABLE_METADATA_LOCATION,
  RENAME_TABLE,
  DELETE_TABLE,
  PUT_TABLE_POLICY,
  GET_TABLE_POLICY,
  DELETE_TABLE_POLICY,
};

struct ResolvedS3TablesRoute {
  S3TablesRoute route = S3TablesRoute::UNKNOWN;
  RGWOpType op_type = RGW_OP_UNKNOWN;
  std::string table_bucket_arn;
  std::vector<std::string> ns_levels;
  std::string table_name;
};

ResolvedS3TablesRoute resolve_s3tables_route(http_op method,
                                             const std::vector<std::string>& segs) {
  ResolvedS3TablesRoute r;
  if (segs.empty()) return r;

  if (segs[0] == "buckets") {
    if (segs.size() == 1) {
      if (method == OP_PUT) {
        r.route = S3TablesRoute::CREATE_TABLE_BUCKET;
        r.op_type = RGW_OP_S3TABLES_CREATE_TABLE_BUCKET;
      } else if (method == OP_GET) {
        r.route = S3TablesRoute::LIST_TABLE_BUCKETS;
        r.op_type = RGW_OP_S3TABLES_LIST_TABLE_BUCKETS;
      }
    } else if (segs.size() == 2) {
      r.table_bucket_arn = segs[1];
      if (method == OP_GET) {
        r.route = S3TablesRoute::GET_TABLE_BUCKET;
        r.op_type = RGW_OP_S3TABLES_GET_TABLE_BUCKET;
      } else if (method == OP_DELETE) {
        r.route = S3TablesRoute::DELETE_TABLE_BUCKET;
        r.op_type = RGW_OP_S3TABLES_DELETE_TABLE_BUCKET;
      }
    } else if (segs.size() == 3 && segs[2] == "policy") {
      r.table_bucket_arn = segs[1];
      if (method == OP_PUT) {
        r.route = S3TablesRoute::PUT_TABLE_BUCKET_POLICY;
        r.op_type = RGW_OP_S3TABLES_PUT_TABLE_BUCKET_POLICY;
      } else if (method == OP_GET) {
        r.route = S3TablesRoute::GET_TABLE_BUCKET_POLICY;
        r.op_type = RGW_OP_S3TABLES_GET_TABLE_BUCKET_POLICY;
      } else if (method == OP_DELETE) {
        r.route = S3TablesRoute::DELETE_TABLE_BUCKET_POLICY;
        r.op_type = RGW_OP_S3TABLES_DELETE_TABLE_BUCKET_POLICY;
      }
    }
    return r;
  }

  if (segs[0] == "namespaces") {
    if (segs.size() == 2) {
      r.table_bucket_arn = segs[1];
      if (method == OP_PUT) {
        r.route = S3TablesRoute::CREATE_NAMESPACE;
        r.op_type = RGW_OP_S3TABLES_CREATE_NAMESPACE;
      } else if (method == OP_GET) {
        r.route = S3TablesRoute::LIST_NAMESPACES;
        r.op_type = RGW_OP_S3TABLES_LIST_NAMESPACES;
      }
    } else if (segs.size() == 3) {
      r.table_bucket_arn = segs[1];
      r.ns_levels = decode_iceberg_namespace_segment(segs[2]);
      if (method == OP_GET) {
        r.route = S3TablesRoute::GET_NAMESPACE;
        r.op_type = RGW_OP_S3TABLES_GET_NAMESPACE;
      } else if (method == OP_DELETE) {
        r.route = S3TablesRoute::DELETE_NAMESPACE;
        r.op_type = RGW_OP_S3TABLES_DELETE_NAMESPACE;
      }
    }
    return r;
  }

  if (segs[0] == "get-table" && segs.size() == 1 && method == OP_GET) {
    r.route = S3TablesRoute::GET_TABLE_QUERY;
    r.op_type = RGW_OP_S3TABLES_GET_TABLE;
    return r;
  }

  if (segs[0] == "tables") {
    if (segs.size() == 2 && method == OP_GET) {
      r.table_bucket_arn = segs[1];
      r.route = S3TablesRoute::LIST_TABLES;
      r.op_type = RGW_OP_S3TABLES_LIST_TABLES;
    } else if (segs.size() == 3 && method == OP_PUT) {
      r.table_bucket_arn = segs[1];
      r.ns_levels = decode_iceberg_namespace_segment(segs[2]);
      r.route = S3TablesRoute::CREATE_TABLE;
      r.op_type = RGW_OP_S3TABLES_CREATE_TABLE;
    } else if (segs.size() == 4) {
      r.table_bucket_arn = segs[1];
      r.ns_levels = decode_iceberg_namespace_segment(segs[2]);
      r.table_name = segs[3];
      if (method == OP_GET) {
        r.route = S3TablesRoute::GET_TABLE;
        r.op_type = RGW_OP_S3TABLES_GET_TABLE;
      } else if (method == OP_DELETE) {
        r.route = S3TablesRoute::DELETE_TABLE;
        r.op_type = RGW_OP_S3TABLES_DELETE_TABLE;
      }
    } else if (segs.size() == 5) {
      r.table_bucket_arn = segs[1];
      r.ns_levels = decode_iceberg_namespace_segment(segs[2]);
      r.table_name = segs[3];
      if (segs[4] == "metadata-location") {
        if (method == OP_GET) {
          r.route = S3TablesRoute::GET_TABLE_METADATA_LOCATION;
          r.op_type = RGW_OP_S3TABLES_GET_TABLE_METADATA_LOCATION;
        } else if (method == OP_PUT) {
          r.route = S3TablesRoute::UPDATE_TABLE_METADATA_LOCATION;
          r.op_type = RGW_OP_S3TABLES_UPDATE_TABLE_METADATA_LOCATION;
        }
      } else if (segs[4] == "rename" && method == OP_PUT) {
        r.route = S3TablesRoute::RENAME_TABLE;
        r.op_type = RGW_OP_S3TABLES_RENAME_TABLE;
      } else if (segs[4] == "policy") {
        if (method == OP_PUT) {
          r.route = S3TablesRoute::PUT_TABLE_POLICY;
          r.op_type = RGW_OP_S3TABLES_PUT_TABLE_POLICY;
        } else if (method == OP_GET) {
          r.route = S3TablesRoute::GET_TABLE_POLICY;
          r.op_type = RGW_OP_S3TABLES_GET_TABLE_POLICY;
        } else if (method == OP_DELETE) {
          r.route = S3TablesRoute::DELETE_TABLE_POLICY;
          r.op_type = RGW_OP_S3TABLES_DELETE_TABLE_POLICY;
        }
      }
    }
    return r;
  }

  return r;
}

class RGWS3TablesOp : public RGWOp {
  ResolvedS3TablesRoute route_;
  std::string req_body_;
  CatalogError result_ = CatalogError::success();
  std::string resp_body_;
  AuditInfo audit_;

public:
  RGWS3TablesOp(ResolvedS3TablesRoute route, std::string body)
      : route_(std::move(route)), req_body_(std::move(body)) {}

  int verify_permission(optional_yield /*y*/) override {
    // Authorization is evaluated inside CatalogService against S3 Tables
    // identity, Table Bucket resource, and Table resource policies.
    return 0;
  }

  void execute(optional_yield y) override {
    CatalogService* svc = CatalogService::instance();
    if (!svc) {
      result_ = CatalogError::unavailable("S3 Tables catalog service is not enabled");
      return;
    }

    const CallerContext caller = CallerContext::from_req_state(s);
    if (caller.is_anonymous) {
      result_ = CatalogError::forbidden("Authentication is required for S3 Tables API");
      return;
    }

    switch (route_.route) {
      case S3TablesRoute::CREATE_TABLE_BUCKET: {
        JSONParser jp;
        std::string name;
        if (!parse_json_body(req_body_, jp) || !JSONDecoder::decode_json("name", name, &jp)) {
          result_ = CatalogError::bad_request("Missing required field 'name'");
          return;
        }
        TableBucketRecord rec;
        result_ = svc->create_table_bucket(this, caller, name, y, rec);
        if (result_.ok()) {
          audit_.table_bucket = rec.name;
          resp_body_ = fmt::format("{{\"arn\":{}}}", json_quote(rec.arn));
        }
        return;
      }

      case S3TablesRoute::GET_TABLE_BUCKET: {
        TableBucketRecord rec;
        result_ = svc->get_table_bucket(this, caller, route_.table_bucket_arn, y, rec);
        if (result_.ok()) {
          audit_.table_bucket = rec.name;
          resp_body_ = fmt::format(
              "{{\"arn\":{},\"name\":{},\"ownerAccountId\":{},\"createdAt\":{},"
              "\"tableBucketId\":{},\"type\":\"customer\"}}",
              json_quote(rec.arn), json_quote(rec.name), json_quote(rec.account_id),
              json_quote(format_iso8601_ms(rec.created_at_ms)),
              json_quote(rec.table_bucket_uuid));
        }
        return;
      }

      case S3TablesRoute::LIST_TABLE_BUCKETS: {
        std::string prefix = s->info.args.get("prefix");
        std::string cont = s->info.args.get("continuationToken");
        std::string type_filter = s->info.args.get("type");
        if (!type_filter.empty() && type_filter != "customer" && type_filter != "aws") {
          result_ = CatalogError::bad_request(
              "Invalid 'type' parameter; expected 'customer' or 'aws'");
          return;
        }
        uint32_t max_b = 100;
        if (std::string mb = s->info.args.get("maxBuckets"); !mb.empty()) {
          unsigned long v = 0;
          auto [p, ec] = std::from_chars(mb.data(), mb.data() + mb.size(), v);
          if (ec != std::errc{} || p != mb.data() + mb.size() || v == 0 || v > 1000) {
            result_ = CatalogError::bad_request("Invalid maxBuckets parameter");
            return;
          }
          max_b = static_cast<uint32_t>(v);
        }
        std::vector<TableBucketRecord> buckets;
        std::string next_tok;
        result_ = svc->list_table_buckets(this, caller, prefix, cont, max_b, y, buckets, next_tok);
        if (result_.ok()) {
          if (type_filter == "aws") {
            buckets.clear();
            next_tok.clear();
          }
          std::string out = "{\"tableBuckets\":[";
          for (size_t i = 0; i < buckets.size(); ++i) {
            if (i > 0) out.push_back(',');
            const auto& b = buckets[i];
            out.append(fmt::format(
                "{{\"arn\":{},\"name\":{},\"ownerAccountId\":{},\"createdAt\":{},"
                "\"tableBucketId\":{},\"type\":\"customer\"}}",
                json_quote(b.arn), json_quote(b.name), json_quote(b.account_id),
                json_quote(format_iso8601_ms(b.created_at_ms)),
                json_quote(b.table_bucket_uuid)));
          }
          out.push_back(']');
          if (!next_tok.empty()) {
            out.append(fmt::format(",\"continuationToken\":{}", json_quote(next_tok)));
          }
          out.push_back('}');
          resp_body_ = std::move(out);
        }
        return;
      }

      case S3TablesRoute::DELETE_TABLE_BUCKET: {
        result_ = svc->delete_table_bucket(this, caller, route_.table_bucket_arn, y);
        return;
      }

      case S3TablesRoute::GET_TABLE_BUCKET_POLICY: {
        std::string pjson;
        result_ = svc->get_table_bucket_policy(this, caller, route_.table_bucket_arn, y, pjson);
        if (result_.ok()) {
          resp_body_ = fmt::format("{{\"resourcePolicy\":{}}}", json_quote(pjson));
        }
        return;
      }

      case S3TablesRoute::PUT_TABLE_BUCKET_POLICY: {
        JSONParser jp;
        std::string pjson;
        if (!parse_json_body(req_body_, jp) ||
            !JSONDecoder::decode_json("resourcePolicy", pjson, &jp)) {
          result_ = CatalogError::bad_request("Missing required field 'resourcePolicy'");
          return;
        }
        result_ = svc->put_table_bucket_policy(this, caller, route_.table_bucket_arn, pjson, y);
        return;
      }

      case S3TablesRoute::DELETE_TABLE_BUCKET_POLICY: {
        result_ = svc->delete_table_bucket_policy(this, caller, route_.table_bucket_arn, y);
        return;
      }

      case S3TablesRoute::CREATE_NAMESPACE: {
        JSONParser jp;
        std::vector<std::string> ns;
        if (!parse_json_body(req_body_, jp) || !JSONDecoder::decode_json("namespace", ns, &jp)) {
          result_ = CatalogError::bad_request("Missing required field 'namespace'");
          return;
        }
        NamespaceRecord rec;
        result_ = svc->create_namespace(
            this, caller, route_.table_bucket_arn, ns, {}, y, rec, &audit_);
        if (result_.ok()) {
          std::string ns_arr = "[";
          for (size_t i = 0; i < rec.levels.size(); ++i) {
            if (i > 0) ns_arr.push_back(',');
            ns_arr.append(json_quote(rec.levels[i]));
          }
          ns_arr.push_back(']');
          resp_body_ = fmt::format("{{\"tableBucketARN\":{},\"namespace\":{}}}",
                                   json_quote(route_.table_bucket_arn), ns_arr);
        }
        return;
      }

      case S3TablesRoute::GET_NAMESPACE: {
        NamespaceRecord rec;
        result_ = svc->get_namespace(
            this, caller, route_.table_bucket_arn, route_.ns_levels, y, rec, &audit_);
        if (result_.ok()) {
          std::string ns_arr = "[";
          for (size_t i = 0; i < rec.levels.size(); ++i) {
            if (i > 0) ns_arr.push_back(',');
            ns_arr.append(json_quote(rec.levels[i]));
          }
          ns_arr.push_back(']');
          resp_body_ = fmt::format(
              "{{\"namespace\":{},\"createdAt\":{},\"createdBy\":{},\"ownerAccountId\":{},"
              "\"namespaceId\":{},\"tableBucketId\":{}}}",
              ns_arr, json_quote(format_iso8601_ms(rec.created_at_ms)),
              json_quote(rec.owner_account_id), json_quote(rec.owner_account_id),
              json_quote(rec.namespace_id), json_quote(rec.table_bucket_uuid));
        }
        return;
      }

      case S3TablesRoute::LIST_NAMESPACES: {
        std::string prefix = s->info.args.get("prefix");
        std::string cont = s->info.args.get("continuationToken");
        uint32_t max_ns = 100;
        if (std::string mn = s->info.args.get("maxNamespaces"); !mn.empty()) {
          unsigned long v = 0;
          auto [p, ec] = std::from_chars(mn.data(), mn.data() + mn.size(), v);
          if (ec != std::errc{} || p != mn.data() + mn.size() || v == 0 || v > 1000) {
            result_ = CatalogError::bad_request("Invalid maxNamespaces parameter");
            return;
          }
          max_ns = static_cast<uint32_t>(v);
        }
        std::vector<NamespaceRecord> nss;
        std::string next_tok;
        result_ = svc->list_namespaces(
            this, caller, route_.table_bucket_arn, {}, prefix, cont, max_ns, y, nss, next_tok, &audit_);
        if (result_.ok()) {
          std::string out = "{\"namespaces\":[";
          for (size_t i = 0; i < nss.size(); ++i) {
            if (i > 0) out.push_back(',');
            std::string ns_arr = "[";
            for (size_t j = 0; j < nss[i].levels.size(); ++j) {
              if (j > 0) ns_arr.push_back(',');
              ns_arr.append(json_quote(nss[i].levels[j]));
            }
            ns_arr.push_back(']');
            out.append(fmt::format(
                "{{\"namespace\":{},\"createdAt\":{},\"createdBy\":{},\"ownerAccountId\":{},"
                "\"namespaceId\":{},\"tableBucketId\":{}}}",
                ns_arr, json_quote(format_iso8601_ms(nss[i].created_at_ms)),
                json_quote(nss[i].owner_account_id), json_quote(nss[i].owner_account_id),
                json_quote(nss[i].namespace_id), json_quote(nss[i].table_bucket_uuid)));
          }
          out.push_back(']');
          if (!next_tok.empty()) {
            out.append(fmt::format(",\"continuationToken\":{}", json_quote(next_tok)));
          }
          out.push_back('}');
          resp_body_ = std::move(out);
        }
        return;
      }

      case S3TablesRoute::DELETE_NAMESPACE: {
        result_ = svc->delete_namespace(
            this, caller, route_.table_bucket_arn, route_.ns_levels, y, &audit_);
        return;
      }

      case S3TablesRoute::CREATE_TABLE: {
        JSONParser jp;
        std::string name;
        std::string format;
        if (!parse_json_body(req_body_, jp) ||
            !JSONDecoder::decode_json("name", name, &jp) ||
            !JSONDecoder::decode_json("format", format, &jp) ||
            format.empty()) {
          result_ = CatalogError::bad_request("Missing required field 'name' or 'format'");
          return;
        }
        std::string raw_meta = extract_raw_json_field(req_body_, "metadata");

        EntityRecord rec;
        result_ = svc->create_table_s3tables(
            this, caller, route_.table_bucket_arn, route_.ns_levels,
            name, format, raw_meta, y, rec, &audit_);
        if (result_.ok()) {
          resp_body_ = fmt::format(
              "{{\"tableARN\":{},\"versionToken\":{}}}",
              json_quote(rec.table_arn), json_quote(rec.version_token));
        }
        return;
      }

      case S3TablesRoute::GET_TABLE:
      case S3TablesRoute::GET_TABLE_QUERY: {
        EntityRecord ent;
        TableBucketRecord tb;
        std::vector<std::string> ns_lvls = route_.ns_levels;
        std::string tname = route_.table_name;
        if (route_.route == S3TablesRoute::GET_TABLE_QUERY) {
          std::string table_arn = s->info.args.get("tableArn");
          std::string tb_arn = s->info.args.get("tableBucketARN");
          std::string ns_q = s->info.args.get("namespace");
          std::string name_q = s->info.args.get("name");
          const bool has_arn = !table_arn.empty();
          const bool has_tuple = !tb_arn.empty() || !ns_q.empty() || !name_q.empty();
          if (has_arn && has_tuple) {
            result_ = CatalogError::bad_request(
                "Specify either 'tableArn' or ('tableBucketARN', 'namespace', 'name'), not both");
            return;
          }
          if (!has_arn && !has_tuple) {
            result_ = CatalogError::bad_request(
                "Missing required query parameter 'tableArn' or ('tableBucketARN', 'namespace', 'name')");
            return;
          }
          if (has_arn) {
            TableSummaryEntry entry;
            result_ = svc->get_table_by_arn(this, caller, table_arn, y, entry, tb, &audit_);
            if (result_.ok()) {
              ns_lvls = std::move(entry.ns_levels);
              tname = std::move(entry.name);
              ent = std::move(entry.entity);
            }
          } else {
            if (tb_arn.empty() || ns_q.empty() || name_q.empty()) {
              result_ = CatalogError::bad_request(
                  "All of 'tableBucketARN', 'namespace', and 'name' are required when 'tableArn' is not provided");
              return;
            }
            tname = std::move(name_q);
            ns_lvls = decode_iceberg_namespace_segment(ns_q);
            result_ = svc->get_table_record(this, caller, tb_arn, ns_lvls, tname, y, ent, tb, &audit_);
          }
        } else {
          result_ = svc->get_table_record(
              this, caller, route_.table_bucket_arn, ns_lvls, tname, y, ent, tb, &audit_);
        }
        if (result_.ok()) {
          std::string ns_arr = "[";
          for (size_t i = 0; i < ns_lvls.size(); ++i) {
            if (i > 0) ns_arr.push_back(',');
            ns_arr.append(json_quote(ns_lvls[i]));
          }
          ns_arr.push_back(']');
          std::string out = fmt::format(
              "{{\"name\":{},\"type\":\"customer\",\"tableARN\":{},\"namespace\":{},",
              json_quote(tname), json_quote(ent.table_arn), ns_arr);
          if (!ent.namespace_id.empty()) {
            out.append(fmt::format("\"namespaceId\":{},", json_quote(ent.namespace_id)));
          }
          out.append(fmt::format("\"versionToken\":{},", json_quote(ent.version_token)));
          if (!ent.metadata_location.empty()) {
            out.append(fmt::format("\"metadataLocation\":{},", json_quote(ent.metadata_location)));
          }
          out.append(fmt::format(
              "\"warehouseLocation\":{},\"createdAt\":{},\"createdBy\":{},"
              "\"modifiedAt\":{},\"modifiedBy\":{},\"ownerAccountId\":{},"
              "\"format\":{},\"tableBucketId\":{}}}",
              json_quote(ent.warehouse_location),
              json_quote(format_iso8601_ms(ent.created_at_ms)), json_quote(tb.account_id),
              json_quote(format_iso8601_ms(ent.updated_at_ms)), json_quote(tb.account_id),
              json_quote(tb.account_id), json_quote(ent.format),
              json_quote(tb.table_bucket_uuid)));
          resp_body_ = std::move(out);
        }
        return;
      }

      case S3TablesRoute::LIST_TABLES: {
        std::optional<std::vector<std::string>> ns_filter;
        if (std::string ns_q = s->info.args.get("namespace"); !ns_q.empty()) {
          ns_filter = decode_iceberg_namespace_segment(ns_q);
        }
        std::string prefix = s->info.args.get("prefix");
        std::string cont = s->info.args.get("continuationToken");
        uint32_t max_t = 100;
        if (std::string mt = s->info.args.get("maxTables"); !mt.empty()) {
          unsigned long v = 0;
          auto [p, ec] = std::from_chars(mt.data(), mt.data() + mt.size(), v);
          if (ec != std::errc{} || p != mt.data() + mt.size() || v == 0 || v > 1000) {
            result_ = CatalogError::bad_request("Invalid maxTables parameter");
            return;
          }
          max_t = static_cast<uint32_t>(v);
        }
        std::vector<TableSummaryEntry> tables;
        std::string next_tok;
        result_ = svc->list_tables(
            this, caller, route_.table_bucket_arn, ns_filter, prefix, cont, max_t, y,
            tables, next_tok, &audit_);
        if (result_.ok()) {
          std::string out = "{\"tables\":[";
          for (size_t i = 0; i < tables.size(); ++i) {
            if (i > 0) out.push_back(',');
            std::string ns_arr = "[";
            for (size_t j = 0; j < tables[i].ns_levels.size(); ++j) {
              if (j > 0) ns_arr.push_back(',');
              ns_arr.append(json_quote(tables[i].ns_levels[j]));
            }
            ns_arr.push_back(']');
            const auto& e = tables[i].entity;
            out.append(fmt::format(
                "{{\"namespace\":{},\"name\":{},\"type\":\"customer\",\"tableARN\":{},"
                "\"createdAt\":{},\"modifiedAt\":{}",
                ns_arr, json_quote(tables[i].name), json_quote(e.table_arn),
                json_quote(format_iso8601_ms(e.created_at_ms)),
                json_quote(format_iso8601_ms(e.updated_at_ms))));
            if (!e.namespace_id.empty()) {
              out.append(fmt::format(",\"namespaceId\":{}", json_quote(e.namespace_id)));
            }
            if (!e.table_bucket_uuid.empty()) {
              out.append(fmt::format(",\"tableBucketId\":{}", json_quote(e.table_bucket_uuid)));
            }
            out.push_back('}');
          }
          out.push_back(']');
          if (!next_tok.empty()) {
            out.append(fmt::format(",\"continuationToken\":{}", json_quote(next_tok)));
          }
          out.push_back('}');
          resp_body_ = std::move(out);
        }
        return;
      }

      case S3TablesRoute::GET_TABLE_METADATA_LOCATION: {
        EntityRecord ent;
        TableBucketRecord tb;
        result_ = svc->get_table_record(
            this, caller, route_.table_bucket_arn, route_.ns_levels, route_.table_name,
            y, ent, tb, &audit_);
        if (result_.ok()) {
          std::string out = fmt::format("{{\"versionToken\":{},", json_quote(ent.version_token));
          if (!ent.metadata_location.empty()) {
            out.append(fmt::format("\"metadataLocation\":{},", json_quote(ent.metadata_location)));
          }
          out.append(fmt::format("\"warehouseLocation\":{}}}", json_quote(ent.warehouse_location)));
          resp_body_ = std::move(out);
        }
        return;
      }

      case S3TablesRoute::UPDATE_TABLE_METADATA_LOCATION: {
        JSONParser jp;
        std::string ver_tok, meta_loc;
        if (!parse_json_body(req_body_, jp) ||
            !JSONDecoder::decode_json("versionToken", ver_tok, &jp) ||
            !JSONDecoder::decode_json("metadataLocation", meta_loc, &jp)) {
          result_ = CatalogError::bad_request("Missing required 'versionToken' or 'metadataLocation'");
          return;
        }
        EntityRecord updated;
        result_ = svc->update_table_metadata_location(
            this, caller, route_.table_bucket_arn, route_.ns_levels, route_.table_name,
            ver_tok, meta_loc, y, updated, &audit_);
        if (result_.ok()) {
          std::string ns_arr = "[";
          for (size_t i = 0; i < route_.ns_levels.size(); ++i) {
            if (i > 0) ns_arr.push_back(',');
            ns_arr.append(json_quote(route_.ns_levels[i]));
          }
          ns_arr.push_back(']');
          resp_body_ = fmt::format(
              "{{\"name\":{},\"tableARN\":{},\"namespace\":{},\"versionToken\":{},\"metadataLocation\":{}}}",
              json_quote(route_.table_name), json_quote(updated.table_arn), ns_arr,
              json_quote(updated.version_token), json_quote(updated.metadata_location));
        }
        return;
      }

      case S3TablesRoute::RENAME_TABLE: {
        JSONParser jp;
        if (!parse_json_body(req_body_, jp)) {
          result_ = CatalogError::bad_request("Invalid JSON body for RenameTable");
          return;
        }
        std::string new_ns_name, new_name, ver_tok;
        (void)JSONDecoder::decode_json("newNamespaceName", new_ns_name, &jp);
        (void)JSONDecoder::decode_json("newName", new_name, &jp);
        (void)JSONDecoder::decode_json("versionToken", ver_tok, &jp);
        if (new_ns_name.empty() && new_name.empty()) {
          result_ = CatalogError::bad_request(
              "RenameTable requires at least one of 'newNamespaceName' or 'newName'");
          return;
        }
        std::vector<std::string> dst_ns =
            new_ns_name.empty() ? route_.ns_levels : decode_iceberg_namespace_segment(new_ns_name);
        std::string dst_name = new_name.empty() ? route_.table_name : new_name;
        result_ = svc->rename_table(
            this, caller, route_.table_bucket_arn,
            route_.ns_levels, route_.table_name, dst_ns, dst_name, ver_tok, y, &audit_);
        return;
      }

      case S3TablesRoute::DELETE_TABLE: {
        std::string ver_tok = s->info.args.get("versionToken");
        result_ = svc->drop_table(
            this, caller, route_.table_bucket_arn, route_.ns_levels, route_.table_name,
            /*purge_requested=*/false, ver_tok, y, &audit_);
        return;
      }

      case S3TablesRoute::GET_TABLE_POLICY: {
        std::string pjson;
        result_ = svc->get_table_policy(
            this, caller, route_.table_bucket_arn, route_.ns_levels, route_.table_name,
            y, pjson, &audit_);
        if (result_.ok()) {
          resp_body_ = fmt::format("{{\"resourcePolicy\":{}}}", json_quote(pjson));
        }
        return;
      }

      case S3TablesRoute::PUT_TABLE_POLICY: {
        JSONParser jp;
        std::string pjson;
        if (!parse_json_body(req_body_, jp) ||
            !JSONDecoder::decode_json("resourcePolicy", pjson, &jp)) {
          result_ = CatalogError::bad_request("Missing required field 'resourcePolicy'");
          return;
        }
        result_ = svc->put_table_policy(
            this, caller, route_.table_bucket_arn, route_.ns_levels, route_.table_name,
            pjson, y, &audit_);
        return;
      }

      case S3TablesRoute::DELETE_TABLE_POLICY: {
        result_ = svc->delete_table_policy(
            this, caller, route_.table_bucket_arn, route_.ns_levels, route_.table_name,
            y, &audit_);
        return;
      }

      default:
        result_ = CatalogError::not_found("NotFoundException", "Unknown S3 Tables route");
        return;
    }
  }

  void send_response() override {
    s->err.http_ret = result_.http_status;
    if (!result_.ok()) {
      const std::string err_body = format_s3tables_error_json(result_.message);
      dump_errno(s, result_.http_status);
      if (!result_.s3tables_code.empty()) {
        dump_header(s, "x-amzn-errortype", result_.s3tables_code);
      }
      end_header(s, this, "application/json", err_body.size(), true, true);
      dump_body(s, err_body);
      return;
    }

    dump_errno(s, result_.http_status);
    if (result_.http_status == 204 || resp_body_.empty()) {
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

  const char* name() const override { return "s3tables_op"; }
  RGWOpType get_type() override { return route_.op_type; }
};

class RGWHandler_REST_S3Tables : public RGWHandler_REST {
  const rgw::auth::StrategyRegistry& auth_registry_;
  std::string body_;

  RGWOp* make_op() {
    auto segs = split_and_decode_uri_segments(s->info.request_uri);
    auto resolved = resolve_s3tables_route(s->op, segs);
    if (resolved.route == S3TablesRoute::UNKNOWN) {
      return nullptr;
    }
    return new RGWS3TablesOp(std::move(resolved), body_);
  }

  RGWOp* op_get() override { return make_op(); }
  RGWOp* op_put() override { return make_op(); }
  RGWOp* op_post() override { return make_op(); }
  RGWOp* op_delete() override { return make_op(); }
  RGWOp* op_head() override { return make_op(); }

public:
  explicit RGWHandler_REST_S3Tables(const rgw::auth::StrategyRegistry& auth_registry)
      : auth_registry_(auth_registry) {}

  int init(rgw::sal::Driver* driver, req_state* s, rgw::io::BasicClient* cio) override {
    s->dialect = "s3tables";
    s->prot_flags = RGW_REST_S3;
    s->info.args.set(s->info.request_params);
    s->info.args.parse(s);
    int r = RGWHandler_REST::allocate_formatter(s, RGWFormat::JSON, true);
    if (r < 0) {
      return r;
    }
    r = RGWHandler_REST::init(driver, s, cio);
    if (r < 0) {
      return r;
    }

    // Buffer JSON body so non-S3 SigV4 verifies PayloadHash before op execution.
    if (s->op == OP_PUT || s->op == OP_POST || s->content_length > 0) {
      const auto max_size = s->cct->_conf->rgw_max_put_param_size;
      auto [ret, bl] = rgw_rest_read_all_input(s, max_size, false);
      if (ret < 0) {
        return ret;
      }
      body_ = bl.to_str();
    }
    if (!s->info.args.exists("PayloadHash")) {
      const auto ph = rgw::auth::s3::calc_v4_payload_hash(body_);
      s->info.args.append("PayloadHash", ph);
    }
    return 0;
  }

  int authorize(const DoutPrefixProvider* dpp, optional_yield y) override {
    return RGW_Auth_S3::authorize(dpp, driver, auth_registry_, s, y);
  }

  int postauth_init(optional_yield /*y*/) override { return 0; }
};

} // anonymous namespace

} // namespace rgw::iceberg

RGWHandler_REST* RGWRESTMgr_S3Tables::get_handler(
    rgw::sal::Driver* /*driver*/,
    req_state* /*s*/,
    const rgw::auth::StrategyRegistry& auth_registry,
    const std::string& /*frontend_prefix*/) {
  return new rgw::iceberg::RGWHandler_REST_S3Tables(auth_registry);
}
