// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <string_view>
#include <vector>

#include "rgw_rest.h"

namespace rgw::iceberg {

// Split a raw URI path (before '?') into percent-decoded segments, preserving
// encoded slashes (%2F) inside individual path segments (such as S3 Tables ARNs).
std::vector<std::string> split_and_decode_uri_segments(std::string_view raw_uri);

// JSON-escape a UTF-8 string and wrap it in double quotes.
std::string json_quote(std::string_view s);

// URL-encode a string per RFC 3986 (used for Iceberg overrides.prefix).
std::string url_encode_component(std::string_view s);

// Decode a single Iceberg namespace path segment (levels joined by 0x1F unit separator).
std::vector<std::string> decode_iceberg_namespace_segment(std::string_view decoded_seg);

// Returns true if the request targets the AWS S3 Tables Control Plane API.
bool is_s3tables_control_plane_request(const req_state* s, std::string_view uri);

} // namespace rgw::iceberg

// REST manager for AWS S3 Tables Control Plane API (/buckets, /namespaces, /tables, /get-table).
class RGWRESTMgr_S3Tables : public RGWRESTMgr {
  friend class RGWRESTMgr_S3;
public:
  RGWRESTMgr_S3Tables() = default;
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
                               req_state* s,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& frontend_prefix) override;
};
