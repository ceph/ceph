// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RGW_CLOUD_TIER_H
#define CEPH_RGW_CLOUD_TIER_H

#include "include/function2.hpp"
#include "rgw_common.h"
#include "rgw_rest_conn.h"

#include <cstdint>
#include <map>
#include <optional>
#include <string>

struct RGWZoneGroupTierS3Glacier;

namespace rgw::cloud_tier {

// The selected remote identity owns its strings; the connection is borrowed.
struct object_source final {
  RGWRESTConn& connection;
  rgw_obj object;
};

// All outputs and the optional streaming consumer are borrowed for this call.
struct object_response final {
  std::map<std::string, std::string>& headers;
  ceph::real_time *mtime;
  std::string& etag;
  std::uint64_t& accounted_size;
  std::map<std::string, bufferlist>& attrs;
  RGWHTTPStreamRWRequest::ReceiveCB *consumer = nullptr;
};

std::string target_object_name(const rgw_bucket& bucket, const rgw_obj_key& key,
                               bool current, bool target_by_bucket, bool retain_current_version);

// Preserve unrelated attrs; reject a malformed or overflowing Content-Length.
int read_headers(const std::map<std::string, std::string>& headers, std::string& etag,
                  std::uint64_t& accounted_size, std::map<std::string, bufferlist>& attrs);

bool restore_in_progress(const std::map<std::string, std::string>& headers);

int read_object(const DoutPrefixProvider *dpp, const object_source& source,
                 bool head, object_response response, optional_yield y);

int restore_object(const DoutPrefixProvider *dpp, const object_source& source,
                    std::optional<std::uint64_t> days, RGWZoneGroupTierS3Glacier& params,
                    bool& in_progress, object_response response, optional_yield y);

} // namespace rgw::cloud_tier

// Shared transport primitives. The retry callback is synchronous and borrowed.
int retry_on_transient_error(optional_yield y, const DoutPrefixProvider *dpp, CephContext *cct,
                             const char *op_name, fu2::function_view<int()> operation);

int cloud_tier_restore(const DoutPrefixProvider *dpp, RGWRESTConn& connection,
                       const rgw_obj& object, std::optional<std::uint64_t> days,
                       RGWZoneGroupTierS3Glacier& params, optional_yield y);

#endif
