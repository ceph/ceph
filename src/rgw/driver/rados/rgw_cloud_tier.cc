// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_cloud_tier.h"
#include "rgw_string.h"
#include "rgw_zone.h"

#include <boost/algorithm/string/case_conv.hpp>

#include <algorithm>
#include <charconv>
#include <cerrno>
#include <iterator>
#include <string_view>
#include <system_error>
#include <utility>

#define dout_subsys ceph_subsys_rgw

namespace rgw::cloud_tier {

std::string target_object_name(const rgw_bucket& bucket, const rgw_obj_key& key,
                               const bool current, const bool target_by_bucket,
                               const bool retain_current_version)
{
  std::string result;
  const bool encode_version = (!current || retain_current_version) && key.need_to_encode_instance();
  result.reserve((target_by_bucket ? 0 : bucket.name.size() + 1) + key.name.size() +
                 (encode_version ? key.instance.size() + 1 : 0));
  if (!target_by_bucket) {
    result.append(bucket.name);
    result.push_back('/');
  }
  result.append(key.name);
  if (encode_version) {
    result.push_back('-');
    result.append(key.instance);
  }
  return result;
}

int read_headers(const std::map<std::string, std::string>& headers, std::string& etag,
                  std::uint64_t& accounted_size, std::map<std::string, bufferlist>& attrs)
{
  // Fixed bindings need no allocation, initialization guard, or shared mutation.
  using header_mapping = std::pair<std::string_view, std::string_view>;
  static constexpr header_mapping generic_attrs[] {
    {"CONTENT_TYPE", RGW_ATTR_CONTENT_TYPE},
    {"HTTP_CONTENT_LANGUAGE", RGW_ATTR_CONTENT_LANG},
    {"HTTP_EXPIRES", RGW_ATTR_EXPIRES},
    {"HTTP_CACHE_CONTROL", RGW_ATTR_CACHE_CONTROL},
    {"HTTP_CONTENT_DISPOSITION", RGW_ATTR_CONTENT_DISP},
    {"HTTP_CONTENT_ENCODING", RGW_ATTR_CONTENT_ENC},
    {"HTTP_X_ROBOTS_TAG", RGW_ATTR_X_ROBOTS_TAG},
    {"ETAG", RGW_ATTR_ETAG}
  };

  if (const auto length = headers.find("CONTENT_LENGTH"); length != headers.end()) {
    const auto& text = length->second;
    std::uint64_t size = 0;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), size);
    if (result.ec != std::errc {} || result.ptr != text.data() + text.size()) {
      return -EIO;
    }
    accounted_size = size;
  }

  for (const auto& [name, value] : headers) {
    const auto attribute = std::ranges::find(
      generic_attrs, std::string_view {name}, &header_mapping::first);
    if (attribute != std::end(generic_attrs)) {
      bufferlist encoded;
      encoded.append(value);
      attrs.insert_or_assign(std::string {attribute->second}, std::move(encoded));
      continue;
    }

    auto normalized = boost::algorithm::to_lower_copy(name);
    std::ranges::replace(normalized, '_', '-');
    if (normalized == "x-amz-meta-rgwx-versioned-epoch") {
      bufferlist encoded;
      encoded.append(value);
      attrs.insert_or_assign(std::move(normalized), std::move(encoded));
    }
  }

  etag = rgw_string_unquote(etag);
  if (const auto found = attrs.find(RGW_ATTR_ETAG); found != attrs.end()) {
    bufferlist encoded;
    encoded.append(rgw_string_unquote(found->second.to_str()));
    found->second = std::move(encoded);
  }
  return 0;
}

bool restore_in_progress(const std::map<std::string, std::string>& headers)
{
  for (const auto name : {"X_AMZ_RESTORE", "x_amz_restore"}) {
    const auto found = headers.find(name);
    if (found != headers.end() && !found->second.empty()) {
      return found->second.find("ongoing-request=\"true\"") != std::string::npos;
    }
  }
  return false;
}

int read_object(const DoutPrefixProvider *dpp, const object_source& source,
                 const bool head, object_response response, const optional_yield y)
{
  RGWRESTConn::get_obj_params params;
  params.get_op = !head;
  params.cb = response.consumer;

  constexpr unsigned endpoint_attempts = 20;
  for (unsigned attempt = 0; attempt < endpoint_attempts; ++attempt) {
    RGWRESTStreamRWRequest *request = nullptr;
    auto ret = source.connection.get_obj(dpp, source.object, params, true, &request);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: cloud object request failed for " << source.object
                        << ": " << ret << dendl;
      return ret;
    }

    ret = source.connection.complete_request(
      dpp, request, &response.etag, response.mtime, nullptr, nullptr, &response.headers, y);
    if (ret == -EIO && attempt + 1 < endpoint_attempts) {
      ldpp_dout(dpp, 20) << "Retrying cloud object read for " << source.object
                         << ", attempt=" << attempt + 1 << dendl;
      continue;
    }
    if (ret < 0) {
      return ret;
    }
    return read_headers(response.headers, response.etag, response.accounted_size, response.attrs);
  }
  return -EIO;
}

int restore_object(const DoutPrefixProvider *dpp, const object_source& source,
                    const std::optional<std::uint64_t> days,
                    RGWZoneGroupTierS3Glacier& params, bool& in_progress,
                    object_response response, const optional_yield y)
{
  auto ret = retry_on_transient_error(y, dpp, dpp->get_cct(), __func__, [&] {
    if (!in_progress) {
      const auto ret = cloud_tier_restore(dpp, source.connection, source.object, days, params, y);
      if (ret < 0) {
        return ret;
      }
      in_progress = true;
    }

    auto metadata = response;
    metadata.mtime = nullptr;
    metadata.consumer = nullptr;
    constexpr unsigned head_attempts = 3;
    for (unsigned attempt = 0; attempt < head_attempts; ++attempt) {
      const auto ret = read_object(dpp, source, true, metadata, y);
      if (ret < 0) {
        return ret;
      }
      in_progress = restore_in_progress(response.headers);
      if (!in_progress) {
        break;
      }
    }
    return 0;
  });
  if (ret < 0 || in_progress) {
    return ret;
  }

  return retry_on_transient_error(y, dpp, dpp->get_cct(), __func__, [&] {
    return read_object(dpp, source, false, response, y);
  });
}

} // namespace rgw::cloud_tier
