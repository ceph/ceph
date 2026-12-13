// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp
#pragma once

#include <algorithm>
#include <charconv>
#include <string_view>

#include "rgw_common.h"

namespace rgw::get_part {

enum class UploadStatus {
  IN_PROGRESS,
  COMPLETED
};

inline const char* status_name(UploadStatus status)
{
  return status == UploadStatus::IN_PROGRESS ? "IN_PROGRESS" : "COMPLETED";
}

inline int validate_request(UploadStatus status, std::string_view storage_class,
                            std::string_view mode, bool customer_headers,
                            bool encryption_headers)
{
  if (customer_headers || mode.starts_with("SSE-C") ||
      (!mode.empty() && encryption_headers)) {
    return -EINVAL;
  }
  if (status == UploadStatus::COMPLETED &&
      (storage_class == "GLACIER" || storage_class == "DEEP_ARCHIVE" ||
       storage_class == "INTELLIGENT_TIERING")) {
    return -ERR_INVALID_OBJECT_STATE;
  }
  return 0;
}

// All offsets are inclusive and relative to the plaintext part.
inline int parse_range(std::string_view range, uint64_t size, off_t& start,
                       off_t& end)
{
  if (range.size() < 6 || strncasecmp(range.data(), "bytes=", 6) != 0 ||
      range.find(',') != range.npos) {
    return -EINVAL;
  }
  range.remove_prefix(6);
  const auto dash = range.find('-');
  if (dash == range.npos || range.size() == 1) {
    return -EINVAL;
  }
  auto parse = [](std::string_view text, uint64_t& value) {
    const auto last = text.data() + text.size();
    auto [ptr, ec] = std::from_chars(text.data(), last, value);
    return ec == std::errc{} && ptr == last;
  };
  const auto left = range.substr(0, dash);
  const auto right = range.substr(dash + 1);
  uint64_t first = 0, last = 0;
  if ((!left.empty() && !parse(left, first)) ||
      (!right.empty() && !parse(right, last))) {
    return -EINVAL;
  }
  if (!size || first >= size) {
    return -ERANGE;
  }
  if (left.empty()) {
    if (!last) {
      return -ERANGE;
    }
    start = size - std::min(size, last);
    end = size - 1;
  } else {
    if (!right.empty() && last < first) {
      return -ERANGE;
    }
    start = first;
    end = right.empty() ? size - 1 : std::min(size - 1, last);
  }
  return 0;
}

} // namespace rgw::get_part
