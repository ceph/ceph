// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Moein tavakoli <its.moein.tavakoli@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <set>
#include <string>
#include <string_view>
#include <vector>

// Names here are multipart-namespace object names, without the
// "_multipart_" index prefix (rgw_obj_key::name after parse_raw_oid).

namespace rgw::multipart_index {

// Upload ids are "2~..." or legacy "2/...". gen_rand_alphanumeric(), which
// names a part written again, cannot produce '~' or '/'. See
// MULTIPART_UPLOAD_ID_PREFIX in rgw_multi.h.
inline bool part_id_is_upload_id(std::string_view id)
{
  return id.starts_with("2~") || id.starts_with("2/");
}

// Part names that bucket check should report, and remove with --fix.
// A part is kept when "<key>.<id>.meta" is present, or when <id> is not an
// upload id and <key> still has some ".meta" (a part uploaded again).
// A leftover part whose id is an upload id is still reported when that
// upload has no ".meta", even if the same key has another live upload.
// Names that are not "<prefix>.<suffix>" are ignored. ".meta" names are
// never returned. Order follows the input.
inline std::vector<std::string> invalid_entries(
    const std::vector<std::string>& names)
{
  struct parsed {
    std::string_view prefix;
    std::string_view suffix;
    std::string_view key;
    std::string_view id;
    bool have_key_id = false;
    bool ok = false;
  };

  auto parse = [](std::string_view name, parsed& out) {
    const auto last = name.rfind('.');
    if (last == std::string_view::npos) {
      return false;
    }
    out.prefix = name.substr(0, last);
    out.suffix = name.substr(last + 1);
    out.have_key_id = false;
    if (!out.prefix.empty()) {
      const auto mid = out.prefix.rfind('.');
      if (mid != std::string_view::npos && mid > 0) {
        out.key = out.prefix.substr(0, mid);
        out.id = out.prefix.substr(mid + 1);
        out.have_key_id = !out.key.empty() && !out.id.empty();
      }
    }
    return true;
  };

  std::set<std::string> meta_prefixes;
  std::set<std::string> keys_with_meta;
  std::vector<parsed> entries;
  entries.reserve(names.size());

  for (const auto& name : names) {
    parsed entry;
    entry.ok = parse(name, entry);
    if (entry.ok && entry.suffix == "meta") {
      meta_prefixes.emplace(entry.prefix);
      if (entry.have_key_id) {
        keys_with_meta.emplace(entry.key);
      }
    }
    entries.push_back(entry);
  }

  std::vector<std::string> invalid;
  for (size_t i = 0; i < names.size(); ++i) {
    const parsed& entry = entries[i];
    if (!entry.ok || entry.suffix == "meta") {
      continue;
    }
    if (meta_prefixes.contains(std::string(entry.prefix))) {
      continue;
    }
    // Re-uploaded part: "<key>.<random>.<n>", kept while the key has a
    // live upload. An upload-id part with no matching ".meta" is not.
    if (entry.have_key_id && !part_id_is_upload_id(entry.id) &&
        keys_with_meta.contains(std::string(entry.key))) {
      continue;
    }
    invalid.push_back(names[i]);
  }
  return invalid;
}

} // namespace rgw::multipart_index
