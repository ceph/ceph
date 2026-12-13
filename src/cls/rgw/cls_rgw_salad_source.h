// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#pragma once

#include "cls/rgw/cls_rgw_types.h"

#include <algorithm>
#include <cerrno>
#include <iterator>
#include <vector>

namespace cls::rgw::salad {

inline rgw_cls_salad_source_exact_change exact_change_for(
  const rgw_bucket_dir_entry& entry, const rgw_cls_salad_source_exact_action action)
{
  return {
    .key = entry.key, .head_version = entry.ver, .locator = entry.locator,
    .exists = entry.exists, .meta = entry.meta, .flags = entry.flags,
    .versioned_epoch = entry.versioned_epoch, .action = action
  };
}

inline int record_exact_change(std::vector<rgw_cls_salad_source_exact_change>& changes,
                              const rgw_bucket_dir_entry& entry,
                              const rgw_cls_salad_source_exact_action action)
{
  const auto same_exact = std::ranges::find_if(changes, [&entry](const auto& change) {
    return change.key == entry.key && change.versioned_epoch == entry.versioned_epoch;
  });
  if (std::end(changes) != same_exact) {
    *same_exact = exact_change_for(entry, action);
    return 0;
  }

  if (rgw_cls_salad_source_exact_action::upsert == action) {
    const auto provisional = std::ranges::find_if(changes, [&entry](const auto& change) {
      return rgw_cls_salad_source_exact_action::upsert == change.action && change.key == entry.key;
    });
    if (std::end(changes) != provisional) {
      *provisional = exact_change_for(entry, action);
      return 0;
    }
  }

  if (rgw_cls_salad_outbox_entry::maximum_exact_changes <= std::size(changes)) {
    return -E2BIG;
  }

  changes.push_back(exact_change_for(entry, action));
  return 0;
}

} // namespace cls::rgw::salad
