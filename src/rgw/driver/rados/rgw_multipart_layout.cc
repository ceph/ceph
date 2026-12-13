// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_multipart.h"

#include "rgw_multipart_layout.h"
#include "rgw_rados.h"

#include <cerrno>

namespace rgw::multipart {

int capture_completed_layout(const DoutPrefixProvider& dpp, RGWRados& rados,
                               RGWBucketInfo& bucket, RGWObjectCtx& context,
                               std::map<std::string, buffer::list>& attrs, optional_yield y)
{
  const auto existing = read_layout(attrs);
  if (!existing) {
    return existing.error();
  }
  if (attrs.contains(RGW_ATTR_APPEND_PART_NUM)) {
    return 0;
  }
  const auto encoded = attrs.find(RGW_ATTR_MANIFEST);
  if (std::end(attrs) == encoded) {
    return 0;
  }
  try
   {
    RGWObjManifest manifest;
    auto input = encoded->second.cbegin();
    decode(manifest, input);
    if (!input.end()) {
      return -EIO;
    }
    if (*existing) {
      return check_layout(**existing, attrs, manifest.get_obj_size());
    }
    const auto end = manifest.obj_end(&dpp);
    if (0 == end.get_cur_part_id()) {
      return 0;
    }
    if (attrs.contains(RGW_ATTR_CRYPT_MODE) || attrs.contains(RGW_ATTR_COMPRESSION)) {
      return -ENOTSUP;
    }
    completed_layout layout;
    auto previous = 0;
    const auto& rules = manifest.get_rules();
    const bool empty_final = !rules.empty() &&
      rules.rbegin()->first == manifest.get_obj_size() &&
      0 == rules.rbegin()->second.part_size &&
      0 < rules.rbegin()->second.start_part_num;
    for (auto position = manifest.obj_begin(&dpp); position != end || empty_final; ++position) {
      const bool at_end = position == end;
      const auto number = position.get_cur_part_id();
      if (number == previous) {
        if (at_end) {
          return -EIO;
        }
        continue;
      }
      if (number < 1 || 10000 < number || 10000 == layout.parts.size()) {
        return -EIO;
      }
      RGWObjState *part = nullptr;
      RGWObjManifest *part_manifest = nullptr;
      int ret = 0;
      if (at_end) {
        // A zero-byte final part has a native rule and head, but no stripe.
        const auto head = position.get_location().get_head_obj();
        if (!head) {
          return -EIO;
        }
        ret = rados.get_obj_state(&dpp, &context, bucket, *head,
                                  &part, &part_manifest, false, y);
        if (0 <= ret && part && 0 != part->accounted_size) {
          return -EIO;
        }
      }
      if (!at_end) {
        ret = RGWRados::get_part_obj_state(
          &dpp, y, &rados, bucket, &context, &manifest, number, nullptr, false,
          &part, &part_manifest);
      }
      if (ret < 0) {
        return ret;
      }
      if (!part || !part->exists) {
        return -EIO;
      }
      auto& saved = layout.parts.emplace_back();
      saved.number = number;
      saved.size = part->accounted_size;
      if (const auto checksum = part->attrset.find(RGW_ATTR_CKSUM);
          std::end(part->attrset) != checksum) {
        auto value = checksum->second.cbegin();
        saved.checksum.emplace();
        decode(*saved.checksum, value);
        if (!value.end()) {
          return -EIO;
        }
        if (rgw::cksum::Type::none == saved.checksum->type) {
          saved.checksum.reset();
        }
      }
      previous = number;
      if (at_end) {
        break;
      }
    }
    if (const int ret = check_layout(layout, attrs, manifest.get_obj_size()); ret < 0) {
      return ret;
    }
    buffer::list value;
    encode(layout, value);
    attrs.emplace(layout_attribute, std::move(value));
    return 0;
   }
  catch (const buffer::error&)
   {
    return -EIO;
   }
}

} // namespace rgw::multipart
