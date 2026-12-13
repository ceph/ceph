// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "driver/rados/rgw_obj_manifest.h"
#include "driver/rados/rgw_object_layout.h"

#include "rgw_bucket.h"

#include <limits>
#include <string>
#include <charconv>
#include <iterator>

using namespace std;

namespace {

void append_decimal(std::string& output, const int value)
{
  // The buffer holds the sign and every decimal digit of an int, so this
  // conversion cannot exhaust it:
  char buffer[std::numeric_limits<int>::digits10 + 3];
  const auto converted = std::to_chars(
    std::begin(buffer), std::end(buffer), value);
  output.append(std::begin(buffer), converted.ptr);
}

void resolve_location(
  rgw_obj_select& selected,
  const RGWObjManifest& manifest,
  const int part,
  const int stripe,
  const std::uint64_t logical_offset,
  const std::string_view override_prefix)
{
  if (0 == part && logical_offset < manifest.get_max_head_size()) {
    selected = manifest.get_obj();
    selected.set_placement_rule(manifest.get_head_placement_rule());

    return;
  }

  rgw_obj object;
  auto& name = object.key.name;

  name = std::empty(override_prefix)
    ? manifest.get_prefix()
    : override_prefix;

  if (0 == part) {
    append_decimal(name, stripe);
    object.key.ns = RGW_OBJ_NS_SHADOW;
  }

  if (0 != part) {
    name += '.';
    append_decimal(name, part);

    if (0 != stripe) {
      name += '_';
      append_decimal(name, stripe);
    }

    object.key.ns = 0 == stripe
      ? RGW_OBJ_NS_MULTIPART
      : RGW_OBJ_NS_SHADOW;
  }

  object.bucket = std::empty(manifest.get_tail_placement().bucket.name)
    ? manifest.get_obj().bucket
    : manifest.get_tail_placement().bucket;
  object.key.set_instance(manifest.get_tail_instance());

  // Copy assignment reuses the selected object's strings across stripes:
  selected = object;
  selected.set_placement_rule(manifest.get_tail_placement().placement_rule);
}

} // namespace

rgw_obj_select rgw::object_layout::location(
  const RGWObjManifest& manifest,
  const int part,
  const int stripe,
  const std::uint64_t logical_offset,
  const std::string_view override_prefix)
{
  rgw_obj_select selected;
  resolve_location(selected, manifest, part, stripe, logical_offset, override_prefix);

  return selected;
}

void RGWObjManifest::obj_iterator::operator++()
{
  location_current = false;

  if (manifest->explicit_objs) {
    ++explicit_iter;

    if (explicit_iter == manifest->objs.end()) {
      ofs = manifest->obj_size;
      stripe_size = 0;
      return;
    }

    update_explicit_pos();

    return;
  }

  uint64_t obj_size = manifest->get_obj_size();
  uint64_t head_size = manifest->get_head_size();

  if (ofs == obj_size) {
    return;
  }

  if (manifest->rules.empty()) {
    return;
  }

  /* are we still pointing at the head? */
  if (ofs < head_size) {
    rule_iter = manifest->rules.begin();
    const RGWObjManifestRule *rule = &rule_iter->second;
    ofs = std::min(head_size, obj_size);
    stripe_ofs = ofs;
    cur_stripe = 1;
    stripe_size = std::min(obj_size - ofs, rule->stripe_max_size);
    if (rule->part_size > 0) {
      stripe_size = std::min(stripe_size, rule->part_size);
    }
    return;
  }

  const RGWObjManifestRule *rule = &rule_iter->second;

  stripe_ofs += rule->stripe_max_size;
  cur_stripe++;
  if (rule->part_size > 0) {
    /* multi part, multi stripes object */

    if (stripe_ofs >= part_ofs + rule->part_size) {
      /* moved to the next part */
      cur_stripe = 0;
      part_ofs += rule->part_size;
      stripe_ofs = part_ofs;

      bool last_rule = (next_rule_iter == manifest->rules.end());
      /* move to the next rule? */
      if (!last_rule && stripe_ofs >= next_rule_iter->second.start_ofs) {
        rule_iter = next_rule_iter;
        last_rule = (next_rule_iter == manifest->rules.end());
        if (!last_rule) {
          ++next_rule_iter;
        }
        cur_part_id = rule_iter->second.start_part_num;
      } else {
        cur_part_id++;
      }

      rule = &rule_iter->second;
    }

    stripe_size = std::min(rule->part_size - (stripe_ofs - part_ofs), rule->stripe_max_size);
  }

  ofs = stripe_ofs;
  if (ofs > obj_size) {
    ofs = obj_size;
    stripe_ofs = ofs;
    stripe_size = 0;
  }
}

void RGWObjManifest::obj_iterator::seek(uint64_t o)
{
  location_current = false;
  ofs = o;
  if (manifest->explicit_objs) {
    explicit_iter = manifest->objs.upper_bound(ofs);
    if (explicit_iter != manifest->objs.begin()) {
      --explicit_iter;
    }
    if (ofs < manifest->obj_size) {
      update_explicit_pos();
    } else {
      ofs = manifest->obj_size;
    }
    return;
  }

  if (o < manifest->get_head_size()) {
    rule_iter = manifest->rules.begin();
    stripe_ofs = 0;
    stripe_size = manifest->get_head_size();
    if (rule_iter != manifest->rules.end()) {
      cur_part_id = rule_iter->second.start_part_num;
    }
    return;
  }

  rule_iter = manifest->rules.upper_bound(ofs);
  next_rule_iter = rule_iter;
  if (rule_iter != manifest->rules.begin()) {
    --rule_iter;
  }

  if (rule_iter == manifest->rules.end()) {
    return;
  }

  const RGWObjManifestRule& rule = rule_iter->second;

  /* A small head-only object can end before the first tail rule. For example,
   * obj_end() for a 7-byte object (head_size==obj_size==7) with seek offset at 7, 
   * while its tail manifest rule starts at 4 MiB. The head check above is ofs < head_size, 
   * so that offset falls through to the tail rule calculation.
   *
   * Calculating (ofs - rule.start_ofs) below results in underflow for such small objects. 
   * Comparing against obj_size or head_size instead would break multipart end iterators, 
   * which need this calculation to determine the part after the last one. 
   *
   * start_ofs identifies whether the current ofs is covered by the manifest rule. */
  if (ofs < rule.start_ofs) {
    stripe_ofs = ofs;
    stripe_size = 0;
    update_location();
    return;
  }

  if (rule.part_size > 0) {
    cur_part_id = rule.start_part_num + (ofs - rule.start_ofs) / rule.part_size;
  } else {
    cur_part_id = rule.start_part_num;
  }
  part_ofs = rule.start_ofs + (cur_part_id - rule.start_part_num) * rule.part_size;

  if (rule.stripe_max_size > 0) {
    cur_stripe = (ofs - part_ofs) / rule.stripe_max_size;

    stripe_ofs = part_ofs + cur_stripe * rule.stripe_max_size;
    if (!cur_part_id && manifest->get_head_size() > 0) {
      cur_stripe++;
    }
  } else {
    cur_stripe = 0;
    stripe_ofs = part_ofs;
  }

  if (!rule.part_size) {
    stripe_size = rule.stripe_max_size;
    stripe_size = std::min(manifest->get_obj_size() - stripe_ofs, stripe_size);
  } else {
    uint64_t next = std::min(stripe_ofs + rule.stripe_max_size, part_ofs + rule.part_size);
    stripe_size = next - stripe_ofs;
  }
}

void RGWObjManifest::obj_iterator::update_explicit_pos()
{
  ofs = explicit_iter->first;
  stripe_ofs = ofs;

  auto next_iter = explicit_iter;
  ++next_iter;
  if (next_iter != manifest->objs.end()) {
    stripe_size = next_iter->first - ofs;
  } else {
    stripe_size = manifest->obj_size - ofs;
  }
}

const std::string& RGWObjManifest::obj_iterator::get_cur_override_prefix() const
{
  if (manifest && !manifest->explicit_objs &&
      rule_iter != manifest->rules.end()) {
    return rule_iter->second.override_prefix;
  }

  static const std::string empty;

  return empty;
}

void RGWObjManifest::obj_iterator::update_location() const
{
  if (manifest->explicit_objs) {
    if (manifest->empty()) {
      location = rgw_obj_select{};
    } else {
      location = explicit_iter->second.loc;
    }

    location_current = true;

    return;
  }

  resolve_location(location, *manifest, cur_part_id, cur_stripe, ofs, get_cur_override_prefix());
  location_current = true;
}
