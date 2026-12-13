// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_op.h"
#include "salad/attachment/serve.h"

#include <optional>
#include <type_traits>
#include <variant>

namespace rgw::salad::attachment::s3 {

enum struct object_metadata_field { tagging, retention, legal_hold };

template<object_metadata_field Field>
class put_object_metadata final : public RGWObjectMetadataMutation
{
  [[no_unique_address]] std::conditional_t<Field == object_metadata_field::tagging,
    std::optional<RGWObjTags>, std::monostate> requested_tags;

  // Keep the authorization decision made before postAuth Lua; other owners
  // carry no retention state:
  [[no_unique_address]] std::conditional_t<Field == object_metadata_field::retention,
    bool, std::monostate> bypass_authorized {};

public:
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  void send_response() override;

  const char *name() const override
  {
    if constexpr (Field == object_metadata_field::tagging) { return "put_obj_tags"; }
    if constexpr (Field == object_metadata_field::retention) { return "put_obj_retention"; }
    return "put_obj_legal_hold";
  }

  std::string canonical_name() const override
  {
    if constexpr (Field == object_metadata_field::tagging) { return fmt::format("REST.{}.OBJECT_TAGGING", s->info.method); }
    if constexpr (Field == object_metadata_field::retention) { return fmt::format("REST.{}.RETENTION", s->info.method); }
    return fmt::format("REST.{}.LEGAL_HOLD", s->info.method);
  }

  RGWOpType get_type() override
  {
    if constexpr (Field == object_metadata_field::tagging) { return RGW_OP_PUT_OBJ_TAGGING; }
    if constexpr (Field == object_metadata_field::retention) { return RGW_OP_PUT_OBJ_RETENTION; }
    return RGW_OP_PUT_OBJ_LEGAL_HOLD;
  }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

};

using put_object_tagging = put_object_metadata<object_metadata_field::tagging>;
using put_object_retention = put_object_metadata<object_metadata_field::retention>;
using put_object_legal_hold = put_object_metadata<object_metadata_field::legal_hold>;

constexpr std::optional<request_route> object_metadata_update_route_for(
  const RGWOpType type, const bool object_target)
{
  if (!object_target) { return std::nullopt; }
  switch (type) {
  case RGW_OP_PUT_ACLS: return request_route::put_object_acl;
  case RGW_OP_PUT_OBJ_TAGGING: return request_route::put_object_tagging;
  case RGW_OP_PUT_OBJ_RETENTION: return request_route::put_object_retention;
  case RGW_OP_PUT_OBJ_LEGAL_HOLD: return request_route::put_object_legal_hold;
  default: return std::nullopt;
  }
}

} // namespace rgw::salad::attachment::s3
