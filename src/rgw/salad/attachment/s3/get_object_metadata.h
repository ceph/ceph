// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_GET_OBJECT_METADATA_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_GET_OBJECT_METADATA_H

#include "rgw_op.h"
#include "salad/attachment/rados/rgw_object_metadata_result.h"
#include "salad/attachment/serve.h"

#include <functional>
#include <cerrno>
#include <optional>
#include <string>
#include <type_traits>
#include <variant>

namespace rgw::salad::attachment::s3 {

constexpr int object_read_error(const int error) noexcept
{
  return -ESTALE == error ? -ERR_OPERATION_ABORTED : error;
}

enum class object_view { acl, tagging, retention, legal_hold };

constexpr std::optional<object_view> object_view_for(const RGWOpType type) noexcept
{
  switch (type) {
  case RGW_OP_GET_ACLS: return object_view::acl;
  case RGW_OP_GET_OBJ_TAGGING: return object_view::tagging;
  case RGW_OP_GET_OBJ_RETENTION: return object_view::retention;
  case RGW_OP_GET_OBJ_LEGAL_HOLD: return object_view::legal_hold;
  default: return std::nullopt;
  }
}

// A view owns one native attribute or borrows an enclosing service's value.
// The alternative survives operation moves without an internal self-pointer.
using object_view_attribute = std::variant<std::monostate, buffer::list,
  std::reference_wrapper<const buffer::list>>;

template<object_view View>
class get_object_metadata final : public RGWOp
{
  using response_type = decltype([] {
    if constexpr (object_view::acl == View) { return std::string {}; }
    if constexpr (object_view::tagging == View) { return std::optional<int> {}; }
    if constexpr (object_view::retention == View) { return RGWObjectRetention {}; }
    if constexpr (object_view::legal_hold == View) { return RGWObjectLegalHold {}; }
  }());

  inline static const std::string attribute_name = [] {
    if constexpr (object_view::acl == View) { return RGW_ATTR_ACL; }
    if constexpr (object_view::tagging == View) { return RGW_ATTR_TAGS; }
    if constexpr (object_view::retention == View) { return RGW_ATTR_OBJECT_RETENTION; }
    if constexpr (object_view::legal_hold == View) { return RGW_ATTR_OBJECT_LEGAL_HOLD; }
  }();

  [[no_unique_address]] std::conditional_t<object_view::acl == View,
    std::monostate, object_view_attribute> attribute;
  response_type response;

public:
  get_object_metadata() = default;
  get_object_metadata(const get_object_metadata&) = delete;
  get_object_metadata& operator=(const get_object_metadata&) = delete;
  get_object_metadata(get_object_metadata&&) = default;
  get_object_metadata& operator=(get_object_metadata&&) = default;

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  void send_response() override;
  void accept_salad_metadata(integration::rgw_object_metadata_result&& result) override;
  void bind_prepared(const integration::rgw_object_attributes& observed);
  void bind_prepared(const integration::rgw_object_attributes&&) = delete;
  void observe_tags(const int status) requires (object_view::tagging == View)
  {
    response = status;
  }

  const char *name() const override;
  std::string canonical_name() const override;
  RGWOpType get_type() override;
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

};

using get_object_acl = get_object_metadata<object_view::acl>;
using get_object_tagging = get_object_metadata<object_view::tagging>;
using get_object_retention = get_object_metadata<object_view::retention>;
using get_object_legal_hold = get_object_metadata<object_view::legal_hold>;

// Required enclosing providers/protocol services have already observed this map.
// This adapter does no storage read and does not copy or consume their attributes.
void bind_prepared_object_view(RGWOp& operation, req_state& state);

} // namespace rgw::salad::attachment::s3

#endif
