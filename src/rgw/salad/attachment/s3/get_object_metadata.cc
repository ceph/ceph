// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "get_object_metadata.h"

#include "common/dout_fmt.h"
#include "rgw_acl_s3.h"
#include "rgw_rest.h"
#include "rgw_sal.h"
#include "rgw_tag_s3.h"
#include "salad/implementation/policy.h"

#include <array>
#include <cerrno>
#include <concepts>
#include <cstdint>
#include <iterator>
#include <sstream>
#include <utility>

namespace rgw::salad::attachment::s3 {
namespace {

struct view_description
{
  const char *name;
  const char *canonical;
  RGWOpType type;
  std::uint64_t current_permission;
  std::uint64_t version_permission;

};

constexpr std::array descriptions {
  view_description {"get_acls", "ACL", RGW_OP_GET_ACLS,
    IAM::s3GetObjectAcl, IAM::s3GetObjectVersionAcl},
  view_description {"get_obj_tags", "OBJECT_TAGGING", RGW_OP_GET_OBJ_TAGGING,
    IAM::s3GetObjectTagging, IAM::s3GetObjectVersionTagging},
  view_description {"get_obj_retention", "RETENTION", RGW_OP_GET_OBJ_RETENTION,
    IAM::s3GetObjectRetention, IAM::s3GetObjectRetention},
  view_description {"get_obj_legal_hold", "LEGAL_HOLD", RGW_OP_GET_OBJ_LEGAL_HOLD,
    IAM::s3GetObjectLegalHold, IAM::s3GetObjectLegalHold}
};

std::optional<std::reference_wrapper<const buffer::list>> observed_attribute(const object_view_attribute& value)
{
  return std::visit([]<class T>(const T& selected)
      -> std::optional<std::reference_wrapper<const buffer::list>> {
    if constexpr (std::same_as<T, std::monostate>) {
      return std::nullopt;
    }
    if constexpr (std::same_as<T, buffer::list>) {
      return std::cref(selected);
    }
    if constexpr (std::same_as<T, std::reference_wrapper<const buffer::list>>) {
      return selected;
    }
  }, value);
}

} // namespace

template<object_view View>
const char *get_object_metadata<View>::name() const
{
  return descriptions[std::to_underlying(View)].name;
}

template<object_view View>
std::string get_object_metadata<View>::canonical_name() const
{
  return fmt::format("REST.{}.{}", s->info.method, descriptions[std::to_underlying(View)].canonical);
}

template<object_view View>
RGWOpType get_object_metadata<View>::get_type()
{
  return descriptions[std::to_underlying(View)].type;
}

template<object_view View>
void get_object_metadata<View>::accept_salad_metadata(integration::rgw_object_metadata_result&& result)
{
  if constexpr (object_view::acl != View) {
    if (const auto found = result.attrs.find(attribute_name); std::end(result.attrs) != found) {
      attribute.template emplace<buffer::list>(std::move(found->second));
    }
  }
}

template<object_view View>
void get_object_metadata<View>::bind_prepared(const integration::rgw_object_attributes& observed)
{
  if constexpr (object_view::acl != View) {
    if (const auto found = observed.find(attribute_name); std::end(observed) != found) {
      attribute = std::cref(found->second);
    }
  }
  accept_salad_metadata_status(integration::rgw_object_metadata_status::found);
}

template<object_view View>
int get_object_metadata<View>::verify_permission(optional_yield y)
{
  // Preparation supplies the selected object's ACL and IAM tags from the same
  // observation. Use its parsed key, never a compatibility Object handle.
  const auto& description = descriptions[std::to_underlying(View)];
  const auto permission = s->object_key.instance.empty()
    ? description.current_permission : description.version_permission;
  return verify_object_permission(this, s, s->object_key, permission) ? 0 : -EACCES;
}

template<object_view View>
void get_object_metadata<View>::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

template<object_view View>
void get_object_metadata<View>::execute(optional_yield y)
{
  if constexpr (object_view::acl == View) {
    if ("s3" == s->dialect) {
      std::ostringstream out;
      ::rgw::s3::write_policy_xml(s->object_acl, out);
      response = std::move(out).str();
    }
    return;
  }

  if constexpr (object_view::acl != View) {
    if constexpr (object_view::tagging != View) {
      if (!s->get_bucket_info()->obj_lock_enabled()) {
        s->err.message = "bucket object lock not configured";
        op_ret = -ERR_INVALID_REQUEST;
        return;
      }
    }

    const auto encoded = observed_attribute(attribute);
    if (!encoded) {
      if constexpr (object_view::retention == View || object_view::legal_hold == View) {
        op_ret = -ERR_NO_SUCH_OBJECT_LOCK_CONFIGURATION;
      }
      return;
    }
    if constexpr (object_view::tagging == View) {
      if (response) {
        op_ret = *response;
        return;
      }
    }

    try
     {
      auto position = std::cbegin(encoded->get());
      if constexpr (object_view::tagging == View) {
        s->tagset.decode(position);
      }
      if constexpr (object_view::retention == View || object_view::legal_hold == View) {
        response.decode(position);
      }
     }
    catch (const buffer::error&)
     {
      ldpp_dout_fmt(this, 0, "failed to decode selected object metadata attribute {}", attribute_name);
      op_ret = -EIO;
     }
  }
}

template<object_view View>
void get_object_metadata<View>::send_response()
{
  if constexpr (object_view::acl == View) {
    domain::rgw::send_acl_response(*this, response);
    return;
  }

  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
  if (op_ret) {
    return;
  }
  if constexpr (object_view::tagging == View) {
    s->formatter->open_object_section_in_ns("Tagging", XMLNS_AWS_S3);
    s->formatter->open_object_section("TagSet");
    if (!std::holds_alternative<std::monostate>(attribute)) {
      RGWObjTagSet_S3::dump_xml(s->tagset, s->formatter);
    }
    s->formatter->close_section();
    s->formatter->close_section();
  }
  if constexpr (object_view::retention == View) {
    encode_xml("Retention", response, s->formatter);
  }
  if constexpr (object_view::legal_hold == View) {
    encode_xml("LegalHold", response, s->formatter);
  }
  rgw_flush_formatter_and_reset(s, s->formatter);
}

void bind_prepared_object_view(RGWOp& operation, req_state& state)
{
  const auto view = object_view_for(operation.get_type());
  if (!view || state.object_key.empty()) {
    return;
  }

  const auto& attributes = state.object->get_attrs();
  const auto [existing_tags, resource_tags] = rgw_check_policy_condition(&operation, &state);
  if (existing_tags || resource_tags) {
    const auto status = domain::rgw::add_iam_tags(state, state.tagset, state.env,
      attributes, existing_tags, resource_tags);
    if (object_view::tagging == *view) {
      static_cast<get_object_tagging&>(operation).observe_tags(status);
    }
  }

  switch (*view) {
  case object_view::acl: static_cast<get_object_acl&>(operation).bind_prepared(attributes); return;
  case object_view::tagging: static_cast<get_object_tagging&>(operation).bind_prepared(attributes); return;
  case object_view::retention: static_cast<get_object_retention&>(operation).bind_prepared(attributes); return;
  case object_view::legal_hold: static_cast<get_object_legal_hold&>(operation).bind_prepared(attributes); return;
  }
}

template class get_object_metadata<object_view::acl>;
template class get_object_metadata<object_view::tagging>;
template class get_object_metadata<object_view::retention>;
template class get_object_metadata<object_view::legal_hold>;

} // namespace rgw::salad::attachment::s3
