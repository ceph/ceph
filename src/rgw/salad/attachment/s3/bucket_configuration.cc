// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "bucket_configuration.h"

#include "rgw_process_env.h"
#include "rgw_rest.h"
#include "rgw_zone.h"
#include "salad/implementation/policy.h"
#include "salad/implementation/request_admission.h"
#ifdef WITH_RADOSGW_RADOS
#include "salad/attachment/rados/rgw_bucket_configuration.h"
#include "salad/attachment/rados/rgw_object_acl.h"
#endif

#include <utility>

namespace rgw::salad::attachment::s3 {

template <bucket_configuration_field Field, bool Remove>
void bucket_configuration<Field, Remove>::init(
  rgw::sal::Driver *driver, req_state *state, RGWHandler *handler)
{
  RGWOp::init(driver, state, handler);
  if constexpr (Field == bucket_configuration_field::acl) {
    if (const auto canned = state->info.env->get("HTTP_X_AMZ_ACL");
        canned && state->canned_acl.empty()) {
      state->canned_acl = canned;
    }
    state->has_acl_header = state->has_acl_header ||
      state->info.env->exists_prefix("HTTP_X_AMZ_GRANT");
  }
}

template <bucket_configuration_field Field, bool Remove>
int bucket_configuration<Field, Remove>::verify_permission(optional_yield)
{
  if constexpr (Field == bucket_configuration_field::policy) {
    if (s->auth.identity->is_root_of(s->bucket_owner.id) &&
        !s->bucket_attrs.contains(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS)) {
      return 0;
    }
  }
  if constexpr (Field == bucket_configuration_field::acl) {
    domain::rgw::add_acl_conditions(*s);
  }
  return domain::rgw::authorize_bucket(*this, *s, definition().action);
}

template <bucket_configuration_field Field, bool Remove>
void bucket_configuration<Field, Remove>::pre_exec()
{
  if constexpr (Field == bucket_configuration_field::website ||
                Field == bucket_configuration_field::object_lock ||
                Field == bucket_configuration_field::acl) {
    rgw_bucket_object_pre_exec(s);
  }
}

template <bucket_configuration_field Field, bool Remove>
auto bucket_configuration<Field, Remove>::prepare_request(
  const optional_yield y, const acl_parser parse_acl)
  -> std::optional<domain::rgw::bucket_configuration_change>
{
  using enum bucket_configuration_field;
  using domain::rgw::bucket_attribute_change;
  using domain::rgw::bucket_configuration_change;

  const auto forward = [&](bufferlist *body) {
    op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
      body, nullptr, s->info, s->err, y);
    return op_ret >= 0;
  };

  if constexpr (Field == website) {
    if (!s->bucket_exists) {
      op_ret = -ERR_NO_SUCH_BUCKET;
      return std::nullopt;
    }
  }

  if constexpr (Remove) {
    if (!forward(nullptr)) {
      return std::nullopt;
    }
    if constexpr (Field == website) {
      return domain::rgw::bucket_website_change {};
    }
    if constexpr (Field == policy) {
      return bucket_attribute_change {.removed = {
        RGW_ATTR_IAM_POLICY, RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS}};
    }
    if constexpr (Field == encryption) {
      return bucket_attribute_change {.removed = {
        RGW_ATTR_BUCKET_ENCRYPTION_POLICY, RGW_ATTR_BUCKET_ENCRYPTION_KEY_ID}};
    }
    if constexpr (Field == ownership) {
      return bucket_attribute_change {.removed = {RGW_ATTR_OWNERSHIP_CONTROLS}};
    }
  }

  if constexpr (!Remove) {
    if constexpr (Field == object_lock) {
      if (!s->get_bucket_info()->versioning_enabled()) {
        s->err.message = "Object lock cannot be enabled unless the bucket has versioning enabled";
        op_ret = -ERR_INVALID_BUCKET_STATE;
        return std::nullopt;
      }
    }
    if constexpr (Field == acl) {
      if (s->bucket_object_ownership == rgw::s3::ObjectOwnership::BucketOwnerEnforced) {
        s->err.message = "Cannot set ACLs when ObjectOwnership is BucketOwnerEnforced.";
        op_ret = -ERR_ACLS_NOT_SUPPORTED;
        return std::nullopt;
      }
    }

    auto body = domain::rgw::read_request_body(*s, s->cct->_conf->rgw_max_put_param_size,
      Field == acl ? domain::rgw::request_body::optional : domain::rgw::request_body::required);
    if (!body) {
      op_ret = body.error();
      if constexpr (Field == acl) {
        if (-ERANGE == op_ret) {
          op_ret = -ERR_MALFORMED_XML;
          s->err.message = fmt::format(
            "The XML you provided was larger than the maximum {} bytes allowed.",
            s->cct->_conf->rgw_max_put_param_size);
        }
      }
      return std::nullopt;
    }

    if constexpr (Field == policy) {
      if (!forward(&*body)) {
        return std::nullopt;
      }
      try
       {
        const IAM::Policy parsed {s->cct, &s->bucket_tenant, body->to_str(),
          s->cct->_conf.get_val<bool>("rgw_policy_reject_invalid_principals")};
        if (s->public_access_block.BlockPublicPolicy && IAM::is_public(this, parsed)) {
          op_ret = -EACCES;
          return std::nullopt;
        }
        bucket_attribute_change change;
        change.assigned[RGW_ATTR_IAM_POLICY].append(parsed.text);
        if (s->info.env->exists("HTTP_X_AMZ_CONFIRM_REMOVE_SELF_BUCKET_ACCESS")) {
          change.assigned[RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS].append('\0');
        }
        if (!s->info.env->exists("HTTP_X_AMZ_CONFIRM_REMOVE_SELF_BUCKET_ACCESS")) {
          change.removed.emplace_back(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS);
        }
        return change;
       }
      catch (const IAM::PolicyParseException& error)
       {
        s->err.message = error.what();
        op_ret = -EINVAL;
        return std::nullopt;
       }
    }

    if constexpr (Field == acl) {
      if (!s->canned_acl.empty() && body->length()) {
        op_ret = -EINVAL;
        return std::nullopt;
      }
      RGWAccessControlPolicy parsed;
      op_ret = parse_acl({body->c_str(), body->length()}, parsed);
      if (op_ret < 0) {
        return std::nullopt;
      }
      op_ret = domain::rgw::validate_acl_update(*this, *s, s->bucket_acl.get_owner(), parsed);
      if (op_ret < 0 || !forward(&*body)) {
        return std::nullopt;
      }
      if (s->public_access_block.BlockPublicAcls && parsed.is_public(this)) {
        op_ret = -EACCES;
        return std::nullopt;
      }
      bucket_attribute_change change;
      parsed.encode(change.assigned[RGW_ATTR_ACL]);
      return change;
    }

    if constexpr (Field == ownership) {
      RGWXMLParser parser;
      if (!parser.init()) {
        op_ret = -EINVAL;
        return std::nullopt;
      }
      if (!parser.parse(body->c_str(), body->length(), 1)) {
        op_ret = -ERR_MALFORMED_XML;
        return std::nullopt;
      }
      const auto root = parser.find_first("OwnershipControls");
      if (!root) {
        s->err.message = "Missing required element OwnershipControls";
        op_ret = -ERR_MALFORMED_XML;
        return std::nullopt;
      }
      rgw::s3::OwnershipControls value;
      if (!value.decode_xml(root, s->err.message)) {
        op_ret = -ERR_MALFORMED_XML;
        return std::nullopt;
      }
      if (!forward(&*body)) {
        return std::nullopt;
      }
      domain::rgw::bucket_ownership_change change;
      encode(value, change.encoded);
      if (value.object_ownership == rgw::s3::ObjectOwnership::BucketOwnerEnforced) {
        change.required_acl.emplace();
        change.required_acl->create_default(s->bucket_owner.id, s->bucket_owner.display_name);
      }
      return change;
    }

    if constexpr (Field == encryption || Field == website || Field == object_lock) {
      RGWXMLDecoder::XMLParser parser;
      constexpr auto malformed = Field == website ? -EINVAL : -ERR_MALFORMED_XML;
      if (!parser.init()) {
        op_ret = Field == website ? -EIO : -EINVAL;
        return std::nullopt;
      }
      if (!parser.parse(body->c_str(), body->length(), 1)) {
        op_ret = malformed;
        return std::nullopt;
      }
      try
       {
        if constexpr (Field == encryption) {
          RGWBucketEncryptionConfig value;
          RGWXMLDecoder::decode_xml("ServerSideEncryptionConfiguration", value, &parser, true);
          if (!forward(&*body)) {
            return std::nullopt;
          }
          bucket_attribute_change change;
          value.encode(change.assigned[RGW_ATTR_BUCKET_ENCRYPTION_POLICY]);
          return change;
        }
        if constexpr (Field == object_lock) {
          RGWObjectLock value;
          RGWXMLDecoder::decode_xml("ObjectLockConfiguration", value, &parser, true);
          if (value.has_rule() && !value.retention_period_valid()) {
            s->err.message = "retention period must be a positive integer value";
            op_ret = -ERR_INVALID_RETENTION_PERIOD;
            return std::nullopt;
          }
          if (!forward(&*body)) {
            return std::nullopt;
          }
          return value;
        }
        if constexpr (Field == website) {
          RGWBucketWebsiteConf value;
          RGWXMLDecoder::decode_xml("WebsiteConfiguration", value, &parser, true);
          if (value.is_redirect_all && value.redirect_all.hostname.empty()) {
            s->err.message = "A host name must be provided to redirect all requests (e.g. \"example.com\").";
            op_ret = -EINVAL;
            return std::nullopt;
          }
          if (!value.is_redirect_all && !value.is_set_index_doc) {
            s->err.message = "A value for IndexDocument Suffix must be provided if RedirectAllRequestsTo is empty";
            op_ret = -EINVAL;
            return std::nullopt;
          }
          if (!value.is_redirect_all && value.index_doc_suffix.empty()) {
            s->err.message = "The IndexDocument Suffix is not well formed";
            op_ret = -EINVAL;
            return std::nullopt;
          }
          const auto configured = s->cct->_conf->rgw_website_routing_rules_max_num;
          const auto maximum = configured < 0 ? 50 : configured;
          if (std::cmp_greater(value.routing_rules.rules.size(), maximum)) {
            s->err.message = fmt::format("{} routing rules provided, the number of routing rules "
              "in a website configuration is limited to {}.", value.routing_rules.rules.size(), maximum);
            op_ret = -ERR_INVALID_WEBSITE_ROUTING_RULES_ERROR;
            return std::nullopt;
          }
          if (!forward(&*body)) {
            return std::nullopt;
          }
          return domain::rgw::bucket_website_change {std::move(value)};
        }
       }
      catch (const RGWXMLDecoder::err&)
       {
        op_ret = malformed;
        return std::nullopt;
       }
    }
  }
  return std::nullopt;
}

#ifdef WITH_RADOSGW_RADOS
template <bucket_configuration_field Field, bool Remove>
void bucket_configuration<Field, Remove>::execute_native(const optional_yield y,
  const std::optional<direct::bucket_binding>& binding)
{
  auto& rados = s->penv.salad_rados->get();
  const auto parse = [&](const std::string_view document, RGWAccessControlPolicy& policy) {
    return integration::bucket_acl_policy_for(
      *this, rados, *s, s->bucket_acl.get_owner(), document, policy, y);
  };
  const auto change = prepare_request(y, parse);
  if (!change) {
    return;
  }
  const auto updated = integration::update_rados_bucket_configuration(*this, rados,
    {*s->salad_native_bucket, s->bucket_attrs, *change, s->err.message}, y, binding);
  op_ret = updated ? 0 : updated.error();
}
#endif

template <bucket_configuration_field Field, bool Remove>
void bucket_configuration<Field, Remove>::send_response()
{
  if ((Remove || Field == bucket_configuration_field::policy) && !op_ret) {
    op_ret = STATUS_NO_CONTENT;
  }
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  if constexpr (Field == bucket_configuration_field::website ||
                Field == bucket_configuration_field::acl) {
    end_header(s, this, to_mime_type(s->format));
    if constexpr (Field == bucket_configuration_field::acl) {
      dump_start(s);
    }
    return;
  }
  end_header(s, this);
}

template class bucket_configuration<bucket_configuration_field::policy>;
template class bucket_configuration<bucket_configuration_field::policy, true>;
template class bucket_configuration<bucket_configuration_field::acl>;
template class bucket_configuration<bucket_configuration_field::encryption>;
template class bucket_configuration<bucket_configuration_field::encryption, true>;
template class bucket_configuration<bucket_configuration_field::ownership>;
template class bucket_configuration<bucket_configuration_field::ownership, true>;
template class bucket_configuration<bucket_configuration_field::website>;
template class bucket_configuration<bucket_configuration_field::website, true>;
template class bucket_configuration<bucket_configuration_field::object_lock>;

} // namespace rgw::salad::attachment::s3
