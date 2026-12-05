// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <algorithm>
#include <string>
#include <vector>

#include <errno.h>
#include <fnmatch.h>

#include "rgw_b64.h"

#include "common/errno.h"
#include "common/ceph_json.h"
#include "include/types.h"
#include "include/str_list.h"

#include "rgw_common.h"
#include "rgw_keystone.h"
#include "rgw_keystone_scope.h"
#include "rgw_auth_keystone.h"
#include "rgw_rest_s3.h"
#include "rgw_auth_s3.h"

#include "common/ceph_crypto.h"
#include "common/Cond.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

namespace rgw {
namespace auth {
namespace keystone {

namespace detail {

std::string encode_access_rule_path(const std::string_view path)
{
  // WebOb Request.path quotes UTF-8 with PATH_SAFE, preserving separators.
  constexpr std::string_view safe = "/~!$&'()*+,;=:@-._";
  constexpr std::string_view hex = "0123456789ABCDEF";
  std::string encoded;
  encoded.reserve(path.size());
  for (const unsigned char c : path) {
    if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
        (c >= '0' && c <= '9') || safe.find(c) != safe.npos) {
      encoded.push_back(c);
    } else {
      encoded.push_back('%');
      encoded.push_back(hex[c >> 4]);
      encoded.push_back(hex[c & 0xf]);
    }
  }
  return encoded;
}

/* Match a request path against an access-rule path pattern. Behaviour
 * matches keystonemiddleware's _path_matches reference matcher:
 *
 *   *       compiles to '[^/]+'   (one segment; non-empty, no '/')
 *   **      compiles to '.*'      (zero or more arbitrary chars)
 *   {tag}   compiles to '[^/]+'   (same as '*')
 *   <other> literal               ('/' is never elided)
 *
 * Anchored at both ends. Callers must pass canonical URL-encoded paths.
 * Declared in the header for unit testing. */
bool
path_matches_pattern(const std::string_view pattern, const std::string_view path)
{
  size_t pi = 0;
  size_t si = 0;

  /* Backtrack for the most recent '**'; extends by one path char. */
  size_t dstar_pi = std::string::npos;
  size_t dstar_si = 0;

  /* Backtrack for the most recent '*' or '{tag}'; extends by one
   * non-slash char. */
  size_t star_pi = std::string::npos;
  size_t star_si = 0;

  while (si < path.size()) {
    if (pi + 1 < pattern.size() && pattern[pi] == '*' &&
        pattern[pi + 1] == '*') {
      dstar_pi = pi + 2;
      dstar_si = si;
      pi = dstar_pi;
      star_pi = std::string::npos;
      continue;
    }

    if (pi < pattern.size() && pattern[pi] == '{') {
      const size_t close = pattern.find('}', pi);
      if (close == std::string::npos) {
        return false;
      }
      if (path[si] == '/') {
        goto backtrack;
      }
      pi = close + 1;
      si++;
      star_pi = pi;
      star_si = si;
      continue;
    }

    if (pi < pattern.size() && pattern[pi] == '*') {
      if (path[si] == '/') {
        goto backtrack;
      }
      pi++;
      si++;
      star_pi = pi;
      star_si = si;
      continue;
    }

    if (pi < pattern.size() && pattern[pi] == path[si]) {
      pi++;
      si++;
      continue;
    }

  backtrack:
    /* Try '*' before '**': falling back to '**' invalidates any '*'
     * that came after it. */
    if (star_pi != std::string::npos && path[star_si] != '/') {
      pi = star_pi;
      si = ++star_si;
      continue;
    }
    if (dstar_pi != std::string::npos) {
      pi = dstar_pi;
      si = ++dstar_si;
      star_pi = std::string::npos;
      continue;
    }
    return false;
  }

  /* Path exhausted: only trailing '**' tokens match the empty remainder. */
  while (pi + 1 < pattern.size() && pattern[pi] == '*' &&
         pattern[pi + 1] == '*') {
    pi += 2;
  }
  return pi == pattern.size();
}

bool
service_type_matches(
    const std::span<const std::string> accepted_service_types,
    const std::span<const rgw::keystone::TokenEnvelope::CatalogService> catalog,
    const std::string_view service_type)
{
  const bool accepted = std::any_of(
      accepted_service_types.begin(), accepted_service_types.end(),
      [service_type](const std::string& candidate) {
        return candidate == service_type;
      });
  return accepted && std::any_of(
      catalog.begin(), catalog.end(),
      [service_type](const auto& service) {
        return service.type == service_type;
      });
}

} // namespace detail

bool
detail::check_access_rules(
    const DoutPrefixProvider* dpp,
    std::span<const rgw::keystone::TokenEnvelope::ApplicationCredential::AccessRule> rules,
    const std::span<const std::string> accepted_service_types,
    const std::span<const rgw::keystone::TokenEnvelope::CatalogService> catalog,
    const std::string_view method,
    const std::string_view path)
{
  for (const auto& rule : rules) {
    if (!detail::service_type_matches(accepted_service_types, catalog,
                                      rule.service)) {
      continue;
    }
    if (rule.method != method) {
      continue;
    }
    if (detail::path_matches_pattern(rule.path, path)) {
      ldpp_dout(dpp, 10) << "keystone access rule matched: service="
                         << rule.service << " method=" << rule.method
                         << " path=" << rule.path << dendl;
      return true;
    }
  }
  ldpp_dout(dpp, 10) << "keystone access rule denied: no rule matched method="
                     << method << " path=" << path
                     << " (rules=" << rules.size() << ")" << dendl;
  return false;
}

/* Mirrors keystonemiddleware's validate_allowed_request: absent access_rules
 * permits; an accepted catalog service is required; a valid service token
 * bypasses method/path matching; otherwise an empty or unmatched list denies. */
bool
detail::enforce_access_rules(
    const DoutPrefixProvider* dpp,
    const rgw::keystone::TokenEnvelope& t,
    const std::span<const std::string> accepted_service_types,
    const bool service_request,
    const std::string_view method,
    const std::string_view decoded_path)
{
  if (!t.has_access_rules_field()) {
    return true;
  }
  const auto catalog = t.get_catalog();
  const bool catalog_has_accepted_service = std::any_of(
      accepted_service_types.begin(), accepted_service_types.end(),
      [catalog](const std::string& service_type) {
        return std::any_of(catalog.begin(), catalog.end(),
                           [&service_type](const auto& service) {
                             return service.type == service_type;
                           });
      });
  if (!catalog_has_accepted_service) {
    ldpp_dout(dpp, 5) << "denying request: no accepted service type is "
                         "present in the token catalog" << dendl;
    return false;
  }
  if (service_request) {
    ldpp_dout(dpp, 10) << "skipping access-rule method/path matching: "
                          "valid service token present" << dendl;
    return true;
  }
  const auto rules = t.get_access_rules();
  if (rules.empty()) {
    ldpp_dout(dpp, 5) << "denying request: empty access_rules whitelist"
                      << dendl;
    return false;
  }
  // req_info removed the query before decoding. Quote the selected resource
  // back to WebOb Request.path form; decoded '?' and '%' belong to its name.
  const auto path = detail::encode_access_rule_path(decoded_path);
  if (detail::check_access_rules(dpp, rules, accepted_service_types, catalog,
                                 method, path)) {
    return true;
  }
  ldpp_dout(dpp, 5) << "denying request: application credential access "
                       "rules do not permit method=" << method
                    << " path=" << path << dendl;
  return false;
}

bool
TokenEngine::is_applicable(const std::string& token) const noexcept
{
  return ! token.empty() && ! cct->_conf->rgw_keystone_url.empty();
}

boost::optional<TokenEngine::token_envelope_t>
TokenEngine::get_from_keystone(const DoutPrefixProvider* dpp,
                               const std::string& token,
                               bool allow_expired,
                               optional_yield y) const
{
  /* Unfortunately, we can't use the short form of "using" here. It's because
   * we're aliasing a class' member, not namespace. */
  using RGWValidateKeystoneToken = \
    rgw::keystone::Service::RGWValidateKeystoneToken;

  bool admin_token_retried = false;

admin_token_retry:

  /* The container for plain response obtained from Keystone. It will be
   * parsed token_envelope_t::parse method. */
  ceph::bufferlist token_body_bl;
  RGWValidateKeystoneToken validate(cct, "GET", "", &token_body_bl);

  std::string url = config.get_endpoint_url();
  if (url.empty()) {
    throw -EINVAL;
  }

  url.append("v3/auth/tokens");

  if (allow_expired) {
    url.append("?allow_expired=1");
  }

  validate.append_header("X-Subject-Token", token);
  if (cct->_conf->rgw_keystone_verify_access_rules) {
    validate.append_header("OpenStack-Identity-Access-Rules", "1.0");
  }

  std::string admin_token;
  bool admin_token_cached = false;
  int ret = rgw::keystone::Service::get_admin_token(dpp, token_cache, config,
                                                    y, admin_token, admin_token_cached);
  if (ret < 0) {
    throw -EINVAL;
  }

  if (allow_expired) {
    validate.append_header("X-Auth-Token", admin_token);
  } else {
    validate.append_header("X-Auth-Token", token);
  }

  validate.set_send_length(0);

  validate.set_url(url);

  ret = validate.process(dpp, y);

  /* NULL terminate for debug output. */
  token_body_bl.append(static_cast<char>(0));

  /* Detect Keystone rejection earlier than during the token parsing.
   * Although failure at the parsing phase doesn't impose a threat,
   * this allows to return proper error code (EACCESS instead of EINVAL
   * or similar) and thus improves logging. */

  /* If admin token is invalid we should expire it from the cache and
     try one last time without the cache. */
  bool admin_token_unauthorized = (validate.get_http_status() ==
    RGWValidateKeystoneToken::HTTP_STATUS_UNAUTHORIZED);

  if (admin_token_unauthorized && admin_token_cached) {
    ldpp_dout(dpp, 20) << "invalidating admin_token cache due to 401" << dendl;
    token_cache.invalidate_admin(dpp);

    if (!admin_token_retried) {
      ldpp_dout(dpp, 20) << "retrying with uncached admin_token" << dendl;
      admin_token_retried = true;
      goto admin_token_retry;
    }
  }

  /* If admin token is invalid or token supplied by client is non-existent. */
  if (admin_token_unauthorized || validate.get_http_status() ==
        RGWValidateKeystoneToken::HTTP_STATUS_NOTFOUND) {
    ldpp_dout(dpp, 5) << "Failed keystone auth from " << url << " with "
                  << validate.get_http_status() << dendl;
    return boost::none;
  }
  // throw any other http or connection errors
  if (ret < 0) {
    throw ret;
  }

  ldpp_dout(dpp, 20) << "received response status=" << validate.get_http_status()
                 << ", body=" << token_body_bl.c_str() << dendl;

  TokenEngine::token_envelope_t token_body;
  ret = token_body.parse(dpp, token, token_body_bl);
  if (ret < 0) {
    throw ret;
  }

  return token_body;
}

TokenEngine::auth_info_t
TokenEngine::get_creds_info(const TokenEngine::token_envelope_t& token
                           ) const noexcept
{
  using acct_privilege_t = rgw::auth::RemoteApplier::AuthInfo::acct_privilege_t;
  std::vector<std::string> role_names;

  /* Check whether the user has an admin status. */
  acct_privilege_t level = acct_privilege_t::IS_PLAIN_ACCT;
  for (const auto& role : token.roles) {
    role_names.push_back(role.name);
    if (role.is_admin && !role.is_system_reader) {
      level = acct_privilege_t::IS_ADMIN_ACCT;
    }
  }

  /* Role-tier cap: read-only when every granting role is a
   * project_reader, no implicit permissions at all when every granting
   * role is implicit_deny, full control otherwise. */
  const uint32_t perm_mask = token.effective_perm_mask();

  /* Build keystone scope info if ops logging is enabled */
  auto keystone_scope = rgw::keystone::build_scope_info(cct, token);

  return auth_info_t {
    /* Suggested account name for the authenticated user. */
    rgw_user(token.get_project_id()),
    /* User's display name (aka real name). */
    token.get_project_name(),
    /* Keystone doesn't support RGW's subuser concept, so perm_mask is FULL_CONTROL for
     * regular users. The project_reader cap above is the sole exception. */
    perm_mask,
    level,
    rgw::auth::RemoteApplier::AuthInfo::NO_ACCESS_KEY,
    rgw::auth::RemoteApplier::AuthInfo::NO_SUBUSER,
    token.get_user_name(),
    TYPE_KEYSTONE,
    std::move(keystone_scope),
    std::move(role_names),
    token.get_user_id()
  };
}

static inline const std::string
make_spec_item(const std::string& tenant, const std::string& id)
{
  return tenant + ":" + id;
}

TokenEngine::acl_strategy_t
TokenEngine::get_acl_strategy(const TokenEngine::token_envelope_t& token) const
{
  /* The primary identity is constructed upon UUIDs. */
  const auto& tenant_uuid = token.get_project_id();
  const auto& user_uuid = token.get_user_id();

  /* For Keystone v2 an alias may be also used. */
  const auto& tenant_name = token.get_project_name();
  const auto& user_name = token.get_user_name();

  /* Construct all possible combinations including Swift's wildcards. */
  const std::array<std::string, 6> allowed_items = {
    make_spec_item(tenant_uuid, user_uuid),
    make_spec_item(tenant_name, user_name),

    /* Wildcards. */
    make_spec_item(tenant_uuid, "*"),
    make_spec_item(tenant_name, "*"),
    make_spec_item("*", user_uuid),
    make_spec_item("*", user_name),
  };

  /* Lambda will obtain a copy of (not a reference to!) allowed_items. */
  return [allowed_items, token_roles=token.roles](const rgw::auth::Identity::aclspec_t& aclspec) {
    uint32_t perm = 0;

    for (const auto& allowed_item : allowed_items) {
      const auto iter = aclspec.find(allowed_item);

      if (std::end(aclspec) != iter) {
        perm |= iter->second;
      }
    }

    for (const auto& r : token_roles) {
      if (r.is_system_reader) {
        if (r.is_admin) {    /* system scope reader persona */
          /*
           * Because system reader defeats permissions,
           * we don't even look at the aclspec.
           */
          perm |= RGW_OP_TYPE_READ;
        }
      }
    }

    return perm;
  };
}

TokenEngine::result_t
TokenEngine::authenticate(const DoutPrefixProvider* dpp,
                          const std::string& token,
                          const std::string& service_token,
                          const req_state* const s,
                          optional_yield y) const
{
  bool allow_expired = false;
  boost::optional<TokenEngine::token_envelope_t> t;

  /* This will be initialized on the first call to this method. In C++11 it's
   * also thread-safe. */
  static const struct RolesCacher {
    explicit RolesCacher(CephContext* const cct) {
      get_str_vec(cct->_conf->rgw_keystone_accepted_roles, plain);
      get_str_vec(cct->_conf->rgw_keystone_accepted_admin_roles, admin);
      get_str_vec(cct->_conf->rgw_keystone_accepted_reader_roles, system_reader);
      get_str_vec(cct->_conf->rgw_keystone_accepted_project_reader_roles, project_reader);
      get_str_vec(cct->_conf->rgw_keystone_implicit_deny_roles, implicit_deny);

      plain.insert(std::end(plain), std::begin(admin), std::end(admin));
      plain.insert(std::end(plain), std::begin(project_reader), std::end(project_reader));
      plain.insert(std::end(plain), std::begin(implicit_deny), std::end(implicit_deny));
    }

    std::vector<std::string> plain;
    std::vector<std::string> admin;
    std::vector<std::string> system_reader;
    std::vector<std::string> project_reader;
    std::vector<std::string> implicit_deny;
  } roles(cct);

  static const struct ServiceTokenRolesCacher {
    explicit ServiceTokenRolesCacher(CephContext* const cct) {
      get_str_vec(cct->_conf->rgw_keystone_service_token_accepted_roles, plain);
    }

    std::vector<std::string> plain;
  } service_token_roles(cct);

  static const auto access_rule_service_types = get_str_vec(
      cct->_conf->rgw_keystone_accepted_service_types);

  if (! is_applicable(token)) {
    return result_t::deny();
  }

  /* Token ID is a legacy of supporting the service-side validation
   * of PKI/PKIz token type which are already-removed-in-OpenStack.
   * The idea was to bury in cache only a short hash instead of few
   * kilobytes. RadosGW doesn't do the local validation anymore. */
  const auto& token_id = rgw_get_token_id(token);
  ldpp_dout(dpp, 20) << "token_id=" << token_id << dendl;

  /* Validate the service token before the user-token cache lookup. This
   * mirrors keystonemiddleware (which validates service_token before
   * user_token) and lets a single `allow_expired` flag gate access-rule
   * enforcement uniformly on both cache-hit and cache-miss paths. */
  if (g_conf()->rgw_keystone_service_token_enabled && ! service_token.empty()) {
    boost::optional<TokenEngine::token_envelope_t> st;

    const auto& service_token_id = rgw_get_token_id(service_token);
    ldpp_dout(dpp, 20) << "service_token_id=" << service_token_id << dendl;

    /* Check cache for service token first. */
    st = token_cache.find_service(service_token_id);
    if (st) {
      ldpp_dout(dpp, 20) << "cached service_token.project.id=" << st->get_project_id()
                     << dendl;

      /* We found the service token in the cache so we allow using an expired
       * token for this request. */
      allow_expired = true;
      ldpp_dout(dpp, 20) << "allowing expired tokens because service_token_id="
                     << service_token_id
                     << " was found in cache" << dendl;
    } else {
      /* Service token was not found in cache. Go to Keystone for validating
       * the token. The allow_expired here must always be false. */
      ceph_assert(allow_expired == false);
      st = get_from_keystone(dpp, service_token, allow_expired, y);

      if (! st) {
        return result_t::deny(-EACCES);
      }

      /* Verify expiration of service token. */
      if (st->expired()) {
        ldpp_dout(dpp, 0) << "got expired service token: " << st->get_project_name()
                       << ":" << st->get_user_name()
                       << " expired " << st->get_expires() << dendl;
        return result_t::deny(-EPERM);
      }

      /* Check for necessary roles for service token. */
      for (const auto& role : service_token_roles.plain) {
        if (st->has_role(role) == true) {
          /* Service token is valid so we allow using an expired token for
           * this request. */
          ldpp_dout(dpp, 20) << "allowing expired tokens because service_token_id="
                         << service_token_id
                         << " is valid, role: "
                         << role << dendl;
          allow_expired = true;
          token_cache.add_service(service_token_id, *st);
          break;
        }
      }

      if (!allow_expired) {
        ldpp_dout(dpp, 0) << "service token user does not hold a matching role; required roles: "
                  << g_conf()->rgw_keystone_service_token_accepted_roles << dendl;
        return result_t::deny(-EPERM);
      }
    }
  }

  /* Check user-token cache. */
  t = token_cache.find(token_id);
  if (t) {
    ldpp_dout(dpp, 20) << "cached token.project.id=" << t->get_project_id()
                   << dendl;
    if (cct->_conf->rgw_keystone_verify_access_rules &&
        !detail::enforce_access_rules(dpp, *t, access_rule_service_types,
                                      allow_expired, s->info.method,
                                      s->relative_uri)) {
      return result_t::deny(-EPERM);
    }
    auto apl = apl_factory->create_apl_remote(cct, s, get_acl_strategy(*t),
                                              get_creds_info(*t));
    return result_t::grant(std::move(apl));
  }

  /* Token not in cache. Go to the Keystone for validation. This happens even
   * for the legacy PKI/PKIz token types. That's it, after the PKI/PKIz
   * RadosGW-side validation has been removed, we always ask Keystone. */
  t = get_from_keystone(dpp, token, allow_expired, y);
  if (! t) {
    return result_t::deny(-EACCES);
  }
  t->update_roles(roles.plain, roles.admin, roles.system_reader,
                  roles.project_reader, roles.implicit_deny);

  /* Verify expiration. */
  if (t->expired()) {
    if (allow_expired) {
      ldpp_dout(dpp, 20) << "allowing expired token: " << t->get_project_name()
                    << ":" << t->get_user_name()
                    << " expired: " << t->get_expires()
                    << " because of valid service token" << dendl;
    } else {
      ldpp_dout(dpp, 0) << "got expired token: " << t->get_project_name()
                    << ":" << t->get_user_name()
                    << " expired: " << t->get_expires() << dendl;
      return result_t::deny(-EPERM);
    }
  }


  /**
   * Reject a token that holds no accepted role. Admission was computed in
   * update_roles().
   */
  if(!t->admitted()) {
    ldpp_dout(dpp, 0) << "user does not hold a matching role; required roles: "
                 << g_conf()->rgw_keystone_accepted_roles << dendl;
    return result_t::deny(-EPERM);
  }

  /* If this token was an allowed expired token because we got a
    * service token we need to update the expiration before we cache it. */
  if (allow_expired) {
    time_t now = ceph_clock_now().sec();
    time_t new_expires = now + g_conf()->rgw_keystone_expired_token_cache_expiration;
    ldpp_dout(dpp, 20) << "updating expiration of allowed expired token"
                        << " from old " << t->get_expires() << " to now " << now << " + "
                        << g_conf()->rgw_keystone_expired_token_cache_expiration
                        << " secs = "
                        << new_expires << dendl;
    t->set_expires(new_expires);
  }
  ldpp_dout(dpp, 0) << "validated token: " << t->get_project_name()
            << ":" << t->get_user_name()
            << " expires: " << t->get_expires() << dendl;
  if (cct->_conf->rgw_keystone_verify_access_rules &&
      !detail::enforce_access_rules(dpp, *t, access_rule_service_types,
                                    allow_expired, s->info.method,
                                    s->relative_uri)) {
    return result_t::deny(-EPERM);
  }
  token_cache.add(token_id, *t);
  auto apl = apl_factory->create_apl_remote(cct, s, get_acl_strategy(*t),
                                                get_creds_info(*t));
  return result_t::grant(std::move(apl));
}


/*
 * Try to validate S3 auth against keystone s3token interface
 */
std::pair<boost::optional<rgw::keystone::TokenEnvelope>, int>
EC2Engine::get_from_keystone(const DoutPrefixProvider* dpp, const std::string_view& access_key_id,
                             const std::string& string_to_sign,
                             const std::string_view& signature,
                             optional_yield y) const
{
  /* prepare keystone url */
  std::string keystone_url = config.get_endpoint_url();
  if (keystone_url.empty()) {
    throw -EINVAL;
  }

  keystone_url.append("v3/s3tokens");

  /* get authentication token for Keystone. */
  std::string admin_token;
  bool admin_token_cached = false;
  int ret = rgw::keystone::Service::get_admin_token(dpp, token_cache, config,
                                                    y, admin_token, admin_token_cached);
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "s3 keystone: cannot get token for keystone access"
                  << dendl;
    throw ret;
  }

  using RGWValidateKeystoneToken
    = rgw::keystone::Service::RGWValidateKeystoneToken;

  /* The container for plain response obtained from Keystone. It will be
   * parsed token_envelope_t::parse method. */
  ceph::bufferlist token_body_bl;
  RGWValidateKeystoneToken validate(cct, "POST", keystone_url, &token_body_bl);

  /* set required headers for keystone request */
  validate.append_header("X-Auth-Token", admin_token);
  validate.append_header("Content-Type", "application/json");

  /* check if we want to verify keystone's ssl certs */
  validate.set_verify_ssl(cct->_conf->rgw_keystone_verify_ssl);

  /* create json credentials request body */
  JSONFormatter credentials(false);
  credentials.open_object_section("");
  credentials.open_object_section("credentials");
  credentials.dump_string("access", sview2cstr(access_key_id).data());
  credentials.dump_string("token", rgw::to_base64(string_to_sign));
  credentials.dump_string("signature", sview2cstr(signature).data());
  credentials.close_section();
  credentials.close_section();

  std::stringstream os;
  credentials.flush(os);
  validate.set_post_data(os.str());
  validate.set_send_length(os.str().length());

  /* send request */
  ret = validate.process(dpp, y);

  /* if the supplied signature is wrong, we will get 401 from Keystone */
  if (validate.get_http_status() ==
          decltype(validate)::HTTP_STATUS_UNAUTHORIZED) {
    return std::make_pair(boost::none, -ERR_SIGNATURE_NO_MATCH);
  } else if (validate.get_http_status() ==
          decltype(validate)::HTTP_STATUS_NOTFOUND) {
    return std::make_pair(boost::none, -ERR_INVALID_ACCESS_KEY);
  }
  // throw any other http or connection errors
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "s3 keystone: token validation ERROR: "
                  << token_body_bl.c_str() << dendl;
    throw ret;
  }

  /* now parse response */
  rgw::keystone::TokenEnvelope token_envelope;
  ret = token_envelope.parse(dpp, std::string(), token_body_bl);
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "s3 keystone: token parsing failed, ret=0" << ret
                  << dendl;
    throw ret;
  }

  return std::make_pair(std::move(token_envelope), 0);
}

auto EC2Engine::get_secret_from_keystone(const DoutPrefixProvider* dpp,
                                         const std::string& user_id,
                                         const std::string_view& access_key_id,
                                         optional_yield y) const
    -> std::pair<boost::optional<std::string>, int>
{
  /*  Fetch from /users/{USER_ID}/credentials/OS-EC2/{ACCESS_KEY_ID} */
  /* Should return json with response key "credential" which contains entry "secret"*/

  /* prepare keystone url */
  std::string keystone_url = config.get_endpoint_url();
  if (keystone_url.empty()) {
    return make_pair(boost::none, -EINVAL);
  }

  keystone_url.append("v3/");
  keystone_url.append("users/");
  keystone_url.append(user_id);
  keystone_url.append("/credentials/OS-EC2/");
  keystone_url.append(std::string(access_key_id));

  /* get authentication token for Keystone. */
  std::string admin_token;
  bool admin_token_cached = false;
  int ret = rgw::keystone::Service::get_admin_token(dpp, token_cache, config,
                                                    y, admin_token, admin_token_cached);
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "s3 keystone: cannot get token for keystone access"
                  << dendl;
    return make_pair(boost::none, ret);
  }

  using RGWGetAccessSecret
    = rgw::keystone::Service::RGWKeystoneHTTPTransceiver;

  /* The container for plain response obtained from Keystone.*/
  ceph::bufferlist token_body_bl;
  RGWGetAccessSecret secret(cct, "GET", keystone_url, &token_body_bl);

  /* set required headers for keystone request */
  secret.append_header("X-Auth-Token", admin_token);

  /* check if we want to verify keystone's ssl certs */
  secret.set_verify_ssl(cct->_conf->rgw_keystone_verify_ssl);

  /* send request */
  ret = secret.process(dpp, y);

  /* if the supplied access key isn't found, we will get 404 from Keystone */
  if (secret.get_http_status() ==
          decltype(secret)::HTTP_STATUS_NOTFOUND) {
    return make_pair(boost::none, -ERR_INVALID_ACCESS_KEY);
  }
  // return any other http or connection errors
  if (ret < 0) {
    ldpp_dout(dpp, 2) << "s3 keystone: secret fetching error: "
                  << token_body_bl.c_str() << dendl;
    return make_pair(boost::none, ret);
  }

  /* now parse response */

  JSONParser parser;
  if (! parser.parse(token_body_bl.c_str(), token_body_bl.length())) {
    ldpp_dout(dpp, 0) << "Keystone credential parse error: malformed json" << dendl;
    return make_pair(boost::none, -EINVAL);
  }

  JSONObjIter credential_iter = parser.find_first("credential");
  std::string secret_string;

  try {
    if (!credential_iter.end()) {
      JSONDecoder::decode_json("secret", secret_string, *credential_iter, true);
    } else {
      ldpp_dout(dpp, 0) << "Keystone credential not present in return from server" << dendl;
      return make_pair(boost::none, -EINVAL);
    }
  } catch (const JSONDecoder::err& err) {
    ldpp_dout(dpp, 0) << "Keystone credential parse error: " << err.what() << dendl;
    return make_pair(boost::none, -EINVAL);
  }

  return make_pair(secret_string, 0);
}

/*
 * Try to get a token for S3 authentication, using a secret cache if available
 */
auto EC2Engine::get_access_token(const DoutPrefixProvider* dpp,
                                 const std::string_view& access_key_id,
                                 const std::string& string_to_sign,
                                 const std::string_view& signature,
                                 const signature_factory_t& signature_factory,
                                 bool ignore_signature,
                                 optional_yield y) const
    -> access_token_result
{
  using server_signature_t = VersionAbstractor::server_signature_t;
  boost::optional<rgw::keystone::TokenEnvelope> token;
  boost::optional<std::string> secret;
  int failure_reason;

  /* Get a token from the cache if one has already been stored */
  boost::optional<boost::tuple<rgw::keystone::TokenEnvelope, std::string>>
    t = secret_cache.find(std::string(access_key_id));

  /* Check that credentials can correctly be used to sign data */
  if (t) {
    /* We should ignore checking signature in cache if caller tells us to which
     * means we're handling a HTTP OPTIONS call. */
    if (ignore_signature) {
      ldpp_dout(dpp, 20) << "ignore_signature set and found in cache" << dendl;
      return {t->get<0>(), t->get<1>(), 0};
    } else {
      std::string sig(signature);
      server_signature_t server_signature = signature_factory(cct, t->get<1>(), string_to_sign);
      if (sig.compare(server_signature) == 0) {
        return {t->get<0>(), t->get<1>(), 0};
      } else {
        ldpp_dout(dpp, 0) << "Secret string does not correctly sign payload, cache miss" << dendl;
      }
    }
  } else {
    ldpp_dout(dpp, 0) << "No stored secret string, cache miss" << dendl;
  }

  /* No cached token, token expired, or secret invalid: fall back to keystone */
  std::tie(token, failure_reason) =
      get_from_keystone(dpp, access_key_id, string_to_sign, signature, y);

  if (token) {
    /* Fetch secret from keystone for the access_key_id */
    std::tie(secret, failure_reason) =
        get_secret_from_keystone(dpp, token->get_user_id(), access_key_id, y);

    if (secret) {
      /* Add token, secret pair to cache, and set timeout */
      secret_cache.add(std::string(access_key_id), *token, *secret);
    }
  }

  return {token, secret, failure_reason};
}

EC2Engine::acl_strategy_t
EC2Engine::get_acl_strategy(const EC2Engine::token_envelope_t&) const
{
  /* This is based on the assumption that the default acl strategy in
   * get_perms_from_aclspec, will take care. Extra acl spec is not required. */
  return nullptr;
}

EC2Engine::auth_info_t
EC2Engine::get_creds_info(const EC2Engine::token_envelope_t& token,
                          const std::string& access_key_id
                         ) const noexcept
{
  using acct_privilege_t = \
    rgw::auth::RemoteApplier::AuthInfo::acct_privilege_t;

  /* Check whether the user has an admin status. is_admin is set by
   * update_roles() from the accepted-admin-roles list. */
  acct_privilege_t level = acct_privilege_t::IS_PLAIN_ACCT;
  for (const auto& role : token.roles) {
    if (role.is_admin) {
      level = acct_privilege_t::IS_ADMIN_ACCT;
      break;
    }
  }

  /* Role-tier cap: read-only when every granting role is a
   * project_reader, no implicit permissions at all when every granting
   * role is implicit_deny, full control otherwise. */
  const uint32_t perm_mask = token.effective_perm_mask();

  /* Build keystone scope info if ops logging is enabled */
  auto keystone_scope = rgw::keystone::build_scope_info(cct, token);

  std::vector<std::string> role_names;
  for (const auto& role : token.roles) {
    role_names.push_back(role.name);
  }

  return auth_info_t {
    /* Suggested account name for the authenticated user. */
    rgw_user(token.get_project_id()),
    /* User's display name (aka real name). */
    token.get_project_name(),
    /* Keystone doesn't support RGW's subuser concept,perm_mask is FULL_CONTROL for
     * regular users. The project_reader cap above is the sole exception. */
    perm_mask,
    level,
    access_key_id,
    rgw::auth::RemoteApplier::AuthInfo::NO_SUBUSER,
    token.get_user_name(),
    TYPE_KEYSTONE,
    std::move(keystone_scope),
    std::move(role_names),
    token.get_user_id()
  };
}

rgw::auth::Engine::result_t EC2Engine::authenticate(
  const DoutPrefixProvider* dpp,
  const std::string_view& access_key_id,
  const std::string_view& signature,
  const std::string_view& session_token,
  const string_to_sign_t& string_to_sign,
  const signature_factory_t& signature_factory,
  const completer_factory_t& completer_factory,
  const req_state* s,
  optional_yield y) const
{
  /* This will be initialized on the first call to this method. In C++11 it's
   * also thread-safe. */
  static const struct RolesCacher {
    explicit RolesCacher(CephContext* const cct) {
      get_str_vec(cct->_conf->rgw_keystone_accepted_roles, plain);
      get_str_vec(cct->_conf->rgw_keystone_accepted_admin_roles, admin);
      get_str_vec(cct->_conf->rgw_keystone_accepted_reader_roles, system_reader);
      get_str_vec(cct->_conf->rgw_keystone_accepted_project_reader_roles, project_reader);
      get_str_vec(cct->_conf->rgw_keystone_implicit_deny_roles, implicit_deny);

      /* Admit the project-reader and implicit-deny tiers on their own, the
       * same way an admin role is admitted. A user whose only role is one of
       * these is still accepted, and its role flag caps what it may do.
       * system_reader is not merged here: it grants cross-cluster read and
       * also needs an admin role. */
      plain.insert(std::end(plain), std::begin(admin), std::end(admin));
      plain.insert(std::end(plain), std::begin(project_reader), std::end(project_reader));
      plain.insert(std::end(plain), std::begin(implicit_deny), std::end(implicit_deny));
    }

    std::vector<std::string> plain;
    std::vector<std::string> admin;
    std::vector<std::string> system_reader;
    std::vector<std::string> project_reader;
    std::vector<std::string> implicit_deny;
  } accepted_roles(cct);

  /* When we handle a HTTP OPTIONS call we must ignore the signature */
  bool ignore_signature = (s->op_type == RGW_OP_OPTIONS_CORS);

  auto [t, secret_key, failure_reason] =
    get_access_token(dpp, access_key_id, string_to_sign,
                     signature, signature_factory, ignore_signature, y);
  if (! t) {
    if (failure_reason == -ERR_SIGNATURE_NO_MATCH) {
      // we looked up a secret but it didn't generate the same signature as
      // the client. since we found this access key in keystone, we should
      // reject the request instead of trying other engines
      return result_t::reject(failure_reason);
    }
    return result_t::deny(failure_reason);
  }

  /* Verify expiration. */
  if (t->expired()) {
    ldpp_dout(dpp, 0) << "got expired token: " << t->get_project_name()
                  << ":" << t->get_user_name()
                  << " expired: " << t->get_expires() << dendl;
    return result_t::deny();
  }

  /* Classify roles first, then admit on the result rather than rescanning
   * the config lists. */
  t->update_roles(accepted_roles.plain,
                  accepted_roles.admin,
                  accepted_roles.system_reader,
                  accepted_roles.project_reader,
                  accepted_roles.implicit_deny);

  if (! t->admitted()) {
    ldpp_dout(dpp, 5) << "s3 keystone: user does not hold a matching role;"
                     " required roles: "
                  << cct->_conf->rgw_keystone_accepted_roles << dendl;
    return result_t::deny();
  }

  /* everything seems fine, continue with this user */
  ldpp_dout(dpp, 5) << "s3 keystone: validated token: " << t->get_project_name()
                << ":" << t->get_user_name()
                << " expires: " << t->get_expires() << dendl;

  auto apl = apl_factory->create_apl_remote(cct, s, get_acl_strategy(*t),
                                            get_creds_info(*t, std::string(access_key_id)));
  return result_t::grant(std::move(apl), completer_factory(secret_key));
}

bool SecretCache::find(const std::string& token_id,
                       SecretCache::token_envelope_t& token,
		       std::string &secret)
{
  std::lock_guard<std::mutex> l(lock);

  map<std::string, secret_entry>::iterator iter = secrets.find(token_id);
  if (iter == secrets.end()) {
    return false;
  }

  secret_entry& entry = iter->second;
  secrets_lru.erase(entry.lru_iter);

  const utime_t now = ceph_clock_now();
  if (entry.token.expired() || now > entry.expires) {
    secrets.erase(iter);
    return false;
  }
  token = entry.token;
  secret = entry.secret;

  secrets_lru.push_front(token_id);
  entry.lru_iter = secrets_lru.begin();

  return true;
}

void SecretCache::add(const std::string& token_id,
                      const SecretCache::token_envelope_t& token,
		      const std::string& secret)
{
  std::lock_guard<std::mutex> l(lock);

  map<string, secret_entry>::iterator iter = secrets.find(token_id);
  if (iter != secrets.end()) {
    secret_entry& e = iter->second;
    secrets_lru.erase(e.lru_iter);
  }

  const utime_t now = ceph_clock_now();
  secrets_lru.push_front(token_id);
  secret_entry& entry = secrets[token_id];
  entry.token = token;
  entry.secret = secret;
  entry.expires = now + s3_token_expiry_length;
  entry.lru_iter = secrets_lru.begin();

  while (secrets_lru.size() > max) {
    list<string>::reverse_iterator riter = secrets_lru.rbegin();
    iter = secrets.find(*riter);
    assert(iter != secrets.end());
    secrets.erase(iter);
    secrets_lru.pop_back();
  }
}

}; /* namespace keystone */
}; /* namespace auth */
}; /* namespace rgw */
