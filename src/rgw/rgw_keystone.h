// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <atomic>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include <boost/optional.hpp>

#include "rgw_common.h"
#include "rgw_http_client.h"
#include "common/ceph_mutex.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "global/global_init.h"


bool rgw_is_pki_token(const std::string& token);
void rgw_get_token_id(const std::string& token, std::string& token_id);
static inline std::string rgw_get_token_id(const std::string& token)
{
  std::string token_id;
  rgw_get_token_id(token, token_id);

  return token_id;
}

namespace rgw {
namespace keystone {

class Config {
protected:
  Config() = default;
  virtual ~Config() = default;

public:
  virtual std::string get_endpoint_url() const noexcept = 0;

  virtual std::string_view get_admin_user() const noexcept = 0;
  virtual std::string get_admin_password() const noexcept = 0;
  virtual std::string_view get_admin_tenant() const noexcept = 0;
  virtual std::string_view get_admin_project() const noexcept = 0;
  virtual std::string_view get_admin_domain() const noexcept = 0;
};

class CephCtxConfig : public Config {
protected:
  CephCtxConfig() = default;
  virtual ~CephCtxConfig() = default;

  const static std::string empty;

public:
  static CephCtxConfig& get_instance() {
    static CephCtxConfig instance;
    return instance;
  }

  std::string get_endpoint_url() const noexcept override;

  std::string_view get_admin_user() const noexcept override {
    return g_ceph_context->_conf->rgw_keystone_admin_user;
  }

  std::string get_admin_password() const noexcept override;

  std::string_view get_admin_tenant() const noexcept override {
    return g_ceph_context->_conf->rgw_keystone_admin_tenant;
  }

  std::string_view get_admin_project() const noexcept override {
    return g_ceph_context->_conf->rgw_keystone_admin_project;
  }

  std::string_view get_admin_domain() const noexcept override {
    return g_ceph_context->_conf->rgw_keystone_admin_domain;
  }
};


class TokenEnvelope;
class TokenCache;

class Service {
public:
  class RGWKeystoneHTTPTransceiver : public RGWHTTPTransceiver {
  public:
    RGWKeystoneHTTPTransceiver(CephContext * const cct,
                               const std::string& method,
                               const RGWEndpoint& endpoint,
                               bufferlist * const token_body_bl)
      : RGWHTTPTransceiver(cct, method, endpoint, token_body_bl,
                           cct->_conf->rgw_keystone_verify_ssl,
                           { "X-Subject-Token" }) {
    }

    const header_value_t& get_subject_token() const {
      try {
        return get_header_value("X-Subject-Token");
      } catch (std::out_of_range&) {
        static header_value_t empty_val;
        return empty_val;
      }
    }
  };

  typedef RGWKeystoneHTTPTransceiver RGWValidateKeystoneToken;
  typedef RGWKeystoneHTTPTransceiver RGWGetKeystoneAdminToken;

  static int get_admin_token(const DoutPrefixProvider *dpp,
                             TokenCache& token_cache,
                             const Config& config,
                             optional_yield y,
                             std::string& token,
                             bool& token_cached);
  static int issue_admin_token_request(const DoutPrefixProvider *dpp,
                                       const Config& config,
                                       optional_yield y,
                                       TokenEnvelope& token);
  static int get_keystone_barbican_token(const DoutPrefixProvider *dpp,
                                         optional_yield y,
                                         std::string& token);
};


class TokenEnvelope {
public:
  class Domain {
  public:
    std::string id;
    std::string name;
    void decode_json(JSONObj *obj);
  };
  class Project {
  public:
    Domain domain;
    std::string id;
    std::string name;
    void decode_json(JSONObj *obj);
  };

  class Token {
  public:
    Token() : expires(0) { }
    std::string id;
    time_t expires;
    void decode_json(JSONObj *obj);
  };

  class Role {
  public:
    Role() : is_admin(false), is_system_reader(false) { }
    Role(const Role &r) {
      id = r.id;
      name = r.name;
      is_admin = r.is_admin;
      is_system_reader = r.is_system_reader;
    }
    std::string id;
    std::string name;
    bool is_admin;
    bool is_system_reader;
    void decode_json(JSONObj *obj);
  };

  class User {
  public:
    std::string id;
    std::string name;
    Domain domain;
    void decode_json(JSONObj *obj);
  };

  class CatalogService {
  public:
    std::string type;
    void decode_json(JSONObj *obj);
  };

  class ApplicationCredential {
  public:
    // OpenStack application credential access rule.
    // Reference: https://docs.openstack.org/keystone/latest/admin/application-credentials.html
    class AccessRule {
    public:
      std::string service;  // service type, e.g. "object-store"
      std::string method;   // HTTP method: GET, HEAD, PUT, POST, DELETE, PATCH
      std::string path;     // URL path pattern with glob support
      void decode_json(JSONObj *obj);
    };

    ApplicationCredential() : restricted(false) { }
    std::string id;
    std::string name;
    bool restricted;
    // std::optional preserves the absent-vs-empty distinction.
    std::optional<std::vector<AccessRule>> access_rules;
    void decode_json(JSONObj *obj);
  };

  Token token;
  Project project;
  User user;
  std::list<Role> roles;
  /* Permission tier for the token, computed once
  * in update_roles(): the most permissive accepted
  * role wins.
  * - nullopt: token holds no accepted role.
  * - RGW_PERM_NONE: implicit-deny
  * - READ|READ-ACP: project-reader
  * - FULL_CONTROL: plain or admin
  */
  std::optional<uint32_t> perm_tier;
  std::vector<CatalogService> catalog;
  std::optional<ApplicationCredential> app_cred;

  void decode(JSONObj* obj);

public:
  /* We really need the default ctor because of the internals of TokenCache. */
  TokenEnvelope() = default;

  void set_expires(time_t expires) { token.expires = expires; }
  time_t get_expires() const { return token.expires; }
  const std::string& get_domain_id() const {return project.domain.id;};
  const std::string& get_domain_name() const {return project.domain.name;};
  const std::string& get_project_id() const {return project.id;};
  const std::string& get_project_name() const {return project.name;};
  const std::string& get_user_id() const {return user.id;};
  const std::string& get_user_name() const {return user.name;};
  bool has_role(const std::string& r) const;
  uint32_t effective_perm_mask() const;
  bool admitted() const { return perm_tier.has_value(); }
  std::span<const CatalogService> get_catalog() const { return catalog; }
  // True iff the access_rules field was present (possibly empty) on the
  // application credential.
  bool has_access_rules_field() const {
    return app_cred && app_cred->access_rules.has_value();
  }
  // Access rules from the application credential, empty span if absent or
  // no app_cred. Callers must check has_access_rules_field() to distinguish
  // absent (permit) from present-but-empty (deny).
  std::span<const ApplicationCredential::AccessRule> get_access_rules() const {
    if (app_cred && app_cred->access_rules) {
      return *app_cred->access_rules;
    }
    return {};
  }
  bool expired() const {
    const uint64_t now = ceph_clock_now().sec();
    return std::cmp_greater_equal(now, get_expires());
  }
  int parse(const DoutPrefixProvider *dpp,
            const std::string& token_str,
            ceph::buffer::list& bl /* in */);
  void update_roles(const std::vector<std::string> & plain,
                    const std::vector<std::string> & admin,
                    const std::vector<std::string> & system_reader,
                    const std::vector<std::string> & project_reader,
                    const std::vector<std::string> & implicit_deny);
};


class TokenCache {
  struct token_entry {
    TokenEnvelope token;
    std::list<std::string>::iterator lru_iter;
  };

  std::atomic<bool> down_flag = { false };
  const boost::intrusive_ptr<CephContext> cct;

  std::string admin_token_id;
  std::string barbican_token_id;
  std::map<std::string, token_entry> tokens;
  std::map<std::string, token_entry> service_tokens;
  std::list<std::string> tokens_lru;
  std::list<std::string> service_tokens_lru;

  ceph::mutex lock = ceph::make_mutex("rgw::keystone::TokenCache");

  const size_t max;

  explicit TokenCache(const rgw::keystone::Config& config)
    : cct(g_ceph_context),
      max(cct->_conf->rgw_keystone_token_cache_size) {
  }

  ~TokenCache() {
    down_flag = true;
  }

public:
  TokenCache(const TokenCache&) = delete;
  void operator=(const TokenCache&) = delete;

  template<class ConfigT>
  static TokenCache& get_instance() {
    static_assert(std::is_base_of<rgw::keystone::Config, ConfigT>::value,
                  "ConfigT must be a subclass of rgw::keystone::Config");

    /* In C++11 this is thread safe. */
    static TokenCache instance(ConfigT::get_instance());
    return instance;
  }

  bool find(const std::string& token_id, TokenEnvelope& token);
  bool find_service(const std::string& token_id, TokenEnvelope& token);
  boost::optional<TokenEnvelope> find(const std::string& token_id) {
    TokenEnvelope token_envlp;
    if (find(token_id, token_envlp)) {
      return token_envlp;
    }
    return boost::none;
  }
  boost::optional<TokenEnvelope> find_service(const std::string& token_id) {
    TokenEnvelope token_envlp;
    if (find_service(token_id, token_envlp)) {
      return token_envlp;
    }
    return boost::none;
  }
  bool find_admin(TokenEnvelope& token);
  bool find_barbican(TokenEnvelope& token);
  void add(const std::string& token_id, const TokenEnvelope& token);
  void add_service(const std::string& token_id, const TokenEnvelope& token);
  void add_admin(const TokenEnvelope& token);
  void add_barbican(const TokenEnvelope& token);
  void invalidate(const DoutPrefixProvider *dpp, const std::string& token_id);
  void invalidate_admin(const DoutPrefixProvider *dpp);
  bool going_down() const;
private:
  void add_locked(const std::string& token_id, const TokenEnvelope& token,
                  std::map<std::string, token_entry>& tokens, std::list<std::string>& tokens_lru);
  bool find_locked(const std::string& token_id, TokenEnvelope& token,
                   std::map<std::string, token_entry>& tokens, std::list<std::string>& tokens_lru);
};


class TokenRequestBase {
public:
  virtual ~TokenRequestBase() = default;
  virtual void dump(Formatter* f) const = 0;
};

class AdminTokenRequest : public TokenRequestBase {
  const Config& conf;

public:
  explicit AdminTokenRequest(const Config& conf)
     : conf(conf) {
   }
  void dump(Formatter *f) const override;
};


class BarbicanTokenRequest : public TokenRequestBase {
  CephContext *cct;

public:
  explicit BarbicanTokenRequest(CephContext * const _cct)
    : cct(_cct) {
  }
  void dump(Formatter *f) const override;
};


}; /* namespace keystone */
}; /* namespace rgw */
