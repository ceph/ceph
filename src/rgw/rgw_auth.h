// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <functional>
#include <memory>
#include <optional>
#include <ostream>
#include <type_traits>
#include <system_error>
#include <utility>

#include <fmt/ostream.h>

#include "include/expected.hpp"
#include "include/function2.hpp"

#include "rgw_common.h"
#include "salad/integration/owner_buckets.h"
#include "rgw_web_idp.h"
#include "rgw_keystone_scope.h"

#define RGW_USER_ANON_ID "anonymous"

class RGWCtl;
class RGWRados;
struct rgw_log_entry;
struct req_state;

namespace rgw {
namespace auth {

using Exception = std::system_error;


/* Load information about identity that will be used by RGWOp to authorize
 * any operation that comes from an authenticated user. */
class Identity {
public:
  typedef std::map<std::string, int> aclspec_t;

  virtual ~Identity() = default;

  /* Return the ACLOwner for resources created by this identity. */
  virtual ACLOwner get_aclowner() const = 0;

  /* Translate the ACL provided in @aclspec into concrete permission set that
   * can be used during the authorization phase (RGWOp::verify_permission).
   * On error throws rgw::auth::Exception storing the reason.
   *
   * NOTE: an implementation is responsible for giving the real semantic to
   * the items in @aclspec. That is, their meaning may depend on particular
   * applier that is being used. */
  virtual uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const = 0;

  /* Verify whether a given identity *can be treated as* an admin.
   * On error throws rgw::auth::Exception storing the reason. */
  virtual bool is_admin() const = 0;

  /* Verify whether a given identity is the rgw_owner specified in @o.
   * On internal error throws rgw::auth::Exception storing the reason. */
  virtual bool is_owner_of(const rgw_owner& o) const = 0;

  /* Verify whether a given identity is the root user. */
  virtual bool is_root() const = 0;

  /* Verify whether a given identity is the root user and the owner of the
   * rgw_owner specified in @o. */
  virtual bool is_root_of(const rgw_owner& o) const {
    return is_root() && is_owner_of(o);
  }

  /* Return the permission mask that is used to narrow down the set of
   * operations allowed for a given identity. This method reflects the idea
   * of subuser tied to RGWUserInfo. On  error throws rgw::auth::Exception
   * with the reason. */
  virtual uint32_t get_perm_mask() const = 0;

  virtual bool is_anonymous() const {
    /* If the identity owns the anonymous account (rgw_user), it's considered
     * the anonymous identity. On error throws rgw::auth::Exception storing
     * the reason. */
    return is_owner_of(rgw_user(RGW_USER_ANON_ID));
  }

  virtual void to_str(std::ostream& out) const = 0;

  /* Verify whether a given identity corresponds to an identity in the
     provided set */
  virtual bool is_identity(const Principal& p) const = 0;

  /* Identity Type: RGW/ LDAP/ Keystone */
  virtual uint32_t get_identity_type() const = 0;

  /* Identity ARN */
  virtual std::optional<rgw::ARN> get_caller_identity() const = 0;

  /* Name of Account */
  virtual std::string get_acct_name() const = 0;

  /* Subuser of Account */
  virtual std::string get_subuser() const = 0;

  /* Identity's tenant namespace */
  virtual const std::string& get_tenant() const = 0;

  /* Return the identity's account info if present */
  virtual const std::optional<RGWAccountInfo>& get_account() const = 0;

  /* write any auth-specific fields that are safe to expose in the ops log */
  virtual void write_ops_log_entry(rgw_log_entry& entry) const {};
};

inline std::ostream& operator<<(std::ostream& out,
                                const rgw::auth::Identity& id) {
  id.to_str(out);
  return out;
}


// Return an identity for the given user after loading its account and policies.
auto transform_old_authinfo(const DoutPrefixProvider* dpp,
                            optional_yield y,
                            sal::Driver* driver,
                            sal::User* user,
                            std::vector<IAM::Policy>* policies_ = nullptr)
  -> tl::expected<std::unique_ptr<Identity>, int>;

// Load the user account and all user/group policies. May throw
// PolicyParseException on malformed policy.
int load_account_and_policies(const DoutPrefixProvider* dpp,
                              optional_yield y,
                              sal::Driver* driver,
                              const RGWUserInfo& info,
                              const sal::Attrs& attrs,
                              std::optional<RGWAccountInfo>& account,
                              std::vector<IAM::Policy>& policies);

#ifdef WITH_RADOSGW_RADOS
int load_account_and_policies(const DoutPrefixProvider* dpp, optional_yield y,
                              RGWRados& rados, const RGWUserInfo& info,
                              const std::map<std::string, bufferlist>& attrs,
                              std::optional<RGWAccountInfo>& account,
                              std::map<std::string, bufferlist>& account_attrs,
                              std::vector<IAM::Policy>& policies);
#endif

// The caller retains the observed user/account facts through identity use:
std::unique_ptr<Identity> make_local_identity(
  const RGWUserInfo& info, const std::optional<RGWAccountInfo>& account, std::string subuser);

// Borrow the applied user, or the authenticated local user when no provider is present:
const rgw_user& request_user_id(const req_state& state);

// Borrow the same user's observed facts for request policy and quota preparation:
const RGWUserInfo& request_user_info(const req_state& state);


/* Interface for classes applying changes to request state/RADOS store
 * imposed by a particular rgw::auth::Engine.
 *
 * In contrast to rgw::auth::Engine, implementations of this interface
 * are allowed to handle req_state or RGWUserCtl in the read-write manner.
 *
 * It's expected that most (if not all) of implementations will also
 * conform to rgw::auth::Identity interface to provide authorization
 * policy (ACLs, account's ownership and entitlement). */
class IdentityApplier : public Identity {
public:
  typedef std::unique_ptr<IdentityApplier> aplptr_t;

  virtual ~IdentityApplier() {};

  /* Fill provided RGWUserInfo with information about the account that
   * RGWOp will operate on. Errors are handled solely through exceptions.
   *
   * XXX: be aware that the "account" term refers to rgw_user. The naming
   * is legacy. */
  virtual auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> = 0; /* out */

  /* Apply any changes to request state. This method will be most useful for
   * TempURL of Swift API. */
  virtual void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const {}      /* in/out */
};


/* Interface class for completing the two-step authentication process.
 * Completer provides the second step - the complete() method that should
 * be called after Engine::authenticate() but before *committing* results
 * of an RGWOp (or sending a response in the case of non-mutating ops).
 *
 * The motivation driving the interface is to address those authentication
 * schemas that require message integrity verification *without* in-memory
 * data buffering. Typical examples are AWS Auth v4 and the auth mechanism
 * of browser uploads facilities both in S3 and Swift APIs (see RGWPostObj).
 * The workflow of request from the authentication point-of-view does look
 * like following one:
 *  A. authenticate (Engine::authenticate),
 *  B. authorize (see RGWOp::verify_permissions),
 *  C. execute-prepare (init potential data modifications),
 *  D. authenticate-complete - (Completer::complete),
 *  E. execute-commit - commit the modifications from point C. */
class Completer {
public:
  /* It's expected that Completers would tend to implement many interfaces
   * and be used not only in req_state::auth::completer. Ref counting their
   * instances would be helpful. */
  typedef std::shared_ptr<Completer> cmplptr_t;

  virtual ~Completer() = default;

  /* Complete the authentication process. Return boolean indicating whether
   * the completion succeeded. On error throws rgw::auth::Exception storing
   * the reason. */
  virtual bool complete() = 0;

  /* Apply any changes to request state. The initial use case was injecting
   * the AWSv4 filter over rgw::io::RestfulClient in req_state. */
  virtual void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) = 0;     /* in/out */
};


/* Interface class for authentication backends (auth engines) in RadosGW.
 *
 * An engine is supposed only to authenticate (not authorize!) requests
 * basing on their req_state and - if access has been granted - provide
 * an upper layer with:
 *  - rgw::auth::IdentityApplier to commit all changes to the request state as
 *    well as to the RADOS store (creating an account, synchronizing
 *    user-related information with external databases and so on).
 *  - rgw::auth::Completer (optionally) to finish the authentication
 *    of the request. Typical use case is verifying message integrity
 *    in AWS Auth v4 and browser uploads (RGWPostObj).
 *
 * Both of them are supposed to be wrapped in Engine::AuthResult.
 *
 * The authentication process consists of two steps:
 *  - Engine::authenticate() which should be called before *initiating*
 *    any modifications to RADOS store that are related to an operation
 *    a client wants to perform (RGWOp::execute).
 *  - Completer::complete() supposed to be called, if completer has been
 *    returned, after the authenticate() step but before *committing*
 *    those modifications or sending a response (RGWOp::complete).
 *
 * An engine outlives both Applier and Completer. It's intended to live
 * since RadosGW's initialization and handle multiple requests till
 * a reconfiguration.
 *
 * Auth engine MUST NOT make any changes to req_state nor RADOS store.
 * This is solely an Applier's responsibility!
 *
 * Separation between authentication and global state modification has
 * been introduced because many auth engines are orthogonal to appliers
 * and thus they can be decoupled. Additional motivation is to clearly
 * distinguish all portions of code modifying data structures. */
class Engine {
public:
  virtual ~Engine() = default;

  class AuthResult {
    struct rejection_mark_t {};
    bool is_rejected = false;
    int reason = 0;

    std::pair<IdentityApplier::aplptr_t, Completer::cmplptr_t> result_pair;

    explicit AuthResult(const int reason)
      : reason(reason) {
    }

    AuthResult(rejection_mark_t&&, const int reason)
      : is_rejected(true),
        reason(reason) {
    }

    /* Allow only the reasonable combinations - returning just Completer
     * without accompanying IdentityApplier is strictly prohibited! */
    explicit AuthResult(IdentityApplier::aplptr_t&& applier)
      : result_pair(std::move(applier), nullptr) {
    }

    AuthResult(IdentityApplier::aplptr_t&& applier,
               Completer::cmplptr_t&& completer)
      : result_pair(std::move(applier), std::move(completer)) {
    }

  public:
    enum class Status {
      /* Engine doesn't grant the access but also doesn't reject it. */
      DENIED,

      /* Engine successfully authenticated requester. */
      GRANTED,

      /* Engine strictly indicates that a request should be rejected
       * without trying any further engine. */
      REJECTED
    };

    Status get_status() const {
      if (is_rejected) {
        return Status::REJECTED;
      } else if (! result_pair.first) {
        return Status::DENIED;
      } else {
        return Status::GRANTED;
      }
    }

    int get_reason() const {
      return reason;
    }

    IdentityApplier::aplptr_t get_applier() {
      return std::move(result_pair.first);
    }

    Completer::cmplptr_t&& get_completer() {
      return std::move(result_pair.second);
    }

    static AuthResult reject(const int reason = -EACCES) {
      return AuthResult(rejection_mark_t(), reason);
    }

    static AuthResult deny(const int reason = -EACCES) {
      return AuthResult(reason);
    }

    static AuthResult grant(IdentityApplier::aplptr_t&& applier) {
      return AuthResult(std::move(applier));
    }

    static AuthResult grant(IdentityApplier::aplptr_t&& applier,
                            Completer::cmplptr_t&& completer) {
      return AuthResult(std::move(applier), std::move(completer));
    }
  };

  using result_t = AuthResult;

  /* Get name of the auth engine. */
  virtual const char* get_name() const noexcept = 0;

  /* Throwing method for identity verification. When the check is positive
   * an implementation should return Engine::result_t containing:
   *  - a non-null pointer to an object conforming the Applier interface.
   *    Otherwise, the authentication is treated as failed.
   *  - a (potentially null) pointer to an object conforming the Completer
   *    interface.
   *
   * On error throws rgw::auth::Exception containing the reason. */
  virtual result_t authenticate(const DoutPrefixProvider* dpp, const req_state* s, optional_yield y) const = 0;
};


/* Interface for extracting a token basing from data carried by req_state. */
class TokenExtractor {
public:
  virtual ~TokenExtractor() = default;
  virtual std::string get_token(const req_state* s) const = 0;
};


/* Abstract class for stacking sub-engines to expose them as a single
 * Engine. It is responsible for ordering its sub-engines and managing
 * fall-backs between them. Derivative is supposed to encapsulate engine
 * instances and add them using the add_engine() method in the order it
 * wants to be tried during the call to authenticate().
 *
 * Each new Strategy should be exposed to StrategyRegistry for handling
 * the dynamic reconfiguration. */
class Strategy : public Engine {
public:
  /* Specifiers controlling what happens when an associated engine fails.
   * The names and semantic has been borrowed mostly from libpam. */
  enum class Control {
    /* Failure of an engine injected with the REQUISITE specifier aborts
     * the strategy's authentication process immediately. No other engine
     * will be tried. */
    REQUISITE,

    /* Success of an engine injected with the SUFFICIENT specifier ends
     * strategy's authentication process successfully. However, denying
     * doesn't abort it -- there will be fall-back to following engine
     * if the one that failed wasn't the last one. */
    SUFFICIENT,

    /* Like SUFFICIENT with the exception that on failure the reason code
     * is not overridden. Instead, it's taken directly from the last tried
     * non-FALLBACK engine. If there was no previous non-FALLBACK engine
     * in a Strategy, then the result_t::deny(reason = -EACCES) is used. */
    FALLBACK,
  };

  Engine::result_t authenticate(const DoutPrefixProvider* dpp, const req_state* s, optional_yield y) const override final;

  bool is_empty() const {
    return auth_stack.empty();
  }

  static int apply(const DoutPrefixProvider* dpp, const Strategy& auth_strategy, req_state* s, optional_yield y) noexcept;

private:
  /* Using the reference wrapper here to explicitly point out we are not
   * interested in storing nulls while preserving the dynamic polymorphism. */
  using stack_item_t = std::pair<std::reference_wrapper<const Engine>,
                                 Control>;
  std::vector<stack_item_t> auth_stack;

protected:
  void add_engine(Control ctrl_flag, const Engine& engine) noexcept;
};


/* A class aggregating the knowledge about all Strategies in RadosGW. It is
 * responsible for handling the dynamic reconfiguration on e.g. realm update.
 * The definition is in rgw/rgw_auth_registry.h,
 *
 * Each new Strategy should be exposed to it. */
class StrategyRegistry;

class WebIdentityApplier : public IdentityApplier {
  std::string sub;
  std::string iss;
  std::string aud;
  std::string client_id;
  std::string user_name;
protected:
  CephContext* const cct;
  rgw::sal::Driver* driver;

  const rgw::salad::owner_bucket_reader& owner_buckets;

  std::string role_id;
  std::string role_session;
  std::string role_tenant;
  std::unordered_multimap<std::string, std::string> token_claims;
  boost::optional<std::multimap<std::string,std::string>> role_tags;
  boost::optional<std::set<std::pair<std::string, std::string>>> principal_tags;
  std::optional<RGWAccountInfo> account;
  bool is_global_oidc;

  std::string get_idp_url() const;

  void create_account(const DoutPrefixProvider* dpp,
                      const rgw_user& acct_user,
                      const std::string& display_name,
                      RGWUserInfo& user_info) const;     /* out */
public:
  WebIdentityApplier( CephContext* const cct,
                      rgw::sal::Driver* driver,
                      const std::string& role_id,
                      const std::string& role_session,
                      const std::string& role_tenant,
                      const std::unordered_multimap<std::string, std::string>& token_claims,
                      boost::optional<std::multimap<std::string,std::string>> role_tags,
                      boost::optional<std::set<std::pair<std::string, std::string>>> principal_tags,
                      std::optional<RGWAccountInfo> account,
                      const rgw::salad::owner_bucket_reader& owner_buckets,
                      bool is_global_oidc = false)
      : cct(cct),
      driver(driver),
      owner_buckets(owner_buckets),
      role_id(role_id),
      role_session(role_session),
      role_tenant(role_tenant),
      token_claims(token_claims),
      role_tags(role_tags),
      principal_tags(principal_tags),
      account(std::move(account)),
      is_global_oidc(is_global_oidc)
  {
      const auto& sub = token_claims.find("sub");
      if(sub != token_claims.end()) {
        this->sub = sub->second;
      }

      const auto& iss = token_claims.find("iss");
      if(iss != token_claims.end()) {
        this->iss = iss->second;
      }

      const auto& aud = token_claims.find("aud");
      if(aud != token_claims.end()) {
        this->aud = aud->second;
      }

      const auto& client_id = token_claims.find("client_id");
      if(client_id != token_claims.end()) {
        this->client_id = client_id->second;
      } else {
        const auto& azp = token_claims.find("azp");
        if (azp != token_claims.end()) {
          this->client_id = azp->second;
        }
      }

      const auto& user_name = token_claims.find("username");
      if(user_name != token_claims.end()) {
        this->user_name = user_name->second;
      } else {
        const auto& given_username = token_claims.find("given_username");
        if (given_username != token_claims.end()) {
          this->user_name = given_username->second;
        }
      }
  }

  void modify_request_state(const DoutPrefixProvider *dpp, req_state* s) const override;

  ACLOwner get_aclowner() const override;

  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const  override {
    return RGW_PERM_NONE;
  }

  bool is_admin() const override {
    return false;
  }

  bool is_owner_of(const rgw_owner& o) const override;

  bool is_root() const override {
    return false;
  }

  uint32_t get_perm_mask() const override {
    return RGW_PERM_NONE;
  }

  void to_str(std::ostream& out) const override;

  bool is_identity(const Principal& p) const override;

  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override;

  uint32_t get_identity_type() const override {
    return TYPE_WEB;
  }

  std::optional<rgw::ARN> get_caller_identity() const override {
    return std::nullopt;
  }

  std::string get_acct_name() const override {
    return this->user_name;
  }

  std::string get_subuser() const override {
    return {};
  }
  const std::string& get_tenant() const override {
    return role_tenant;
  }
  const std::optional<RGWAccountInfo>& get_account() const override {
    return account;
  }
  void write_ops_log_entry(rgw_log_entry& entry) const override;

  struct Factory {
    virtual ~Factory() {}

    virtual aplptr_t create_apl_web_identity( CephContext* cct,
                                              const req_state* s,
                                              const std::string& role_id,
                                              const std::string& role_session,
                                              const std::string& role_tenant,
                                              const std::unordered_multimap<std::string, std::string>& token,
                                              boost::optional<std::multimap<std::string, std::string>>,
                                              boost::optional<std::set<std::pair<std::string, std::string>>> principal_tags,
                                              std::optional<RGWAccountInfo> account,
                                              bool is_global_oidc) const = 0;
  };
};

class ImplicitTenants: public md_config_obs_t {
public:
  enum implicit_tenant_flag_bits {IMPLICIT_TENANTS_SWIFT=1,
	IMPLICIT_TENANTS_S3=2, IMPLICIT_TENANTS_BAD = -1, };
private:
  int saved;
  void recompute_value(const ConfigProxy& );
  class ImplicitTenantValue {
    friend class ImplicitTenants;
    int v;
    ImplicitTenantValue(int v) : v(v) {};
  public:
    bool inline is_split_mode()
    {
      assert(v != IMPLICIT_TENANTS_BAD);
      return v == IMPLICIT_TENANTS_SWIFT || v == IMPLICIT_TENANTS_S3;
    }
    bool inline implicit_tenants_for_(const implicit_tenant_flag_bits bit)
    {
      assert(v != IMPLICIT_TENANTS_BAD);
      return static_cast<bool>(v&bit);
    }
  };
public:
  ImplicitTenants(const ConfigProxy& c) { recompute_value(c);}
  ImplicitTenantValue get_value() const {
    return ImplicitTenantValue(saved);
  }
private:
  std::vector<std::string> get_tracked_keys() const noexcept override;
  void handle_conf_change(const ConfigProxy& conf,
    const std::set <std::string> &changed) override;
};

std::tuple<bool,bool> implicit_tenants_enabled_for_swift(CephContext * const cct);
std::tuple<bool,bool> implicit_tenants_enabled_for_s3(CephContext * const cct);

/* rgw::auth::RemoteApplier targets those authentication engines which don't
 * need to ask the RADOS store while performing the auth process. Instead,
 * they obtain credentials from an external source like Keystone or LDAP.
 *
 * As the authenticated user may not have an account yet, RGWRemoteAuthApplier
 * must be able to create it basing on data passed by an auth engine. Those
 * data will be used to fill RGWUserInfo structure. */
class RemoteApplier : public IdentityApplier {
public:
  class AuthInfo {
    friend class RemoteApplier;
  protected:
    const rgw_user acct_user;
    const std::string acct_name;
    const uint32_t perm_mask;
    const bool is_admin;
    const uint32_t acct_type;
    const std::string access_key_id;
    const std::string subuser;
    const std::string keystone_user;
    const std::optional<rgw::keystone::ScopeInfo> keystone_scope;
    const std::vector<std::string> keystone_roles;
    const std::string keystone_user_id;

  public:
    enum class acct_privilege_t {
      IS_ADMIN_ACCT,
      IS_PLAIN_ACCT
    };

    static const std::string NO_SUBUSER;
    static const std::string NO_ACCESS_KEY;
    static const std::string NO_KEYSTONE_USER;

    AuthInfo(const rgw_user& acct_user,
             const std::string& acct_name,
             const uint32_t perm_mask,
             const acct_privilege_t level,
             const std::string access_key_id,
             const std::string subuser,
             const std::string keystone_user,
             const uint32_t acct_type=TYPE_NONE,
             std::optional<rgw::keystone::ScopeInfo> keystone_scope=std::nullopt,
             std::vector<std::string> keystone_roles = {},
             const std::string keystone_user_id = {}
            )
    : acct_user(acct_user),
      acct_name(acct_name),
      perm_mask(perm_mask),
      is_admin(acct_privilege_t::IS_ADMIN_ACCT == level),
      acct_type(acct_type),
      access_key_id(access_key_id),
      subuser(subuser),
      keystone_user(keystone_user),
      keystone_scope(std::move(keystone_scope)),
      keystone_roles(std::move(keystone_roles)),
      keystone_user_id(keystone_user_id) {
    }
  };

  using aclspec_t = rgw::auth::Identity::aclspec_t;
  typedef std::function<uint32_t(const aclspec_t&)> acl_strategy_t;

protected:
  CephContext* const cct;

  /* Read-write is intensional here due to RGWUserInfo creation process. */
  rgw::sal::Driver* driver;

  /* Supplemental strategy for extracting permissions from ACLs. Its results
   * will be combined (ORed) with a default strategy that is responsible for
   * handling backward compatibility. */
  const acl_strategy_t extra_acl_strategy;

  const AuthInfo info;
  const rgw::auth::ImplicitTenants& implicit_tenant_context;
  const rgw::auth::ImplicitTenants::implicit_tenant_flag_bits implicit_tenant_bit;

  // AuthInfo::acct_user updated with implicit tenant if necessary
  mutable rgw_user owner_acct_user;

  // account and policies are loaded by load_acct_info()
  mutable std::optional<RGWAccountInfo> account;
  mutable std::vector<IAM::Policy> policies;

  virtual void create_account(const DoutPrefixProvider* dpp,
                              const rgw_user& acct_user,
                              bool implicit_tenant,
                              RGWUserInfo& user_info) const;          /* out */

public:
  RemoteApplier(CephContext* const cct,
                rgw::sal::Driver* driver,
                acl_strategy_t&& extra_acl_strategy,
                const AuthInfo& info,
		const rgw::auth::ImplicitTenants& implicit_tenant_context,
                rgw::auth::ImplicitTenants::implicit_tenant_flag_bits implicit_tenant_bit)
    : cct(cct),
      driver(driver),
      extra_acl_strategy(std::move(extra_acl_strategy)),
      info(info),
      implicit_tenant_context(implicit_tenant_context),
      implicit_tenant_bit(implicit_tenant_bit) {
  }

  ACLOwner get_aclowner() const override;
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override;
  bool is_admin() const override;
  bool is_owner_of(const rgw_owner& o) const override;
  bool is_root() const override;
  bool is_identity(const Principal& p) const override;

  uint32_t get_perm_mask() const override { return info.perm_mask; }
  void to_str(std::ostream& out) const override;
  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override; /* out */
  void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const override;
  void write_ops_log_entry(rgw_log_entry& entry) const override;
  uint32_t get_identity_type() const override { return info.acct_type; }

  std::optional<rgw::ARN> get_caller_identity() const override;

  std::string get_acct_name() const override { return info.acct_name; }
  std::string get_subuser() const override { return {}; }
  const std::string& get_tenant() const override {
    return owner_acct_user.tenant;
  }
  const std::optional<RGWAccountInfo>& get_account() const override {
    return account;
  }

  struct Factory {
    virtual ~Factory() {}
    /* Providing r-value reference here is required intensionally. Callee is
     * thus disallowed to handle std::function in a way that could inhibit
     * the move behaviour (like forgetting about std::moving a l-value). */
    virtual aplptr_t create_apl_remote(CephContext* cct,
                                       const req_state* s,
                                       acl_strategy_t&& extra_acl_strategy,
                                       const AuthInfo &info) const = 0;
  };
};


/* rgw::auth::LocalApplier targets those auth engines that base on the data
 * enclosed in the rgw::sal::User->RGWUserInfo control structure. As a side effect of doing
 * the authentication process, they must have it loaded. Leveraging this is
 * a way to avoid unnecessary calls to underlying RADOS store. */
class LocalApplier : public IdentityApplier {
  using aclspec_t = rgw::auth::Identity::aclspec_t;

protected:
  const RGWUserInfo user_info;
  mutable std::unique_ptr<rgw::sal::User> user;
  const std::optional<RGWAccountInfo> account;
  const std::vector<IAM::Policy> policies;
  const std::string subuser;
  uint32_t perm_mask;
  const std::string access_key_id;

  uint32_t get_perm_mask(const std::string& subuser_name,
                         const RGWUserInfo &uinfo) const;

public:
  static const std::string NO_SUBUSER;
  static const std::string NO_ACCESS_KEY;

  LocalApplier(CephContext* const cct,
               std::unique_ptr<rgw::sal::User> user,
               std::optional<RGWAccountInfo> account,
               std::vector<IAM::Policy> policies,
               std::string subuser,
               const std::optional<uint32_t>& perm_mask,
               const std::string access_key_id);

  ACLOwner get_aclowner() const override;
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override;
  bool is_admin() const override;
  bool is_owner_of(const rgw_owner& o) const override;
  bool is_root() const override;
  bool is_identity(const Principal& p) const override;
  uint32_t get_perm_mask() const override {
    if (this->perm_mask == RGW_PERM_INVALID) {
      return get_perm_mask(subuser, user_info);
    } else {
      return this->perm_mask;
    }
  }
  void to_str(std::ostream& out) const override;
  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override; /* out */
  void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const override;
  uint32_t get_identity_type() const override { return user_info.type; }

  std::optional<rgw::ARN> get_caller_identity() const override {
    bool has_account_id = !user_info.account_id.empty();
    std::string acct = has_account_id ? user_info.account_id : user_info.user_id.tenant;
    if(user_info.type == TYPE_ROOT) {
      return rgw::ARN("", "root", acct, true);
    }

    std::string username = has_account_id ? user_info.display_name : user_info.user_id.id;
    std::string path = user_info.path.empty() ? "/" : user_info.path;
    return rgw::ARN(string_cat_reserve(path, username), "user", acct, true);
  }

  std::string get_acct_name() const override { return {}; }
  std::string get_subuser() const override { return subuser; }
  const std::string& get_tenant() const override {
    return user_info.user_id.tenant;
  }
  const std::optional<RGWAccountInfo>& get_account() const override {
    return account;
  }

  void write_ops_log_entry(rgw_log_entry& entry) const override;

  struct Factory {
    virtual ~Factory() {}
    virtual aplptr_t create_apl_local(CephContext* cct,
                                      const req_state* s,
                                      std::unique_ptr<rgw::sal::User> user,
                                      std::optional<RGWAccountInfo> account,
                                      std::vector<IAM::Policy> policies,
                                      const std::string& subuser,
                                      const std::optional<uint32_t>& perm_mask,
                                      const std::string& access_key_id,
                                      bool is_impersonating) const = 0;
    };
};

class RoleApplier : public IdentityApplier {
public:
  struct Role {
    std::string id;
    std::string name;
    std::string path;
    std::string tenant;
    std::optional<RGWAccountInfo> account;
    std::vector<std::string> inline_policies;
    std::vector<std::string> managed_policies;
  };
  struct TokenAttrs {
    rgw_user user_id;
    std::string token_policy;
    std::string role_session_name;
    std::vector<std::string> token_claims;
    std::string token_issued_at;
    std::vector<std::pair<std::string, std::string>> principal_tags;
  };
protected:
  CephContext* const cct;
  rgw::sal::Driver* driver;
  Role role;
  TokenAttrs token_attrs;

public:

  RoleApplier(CephContext* const cct,
               rgw::sal::Driver* driver,
               const Role& role,
               const TokenAttrs& token_attrs)
    : cct(cct),
      driver(driver),
      role(role),
      token_attrs(token_attrs) {}

  ACLOwner get_aclowner() const override;
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override {
    return 0;
  }
  bool is_admin() const override {
    return false;
  }
  bool is_owner_of(const rgw_owner& o) const override;
  bool is_root() const override {
    return false;
  }
  bool is_identity(const Principal& p) const override;
  uint32_t get_perm_mask() const override {
    return RGW_PERM_NONE; 
  }
  void to_str(std::ostream& out) const override;
  auto load_acct_info(const DoutPrefixProvider* dpp) const -> std::unique_ptr<rgw::sal::User> override; /* out */
  uint32_t get_identity_type() const override { return TYPE_ROLE; }

  std::optional<rgw::ARN> get_caller_identity() const override {
    rgw::Partition partition = rgw::Partition::aws;
    rgw::Service service = rgw::Service::sts;
    std::string acct;
    if (role.account && !role.account->id.empty()) {
      acct = role.account->id;
    } else {
      acct = role.tenant;
    }
    std::string resource = "assumed-role" + role.path + role.name + "/" + token_attrs.role_session_name;

    return rgw::ARN(partition, service, "", acct, resource);
  }

  std::string get_acct_name() const override { return {}; }
  std::string get_subuser() const override { return {}; }
  const std::string& get_tenant() const override { return role.tenant; }
  const std::optional<RGWAccountInfo>& get_account() const override {
    return role.account;
  }
  void write_ops_log_entry(rgw_log_entry& entry) const override;

  void modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const override;

  struct Factory {
    virtual ~Factory() {}
    virtual aplptr_t create_apl_role( CephContext* cct,
                                      const req_state* s,
                                      Role role,
                                      TokenAttrs token_attrs,
                                      bool is_impersonating) const = 0;
    };
};

class ServiceIdentity : public Identity {
  const std::string service_id;
public:
  ServiceIdentity(const std::string& s) : service_id(s) {}
  virtual ~ServiceIdentity() = default;

  ACLOwner get_aclowner() const override {
    return {};
  }

  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override {
    return RGW_PERM_NONE;
  }

  bool is_admin() const override {
    return false;
  }

  bool is_owner_of(const rgw_owner& o) const override {
    return false;
  }

  uint32_t get_perm_mask() const override {
    return RGW_PERM_NONE;
  }

  virtual void to_str(std::ostream& out) const override {
    out << "rgw::auth::ServiceIdentity(id=" << service_id << ")";
  }

  bool is_identity(const Principal& p) const override {
    return p.is_service() && p.get_service() == service_id;
  }

  uint32_t get_identity_type() const override {
    return TYPE_RGW;
  }

  std::optional<rgw::ARN> get_caller_identity() const override {
    return std::nullopt;
  }

  std::string get_acct_name() const override {
    return {};
  }

  std::string get_subuser() const override {
    return {};
  }

  const std::string& get_tenant() const override {
    static const std::string no_tenant;
    return no_tenant;
  }

  const std::optional<RGWAccountInfo>& get_account() const override {
    static constexpr std::optional<RGWAccountInfo> no_account;
    return no_account;
  }

  bool is_root() const override {
    return false;
  }
};

/* The anonymous abstract engine. */
class AnonymousEngine : public Engine {
  CephContext* const cct;
  const rgw::auth::LocalApplier::Factory* const apl_factory;

public:
  AnonymousEngine(CephContext* const cct,
                  const rgw::auth::LocalApplier::Factory* const apl_factory)
    : cct(cct),
      apl_factory(apl_factory) {
  }

  const char* get_name() const noexcept override {
    return "rgw::auth::AnonymousEngine";
  }

  Engine::result_t authenticate(const DoutPrefixProvider* dpp, const req_state* s, optional_yield y) const override final;

protected:
  virtual bool is_applicable(const req_state*) const noexcept {
    return true;
  }
};

// A Principal-only identity disconnected from any backends for use in
// testing and utilities.
class PrincipalIdentity : public Identity {
  const Principal id;
public:

  explicit PrincipalIdentity(Principal&& id) : id(std::move(id)) {}

  // These exist to meet the interface requirement but are
  // unimplemented and will `abort()`.
  ACLOwner get_aclowner() const override;
  uint32_t get_perms_from_aclspec(const DoutPrefixProvider* dpp, const aclspec_t& aclspec) const override;
  bool is_admin() const override;
  bool is_owner_of(const rgw_owner& owner) const override;
  bool is_root() const override;
  uint32_t get_perm_mask() const override;
  std::string get_acct_name() const override;
  std::string get_subuser() const override;
  const std::string& get_tenant() const override;
  const std::optional<RGWAccountInfo>& get_account() const override;
  void to_str(std::ostream& out) const override;

  // Predict whether the server would consider this identity to match a
  // policy principal `p`, mirroring the structural matching in
  // rgw::auth::LocalApplier::is_identity (users) and
  // RoleApplier::is_identity (roles and assumed-role sessions) as far as
  // the tool's Principal-only identity model allows.
  bool is_identity(const Principal& p) const override;

  // A role or an assumed-role session evaluates trust policies
  // through the TYPE_ROLE branch of Statement::eval_principal;
  // reflect that so rather than always reporting TYPE_RGW.
  uint32_t get_identity_type() const override;
  std::optional<rgw::ARN> get_caller_identity() const override;
};


} /* namespace auth */
} /* namespace rgw */

template <> struct fmt::formatter<rgw::auth::Identity> : ostream_formatter {};

uint32_t rgw_perms_from_aclspec_default_strategy(
  const std::string& uid,
  const rgw::auth::Identity::aclspec_t& aclspec,
  const DoutPrefixProvider *dpp);
