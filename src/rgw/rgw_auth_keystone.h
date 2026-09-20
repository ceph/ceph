// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string_view>
#include <utility>
#include <boost/optional.hpp>

#include "common/async/call_once.h"
#include "common/web_cache.h"
#include "include/expected.hpp"
#include "rgw_auth.h"
#include "rgw_rest_s3.h"
#include "rgw_common.h"
#include "rgw_keystone.h"

namespace rgw {
namespace auth {
namespace keystone {

/* Dedicated namespace for Keystone-related auth engines. We need it because
 * Keystone offers three different authentication mechanisms (token, EC2 and
 * regular user/pass). RadosGW actually does support the first two. */

class TokenEngine : public rgw::auth::Engine {
  CephContext* const cct;

  using acl_strategy_t = rgw::auth::RemoteApplier::acl_strategy_t;
  using auth_info_t = rgw::auth::RemoteApplier::AuthInfo;
  using result_t = rgw::auth::Engine::result_t;
  using token_envelope_t = rgw::keystone::TokenEnvelope;

  const rgw::auth::TokenExtractor* const auth_token_extractor;
  const rgw::auth::TokenExtractor* const service_token_extractor;
  const rgw::auth::RemoteApplier::Factory* const apl_factory;
  rgw::keystone::Config& config;
  rgw::keystone::TokenCache& token_cache;

  /* Helper methods. */
  bool is_applicable(const std::string& token) const noexcept;

  boost::optional<token_envelope_t>
  get_from_keystone(const DoutPrefixProvider* dpp,
                    const std::string& token,
                    bool allow_expired,
                    optional_yield y) const;

  acl_strategy_t get_acl_strategy(const token_envelope_t& token) const;
  auth_info_t get_creds_info(const token_envelope_t& token) const noexcept;
  result_t authenticate(const DoutPrefixProvider* dpp,
                        const std::string& token,
                        const std::string& service_token,
                        const req_state* s,
                        optional_yield y) const;

public:
  TokenEngine(CephContext* const cct,
              const rgw::auth::TokenExtractor* const auth_token_extractor,
              const rgw::auth::TokenExtractor* const service_token_extractor,
              const rgw::auth::RemoteApplier::Factory* const apl_factory,
              rgw::keystone::Config& config,
              rgw::keystone::TokenCache& token_cache)
    : cct(cct),
      auth_token_extractor(auth_token_extractor),
      service_token_extractor(service_token_extractor),
      apl_factory(apl_factory),
      config(config),
      token_cache(token_cache) {
  }

  const char* get_name() const noexcept override {
    return "rgw::auth::keystone::TokenEngine";
  }

  result_t authenticate(const DoutPrefixProvider* dpp, const req_state* const s,
			optional_yield y) const override {
    return authenticate(dpp, auth_token_extractor->get_token(s),
                        service_token_extractor->get_token(s), s, y);
  }
}; /* class TokenEngine */

class SecretCache {
  using token_envelope_t = rgw::keystone::TokenEnvelope;

public:
  struct secret_entry {
    token_envelope_t token;
    boost::optional<std::string> secret;
    utime_t expires;
  };
  using result_t = tl::expected<secret_entry, int>;
  using FetchFn = std::function<result_t()>;
  using VerifyFn = std::function<bool(const std::string& secret)>;

private:
  using value_t = ceph::async::once_result<result_t>;
  using value_ptr = std::shared_ptr<value_t>;

  const boost::intrusive_ptr<CephContext> cct;
  const size_t max;

  webcache::WebCache<std::string, value_t> cache;

  // requests keystone has not answered yet. they stay out of the cache
  // so an unknown access key cannot evict a validated entry
  ceph::mutex lock = ceph::make_mutex("rgw::auth::keystone::SecretCache");
  std::map<std::string, value_ptr> inflight;

  const utime_t s3_token_expiry_length;

  value_ptr lookup_or_insert(const std::string& access_key_id) {
    if (auto cached = cache.lookup(access_key_id)) {
      return std::move(*cached);
    }
    std::lock_guard l{lock};
    if (auto i = inflight.find(access_key_id); i != inflight.end()) {
      return i->second;
    }
    // the request may have been answered since the lookup above
    if (auto cached = cache.lookup(access_key_id)) {
      return std::move(*cached);
    }
    return inflight[access_key_id] = std::make_shared<value_t>();
  }
  void retire(const std::string& access_key_id) {
    std::lock_guard l{lock};
    inflight.erase(access_key_id);
  }
  void remove(const std::string& access_key_id, const value_ptr& value) {
    cache.remove_if(access_key_id, value);
  }
  void add(const std::string& access_key_id, value_ptr value) {
    if (max > 0) {
      cache.add(access_key_id, std::move(value));
    }
  }
  // swap a cached entry for a newer one. the lock keeps a miss from
  // slipping in between
  void replace(const std::string& access_key_id, const value_ptr& old,
               value_ptr fresh) {
    std::lock_guard l{lock};
    cache.remove_if(access_key_id, old);
    add(access_key_id, std::move(fresh));
  }

public:
  SecretCache(CephContext* cct, size_t max)
    : cct(cct),
      max(max),
      cache(cct, "keystone-secret-cache", max),
      s3_token_expiry_length(cct->_conf->rgw_keystone_token_cache_ttl, 0) {
  }

  SecretCache(const SecretCache&) = delete;
  void operator=(const SecretCache&) = delete;

  static SecretCache& get_instance() {
    /* In C++11 this is thread safe. */
    static SecretCache instance(g_ceph_context,
                                g_ceph_context->_conf->rgw_keystone_token_cache_size);
    return instance;
  }

  // return the cached secret if verify() accepts it, otherwise fetch it.
  // concurrent misses share one fetch
  result_t get(const std::string& access_key_id, const FetchFn& fetch,
               const VerifyFn& verify, optional_yield y);

  utime_t expiry() const {
    return ceph_clock_now() + s3_token_expiry_length;
  }
}; /* class SecretCache */

class EC2Engine : public rgw::auth::s3::AWSEngine {
  using acl_strategy_t = rgw::auth::RemoteApplier::acl_strategy_t;
  using auth_info_t = rgw::auth::RemoteApplier::AuthInfo;
  using result_t = rgw::auth::Engine::result_t;
  using token_envelope_t = rgw::keystone::TokenEnvelope;

  const rgw::auth::RemoteApplier::Factory* const apl_factory;
  rgw::keystone::Config& config;
  rgw::keystone::TokenCache& token_cache;
  rgw::auth::keystone::SecretCache& secret_cache;

  /* Helper methods. */
  acl_strategy_t get_acl_strategy(const token_envelope_t& token) const;
  auth_info_t get_creds_info(const token_envelope_t& token,
                             const std::string& access_key_id
                            ) const noexcept;
  std::pair<boost::optional<token_envelope_t>, int>
  get_from_keystone(const DoutPrefixProvider* dpp,
                    const std::string_view& access_key_id,
                    const std::string& string_to_sign,
                    const std::string_view& signature,
                    optional_yield y) const;

  SecretCache::result_t
  get_access_token(const DoutPrefixProvider* dpp,
                   const std::string_view& access_key_id,
                   const std::string& string_to_sign,
                   const std::string_view& signature,
		   const signature_factory_t& signature_factory,
                   bool ignore_signature,
                   optional_yield y) const;
  result_t authenticate(const DoutPrefixProvider* dpp,
                        const std::string_view& access_key_id,
                        const std::string_view& signature,
                        const std::string_view& session_token,
                        const string_to_sign_t& string_to_sign,
                        const signature_factory_t& signature_factory,
                        const completer_factory_t& completer_factory,
                        const req_state* s,
			optional_yield y) const override;
  auto get_secret_from_keystone(const DoutPrefixProvider* dpp,
                                const std::string& user_id,
                                const std::string_view& access_key_id,
                                optional_yield y) const
      -> boost::optional<std::string>;
public:
  EC2Engine(CephContext* const cct,
            const rgw::auth::s3::AWSEngine::VersionAbstractor* const ver_abstractor,
            const rgw::auth::RemoteApplier::Factory* const apl_factory,
            rgw::keystone::Config& config,
            /* The token cache is used ONLY for the retrieving admin token.
             * Due to the architecture of AWS Auth S3 credentials cannot be
             * cached at all. */
            rgw::keystone::TokenCache& token_cache,
	    rgw::auth::keystone::SecretCache& secret_cache)
    : AWSEngine(cct, *ver_abstractor),
      apl_factory(apl_factory),
      config(config),
      token_cache(token_cache),
      secret_cache(secret_cache) {
  }

  using AWSEngine::authenticate;

  const char* get_name() const noexcept override {
    return "rgw::auth::keystone::EC2Engine";
  }

}; /* class EC2Engine */

}; /* namespace keystone */
}; /* namespace auth */
}; /* namespace rgw */
