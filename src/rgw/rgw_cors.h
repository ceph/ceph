// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 eNovance SAS <licensing@enovance.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>
#include <include/types.h>
#include "include/encoding.h" // for WRITE_CLASS_ENCODER()
#include "include/str_list.h"
#include "common/ceph_mutex.h"
#include "common/config_obs.h"

#define RGW_CORS_GET    0x1
#define RGW_CORS_PUT    0x2
#define RGW_CORS_HEAD   0x4
#define RGW_CORS_POST   0x8
#define RGW_CORS_DELETE 0x10
#define RGW_CORS_COPY   0x20
#define RGW_CORS_ALL    (RGW_CORS_GET    |  \
                         RGW_CORS_PUT    |  \
                         RGW_CORS_HEAD   |  \
                         RGW_CORS_POST   |  \
                         RGW_CORS_DELETE |  \
                         RGW_CORS_COPY)

#define CORS_MAX_AGE_INVALID ((uint32_t)-1)

namespace ceph { class Formatter; }

class RGWCORSRule
{
protected:
  uint32_t       max_age;
  uint8_t        allowed_methods;
  std::string         id;
  std::set<std::string> allowed_hdrs; /* If you change this, you need to discard lowercase_allowed_hdrs */
  std::set<std::string> lowercase_allowed_hdrs; /* Not built until needed in RGWCORSRule::is_header_allowed */
  std::set<std::string> allowed_origins;
  std::list<std::string> exposable_hdrs;

public:
  RGWCORSRule() : max_age(CORS_MAX_AGE_INVALID),allowed_methods(0) {}
  RGWCORSRule(std::set<std::string>& o, std::set<std::string>& h,
              std::list<std::string>& e, uint8_t f, uint32_t a)
      :max_age(a),
       allowed_methods(f),
       allowed_hdrs(h),
       allowed_origins(o),
       exposable_hdrs(e) {}
  virtual ~RGWCORSRule() {}

  std::string& get_id() { return id; }
  uint32_t get_max_age() { return max_age; }
  uint8_t get_allowed_methods() { return allowed_methods; }
  bool has_origin(const std::string& s) const { return allowed_origins.contains(s); }

  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(max_age, bl);
    encode(allowed_methods, bl);
    encode(id, bl);
    encode(allowed_hdrs, bl);
    encode(allowed_origins, bl);
    encode(exposable_hdrs, bl);
    ENCODE_FINISH(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(max_age, bl);
    decode(allowed_methods, bl);
    decode(id, bl);
    decode(allowed_hdrs, bl);
    decode(allowed_origins, bl);
    decode(exposable_hdrs, bl);
    DECODE_FINISH(bl);
  }
  static std::list<RGWCORSRule> generate_test_instances();
  static int create_rule(const char *allow_origins, const char *allow_headers,
                  const char *expose_headers, const char* allowed_methods, std::optional<RGWCORSRule>& rule, const char *max_age="");
  bool has_wildcard_origin();
  bool is_origin_present(const char *o);
  void format_exp_headers(std::string& s);
  void erase_origin_if_present(std::string& origin, bool *rule_empty);
  void dump_origins();
  void dump(ceph::Formatter *f) const;
  bool is_header_allowed(const char *hdr, size_t len);
  bool matches_method(const char *req_meth);
  bool matches_preflight_headers(const char *req_hdrs);
  bool matches(const char *origin,
               const char *req_meth,
               const char *req_hdrs);
};
WRITE_CLASS_ENCODER(RGWCORSRule)

class RGWCORSConfiguration
{
  protected:
    std::list<RGWCORSRule> rules;
  public:
    RGWCORSConfiguration() {}
    ~RGWCORSConfiguration() {}

  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(rules, bl);
    ENCODE_FINISH(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(rules, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const;
  std::list<RGWCORSRule>& get_rules() {
    return rules;
  }
  bool is_empty() {
    return rules.empty();
  }
  void get_origins_list(const char *origin, std::list<std::string>& origins);
  RGWCORSRule * host_name_rule(const char *origin);
  RGWCORSRule * match_rule(const char *origin,
                           const char *req_meth,
                           const char *req_hdrs);
  void erase_host_name_rule(std::string& origin);
  void dump();
  void stack_rule(RGWCORSRule& r) {
    rules.push_front(r);    
  }
};
WRITE_CLASS_ENCODER(RGWCORSConfiguration)

/*
 * The global CORS rule described by the rgw_gcors_* options.
 *
 * Those options construct the same rule for every RGW request,
 * so the rule is parsed once at startup and again whenever one of them changes,
 * rather than once per request.
 * The outcome is updated in rgw_gcors_set_on option,
 * which is true only when
 * rgw_gcors_allow_origins, rgw_gcors_allow_headers and rgw_gcors_allow_methods
 * are all set and parse into a usable rule.
 */
class RGWGlobalCORS : public md_config_obs_t {
  CephContext* const cct;
  mutable ceph::shared_mutex rule_lock =
      ceph::make_shared_mutex("RGWGlobalCORS::rule_lock");
  std::optional<RGWCORSRule> rule;

  std::vector<std::string> get_tracked_keys() const noexcept override;
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override;

public:
  explicit RGWGlobalCORS(CephContext* cct) : cct(cct) { recompute(); }

  /* Parse the rgw_gcors_* options of @cct into @rule.
   * Note that @cct is the caller's own config, which is not necessarily what a running RGW has loaded.
   * Config precedence and reparsing the options when they change can make the two differ.
   * To learn what a particular gateway is actually applying, ask that daemon:
   *   ceph --admin-daemon <asok> config get rgw_gcors_set_on
   * Returns 0 on success, -ENOENT if any of the three mandatory options is unset,
   * or -EINVAL if they do not describe a usable CORS rule. */
  static int build_rule(CephContext* cct, std::optional<RGWCORSRule>& rule);

  /* Re-parse the options, updating both the cached rule and rgw_gcors_set_on. */
  void recompute();

  /* Copy the cached rule into @out.
   * Returns false and leaves @out untouched when there is no valid GCORS rule. */
  bool get_rule(std::optional<RGWCORSRule>& out) const;
};

static inline int validate_name_string(std::string_view o) {
  if (o.length() == 0)
    return -1;
  if (o.find_first_of("*") != o.find_last_of("*"))
    return -1;
  return 0;
}

static inline uint8_t get_cors_method_flags(const char *req_meth) {
  uint8_t flags = 0;

  if (strcmp(req_meth, "GET") == 0) flags = RGW_CORS_GET;
  else if (strcmp(req_meth, "POST") == 0) flags = RGW_CORS_POST;
  else if (strcmp(req_meth, "PUT") == 0) flags = RGW_CORS_PUT;
  else if (strcmp(req_meth, "DELETE") == 0) flags = RGW_CORS_DELETE;
  else if (strcmp(req_meth, "HEAD") == 0) flags = RGW_CORS_HEAD;
  else if (strcmp(req_meth, "COPY") == 0) flags = RGW_CORS_COPY;

  return flags;
}

static inline uint8_t get_multi_cors_method_flags(const char *req_meth) {
  uint8_t flags = 0;
  const std::string allowed_methods(req_meth);
  auto apply_flag = [&flags] (std::string_view method) {
    if (method == "GET") flags |= RGW_CORS_GET;
    else if (method == "POST") flags |= RGW_CORS_POST;
    else if (method == "PUT") flags |= RGW_CORS_PUT;
    else if (method == "DELETE") flags |= RGW_CORS_DELETE;
    else if (method == "HEAD") flags |= RGW_CORS_HEAD;
    else if (method == "COPY") flags |= RGW_CORS_COPY;
  };
  ceph::for_each_substr(allowed_methods, ";,= \t", apply_flag);

  return flags;
}
