// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/TlsOpenSSL.h"

#include <mutex>
#include <utility>
#include <vector>

#include <openssl/bio.h>
#include <openssl/conf.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include "common/ceph_context.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_context

namespace ceph::tls {

namespace {

struct HostSysDefState {
  bool captured = false;
  bool ever_applied = false;
  std::vector<std::pair<std::string, std::string>> entries;
};

std::mutex g_tls_sysdef_mutex;
HostSysDefState g_host_state;

void capture_host_system_default_locked()
{
  if (g_host_state.captured) {
    return;
  }
  g_host_state.captured = true;

  OPENSSL_init_ssl(0, nullptr);

  char* cfg_path = CONF_get1_default_config_file();
  if (!cfg_path) {
    return;
  }

  CONF* conf = NCONF_new(nullptr);
  long eline = 0;
  if (conf && NCONF_load(conf, cfg_path, &eline) == 1) {
    const char* init_sect = NCONF_get_string(conf, nullptr, "openssl_conf");
    if (init_sect) {
      const char* ssl_sect = NCONF_get_string(conf, init_sect, "ssl_conf");
      if (ssl_sect) {
        const char* sys_def = NCONF_get_string(conf, ssl_sect, "system_default");
        if (sys_def) {
          STACK_OF(CONF_VALUE)* vals = NCONF_get_section(conf, sys_def);
          if (vals) {
            for (int i = 0; i < sk_CONF_VALUE_num(vals); ++i) {
              CONF_VALUE* v = sk_CONF_VALUE_value(vals, i);
              if (v && v->name && v->value) {
                g_host_state.entries.emplace_back(v->name, v->value);
              }
            }
          }
        }
      }
    }
  }
  NCONF_free(conf);
  OPENSSL_free(cfg_path);
  ERR_clear_error();
}

bool has_invalid_conf_chars(const std::string& s)
{
  for (unsigned char c : s) {
    if (c == '\r' || c == '\n' || c == '\0') {
      return true;
    }
  }
  return false;
}

bool fail_policy(CephContext* cct,
                 std::string* err,
                 const std::string& msg)
{
  ERR_clear_error();
  if (err) {
    *err = msg;
  }
  if (cct) {
    lderr(cct) << msg << dendl;
  }
  return false;
}

} // namespace

bool parse_min_version(std::string_view version, int& out_proto)
{
  if (version.empty() || version == "DEFAULT") {
    out_proto = 0;
    return true;
  }
  if (version == "TLSv1.2") {
    out_proto = TLS1_2_VERSION;
    return true;
  }
  if (version == "TLSv1.3") {
    out_proto = TLS1_3_VERSION;
    return true;
  }
  return false;
}

bool apply_openssl_policy(SSL_CTX* ctx,
                          const Policy& policy,
                          std::string* err)
{
  if (!policy.valid) {
    if (err) {
      *err = "invalid security_profile: " + policy.profile;
    }
    return false;
  }
  if (policy.empty()) {
    return true;
  }
  if (!ctx) {
    if (err) {
      *err = "null SSL_CTX";
    }
    return false;
  }

  if (!policy.min_version.empty()) {
    int proto = 0;
    if (!parse_min_version(policy.min_version, proto)) {
      if (err) {
        *err = "invalid tls_min_version: " + policy.min_version;
      }
      return false;
    }
    if (proto != 0 && SSL_CTX_set_min_proto_version(ctx, proto) != 1) {
      if (err) {
        *err = "openssl rejected tls_min_version: " + policy.min_version;
      }
      return false;
    }
  }

  if (!policy.groups.empty()) {
    if (SSL_CTX_set1_groups_list(ctx, policy.groups.c_str()) != 1) {
      if (err) {
        *err = "openssl rejected tls_groups: " + policy.groups;
      }
      return false;
    }
  }

  if (!policy.ciphersuites.empty() && policy.ciphersuites != "DEFAULT") {
    if (SSL_CTX_set_ciphersuites(ctx, policy.ciphersuites.c_str()) != 1) {
      if (err) {
        *err = "openssl rejected tls_ciphersuites: " + policy.ciphersuites;
      }
      return false;
    }
  }

  if (!policy.ciphers.empty() && policy.ciphers != "DEFAULT") {
    if (SSL_CTX_set_cipher_list(ctx, policy.ciphers.c_str()) != 1) {
      if (err) {
        *err = "openssl rejected tls_ciphers: " + policy.ciphers;
      }
      return false;
    }
  }

  if (!policy.sigalgs.empty() && policy.sigalgs != "DEFAULT") {
    if (SSL_CTX_set1_sigalgs_list(ctx, policy.sigalgs.c_str()) != 1) {
      if (err) {
        *err = "openssl rejected tls_sigalgs: " + policy.sigalgs;
      }
      return false;
    }
  }

  return true;
}

bool apply_openssl_system_default_policy(CephContext* cct,
                                         const Policy& policy,
                                         std::string* err)
{
  std::lock_guard lock(g_tls_sysdef_mutex);
  capture_host_system_default_locked();

  if (!policy.valid) {
    return fail_policy(cct, err,
                       "invalid security_profile: " + policy.profile);
  }

  if (policy.empty() && !g_host_state.ever_applied) {
    return true;
  }

  if (has_invalid_conf_chars(policy.groups)) {
    return fail_policy(cct, err,
                       "openssl rejected tls_groups: contains invalid control characters");
  }
  if (has_invalid_conf_chars(policy.ciphersuites)) {
    return fail_policy(cct, err,
                       "openssl rejected tls_ciphersuites: contains invalid control characters");
  }
  if (has_invalid_conf_chars(policy.ciphers)) {
    return fail_policy(cct, err,
                       "openssl rejected tls_ciphers: contains invalid control characters");
  }
  if (has_invalid_conf_chars(policy.sigalgs)) {
    return fail_policy(cct, err,
                       "openssl rejected tls_sigalgs: contains invalid control characters");
  }
  if (has_invalid_conf_chars(policy.min_version)) {
    return fail_policy(cct, err,
                       "openssl rejected tls_min_version: contains invalid control characters");
  }

  if (!policy.empty()) {
    SSL_CTX* probe = SSL_CTX_new(TLS_method());
    if (!probe) {
      return fail_policy(cct, err,
                         "SSL_CTX_new failed while validating TLS policy");
    }
    std::string probe_err;
    bool ok = apply_openssl_policy(probe, policy, &probe_err);
    SSL_CTX_free(probe);
    if (!ok) {
      return fail_policy(cct, err, probe_err);
    }
  }

  std::string conf_text =
      "ceph_openssl_init = ceph_init_sect\n"
      "[ceph_init_sect]\n"
      "ssl_conf = ceph_ssl_sect\n"
      "[ceph_ssl_sect]\n"
      "system_default = ceph_sysdef_sect\n"
      "[ceph_sysdef_sect]\n";

  const bool set_groups = !policy.groups.empty();
  const bool set_ciphersuites = !policy.ciphersuites.empty() && policy.ciphersuites != "DEFAULT";
  const bool set_ciphers = !policy.ciphers.empty() && policy.ciphers != "DEFAULT";
  const bool set_sigalgs = !policy.sigalgs.empty() && policy.sigalgs != "DEFAULT";
  const bool set_min_version = !policy.min_version.empty() && policy.min_version != "DEFAULT";

  bool wrote_groups = false;
  for (const auto& [k, v] : g_host_state.entries) {
    if (k == "Groups" || k == "Curves") {
      if (set_groups) {
        continue;
      }
      wrote_groups = true;
    }
    if (k == "Ciphersuites" && set_ciphersuites) {
      continue;
    }
    if (k == "CipherString" && set_ciphers) {
      continue;
    }
    if (k == "SignatureAlgorithms" && set_sigalgs) {
      continue;
    }
    if ((k == "MinProtocol" || k == "TLS.MinProtocol") && set_min_version) {
      continue;
    }
    if (has_invalid_conf_chars(k) || has_invalid_conf_chars(v)) {
      continue;
    }
    conf_text += k + " = " + v + "\n";
  }

  if (set_groups) {
    conf_text += "Groups = " + policy.groups + "\n";
  } else if (!wrote_groups) {
    // OpenSSL rejects an empty system_default section; emit a neutral default
    // directive so CONF_modules_load clears any previously applied overrides.
    conf_text += "Groups = DEFAULT\n";
  }
  if (set_min_version) {
    conf_text += "MinProtocol = " + policy.min_version + "\n";
  }
  if (set_ciphersuites) {
    conf_text += "Ciphersuites = " + policy.ciphersuites + "\n";
  }
  if (set_ciphers) {
    conf_text += "CipherString = " + policy.ciphers + "\n";
  }
  if (set_sigalgs) {
    conf_text += "SignatureAlgorithms = " + policy.sigalgs + "\n";
  }

  CONF* conf = NCONF_new(nullptr);
  BIO* bio = BIO_new_mem_buf(conf_text.data(), static_cast<int>(conf_text.size()));
  long eline = 0;
  int r1 = (conf && bio) ? NCONF_load_bio(conf, bio, &eline) : 0;
  int r2 = (r1 == 1) ? CONF_modules_load(conf, "ceph_openssl_init", 0) : 0;
  BIO_free(bio);
  NCONF_free(conf);

  if (r1 != 1 || r2 != 1) {
    return fail_policy(cct, err,
                       "failed to apply OpenSSL configuration for TLS policy");
  }

  g_host_state.ever_applied = true;
  if (cct) {
    ldout(cct, 4) << "applied TLS policy profile="
                  << (policy.profile.empty() ? "default" : policy.profile)
                  << " min_version="
                  << (policy.min_version.empty() ? "<default>" : policy.min_version)
                  << " groups="
                  << (policy.groups.empty() ? "<default>" : policy.groups)
                  << " ciphersuites="
                  << (policy.ciphersuites.empty() ? "<default>" : policy.ciphersuites)
                  << " ciphers="
                  << (policy.ciphers.empty() ? "<default>" : policy.ciphers)
                  << " sigalgs="
                  << (policy.sigalgs.empty() ? "<default>" : policy.sigalgs)
                  << dendl;
  }
  return true;
}

} // namespace ceph::tls
