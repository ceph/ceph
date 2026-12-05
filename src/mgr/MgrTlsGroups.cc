// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MgrTlsGroups.h"

#include <mutex>
#include <utility>
#include <vector>

#include <openssl/bio.h>
#include <openssl/conf.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

#include "common/ceph_context.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_mgr

namespace {

struct HostSysDefState {
  bool captured = false;
  bool ever_applied = false;
  std::vector<std::pair<std::string, std::string>> entries;
};

std::mutex g_tls_groups_mutex;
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

} // namespace

bool apply_mgr_tls_groups(CephContext* cct,
                          const std::string& groups,
                          std::string* err)
{
  std::lock_guard lock(g_tls_groups_mutex);
  capture_host_system_default_locked();

  if (groups.empty() && !g_host_state.ever_applied) {
    return true;
  }

  if (!groups.empty()) {
    if (has_invalid_conf_chars(groups)) {
      if (err) {
        *err = "mgr_tls_groups contains invalid control characters";
      }
      if (cct) {
        lderr(cct) << "openssl rejected mgr_tls_groups: contains invalid control characters"
                   << dendl;
      }
      return false;
    }

    SSL_CTX* probe = SSL_CTX_new(TLS_method());
    if (!probe) {
      ERR_clear_error();
      if (err) {
        *err = "SSL_CTX_new failed while validating mgr_tls_groups";
      }
      if (cct) {
        lderr(cct) << "SSL_CTX_new failed while validating mgr_tls_groups" << dendl;
      }
      return false;
    }
    int ok = SSL_CTX_set1_groups_list(probe, groups.c_str());
    SSL_CTX_free(probe);
    if (ok != 1) {
      ERR_clear_error();
      if (err) {
        *err = "openssl rejected mgr_tls_groups: " + groups;
      }
      if (cct) {
        lderr(cct) << "openssl rejected mgr_tls_groups: " << groups << dendl;
      }
      return false;
    }
  }

  std::string conf_text =
      "ceph_mgr_openssl_init = ceph_mgr_init_sect\n"
      "[ceph_mgr_init_sect]\n"
      "ssl_conf = ceph_mgr_ssl_sect\n"
      "[ceph_mgr_ssl_sect]\n"
      "system_default = ceph_mgr_sysdef_sect\n"
      "[ceph_mgr_sysdef_sect]\n";

  bool wrote_groups = false;
  for (const auto& [k, v] : g_host_state.entries) {
    if (k == "Groups" || k == "Curves") {
      if (!groups.empty()) {
        continue;
      }
      wrote_groups = true;
    }
    if (has_invalid_conf_chars(k) || has_invalid_conf_chars(v)) {
      continue;
    }
    conf_text += k + " = " + v + "\n";
  }

  if (!groups.empty()) {
    conf_text += "Groups = " + groups + "\n";
  } else if (!wrote_groups) {
    conf_text += "Groups = DEFAULT\n";
  }

  CONF* conf = NCONF_new(nullptr);
  BIO* bio = BIO_new_mem_buf(conf_text.data(), static_cast<int>(conf_text.size()));
  long eline = 0;
  int r1 = (conf && bio) ? NCONF_load_bio(conf, bio, &eline) : 0;
  int r2 = (r1 == 1) ? CONF_modules_load(conf, "ceph_mgr_openssl_init", 0) : 0;
  BIO_free(bio);
  NCONF_free(conf);

  if (r1 != 1 || r2 != 1) {
    ERR_clear_error();
    if (err) {
      *err = "failed to apply OpenSSL configuration for mgr_tls_groups: " + groups;
    }
    if (cct) {
      lderr(cct) << "failed to apply OpenSSL configuration for mgr_tls_groups: "
                 << groups << dendl;
    }
    return false;
  }

  g_host_state.ever_applied = true;
  if (cct) {
    ldout(cct, 4) << "applied mgr_tls_groups="
                  << (groups.empty() ? "<default>" : groups) << dendl;
  }
  return true;
}
