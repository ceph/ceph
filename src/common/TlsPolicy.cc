// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/TlsPolicy.h"

#include "common/ceph_context.h"
#include "common/config_proxy.h"
#include "common/debug.h"

#define dout_subsys ceph_subsys_context

namespace ceph::tls {

std::vector<std::string> tracked_config_keys()
{
  return {
    "security_profile",
    "tls_min_version",
    "tls_groups",
    "tls_ciphersuites",
    "tls_ciphers",
    "tls_sigalgs",
  };
}

bool is_tracked_config_change(const std::set<std::string>& changed)
{
  return changed.count("security_profile") ||
         changed.count("tls_min_version") ||
         changed.count("tls_groups") ||
         changed.count("tls_ciphersuites") ||
         changed.count("tls_ciphers") ||
         changed.count("tls_sigalgs");
}

bool resolve_named_profile(std::string_view profile_name, Policy& out)
{
  out = Policy{};
  if (profile_name.empty() || profile_name == "default") {
    out.profile = "default";
    return true;
  }
  if (profile_name == "pq-hybrid") {
    out.profile = "pq-hybrid";
    out.groups = "X25519MLKEM768:SecP384r1MLKEM1024:X25519:secp384r1";
    return true;
  }
  if (profile_name == "fips-140-3") {
    out.profile = "fips-140-3";
    out.min_version = "TLSv1.2";
    out.groups = "secp384r1:prime256v1";
    out.ciphersuites = "TLS_AES_256_GCM_SHA384:TLS_AES_128_GCM_SHA256";
    out.ciphers =
        "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:"
        "ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256";
    out.sigalgs =
        "ecdsa_secp384r1_sha384:ecdsa_secp256r1_sha256:"
        "rsa_pss_rsae_sha384:rsa_pss_rsae_sha256";
    return true;
  }
  if (profile_name == "cnsa-2.0-transitional") {
    out.profile = "cnsa-2.0-transitional";
    out.min_version = "TLSv1.3";
    out.groups = "MLKEM1024:SecP384r1MLKEM1024";
    out.ciphersuites = "TLS_AES_256_GCM_SHA384";
    out.sigalgs =
        "mldsa87:ecdsa_secp384r1_sha384:rsa_pss_rsae_sha384:rsa_pkcs1_sha384";
    return true;
  }
  if (profile_name == "cnsa-2.0") {
    out.profile = "cnsa-2.0";
    out.min_version = "TLSv1.3";
    out.groups = "MLKEM1024";
    out.ciphersuites = "TLS_AES_256_GCM_SHA384";
    out.sigalgs = "mldsa87";
    return true;
  }
  out.profile = std::string(profile_name);
  out.valid = false;
  return false;
}

Policy resolve_policy(const ConfigProxy& conf, CephContext* cct)
{
  const auto profile = conf.get_val<std::string>("security_profile");
  const auto min_version = conf.get_val<std::string>("tls_min_version");
  const auto groups = conf.get_val<std::string>("tls_groups");
  const auto ciphersuites = conf.get_val<std::string>("tls_ciphersuites");
  const auto ciphers = conf.get_val<std::string>("tls_ciphers");
  const auto sigalgs = conf.get_val<std::string>("tls_sigalgs");

  if (profile == "custom") {
    Policy p;
    p.profile = "custom";
    p.min_version = min_version;
    p.groups = groups;
    p.ciphersuites = ciphersuites;
    p.ciphers = ciphers;
    p.sigalgs = sigalgs;
    return p;
  }

  Policy p;
  if (!resolve_named_profile(profile, p)) {
    if (cct) {
      lderr(cct) << "ERROR: invalid security_profile: '" << profile << "'" << dendl;
    }
    return p;
  }

  if (cct &&
      (!min_version.empty() || !groups.empty() || !ciphersuites.empty() ||
       !ciphers.empty() || !sigalgs.empty())) {
    ldout(cct, 1) << "WARNING: ignoring individual tls_* options because "
                  << "security_profile is '" << p.profile
                  << "' (set security_profile=custom to use custom TLS options)"
                  << dendl;
  }

  return p;
}

} // namespace ceph::tls
