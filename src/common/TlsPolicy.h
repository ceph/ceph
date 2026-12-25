// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "include/common_fwd.h"

namespace ceph::tls {

/**
 * Resolved cluster TLS policy produced from `security_profile` (and, when
 * `security_profile == "custom"`, the individual `tls_*` options).
 *
 * Empty strings mean "defer to OpenSSL's default".
 */
struct Policy {
  std::string profile;
  std::string min_version;
  std::string groups;
  std::string ciphersuites;
  std::string ciphers;
  std::string sigalgs;
  bool valid = true;

  bool empty() const {
    return min_version.empty() && groups.empty() &&
           ciphersuites.empty() && ciphers.empty() && sigalgs.empty();
  }

  bool operator==(const Policy&) const = default;
};

/**
 * Return the configuration keys that influence the resolved TLS policy.
 */
std::vector<std::string> tracked_config_keys();

/**
 * Return true if any TLS policy configuration key is present in `changed`.
 */
bool is_tracked_config_change(const std::set<std::string>& changed);

/**
 * Populate `out` for a named security profile (`""`, `"default"`,
 * `"pq-hybrid"`, `"fips-140-3"`, `"cnsa-2.0-transitional"`, `"cnsa-2.0"`).
 * Returns false if `profile_name` is unrecognized (or `"custom"`, which
 * requires reading individual options via `resolve_policy()`).
 */
bool resolve_named_profile(std::string_view profile_name, Policy& out);

/**
 * Resolve the effective TLS policy from Ceph configuration.
 *
 * Strict profile semantics:
 * - Under a named profile (`default`, `pq-hybrid`, `fips-140-3`,
 *   `cnsa-2.0-transitional`, `cnsa-2.0`), individual `tls_*` options are
 *   ignored (and logged as a warning if `cct` is non-null) so profile
 *   guarantees remain auditable.
 * - Under `custom`, the individual `tls_min_version`, `tls_groups`,
 *   `tls_ciphersuites`, `tls_ciphers`, and `tls_sigalgs` options take effect.
 * - An unrecognized `security_profile` sets `Policy::valid = false` so
 *   callers fail closed.
 */
Policy resolve_policy(const ConfigProxy& conf, CephContext* cct = nullptr);

} // namespace ceph::tls
