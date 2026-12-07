// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <openssl/ssl.h>
#include <string>
#include <string_view>

#include "common/TlsPolicy.h"

namespace ceph::tls {

/**
 * Parse a TLS minimum protocol version string into an OpenSSL protocol constant.
 * Empty string and "DEFAULT" map to 0 (defer to OpenSSL default).
 * Returns false if the version string is not recognized.
 */
bool parse_min_version(std::string_view version, int& out_proto);

/**
 * Apply a resolved TLS policy to an OpenSSL SSL_CTX.
 * Returns true on success; on failure sets *err (if non-null) and returns false.
 */
bool apply_openssl_policy(SSL_CTX* ctx,
                          const Policy& policy,
                          std::string* err = nullptr);

/**
 * Configure the process-wide OpenSSL `system_default` TLS policy via
 * `CONF_modules_load()` (used by daemons such as `ceph-mgr` where Python's
 * `ssl.SSLContext` does not expose `SSL_CTX_set1_groups_list()` or
 * `SSL_CTX_set1_sigalgs_list()`).
 *
 * Preserves all non-overridden directives from the host's default OpenSSL
 * `system_default` section (such as distro crypto-policies) and atomically
 * validates all non-empty fields on a probe SSL_CTX before applying.
 * Returns false without modifying active OpenSSL settings if validation fails.
 */
bool apply_openssl_system_default_policy(CephContext* cct,
                                         const Policy& policy,
                                         std::string* err = nullptr);

} // namespace ceph::tls
