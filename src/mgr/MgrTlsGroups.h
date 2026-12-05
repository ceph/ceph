// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>

#include "include/common_fwd.h"

/**
 * Configure the process-wide OpenSSL TLS groups default for ceph-mgr (used by
 * Python's ssl.SSLContext across CherryPy HTTPS servers and outbound Python
 * TLS clients).
 *
 * Preserves all non-Groups directives from the host's default OpenSSL
 * system_default section (such as distro crypto-policy CipherString and
 * MinProtocol) and validates non-empty group lists with SSL_CTX_set1_groups_list()
 * before applying. Returns false without modifying active OpenSSL settings if
 * OpenSSL rejects the group list.
 */
bool apply_mgr_tls_groups(CephContext* cct,
                          const std::string& groups,
                          std::string* err = nullptr);
