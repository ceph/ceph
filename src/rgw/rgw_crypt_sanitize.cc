// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * rgw_crypt_sanitize.cc
 *
 *  Created on: Mar 3, 2017
 *      Author: adam
 */

#include "rgw_common.h"
#include "rgw_crypt_sanitize.h"
#include "rgw_url.h"
#include "boost/algorithm/string/predicate.hpp"

namespace rgw {
namespace crypt_sanitize {
const char* HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY = "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY";
const char* HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY = "HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY";
const char* x_amz_server_side_encryption_customer_key = "x-amz-server-side-encryption-customer-key";
const char* x_amz_copy_source_server_side_encryption_customer_key = "x-amz-copy-source-server-side-encryption-customer-key";
const char* dollar_x_amz_server_side_encryption_customer_key = "$x-amz-server-side-encryption-customer-key";
const char* dollar_x_amz_copy_source_server_side_encryption_customer_key = "$x-amz-copy-source-server-side-encryption-customer-key";
const char* suppression_message = "=suppressed due to key presence=";

std::ostream& operator<<(std::ostream& out, const env& e) {
  if (g_ceph_context->_conf->rgw_crypt_suppress_logs) {
    if (boost::algorithm::iequals(
        e.name,
        HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY) ||
        boost::algorithm::iequals(
        e.name,
        HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY))
    {
      out << suppression_message;
      return out;
    }
    if (boost::algorithm::iequals(e.name, "QUERY_STRING") &&
        (boost::algorithm::ifind_first(
            e.value,
            x_amz_server_side_encryption_customer_key) ||
         boost::algorithm::ifind_first(
            e.value,
            x_amz_copy_source_server_side_encryption_customer_key)))
    {
      out << suppression_message;
      return out;
    }
  }
  // request headers whose value is a credential: swift tokens (X-Storage-*
  // are swift's aliases, which some clients send), the keystone service
  // token, the swift v1 auth key, and the sts session token
  static constexpr std::string_view credential_headers[] = {
    "HTTP_X_AUTH_TOKEN", "HTTP_X_STORAGE_TOKEN", "HTTP_X_SERVICE_TOKEN",
    "HTTP_X_AUTH_KEY", "HTTP_X_STORAGE_PASS", "HTTP_X_AMZ_SECURITY_TOKEN",
  };
  for (const auto& h : credential_headers) {
    if (boost::algorithm::iequals(e.name, h)) {
      out << "****";
      return out;
    }
  }
  if (boost::algorithm::iequals(e.name, "QUERY_STRING")) {
    out << rgw::redact_query(e.value);
    return out;
  }
  if (boost::algorithm::iequals(e.name, "REQUEST_URI")) {
    out << rgw::redacted_target{e.value};
    return out;
  }
  out << e.value;
  return out;
}

std::ostream& operator<<(std::ostream& out, const x_meta_map& x) {
  if (g_ceph_context->_conf->rgw_crypt_suppress_logs &&
      (boost::algorithm::iequals(x.name, x_amz_server_side_encryption_customer_key) ||
       boost::algorithm::iequals(x.name, x_amz_copy_source_server_side_encryption_customer_key)))
  {
    out << suppression_message;
    return out;
  }
  out << x.value;
  return out;
}

std::ostream& operator<<(std::ostream& out, const s3_policy& x) {
  if (g_ceph_context->_conf->rgw_crypt_suppress_logs &&
      (boost::algorithm::iequals(x.name, dollar_x_amz_server_side_encryption_customer_key) ||
       boost::algorithm::iequals(x.name, dollar_x_amz_copy_source_server_side_encryption_customer_key)))
  {
    out << suppression_message;
    return out;
  }
  out << x.value;
  return out;
}

std::ostream& operator<<(std::ostream& out, const auth& x) {
  if (g_ceph_context->_conf->rgw_crypt_suppress_logs &&
      (x.s->info.env->get(HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY, nullptr) != nullptr ||
       x.s->info.env->get(HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY, nullptr) != nullptr))
  {
    out << suppression_message;
    return out;
  }
  out << x.value;
  return out;
}

std::ostream& operator<<(std::ostream& out, const log_content& x) {
  if (g_ceph_context->_conf->rgw_crypt_suppress_logs &&
      (boost::algorithm::ifind_first(x.buf, x_amz_server_side_encryption_customer_key) ||
       boost::algorithm::ifind_first(x.buf, x_amz_copy_source_server_side_encryption_customer_key))) {
    out << suppression_message;
    return out;
  }
  out << x.buf;
  return out;
}

}
}
