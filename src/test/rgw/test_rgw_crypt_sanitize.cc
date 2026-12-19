// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_crypt_sanitize.h"

#include <sstream>
#include <string>
#include <string_view>

#include <gtest/gtest.h>

namespace {
std::string print_env(std::string_view name, std::string_view value)
{
  std::ostringstream out;
  out << rgw::crypt_sanitize::env{name, value};
  return out.str();
}
} // anonymous namespace

TEST(CryptSanitizeEnv, CredentialHeadersAreMasked)
{
  for (const char* name : {
         "HTTP_X_AUTH_TOKEN",
         "HTTP_X_STORAGE_TOKEN",
         "HTTP_X_SERVICE_TOKEN",
         "HTTP_X_AUTH_KEY",
         "HTTP_X_STORAGE_PASS",
         "HTTP_X_AMZ_SECURITY_TOKEN",
       }) {
    EXPECT_EQ("****", print_env(name, "AUTH_tk0123456789abcdef")) << name;
  }
}

TEST(CryptSanitizeEnv, OtherHeadersArePrinted)
{
  for (const char* name : {
         "HTTP_X_AUTH_USER",
         "HTTP_HOST",
         "HTTP_AUTHORIZATION",
         "HTTP_X_AMZ_DATE",
       }) {
    EXPECT_EQ("value", print_env(name, "value")) << name;
  }
}

TEST(CryptSanitizeEnv, QueryIsRedacted)
{
  EXPECT_EQ("uid=u1&secret-key=****",
            print_env("QUERY_STRING", "uid=u1&secret-key=s3cr3t"));
  EXPECT_EQ("/admin/user?uid=u1&secret-key=****",
            print_env("REQUEST_URI", "/admin/user?uid=u1&secret-key=s3cr3t"));
}

TEST(CryptSanitizeEnv, CustomerKeyIsSuppressed)
{
  EXPECT_EQ("=suppressed due to key presence=",
            print_env("HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY", "a2V5"));
}
