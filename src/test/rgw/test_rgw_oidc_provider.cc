// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_oidc_provider.h"

#include <string>

#include <gtest/gtest.h>

namespace {

RGWOIDCProviderInfo provider(std::string url)
{
  RGWOIDCProviderInfo info;
  info.provider_url = std::move(url);
  return info;
}

} // anonymous namespace

TEST(OIDCProviderIssuer, ExactUrl)
{
  EXPECT_TRUE(is_oidc_provider_issuer(provider("https://idp.example.com"),
                                      "https://idp.example.com"));
  EXPECT_TRUE(is_oidc_provider_issuer(provider("https://idp.example.com/"),
                                      "https://idp.example.com/"));
  EXPECT_TRUE(is_oidc_provider_issuer(
      provider("https://idp.example.com:8443/realms/corp"),
      "https://idp.example.com:8443/realms/corp"));
  EXPECT_TRUE(is_oidc_provider_issuer(
      provider("http://localhost:8080/auth/realms/demo"),
      "http://localhost:8080/auth/realms/demo"));
}

TEST(OIDCProviderIssuer, OtherHost)
{
  const auto p = provider("https://idp.example.com");
  EXPECT_FALSE(is_oidc_provider_issuer(p, "https://idp.example.net"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "https://idp.example.com.example.net"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "www.idp.example.com"));
}

TEST(OIDCProviderIssuer, OtherPath)
{
  const auto p = provider("https://idp.example.com/realms/corp");
  EXPECT_FALSE(is_oidc_provider_issuer(p, "https://idp.example.com/realms/corp2"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "https://idp.example.com/realms"));
}

TEST(OIDCProviderIssuer, OtherScheme)
{
  const auto p = provider("https://idp.example.com");
  EXPECT_FALSE(is_oidc_provider_issuer(p, "http://idp.example.com"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "idp.example.com"));
  EXPECT_FALSE(is_oidc_provider_issuer(provider("http://idp.example.com"),
                                       "https://idp.example.com"));
}

TEST(OIDCProviderIssuer, NoOtherDifference)
{
  const auto p = provider("https://idp.example.com");
  EXPECT_FALSE(is_oidc_provider_issuer(p, "https://idp.example.com/"));
  EXPECT_FALSE(is_oidc_provider_issuer(provider("https://idp.example.com/"),
                                       "https://idp.example.com"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "https://IDP.example.com"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "HTTPS://idp.example.com"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "https://idp.example.com:443"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "https://user@idp.example.com"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "https://idp%2Eexample.com"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, ""));
}

// A registered url must name its scheme.
TEST(OIDCProviderIssuer, RegisteredWithoutScheme)
{
  const auto p = provider("idp.example.com");
  EXPECT_FALSE(is_oidc_provider_issuer(p, "https://idp.example.com"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "http://idp.example.com"));
  EXPECT_FALSE(is_oidc_provider_issuer(p, "idp.example.com"));
  EXPECT_FALSE(is_oidc_provider_issuer(provider("www.idp.example.com"),
                                       "https://idp.example.com"));
}

// A token without iss matches no provider.
TEST(OIDCProviderIssuer, TokenWithoutIssuer)
{
  EXPECT_FALSE(is_oidc_provider_issuer(provider("https://idp.example.com"), ""));
}
