// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_url.h"
#include <sstream>
#include <string>
#include <string_view>
#include <vector>
#include <gtest/gtest.h>

using namespace rgw;

TEST(TestURL, SimpleAuthority)
{
    std::string host;
    std::string user;
    std::string password;
    const std::string url = "http://example.com";
    ASSERT_TRUE(parse_url_authority(url, host, user, password));
    ASSERT_TRUE(user.empty());
    ASSERT_TRUE(password.empty());
    EXPECT_STREQ(host.c_str(), "example.com"); 
}

TEST(TestURL, SimpleAuthority_1)
{
    std::string host;
    std::string user;
    std::string password;
    const std::string url = "http://example.com/";
    ASSERT_TRUE(parse_url_authority(url, host, user, password));
    ASSERT_TRUE(user.empty());
    ASSERT_TRUE(password.empty());
    EXPECT_STREQ(host.c_str(), "example.com");
}

TEST(TestURL, IPAuthority)
{
    std::string host;
    std::string user;
    std::string password;
    const std::string url = "http://1.2.3.4";
    ASSERT_TRUE(parse_url_authority(url, host, user, password));
    ASSERT_TRUE(user.empty());
    ASSERT_TRUE(password.empty());
    EXPECT_STREQ(host.c_str(), "1.2.3.4"); 
}

TEST(TestURL, IPv6Authority)
{
    std::string host;
    std::string user;
    std::string password;
    const std::string url = "http://[FE80:CD00:0000:0CDE:1257:0000:211E:729C]";
    ASSERT_TRUE(parse_url_authority(url, host, user, password));
    ASSERT_TRUE(user.empty());
    ASSERT_TRUE(password.empty());
    EXPECT_STREQ(host.c_str(), "[FE80:CD00:0000:0CDE:1257:0000:211E:729C]");
}

TEST(TestURL, AuthorityWithUserinfo)
{
    std::string host;
    std::string user;
    std::string password;
    const std::string url = "https://user:password@example.com";
    ASSERT_TRUE(parse_url_authority(url, host, user, password));
    EXPECT_STREQ(host.c_str(), "example.com"); 
    EXPECT_STREQ(user.c_str(), "user"); 
    EXPECT_STREQ(password.c_str(), "password"); 
}

TEST(TestURL, AuthorityWithPort)
{
    std::string host;
    std::string user;
    std::string password;
    const std::string url = "http://user:password@example.com:1234";
    ASSERT_TRUE(parse_url_authority(url, host, user, password));
    EXPECT_STREQ(host.c_str(), "example.com:1234"); 
    EXPECT_STREQ(user.c_str(), "user"); 
    EXPECT_STREQ(password.c_str(), "password"); 
}

TEST(TestURL, DifferentSchema)
{
    std::string host;
    std::string user;
    std::string password;
    const std::string url = "kafka://example.com";
    ASSERT_TRUE(parse_url_authority(url, host, user, password));
    ASSERT_TRUE(user.empty());
    ASSERT_TRUE(password.empty());
    EXPECT_STREQ(host.c_str(), "example.com"); 
}

TEST(TestURL, InvalidUrl)
{
  std::string host, user, password;
  EXPECT_FALSE(parse_url_authority("not a valid url", host, user, password));
}

TEST(TestURL, EmptyString)
{
  std::string host, user, password;
  EXPECT_FALSE(parse_url_authority("", host, user, password));
}

TEST(TestURL, MalformedScheme)
{
  std::string host, user, password;
  EXPECT_FALSE(
      parse_url_authority("ht!tp://example.com", host, user, password));
}

TEST(TestURL, InvalidCharactersInHost)
{
  std::string host, user, password;
  EXPECT_FALSE(
      parse_url_authority("http://exa mple.com", host, user, password));
}

TEST(TestURL, MissingScheme)
{
  std::string host, user, password;
  EXPECT_FALSE(parse_url_authority("example.com", host, user, password));
}

TEST(TestURL, SpecialCharactersInUserinfo)
{
  std::string host, user, password;
  EXPECT_FALSE(
      parse_url_authority(
          "http://us er:pass@example.com", host, user, password));
}

TEST(TestURL, WithPath)
{
    std::string host;
    std::string user;
    std::string password;
    const std::string url = "amqps://www.example.com:1234/vhost_name";
    ASSERT_TRUE(parse_url_authority(url, host, user, password));
}


TEST(TestURL, HostPortDefault)
{
  std::string host;
  uint16_t port = 0;
  ASSERT_TRUE(parse_url_host_port("https://example.com/.well-known/jwks", host, port, 443));
  EXPECT_EQ("example.com", host);
  EXPECT_EQ(443, port);
}

TEST(TestURL, HostPortExplicit)
{
  std::string host;
  uint16_t port = 0;
  ASSERT_TRUE(parse_url_host_port("https://kubernetes.example.com:6443/openid/v1/jwks", host, port, 443));
  EXPECT_EQ("kubernetes.example.com", host);
  EXPECT_EQ(6443, port);
}

TEST(TestURL, HostPortExplicitDefault)
{
  std::string host;
  uint16_t port = 0;
  ASSERT_TRUE(parse_url_host_port("https://example.com:443/", host, port, 443));
  EXPECT_EQ("example.com", host);
  EXPECT_EQ(443, port);
}

TEST(TestURL, HostPortIPv6)
{
  std::string host;
  uint16_t port = 0;
  ASSERT_TRUE(parse_url_host_port("https://[fe80::1]:6443/openid/v1/jwks", host, port, 443));
  EXPECT_EQ("fe80::1", host);
  EXPECT_EQ(6443, port);
}

TEST(TestURL, HostPortUserinfo)
{
  std::string host;
  uint16_t port = 0;
  ASSERT_TRUE(parse_url_host_port("https://user:pass@example.com:8443", host, port, 443));
  EXPECT_EQ("example.com", host);
  EXPECT_EQ(8443, port);
}

TEST(TestURL, HostPortInvalid)
{
  std::string host;
  uint16_t port = 0;
  EXPECT_FALSE(parse_url_host_port("", host, port, 443));
  EXPECT_FALSE(parse_url_host_port("example.com:6443/jwks", host, port, 443));
  EXPECT_FALSE(parse_url_host_port("https:///", host, port, 443));
  EXPECT_FALSE(parse_url_host_port("not a url", host, port, 443));
}

namespace {
std::string redact_target(std::string_view target)
{
  std::ostringstream out;
  out << redacted_target{target};
  return out.str();
}
} // anonymous namespace

TEST(TestURL, ForEachQueryParam)
{
  // the split RGWHTTPArgs::parse() relies on
  const auto split = [] (std::string_view query) {
    std::vector<std::string_view> params;
    for_each_query_param(query, [&params] (std::string_view p) {
      params.push_back(p);
    });
    return params;
  };
  using v = std::vector<std::string_view>;
  EXPECT_EQ(v{}, split(""));
  EXPECT_EQ(v{""}, split("?"));
  EXPECT_EQ(v{"a=1"}, split("a=1"));
  EXPECT_EQ(v{"a=1"}, split("?a=1"));
  EXPECT_EQ((v{"?a=1", "", "b"}), split("??a=1&&b"));
  EXPECT_EQ((v{"a", ""}), split("a&"));
}

TEST(TestURL, SensitiveQueryParam)
{
  EXPECT_TRUE(is_sensitive_query_param("secret-key"));
  EXPECT_TRUE(is_sensitive_query_param("Secret-Key"));
  EXPECT_TRUE(is_sensitive_query_param("WebIdentityToken"));
  EXPECT_TRUE(is_sensitive_query_param("x-amz-security-token"));
  EXPECT_TRUE(is_sensitive_query_param("X-Amz-Security-Token"));
  EXPECT_TRUE(is_sensitive_query_param("password"));
  EXPECT_TRUE(is_sensitive_query_param("ssl-key-password"));
  EXPECT_TRUE(is_sensitive_query_param("Password"));
  EXPECT_FALSE(is_sensitive_query_param("access-key"));
  EXPECT_FALSE(is_sensitive_query_param("generate-secret"));
  EXPECT_FALSE(is_sensitive_query_param("key-type"));
  EXPECT_FALSE(is_sensitive_query_param("x-amz-credential"));
  EXPECT_FALSE(is_sensitive_query_param("x-amz-signature"));
  EXPECT_FALSE(is_sensitive_query_param("Signature"));
  EXPECT_FALSE(is_sensitive_query_param("temp_url_sig"));
  EXPECT_FALSE(is_sensitive_query_param(""));
}

TEST(TestURL, RedactDoubleQuestionMark)
{
  // RGWHTTPArgs::parse() skips the query's own leading '?', so it reads
  // secret-key here
  EXPECT_EQ("/admin/user??secret-key=****",
            redact_target("/admin/user??secret-key=s3cr3t"));
  EXPECT_EQ("?secret-key=****&uid=u1", redact_query("?secret-key=s3cr3t&uid=u1"));
}

TEST(TestURL, RedactAdminOpsTarget)
{
  EXPECT_EQ("/admin/user?access-key=AKID&format=json&secret-key=****&uid=u1",
            redact_target("/admin/user?access-key=AKID&format=json&secret-key=s3cr3t&uid=u1"));
  EXPECT_EQ("/admin/user?key&uid=u1&secret-key=****",
            redact_target("/admin/user?key&uid=u1&secret-key=s3cr3t"));
  EXPECT_EQ("/admin/user?secret-key=****&secret-key=****",
            redact_target("/admin/user?secret-key=one&secret-key=two"));
}

TEST(TestURL, RedactOtherSensitiveParams)
{
  EXPECT_EQ("/?Action=AssumeRoleWithWebIdentity&WebIdentityToken=****&RoleArn=arn",
            redact_target("/?Action=AssumeRoleWithWebIdentity&WebIdentityToken=eyJ0.eyJ1.c2ln&RoleArn=arn"));
  EXPECT_EQ("/?Action=CreateTopic&password=****&ssl-key-password=****",
            redact_target("/?Action=CreateTopic&password=pw1&ssl-key-password=pw2"));
  EXPECT_EQ("/bucket/obj?X-Amz-Credential=ASIA%2F20261201%2Fus-east-1%2Fs3%2Faws4_request"
            "&X-Amz-Security-Token=****&X-Amz-Signature=0123abcd",
            redact_target("/bucket/obj?X-Amz-Credential=ASIA%2F20261201%2Fus-east-1%2Fs3%2Faws4_request"
                                  "&X-Amz-Security-Token=c2Vzc2lvbg%3D%3D&X-Amz-Signature=0123abcd"));
}

TEST(TestURL, RedactEncodedValue)
{
  EXPECT_EQ("/admin/user?secret-key=****&uid=u1",
            redact_target("/admin/user?secret-key=a%2Bb%2Fc%3D&uid=u1"));
  EXPECT_EQ("/admin/user?secret-key=****",
            redact_target("/admin/user?secret-key=a+b?c=d"));
}

TEST(TestURL, RedactEncodedName)
{
  // RGWHTTPArgs::parse() decodes a parameter before it splits the name at '='
  EXPECT_EQ("/admin/user?secret%2Dkey=****",
            redact_target("/admin/user?secret%2Dkey=s3cr3t"));
  EXPECT_EQ("/admin/user?secret-key%3D****",
            redact_target("/admin/user?secret-key%3Ds3cr3t"));
  EXPECT_EQ("/admin/user?secret-key%3d****",
            redact_target("/admin/user?secret-key%3ds3cr3t"));
}

TEST(TestURL, RedactLeavesOtherTargetsUnchanged)
{
  for (const char* target : {
         "",
         "/",
         "/bucket/obj",
         "/bucket?acl",
         "/secret-key=s3cr3t",
         "/admin/user?uid=u1&generate-secret=true&secret-key=",
         "/admin/user?secret-key",
         "/admin/user?&&uid=u1&",
         "/bucket/obj?X-Amz-Algorithm=AWS4-HMAC-SHA256"
           "&X-Amz-Credential=AKID%2F20261201%2Fus-east-1%2Fs3%2Faws4_request"
           "&X-Amz-Date=20261201T000000Z&X-Amz-Expires=900"
           "&X-Amz-SignedHeaders=host&X-Amz-Signature=0123abcd",
         "/bucket/obj?AWSAccessKeyId=AKID&Expires=1796083200&Signature=c2ln",
         "/v1/AUTH_t/c/o?temp_url_sig=0123abcd&temp_url_expires=1796083200",
       }) {
    EXPECT_EQ(target, redact_target(target));
  }
}

TEST(TestURL, RedactQuery)
{
  EXPECT_EQ("", redact_query(""));
  EXPECT_EQ("uid=u1", redact_query("uid=u1"));
  EXPECT_EQ("secret-key=****", redact_query("secret-key=s3?cr3t"));
  EXPECT_EQ("secret-key=****&uid=u1", redact_query("secret-key=s3cr3t&uid=u1"));
}

TEST(TestURL, RedactAbsoluteFormTarget)
{
  // req_info takes the query after the first '?' of the path, which
  // get_abs_path() finds after the authority
  EXPECT_EQ("http://rgw/admin/user?uid=u1&secret-key=****",
            redact_target("http://rgw/admin/user?uid=u1&secret-key=s3cr3t"));
  EXPECT_EQ("http://rgw?z=/admin/user?secret-key=****",
            redact_target("http://rgw?z=/admin/user?secret-key=s3cr3t"));
  EXPECT_EQ("https://rgw?secret-key=****",
            redact_target("https://rgw?secret-key=s3cr3t"));
}

TEST(TestURL, RedactCanonicalHeaders)
{
  EXPECT_EQ("host:rgw\nx-amz-date:20261201T000000Z\nx-amz-security-token:****\n",
            redact_canonical_headers("host:rgw\nx-amz-date:20261201T000000Z\n"
                                     "x-amz-security-token:c2Vzc2lvbg==\n"));
  EXPECT_EQ("host:rgw\nx-amz-security-token:\n",
            redact_canonical_headers("host:rgw\nx-amz-security-token:\n"));
  EXPECT_EQ("", redact_canonical_headers(""));
  EXPECT_EQ("host:rgw\nx-amz-content-sha256:UNSIGNED-PAYLOAD\n",
            redact_canonical_headers("host:rgw\nx-amz-content-sha256:UNSIGNED-PAYLOAD\n"));
}
