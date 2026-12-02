// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_auth_keystone.h"
#include <string>
#include <vector>

#include <gtest/gtest.h>

using rgw::auth::keystone::detail::check_access_rules;
using rgw::auth::keystone::detail::encode_access_rule_path;
using rgw::auth::keystone::detail::enforce_access_rules;
using rgw::auth::keystone::detail::path_matches_pattern;
using rgw::auth::keystone::detail::service_type_matches;
using AccessRule = rgw::keystone::TokenEnvelope::ApplicationCredential::AccessRule;
using CatalogService = rgw::keystone::TokenEnvelope::CatalogService;
using TokenEnvelope = rgw::keystone::TokenEnvelope;

namespace {

TokenEnvelope parse_token(
    std::string_view app_cred,
    std::string_view catalog = R"([{"type":"object-store"}])")
{
  std::string json = R"({"token":{
    "expires_at":"2099-01-01T00:00:00Z",
    "roles":[],
    "project":{"id":"p","name":"p"},
    "user":{"id":"u","name":"u"},
    "catalog":)";
  json.append(catalog);
  if (!app_cred.empty()) {
    json.append(",\"application_credential\":");
    json.append(app_cred);
  }
  json.append("}}");
  ceph::bufferlist body;
  body.append(json);
  TokenEnvelope token;
  EXPECT_EQ(0, token.parse(nullptr, "token-id", body));
  return token;
}

const std::vector<std::string> accepted = {"object-store"};
constexpr std::string_view readonly_app_cred = R"({
  "id":"app","name":"app","restricted":true,
  "access_rules":[{"service":"object-store","method":"GET",
                   "path":"/v1/AUTH_p/c/public"}]})";
constexpr std::string_view empty_app_cred = R"({
  "id":"app","name":"app","restricted":true,
  "access_rules":[]})";

} // namespace

TEST(AccessRuleToken, AbsentFieldIsIndependentOfRestrictedFlag)
{
  for (const auto app_cred : {
      std::string_view{},
      std::string_view{R"({"id":"app","name":"app","restricted":true})"},
      std::string_view{R"({"id":"app","name":"app","restricted":false})"}}) {
    const auto token = parse_token(app_cred, "[]");
    EXPECT_FALSE(token.has_access_rules_field());
    EXPECT_TRUE(token.get_access_rules().empty());
    EXPECT_TRUE(enforce_access_rules(nullptr, token, accepted, false,
                                     "PUT", "/v1/AUTH_p/c/obj"));
  }
}

TEST(AccessRuleToken, PresentEmptyFieldIsPreserved)
{
  const auto token = parse_token(empty_app_cred);
  EXPECT_TRUE(token.has_access_rules_field());
  EXPECT_TRUE(token.get_access_rules().empty());
  EXPECT_FALSE(enforce_access_rules(nullptr, token, accepted, false,
                                    "GET", "/v1/AUTH_p/c/public"));
  EXPECT_TRUE(enforce_access_rules(nullptr, token, accepted, true,
                                   "PUT", "/v1/AUTH_p/c/public"));
}

TEST(AccessRuleToken, DecodesRulesAndCatalog)
{
  const auto token = parse_token(readonly_app_cred);
  ASSERT_TRUE(token.has_access_rules_field());
  ASSERT_EQ(1u, token.get_access_rules().size());
  EXPECT_EQ("object-store", token.get_access_rules()[0].service);
  EXPECT_EQ("GET", token.get_access_rules()[0].method);
  EXPECT_EQ("/v1/AUTH_p/c/public", token.get_access_rules()[0].path);
  ASSERT_EQ(1u, token.get_catalog().size());
  EXPECT_EQ("object-store", token.get_catalog()[0].type);
}

TEST(EnforceAccessRules, RechecksMethodAndPathOnCopiedTokens)
{
  const auto token = parse_token(readonly_app_cred);
  const auto cached_token = token;
  for (const auto* current : {&token, &cached_token}) {
    EXPECT_TRUE(enforce_access_rules(nullptr, *current, accepted, false,
                                     "GET", "/v1/AUTH_p/c/public"));
    EXPECT_FALSE(enforce_access_rules(nullptr, *current, accepted, false,
                                      "PUT", "/v1/AUTH_p/c/public"));
    EXPECT_FALSE(enforce_access_rules(nullptr, *current, accepted, false,
                                      "GET", "/v1/AUTH_p/c/public?secret"));
    EXPECT_TRUE(enforce_access_rules(nullptr, *current, accepted, true,
                                     "PUT", "/v1/AUTH_p/c/private"));
  }
}

TEST(EnforceAccessRules, CatalogRequiredBeforeServiceTokenBypass)
{
  for (const auto catalog : {"[]", R"([{"type":"compute"}])"}) {
    const auto token = parse_token(readonly_app_cred, catalog);
    EXPECT_FALSE(enforce_access_rules(nullptr, token, accepted, false,
                                      "GET", "/v1/AUTH_p/c/public"));
    EXPECT_FALSE(enforce_access_rules(nullptr, token, accepted, true,
                                      "GET", "/v1/AUTH_p/c/public"));
  }
  const auto token = parse_token(readonly_app_cred);
  EXPECT_FALSE(enforce_access_rules(nullptr, token, {}, true,
                                    "GET", "/v1/AUTH_p/c/public"));
}

TEST(EnforceAccessRules, ConfiguredServiceTypeMustMatchRuleAndCatalog)
{
  const auto token = parse_token(R"({
    "id":"app","name":"app","restricted":true,
    "access_rules":[{"service":"swift","method":"GET",
                     "path":"/v1/AUTH_p/c/public"}]})",
    R"([{"type":"swift"}])");
  const std::vector<std::string> custom = {"swift"};
  EXPECT_TRUE(enforce_access_rules(nullptr, token, custom, false,
                                   "GET", "/v1/AUTH_p/c/public"));
  EXPECT_FALSE(enforce_access_rules(nullptr, token, accepted, false,
                                    "GET", "/v1/AUTH_p/c/public"));
}

TEST(EncodeAccessRulePath, WebObPathSafeCharacters)
{
  constexpr std::string_view safe =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789/~!$&'()*+,;=:@-._";
  EXPECT_EQ(safe, encode_access_rule_path(safe));
  EXPECT_EQ("/%20%22%23%25%3C%3E%3F%5B%5C%5D%5E%60%7B%7C%7D%7F",
            encode_access_rule_path("/ \"#%<>?[\\]^`{|}\177"));
  EXPECT_EQ("/%C3%A9/%0A", encode_access_rule_path("/é/\n"));
}

TEST(EnforceAccessRules, EncodedRuleDoesNotGrantLiteralPercentName)
{
  for (const auto name : {"public file", "public?secret", "é", "a%2Fb"}) {
    const std::string decoded = std::string("/v1/AUTH_p/c/") + name;
    const auto encoded = encode_access_rule_path(decoded);
    auto token = parse_token(readonly_app_cred);
    token.app_cred->access_rules->front().path = encoded;
    auto cached_token = token;
    for (const auto* current : {&token, &cached_token}) {
      EXPECT_TRUE(enforce_access_rules(nullptr, *current, accepted, false,
                                       "GET", decoded));
      EXPECT_FALSE(enforce_access_rules(nullptr, *current, accepted, false,
                                        "GET", encoded));
    }
  }
}

TEST(ServiceTypeMatches, AcceptedType)
{
  const std::vector<std::string> accepted = {"object-store", "swift"};
  const std::vector<CatalogService> catalog = {
      {.type = "object-store"}, {.type = "swift"}, {.type = "compute"}};
  EXPECT_TRUE(service_type_matches(accepted, catalog, "object-store"));
  EXPECT_TRUE(service_type_matches(accepted, catalog, "swift"));
  EXPECT_FALSE(service_type_matches(accepted, catalog, "compute"));
}

TEST(ServiceTypeMatches, EmptyListMatchesNothing)
{
  const std::vector<std::string> accepted;
  const std::vector<CatalogService> catalog = {{.type = "object-store"}};
  EXPECT_FALSE(service_type_matches(accepted, catalog, "object-store"));
}

TEST(ServiceTypeMatches, ServiceMustBeInCatalog)
{
  const std::vector<std::string> accepted = {"object-store"};
  const std::vector<CatalogService> catalog = {{.type = "compute"}};
  EXPECT_FALSE(service_type_matches(accepted, catalog, "object-store"));
}

// Exact matches
TEST(PathMatchesPattern, ExactMatch)
{
  EXPECT_TRUE(path_matches_pattern("/v1/AUTH_abc/container/obj",
                                   "/v1/AUTH_abc/container/obj"));
}

TEST(PathMatchesPattern, ExactNoMatch)
{
  EXPECT_FALSE(path_matches_pattern("/v1/AUTH_abc/container/obj",
                                    "/v1/AUTH_abc/container/other"));
}

// Single-segment wildcard '*'
TEST(PathMatchesPattern, SingleStar_MatchesSegment)
{
  EXPECT_TRUE(path_matches_pattern("/v1/AUTH_*/container", "/v1/AUTH_abc/container"));
}

TEST(PathMatchesPattern, SingleStar_NoMatchAcrossSlash)
{
  // '*' must not cross a '/'
  EXPECT_FALSE(path_matches_pattern("/v1/*/obj", "/v1/a/b/obj"));
}

TEST(PathMatchesPattern, SingleStar_TrailingSegment)
{
  EXPECT_TRUE(path_matches_pattern("/v1/AUTH_abc/*", "/v1/AUTH_abc/container"));
}

TEST(PathMatchesPattern, SingleStar_OnlyOneSegmentLeft)
{
  // pattern has trailing *, path has two more segments -> no match
  EXPECT_FALSE(path_matches_pattern("/v1/*", "/v1/AUTH_abc/container"));
}

// Double-star wildcard '**'
TEST(PathMatchesPattern, DoubleStar_MatchesMultipleSegments)
{
  EXPECT_TRUE(path_matches_pattern("/v1/**", "/v1/AUTH_abc/container/obj"));
}

TEST(PathMatchesPattern, DoubleStar_MatchesZeroSegments)
{
  EXPECT_TRUE(path_matches_pattern("/v1/**", "/v1/"));
}

TEST(PathMatchesPattern, DoubleStar_MatchesOneSegment)
{
  EXPECT_TRUE(path_matches_pattern("/v1/**", "/v1/AUTH_abc"));
}

TEST(PathMatchesPattern, DoubleStar_InMiddle)
{
  EXPECT_TRUE(path_matches_pattern("/v1/**/obj", "/v1/AUTH_abc/container/obj"));
}

// Named placeholder '{tag}'
TEST(PathMatchesPattern, NamedPlaceholder_MatchesSingleSegment)
{
  EXPECT_TRUE(path_matches_pattern("/v1/{account}/container",
                                   "/v1/AUTH_abc/container"));
}

TEST(PathMatchesPattern, NamedPlaceholder_NoMatchAcrossSlash)
{
  EXPECT_FALSE(path_matches_pattern("/v1/{account}/obj",
                                    "/v1/AUTH_abc/container/obj"));
}

TEST(PathMatchesPattern, MalformedPlaceholder_UnbalancedBrace)
{
  // Unbalanced '{' should not match
  EXPECT_FALSE(path_matches_pattern("/v1/{account/obj", "/v1/AUTH_abc/obj"));
}

// A question mark in an object name is retained as %3F in Request.path.
TEST(PathMatchesPattern, QuestionMarkIsPartOfPath)
{
  EXPECT_FALSE(path_matches_pattern("/v1/AUTH_abc/container",
                                    "/v1/AUTH_abc/container%3Fparam=1"));
}

TEST(CheckAccessRules, QuestionMarkInObjectNameIsNotQuery)
{
  const std::vector<AccessRule> rules = {
      {.service = "object-store",
       .method = "GET",
       .path = "/v1/AUTH_p/c/public"}};
  const std::vector<std::string> accepted = {"object-store"};
  const std::vector<CatalogService> catalog = {{.type = "object-store"}};

  EXPECT_TRUE(check_access_rules(nullptr, rules, accepted, catalog, "GET",
                                 "/v1/AUTH_p/c/public"));
  EXPECT_FALSE(check_access_rules(nullptr, rules, accepted, catalog, "GET",
                                  encode_access_rule_path("/v1/AUTH_p/c/public?secret")));
}

// Mixed patterns
TEST(PathMatchesPattern, MixedStarAndDoubleStar)
{
  // /v1/*/container/** should match /v1/AUTH_abc/container/a/b/c
  EXPECT_TRUE(path_matches_pattern("/v1/*/container/**",
                                   "/v1/AUTH_abc/container/a/b/c"));
}

TEST(PathMatchesPattern, EmptyPatternEmptyPath)
{
  EXPECT_TRUE(path_matches_pattern("", ""));
}

TEST(PathMatchesPattern, EmptyPatternNonEmptyPath)
{
  EXPECT_FALSE(path_matches_pattern("", "/v1/something"));
}

TEST(PathMatchesPattern, TrailingSlashInPattern)
{
  // A literal trailing '/' in the pattern requires '/' at the end of the path.
  EXPECT_TRUE(path_matches_pattern("/v1/AUTH_abc/", "/v1/AUTH_abc/"));
  EXPECT_FALSE(path_matches_pattern("/v1/AUTH_abc/", "/v1/AUTH_abc"));
}

// Trailing '/**' must not match the bare prefix without the separator.
// Regression for the "container/** matches container" scoping bug.
TEST(PathMatchesPattern, TrailingDoubleStar_RequiresSeparator)
{
  EXPECT_FALSE(path_matches_pattern("/v1/AUTH_p/container/**",
                                    "/v1/AUTH_p/container"));
  EXPECT_TRUE(path_matches_pattern("/v1/AUTH_p/container/**",
                                   "/v1/AUTH_p/container/"));
  EXPECT_TRUE(path_matches_pattern("/v1/AUTH_p/container/**",
                                   "/v1/AUTH_p/container/obj"));
  EXPECT_TRUE(path_matches_pattern("/v1/AUTH_p/container/**",
                                   "/v1/AUTH_p/container/a/b/c"));
}

// '**' in the middle of a pattern keeps its surrounding '/' literals.
TEST(PathMatchesPattern, MiddleDoubleStar_KeepsSeparators)
{
  EXPECT_FALSE(path_matches_pattern("/v1/**/obj", "/v1/obj"));
  EXPECT_TRUE(path_matches_pattern("/v1/**/obj", "/v1//obj"));
  EXPECT_TRUE(path_matches_pattern("/v1/**/obj", "/v1/a/obj"));
  EXPECT_TRUE(path_matches_pattern("/v1/**/obj", "/v1/a/b/obj"));
}

// '*' must backtrack across literal mismatches within a segment.
TEST(PathMatchesPattern, SingleStar_BacktrackOnLiteral)
{
  EXPECT_TRUE(path_matches_pattern("/abc*xyz", "/abc123xyz"));
  EXPECT_FALSE(path_matches_pattern("/abc*xyz", "/abcxyz"));
  EXPECT_TRUE(path_matches_pattern("/a*b*c", "/aXbYc"));
}

// '*' must match a non-empty segment (regex '[^/]+'), not zero chars.
TEST(PathMatchesPattern, SingleStar_RejectsEmptySegment)
{
  EXPECT_FALSE(path_matches_pattern("/v1/*", "/v1/"));
  EXPECT_FALSE(path_matches_pattern("/v1/AUTH_abc/*", "/v1/AUTH_abc/"));
  EXPECT_FALSE(path_matches_pattern("/v1/AUTH_*/container",
                                    "/v1/AUTH_/container"));
}

TEST(PathMatchesPattern, NamedPlaceholder_RejectsEmptyTrailingSegment)
{
  EXPECT_FALSE(path_matches_pattern("/v1/{account}", "/v1/"));
}

TEST(PathMatchesPattern, DoubleStar_MatchesEmptyTrailingSegment)
{
  // '**' (regex '.*') still permits the empty remainder.
  EXPECT_TRUE(path_matches_pattern("/v1/AUTH_abc/**", "/v1/AUTH_abc/"));
}
