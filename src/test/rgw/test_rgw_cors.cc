// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "gtest/gtest.h"

#include "rgw_cors.h"
#include "common/ceph_context.h"
#include "common/config_proxy.h"
#include "global/global_context.h"

using namespace std;

static RGWCORSRule make_rule(const char *origin, uint8_t methods,
                             const char *allowed_hdr = nullptr)
{
  set<string> origins;
  origins.insert(origin);
  set<string> hdrs;
  if (allowed_hdr) {
    hdrs.insert(allowed_hdr);
  }
  list<string> expose;
  return RGWCORSRule(origins, hdrs, expose, methods, 3000);
}

TEST(RGWCORS, MatchRuleSameOriginDifferentMethods)
{
  RGWCORSConfiguration cfg;
  cfg.get_rules().push_back(make_rule("https://app.example", RGW_CORS_GET));
  cfg.get_rules().push_back(make_rule("https://app.example", RGW_CORS_PUT));

  auto it_get = cfg.get_rules().begin();
  auto it_put = std::next(it_get);

  EXPECT_EQ(cfg.match_rule("https://app.example", "GET", nullptr), &(*it_get));
  EXPECT_EQ(cfg.match_rule("https://app.example", "PUT", nullptr), &(*it_put));
  EXPECT_EQ(cfg.match_rule("https://app.example", "DELETE", nullptr), nullptr);
}

TEST(RGWCORS, MatchRuleSkipsOriginOnlyMatch)
{
  RGWCORSConfiguration cfg;
  cfg.get_rules().push_back(make_rule("https://app.example", RGW_CORS_GET));
  cfg.get_rules().push_back(make_rule("https://app.example", RGW_CORS_PUT));

  EXPECT_NE(nullptr, cfg.match_rule("https://app.example", "PUT", nullptr));
}

TEST(RGWCORS, MatchRulePreflightHeaders)
{
  RGWCORSConfiguration cfg;
  cfg.get_rules().push_back(
      make_rule("https://app.example", RGW_CORS_GET, "content-type"));
  cfg.get_rules().push_back(
      make_rule("https://app.example", RGW_CORS_GET, "*"));

  auto it_strict = cfg.get_rules().begin();
  auto it_wild = std::next(it_strict);

  EXPECT_EQ(cfg.match_rule("https://app.example", "GET",
                           "content-type"),
            &(*it_strict));
  EXPECT_EQ(cfg.match_rule("https://app.example", "GET",
                           "authorization"),
            &(*it_wild));
}

TEST(RGWCORS, HostNameRuleStillOriginOnly)
{
  RGWCORSConfiguration cfg;
  cfg.get_rules().push_back(make_rule("https://app.example", RGW_CORS_GET));
  cfg.get_rules().push_back(make_rule("https://other.example", RGW_CORS_PUT));

  auto it_first = cfg.get_rules().begin();
  EXPECT_EQ(cfg.host_name_rule("https://app.example"), &(*it_first));
}

/*
 * The global CORS rule is derived from the rgw_gcors_* options,
 * the outcome is published in rgw_gcors_set_on.
 */
class RGWGlobalCORSTest : public ::testing::Test {
protected:
  std::unique_ptr<RGWGlobalCORS> gcors;

  ConfigProxy& conf() { return g_ceph_context->_conf; }

  void set_gcors(const char *origins, const char *headers,
                 const char *methods, const char *expose = "")
  {
    conf().set_val("rgw_gcors_allow_origins", origins);
    conf().set_val("rgw_gcors_allow_headers", headers);
    conf().set_val("rgw_gcors_allow_methods", methods);
    conf().set_val("rgw_gcors_expose_headers", expose);
    gcors->recompute();
  }

  void SetUp() override {
    gcors = std::make_unique<RGWGlobalCORS>(g_ceph_context);
    /* The rgw_gcors_* options are strings, so they are only settable at
     * runtime because this observer tracks them. */
    conf().add_observer(gcors.get());
    set_gcors("", "", "");
  }

  void TearDown() override {
    set_gcors("", "", "");
    conf().remove_observer(gcors.get());
    gcors.reset();
  }
};

TEST_F(RGWGlobalCORSTest, InvalidWhenUnset)
{
  std::optional<RGWCORSRule> rule;
  EXPECT_FALSE(gcors->get_rule(rule));
  EXPECT_FALSE(rule.has_value());
  EXPECT_FALSE(conf().get_val<bool>("rgw_gcors_set_on"));
}

TEST_F(RGWGlobalCORSTest, InvalidUntilAllThreeAreSet)
{
  std::optional<RGWCORSRule> rule;

  set_gcors("https://app.example", "", "");
  EXPECT_FALSE(gcors->get_rule(rule));
  EXPECT_FALSE(conf().get_val<bool>("rgw_gcors_set_on"));

  set_gcors("https://app.example", "content-type", "");
  EXPECT_FALSE(gcors->get_rule(rule));
  EXPECT_FALSE(conf().get_val<bool>("rgw_gcors_set_on"));

  set_gcors("", "content-type", "GET");
  EXPECT_FALSE(gcors->get_rule(rule));
  EXPECT_FALSE(conf().get_val<bool>("rgw_gcors_set_on"));

  set_gcors("https://app.example", "content-type", "GET,PUT");
  EXPECT_TRUE(gcors->get_rule(rule));
  EXPECT_TRUE(conf().get_val<bool>("rgw_gcors_set_on"));
}

TEST_F(RGWGlobalCORSTest, ExposeHeadersStayOptional)
{
  set_gcors("https://app.example", "content-type", "GET");
  EXPECT_TRUE(conf().get_val<bool>("rgw_gcors_set_on"));
}

TEST_F(RGWGlobalCORSTest, UsableRuleMatchesRequests)
{
  set_gcors("https://app.example", "content-type", "GET,PUT", "etag");

  std::optional<RGWCORSRule> rule;
  ASSERT_TRUE(gcors->get_rule(rule));
  ASSERT_TRUE(rule.has_value());

  EXPECT_TRUE(rule->matches("https://app.example", "GET", "content-type"));
  EXPECT_TRUE(rule->matches("https://app.example", "PUT", nullptr));
  EXPECT_FALSE(rule->matches("https://other.example", "GET", nullptr));
  EXPECT_FALSE(rule->matches("https://app.example", "DELETE", nullptr));
}

TEST_F(RGWGlobalCORSTest, InvalidWhenOptionsDoNotParse)
{
  set_gcors("https://app.example", "content-type", "GET");
  ASSERT_TRUE(conf().get_val<bool>("rgw_gcors_set_on"));

  /* more than one wildcard is not a valid origin */
  set_gcors("**", "content-type", "GET");
  std::optional<RGWCORSRule> rule;
  EXPECT_FALSE(gcors->get_rule(rule));
  EXPECT_FALSE(rule.has_value());
  EXPECT_FALSE(conf().get_val<bool>("rgw_gcors_set_on"));
}

TEST_F(RGWGlobalCORSTest, ConfigChangeRederivesTheRule)
{
  conf().set_val("rgw_gcors_allow_origins", "https://app.example");
  conf().set_val("rgw_gcors_allow_headers", "content-type");
  conf().set_val("rgw_gcors_allow_methods", "GET");
  /* no explicit recompute(): the observer should do it */
  conf().apply_changes(nullptr);

  std::optional<RGWCORSRule> rule;
  EXPECT_TRUE(gcors->get_rule(rule));
  EXPECT_TRUE(conf().get_val<bool>("rgw_gcors_set_on"));
}
