// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

#include "gtest/gtest.h"
#include <jwt-cpp/base.h>

using std::string;

#include "common/ceph_context.h"
#include "common/dout.h"
// rgw_auth_filters.h (via rgw_rest_sts.h) needs complete rgw::sal types
#include "rgw/rgw_sal.h"
#include "rgw/rgw_rest_sts.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::auth::sts {

struct WebTokenEngineTestAccess {
  template <typename T>
  static void call_recurse_and_insert(const WebTokenEngine& engine,
                                      std::optional<std::string_view> key,
                                      const jwt::claim& c,
                                      T& out) {
    engine.recurse_and_insert(key, c, out);
  }

  static WebTokenEngine::token_t call_get_token_claims(
      const WebTokenEngine& engine,
      const rgw_decoded_jwt& decoded) {
    return engine.get_token_claims(decoded);
  }

  static auto call_get_principal_tags(const WebTokenEngine& engine,
                                      const DoutPrefixProvider* dpp,
                                      const rgw_decoded_jwt& decoded) {
    return engine.get_principal_tags(dpp, decoded);
  }

  static bool call_validate_signature_using_n_e(const WebTokenEngine& engine,
                                                const DoutPrefixProvider* dpp,
                                                const rgw_decoded_jwt& decoded,
                                                const std::string& algorithm,
                                                const std::string& n,
                                                const std::string& e) {
    return engine.validate_signature_using_n_e(dpp, decoded, algorithm, n, e);
  }
};

namespace {

// validate_signature_using_n_e() logs through ldpp_dout(), which needs a real dpp
auto cct = std::make_unique<CephContext>(CEPH_ENTITY_TYPE_ANY);
NoDoutPrefix dpp(cct.get(), ceph_subsys_rgw);

// RS256 token and matching JWKS RSA components (kid "rgw-ne-unit-test").
// Payload: {"iss":"https://issuer.example.test","aud":"rgw-unit-test","sub":"jwks-fixture"}
// No "exp" claim, so the fixture does not expire.
constexpr std::string_view kRs256Jwt =
    "eyJhbGciOiJSUzI1NiIsImtpZCI6InJndy1uZS11bml0LXRlc3QiLCJ0eXAiOiJKV1QifQ"
    ".eyJpc3MiOiJodHRwczovL2lzc3Vlci5leGFtcGxlLnRlc3QiLCJhdWQiOiJyZ3ctdW5pdC10ZXN0Iiwic3ViIjoiandrcy1maXh0dXJlIn0"
    ".KEqRzk_Z8KXSe3k5_AfpORuHUbCpDxxrSL9rAVsqXZmBa7XTRVEd6-KNfnf7FGcQcVcYoCfPofV9osXtBFfxB6wph563I6NrZu80scrO6nLOyc0e6DS1TML4N58FTRVkmGUvkbtiTGHrMM6JofY6t7HSoMovJUM8nSioR5EG5tzisIVvJEwu9qx9SE_uSwibEI4UfWYD6nTGfoYqhbQDCAdJniRq2euREQWcMefkBcqJbyC17seWd1fBHFgTHgC0sEHgeywstmTyqJNkw5xjmaOOvLxTj-R-vUz6nxFRm33tNXIqi0C5oCSK91dV_BNW3D25Cu5nG5W1hDTJ7U5AZA";
constexpr std::string_view kRs256N =
    "oXX0SRv9u8FXUHmGPSZXpiKKRXUFJcz5837PVwETo8G3b6kPK6BkLRBdeG5wFQs5w7Sj8LrbI7k0pDH6d8jKoZM62g9QKZnpji9VJkgoVi1U63vQJbdkSlGaY3zsc09OPQnCsdRcOhpcSbAr1VvoMSXlJIiYww3_x9QgfxblTrHk1GSYPt7x5pISBa7TUtIySiaOVKlB-KsJSfCar_MJX_JHV4tJtqRIWf5oHWHnHj8sr2Lj93z9dG5QLuzy3AfgaubnZO6vuPzfW1g2zH5D4A6I-yfcEXuyjfOUG8U0wLU97Z31IGIUBGWugdg86MgaymBPx841Mh_oUI1Cb75L5Q";
constexpr std::string_view kRs256E = "AQAB";

std::string make_test_jwt(const std::string& payload_json) {
  const std::string header_json = R"({"alg":"none","typ":"JWT"})";
  auto enc = [](const std::string& s) {
    const std::string b64 = jwt::base::encode<jwt::alphabet::base64url>(s);
    return jwt::base::trim<jwt::alphabet::base64url>(b64);
  };
  return enc(header_json) + "." + enc(payload_json) + ".sig";
}

picojson::value parse_json(const std::string& json_str) {
  picojson::value v;
  const std::string err = picojson::parse(v, json_str);
  EXPECT_TRUE(err.empty()) << "Failed to parse JSON: " << err;
  return v;
}

// ---- recurse_and_insert ----

TEST(WebTokenEngineTest, RecurseAndInsertScalarArrayAndObject) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);
  std::unordered_multimap<string, string> out;

  // flattened claim payload, mimicing OIDC
  const auto val = parse_json(R"({
    "iss": "https://keycloak.example/realms/ceph",
    "sub": "f81d4fae-7dec-11d0-a765-00a0c91e6bf6",
    "aud": "rgw-client",
    "preferred_username": "alice",
    "email": "alice@example.com",
    "groups": ["engineering", "s3-readers"]
  })");

  WebTokenEngineTestAccess::call_recurse_and_insert(
      engine, "ignored_root_key", jwt::claim(val), out);

  EXPECT_EQ(out.find("ignored_root_key"), out.end());

  const std::vector<std::pair<std::string, std::string>> expected_scalars = {
      {"iss", "https://keycloak.example/realms/ceph"},
      {"sub", "f81d4fae-7dec-11d0-a765-00a0c91e6bf6"},
      {"aud", "rgw-client"},
      {"preferred_username", "alice"},
      {"email", "alice@example.com"},
  };

  for (const auto& [key, expected] : expected_scalars) {
    EXPECT_EQ(out.count(key), 1u) << "missing or duplicate key: " << key;
    const auto it = out.find(key);
    ASSERT_NE(it, out.end()) << "key not found: " << key;
    EXPECT_EQ(it->second, expected) << "mismatch for key: " << key;
  }

  EXPECT_EQ(out.count("groups"), 2u);
  const auto range = out.equal_range("groups");
  std::vector<std::string> groups;
  for (auto it = range.first; it != range.second; ++it) {
    groups.push_back(it->second);
  }
  EXPECT_NE(std::find(groups.begin(), groups.end(), "engineering"), groups.end());
  EXPECT_NE(std::find(groups.begin(), groups.end(), "s3-readers"), groups.end());

}

TEST(WebTokenEngineTest, RecurseAndInsertSkipsNullClaims) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);
  std::unordered_multimap<string, string> out;

  const auto null_val = parse_json("null");
  EXPECT_NO_THROW(WebTokenEngineTestAccess::call_recurse_and_insert(
      engine, "null_claim", jwt::claim(null_val), out));
  EXPECT_TRUE(out.empty());
}

TEST(WebTokenEngineTest, RecurseAndInsertSkipsNullFieldsInObjectAndArray) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);
  std::unordered_multimap<string, string> out;

  const auto val = parse_json(R"({
    "keep_str": "value",
    "null_field": null,
    "nested": {
      "inner_keep": "ok",
      "inner_null": null
    },
    "arr_with_null": ["first", null, "third"]
  })");

  EXPECT_NO_THROW(WebTokenEngineTestAccess::call_recurse_and_insert(
      engine, "ignored_root_key", jwt::claim(val), out));
  EXPECT_EQ(out.count("null_field"), 0u);
  EXPECT_EQ(out.count("inner_null"), 0u);
}

// ---- get_token_claims ----

TEST(WebTokenEngineTest, GetTokenClaimsSkipsPrincipalTagsNamespace) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);

  // nested claim payload, mimicing Keycloak/AWS Cognito
  const std::string jwt_str = make_test_jwt(R"({
    "sub": "f81d4fae-7dec-11d0-a765-00a0c91e6bf6",
    "realm_access": {
      "roles": ["offline_access", "s3-admin"]
    },
    "resource_access": {
      "rgw-client": {
        "roles": ["bucket-writer"]
      }
    },
    "https://aws.amazon.com/tags": {
      "principal_tags": {
        "env": ["prod"]
      }
    }
  })");

  const auto decoded = jwt::decode<jwt::traits::kazuho_picojson>(jwt_str);
  const auto claims =
      WebTokenEngineTestAccess::call_get_token_claims(engine, decoded);

  EXPECT_EQ(claims.count("sub"), 1u);
  const auto sub_it = claims.find("sub");
  ASSERT_NE(sub_it, claims.end());
  EXPECT_EQ(sub_it->second, "f81d4fae-7dec-11d0-a765-00a0c91e6bf6");

  // Wrapper/intermediate keys are not emitted as standalone claims
  EXPECT_EQ(claims.find("realm_access"), claims.end());
  EXPECT_EQ(claims.find("resource_access"), claims.end());
  EXPECT_EQ(claims.find("rgw-client"), claims.end());

  // Nested leaf "roles" arrays are flattened into the claims map
  EXPECT_EQ(claims.count("roles"), 3u);
  const auto range = claims.equal_range("roles");
  std::vector<std::string> roles;
  for (auto it = range.first; it != range.second; ++it) {
    roles.push_back(it->second);
  }
  EXPECT_NE(std::find(roles.begin(), roles.end(), "offline_access"), roles.end());
  EXPECT_NE(std::find(roles.begin(), roles.end(), "s3-admin"), roles.end());
  EXPECT_NE(std::find(roles.begin(), roles.end(), "bucket-writer"), roles.end());

  // Principal tags namespace is skipped by get_token_claims
  EXPECT_EQ(claims.find("https://aws.amazon.com/tags"), claims.end());
  EXPECT_EQ(claims.find("principal_tags"), claims.end());
  EXPECT_EQ(claims.find("env"), claims.end());

}

TEST(WebTokenEngineTest, GetTokenClaimsKeepsNestedNamespaceAndEmptyKeyScalars) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);

  const std::string jwt_str = make_test_jwt(R"({
    "custom": {
      "https://aws.amazon.com/tags": "eng",
      "": "enabled",
      "flag": true
    }
  })");

  const auto decoded = jwt::decode<jwt::traits::kazuho_picojson>(jwt_str);
  const auto claims =
      WebTokenEngineTestAccess::call_get_token_claims(engine, decoded);

  const auto ns_it = claims.find("https://aws.amazon.com/tags");
  ASSERT_NE(ns_it, claims.end());
  EXPECT_EQ(ns_it->second, "eng");

  const auto empty_it = claims.find("");
  ASSERT_NE(empty_it, claims.end());
  EXPECT_EQ(empty_it->second, "enabled");

  const auto flag_it = claims.find("flag");
  ASSERT_NE(flag_it, claims.end());
  EXPECT_EQ(flag_it->second, "true");

  EXPECT_EQ(claims.find("custom"), claims.end());
}

// ---- get_principal_tags ----

TEST(WebTokenEngineTest, GetPrincipalTagsExtractsEnvProd) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);

  const std::string jwt_str = make_test_jwt(R"({
    "https://aws.amazon.com/tags": {
      "principal_tags": {
        "env": ["prod"]
      }
    }
  })");

  const auto decoded = jwt::decode<jwt::traits::kazuho_picojson>(jwt_str);
  const auto tags =
      WebTokenEngineTestAccess::call_get_principal_tags(engine, nullptr, decoded);

  EXPECT_EQ(tags.count({"env", "prod"}), 1u);
}

TEST(WebTokenEngineTest, GetPrincipalTagsKeepsNestedNamespaceAndEmptyKeys) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);

  const std::string jwt_str = make_test_jwt(R"({
    "https://aws.amazon.com/tags": {
      "custom": {
        "https://aws.amazon.com/tags": ["engineering"],
        "": ["enabled"],
        "skipped": null
      }
    }
  })");

  const auto decoded = jwt::decode<jwt::traits::kazuho_picojson>(jwt_str);
  const auto tags =
      WebTokenEngineTestAccess::call_get_principal_tags(engine, nullptr, decoded);

  EXPECT_EQ(tags.size(), 2u);
  EXPECT_EQ(tags.count({"https://aws.amazon.com/tags", "engineering"}), 1u);
  EXPECT_EQ(tags.count({"", "enabled"}), 1u);
}

TEST(WebTokenEngineTest, GetPrincipalTagsDropsUnkeyedRootScalars) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);

  const std::string jwt_str = make_test_jwt(R"({
    "https://aws.amazon.com/tags": ["engineering", null, 42]
  })");

  const auto decoded = jwt::decode<jwt::traits::kazuho_picojson>(jwt_str);
  const auto tags =
      WebTokenEngineTestAccess::call_get_principal_tags(engine, nullptr, decoded);

  EXPECT_TRUE(tags.empty());
}

// ---- validate_signature_using_n_e ----

TEST(WebTokenEngineTest, ValidateSignatureUsingNEAcceptsMatchingKey) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);
  const auto decoded =
      jwt::decode<jwt::traits::kazuho_picojson>(std::string(kRs256Jwt));

  EXPECT_TRUE(WebTokenEngineTestAccess::call_validate_signature_using_n_e(
      engine, &dpp, decoded, "RS256", std::string(kRs256N), std::string(kRs256E)));
}

TEST(WebTokenEngineTest, ValidateSignatureUsingNERejectsTamperedPayload) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);

  // Keep the original header and signature, swap in a different payload
  const std::string token(kRs256Jwt);
  const auto first_dot = token.find('.');
  const auto last_dot = token.rfind('.');
  const std::string tampered_payload = jwt::base::trim<jwt::alphabet::base64url>(
      jwt::base::encode<jwt::alphabet::base64url>(
          R"({"iss":"https://issuer.example.test","aud":"rgw-unit-test","sub":"attacker"})"));
  const std::string tampered = token.substr(0, first_dot + 1) + tampered_payload +
                               token.substr(last_dot);

  const auto decoded = jwt::decode<jwt::traits::kazuho_picojson>(tampered);
  EXPECT_FALSE(WebTokenEngineTestAccess::call_validate_signature_using_n_e(
      engine, &dpp, decoded, "RS256", std::string(kRs256N), std::string(kRs256E)));
}

TEST(WebTokenEngineTest, ValidateSignatureUsingNERejectsBadKeyOrAlgorithm) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);
  const auto decoded =
      jwt::decode<jwt::traits::kazuho_picojson>(std::string(kRs256Jwt));

  // Malformed modulus: key construction throws, must be caught
  EXPECT_FALSE(WebTokenEngineTestAccess::call_validate_signature_using_n_e(
      engine, &dpp, decoded, "RS256", "not-a-modulus!", std::string(kRs256E)));
  // Supported algorithm that does not match the token's "alg" header
  EXPECT_FALSE(WebTokenEngineTestAccess::call_validate_signature_using_n_e(
      engine, &dpp, decoded, "RS384", std::string(kRs256N), std::string(kRs256E)));
  // Algorithm not supported for bare n/e validation
  EXPECT_FALSE(WebTokenEngineTestAccess::call_validate_signature_using_n_e(
      engine, &dpp, decoded, "ES256", std::string(kRs256N), std::string(kRs256E)));
}

}  // namespace
}  // namespace rgw::auth::sts

int main(int argc, char* argv[]) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
