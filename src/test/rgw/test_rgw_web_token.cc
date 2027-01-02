// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <vector>

#include <fmt/format.h>
#include <fmt/ranges.h>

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

  static bool call_validate_signature_using_ec(const WebTokenEngine& engine,
                                               const DoutPrefixProvider* dpp,
                                               const rgw_decoded_jwt& decoded,
                                               const std::string& algorithm,
                                               const std::string& crv,
                                               const std::string& x,
                                               const std::string& y) {
    return engine.validate_signature_using_ec(dpp, decoded, algorithm, crv, x, y);
  }

  static void call_validate_signature_using_jwks(const WebTokenEngine& engine,
                                                 const DoutPrefixProvider* dpp,
                                                 const rgw_decoded_jwt& decoded,
                                                 const std::string& algorithm,
                                                 const std::string& jwks) {
    bufferlist bl;
    bl.append(jwks);
    engine.validate_signature_using_jwks(dpp, decoded, algorithm, {}, bl);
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

// ES256, ES384 and ES512 tokens from issuers that publish bare EC JWKs, with
// the crv, x and y of the JWK that signed each one. They expire in 2094 or later.
struct EcJwkFixture {
  std::string_view issuer;
  std::string_view alg;
  std::string_view crv;
  std::string_view x;
  std::string_view y;
  std::string_view jwt;
};

const EcJwkFixture kEcJwkFixtures[] = {
  // Kubernetes v1.34.1 (k3s) with a P-256 service account signing key: the
  // issuer's /openid/v1/jwks, and "kubectl create token app --audience sts".
  {"Kubernetes", "ES256", "P-256",
   "n5I0W0iFpnRppOwB45eI7f7mb1O4_0pAbLg_RokDYT8",
   "oHtxbJg8X2REKV6hfLM7Hf1xMAxg3JAzFIse9JWSKzw",
   "eyJhbGciOiJFUzI1NiIsImtpZCI6IlU0eWZqSTRQRjNLcmRZdTBtanJIYjJlTlNfeTlxMGlYYjcweXVsT0pqOWcifQ"
   ".eyJhdWQiOlsic3RzIl0sImV4cCI6NDEzNjAwMTk5NSwiaWF0IjoxNzk2MDAxOTk1LCJpc3MiOiJodHRwczovL2t1YmVybmV0ZXMuZGVmYXVsdC5zdmMuY2x1c3Rlci5sb2NhbCIsImp0aSI6IjE4YzBlMzI0LTgzNDgtNDc3OC05Y2RlLTdlYjgwZmRiMjExMSIsImt1YmVybmV0ZXMuaW8iOnsibmFtZXNwYWNlIjoiZGVmYXVsdCIsInNlcnZpY2VhY2NvdW50Ijp7Im5hbWUiOiJhcHAiLCJ1aWQiOiI5YmYxN2Q0Yy05ZTcxLTRmNzktOTIxNy04NTM2OWE1NjkxMTIifX0sIm5iZiI6MTc5NjAwMTk5NSwic3ViIjoic3lzdGVtOnNlcnZpY2VhY2NvdW50OmRlZmF1bHQ6YXBwIn0"
   ".6Rn6FT-dQU5LGfN1_EuiLxuaZvAigwJKn2wxp_Iu9xGmUm5ZBL2CE8QTTeln1DBvR1pkyQ3huUX3XFtlriCwZA"},
  // SPIRE 1.16.0 with jwt_key_type "ec-p384": the OIDC discovery provider's
  // /keys, and a JWT-SVID.
  {"SPIRE", "ES384", "P-384",
   "Wa_A7I-MV19qD6sPW6KXv-MiwIL3PdvdxrsnKxeLFpoO_MQYvRBFFEy3QnCgp8nn",
   "pqD-lOBvwBwlwkHOVdw61zAqCxBYRDkVIHywVL6bVsD-ucTHIioCPHaYniEpWlIN",
   "eyJhbGciOiJFUzM4NCIsImtpZCI6IkxTSWdmQ1NPRmVQSmFTUDdDQmt1SlFkQk9nRGQ5akF4IiwidHlwIjoiSldUIn0"
   ".eyJhdWQiOlsic3RzIl0sImV4cCI6Mzk0MTYwMjExNSwiaWF0IjoxNzk2MDAyMTE1LCJpc3MiOiJodHRwczovL29pZGMtZGlzY292ZXJ5LmV4YW1wbGUub3JnIiwic3ViIjoic3BpZmZlOi8vZXhhbXBsZS5vcmcvbnMvZGVmYXVsdC9zYS9hcHAifQ"
   ".eGkjqotcQrDdZmvGosEkSnC5Mr70OOhCUg2VBRPHdOWCxIkXwIE1uZgHLLkqnxBcQC9GaX1DuqgYiyVuaPbSEypACFRIsLVBSZmNtK0zbHAp-u0ckccTDI9NHU-xV3Bg"},
  // Vault 2.2.2 with an ES512 named key: /v1/identity/oidc/.well-known/keys,
  // and an identity token.
  {"Vault", "ES512", "P-521",
   "ATgKf5Pf2kFtH-WgQCPtbnqNLPRKJy6a-iikFql-_TDq6y8kRbUowct_HDCfqVjP4gkfI172aN3aZhTHKN-ZAFga",
   "AIgVW-iU7o94V6pZr2d2WkpAOojqU9Zy6dwA3ot2a7IrggiChryRVsBJLwmHiabVvUr9denKTFJtMUIHS9yEWzRk",
   "eyJhbGciOiJFUzUxMiIsImtpZCI6ImZhMmU3NTg5LWMxNjctNGU0OC1hNWM3LTA3ODg4YzlmMjk1ZCJ9"
   ".eyJhdWQiOiI0M1hhRjZjRHB6MlF2YTZsYnUwQzQzSTE3biIsImV4cCI6NDEzNjAwMTk2MCwiaWF0IjoxNzk2MDAxOTYwLCJpc3MiOiJodHRwczovL3ZhdWx0LmV4YW1wbGUub3JnOjgyMDAvdjEvaWRlbnRpdHkvb2lkYyIsIm5hbWVzcGFjZSI6InJvb3QiLCJzdWIiOiJiMDQ0ODNmMi1iOGRiLTJlZDMtNzcyMS02ODhjODkzNDg0NDAifQ"
   ".AfL41Lj-RaTRhcUR0JPBvTEi6r3bQxfUdEfMVLzqUSG3UuWk1aYi-d9wWoFPpvjFDyFQoUJrJC08JSmpmfL2x1_iAVYpmrLCVv7zcAlMr-XDcWXZrIsB7a-MGkHU7IDwzXe966YuV4EM_UIKyj3659if8Rsztutx9nBTqJhDPnBGPHBf"},
};

// The other P-384 key in the SPIRE JWKS, which didn't sign its token.
constexpr std::string_view kSpireOtherX =
    "zYA47ExQiaL2hafWNgeXq2nIT-7hgI7yWGnBAX6smtK67jv63dK2nqJROj0grrMu";
constexpr std::string_view kSpireOtherY =
    "OoLXW3WOn7Sc-NxjpWiOQjxWxgGG-SV6HDq46NW_aWyyW6mrI4MOFLjtpmnWG_cD";

bool validate_using_ec(std::string_view token, std::string_view alg,
                       std::string_view crv, std::string_view x,
                       std::string_view y) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);
  const auto decoded =
      jwt::decode<jwt::traits::kazuho_picojson>(std::string(token));
  return WebTokenEngineTestAccess::call_validate_signature_using_ec(
      engine, &dpp, decoded, std::string(alg), std::string(crv),
      std::string(x), std::string(y));
}

std::string ec_jwk(std::string_view alg, std::string_view crv,
                   std::string_view x, std::string_view y) {
  return fmt::format(R"({{"kty":"EC","use":"sig","alg":"{}","crv":"{}","x":"{}","y":"{}"}})",
                     alg, crv, x, y);
}

const std::string kRs256Jwk = fmt::format(
    R"({{"kty":"RSA","use":"sig","alg":"RS256","n":"{}","e":"{}"}})", kRs256N, kRs256E);

std::string jwks_of(const std::vector<std::string>& keys) {
  return fmt::format(R"({{"keys":[{}]}})", fmt::join(keys, ","));
}

// Keys that didn't sign any of the tokens: an Ed25519 key (RFC 8037 appendix
// A.2) and the other SPIRE key
std::vector<std::string> unused_jwks() {
  return {R"({"kty":"OKP","use":"sig","crv":"Ed25519","x":"11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo"})",
          ec_jwk("ES384", "P-384", kSpireOtherX, kSpireOtherY)};
}

void validate_using_jwks(std::string_view token, std::string_view alg,
                         const std::string& jwks) {
  WebTokenEngine engine(nullptr, nullptr, nullptr, nullptr);
  const auto decoded =
      jwt::decode<jwt::traits::kazuho_picojson>(std::string(token));
  WebTokenEngineTestAccess::call_validate_signature_using_jwks(
      engine, &dpp, decoded, std::string(alg), jwks);
}

std::string b64url(const std::string& s) {
  return jwt::base::trim<jwt::alphabet::base64url>(
      jwt::base::encode<jwt::alphabet::base64url>(s));
}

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

// ---- validate_signature_using_ec ----

TEST(WebTokenEngineTest, ValidateSignatureUsingECAcceptsMatchingKey) {
  for (const auto& f : kEcJwkFixtures) {
    SCOPED_TRACE(f.issuer);
    EXPECT_TRUE(validate_using_ec(f.jwt, f.alg, f.crv, f.x, f.y));
  }
}

TEST(WebTokenEngineTest, ValidateSignatureUsingECRejectsTamperedPayload) {
  for (const auto& f : kEcJwkFixtures) {
    SCOPED_TRACE(f.issuer);
    // Keep the original header and signature, swap in a different payload
    const std::string token(f.jwt);
    const std::string tampered = token.substr(0, token.find('.') + 1) +
                                 b64url(R"({"sub":"attacker"})") +
                                 token.substr(token.rfind('.'));
    EXPECT_FALSE(validate_using_ec(tampered, f.alg, f.crv, f.x, f.y));
  }
}

TEST(WebTokenEngineTest, ValidateSignatureUsingECRejectsSignatureOfWrongLength) {
  for (const auto& f : kEcJwkFixtures) {
    SCOPED_TRACE(f.issuer);
    // Prefix R and S each with a zero byte. They keep their values, so
    // jwt-cpp alone would accept the signature.
    const std::string token(f.jwt);
    const auto decoded = jwt::decode<jwt::traits::kazuho_picojson>(token);
    const std::string& signature = decoded.get_signature();
    const size_t half = signature.size() / 2;
    const std::string padded = std::string(1, '\0') + signature.substr(0, half) +
                               std::string(1, '\0') + signature.substr(half);
    const std::string padded_token =
        token.substr(0, token.rfind('.') + 1) + b64url(padded);
    EXPECT_FALSE(validate_using_ec(padded_token, f.alg, f.crv, f.x, f.y));
  }
}

TEST(WebTokenEngineTest, ValidateSignatureUsingECRejectsBadKeyOrAlgorithm) {
  const auto& k8s = kEcJwkFixtures[0];
  const auto& spire = kEcJwkFixtures[1];

  // Another key on the same curve, which didn't sign the token
  EXPECT_FALSE(validate_using_ec(spire.jwt, spire.alg, spire.crv,
                                 kSpireOtherX, kSpireOtherY));
  // A key on a curve that doesn't go with the token's algorithm
  EXPECT_FALSE(validate_using_ec(k8s.jwt, k8s.alg, spire.crv, spire.x, spire.y));
  // Unsupported curve
  EXPECT_FALSE(validate_using_ec(k8s.jwt, k8s.alg, "secp256k1", k8s.x, k8s.y));
  // Malformed coordinate: key construction throws, must be caught
  EXPECT_FALSE(validate_using_ec(k8s.jwt, k8s.alg, k8s.crv, "not-a-coordinate!", k8s.y));
  // Coordinates of a point that isn't on the curve
  EXPECT_FALSE(validate_using_ec(k8s.jwt, k8s.alg, k8s.crv, k8s.y, k8s.x));
  // Supported algorithm that does not match the token's "alg" header
  EXPECT_FALSE(validate_using_ec(k8s.jwt, "ES384", k8s.crv, k8s.x, k8s.y));
  // Algorithm not supported for bare EC validation
  EXPECT_FALSE(validate_using_ec(k8s.jwt, "RS256", k8s.crv, k8s.x, k8s.y));
}

// ---- validate_signature_using_jwks ----

TEST(WebTokenEngineTest, ValidateSignatureUsingJWKSFindsKeyInMixedSet) {
  // The unused keys go first, so each signing key comes after keys of
  // another type
  std::vector<std::string> keys = unused_jwks();
  keys.push_back(kRs256Jwk);
  for (const auto& f : kEcJwkFixtures) {
    keys.push_back(ec_jwk(f.alg, f.crv, f.x, f.y));
  }
  const std::string jwks = jwks_of(keys);

  EXPECT_NO_THROW(validate_using_jwks(kRs256Jwt, "RS256", jwks));
  for (const auto& f : kEcJwkFixtures) {
    SCOPED_TRACE(f.issuer);
    EXPECT_NO_THROW(validate_using_jwks(f.jwt, f.alg, jwks));
  }
}

TEST(WebTokenEngineTest, ValidateSignatureUsingJWKSRejectsMixedSetWithoutSigningKey) {
  // Ed25519 and P-384 keys, without the RSA key
  EXPECT_THROW(validate_using_jwks(kRs256Jwt, "RS256", jwks_of(unused_jwks())),
               std::system_error);

  // The same keys plus the RSA key, without the EC keys that signed the tokens
  std::vector<std::string> keys = unused_jwks();
  keys.push_back(kRs256Jwk);
  const std::string jwks = jwks_of(keys);
  for (const auto& f : kEcJwkFixtures) {
    SCOPED_TRACE(f.issuer);
    EXPECT_THROW(validate_using_jwks(f.jwt, f.alg, jwks), std::system_error);
  }
}

}  // namespace
}  // namespace rgw::auth::sts

int main(int argc, char* argv[]) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
