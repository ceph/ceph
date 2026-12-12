// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Tests for the SigV4 CanonicalHeaders/SignedHeaders checks that got added
 * to fix CVE-2026-54330.
 *
 * Theres basically two kinds of test in here, and its worth knowing which
 * one youre reading:
 *
 *  - REGRESSION tests, marked [REGRESSION], fail without the "unsigned
 *    content-type is legal" fix and pass with it.
 *  - INVARIANT guards, marked [INVARIANT], pass either way. Theyre only
 *    here so that a future refactor cant quietly reopen CVE-2026-54330.
 *    Please dont "simplify" them away because they look redundant, thats
 *    literally the whole point of them.
 *
 * The rgw_s3_auth_disable_signature_url tests at the end cover the guard
 * that denies presigned urls.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <gtest/gtest.h>

#include <map>
#include <string>

#include <boost/optional.hpp>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "global/global_init.h"

#include "rgw_auth_s3.h"
#include "rgw_common.h"
#include "rgw_process_env.h"
#include "rgw_rest_s3.h"

using rgw::auth::s3::get_v4_canonical_headers;

namespace {

/* The headers a conformant SigV4 client always signs. Per AWS, `host` plus
 * every `x-amz-*` header actually sent are the only ones that MUST be
 * signed. */
const std::string BASE_SIGNED{"host;x-amz-content-sha256;x-amz-date"};

class SigV4CanonicalHeaders : public ::testing::Test {
protected:
  /* rgw_auth_s3.cc logs through `dout_context g_ceph_context`, so the
   * tests have to run against the global context that global_init() sets
   * up in main(). */
  CephContext* cct = g_ceph_context;

  void
  SetUp() override
  {
    set_insecure(false);
  }

  void
  set_insecure(bool val)
  {
    cct->_conf.set_val("rgw_sigv4_insecure", val ? "true" : "false");
    cct->_conf.apply_changes(nullptr);
  }

  /* Build an RGWEnv shaped the way rgw::asio::ClientIO::init_env() shapes
   * it (see rgw_asio_client.cc), then run get_v4_canonical_headers() over
   * it. `extra_env` gets merged on top of a minimal well-formed request. */
  boost::optional<std::string>
  canonicalize(
      const std::map<std::string, std::string>& extra_env,
      const std::string& signedheaders,
      bool using_qs = false,
      bool force_boto2_compat = false,
      bool with_default_xamz = true)
  {
    RGWEnv env;
    env.init(cct);
    env.set("REQUEST_METHOD", "PUT");
    env.set("REQUEST_URI", "/testbucket/testobj");
    env.set("SCRIPT_URI", "/testbucket/testobj");
    env.set("HTTP_HOST", "rgw.example.com");
    /* init_env() always sets these, and the boto2-compat path reads them. */
    env.set("SERVER_PORT", "80");
    if (with_default_xamz) {
      env.set("HTTP_X_AMZ_DATE", "20260819T000000Z");
      env.set("HTTP_X_AMZ_CONTENT_SHA256", "UNSIGNED-PAYLOAD");
    }
    for (const auto& [key, val] : extra_env) {
      env.set(key, val);
    }
    req_info info(cct, &env);
    return get_v4_canonical_headers(
        cct, info, signedheaders, using_qs, force_boto2_compat);
  }

  /* A presigned request: SignedHeaders is just `host` and the X-Amz-*
   * parameters ride in the query string instead of as headers, so the
   * environment has no x-amz-* request headers of its own. */
  boost::optional<std::string>
  canonicalize_presigned(
      const std::map<std::string, std::string>& extra_env,
      bool force_boto2_compat = false)
  {
    return canonicalize(
        extra_env, "host", true /* using_qs */, force_boto2_compat,
        false /* with_default_xamz */);
  }
};

/* [INVARIANT] Sanity check: a fully-covered request gets accepted. */
TEST_F(SigV4CanonicalHeaders, FullySignedRequestIsAccepted)
{
  const auto canon = canonicalize({}, BASE_SIGNED);
  ASSERT_TRUE(canon);
  EXPECT_NE(canon->find("host:rgw.example.com\n"), std::string::npos);
}

/* [INVARIANT] `host` has to be in SignedHeaders. */
TEST_F(SigV4CanonicalHeaders, UnsignedHostIsRejected)
{
  EXPECT_FALSE(canonicalize({}, "x-amz-content-sha256;x-amz-date"));
}

/*
 * [INVARIANT] CVE-2026-54330 regression guard. This is the most important
 * test in this file.
 *
 * A presigned-URL holder must not be able to bolt on `x-amz-*` headers
 * that the signature never covered. If any of these start passing, the
 * privilege escalation is back.
 *
 * The list is deliberately weighted towards headers that grant authority
 * or change how the request gets interpreted, not just ACLs.
 */
TEST_F(SigV4CanonicalHeaders, UnsignedXAmzHeadersAreRejected)
{
  static const char* const attack_headers[] = {
      /* the original CVE vectors */
      "HTTP_X_AMZ_ACL",
      "HTTP_X_AMZ_COPY_SOURCE",
      "HTTP_X_AMZ_GRANT_FULL_CONTROL",
      "HTTP_X_AMZ_GRANT_READ",
      "HTTP_X_AMZ_GRANT_WRITE",
      "HTTP_X_AMZ_GRANT_READ_ACP",
      "HTTP_X_AMZ_GRANT_WRITE_ACP",
      "HTTP_X_AMZ_META_INJECTED",
      "HTTP_X_AMZ_METADATA_DIRECTIVE",
      /* credential inputs. x-amz-content-sha256 gets covered in the
     * presigned test instead, because BASE_SIGNED already signs it here. */
      "HTTP_X_AMZ_SECURITY_TOKEN",
      /* object-lock: an unrecoverable storage DoS if you can forge it */
      "HTTP_X_AMZ_BYPASS_GOVERNANCE_RETENTION",
      "HTTP_X_AMZ_OBJECT_LOCK_MODE",
      "HTTP_X_AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE",
      "HTTP_X_AMZ_OBJECT_LOCK_LEGAL_HOLD",
      /* attacker picks the key protecting the victims upload */
      "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION",
      "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_AWS_KMS_KEY_ID",
      "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM",
      "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY",
      "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5",
      /* body-framing switches */
      "HTTP_X_AMZ_DECODED_CONTENT_LENGTH",
      "HTTP_X_AMZ_TRAILER",
      /* stored open redirect, tagging, tiering */
      "HTTP_X_AMZ_WEBSITE_REDIRECT_LOCATION",
      "HTTP_X_AMZ_TAGGING",
      "HTTP_X_AMZ_TAGGING_DIRECTIVE",
      "HTTP_X_AMZ_STORAGE_CLASS",
      /* an unsigned checksum header isnt any more trustworthy than any other
     * unsigned x-amz- header when it shows up as a *request header* */
      "HTTP_X_AMZ_CHECKSUM_CRC32C",
  };
  for (const char* const hdr : attack_headers) {
    EXPECT_FALSE(canonicalize({{hdr, "attacker-supplied"}}, BASE_SIGNED))
        << "unsigned " << hdr << " was accepted, CVE-2026-54330 is back";
  }
}

/*
 * [INVARIANT] The presigned-URL shape specifically.
 *
 * A presigned URL signs just `host` and carries its SignedHeaders in the
 * query string (using_qs=true). Thats the exact shape CVE-2026-54330 got
 * reported against, and the fixtures default (using_qs=false) doesnt
 * exercise that path. Also covers the boto2-compat abstractor, which
 * passes force_boto2_compat=true.
 */
TEST_F(SigV4CanonicalHeaders, PresignedUnsignedXAmzHeadersAreRejected)
{
  for (const bool boto2 : {false, true}) {
    EXPECT_TRUE(canonicalize_presigned({}, boto2))
        << "a bare presigned request should still canonicalize";
    EXPECT_FALSE(
        canonicalize_presigned({{"HTTP_X_AMZ_ACL", "public-read"}}, boto2));
    EXPECT_FALSE(canonicalize_presigned(
        {{"HTTP_X_AMZ_COPY_SOURCE", "/victim/secret"}}, boto2));
    EXPECT_FALSE(canonicalize_presigned(
        {{"HTTP_X_AMZ_SECURITY_TOKEN", "forged"}}, boto2));
  }
}

/*
 * [INVARIANT] The combination case. This is the one this patch actually
 * puts at risk. An unsigned `x-amz-*` header still has to be rejected
 * when theres also an unsigned content-type in the same request. A future
 * refactor that relaxed the header checks "because content-type is
 * unsigned anyway" would reopen the CVE, and only this test would catch
 * it.
 */
TEST_F(
    SigV4CanonicalHeaders,
    UnsignedXAmzStillRejectedAlongsideUnsignedContentType)
{
  EXPECT_FALSE(canonicalize(
      {{"CONTENT_TYPE", "application/json"}, {"HTTP_X_AMZ_ACL", "public-read"}},
      BASE_SIGNED));
  EXPECT_FALSE(canonicalize(
      {{"CONTENT_TYPE", "application/json"},
       {"HTTP_X_AMZ_COPY_SOURCE", "/victim/secret"}},
      BASE_SIGNED));
  EXPECT_FALSE(canonicalize(
      {{"CONTENT_TYPE", "application/json"}, {"HTTP_X_AMZ_ACL", "public-read"}},
      "host", true, false, false));
}

/*
 * [INVARIANT] The x-amz scan pairs emap.lower_bound(), which uses the
 * maps case-INsensitive ltstr_nocase comparator, with a separate
 * boost::istarts_with guard. Thats a subtle pairing thats easy to break,
 * so pin it with a case-variant key.
 */
TEST_F(SigV4CanonicalHeaders, UnsignedXAmzRejectedRegardlessOfEnvKeyCase)
{
  EXPECT_FALSE(canonicalize({{"http_x_amz_acl", "public-read"}}, BASE_SIGNED));
  EXPECT_FALSE(canonicalize({{"Http_X_Amz_Acl", "public-read"}}, BASE_SIGNED));
}

/* [INVARIANT] rgw_sigv4_insecure=true restores the pre-CVE behaviour, and
 * has to keep doing so. Multisite upgrades depend on it. */
TEST_F(SigV4CanonicalHeaders, InsecureOptionRestoresOldBehaviour)
{
  set_insecure(true);
  EXPECT_TRUE(canonicalize({{"HTTP_X_AMZ_ACL", "public-read"}}, BASE_SIGNED));
  EXPECT_TRUE(canonicalize({{"CONTENT_TYPE", "application/json"}}, BASE_SIGNED));
}

/*
 * [REGRESSION] The real-world breakage.
 *
 * AWS documents content-type as OPTIONAL in the signature:
 *   "You must include the host header (HTTP/1.1) [...] and any `x-amz-*`
 *    headers in the signature. You can optionally include other standard
 *    headers in the signature, such as content-type."
 *   "For the purpose of calculating an authorization signature, only the
 *    host and any `x-amz-*` headers are required[.]"
 * (IAM UG, "Create a signed AWS API request")
 *
 * Real AWS S3 accepts these requests, and so does every SDK-generated
 * presigned PUT URL that a browser uploads to (of course browsers always
 * set a content-type). minio-go's streaming signer also drops content-type
 * from SignedHeaders every time (see
 * pkg/signer/request-signature-streaming.go, ignoredStreamingHeaders),
 * which is the path every minio-go PutObject over plain HTTP takes.
 */
TEST_F(SigV4CanonicalHeaders, UnsignedContentTypeIsAccepted)
{
  EXPECT_TRUE(canonicalize({{"CONTENT_TYPE", "application/json"}}, BASE_SIGNED));
  /* and in the presigned shape, which is the common case in the wild */
  EXPECT_TRUE(canonicalize_presigned({{"CONTENT_TYPE", "application/json"}}));
}

/*
 * [INVARIANT] A signed content-type still lands in CanonicalHeaders,
 * carrying the value that was actually in the request. Thats what makes a
 * tampered content-type fail: it changes the string-to-sign, so the
 * signature comparison downstream doesnt match.
 */
TEST_F(SigV4CanonicalHeaders, SignedContentTypeIsCanonicalized)
{
  const auto canon = canonicalize(
      {{"CONTENT_TYPE", "application/json"}}, "content-type;" + BASE_SIGNED);
  ASSERT_TRUE(canon);
  EXPECT_NE(canon->find("content-type:application/json\n"), std::string::npos);

  /* tampering changes the canonical string, so different string-to-sign */
  const auto tampered = canonicalize(
      {{"CONTENT_TYPE", "text/html"}}, "content-type;" + BASE_SIGNED);
  ASSERT_TRUE(tampered);
  EXPECT_NE(*canon, *tampered);
}

/*
 * [REGRESSION] The request shape minio-go emits for a small single-shot
 * PutObject over plain HTTP with TrailingHeaders enabled. Every x-amz-
 * header IS signed; only content-type isnt.
 *
 * Note this only covers the canonicalization step. The trailing checksum
 * itself rides in the aws-chunked body and gets parsed much later by
 * AWSv4ComplMulti::complete() (rgw_auth_s3.cc), which doesnt run here.
 * Thats also precisely why a trailer can never be visible to this
 * function.
 */
TEST_F(SigV4CanonicalHeaders, MinioGoStreamingTrailerPutObjectIsAccepted)
{
  const auto canon = canonicalize(
      {
          {"CONTENT_TYPE", "application/json"},
          {"CONTENT_LENGTH", "1234"},
          {"HTTP_CONTENT_ENCODING", "aws-chunked"},
          {"HTTP_X_AMZ_CONTENT_SHA256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"},
          {"HTTP_X_AMZ_DECODED_CONTENT_LENGTH", "1024"},
          {"HTTP_X_AMZ_TRAILER", "x-amz-checksum-crc32c"},
          {"HTTP_X_AMZ_CHECKSUM_ALGORITHM", "CRC32C"},
      },
      "content-encoding;content-length;host;x-amz-checksum-algorithm;"
      "x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;"
      "x-amz-trailer");
  ASSERT_TRUE(canon);
  EXPECT_NE(
      canon->find("x-amz-trailer:x-amz-checksum-crc32c\n"), std::string::npos);
}

/* A header-signed request carries its signature in Authorization. */
const std::string V4_HEADER{
    "AWS4-HMAC-SHA256 Credential=testid/20260101/us-east-1/s3/aws4_request, "
    "SignedHeaders=host, Signature="
    "0000000000000000000000000000000000000000000000000000000000000000"};
const std::string V2_HEADER{"AWS testid:c2lnbmF0dXJl"};

/* A presigned url carries the signing parameters in the query string. */
const std::string V4_QUERY{
    "X-Amz-Algorithm=AWS4-HMAC-SHA256"
    "&X-Amz-Credential=testid%2F20260101%2Fus-east-1%2Fs3%2Faws4_request"
    "&X-Amz-Date=20260101T000000Z&X-Amz-Expires=300&X-Amz-SignedHeaders=host"
    "&X-Amz-Signature="
    "0000000000000000000000000000000000000000000000000000000000000000"};
const std::string V2_QUERY{
    "AWSAccessKeyId=testid&Expires=1700000000&Signature=c2ln"};

/* The replay: the presigned signature is moved into the Authorization
 * header and X-Amz-Signature is dropped, but X-Amz-Algorithm stays in the
 * query. */
const std::string V4_QUERY_NO_SIG{
    "X-Amz-Algorithm=AWS4-HMAC-SHA256"
    "&X-Amz-Credential=testid%2F20260101%2Fus-east-1%2Fs3%2Faws4_request"
    "&X-Amz-Date=20260101T000000Z&X-Amz-Expires=300&X-Amz-SignedHeaders=host"};

class DisableSignatureUrl : public ::testing::Test {
protected:
  CephContext* cct = g_ceph_context;

  void
  set_option(bool on)
  {
    cct->_conf.set_val(
        "rgw_s3_auth_disable_signature_url", on ? "true" : "false");
    cct->_conf.apply_changes(nullptr);
  }

  /* Run get_auth_data() over a request with the given Authorization header
   * (if any) and query string, and return the value it throws, or 0. */
  int
  run(const std::map<std::string, std::string>& extra_env,
      const std::string& query)
  {
    RGWEnv env;
    env.init(cct);
    env.set("REQUEST_METHOD", "GET");
    env.set("HTTP_HOST", "rgw.example.com");
    for (const auto& [key, val] : extra_env) {
      env.set(key, val);
    }

    RGWProcessEnv penv;
    req_state s(cct, penv, &env, 0);
    if (!query.empty()) {
      s.info.args.set(query);
      s.info.args.parse(&s);
    }

    rgw::auth::s3::AWSGeneralAbstractor abstractor(cct);
    try {
      abstractor.get_auth_data(&s);
    } catch (int err) {
      return err;
    }
    return 0;
  }
};

/* A header-signed SigV4 request is not a presigned url. */
TEST_F(DisableSignatureUrl, HeaderSignedV4NotDenied)
{
  set_option(true);
  EXPECT_NE(-ERR_PRESIGNED_URL_DISABLED,
            run({{"HTTP_AUTHORIZATION", V4_HEADER}}, ""));
}

/* A header-signed SigV2 request is not a presigned url. */
TEST_F(DisableSignatureUrl, HeaderSignedV2NotDenied)
{
  set_option(true);
  EXPECT_NE(-ERR_PRESIGNED_URL_DISABLED,
            run({{"HTTP_AUTHORIZATION", V2_HEADER}}, ""));
}

/* [INVARIANT] a presigned v4 url whose signature is replayed through the
 * Authorization header is still denied, because X-Amz-Algorithm rides in
 * the query. */
TEST_F(DisableSignatureUrl, PresignedV4ReplayedInHeaderDenied)
{
  set_option(true);
  EXPECT_EQ(-ERR_PRESIGNED_URL_DISABLED,
            run({{"HTTP_AUTHORIZATION", V4_HEADER}}, V4_QUERY_NO_SIG));
}

/* [INVARIANT] a presigned v4 url is denied. */
TEST_F(DisableSignatureUrl, PresignedV4Denied)
{
  set_option(true);
  EXPECT_EQ(-ERR_PRESIGNED_URL_DISABLED, run({}, V4_QUERY));
}

/* [INVARIANT] a presigned v2 url is denied. */
TEST_F(DisableSignatureUrl, PresignedV2Denied)
{
  set_option(true);
  EXPECT_EQ(-ERR_PRESIGNED_URL_DISABLED, run({}, V2_QUERY));
}

/* [INVARIANT] with the option off nothing is denied for it. */
TEST_F(DisableSignatureUrl, OptionOffDeniesNothing)
{
  set_option(false);
  EXPECT_NE(-ERR_PRESIGNED_URL_DISABLED, run({}, V4_QUERY));
  EXPECT_NE(-ERR_PRESIGNED_URL_DISABLED,
            run({{"HTTP_AUTHORIZATION", V4_HEADER}}, V4_QUERY_NO_SIG));
}

/* RGWHTTPArgs::parse() splits a query with rgw::for_each_query_param(),
 * which the log redaction shares. These pin what parse() produced before it
 * did: one leading '?' skipped, every '&' a separator, each part url-decoded
 * before it is split at its first '='. */
using arg_map = std::map<std::string, std::string>;

struct ParsedArgs {
  arg_map params;
  arg_map sys_params;
  arg_map sub_resources;
};

ParsedArgs
parse_args(const std::string& query)
{
  NoDoutPrefix dpp(g_ceph_context, ceph_subsys_rgw);
  RGWHTTPArgs args;
  args.set(query);
  EXPECT_EQ(0, args.parse(&dpp));
  return {args.get_params(), args.get_sys_params(), args.get_sub_resources()};
}

TEST(RGWHTTPArgsParse, Empty)
{
  const auto a = parse_args("");
  EXPECT_EQ(arg_map{}, a.params);
  EXPECT_EQ(arg_map{}, a.sys_params);
  EXPECT_EQ(arg_map{}, a.sub_resources);
}

TEST(RGWHTTPArgsParse, LoneQuestionMark)
{
  const auto a = parse_args("?");
  EXPECT_EQ((arg_map{{"", ""}}), a.params);
  EXPECT_EQ(arg_map{}, a.sys_params);
  EXPECT_EQ(arg_map{}, a.sub_resources);
}

TEST(RGWHTTPArgsParse, OnlyOneLeadingQuestionMarkIsSkipped)
{
  const auto a = parse_args("??a=1&&b");
  EXPECT_EQ((arg_map{{"?a", "1"}, {"", ""}, {"b", ""}}), a.params);
  EXPECT_EQ(arg_map{}, a.sys_params);
  EXPECT_EQ(arg_map{}, a.sub_resources);
}

TEST(RGWHTTPArgsParse, ValueKeepsLaterEquals)
{
  EXPECT_EQ((arg_map{{"a", "1=2"}}), parse_args("a=1=2").params);
}

TEST(RGWHTTPArgsParse, EncodedEqualsEndsTheName)
{
  EXPECT_EQ((arg_map{{"secret-key", "x"}}), parse_args("secret-key%3Dx").params);
}

TEST(RGWHTTPArgsParse, SubResourcesAndSysParams)
{
  const auto a = parse_args("acl&key&rgwx-zonegroup=z&X-Amz-Date=d&uid=u1");
  EXPECT_EQ((arg_map{{"acl", ""}, {"key", ""}, {"x-amz-date", "d"}, {"uid", "u1"}}),
            a.params);
  EXPECT_EQ((arg_map{{"rgwx-zonegroup", "z"}}), a.sys_params);
  EXPECT_EQ((arg_map{{"acl", ""}, {"key", ""}}), a.sub_resources);
}

/* The canonical request is logged with secret values masked; the hash must
 * still cover the request as the client signed it. */
TEST(SigV4CanonicalRequest, HashCoversTheUnmaskedRequest)
{
  auto& subsys = g_ceph_context->_conf->subsys;
  const auto old_log = subsys.get_log_level(ceph_subsys_rgw);
  subsys.set_log_level(ceph_subsys_rgw, 10); // build the masked log line too

  NoDoutPrefix dpp(g_ceph_context, ceph_subsys_rgw);
  const std::string qs = "access-key=AKID&secret-key=s3cr3t&uid=u1";
  const std::string hdrs = "host:rgw\nx-amz-date:20261201T000000Z\n"
                           "x-amz-security-token:c2Vzc2lvbg==\n";
  const std::string signed_hdrs = "host;x-amz-date;x-amz-security-token";
  const auto hash = rgw::auth::s3::get_v4_canon_req_hash(
      g_ceph_context, "PUT", "/admin/user", qs, hdrs, signed_hdrs,
      "UNSIGNED-PAYLOAD", &dpp);
  const std::string req = "PUT\n/admin/user\n" + qs + "\n" + hdrs + "\n" +
                          signed_hdrs + "\nUNSIGNED-PAYLOAD";
  EXPECT_EQ(calc_hash_sha256(req).to_str(), hash.to_str());

  subsys.set_log_level(ceph_subsys_rgw, old_log);
}

} // anonymous namespace

int
main(int argc, char** argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(
      nullptr, args, CEPH_ENTITY_TYPE_CLIENT, CODE_ENVIRONMENT_UTILITY,
      CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  (void)cct;
  common_init_finish(g_ceph_context);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
