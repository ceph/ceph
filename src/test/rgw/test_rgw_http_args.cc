// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Tests for RGWHTTPArgs::parse(), which reads the arguments that a request
 * is served with from its query string.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <iostream>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include <boost/algorithm/string/predicate.hpp>

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "global/global_init.h"

#include "rgw_auth_s3.h"
#include "rgw_common.h"

namespace {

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

TEST(RGWHTTPArgsParse, ValueKeepsLaterEquals)
{
  EXPECT_EQ((arg_map{{"a", "1=2"}}), parse_args("a=1=2").params);
}

/* Queries in the forms that clients send, and that RGW sends when it forwards
 * a request to the master zone, with the arguments they are served with. */
TEST(RGWHTTPArgsParse, WellFormedS3Queries)
{
  EXPECT_EQ((arg_map{{"list-type", "2"}, {"prefix", "a/b c"}, {"delimiter", "/"}}),
            parse_args("list-type=2&prefix=a%2Fb%20c&delimiter=%2F").params);
  EXPECT_EQ((arg_map{{"partNumber", "1"}, {"uploadId", "2~a b+c"}}),
            parse_args("partNumber=1&uploadId=2~a+b%2Bc").params);
  const auto get = parse_args("versionId=v1&response-content-type=text%2Fplain");
  EXPECT_EQ((arg_map{{"versionId", "v1"}, {"response-content-type", "text/plain"}}),
            get.params);
  EXPECT_EQ(get.params, get.sub_resources);
  const auto presigned = parse_args(
      "X-Amz-Algorithm=AWS4-HMAC-SHA256"
      "&X-Amz-Credential=AKID%2F20261201%2Fus-east-1%2Fs3%2Faws4_request"
      "&X-Amz-Date=20261201T000000Z&X-Amz-Expires=900"
      "&X-Amz-SignedHeaders=host&X-Amz-Signature=0123abcd");
  EXPECT_EQ((arg_map{{"x-amz-algorithm", "AWS4-HMAC-SHA256"},
                     {"x-amz-credential", "AKID/20261201/us-east-1/s3/aws4_request"},
                     {"x-amz-date", "20261201T000000Z"},
                     {"x-amz-expires", "900"},
                     {"x-amz-signedheaders", "host"},
                     {"x-amz-signature", "0123abcd"}}),
            presigned.params);
}

TEST(RGWHTTPArgsParse, WellFormedAdminQueries)
{
  const auto key = parse_args("key&uid=u1&subuser=s1&key-type=swift");
  EXPECT_EQ((arg_map{{"key", ""}, {"uid", "u1"}, {"subuser", "s1"},
                     {"key-type", "swift"}}),
            key.params);
  EXPECT_EQ((arg_map{{"key", ""}}), key.sub_resources);
  const auto subuser = parse_args("subuser&uid=u1&subuser=s1");
  EXPECT_EQ((arg_map{{"subuser", "s1"}, {"uid", "u1"}}), subuser.params);
  EXPECT_EQ((arg_map{{"subuser", ""}}), subuser.sub_resources);
  EXPECT_EQ((arg_map{{"caps", ""}, {"uid", "u1"}, {"user-caps", "usage=read"}}),
            parse_args("caps&uid=u1&user-caps=usage%3Dread").params);
  EXPECT_EQ((arg_map{{"policy", ""}}),
            parse_args("policy&bucket=b1&object=o1").sub_resources);
  EXPECT_EQ((arg_map{{"object", ""}}),
            parse_args("object&bucket=b1&object=o1").sub_resources);
  // forwarded to the master zone: one value per name, sorted by name, and an
  // empty value written as the bare name
  EXPECT_EQ((arg_map{{"key", ""}}),
            parse_args("key&key-type=swift&subuser=s1&uid=u1").sub_resources);
  EXPECT_EQ((arg_map{{"subuser", ""}}),
            parse_args("key-type=swift&subuser=s1&uid=u1").sub_resources);
  EXPECT_EQ((arg_map{{"object", ""}}),
            parse_args("bucket=b1&object=o1").sub_resources);
}

TEST(RGWHTTPArgsParse, EncodedEqualsStaysInTheName)
{
  EXPECT_EQ((arg_map{{"secret-key=x", ""}}), parse_args("secret-key%3Dx").params);
  EXPECT_EQ((arg_map{{"a", "1=2"}}), parse_args("a=1%3D2").params);
}

TEST(RGWHTTPArgsParse, EmptyParameterIsLeftOut)
{
  EXPECT_EQ((arg_map{{"a", ""}, {"b", "1"}}), parse_args("&a&&b=1&").params);
}

/* The parameters a request is served with must be the ones its SigV4
 * signature covers. get_v4_canonical_qs() leaves out empty parameters, splits
 * each parameter at its first '=', reads '+' as "%20" and decodes the name and
 * the value apart, so two queries with one canonical query must parse into
 * the same arguments. */
std::string
canonical_qs(const std::string& query, bool presigned = false)
{
  RGWEnv env;
  env.init(g_ceph_context);
  env.set("REQUEST_URI", "/bucket/obj?" + query);
  req_info info(g_ceph_context, &env);
  return rgw::auth::s3::get_v4_canonical_qs(info, presigned);
}

void
expect_same_args(const std::string& signed_query,
                 const std::string& sent_query)
{
  ASSERT_EQ(canonical_qs(signed_query), canonical_qs(sent_query));
  const auto a = parse_args(signed_query);
  const auto b = parse_args(sent_query);
  EXPECT_EQ(a.params, b.params) << sent_query;
  EXPECT_EQ(a.sys_params, b.sys_params) << sent_query;
  EXPECT_EQ(a.sub_resources, b.sub_resources) << sent_query;
}

TEST(RGWHTTPArgsParse, MalformedEscapeKeepsTheParameter)
{
  expect_same_args("acl", "acl=%zz");
  expect_same_args("tagging=", "tagging%4=");
  expect_same_args("versionId=v1", "versionId%=v1");
  expect_same_args("partNumber=1&uploadId=u1", "partNumber%=1&uploadId%=u1");
  expect_same_args("prefix=p%2F", "prefix%=p%2F");
  expect_same_args("caps&uid=u1&user-caps=usage%3Dread",
                   "caps=%zz&uid=u1&user-caps=usage%3Dread");
  EXPECT_EQ((arg_map{{"acl", ""}}), parse_args("acl=%zz").sub_resources);
  EXPECT_EQ((arg_map{{"versionId", "v1"}}), parse_args("versionId%=v1").params);
  // '+' is read as "%20", so a value that ends in "%+" holds an escape that is
  // not hex and decodes to nothing, as in the canonical query
  expect_same_args("x-amz-meta-a=", "x-amz-meta-a=v%+");
  expect_same_args("prefix=", "prefix=p%2F%+");
  EXPECT_EQ((arg_map{{"x-amz-meta-a", ""}}), parse_args("x-amz-meta-a=v%+").params);
  EXPECT_EQ((arg_map{{"a b", "c d"}}), parse_args("a+b=c%20d").params);
}

TEST(RGWHTTPArgsParse, EncodedEqualsDoesNotSplit)
{
  expect_same_args("versionId%3Dv1=", "versionId%3Dv1");
  expect_same_args("versionId=v2&versionId%3Dv1", "versionId%3Dv1&versionId=v2");
  EXPECT_EQ((arg_map{{"versionId", "v2"}, {"versionId=v1", ""}}),
            parse_args("versionId%3Dv1&versionId=v2").params);
}

/* The admin API chooses an operation by the admin sub-resource given without
 * a value; the same names can follow as arguments with a value. The order of
 * the parameters must not change the operation. */
TEST(RGWHTTPArgsParse, AdminSubResourceDoesNotDependOnOrder)
{
  expect_same_args("key&uid=u1&subuser=s1&key-type=swift",
                   "subuser=s1&key&uid=u1&key-type=swift");
  EXPECT_EQ((arg_map{{"key", ""}}),
            parse_args("subuser=s1&key&uid=u1&key-type=swift").sub_resources);
  EXPECT_EQ((arg_map{{"subuser", ""}}),
            parse_args("subuser=s1&uid=u1&subuser").sub_resources);
  EXPECT_EQ((arg_map{{"object", ""}}),
            parse_args("bucket=b1&object=o1&object").sub_resources);
  EXPECT_EQ((arg_map{{"policy", ""}}),
            parse_args("object=o1&policy&bucket=b1").sub_resources);
  // with no admin sub-resource given without a value, each one given is
  // filed, as a forwarded request that carries only subuser=s1 needs
  EXPECT_EQ((arg_map{{"subuser", ""}}),
            parse_args("subuser=s1&uid=u1").sub_resources);
  expect_same_args("caps&key&uid=u1", "key&caps&uid=u1");
  EXPECT_EQ((arg_map{{"caps", ""}, {"key", ""}}),
            parse_args("key&uid=u1&caps").sub_resources);
  // a value that decodes to nothing is no value, as in the canonical query
  expect_same_args("key&uid=u1&subuser=s1&key-type=swift",
                   "key=x%+&uid=u1&subuser=s1&key-type=swift");
  EXPECT_EQ((arg_map{{"key", ""}}),
            parse_args("key=x%+&uid=u1&subuser=s1&key-type=swift").sub_resources);
  // policy is filed whenever it is given, also with a value beside a name
  // without one
  expect_same_args("key&policy=x", "policy=x&key");
  EXPECT_EQ((arg_map{{"key", ""}, {"policy", ""}}),
            parse_args("policy=x&key").sub_resources);
  EXPECT_EQ((arg_map{{"key", ""}, {"policy", ""}}),
            parse_args("key&policy=x").sub_resources);
  EXPECT_EQ((arg_map{{"policy", ""}}),
            parse_args("policy=x&bucket=b1").sub_resources);
}

TEST(RGWHTTPArgsParse, AdminSubResourceRemoved)
{
  NoDoutPrefix dpp(g_ceph_context, ceph_subsys_rgw);
  RGWHTTPArgs args;
  args.set("key&uid=u1&subuser=s1");
  ASSERT_EQ(0, args.parse(&dpp));
  args.remove("key");
  EXPECT_EQ((arg_map{{"subuser", ""}}), args.get_sub_resources());
  args.append("quota", "");
  EXPECT_EQ((arg_map{{"quota", ""}}), args.get_sub_resources());
  args.append("policy", "x");
  EXPECT_EQ((arg_map{{"policy", ""}, {"quota", ""}}), args.get_sub_resources());
  args.remove("policy");
  EXPECT_EQ((arg_map{{"quota", ""}}), args.get_sub_resources());
}

TEST(RGWHTTPArgsParse, LeadingQuestionMarkIsPartOfTheName)
{
  EXPECT_EQ((arg_map{{"?", ""}}), parse_args("?").params);
  EXPECT_EQ((arg_map{{"??a", "1"}, {"b", ""}}), parse_args("??a=1&&b").params);
}

/* req_info takes the query after the first '?' of a request target; a
 * second '?' starts the first parameter's name, as in the canonical query. */
TEST(RGWHTTPArgsParse, QuestionMarkStartingTheQueryIsNotSkipped)
{
  expect_same_args("%3Facl=", "?acl=");
  EXPECT_EQ((arg_map{{"?acl", ""}}), parse_args("?acl").params);
  EXPECT_EQ(arg_map{}, parse_args("?acl").sub_resources);
  expect_same_args("%3FversionId=v1", "?versionId=v1");
}

/* parse() lower-cases a name that holds X-Amz-, so two spellings of one
 * name are one argument, while the canonical query keeps both parameters and
 * sorts them by name. Their order must not choose the value. */
TEST(RGWHTTPArgsParse, LowerCasedNameDoesNotDependOnOrder)
{
  expect_same_args("X-Amz-Meta-A=1&x-amz-meta-a=2",
                   "x-amz-meta-a=2&X-Amz-Meta-A=1");
  EXPECT_EQ((arg_map{{"x-amz-meta-a", "2"}}),
            parse_args("x-amz-meta-a=2&X-Amz-Meta-A=1").params);
  expect_same_args("X-Amz-Meta-A=1&X-Amz-Meta-a=2",
                   "X-Amz-Meta-a=2&X-Amz-Meta-A=1");
  // three spellings, in every order: the one that sorts last gives the value
  std::vector<std::string> spellings = {"X-Amz-Meta-A=2", "X-Amz-Meta-a=1",
                                        "x-amz-meta-a=3"};
  do {
    const auto q = spellings[0] + "&" + spellings[1] + "&" + spellings[2];
    EXPECT_EQ((arg_map{{"x-amz-meta-a", "3"}}), parse_args(q).params) << q;
  } while (std::next_permutation(spellings.begin(), spellings.end()));
  // the canonical query keeps the order of the values of one name, and the
  // last of them is the argument
  EXPECT_EQ((arg_map{{"x-amz-meta-a", "2"}}),
            parse_args("X-Amz-Meta-A=1&X-Amz-Meta-A=2").params);
  EXPECT_EQ((arg_map{{"x-amz-meta-a", "1"}}),
            parse_args("X-Amz-Meta-A=2&X-Amz-Meta-A=1").params);
}

/* Parsing a query must give the arguments that parsing its canonical query
 * gives; then two queries with one canonical query, which one signature
 * covers, are served with the same arguments. Checked for every query of one
 * or two parameters built from the names and values below; for each of those
 * parameters with a '+' put at every position, alone and beside other
 * parameters; for every order of three parameters from a set whose names
 * collide; each with the canonical query of a header-signed and of a
 * presigned request. A presigned canonical query leaves out X-Amz-Signature
 * in any case, which the parser keeps for authentication, so arguments of
 * that name are not compared. No parameter holds whitespace, which a request
 * target cannot hold. */
TEST(RGWHTTPArgsParse, SameCanonicalQuerySameArguments)
{
  const std::vector<std::string> names = {
    "acl", "%61cl", "acl%", "acl%4", "acl%zz", "acl%+", "acl+", "+acl",
    "%3Facl", "?acl", "versionId", "versionId%", "versionId%3Dv",
    "versionId%3dv", "X-Amz-Meta-A", "x-amz-meta-a", "X-Amz-Meta-a",
    "X-Amz-Meta-%41", "key", "%6Bey", "key%+", "subuser", "caps", "policy",
    "object", "rgwx-uid", "a+b", "a%20b", "a%2Bb", "X-Amz-Signature",
    "x-amz-signature", "X-AMZ-SIGNATURE"};
  const std::vector<std::string> values = {
    "", "=", "=v", "=%76", "=%zz", "=v%", "=v%2", "=%3D", "=a=b", "=+",
    "=%2B", "=%+", "=v%+", "=+%", "=%2+", "=%+2", "=v+%2B+"};
  const std::vector<std::string> partners = {
    "key", "subuser=s1", "X-Amz-Meta-a=1", "acl=%zz"};
  const std::vector<std::string> colliding = {
    "X-Amz-Meta-a=1", "X-Amz-Meta-A=2", "x-amz-meta-a=3", "X-Amz-Meta-%41=4",
    "key", "key=x%+", "subuser", "subuser=s1", "caps", "policy", "object",
    "object=o1"};
  std::vector<std::string> params;
  for (const auto& n : names) {
    for (const auto& v : values) {
      params.push_back(n + v);
    }
  }
  const auto no_signature = [] (arg_map m) {
    std::erase_if(m, [] (const auto& kv) {
      return boost::algorithm::iequals(kv.first, "x-amz-signature");
    });
    return m;
  };
  // a presigned query of X-Amz-Signature alone has an empty canonical query
  const auto signature_only = [] (const std::string& query) {
    std::string_view rest = query;
    for (;;) {
      const auto amp = rest.find('&');
      const auto param = rest.substr(0, amp);
      if (!boost::algorithm::iequals(param.substr(0, param.find('=')),
                                     "X-Amz-Signature")) {
        return false;
      }
      if (amp == std::string_view::npos) {
        return true;
      }
      rest.remove_prefix(amp + 1);
    }
  };
  long checked = 0;
  long mismatches = 0;
  const auto check = [&] (const std::string& query) {
    for (const bool presigned : {false, true}) {
      if (presigned && signature_only(query)) {
        continue;
      }
      const auto canonical = canonical_qs(query, presigned);
      auto a = parse_args(query);
      auto b = parse_args(canonical);
      if (presigned) {
        a.params = no_signature(a.params);
        b.params = no_signature(b.params);
      }
      ++checked;
      if (a.params != b.params || a.sys_params != b.sys_params ||
          a.sub_resources != b.sub_resources) {
        if (++mismatches <= 5) {
          ADD_FAILURE() << (presigned ? "presigned" : "header-signed")
                        << " query \"" << query << "\" parses unlike its"
                        << " canonical query \"" << canonical << "\"";
        }
      }
    }
  };
  for (const auto& p : params) {
    check(p);
    for (const auto& q : params) {
      check(p + "&" + q);
    }
    for (std::size_t i = 0; i <= p.size(); i++) {
      const auto plus = p.substr(0, i) + "+" + p.substr(i);
      check(plus);
      for (const auto& q : partners) {
        check(plus + "&" + q);
        check(q + "&" + plus);
      }
    }
  }
  for (std::size_t i = 0; i < colliding.size(); i++) {
    for (std::size_t j = 0; j < colliding.size(); j++) {
      for (std::size_t k = 0; k < colliding.size(); k++) {
        if (i != j && j != k && i != k) {
          check(colliding[i] + "&" + colliding[j] + "&" + colliding[k]);
        }
      }
    }
  }
  std::cout << "checked " << checked << " queries, " << mismatches
            << " parsed unlike their canonical query" << std::endl;
  EXPECT_EQ(0, mismatches);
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
