// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <gtest/gtest.h>
#include <gmock/gmock.h>
#include "rgw_rest_swift.h"
#include "common/ceph_json.h"
#include "common/Formatter.h"
#include "global/global_context.h"
#include <sstream>

using namespace std;

TEST(RGWSwiftInfo, TempurlAllowedDigests)
{
  JSONFormatter formatter;

  // Wrap in parent section like production code does
  formatter.open_object_section("info");
  RGWInfo_ObjStore_SWIFT::list_tempurl_data(formatter, g_conf(), nullptr);
  formatter.close_section();

  stringstream ss;
  formatter.flush(ss);
  string output = ss.str();

  JSONParser parser;
  ASSERT_TRUE(parser.parse(output.c_str(), output.length()));

  // JSONFormatter drops the name of the top-level "info" section, so
  // "tempurl" is a direct child of the root
  JSONObj *tempurl_obj = parser.find_obj("tempurl");
  ASSERT_TRUE(tempurl_obj != nullptr);

  vector<string> methods;
  ASSERT_TRUE(JSONDecoder::decode_json("methods", methods, tempurl_obj));
  EXPECT_THAT(methods, testing::ElementsAre("GET", "HEAD", "PUT", "POST", "DELETE"));

  vector<string> allowed_digests;
  ASSERT_TRUE(JSONDecoder::decode_json("allowed_digests", allowed_digests, tempurl_obj));
  EXPECT_THAT(allowed_digests, testing::UnorderedElementsAre("sha1", "sha256", "sha512"));
}
