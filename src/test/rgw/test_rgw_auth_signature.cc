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

#include "rgw_auth_signature.h"

#include <string>
#include <string_view>

#include <gtest/gtest.h>

using namespace std::literals;

namespace {

/* SigV4 example signature from the AWS documentation (64 lowercase hex). */
constexpr std::string_view V4_SIG =
    "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7";

/* Shaped like a SigV2 signature: base64 of an HMAC-SHA1 digest, 28 characters. */
constexpr std::string_view V2_SIG = "bWq2s1WEIj+Ydj0vQ697zp+IXMU=";

TEST(RGWSignatureEqual, EqualSigV4)
{
  const std::string copy{V4_SIG};
  EXPECT_TRUE(rgw_signature_equal(copy, V4_SIG));
}

TEST(RGWSignatureEqual, EqualSigV2)
{
  const std::string copy{V2_SIG};
  EXPECT_TRUE(rgw_signature_equal(copy, V2_SIG));
}

TEST(RGWSignatureEqual, DifferentSameLength)
{
  std::string first{V4_SIG};
  first.front() = (first.front() == '0') ? '1' : '0';
  EXPECT_FALSE(rgw_signature_equal(first, V4_SIG));

  std::string last{V4_SIG};
  last.back() = (last.back() == '0') ? '1' : '0';
  EXPECT_FALSE(rgw_signature_equal(last, V4_SIG));

  std::string v2{V2_SIG};
  v2[10] = (v2[10] == 'A') ? 'B' : 'A';
  EXPECT_FALSE(rgw_signature_equal(v2, V2_SIG));
}

TEST(RGWSignatureEqual, DifferentLength)
{
  /* A correct prefix of the expected signature, in either direction, must not
   * match. */
  EXPECT_FALSE(rgw_signature_equal(V4_SIG.substr(0, V4_SIG.size() - 1), V4_SIG));
  EXPECT_FALSE(rgw_signature_equal(V4_SIG, V4_SIG.substr(0, V4_SIG.size() - 1)));
  EXPECT_FALSE(rgw_signature_equal(std::string{V4_SIG} + "0", V4_SIG));
  EXPECT_FALSE(rgw_signature_equal(V4_SIG.substr(0, 1), V4_SIG));
  EXPECT_FALSE(rgw_signature_equal(V2_SIG, V4_SIG));
}

TEST(RGWSignatureEqual, Empty)
{
  EXPECT_TRUE(rgw_signature_equal(""sv, ""sv));
  EXPECT_TRUE(rgw_signature_equal(std::string_view{}, std::string_view{}));
  EXPECT_FALSE(rgw_signature_equal(""sv, V4_SIG));
  EXPECT_FALSE(rgw_signature_equal(V4_SIG, ""sv));
  EXPECT_FALSE(rgw_signature_equal(""sv, V2_SIG));
}

TEST(RGWSignatureEqual, ComparesEveryByte)
{
  /* The comparison is over the full length, not up to a NUL. */
  EXPECT_TRUE(rgw_signature_equal("ab\0cd"sv, "ab\0cd"sv));
  EXPECT_FALSE(rgw_signature_equal("ab\0cd"sv, "ab\0ce"sv));
}

} // anonymous namespace
