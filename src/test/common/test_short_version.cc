// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/short_version.h"

#include <algorithm>
#include <random>
#include <string>
#include <vector>

#include <gtest/gtest.h>

using ceph::compare_short_versions;
using ceph::short_version_is_valid;

namespace {

bool version_less(const std::string& a, const std::string& b)
{
  return compare_short_versions(a, b) < 0;
}

// Check that each version of the list is lower than the next one.
void expect_ascending(const std::vector<std::string>& versions)
{
  for (size_t i = 0; i + 1 < versions.size(); ++i) {
    const auto& lower = versions[i];
    const auto& higher = versions[i + 1];
    EXPECT_TRUE(compare_short_versions(lower, higher) < 0)
      << lower << " < " << higher;
    EXPECT_TRUE(compare_short_versions(higher, lower) > 0)
      << higher << " > " << lower;
  }
}

// The order of the tracker ticket of the version schema.
const std::vector<std::string> ticket_order = {
  "23.0.0-dev",
  "23.0.0-rc.1",
  "23.0.0-stream",
  "23.0.1-dev",
  "23.0.1-rc.1",
  "23.0.1-stream",
  "23.1.0-dev",
  "23.1.0-rc.1",
  "23.1.0",
  "23.1.1-dev",
  "23.1.1",
  "23.1.2",
  "23.2.0-dev",
  "23.2.0-rc.1",
  "23.2.0",
  "24.0.0-dev",
};

} // anonymous namespace

TEST(ShortVersionIsValid, SemVer)
{
  EXPECT_TRUE(short_version_is_valid("23.1.0"));
  EXPECT_TRUE(short_version_is_valid("20.3.0"));
  EXPECT_TRUE(short_version_is_valid("0.0.0"));
  EXPECT_TRUE(short_version_is_valid("23.0.0-dev"));
  EXPECT_TRUE(short_version_is_valid("23.0.0-rc.1"));
  EXPECT_TRUE(short_version_is_valid("23.0.0-stream"));
  EXPECT_TRUE(short_version_is_valid("22.0.0-dev+169066.gcb03ba2e3"));
  EXPECT_TRUE(short_version_is_valid("22.0.0-dev+gcb03ba2e3"));
  EXPECT_TRUE(short_version_is_valid("23.1.0+5.gabcdef123"));
  EXPECT_TRUE(short_version_is_valid("23.0.0-rc.1+3.g123456789"));
  EXPECT_TRUE(short_version_is_valid("23.0.0-dev-1.x-y"));
}

TEST(ShortVersionIsValid, OldScheme)
{
  EXPECT_TRUE(short_version_is_valid("20.3.0-3803-g63ca1ffb5a2"));
  EXPECT_TRUE(short_version_is_valid("01.2.3-1234-g1234deed"));
  EXPECT_TRUE(short_version_is_valid("20.1.0-144.el9cp"));
  EXPECT_TRUE(short_version_is_valid("19.2.3-0-g0"));
}

TEST(ShortVersionIsValid, Invalid)
{
  for (const char* v : {
         "", "foo", "20", "20.3", "20.3.", "20.3.0.", "20.3.0.1",
         "20.3.0-1234", "20.3.0-1234-g", "20.3.0-1234-gXYZ",
         "20.3.0-1234-G63ca", "20.1.0-145.el", "20.1.0-145.el9",
         "20.1.0-145.elcp", "20.1.0-145.el9CP",
         "v23.1.0", " 23.1.0", "23.1.0 ", "23.1.0-", "23.1.0+",
         "23.1.0-rc..1", "23.1.0-rc.", "23.1.0-rc.1+", "23.1.0-rc.1+a..b",
         "23.1.0-rc.1+a+b", "23.1.0-rc_1", "23.1.0-.rc", "23.1.0--rc",
         "23.1.0+a_b", "23.1.0foo", "a.b.c", "-1.0.0", "1.-1.0"}) {
    EXPECT_FALSE(short_version_is_valid(v)) << '"' << v << '"';
  }
}

TEST(CompareShortVersions, TicketOrderNeighbors)
{
  expect_ascending(ticket_order);
}

TEST(CompareShortVersions, TicketOrderSort)
{
  std::mt19937 rng(78900);
  for (int i = 0; i < 20; ++i) {
    auto versions = ticket_order;
    std::shuffle(versions.begin(), versions.end(), rng);
    std::sort(versions.begin(), versions.end(), version_less);
    EXPECT_EQ(ticket_order, versions);
  }
}

TEST(CompareShortVersions, PreRelease)
{
  expect_ascending({"23.0.0-rc.2", "23.0.0-rc.10"});
  expect_ascending({"23.0.0-rc.1", "23.0.0"});
  expect_ascending({"23.0.0-stream", "23.0.0"});
  // SemVer 2.0: numeric identifiers are lower than alphanumeric ones, and
  // a shorter list of identifiers is lower if all others are equal.
  expect_ascending({"1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-alpha.beta",
                    "1.0.0-beta", "1.0.0-beta.2", "1.0.0-beta.11",
                    "1.0.0-rc.1", "1.0.0"});
}

TEST(CompareShortVersions, BuildMetadata)
{
  expect_ascending({"22.0.0-dev", "22.0.0-dev+9.gaaaaaaaaa",
                    "22.0.0-dev+10.gbbbbbbbbb", "22.0.0-rc.1"});
  expect_ascending({"22.0.0-dev+gaaaaaaaaa", "22.0.0-rc.1"});
  expect_ascending({"23.1.0", "23.1.0+1.gaaaaaaaaa", "23.1.1-dev"});
}

TEST(CompareShortVersions, Numbers)
{
  expect_ascending({"19.2.9", "19.2.10"});
  expect_ascending({"9.2.0", "10.0.0"});
  expect_ascending({"19.9.0", "19.10.0"});
  expect_ascending({"1.0.0", "99999999999999999999999.0.0"});
}

TEST(CompareShortVersions, OldScheme)
{
  expect_ascending({"19.2.3", "19.2.3-5-gabc1234", "19.2.3-10-gdef5678",
                    "19.2.4"});
  expect_ascending({"20.1.0", "20.1.0-144.el9cp", "20.1.0-145.el9cp",
                    "20.1.1"});
  expect_ascending({"21.2.0-123-gabcdef1", "22.0.0-dev+1.gabcdef123"});
  expect_ascending({"19.2.3-rc.1", "19.2.3", "19.2.3-1-gabcdef1"});
}

TEST(CompareShortVersions, LeadingZeros)
{
  // the versions of qa/standalone/misc/ver-health.sh
  expect_ascending({"01.00.00-gversion-test", "02.00.00-gversion-test",
                    "22.0.0-dev+169066.gcb03ba2e3"});
}

TEST(CompareShortVersions, NotParsable)
{
  expect_ascending({"", "garbage", "0.0.1"});
  expect_ascending({"", "0.0.0"});
  expect_ascending({"garbage", "0.0.0-dev"});
}

TEST(ShortVersionIsValid, UnknownSuffix)
{
  EXPECT_FALSE(short_version_is_valid("19.2.1.5"));
  EXPECT_FALSE(short_version_is_valid("19.2.1~rc1"));
  EXPECT_FALSE(short_version_is_valid("19.2.1_x"));
}

// A version with a numeric X.Y.Z core and a suffix of no known form is
// ordered by its core. For the same core, it is lower than all known
// forms, also lower than a pre-release.
TEST(CompareShortVersions, UnknownSuffix)
{
  expect_ascending({"18.2.0", "19.2.1.5", "19.2.2"});
  expect_ascending({"18.2.0-155.el9cp", "19.2.1~rc1", "19.2.1-dev"});
  expect_ascending({"19.2.1.5", "19.2.1-rc.1", "19.2.1", "19.2.1+1.ga",
                    "19.2.1-5-gabc1234"});
  expect_ascending({"19.2.1_x", "19.2.1-rc.1"});
  // a string without a numeric core stays lowest
  expect_ascending({"", "garbage", "v19.2.1", "0.0.0.1", "0.0.0-dev"});
  // two unknown suffixes of the same core compare as text
  expect_ascending({"19.2.1.10", "19.2.1.5", "19.2.1_x", "19.2.1~rc1"});
}

TEST(CompareShortVersions, TotalOrder)
{
  std::vector<std::string> versions = ticket_order;
  for (const char* v : {
         "", "garbage", "0.0.1", "23.0.0-rc.2", "23.0.0-rc.10", "23.0.0",
         "22.0.0-dev", "22.0.0-dev+9.gaaaaaaaaa", "22.0.0-dev+10.gbbbbbbbbb",
         "22.0.0-rc.1", "19.2.9", "19.2.10", "19.2.3", "19.2.3-5-gabc1234",
         "19.2.3-10-gdef5678", "19.2.4", "20.1.0", "20.1.0-144.el9cp",
         "20.1.0-145.el9cp", "20.1.1", "21.2.0-123-gabcdef1",
         "22.0.0-dev+1.gabcdef123", "01.00.00-gversion-test",
         "02.00.00-gversion-test", "22.0.0-dev+169066.gcb03ba2e3",
         "1.0.0", "01.0.0", "1.00.0", "23.0.0-rc.01", "23.0.0-rc.1+a",
         "23.0.0-rc.1+a.01", "23.0.0-rc.1+a.1", "19.2.3-05-gabc1234",
         "23.1.0-", "23.1.0+", "23.1.0-rc..1", "foo", "20", "19.2.1.5",
         "19.2.1~rc1", "19.2.1_x", "19.2.1.10", "19.2.1-rc.1", "19.2.1",
         "18.2.0", "19.2.2", "v19.2.1", "23.1.0--rc", "23.1.0.0"}) {
    versions.emplace_back(v);
  }
  for (const auto& a : versions) {
    for (const auto& b : versions) {
      auto ab = compare_short_versions(a, b);
      auto ba = compare_short_versions(b, a);
      int holds = (ab < 0) + (ab > 0) + (ab == 0);
      EXPECT_EQ(1, holds) << a << " vs " << b;
      EXPECT_EQ(ab == 0, a == b) << a << " vs " << b;
      EXPECT_EQ(ab < 0, ba > 0) << a << " vs " << b;
      for (const auto& c : versions) {
        if (ab < 0 && compare_short_versions(b, c) < 0) {
          EXPECT_TRUE(compare_short_versions(a, c) < 0)
            << a << " < " << b << " < " << c;
        }
      }
    }
  }
}
