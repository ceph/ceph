// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <string>
#include <string_view>

#include <gtest/gtest.h>

#include "include/uuid.h"

namespace {

uuid_d parse(const char *s)
{
  uuid_d u;
  EXPECT_TRUE(u.parse(s)) << s;
  return u;
}

uuid_d name_based(const uuid_d& ns, std::string_view name)
{
  uuid_d u;
  u.generate_name_based(ns, name);
  return u;
}

} // anonymous namespace

TEST(uuid, NameBasedKnownValues)
{
  // the DNS namespace of RFC 4122; the values are what Python's
  // uuid.uuid5() gives
  auto dns = parse("6ba7b810-9dad-11d1-80b4-00c04fd430c8");
  EXPECT_EQ("886313e1-3b8a-5372-9b90-0c9aee199e5d",
            name_based(dns, "python.org").to_string());

  auto fsid = parse("477e46f1-ae41-4e43-9c8f-72c918ab0a20");
  EXPECT_EQ("7d3ac0a9-1eaa-57eb-b9c4-729b7ca2a049",
            name_based(fsid, "client.4123 127.0.0.1:0/2894760517 12").to_string());
  EXPECT_EQ("85cbf1f6-c5c8-5c60-b2a5-23b9abc5596c",
            name_based(fsid, "").to_string());
}

TEST(uuid, NameBasedIsVersion5)
{
  auto s = name_based(parse("477e46f1-ae41-4e43-9c8f-72c918ab0a20"), "x").to_string();
  EXPECT_EQ('5', s[14]) << s;
  // RFC 4122 variant
  EXPECT_NE(std::string::npos, std::string("89ab").find(s[19])) << s;
}

TEST(uuid, NameBasedDependsOnNameAndNamespace)
{
  auto a = parse("477e46f1-ae41-4e43-9c8f-72c918ab0a20");
  auto b = parse("01234567-89ab-cdef-0123-456789abcdef");
  EXPECT_EQ(name_based(a, "x"), name_based(a, "x"));
  EXPECT_NE(name_based(a, "x"), name_based(a, "y"));
  EXPECT_NE(name_based(a, "x"), name_based(b, "x"));
  // all of the name counts, not just what comes before a NUL
  EXPECT_NE(name_based(a, std::string_view("x\0y", 3)),
            name_based(a, std::string_view("x\0z", 3)));
}
