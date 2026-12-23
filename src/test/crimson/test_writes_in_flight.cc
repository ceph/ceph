// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// Which write a resent request has to wait for

#include <map>

#include <gtest/gtest.h>

#include "crimson/osd/writes_in_flight.h"

using crimson::osd::find_write_in_flight;

namespace {

struct write_t {
  unsigned pending;
  eversion_t at_version;
};
using writes_t = std::map<ceph_tid_t, write_t>;

const eversion_t FIRST(10, 1);
const eversion_t SECOND(10, 2);
const eversion_t THIRD(10, 3);

}

TEST(WritesInFlight, FindsTheVersion)
{
  writes_t writes{{1, {2, FIRST}}, {2, {1, SECOND}}, {3, {2, THIRD}}};
  EXPECT_EQ(find_write_in_flight(writes, FIRST), &writes.at(1));
  EXPECT_EQ(find_write_in_flight(writes, SECOND), &writes.at(2));
  EXPECT_EQ(find_write_in_flight(writes, THIRD), &writes.at(3));
}

// The writes before and after it are to other objects, and slower. The request
// must not wait for the one after it.
TEST(WritesInFlight, FinishedBetweenOthers)
{
  writes_t writes{{1, {1, FIRST}}, {3, {1, THIRD}}};
  EXPECT_EQ(find_write_in_flight(writes, SECOND), nullptr);
}

TEST(WritesInFlight, FinishedBeforeAllOthers)
{
  writes_t writes{{2, {1, SECOND}}, {3, {1, THIRD}}};
  EXPECT_EQ(find_write_in_flight(writes, FIRST), nullptr);
}

TEST(WritesInFlight, FinishedAfterAllOthers)
{
  writes_t writes{{1, {1, FIRST}}, {2, {1, SECOND}}};
  EXPECT_EQ(find_write_in_flight(writes, THIRD), nullptr);
}

// These have no version
TEST(WritesInFlight, WritesToTempObjects)
{
  writes_t writes{{1, {1, eversion_t()}}, {2, {1, eversion_t()}}};
  EXPECT_EQ(find_write_in_flight(writes, FIRST), nullptr);
  writes.emplace(3, write_t{1, FIRST});
  EXPECT_EQ(find_write_in_flight(writes, FIRST), &writes.at(3));
}

// All replicas have answered, and those who wait for it are being woken
TEST(WritesInFlight, NothingIsMissing)
{
  writes_t writes{{1, {0, FIRST}}, {2, {1, SECOND}}};
  EXPECT_EQ(find_write_in_flight(writes, FIRST), nullptr);
  writes.clear();
  EXPECT_EQ(find_write_in_flight(writes, FIRST), nullptr);
}
