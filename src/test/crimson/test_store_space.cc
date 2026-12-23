// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// The decision whether an OSD has space for one more backfill

#include <gtest/gtest.h>

#include "crimson/osd/store_space.h"

using crimson::osd::BackfillReservation;
using crimson::osd::StoreSpace;
using crimson::osd::StoreSpaces;

namespace {

store_statfs_t make_statfs(uint64_t total, uint64_t used)
{
  store_statfs_t st;
  st.total = total;
  st.available = total - used;
  return st;
}

constexpr double max_ratio = 0.9;

}

TEST(StoreSpace, CountsAcceptedBackfills)
{
  StoreSpace space;
  space.update(make_statfs(1000, 500));

  BackfillReservation first, second;
  EXPECT_TRUE(first.try_reserve(space, 300, 0, max_ratio));
  EXPECT_TRUE(first.is_active());
  // each of them fits, but not both
  EXPECT_FALSE(second.try_reserve(space, 300, 0, max_ratio));
  EXPECT_FALSE(second.is_active());
  EXPECT_EQ(space.get_reserved(), 300);
  // up to the limit
  EXPECT_TRUE(second.try_reserve(space, 100, 0, max_ratio));
  EXPECT_EQ(space.get_reserved(), 400);

  first.release();
  EXPECT_EQ(space.get_reserved(), 100);
  EXPECT_TRUE(second.try_reserve(space, 300, 0, max_ratio));
  EXPECT_EQ(space.get_reserved(), 300);
}

TEST(StoreSpace, CountsOnlyWhatIsMissing)
{
  StoreSpace space;
  space.update(make_statfs(1000, 800));

  BackfillReservation reservation;
  EXPECT_FALSE(reservation.try_reserve(space, 700, 500, max_ratio));
  EXPECT_TRUE(reservation.try_reserve(space, 700, 650, max_ratio));
  EXPECT_EQ(space.get_reserved(), 50);
  // the PG gets smaller
  EXPECT_TRUE(reservation.try_reserve(space, 500, 650, max_ratio));
  EXPECT_EQ(space.get_reserved(), 0);
}

TEST(StoreSpace, ShrinksAsDataArrives)
{
  StoreSpace space;
  space.update(make_statfs(1000, 100));

  BackfillReservation reservation;
  ASSERT_TRUE(reservation.try_reserve(space, 500, 100, max_ratio));
  EXPECT_EQ(space.get_reserved(), 400);
  reservation.add_present(150);
  EXPECT_EQ(space.get_reserved(), 250);
  // an old object is removed
  reservation.add_present(-50);
  EXPECT_EQ(space.get_reserved(), 300);
  // more than expected: clients write to the PG
  reservation.add_present(1000);
  EXPECT_EQ(space.get_reserved(), 0);
  reservation.release();
  EXPECT_EQ(space.get_reserved(), 0);
  // too late, the backfill has ended
  reservation.add_present(10);
  EXPECT_EQ(space.get_reserved(), 0);
}

TEST(StoreSpace, ReleasesWithThePG)
{
  StoreSpace space;
  space.update(make_statfs(1000, 100));
  {
    BackfillReservation reservation;
    ASSERT_TRUE(reservation.try_reserve(space, 500, 0, max_ratio));
    EXPECT_EQ(space.get_reserved(), 500);
  }
  EXPECT_EQ(space.get_reserved(), 0);
}

TEST(StoreSpace, OneForEachShardOfTheStore)
{
  StoreSpaces spaces;
  spaces.update({make_statfs(1000, 100), make_statfs(1000, 800)});

  // on average the store is half full
  BackfillReservation first, second;
  EXPECT_TRUE(first.try_reserve(spaces.get(0), 200, 0, max_ratio));
  EXPECT_FALSE(second.try_reserve(spaces.get(1), 200, 0, max_ratio));

  spaces.update({make_statfs(1000, 300), make_statfs(1000, 100)});
  EXPECT_EQ(spaces.get(0).get_reserved(), 200);
  EXPECT_TRUE(second.try_reserve(spaces.get(1), 200, 0, max_ratio));
}

// PG::check_failsafe_full() aborts the OSD: it must not count what is only
// reserved, nor another shard of the store.
TEST(StoreSpace, UsedRatio)
{
  StoreSpaces spaces;
  StoreSpace not_asked_yet;
  EXPECT_EQ(not_asked_yet.get_used_ratio(), 0);

  spaces.update({make_statfs(1000, 100), make_statfs(1000, 980)});
  EXPECT_DOUBLE_EQ(spaces.get(0).get_used_ratio(), 0.1);
  EXPECT_DOUBLE_EQ(spaces.get(1).get_used_ratio(), 0.98);

  spaces.get(0).adjust(900);
  EXPECT_DOUBLE_EQ(spaces.get(0).get_used_ratio(), 0.1);
}

TEST(StoreSpace, OneForAll)
{
  StoreSpaces spaces;
  spaces.update({make_statfs(1000, 100)});
  EXPECT_EQ(&spaces.get(0), &spaces.get(5));
}
