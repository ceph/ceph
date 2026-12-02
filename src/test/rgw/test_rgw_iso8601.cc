// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_common.h"

#include <cstdint>
#include <cstdio>
#include <ctime>
#include <string>

#include <gtest/gtest.h>

/* What rgw_to_iso8601() printed when it formatted with gmtime_r() and
 * strftime(), for comparison with what it prints now. */
static std::string through_gmtime(uint32_t sec, uint32_t nsec)
{
  const time_t epoch = sec;
  struct tm result;
  char date[128];
  char out[128];
  if (!gmtime_r(&epoch, &result) ||
      (strftime(date, sizeof(date), "%Y-%m-%dT%T", &result) == 0)) {
    return {};
  }
  snprintf(out, sizeof(out), "%s.%03dZ", date,
           static_cast<int>(nsec / 1000000));
  return out;
}

static std::string formatted(uint32_t sec, uint32_t nsec)
{
  std::string s;
  rgw_to_iso8601(utime_t(sec, nsec).to_real_time(), &s);
  return s;
}

TEST(RGWIso8601, KnownTimes)
{
  EXPECT_EQ("1970-01-01T00:00:00.000Z", formatted(0, 0));
  EXPECT_EQ("2000-02-29T23:59:59.999Z", formatted(951868799, 999999999));
  EXPECT_EQ("2026-12-02T10:11:12.345Z", formatted(1796206272, 345000000));
  EXPECT_EQ("2106-02-07T06:28:15.000Z", formatted(UINT32_MAX, 0));
}

TEST(RGWIso8601, MatchesGmtimeOverTheWholeRange)
{
  /* a prime stride spreads the samples over the times of day and the
   * days of the month, through leap years and 2100, which is not one */
  for (uint64_t sec = 0; sec <= UINT32_MAX; sec += 9973) {
    const uint32_t nsec = static_cast<uint32_t>((sec * 7919) % 1000000000);
    ASSERT_EQ(through_gmtime(sec, nsec), formatted(sec, nsec)) << sec;
  }
}

TEST(RGWIso8601, MatchesGmtimeAtDayBoundaries)
{
  const uint32_t days[] = {
    0, 59, 789, 10957 /* 2000-01-01 */, 11016 /* 2000-02-29 */,
    11017, 47540 /* 2100-02-28 */, 47541 /* 2100-03-01 */, 49710,
  };
  for (const uint32_t d : days) {
    for (const int64_t delta : {-1, 0, 1}) {
      const int64_t sec = int64_t(d) * 86400 + delta;
      if ((sec < 0) || (sec > UINT32_MAX)) {
        continue;
      }
      EXPECT_EQ(through_gmtime(sec, 0), formatted(sec, 0)) << sec;
    }
  }
}

TEST(RGWIso8601, TruncatesToTheBuffer)
{
  char buf[11];
  rgw_to_iso8601(utime_t(951868799, 0).to_real_time(), buf, sizeof(buf));
  EXPECT_STREQ("2000-02-29", buf);
}
