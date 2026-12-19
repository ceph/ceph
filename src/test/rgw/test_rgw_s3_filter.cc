// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_pubsub.h"
#include <gtest/gtest.h>

TEST(TestS3KeyFilter, NoRegex)
{
  const rgw_s3_key_filter filter;
  EXPECT_TRUE(filter.has_valid_regex());
  EXPECT_TRUE(match(filter, "a.txt"));
}

TEST(TestS3KeyFilter, ValidRegex)
{
  rgw_s3_key_filter filter;
  filter.regex_rule = "([a-z]+)\\.txt";
  EXPECT_TRUE(filter.has_valid_regex());
  EXPECT_TRUE(match(filter, "a.txt"));
  EXPECT_FALSE(match(filter, "a.jpg"));
}

TEST(TestS3KeyFilter, InvalidRegex)
{
  rgw_s3_key_filter filter;
  filter.regex_rule = "[";
  EXPECT_FALSE(filter.has_valid_regex());
  EXPECT_FALSE(match(filter, "a.txt"));
}

TEST(TestS3KeyFilter, LongRegex)
{
  rgw_s3_key_filter filter;
  filter.regex_rule = std::string(rgw_s3_key_filter::max_regex_size, 'a');
  EXPECT_TRUE(filter.has_valid_regex());
  filter.regex_rule += 'a';
  EXPECT_FALSE(filter.has_valid_regex());
  // a stored rule over the limit is still matched
  EXPECT_TRUE(match(filter, filter.regex_rule));
}

TEST(TestS3KeyFilter, ExpensiveRegex)
{
  rgw_s3_key_filter filter;
  filter.regex_rule = "(a+)+b";
  EXPECT_TRUE(filter.has_valid_regex());
  EXPECT_TRUE(match(filter, "aab"));
  // a rule that takes too long to match matches nothing
  EXPECT_FALSE(match(filter, std::string(30, 'a')));
}

TEST(TestS3KeyFilter, DotNewline)
{
  rgw_s3_key_filter filter;
  filter.regex_rule = "a.b";
  EXPECT_TRUE(filter.has_valid_regex());
  EXPECT_TRUE(match(filter, "a/b"));
  EXPECT_FALSE(match(filter, "a\nb"));
}

TEST(TestS3KeyFilter, AnchorNewline)
{
  rgw_s3_key_filter filter;
  filter.regex_rule = "foo$\\nbar";
  EXPECT_TRUE(filter.has_valid_regex());
  EXPECT_FALSE(match(filter, "foo\nbar"));
  filter.regex_rule = "^foo\\nbar$";
  EXPECT_TRUE(match(filter, "foo\nbar"));
}
