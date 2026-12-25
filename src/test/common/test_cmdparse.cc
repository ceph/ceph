// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sstream>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "common/cmdparse.h"
#include "common/json_nesting.h"

using ceph::common::cmdmap_from_json;
using ceph::common::JsonNestingScan;
using ceph::common::json_nesting_exceeds;
using ceph::common::MAX_COMMAND_JSON_DEPTH;

namespace {

std::string nested_arrays(unsigned depth)
{
  return "{\"prefix\": \"status\", \"x\": " + std::string(depth - 1, '[') +
         std::string(depth - 1, ']') + "}";
}

} // anonymous namespace

TEST(JsonNesting, Depth)
{
  EXPECT_FALSE(json_nesting_exceeds("", 0));
  EXPECT_FALSE(json_nesting_exceeds("\"a\"", 0));
  EXPECT_TRUE(json_nesting_exceeds("{}", 0));
  EXPECT_FALSE(json_nesting_exceeds("{}", 1));
  EXPECT_FALSE(json_nesting_exceeds("{\"a\": [1], \"b\": {}}", 2));
  EXPECT_TRUE(json_nesting_exceeds("{\"a\": [[1]]}", 2));
  EXPECT_FALSE(json_nesting_exceeds("[[]][[]][[]]", 2));
  EXPECT_TRUE(json_nesting_exceeds("[{[", 2));
}

TEST(JsonNesting, BracketsInStrings)
{
  EXPECT_FALSE(json_nesting_exceeds("{\"a\": \"[[[{{{\"}", 1));
  EXPECT_FALSE(json_nesting_exceeds("{\"a[[[\": \"b\"}", 1));
  EXPECT_FALSE(json_nesting_exceeds("{\"a\": \"\\\"[[[\"}", 1));
  // an escaped backslash ends the escape, so the next quote ends the string
  EXPECT_TRUE(json_nesting_exceeds("{\"a\": \"\\\\\", \"b\": [[1]]}", 2));
  // an unterminated string hides nothing the reader would recurse into
  EXPECT_FALSE(json_nesting_exceeds("{\"a\": \"[[[[", 1));
}

TEST(JsonNesting, Pieces)
{
  {
    // a string opened in one piece hides the brackets of the next
    JsonNestingScan scan(1);
    EXPECT_FALSE(scan.exceeds("{\"a\": \"x"));
    EXPECT_FALSE(scan.exceeds("[[[\"}"));
  }
  {
    // a backslash ending a piece escapes the first character of the next
    JsonNestingScan scan(1);
    EXPECT_FALSE(scan.exceeds("{\"a\": \"x\\"));
    EXPECT_FALSE(scan.exceeds("\"[[[\"}"));
  }
  {
    JsonNestingScan scan(2);
    EXPECT_FALSE(scan.exceeds("{\"a\": ["));
    EXPECT_TRUE(scan.exceeds("["));
    EXPECT_TRUE(scan.exceeds(""));
  }
}

TEST(CmdParse, CommandShapes)
{
  for (const std::string cmd : {
         "{\"prefix\": \"status\"}",
         "{\"prefix\": \"status\", \"format\": \"json\"}",
         "{\"prefix\": \"auth get-or-create\", \"entity\": \"client.a\", "
         "\"caps\": [\"mon\", \"allow r\", \"osd\", \"allow rw\"]}",
         "{\"prefix\": \"osd reweightn\", \"weights\": \"{\\\"0\\\": \\\"1\\\"}\"}",
         "{\"prefix\": \"osd pool set\", \"pool\": \"[[{{x\", \"var\": \"size\", "
         "\"val\": \"3\", \"yes_i_really_mean_it\": true}",
         "{\"prefix\": \"osd blocklist\", \"ids\": [1, 2], \"w\": [0.5, 1.5]}",
       }) {
    cmdmap_t cmdmap;
    std::stringstream ss;
    EXPECT_TRUE(cmdmap_from_json({cmd}, &cmdmap, ss)) << cmd << ": " << ss.str();
  }
}

// The command at the bound is parsed and refused by cmdmap_from_json's own
// type check; one level more is refused before parsing. That assertion
// comes first and fails without the bound, ending the test before the deep
// command, which would overflow the stack, is parsed.
TEST(CmdParse, NestingDepth)
{
  {
    cmdmap_t cmdmap;
    std::stringstream ss;
    ASSERT_FALSE(cmdmap_from_json({nested_arrays(MAX_COMMAND_JSON_DEPTH)},
                                  &cmdmap, ss));
    ASSERT_NE(std::string::npos,
              ss.str().find("Can't handle arrays of types other than"))
      << ss.str();
  }
  {
    cmdmap_t cmdmap;
    std::stringstream ss;
    ASSERT_FALSE(cmdmap_from_json({nested_arrays(MAX_COMMAND_JSON_DEPTH + 1)},
                                  &cmdmap, ss));
    ASSERT_NE(std::string::npos, ss.str().find("JSON nested deeper than"))
      << ss.str();
  }
  {
    cmdmap_t cmdmap;
    std::stringstream ss;
    ASSERT_FALSE(cmdmap_from_json({nested_arrays(1 << 20)}, &cmdmap, ss));
    ASSERT_NE(std::string::npos, ss.str().find("JSON nested deeper than"));
  }
  {
    // an escaped quote split across two strings keeps the brackets after it
    // inside the string
    cmdmap_t cmdmap;
    std::stringstream ss;
    ASSERT_TRUE(cmdmap_from_json({"{\"prefix\": \"status\", \"a\": \"x\\",
                                  "\"[[[[[[[[[[\"}"}, &cmdmap, ss))
      << ss.str();
  }
  {
    // the command arrives split across several strings
    cmdmap_t cmdmap;
    std::stringstream ss;
    std::vector<std::string> cmd = {"{\"prefix\": \"status\", \"x\": "};
    cmd.insert(cmd.end(), 1 << 16, "[");
    ASSERT_FALSE(cmdmap_from_json(cmd, &cmdmap, ss));
    ASSERT_NE(std::string::npos, ss.str().find("JSON nested deeper than"));
  }
}
