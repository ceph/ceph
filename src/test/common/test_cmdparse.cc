// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Moein tavakoli <its.moein.tavakoli@gmail.com>
 *
 * LGPL-2.1 (see COPYING-LGPL2.1) or later
 */

#include "common/cmdparse.h"

#include <sstream>
#include <string>
#include <gtest/gtest.h>

using namespace std;
using ceph::common::bad_cmd_get;
using ceph::common::cmd_getval;
using ceph::common::cmd_getval_or;
using ceph::common::cmdmap_from_json;
using ceph::common::validate_cmd;

namespace {

const string df_desc =
  "df name=detail,type=CephChoices,strings=detail,req=false";

cmdmap_t parse_cmd(const string& json)
{
  cmdmap_t cmdmap;
  stringstream ss;
  EXPECT_TRUE(cmdmap_from_json({json}, &cmdmap, ss)) << ss.str();
  return cmdmap;
}

} // namespace

// {"prefix":"df","detail":1} is an integer where CephChoices expects the
// string "detail". cmd_getval throws; that throw used to abort the monitor.
TEST(cmdparse, df_detail_int_is_malformed)
{
  cmdmap_t cmdmap = parse_cmd(R"({"prefix":"df","detail":1})");
  string detail;
  try {
    cmd_getval(cmdmap, "detail", detail);
    FAIL() << "integer detail should not decode as a string";
  } catch (const bad_cmd_get& e) {
    EXPECT_NE(string::npos, string(e.what()).find("detail"));
  }
  stringstream err;
  EXPECT_FALSE(validate_cmd(df_desc, cmdmap, err));
}

TEST(cmdparse, df_detail_string_ok)
{
  cmdmap_t cmdmap = parse_cmd(R"({"prefix":"df","detail":"detail"})");
  string detail;
  EXPECT_TRUE(cmd_getval(cmdmap, "detail", detail));
  EXPECT_EQ("detail", detail);
  stringstream err;
  EXPECT_TRUE(validate_cmd(df_desc, cmdmap, err)) << err.str();
}

TEST(cmdparse, df_detail_absent_ok)
{
  cmdmap_t cmdmap = parse_cmd(R"({"prefix":"df"})");
  string detail = "unset";
  EXPECT_FALSE(cmd_getval(cmdmap, "detail", detail));
  EXPECT_EQ("unset", detail);
  stringstream err;
  EXPECT_TRUE(validate_cmd(df_desc, cmdmap, err)) << err.str();
}

TEST(cmdparse, format_int_is_malformed)
{
  cmdmap_t cmdmap = parse_cmd(R"({"prefix":"df","format":1})");
  EXPECT_THROW(cmd_getval_or<string>(cmdmap, "format", "plain"), bad_cmd_get);
}
