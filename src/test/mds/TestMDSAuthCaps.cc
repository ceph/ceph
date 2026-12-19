// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2012 Inktank
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <iostream>

#include "include/stringify.h"
#include "mds/MDSAuthCaps.h"
#include "mds/QueryPermissions.h"

#include "gtest/gtest.h"

using namespace std;

entity_addr_t addr;

string fsnamecap = "fsname=a";
string pathcap = "path=/dir1";
string rscap = "root_squash";
string uidcap = "uid=1000";
string gidscap = "gids=1000,1001,1002";
string fsname ="a";


vector<string> parse_good = {
  "allow rw uid=1 gids=1",
  "allow * path=\"/foo\"",
  "allow * path=/foo",
  "allow * path=/foo-bar_baz",
  "allow * path=\"/foo bar/baz\"",
  "allow * uid=1",
  "allow * path=\"/foo\" uid=1",
  "allow *",
  "allow r",
  "allow rw",
  "allow r, allow rw path=/foo",
  "allow r, allow * uid=1",
  "allow r ,allow * uid=1",
  "allow r ;allow * uid=1",
  "allow r ; allow * uid=1",
  "allow r ; allow * uid=1",
  "allow r uid=1 gids=1,2,3, allow * uid=2",
  "allow r network 1.2.3.4/8",
  "allow rw path=/foo uid=1 gids=1,2,3 network 2.3.4.5/16",

  // Quarantine caps (q = specific path, Q = all quarantined dirs)
  "allow rq",
  "allow rwq",
  "allow rwQ",
  "allow rwfpQqs",
  "allow rwq path=/volumes/subvol1",
  "allow rwQ path=/volumes",
  "allow rq fsname=a",
  "allow r, allow rwq path=/quarantined",

  // Following are all types of MDS caps, or in other words, all
  // (mathematical) combinations of fsnamecap, pathcap, rscap, uidcap, and
  // gidscaps.
  "allow rw " + fsnamecap,
  "allow rw " + pathcap,
  "allow rw " + rscap,
  "allow rw " + uidcap,
  "allow rw " + gidscap,

  "allow rw " + fsnamecap + " " + pathcap,
  "allow rw " + fsnamecap + " " + rscap,
  "allow rw " + fsnamecap + " " + uidcap,
  "allow rw " + fsnamecap + " " + gidscap,
  "allow rw " + pathcap + " " + rscap,
  "allow rw " + pathcap + " " + uidcap,
  "allow rw " + pathcap + " " + gidscap,
  "allow rw " + rscap + " " + uidcap,
  "allow rw " + rscap + " " + gidscap,
  "allow rw " + uidcap + " " + gidscap,

  "allow rw " + fsnamecap + " " + pathcap + " " + rscap,
  "allow rw " + fsnamecap + " " + pathcap + " " + uidcap,
  "allow rw " + fsnamecap + " " + pathcap + " " + gidscap,
  "allow rw " + fsnamecap + " " + rscap + " " + uidcap,
  "allow rw " + fsnamecap + " " + rscap + " " + gidscap,
  "allow rw " + fsnamecap + " " + uidcap + " " + gidscap,
  "allow rw " + pathcap + " " + rscap + " " + uidcap,
  "allow rw " + pathcap + " " + rscap + " " + gidscap,
  "allow rw " + pathcap + " " + uidcap + " " + gidscap,
  "allow rw " + rscap + " " + uidcap + " " + gidscap,

  "allow rw " + fsnamecap + " " + pathcap + " " + rscap + " " + uidcap,
  "allow rw " + fsnamecap + " " + pathcap + " " + rscap + " " + gidscap,
  "allow rw " + fsnamecap + " " + pathcap + " " + uidcap + " " + gidscap,
  "allow rw " + fsnamecap + " " + rscap + " " + uidcap + " " + gidscap,
  "allow rw " + pathcap + " " + rscap + " " + uidcap + " " + gidscap,

  "allow rw " + fsnamecap + " " + pathcap + " " + rscap + " " + uidcap +
  " " + gidscap
};

TEST(MDSAuthCaps, ParseGood) {
  for (auto str : parse_good) {
    MDSAuthCaps cap;
    std::cout << "Testing good input: '" << str << "'" << std::endl;
    ASSERT_TRUE(cap.parse(str, &cout));
  }
}

TEST(MDSAuthCaps, ParseDumpReparseCaps) {
  for (auto str : parse_good) {
    MDSAuthCaps cap1;
    ASSERT_TRUE(cap1.parse(str, &cout));

    std::cout << "Testing by parsing caps, dumping to string, reparsing "
		 "string and then redumping and checking strings from "
		 "first and second dumps: '" << str << "'" << std::endl;
    // Convert cap object to string, reparse and check if converting again
    // gives same string as before.
    MDSAuthCaps cap2;
    std::ostringstream cap1_ostream;
    cap1_ostream << cap1;
    string cap1_str = cap1_ostream.str();
    // Removing "MDSAuthCaps[" from cap1_str
    cap1_str.replace(0, 12, "");
    // Removing "]" from cap1_str
    cap1_str.replace(cap1_str.length() - 1, 1, "");
    ASSERT_TRUE(cap2.parse(cap1_str, &cout));

    std::ostringstream cap2_ostream;
    cap2_ostream << cap2;
    ASSERT_TRUE(cap1_ostream.str().compare(cap2_ostream.str()) == 0);
  }
}

const char *parse_bad[] = {
  "allow r poolfoo",
  "allow r w",
  "ALLOW r",
  "allow w",
  "allow rwx,",
  "allow rwx x",
  "allow r pool foo r",
  "allow wwx pool taco",
  "allow wwx pool taco^funny&chars",
  "allow rwx pool 'weird name''",
  "allow rwx object_prefix \"beforepool\" pool weird",
  "allow rwx auid 123 pool asdf",
  "allow xrwx pool foo,, allow r pool bar",
  ";allow rwx pool foo rwx ; allow r pool bar",
  "allow rwx pool foo ;allow r pool bar gibberish",
  "allow rwx auid 123 pool asdf namespace=foo",
  "allow rwx auid 123 namespace",
  "allow rwx namespace",
  "allow namespace",
  "allow namespace=foo",
  "allow rwx auid 123 namespace asdf",
  "allow wwx pool ''",
  "allow rw uid=123 gids=asdf",
  "allow rw uid=123 gids=1,2,asdf",
  0
};

TEST(MDSAuthCaps, ParseBad) {
  for (int i=0; parse_bad[i]; i++) {
    string str = parse_bad[i];
    MDSAuthCaps cap;
    std::cout << "Testing bad input: '" << str << "'" << std::endl;
    ASSERT_FALSE(cap.parse(str, &cout));
    // error message from parse() doesn't have newline char at the end of it
    std::cout << std::endl;
  }
}

TEST(MDSAuthCaps, AllowAll) {
  MDSAuthCaps cap;
  ASSERT_FALSE(cap.allow_all());

  ASSERT_TRUE(cap.parse("allow r", NULL));
  ASSERT_FALSE(cap.allow_all());
  cap = MDSAuthCaps();

  ASSERT_TRUE(cap.parse("allow rw", NULL));
  ASSERT_FALSE(cap.allow_all());
  cap = MDSAuthCaps();

  ASSERT_TRUE(cap.parse("allow", NULL));
  ASSERT_FALSE(cap.allow_all());
  cap = MDSAuthCaps();

  ASSERT_TRUE(cap.parse("allow *", NULL));
  ASSERT_TRUE(cap.allow_all());
  ASSERT_TRUE(cap.is_capable(fsname, "foo/bar", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo/bar", false));
}

TEST(MDSAuthCaps, PathRestricted) {
  MDSAuthCaps cap;
  ASSERT_FALSE(cap.path_restricted());

  for (const char *str : {"allow *", "allow r", "allow rw", "allow rw uid=10",
                          "allow rw fsname=a", "allow rw path=/"}) {
    cap = MDSAuthCaps();
    ASSERT_TRUE(cap.parse(str, NULL)) << str;
    ASSERT_FALSE(cap.path_restricted()) << str;
  }

  for (const char *str : {"allow rw path=/foo", "allow r, allow rw path=/foo",
                          "allow rw path=/foo, allow *"}) {
    cap = MDSAuthCaps();
    ASSERT_TRUE(cap.parse(str, NULL)) << str;
    ASSERT_TRUE(cap.path_restricted()) << str;
  }
}

TEST(MDSAuthCaps, AllowUid) {
  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow * uid=10", NULL));
  ASSERT_FALSE(cap.allow_all());

  // uid/gid must be valid
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0777, 10, 0, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0777, 10, 10, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0777, 12, 12, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0777, 10, 13, NULL, MAY_READ, 0, 0, addr, "foo", false));
}

TEST(MDSAuthCaps, AllowUidGid) {
  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow * uid=10 gids=10,11,12; allow * uid=12 gids=12,10", NULL));
  ASSERT_FALSE(cap.allow_all());

  // uid/gid must be valid
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0777, 10, 0, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0777, 9, 10, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0777, 10, 10, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0777, 12, 12, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0777, 10, 13, NULL, MAY_READ, 0, 0, addr, "foo", false));

  // user
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 10, 10, 0500, 10, 11, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 10, 10, 0500, 10, 11, NULL, MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 10, 10, 0500, 10, 11, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 10, 10, 0700, 10, 11, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 10, 10, 0700, 10, 11, NULL, MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 10, 10, 0700, 10, 10, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 10, 0, 0700, 10, 10, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 12, 0, 0700, 10, 10, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 12, 0, 0700, 12, 12, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0700, 10, 10, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));

  // group
  vector<uint64_t> glist10;
  glist10.push_back(10);
  vector<uint64_t> dglist10;
  dglist10.push_back(8);
  dglist10.push_back(10);
  vector<uint64_t> glist11;
  glist11.push_back(11);
  vector<uint64_t> glist12;
  glist12.push_back(12);
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 10, 0750, 10, 10, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 10, 0750, 10, 10, NULL, MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 10, 0770, 10, 10, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 10, 0770, 10, 11, &glist10, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 11, 0770, 10, 10, &glist11, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 11, 0770, 10, 11, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 12, 0770, 12, 12, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 10, 0770, 12, 12, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 10, 0770, 12, 12, &glist10, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 10, 0770, 12, 12, &dglist10, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 11, 0770, 12, 12, &glist11, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 12, 0770, 10, 10, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 12, 0770, 10, 10, &glist12, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));

  // user > group
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 10, 10, 0570, 10, 10, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 10, 10, 0570, 10, 10, NULL, MAY_WRITE, 0, 0, addr, "foo", false));

  // other
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0775, 10, 10, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0770, 10, 10, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0775, 10, 10, NULL, MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0775, 10, 10, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0777, 10, 10, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0773, 10, 10, NULL, MAY_READ, 0, 0, addr, "foo", false));

  // group > other
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0557, 10, 10, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 10, 0557, 10, 10, NULL, MAY_WRITE, 0, 0, addr, "foo", false));

  // user > other
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0557, 10, 10, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 10, 0, 0557, 10, 10, NULL, MAY_WRITE, 0, 0, addr, "foo", false));
}

TEST(MDSAuthCaps, AllowPath) {
  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow * path=/sandbox", NULL));
  ASSERT_FALSE(cap.allow_all());
  ASSERT_TRUE(cap.is_capable(fsname, "sandbox/foo", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "sandbox", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "sandboxed", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
}

TEST(MDSAuthCaps, AllowPathChars) {
  MDSAuthCaps unquo_cap;
  ASSERT_TRUE(unquo_cap.parse("allow * path=/sandbox-._foo", NULL));
  ASSERT_FALSE(unquo_cap.allow_all());
  ASSERT_TRUE(unquo_cap.is_capable(fsname, "sandbox-._foo/foo", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(unquo_cap.is_capable(fsname, "sandbox", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(unquo_cap.is_capable(fsname, "sandbox-._food", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(unquo_cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
}


TEST(MDSAuthCaps, AllowPathCharsQuoted) {
  MDSAuthCaps quo_cap;
  ASSERT_TRUE(quo_cap.parse("allow * path=\"/sandbox-._foo\"", NULL));
  ASSERT_FALSE(quo_cap.allow_all());
  ASSERT_TRUE(quo_cap.is_capable(fsname, "sandbox-._foo/foo", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(quo_cap.is_capable(fsname, "sandbox", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(quo_cap.is_capable(fsname, "sandbox-._food", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(quo_cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
}

TEST(MDSAuthCaps, RootSquash) {
  MDSAuthCaps rs_cap;
  ASSERT_TRUE(rs_cap.parse("allow rw root_squash, allow rw path=/sandbox", NULL));
  ASSERT_TRUE(rs_cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL, MAY_READ, 0, 0, addr, "foo", false));
  ASSERT_TRUE(rs_cap.is_capable(fsname, "foo", 0, 0, 0777, 10, 10, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_FALSE(rs_cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(rs_cap.is_capable(fsname, "sandbox", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(rs_cap.is_capable(fsname, "sandbox/foo", 0, 0, 0777, 0, 0, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
  ASSERT_TRUE(rs_cap.is_capable(fsname, "sandbox/foo", 0, 0, 0777, 10, 10, NULL, MAY_READ | MAY_WRITE, 0, 0, addr, "foo", false));
}

TEST(MDSAuthCaps, OutputParsed) {
  struct CapsTest {
    const char *input;
    const char *output;
  };
  CapsTest test_values[] = {
    {"allow",
     "MDSAuthCaps[allow rwps]"},
    {"allow *",
     "MDSAuthCaps[allow *]"},
    {"allow r",
     "MDSAuthCaps[allow r]"},
    {"allow rw",
     "MDSAuthCaps[allow rw]"},
    {"allow * uid=1",
     "MDSAuthCaps[allow * uid=1]"},
    {"allow * uid=1 gids=1",
     "MDSAuthCaps[allow * uid=1 gids=1]"},
    {"allow * uid=1 gids=1,2,3",
     "MDSAuthCaps[allow * uid=1 gids=1,2,3]"},
    {"allow * path=/foo",
     "MDSAuthCaps[allow * path=\"/foo\"]"},
    {"allow * path=\"/foo\"",
     "MDSAuthCaps[allow * path=\"/foo\"]"},
    {"allow rw root_squash",
     "MDSAuthCaps[allow rw root_squash]"},
    {"allow rw fsname=a root_squash",
     "MDSAuthCaps[allow rw fsname=a root_squash]"},
    {"allow * path=\"/foo\" root_squash",
     "MDSAuthCaps[allow * path=\"/foo\" root_squash]"},
    {"allow * path=\"/foo\" uid=1",
     "MDSAuthCaps[allow * path=\"/foo\" uid=1]"},
    {"allow * path=\"/foo\" uid=1 gids=1,2,3",
     "MDSAuthCaps[allow * path=\"/foo\" uid=1 gids=1,2,3]"},
    {"allow r uid=1 gids=1,2,3, allow * uid=2",
     "MDSAuthCaps[allow r uid=1 gids=1,2,3, allow * uid=2]"},
    {"allow r uid=1 gids=1,2,3, allow * uid=2 network 10.0.0.0/8",
     "MDSAuthCaps[allow r uid=1 gids=1,2,3, allow * uid=2 network 10.0.0.0/8]"},
    {"allow rw fsname=b, allow rw fsname=a root_squash",
     "MDSAuthCaps[allow rw fsname=b, allow rw fsname=a root_squash]"},
  };
  size_t num_tests = sizeof(test_values) / sizeof(*test_values);
  for (size_t i = 0; i < num_tests; ++i) {
    MDSAuthCaps cap;
    std::cout << "Testing input '" << test_values[i].input << "'" << std::endl;
    ASSERT_TRUE(cap.parse(test_values[i].input, &cout));
    ASSERT_EQ(test_values[i].output, stringify(cap));
  }
}

TEST(MDSAuthCaps, network) {
  entity_addr_t a, b, c;
  a.parse("10.1.2.3");
  b.parse("192.168.2.3");
  c.parse("192.167.2.3");

  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow * network 192.168.0.0/16, allow * network 10.0.0.0/8", NULL));

  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL, MAY_READ, 0, 0, a, "foo", false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL, MAY_READ, 0, 0, b, "foo", false));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL, MAY_READ, 0, 0, c, "foo", false));
}

// Quarantine caps tests

TEST(MDSAuthCaps, QuarantineParseGood) {
  // Test that quarantine flags parse correctly
  vector<string> quarantine_parse_good = {
    "allow rq",
    "allow rwq",
    "allow rwQ",
    "allow rwfpQqs",
    "allow rwq path=/volumes/subvol1",
    "allow rwQ path=/volumes",
    "allow rq fsname=a path=/volumes/subvol1",
    "allow r, allow rwq path=/quarantined",
  };

  for (auto str : quarantine_parse_good) {
    MDSAuthCaps cap;
    std::cout << "Testing quarantine good input: '" << str << "'" << std::endl;
    ASSERT_TRUE(cap.parse(str, &cout));
  }
}

TEST(MDSAuthCaps, QuarantineAllowStarExcludesQPrime) {
  // 'allow *' must NOT grant quarantine access — quarantine access
  // must be explicitly granted via q or Q flags to limit who can
  // access compromised data after a security incident.
  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow *", NULL));
  
  ASSERT_FALSE(cap.quarantine_access_in_caps(fsname, "volumes/subvol1"));
  ASSERT_FALSE(cap.quarantine_access_in_caps(fsname, "any/path/here"));
  ASSERT_FALSE(cap.quarantine_access_in_caps(fsname, "/"));
}

TEST(MDSAuthCaps, QuarantineQPrimeFlag) {
  // Test Q (Q_PRIME) flag - grants access to ALL quarantined directories
  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow rwQ", NULL));
  
  // Q flag should grant quarantine access to any path
  ASSERT_TRUE(cap.quarantine_access_in_caps(fsname, "volumes/subvol1"));
  ASSERT_TRUE(cap.quarantine_access_in_caps(fsname, "volumes/subvol2"));
  ASSERT_TRUE(cap.quarantine_access_in_caps(fsname, "other/path"));
}

TEST(MDSAuthCaps, QuarantineQFlagWithPath) {
  // Test q flag with path restriction - grants access to SPECIFIC quarantined directory
  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow rwq path=/volumes/subvol1", NULL));
  
  // q flag with path should grant quarantine access only to that path and children
  ASSERT_TRUE(cap.quarantine_access_in_caps(fsname, "volumes/subvol1"));
  ASSERT_TRUE(cap.quarantine_access_in_caps(fsname, "volumes/subvol1/dir/file"));
  
  // Should NOT grant access to other paths
  ASSERT_FALSE(cap.quarantine_access_in_caps(fsname, "volumes/subvol2"));
  ASSERT_FALSE(cap.quarantine_access_in_caps(fsname, "other/path"));
}

TEST(MDSAuthCaps, QuarantineNoQFlag) {
  // Test that without q/Q flag, quarantine access is not granted
  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow rw path=/volumes/subvol1", NULL));
  
  // Without q flag, should not grant quarantine access
  ASSERT_FALSE(cap.quarantine_access_in_caps(fsname, "volumes/subvol1"));
  ASSERT_FALSE(cap.quarantine_access_in_caps(fsname, "volumes/subvol2"));
}

TEST(MDSAuthCaps, QuarantineIsCapableWithQuarantineCheck) {
  // Test is_capable with check_quarantine_access=true
  MDSAuthCaps cap_no_q;
  ASSERT_TRUE(cap_no_q.parse("allow rw path=/volumes/subvol1", NULL));
  
  MDSAuthCaps cap_with_q;
  ASSERT_TRUE(cap_with_q.parse("allow rwq path=/volumes/subvol1", NULL));
  
  MDSAuthCaps cap_with_Q;
  ASSERT_TRUE(cap_with_Q.parse("allow rwQ", NULL));
  
  // Without q flag: normal access OK, but quarantine access denied
  ASSERT_TRUE(cap_no_q.is_capable(fsname, "volumes/subvol1/file", 0, 0, 0777, 0, 0, NULL, 
                                   MAY_READ, 0, 0, addr, "volumes/subvol1/file", false));
  ASSERT_FALSE(cap_no_q.is_capable(fsname, "volumes/subvol1/file", 0, 0, 0777, 0, 0, NULL, 
                                    MAY_READ, 0, 0, addr, "volumes/subvol1/file", true));
  
  // With q flag and matching path: both normal and quarantine access OK
  ASSERT_TRUE(cap_with_q.is_capable(fsname, "volumes/subvol1/file", 0, 0, 0777, 0, 0, NULL, 
                                     MAY_READ, 0, 0, addr, "volumes/subvol1/file", false));
  ASSERT_TRUE(cap_with_q.is_capable(fsname, "volumes/subvol1/file", 0, 0, 0777, 0, 0, NULL, 
                                     MAY_READ, 0, 0, addr, "volumes/subvol1/file", true));
  
  // With Q flag: quarantine access to any path
  ASSERT_TRUE(cap_with_Q.is_capable(fsname, "any/path/file", 0, 0, 0777, 0, 0, NULL, 
                                     MAY_READ, 0, 0, addr, "any/path/file", true));
}

TEST(MDSAuthCaps, QuarantineMultipleGrants) {
  // Test multiple grants with mixed quarantine flags
  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow rw path=/normal, allow rwq path=/quarantined", NULL));
  
  // Normal path: no quarantine access
  ASSERT_FALSE(cap.quarantine_access_in_caps(fsname, "normal/file"));
  
  // Quarantined path: has quarantine access
  ASSERT_TRUE(cap.quarantine_access_in_caps(fsname, "quarantined/file"));
}

TEST(MDSAuthCaps, QuarantineIsCapableLaterGrant) {
  // A broad grant without q must not shadow a later grant that has q.
  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow rw, allow rwq path=/volumes/subvol1", NULL));

  ASSERT_TRUE(cap.is_capable(fsname, "volumes/subvol1/file", 0, 0, 0777, 0, 0, NULL,
                             MAY_READ | MAY_WRITE, 0, 0, addr, "volumes/subvol1/file", true));
  // outside the q-granted path, quarantine access is still denied
  ASSERT_FALSE(cap.is_capable(fsname, "volumes/subvol2/file", 0, 0, 0777, 0, 0, NULL,
                              MAY_READ, 0, 0, addr, "volumes/subvol2/file", true));
  // non-quarantined access is unaffected
  ASSERT_TRUE(cap.is_capable(fsname, "volumes/subvol2/file", 0, 0, 0777, 0, 0, NULL,
                             MAY_READ, 0, 0, addr, "volumes/subvol2/file", false));
}

TEST(MDSAuthCaps, QuarantineOutputParsed) {
  // Test that quarantine flags are correctly output when stringified
  struct CapsTest {
    const char *input;
    const char *output;
  };
  CapsTest test_values[] = {
    {"allow rq",
     "MDSAuthCaps[allow rq]"},
    {"allow rwq",
     "MDSAuthCaps[allow rwq]"},
    {"allow rwQ",
     "MDSAuthCaps[allow rwQ]"},
    {"allow rwfpQq",
     "MDSAuthCaps[allow rwfpQq]"},
    {"allow rwfpQqs",
     "MDSAuthCaps[allow rwfpQqs]"},
    {"allow rwq path=/volumes/subvol1",
     "MDSAuthCaps[allow rwq path=\"/volumes/subvol1\"]"},
  };
  size_t num_tests = sizeof(test_values) / sizeof(*test_values);
  for (size_t i = 0; i < num_tests; ++i) {
    MDSAuthCaps cap;
    std::cout << "Testing quarantine output '" << test_values[i].input << "'" << std::endl;
    ASSERT_TRUE(cap.parse(test_values[i].input, &cout));
    ASSERT_EQ(test_values[i].output, stringify(cap));
  }
}

TEST(MDSAuthCaps, QueryPermissionsCephxOnly) {
  // A uid-restricted grant still consults Unix mode. QUERY_PERMISSIONS must
  // not: mode 0 has no Unix READ, but the CephX read grant is enough.
  MDSAuthCaps cap;
  ASSERT_TRUE(cap.parse("allow r uid=10", NULL));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 10, 10, 0, 10, 10, NULL,
                              MAY_READ, 0, 0, addr, "foo", false, false));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 10, 10, 0, 10, 10, NULL,
                             MAY_READ, 0, 0, addr, "foo", false, true));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 10, 10, 0777, 10, 10, NULL,
                              MAY_WRITE, 0, 0, addr, "foo", false, true));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 10, 10, 0777, 11, 11, NULL,
                              MAY_READ, 0, 0, addr, "foo", false, true));

  // No q/Q, so a quarantine check fails even though CephX read matches.
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 10, 10, 0777, 10, 10, NULL,
                              MAY_READ, 0, 0, addr, "foo", true, true));

  ASSERT_TRUE(cap.parse("allow rq uid=10", NULL));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 10, 10, 0, 10, 10, NULL,
                             MAY_READ, 0, 0, addr, "foo", true, true));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 10, 10, 0, 10, 10, NULL,
                              MAY_READ, 0, 0, addr, "foo", true, false));

  // allow * does not imply quarantine access.
  ASSERT_TRUE(cap.parse("allow *", NULL));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0, 0, 0, NULL,
                             MAY_READ, 0, 0, addr, "foo", false, true));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL,
                              MAY_READ, 0, 0, addr, "foo", true, true));

  // A broad grant without q must not hide a later grant that has q.
  ASSERT_TRUE(cap.parse("allow r, allow rq path=/sandbox", NULL));
  ASSERT_TRUE(cap.is_capable(fsname, "sandbox/file", 0, 0, 0, 5, 5, NULL,
                             MAY_READ, 0, 0, addr, "sandbox/file", true, true));
  ASSERT_FALSE(cap.is_capable(fsname, "other", 0, 0, 0777, 5, 5, NULL,
                              MAY_READ, 0, 0, addr, "other", true, true));
  ASSERT_TRUE(cap.is_capable(fsname, "other", 0, 0, 0, 5, 5, NULL,
                             MAY_READ, 0, 0, addr, "other", false, true));

  // Root squash still applies to a write check.
  ASSERT_TRUE(cap.parse("allow rw root_squash", NULL));
  ASSERT_FALSE(cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL,
                              MAY_WRITE, 0, 0, addr, "foo", false, true));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0777, 0, 0, NULL,
                             MAY_READ, 0, 0, addr, "foo", false, true));
  ASSERT_TRUE(cap.is_capable(fsname, "foo", 0, 0, 0777, 1, 1, NULL,
                             MAY_WRITE, 0, 0, addr, "foo", false, true));
}

TEST(QueryPermissions, ReplyEncoding) {
  QueryPermissionsReply none;
  none.ino = 42;
  none.state = CEPH_QUERY_PERM_NOT_RETURNED;
  bufferlist bl;
  encode(none, bl);
  // version header (6) + ino (8) + state (1), and no tuple
  ASSERT_EQ(bl.length(), 15u);

  QueryPermissionsReply skipped;
  skipped.tuple_version = 99;
  auto p = bl.cbegin();
  decode(skipped, p);
  ASSERT_EQ(skipped.ino.val, 42u);
  ASSERT_EQ(skipped.state, CEPH_QUERY_PERM_NOT_RETURNED);
  ASSERT_EQ(skipped.tuple_version, 99u);

  QueryPermissionsReply noacl;
  noacl.ino = 7;
  noacl.state = CEPH_QUERY_PERM_NO_ACL;
  noacl.tuple_version = 11;
  noacl.mode = 0755;
  noacl.uid = 1000;
  noacl.gid = 1001;
  bufferlist bl2;
  encode(noacl, bl2);
  // previous body plus version, mode, uid, gid, and an empty ACL length
  ASSERT_EQ(bl2.length(), 39u);
  QueryPermissionsReply got;
  auto p2 = bl2.cbegin();
  decode(got, p2);
  ASSERT_EQ(got.ino.val, 7u);
  ASSERT_EQ(got.state, CEPH_QUERY_PERM_NO_ACL);
  ASSERT_EQ(got.tuple_version, 11u);
  ASSERT_EQ(got.mode, 0755u);
  ASSERT_EQ(got.uid, 1000u);
  ASSERT_EQ(got.gid, 1001u);
  ASSERT_EQ(got.acl.length(), 0u);

  QueryPermissionsReply with;
  with.ino = 9;
  with.state = CEPH_QUERY_PERM_ACL;
  with.tuple_version = 3;
  with.mode = 0700;
  with.uid = 2;
  with.gid = 3;
  with.acl.append("acl!");
  bufferlist bl3;
  encode(with, bl3);
  ASSERT_EQ(bl3.length(), 43u);
  QueryPermissionsReply got_acl;
  auto p3 = bl3.cbegin();
  decode(got_acl, p3);
  ASSERT_EQ(got_acl.state, CEPH_QUERY_PERM_ACL);
  ASSERT_EQ(got_acl.tuple_version, 3u);
  ASSERT_EQ(string(got_acl.acl.c_str(), got_acl.acl.length()), "acl!");
}
