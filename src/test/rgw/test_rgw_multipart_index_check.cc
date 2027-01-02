// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 Moein tavakoli <its.moein.tavakoli@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <gtest/gtest.h>

#include "rgw_multipart_index_check.h"

using rgw::multipart_index::invalid_entries;

TEST(multipart_index_check, live_upload_and_reuploaded_part_are_kept)
{
  // Reproduced by tracker 82346: part 1 uploaded twice. The second copy
  // is named with a random prefix and must not be reported.
  const std::vector<std::string> names = {
      "alpha.2~ZR75uLFEV9e4podFgOlg36qtqsbZB-9.1",
      "alpha.2~ZR75uLFEV9e4podFgOlg36qtqsbZB-9.meta",
      "alpha.6Qska9VaxbCqFGQl2qccbWA4bptp6UwA.1",
      "bravo.2~pWE1OdfQNSJZ6xUc5F35IayyL6UeUMj.1",
      "bravo.2~pWE1OdfQNSJZ6xUc5F35IayyL6UeUMj.meta",
  };
  EXPECT_TRUE(invalid_entries(names).empty());
}

TEST(multipart_index_check, reuploaded_part_without_meta_is_invalid)
{
  const std::vector<std::string> names = {
      "alpha.6Qska9VaxbCqFGQl2qccbWA4bptp6UwA.1",
  };
  EXPECT_EQ(names, invalid_entries(names));
}

TEST(multipart_index_check,
     orphan_upload_id_removed_while_another_upload_is_live)
{
  const std::vector<std::string> names = {
      "alpha.2~OLDUPLOADID.1",
      "alpha.2~NEWUPLOADID.1",
      "alpha.2~NEWUPLOADID.meta",
      "alpha.Ab-Cd_Ef.2",
  };
  EXPECT_EQ(std::vector<std::string>{"alpha.2~OLDUPLOADID.1"},
            invalid_entries(names));
}

TEST(multipart_index_check, legacy_upload_id_orphan_is_still_removed)
{
  const std::vector<std::string> names = {
      "k.2/OLD.1",
      "k.2~NEW.1",
      "k.2~NEW.meta",
  };
  EXPECT_EQ(std::vector<std::string>{"k.2/OLD.1"}, invalid_entries(names));
}

TEST(multipart_index_check, part_separated_from_its_meta_is_kept)
{
  // Another key sorts between obj's part and its .meta.
  const std::vector<std::string> names = {
      "obj.2~U.1",
      "obj.2~U.c.2~V.1",
      "obj.2~U.c.2~V.meta",
      "obj.2~U.meta",
  };
  EXPECT_TRUE(invalid_entries(names).empty());
}

TEST(multipart_index_check, interleaved_part_without_meta_is_invalid)
{
  const std::vector<std::string> names = {
      "obj.2~U.1",
      "obj.2~U.c.2~V.1",
      "obj.2~U.meta",
  };
  EXPECT_EQ(std::vector<std::string>{"obj.2~U.c.2~V.1"}, invalid_entries(names));
}

TEST(multipart_index_check, dotted_key_reupload_is_kept)
{
  const std::vector<std::string> names = {
      "my.file.txt.2~U.1",
      "my.file.txt.2~U.2",
      "my.file.txt.2~U.meta",
      "my.file.txt.2AbCdEf.1",
  };
  EXPECT_TRUE(invalid_entries(names).empty());
}

TEST(multipart_index_check, random_part_of_another_key_is_invalid)
{
  const std::vector<std::string> names = {
      "alpha.RANDOM.1",
      "bravo.2~U.1",
      "bravo.2~U.meta",
  };
  EXPECT_EQ(std::vector<std::string>{"alpha.RANDOM.1"}, invalid_entries(names));
}

TEST(multipart_index_check, single_dot_prefix_still_pairs_with_meta)
{
  EXPECT_TRUE(invalid_entries({"foo.1", "foo.meta"}).empty());
  EXPECT_EQ(std::vector<std::string>{"foo.1"}, invalid_entries({"foo.1"}));
}

TEST(multipart_index_check, meta_and_unparsed_names_are_not_reported)
{
  EXPECT_TRUE(invalid_entries({"k.2~U.meta", "not-a-multipart-name"}).empty());
}

TEST(multipart_index_check, id_starting_with_digit_is_not_an_upload_id)
{
  // gen_rand_alphanumeric can start with '2' but not "2~" or "2/".
  const std::vector<std::string> names = {
      "k.2~U.meta",
      "k.2ABCDEFG.1",
  };
  EXPECT_TRUE(invalid_entries(names).empty());
}
