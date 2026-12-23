// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <gtest/gtest.h>
#include "osd/PGTransaction.h"

using namespace std;

TEST(pgtransaction, simple)
{
  hobject_t h;
  PGTransaction t;
  ASSERT_TRUE(t.empty());
  t.nop(h);
  ASSERT_FALSE(t.empty());
  unsigned num = 0;
  t.safe_create_traverse(
    [&](const pair<const hobject_t, PGTransaction::ObjectOperation> &p) {
      ASSERT_EQ(p.first, h);
      using T = PGTransaction::ObjectOperation::Init;
      ASSERT_TRUE(std::holds_alternative<T::None>(p.second.init_type));
      ++num;
    });
  ASSERT_EQ(num, 1u);
}

TEST(pgtransaction, clone_safe_create_traverse)
{
  hobject_t h, h2;
  h2.snap = 1;
  PGTransaction t;
  ASSERT_TRUE(t.empty());
  t.nop(h2);
  ASSERT_FALSE(t.empty());
  t.clone(h, h2);
  unsigned num = 0;
  t.safe_create_traverse(
    [&](const pair<const hobject_t, PGTransaction::ObjectOperation> &p) {
      using T = PGTransaction::ObjectOperation::Init;
      if (num == 0) {
	ASSERT_EQ(p.first, h);
	ASSERT_TRUE(std::holds_alternative<T::Clone>(p.second.init_type));
	ASSERT_EQ(
	  std::get_if<T::Clone>(&p.second.init_type)->source,
	  h2);
      } else if (num == 1) {
	ASSERT_EQ(p.first, h2);
	ASSERT_TRUE(std::holds_alternative<T::None>(p.second.init_type));
      } else {
	ASSERT_LT(num, 2u);
      }
      ++num;
    });
}

TEST(pgtransaction, clone_safe_create_traverse2)
{
  hobject_t h, h2, h3;
  h.snap = 10;
  h2.snap = 5;
  h3.snap = 3;
  PGTransaction t;
  ASSERT_TRUE(t.empty());
  t.nop(h3);
  ASSERT_FALSE(t.empty());
  t.clone(h, h2);
  t.remove(h2);
  t.clone(h2, h3);
  unsigned num = 0;
  t.safe_create_traverse(
    [&](const pair<const hobject_t, PGTransaction::ObjectOperation> &p) {
      using T = PGTransaction::ObjectOperation::Init;
      if (num == 0) {
	ASSERT_EQ(p.first, h);
	ASSERT_TRUE(std::holds_alternative<T::Clone>(p.second.init_type));
	ASSERT_EQ(
	  std::get_if<T::Clone>(&p.second.init_type)->source,
	  h2);
      } else if (num == 1) {
	ASSERT_EQ(p.first, h2);
	ASSERT_TRUE(std::holds_alternative<T::Clone>(p.second.init_type));
	ASSERT_EQ(
	  std::get_if<T::Clone>(&p.second.init_type)->source,
	  h3);
      } else if (num == 2) {
	ASSERT_EQ(p.first, h3);
	ASSERT_TRUE(std::holds_alternative<T::None>(p.second.init_type));
      } else {
	ASSERT_LT(num, 3u);
      }
      ++num;
    });
}

TEST(pgtransaction, clone_safe_create_traverse3)
{
  hobject_t h, h2, h3;
  h.snap = 10;
  h2.snap = 5;
  h3.snap = 3;
  PGTransaction t;
  t.remove(h);
  t.remove(h2);
  t.clone(h2, h3);
  unsigned num = 0;
  t.safe_create_traverse(
    [&](const pair<const hobject_t, PGTransaction::ObjectOperation> &p) {
      using T = PGTransaction::ObjectOperation::Init;
      if (p.first == h) {
	ASSERT_TRUE(p.second.is_delete());
      } else if (p.first == h2) {
	ASSERT_TRUE(std::holds_alternative<T::Clone>(p.second.init_type));
	ASSERT_EQ(
	  std::get_if<T::Clone>(&p.second.init_type)->source,
	  h3);
      }
      ASSERT_LT(num, 2u);
      ++num;
    });
}

// create on an object that exists, then remove what was created
TEST(pgtransaction, remove_replaced_object)
{
  hobject_t h;
  PGTransaction t;
  t.remove(h);
  t.create(h);
  t.remove(h);
  ASSERT_EQ(t.op_map.size(), 1u);
  ASSERT_TRUE(t.op_map.at(h).is_delete());
}

TEST(pgtransaction, remove_created_object)
{
  hobject_t h;
  PGTransaction t;
  t.create(h);
  t.remove(h);
  ASSERT_TRUE(t.empty());
}

// copy_from of a large object, and a delete in the same request
TEST(pgtransaction, remove_renamed_object)
{
  hobject_t h(object_t("obj"), "", CEPH_NOSNAP, 1, 1, "");
  const hobject_t temp = h.make_temp_hobject("temp");
  bufferlist bl;
  bl.append("data");

  for (const bool exists : {false, true}) {
    PGTransaction t;
    if (exists) {
      t.remove(h);
    }
    t.write(temp, 0, bl.length(), bl);
    t.rename(h, temp);
    t.remove(h);

    ASSERT_EQ(t.op_map.size(), exists ? 2u : 1u);
    ASSERT_TRUE(t.op_map.at(temp).is_delete());
    ASSERT_TRUE(t.op_map.at(temp).buffer_updates.empty());
    if (exists) {
      ASSERT_TRUE(t.op_map.at(h).is_delete());
    }
    unsigned num = 0;
    t.safe_create_traverse(
      [&](const pair<const hobject_t, PGTransaction::ObjectOperation> &p) {
        ASSERT_TRUE(p.second.is_delete());
        ++num;
      });
    ASSERT_EQ(num, t.op_map.size());

    // the object can be created once more
    t.create(h);
    ASSERT_EQ(t.op_map.at(h).deletes_first(), exists);
  }
}
