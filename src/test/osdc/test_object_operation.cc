// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <string>
#include <string_view>

#include <gtest/gtest.h>

#include "include/rados.h"
#include "osdc/Objecter.h"

namespace {

constexpr std::string_view name = "user.rgw.x-amz-meta-aa";

ceph::buffer::list make_value(std::string_view s)
{
  ceph::buffer::list bl;
  bl.push_back(ceph::buffer::copy(s.data(), s.size()));
  return bl;
}

// An xattr step's indata is the name followed by the value. The name must
// sit in a buffer of its own size: a whole append buffer (about 4 KiB) per
// step adds up to megabytes for an op that sets hundreds of attributes.
void expect_exact_size_name(const ObjectOperation& op, std::string_view value)
{
  ASSERT_EQ(1u, op.ops.size());
  const OSDOp& osd_op = op.ops.front();
  EXPECT_EQ(name.size(), static_cast<uint32_t>(osd_op.op.xattr.name_len));
  EXPECT_EQ(value.size(), static_cast<uint32_t>(osd_op.op.xattr.value_len));
  EXPECT_EQ(std::string(name) + std::string(value), osd_op.indata.to_str());
  ASSERT_LE(1u, osd_op.indata.get_num_buffers());
  EXPECT_EQ(name.size(), osd_op.indata.front().raw_length());
}

} // anonymous namespace

TEST(ObjectOperation, SetxattrNameExactSize)
{
  ObjectOperation op;
  op.setxattr(std::string(name).c_str(), make_value("v"));
  expect_exact_size_name(op, "v");
}

TEST(ObjectOperation, SetxattrStringViewNameExactSize)
{
  ObjectOperation op;
  op.setxattr(name, make_value("v"));
  expect_exact_size_name(op, "v");
}

TEST(ObjectOperation, CmpxattrNameExactSize)
{
  ObjectOperation op;
  op.cmpxattr(std::string(name).c_str(), CEPH_OSD_CMPXATTR_OP_EQ,
              CEPH_OSD_CMPXATTR_MODE_STRING, make_value("v"));
  expect_exact_size_name(op, "v");
}

TEST(ObjectOperation, CmpxattrStringViewNameExactSize)
{
  ObjectOperation op;
  op.cmpxattr(name, CEPH_OSD_CMPXATTR_OP_EQ, CEPH_OSD_CMPXATTR_MODE_STRING,
              make_value("v"));
  expect_exact_size_name(op, "v");
}

TEST(ObjectOperation, RmxattrNameExactSize)
{
  ObjectOperation op;
  op.rmxattr(name);
  expect_exact_size_name(op, "");
}

TEST(ObjectOperation, EmptyXattrNameAddsNoBuffer)
{
  ObjectOperation op;
  op.rmxattr("");
  ASSERT_EQ(1u, op.ops.size());
  EXPECT_EQ(0u, static_cast<uint32_t>(op.ops.front().op.xattr.name_len));
  EXPECT_EQ(0u, op.ops.front().indata.length());
  EXPECT_EQ(0u, op.ops.front().indata.get_num_buffers());
}
