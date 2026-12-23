// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*
// vim: ts=8 sw=2 sts=2 expandtab

#include <climits>
#include <errno.h>

#include "gtest/gtest.h"

#include "include/rados/librados.hpp"
#include "include/encoding.h"
#include "include/err.h"
#include "include/scope_guard.h"
#include "test/librados/test_cxx.h"
#include "test/librados/testcase_cxx.h"
#include "crimson_utils.h"

#include "cls/version/cls_version_ops.h"
#include "cls/fifo/cls_fifo_ops.h"

using namespace librados;
using std::string;

typedef RadosTestPP LibRadosIoPP;
typedef RadosTestECPP LibRadosIoECPP;

TEST_P(LibRadosIoPP, TooBigPP) {
  IoCtx ioctx;
  bufferlist bl;
  ASSERT_EQ(-E2BIG, ioctx.write("foo", bl, UINT_MAX, 0));
  ASSERT_EQ(-E2BIG, ioctx.append("foo", bl, UINT_MAX));
  // ioctx.write_full no way to overflow bl.length()
  ASSERT_EQ(-E2BIG, ioctx.writesame("foo", bl, UINT_MAX, 0));
}

TEST_P(LibRadosIoPP, SimpleWritePP) {
  char buf[128];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));
  ioctx.set_namespace("nspace");
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));
}

TEST_P(LibRadosIoPP, ReadOpPP) {
  char buf[128];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));

  {
      bufferlist op_bl;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), nullptr, nullptr);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, &op_bl, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist op_bl;
      ObjectReadOperation op;
      op.read(0, 0, nullptr, nullptr); //len=0 mean read the whole object data.
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, &op_bl, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist read_bl, op_bl;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl, nullptr);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, &op_bl, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(sizeof(buf), read_bl.length());
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(read_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist op_bl;
      int rval = 1000;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), nullptr, &rval);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, &op_bl, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, rval);
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist read_bl, op_bl;
      int rval = 1000;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl, &rval);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, &op_bl, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(sizeof(buf), read_bl.length());
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, rval);
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(read_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist read_bl1, read_bl2, op_bl;
      int rval1 = 1000, rval2 = 1002;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl1, &rval1);
      op.read(0, sizeof(buf), &read_bl2, &rval2);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, &op_bl, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(sizeof(buf), read_bl1.length());
      ASSERT_EQ(sizeof(buf), read_bl2.length());
      ASSERT_EQ(sizeof(buf) * 2, op_bl.length());
      ASSERT_EQ(0, rval1);
      ASSERT_EQ(0, rval2);
      ASSERT_EQ(0, memcmp(read_bl1.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(read_bl2.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(op_bl.c_str() + sizeof(buf), buf, sizeof(buf)));
  }

  {
      bufferlist op_bl;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), nullptr, nullptr);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, &op_bl, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist read_bl;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl, nullptr);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, nullptr, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(sizeof(buf), read_bl.length());
      ASSERT_EQ(0, memcmp(read_bl.c_str(), buf, sizeof(buf)));
  }

  {
      int rval = 1000;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), nullptr, &rval);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, nullptr, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(0, rval);
  }

  {
      bufferlist read_bl;
      int rval = 1000;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl, &rval);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, nullptr, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(sizeof(buf), read_bl.length());
      ASSERT_EQ(0, rval);
      ASSERT_EQ(0, memcmp(read_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist read_bl1, read_bl2;
      int rval1 = 1000, rval2 = 1002;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl1, &rval1);
      op.read(0, sizeof(buf), &read_bl2, &rval2);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, nullptr, librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(sizeof(buf), read_bl1.length());
      ASSERT_EQ(sizeof(buf), read_bl2.length());
      ASSERT_EQ(0, rval1);
      ASSERT_EQ(0, rval2);
      ASSERT_EQ(0, memcmp(read_bl1.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(read_bl2.c_str(), buf, sizeof(buf)));
  }

  // read into a preallocated buffer with a cached crc
  {
      bufferlist op_bl;
      op_bl.append(std::string(sizeof(buf), 'x'));
      ASSERT_NE(op_bl.crc32c(0), bl.crc32c(0));  // cache 'x' crc

      ObjectReadOperation op;
      op.read(0, sizeof(buf), nullptr, nullptr);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, &op_bl, librados::OPERATION_BALANCE_READS));

      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(op_bl.crc32c(0), bl.crc32c(0));
  }
}

TEST_P(LibRadosIoPP, SparseReadOpPP) {
  char buf[128];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));

  {
    std::map<uint64_t, uint64_t> extents;
    bufferlist read_bl;
    int rval = -1;
    ObjectReadOperation op;
    op.sparse_read(0, sizeof(buf), &extents, &read_bl, &rval);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, nullptr, librados::OPERATION_BALANCE_READS));
    ASSERT_EQ(0, rval);
    assert_eq_sparse(bl, extents, read_bl);
  }
  {
    bufferlist bl;
    bl.append(buf, sizeof(buf) / 2);

    std::map<uint64_t, uint64_t> extents;
    bufferlist read_bl;
    int rval = -1;
    ObjectReadOperation op;
    op.sparse_read(0, sizeof(buf), &extents, &read_bl, &rval, sizeof(buf) / 2, 1);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, nullptr, librados::OPERATION_BALANCE_READS));
    ASSERT_EQ(0, rval);
    assert_eq_sparse(bl, extents, read_bl);
  }
  {
    // all of it is behind the end of the truncate
    bufferlist nothing;
    std::map<uint64_t, uint64_t> extents;
    bufferlist read_bl;
    int rval = -1;
    ObjectReadOperation op;
    op.sparse_read(sizeof(buf) / 2, sizeof(buf) / 2, &extents, &read_bl, &rval, sizeof(buf) / 2, 1);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, nullptr, librados::OPERATION_BALANCE_READS));
    ASSERT_EQ(0, rval);
    assert_eq_sparse(nothing, extents, read_bl);
  }
}

TEST_P(LibRadosIoPP, SparseReadExtentArrayOpPP) {
  int buf_len = 32;
  char buf[buf_len], zbuf[buf_len];
  memset(buf, 0xcc, buf_len);
  memset(zbuf, 0, buf_len);
  bufferlist bl;
  int i, len = 1024, skip = 5;
  bl.append(buf, buf_len);
  for (i = 0; i < len; i++) {
    if (!(i % skip) || i == (len - 1)) {
      ASSERT_EQ(0, ioctx.write("sparse-read", bl, bl.length(), i * buf_len));
    }
  }

  bufferlist expect_bl;
  for (i = 0; i < len; i++) {
    if (!(i % skip) || i == (len - 1)) {
      expect_bl.append(buf, buf_len);
    } else {
      expect_bl.append(zbuf, buf_len);
    }
  }

  std::map<uint64_t, uint64_t> extents;
  bufferlist read_bl;
  int rval = -1;
  ObjectReadOperation op;
  op.sparse_read(0, len * buf_len, &extents, &read_bl, &rval);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "sparse-read", &op, nullptr, librados::OPERATION_BALANCE_READS));
  ASSERT_EQ(0, rval);
  assert_eq_sparse(expect_bl, extents, read_bl);
}

TEST_P(LibRadosIoPP, RoundTripPP) {
  char buf[128];
  Rados cluster;
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));
  bufferlist cl;
  ASSERT_EQ((int)sizeof(buf), ioctx.read("foo", cl, sizeof(buf), 0));
  ASSERT_EQ(0, memcmp(buf, cl.c_str(), sizeof(buf)));
}

TEST_P(LibRadosIoPP, RoundTripPP2)
{
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation write;
  write.write(0, bl);
  write.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  read.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_NOCACHE|LIBRADOS_OP_FLAG_FADVISE_RANDOM);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &read, &bl, librados::OPERATION_BALANCE_READS));
  ASSERT_EQ(0, memcmp(bl.c_str(), "ceph", 4));
}

TEST_P(LibRadosIoPP, Checksum) {
  char buf[128];
  Rados cluster;
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));
  bufferlist init_value_bl;
  encode(static_cast<uint32_t>(-1), init_value_bl);
  bufferlist csum_bl;
  ASSERT_EQ(0, ioctx.checksum("foo", LIBRADOS_CHECKSUM_TYPE_CRC32C,
			      init_value_bl, sizeof(buf), 0, 0, &csum_bl));
  auto csum_bl_it = csum_bl.cbegin();
  uint32_t csum_count;
  decode(csum_count, csum_bl_it);
  ASSERT_EQ(1U, csum_count);
  uint32_t csum;
  decode(csum, csum_bl_it);
  ASSERT_EQ(bl.crc32c(-1), csum);
}

TEST_P(LibRadosIoPP, ReadIntoBufferlist) {

  // here we test reading into a non-empty bufferlist referencing existing
  // buffers

  char buf[128];
  Rados cluster;
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));
  bufferlist bl2;
  char buf2[sizeof(buf)];
  memset(buf2, 0xbb, sizeof(buf2));
  bl2.append(buffer::create_static(sizeof(buf2), buf2));
  ASSERT_EQ((int)sizeof(buf), ioctx.read("foo", bl2, sizeof(buf), 0));
  ASSERT_EQ(0, memcmp(buf, buf2, sizeof(buf)));
  ASSERT_EQ(0, memcmp(buf, bl2.c_str(), sizeof(buf)));
}

TEST_P(LibRadosIoPP, OverlappingWriteRoundTripPP) {
  char buf[128];
  char buf2[64];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl1, sizeof(buf), 0));
  memset(buf2, 0xdd, sizeof(buf2));
  bufferlist bl2;
  bl2.append(buf2, sizeof(buf2));
  ASSERT_EQ(0, ioctx.write("foo", bl2, sizeof(buf2), 0));
  bufferlist bl3;
  ASSERT_EQ((int)sizeof(buf), ioctx.read("foo", bl3, sizeof(buf), 0));
  ASSERT_EQ(0, memcmp(bl3.c_str(), buf2, sizeof(buf2)));
  ASSERT_EQ(0, memcmp(bl3.c_str() + sizeof(buf2), buf, sizeof(buf) - sizeof(buf2)));
}

TEST_P(LibRadosIoPP, WriteFullRoundTripPP) {
  char buf[128];
  char buf2[64];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl1, sizeof(buf), 0));
  memset(buf2, 0xdd, sizeof(buf2));
  bufferlist bl2;
  bl2.append(buf2, sizeof(buf2));
  ASSERT_EQ(0, ioctx.write_full("foo", bl2));
  bufferlist bl3;
  ASSERT_EQ((int)sizeof(buf2), ioctx.read("foo", bl3, sizeof(buf), 0));
  ASSERT_EQ(0, memcmp(bl3.c_str(), buf2, sizeof(buf2)));
}

TEST_P(LibRadosIoPP, WriteFullRoundTripPP2)
{
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation write;
  write.write_full(bl);
  write.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_NOCACHE);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  read.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_DONTNEED|LIBRADOS_OP_FLAG_FADVISE_RANDOM);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &read, &bl, librados::OPERATION_BALANCE_READS));
  ASSERT_EQ(0, memcmp(bl.c_str(), "ceph", 4));
}

TEST_P(LibRadosIoPP, AppendRoundTripPP) {
  char buf[64];
  char buf2[64];
  memset(buf, 0xde, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl1, sizeof(buf)));
  memset(buf2, 0xad, sizeof(buf2));
  bufferlist bl2;
  bl2.append(buf2, sizeof(buf2));
  ASSERT_EQ(0, ioctx.append("foo", bl2, sizeof(buf2)));
  bufferlist bl3;
  ASSERT_EQ((int)(sizeof(buf) + sizeof(buf2)),
	    ioctx.read("foo", bl3, (sizeof(buf) + sizeof(buf2)), 0));
  const char *bl3_str = bl3.c_str();
  ASSERT_EQ(0, memcmp(bl3_str, buf, sizeof(buf)));
  ASSERT_EQ(0, memcmp(bl3_str + sizeof(buf), buf2, sizeof(buf2)));
}

TEST_P(LibRadosIoPP, TruncTestPP) {
  char buf[128];
  memset(buf, 0xaa, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl, sizeof(buf)));
  ASSERT_EQ(0, ioctx.trunc("foo", sizeof(buf) / 2));
  bufferlist bl2;
  ASSERT_EQ((int)(sizeof(buf)/2), ioctx.read("foo", bl2, sizeof(buf), 0));
  ASSERT_EQ(0, memcmp(bl2.c_str(), buf, sizeof(buf)/2));
}

TEST_P(LibRadosIoPP, RemoveTestPP) {
  char buf[128];
  memset(buf, 0xaa, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl1, sizeof(buf)));
  ASSERT_EQ(0, ioctx.remove("foo"));
  bufferlist bl2;
  ASSERT_EQ(-ENOENT, ioctx.read("foo", bl2, sizeof(buf), 0));
}

TEST_P(LibRadosIoPP, XattrsRoundTripPP) {
  char buf[128];
  char attr1[] = "attr1";
  char attr1_buf[] = "foo bar baz";
  memset(buf, 0xaa, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl1, sizeof(buf)));
  bufferlist bl2;
  ASSERT_EQ(-ENODATA, ioctx.getxattr("foo", attr1, bl2));
  bufferlist bl3;
  bl3.append(attr1_buf, sizeof(attr1_buf));
  ASSERT_EQ(0, ioctx.setxattr("foo", attr1, bl3));
  bufferlist bl4;
  ASSERT_EQ((int)sizeof(attr1_buf),
      ioctx.getxattr("foo", attr1, bl4));
  ASSERT_EQ(0, memcmp(bl4.c_str(), attr1_buf, sizeof(attr1_buf)));
}

TEST_P(LibRadosIoPP, RmXattrPP) {
  char buf[128];
  char attr1[] = "attr1";
  char attr1_buf[] = "foo bar baz";
  memset(buf, 0xaa, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl1, sizeof(buf)));
  bufferlist bl2;
  bl2.append(attr1_buf, sizeof(attr1_buf));
  ASSERT_EQ(0, ioctx.setxattr("foo", attr1, bl2));
  ASSERT_EQ(0, ioctx.rmxattr("foo", attr1));
  bufferlist bl3;
  ASSERT_EQ(-ENODATA, ioctx.getxattr("foo", attr1, bl3));

  // Test rmxattr on a removed object
  char buf2[128];
  char attr2[] = "attr2";
  char attr2_buf[] = "foo bar baz";
  memset(buf2, 0xbb, sizeof(buf2));
  bufferlist bl21;
  bl21.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo_rmxattr", bl21, sizeof(buf2), 0));
  bufferlist bl22;
  bl22.append(attr2_buf, sizeof(attr2_buf));
  ASSERT_EQ(0, ioctx.setxattr("foo_rmxattr", attr2, bl22));
  ASSERT_EQ(0, ioctx.remove("foo_rmxattr"));
  ASSERT_EQ(-ENOENT, ioctx.rmxattr("foo_rmxattr", attr2));
}

TEST_P(LibRadosIoPP, XattrListPP) {
  char buf[128];
  char attr1[] = "attr1";
  char attr1_buf[] = "foo bar baz";
  char attr2[] = "attr2";
  char attr2_buf[256];
  for (size_t j = 0; j < sizeof(attr2_buf); ++j) {
    attr2_buf[j] = j % 0xff;
  }
  memset(buf, 0xaa, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl1, sizeof(buf)));
  bufferlist bl2;
  bl2.append(attr1_buf, sizeof(attr1_buf));
  ASSERT_EQ(0, ioctx.setxattr("foo", attr1, bl2));
  bufferlist bl3;
  bl3.append(attr2_buf, sizeof(attr2_buf));
  ASSERT_EQ(0, ioctx.setxattr("foo", attr2, bl3));
  std::map<std::string, bufferlist> attrset;
  ASSERT_EQ(0, ioctx.getxattrs("foo", attrset));
  for (std::map<std::string, bufferlist>::iterator i = attrset.begin();
       i != attrset.end(); ++i) {
    if (i->first == string(attr1)) {
      ASSERT_EQ(0, memcmp(i->second.c_str(), attr1_buf, sizeof(attr1_buf)));
    }
    else if (i->first == string(attr2)) {
      ASSERT_EQ(0, memcmp(i->second.c_str(), attr2_buf, sizeof(attr2_buf)));
    }
    else {
      ASSERT_EQ(0, 1);
    }
  }
}

TEST_P(LibRadosIoPP, CrcZeroWrite) {
  char buf[128];
  bufferlist bl;

  ASSERT_EQ(0, ioctx.write("foo", bl, 0, 0));
  ASSERT_EQ(0, ioctx.write("foo", bl, 0, sizeof(buf)));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &read, &bl, librados::OPERATION_BALANCE_READS));
}

TEST_P(LibRadosIoECPP, SimpleWritePP) {
  char buf[128];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));
  ioctx.set_namespace("nspace");
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));
  // Enable cleanup and clean the "nspace" namespace used by this test
  cleanup = true;
  cleanup_namespace(ioctx, "nspace");
}

TEST_P(LibRadosIoECPP, ReadOpPP) {
  char buf[128];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));

  {
      bufferlist op_bl;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), nullptr, nullptr);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, &op_bl, balanced_read_flags));
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
  }

  {
    bufferlist op_bl;
    ObjectReadOperation op;
    op.read(0, 0, nullptr, nullptr); //len=0 mean read the whole object data
    // SplitOps doesn't know the size of the object, so never splits.
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &op, &op_bl));
    ASSERT_EQ(sizeof(buf), op_bl.length());
    ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist read_bl, op_bl;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl, nullptr);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, &op_bl, balanced_read_flags));
      ASSERT_EQ(sizeof(buf), read_bl.length());
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(read_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist op_bl;
      int rval = 1000;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), nullptr, &rval);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, &op_bl, balanced_read_flags));
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, rval);
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist read_bl, op_bl;
      int rval = 1000;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl, &rval);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, &op_bl, balanced_read_flags));
      ASSERT_EQ(sizeof(buf), read_bl.length());
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, rval);
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(read_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist read_bl1, read_bl2, op_bl;
      int rval1 = 1000, rval2 = 1002;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl1, &rval1);
      op.read(0, sizeof(buf), &read_bl2, &rval2);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, &op_bl, balanced_read_flags));
      ASSERT_EQ(sizeof(buf), read_bl1.length());
      ASSERT_EQ(sizeof(buf), read_bl2.length());
      ASSERT_EQ(sizeof(buf) * 2, op_bl.length());
      ASSERT_EQ(0, rval1);
      ASSERT_EQ(0, rval2);
      ASSERT_EQ(0, memcmp(read_bl1.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(read_bl2.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(op_bl.c_str() + sizeof(buf), buf, sizeof(buf)));
  }

  {
      bufferlist op_bl;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), nullptr, nullptr);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, &op_bl, balanced_read_flags));
      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist read_bl;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl, nullptr);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, nullptr, balanced_read_flags));
      ASSERT_EQ(sizeof(buf), read_bl.length());
      ASSERT_EQ(0, memcmp(read_bl.c_str(), buf, sizeof(buf)));
  }

  {
      int rval = 1000;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), nullptr, &rval);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, nullptr, balanced_read_flags));
      ASSERT_EQ(0, rval);
  }

  {
      bufferlist read_bl;
      int rval = 1000;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl, &rval);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, nullptr, balanced_read_flags));
      ASSERT_EQ(sizeof(buf), read_bl.length());
      ASSERT_EQ(0, rval);
      ASSERT_EQ(0, memcmp(read_bl.c_str(), buf, sizeof(buf)));
  }

  {
      bufferlist read_bl1, read_bl2;
      int rval1 = 1000, rval2 = 1002;
      ObjectReadOperation op;
      op.read(0, sizeof(buf), &read_bl1, &rval1);
      op.read(0, sizeof(buf), &read_bl2, &rval2);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, nullptr, balanced_read_flags));
      ASSERT_EQ(sizeof(buf), read_bl1.length());
      ASSERT_EQ(sizeof(buf), read_bl2.length());
      ASSERT_EQ(0, rval1);
      ASSERT_EQ(0, rval2);
      ASSERT_EQ(0, memcmp(read_bl1.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(0, memcmp(read_bl2.c_str(), buf, sizeof(buf)));
  }

  // read into a preallocated buffer with a cached crc
  {
      bufferlist op_bl;
      op_bl.append(std::string(sizeof(buf), 'x'));
      ASSERT_NE(op_bl.crc32c(0), bl.crc32c(0));  // cache 'x' crc

      ObjectReadOperation op;
      op.read(0, sizeof(buf), nullptr, nullptr);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, &op_bl, balanced_read_flags));

      ASSERT_EQ(sizeof(buf), op_bl.length());
      ASSERT_EQ(0, memcmp(op_bl.c_str(), buf, sizeof(buf)));
      ASSERT_EQ(op_bl.crc32c(0), bl.crc32c(0));
  }
}

TEST_P(LibRadosIoECPP, SparseReadOpPP) {
  char buf[128];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));

  {
    std::map<uint64_t, uint64_t> extents;
    bufferlist read_bl;
    int rval = -1;
    ObjectReadOperation op;
    op.sparse_read(0, sizeof(buf), &extents, &read_bl, &rval);
    ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &op, nullptr, balanced_read_flags));
    ASSERT_EQ(0, rval);
    assert_eq_sparse(bl, extents, read_bl);
  }
}

TEST_P(LibRadosIoECPP, RoundTripPP) {
  char buf[128];
  Rados cluster;
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl, sizeof(buf), 0));
  bufferlist cl;
  ASSERT_EQ((int)sizeof(buf), ioctx.read("foo", cl, sizeof(buf) * 3, 0));
  ASSERT_EQ(0, memcmp(buf, cl.c_str(), sizeof(buf)));
}

TEST_P(LibRadosIoECPP, RoundTripPP2)
{
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation write;
  write.write(0, bl);
  write.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  read.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_DONTNEED|LIBRADOS_OP_FLAG_FADVISE_RANDOM);
  ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &read, &bl, balanced_read_flags));
  ASSERT_EQ(0, memcmp(bl.c_str(), "ceph", 4));
}

TEST_P(LibRadosIoECPP, OverlappingWriteRoundTripPP) {
  int bsize = alignment;
  int dbsize = bsize * 2;
  char *buf = (char *)new char[dbsize];
  char *buf2 = (char *)new char[bsize];
  auto cleanup = [&] {
    delete[] buf;
    delete[] buf2;
  };
  scope_guard<decltype(cleanup)> sg(std::move(cleanup));
  memset(buf, 0xcc, dbsize);
  bufferlist bl1;
  bl1.append(buf, dbsize);
  ASSERT_EQ(0, ioctx.write("foo", bl1, dbsize, 0));
  memset(buf2, 0xdd, bsize);
  bufferlist bl2;
  bl2.append(buf2, bsize);
  bufferlist bl3;
  ASSERT_EQ(-EOPNOTSUPP, ioctx.write("foo", bl2, bsize, 0));
  ASSERT_EQ(dbsize, ioctx.read("foo", bl3, dbsize, 0));
  // Read the same as first write
  ASSERT_EQ(0, memcmp(bl3.c_str(), buf, dbsize));
}

TEST_P(LibRadosIoECPP, WriteFullRoundTripPP) {
  char buf[128];
  char buf2[64];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo", bl1, sizeof(buf), 0));
  memset(buf2, 0xdd, sizeof(buf2));
  bufferlist bl2;
  bl2.append(buf2, sizeof(buf2));
  ASSERT_EQ(0, ioctx.write_full("foo", bl2));
  bufferlist bl3;
  ASSERT_EQ((int)sizeof(buf2), ioctx.read("foo", bl3, sizeof(buf), 0));
  ASSERT_EQ(0, memcmp(bl3.c_str(), buf2, sizeof(buf2)));
}

TEST_P(LibRadosIoECPP, WriteFullRoundTripPP2)
{
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation write;
  write.write_full(bl);
  write.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  read.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_DONTNEED|LIBRADOS_OP_FLAG_FADVISE_RANDOM);
  ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &read, &bl, balanced_read_flags));
  ASSERT_EQ(0, memcmp(bl.c_str(), "ceph", 4));
}

TEST_P(LibRadosIoECPP, AppendRoundTripPP) {
  char *buf = (char *)new char[alignment];
  char *buf2 = (char *)new char[alignment];
  auto cleanup = [&] {
    delete[] buf;
    delete[] buf2;
  };
  scope_guard<decltype(cleanup)> sg(std::move(cleanup));
  memset(buf, 0xde, alignment);
  bufferlist bl1;
  bl1.append(buf, alignment);
  ASSERT_EQ(0, ioctx.append("foo", bl1, alignment));
  memset(buf2, 0xad, alignment);
  bufferlist bl2;
  bl2.append(buf2, alignment);
  ASSERT_EQ(0, ioctx.append("foo", bl2, alignment));
  bufferlist bl3;
  ASSERT_EQ((int)(alignment * 2),
	    ioctx.read("foo", bl3, (alignment * 4), 0));
  const char *bl3_str = bl3.c_str();
  ASSERT_EQ(0, memcmp(bl3_str, buf, alignment));
  ASSERT_EQ(0, memcmp(bl3_str + alignment, buf2, alignment));
}

TEST_P(LibRadosIoECPP, TruncTestPP) {
  char buf[128];
  memset(buf, 0xaa, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl, sizeof(buf)));
  bufferlist bl2;
  ASSERT_EQ(-EOPNOTSUPP, ioctx.trunc("foo", sizeof(buf) / 2));
  // Same size
  ASSERT_EQ((int)sizeof(buf), ioctx.read("foo", bl2, sizeof(buf), 0));
  // No change
  ASSERT_EQ(0, memcmp(bl2.c_str(), buf, sizeof(buf)));
}

// Without allow_ec_overwrites an EC pool takes data only at the end of an
// object, in whole stripes.
TEST_P(LibRadosIoECPP, NoOverwritesPP) {
  bufferlist bl;
  bl.append(std::string(alignment, 'x'));
  ASSERT_EQ(0, write_full_copy(ioctx, "foo", bl));

  ASSERT_EQ(-EOPNOTSUPP, ioctx.writesame("foo", bl, alignment, 0));
  ASSERT_EQ(-EOPNOTSUPP, ioctx.write("foo", bl, alignment, alignment * 2));
  ASSERT_EQ(-EOPNOTSUPP, ioctx.write("bar", bl, alignment, alignment));
  {
    ObjectWriteOperation op;
    op.zero(0, alignment / 2);
    ASSERT_EQ(-EOPNOTSUPP, ioctx.operate("foo", &op));
  }
  {
    // there is nothing to zero
    ObjectWriteOperation op;
    op.zero(alignment, alignment);
    ASSERT_EQ(0, ioctx.operate("foo", &op));
  }
  ASSERT_EQ(0, ioctx.writesame("foo", bl, alignment, alignment));
  ASSERT_EQ(0, ioctx.write("foo", bl, alignment, alignment * 2));

  bufferlist out;
  ASSERT_EQ((int)alignment * 3, ioctx.read("foo", out, alignment * 4, 0));
  ASSERT_EQ(std::string(alignment * 3, 'x'), out.to_str());
  uint64_t size;
  time_t mtime;
  ASSERT_EQ(-ENOENT, ioctx.stat("bar", &size, &mtime));
}

TEST_P(LibRadosIoECPP, RemoveTestPP) {
  char buf[128];
  memset(buf, 0xaa, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl1, sizeof(buf)));
  ASSERT_EQ(0, ioctx.remove("foo"));
  bufferlist bl2;
  ASSERT_EQ(-ENOENT, ioctx.read("foo", bl2, sizeof(buf), 0));
}

TEST_P(LibRadosIoECPP, XattrsRoundTripPP) {
  char buf[128];
  char attr1[] = "attr1";
  char attr1_buf[] = "foo bar baz";
  memset(buf, 0xaa, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl1, sizeof(buf)));
  bufferlist bl2;
  ASSERT_EQ(-ENODATA, ioctx.getxattr("foo", attr1, bl2));
  bufferlist bl3;
  bl3.append(attr1_buf, sizeof(attr1_buf));
  ASSERT_EQ(0, ioctx.setxattr("foo", attr1, bl3));
  bufferlist bl4;
  ASSERT_EQ((int)sizeof(attr1_buf),
      ioctx.getxattr("foo", attr1, bl4));
  ASSERT_EQ(0, memcmp(bl4.c_str(), attr1_buf, sizeof(attr1_buf)));
}

TEST_P(LibRadosIoECPP, RmXattrPP) {
  char buf[128];
  char attr1[] = "attr1";
  char attr1_buf[] = "foo bar baz";
  memset(buf, 0xaa, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl1, sizeof(buf)));
  bufferlist bl2;
  bl2.append(attr1_buf, sizeof(attr1_buf));
  ASSERT_EQ(0, ioctx.setxattr("foo", attr1, bl2));
  ASSERT_EQ(0, ioctx.rmxattr("foo", attr1));
  bufferlist bl3;
  ASSERT_EQ(-ENODATA, ioctx.getxattr("foo", attr1, bl3));

  // Test rmxattr on a removed object
  char buf2[128];
  char attr2[] = "attr2";
  char attr2_buf[] = "foo bar baz";
  memset(buf2, 0xbb, sizeof(buf2));
  bufferlist bl21;
  bl21.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.write("foo_rmxattr", bl21, sizeof(buf2), 0));
  bufferlist bl22;
  bl22.append(attr2_buf, sizeof(attr2_buf));
  ASSERT_EQ(0, ioctx.setxattr("foo_rmxattr", attr2, bl22));
  ASSERT_EQ(0, ioctx.remove("foo_rmxattr"));
  ASSERT_EQ(-ENOENT, ioctx.rmxattr("foo_rmxattr", attr2));
}

TEST_P(LibRadosIoECPP, CrcZeroWrite) {
  set_allow_ec_overwrites();
  char buf[128];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));

  ASSERT_EQ(0, ioctx.write("foo", bl, 0, 0));
  ASSERT_EQ(0, ioctx.write("foo", bl, 0, sizeof(buf)));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &read, &bl, balanced_read_flags));
}

TEST_P(LibRadosIoECPP, XattrListPP) {
  char buf[128];
  char attr1[] = "attr1";
  char attr1_buf[] = "foo bar baz";
  char attr2[] = "attr2";
  char attr2_buf[256];
  for (size_t j = 0; j < sizeof(attr2_buf); ++j) {
    attr2_buf[j] = j % 0xff;
  }
  memset(buf, 0xaa, sizeof(buf));
  bufferlist bl1;
  bl1.append(buf, sizeof(buf));
  ASSERT_EQ(0, ioctx.append("foo", bl1, sizeof(buf)));
  bufferlist bl2;
  bl2.append(attr1_buf, sizeof(attr1_buf));
  ASSERT_EQ(0, ioctx.setxattr("foo", attr1, bl2));
  bufferlist bl3;
  bl3.append(attr2_buf, sizeof(attr2_buf));
  ASSERT_EQ(0, ioctx.setxattr("foo", attr2, bl3));
  std::map<std::string, bufferlist> attrset;
  ASSERT_EQ(0, ioctx.getxattrs("foo", attrset));
  for (std::map<std::string, bufferlist>::iterator i = attrset.begin();
       i != attrset.end(); ++i) {
    if (i->first == string(attr1)) {
      ASSERT_EQ(0, memcmp(i->second.c_str(), attr1_buf, sizeof(attr1_buf)));
    }
    else if (i->first == string(attr2)) {
      ASSERT_EQ(0, memcmp(i->second.c_str(), attr2_buf, sizeof(attr2_buf)));
    }
    else {
      ASSERT_EQ(0, 1);
    }
  }
}

TEST_P(LibRadosIoPP, CmpExtPP) {
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation write1;
  write1.write(0, bl);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write1));

  bufferlist new_bl;
  new_bl.append("CEPH");
  ObjectWriteOperation write2;
  write2.cmpext(0, bl, nullptr);
  write2.write(0, new_bl);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write2));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &read, &bl, librados::OPERATION_BALANCE_READS));
  ASSERT_EQ(0, memcmp(bl.c_str(), "CEPH", 4));
}

TEST_P(LibRadosIoPP, CmpExtDNEPP) {
  bufferlist bl;
  bl.append(std::string(4, '\0'));

  bufferlist new_bl;
  new_bl.append("CEPH");
  ObjectWriteOperation write;
  write.cmpext(0, bl, nullptr);
  write.write(0, new_bl);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &read, &bl, librados::OPERATION_BALANCE_READS));
  ASSERT_EQ(0, memcmp(bl.c_str(), "CEPH", 4));
}

TEST_P(LibRadosIoPP, CmpExtMismatchPP) {
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation write1;
  write1.write(0, bl);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write1));

  bufferlist new_bl;
  new_bl.append("CEPH");
  ObjectWriteOperation write2;
  write2.cmpext(0, new_bl, nullptr);
  write2.write(0, new_bl);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(-MAX_ERRNO, "foo", &write2));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &read, &bl, librados::OPERATION_BALANCE_READS));
  ASSERT_EQ(0, memcmp(bl.c_str(), "ceph", 4));
}

TEST_P(LibRadosIoPP, ZeroAndTruncateSameRequest) {
  constexpr size_t obj_size = 4096;
  constexpr size_t smaller = 2048;
  constexpr size_t larger = 8192;

  auto write_4k_object = [&](const char* oid) {
      char buf[obj_size];
      memset(buf, 0, sizeof(buf));
      bufferlist bl;
      bl.append(buf, sizeof(buf));
      ObjectWriteOperation op;
      op.write(0, bl);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, oid, &op));
  };

  auto stat_object = [&](const char* oid, int rc) {
      ObjectReadOperation op;
      op.stat(nullptr, nullptr, nullptr);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(rc, oid, &op, nullptr,
					      librados::OPERATION_BALANCE_READS));
  };

  auto expect_object = [&](const char* oid, size_t expected_size) {
      ensure_log_committed(oid, 0, expected_size);
      char buf[expected_size];
      memset(buf, 0, sizeof(buf));
      bufferlist bl;
      ObjectReadOperation op;
      op.read(0, expected_size, nullptr, nullptr);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, oid, &op, &bl,
					      librados::OPERATION_BALANCE_READS));
      ASSERT_EQ(expected_size, bl.length());
      ASSERT_EQ(0, memcmp(bl.c_str(), buf, sizeof(buf)));
  };

  {
    write_4k_object("zero_trunc_2k");
    ObjectWriteOperation op;
    op.zero(0, obj_size);
    op.truncate(smaller);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "zero_trunc_2k", &op));
    expect_object("zero_trunc_2k", smaller);
  }

  {
    write_4k_object("zero_trunc_4k");
    ObjectWriteOperation op;
    op.zero(0, obj_size);
    op.truncate(obj_size);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "zero_trunc_4k", &op));
    expect_object("zero_trunc_4k", obj_size);
  }

  {
    write_4k_object("zero_trunc_8k");
    ObjectWriteOperation op;
    op.zero(0, obj_size);
    op.truncate(larger);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "zero_trunc_8k", &op));
    expect_object("zero_trunc_8k", larger);
  }

  {
    write_4k_object("trunc0_trunc2k");
    ObjectWriteOperation op;
    op.truncate(0);
    op.truncate(smaller);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "trunc0_trunc2k", &op));
    expect_object("trunc0_trunc2k", smaller);
  }

  {
    write_4k_object("trunc0_trunc4k");
    ObjectWriteOperation op;
    op.truncate(0);
    op.truncate(obj_size);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "trunc0_trunc4k", &op));
    expect_object("trunc0_trunc4k", obj_size);
  }

  {
    write_4k_object("trunc0_trunc8k");
    ObjectWriteOperation op;
    op.truncate(0);
    op.truncate(larger);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "trunc0_trunc8k", &op));
    expect_object("trunc0_trunc8k", larger);
  }

  {
    // Truncate to 0 on a non-existent object is successful but doesn't create
    // the object. See comments on https://tracker.ceph.com/issues/78340 and
    // commit 86cab4aecc40
    ObjectWriteOperation op;
    op.truncate(0);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "missing_trunc0", &op));
    stat_object("missing_trunc0", -ENOENT);
  }

  {
    // Slightly surprisingly truncate to 4K on a non-existent object is successful
    // but doesn't create the object.
    ObjectWriteOperation op;
    op.truncate(obj_size);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "missing_trunc4k", &op));
    stat_object("missing_trunc4k", -ENOENT);
  }

  {
    // Similarly for multiple truncates on a non-existent object
    ObjectWriteOperation op;
    op.truncate(0);
    op.truncate(obj_size);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "missing_trunc0_trunc4k", &op));
    stat_object("missing_trunc0_trunc4k", -ENOENT);
  }
}

TEST_P(LibRadosIoECPP, CmpExtPP) {
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation write1;
  write1.write(0, bl);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write1));

  bufferlist new_bl;
  new_bl.append("CEPH");
  ObjectWriteOperation write2;
  write2.cmpext(0, bl, nullptr);
  write2.write_full(new_bl);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write2));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &read, &bl, balanced_read_flags));
  ASSERT_EQ(0, memcmp(bl.c_str(), "CEPH", 4));
}

TEST_P(LibRadosIoECPP, CmpExtDNEPP) {
  bufferlist bl;
  bl.append(std::string(4, '\0'));

  bufferlist new_bl;
  new_bl.append("CEPH");
  ObjectWriteOperation write;
  write.cmpext(0, bl, nullptr);
  write.write_full(new_bl);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &read, &bl, balanced_read_flags));
  ASSERT_EQ(0, memcmp(bl.c_str(), "CEPH", 4));
}

TEST_P(LibRadosIoECPP, CmpExtMismatchPP) {
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation write1;
  write1.write(0, bl);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "foo", &write1));

  bufferlist new_bl;
  new_bl.append("CEPH");
  ObjectWriteOperation write2;
  write2.cmpext(0, new_bl, nullptr);
  write2.write_full(new_bl);
  ASSERT_TRUE(AssertOperateWithoutSplitOp(-MAX_ERRNO, "foo", &write2));

  ObjectReadOperation read;
  read.read(0, bl.length(), nullptr, nullptr);
  ASSERT_TRUE(AssertOperateWithSplitOp(0, "foo", &read, &bl, balanced_read_flags));
  ASSERT_EQ(0, memcmp(bl.c_str(), "ceph", 4));
}

TEST_P(LibRadosIoECPP, ZeroAndTruncateSameRequest) {
  set_allow_ec_overwrites();

  constexpr size_t chunk_size = 4096;
  constexpr size_t obj_size = 4096;
  constexpr size_t smaller = 2048;
  constexpr size_t larger = 8192;

  auto write_4k_object = [&](const char* oid) {
      char buf[obj_size];
      memset(buf, 0, sizeof(buf));
      bufferlist bl;
      bl.append(buf, sizeof(buf));
      ObjectWriteOperation op;
      op.write(0, bl);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(0, oid, &op));
  };

  auto stat_object = [&](const char* oid, int rc) {
      ObjectReadOperation op;
      op.stat(nullptr, nullptr, nullptr);
      ASSERT_TRUE(AssertOperateWithoutSplitOp(rc, oid, &op, nullptr, balanced_read_flags));
  };

  auto expect_object = [&](const char* oid, size_t expected_size) {
      ensure_log_committed(oid, 0, expected_size);
      char buf[expected_size];
      memset(buf, 0, sizeof(buf));
      bufferlist bl;
      ObjectReadOperation op;
      op.read(0, expected_size, nullptr, nullptr);
      int expected_ops = (int)((expected_size + chunk_size - 1) / chunk_size);
      ASSERT_TRUE(AssertOperateWithSplitOp(0, expected_ops, oid, &op, &bl, balanced_read_flags));
      ASSERT_EQ(expected_size, bl.length());
      ASSERT_EQ(0, memcmp(bl.c_str(), buf, sizeof(buf)));
  };

  {
    write_4k_object("zero_trunc_2k");
    ObjectWriteOperation op;
    op.zero(0, obj_size);
    op.truncate(smaller);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "zero_trunc_2k", &op));
    expect_object("zero_trunc_2k", smaller);
  }

  {
    write_4k_object("zero_trunc_4k");
    ObjectWriteOperation op;
    op.zero(0, obj_size);
    op.truncate(obj_size);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "zero_trunc_4k", &op));
    expect_object("zero_trunc_4k", obj_size);
  }

  {
    write_4k_object("zero_trunc_8k");
    ObjectWriteOperation op;
    op.zero(0, obj_size);
    op.truncate(larger);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "zero_trunc_8k", &op));
    expect_object("zero_trunc_8k", larger);
  }

  {
    write_4k_object("trunc0_trunc2k");
    ObjectWriteOperation op;
    op.truncate(0);
    op.truncate(smaller);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "trunc0_trunc2k", &op));
    expect_object("trunc0_trunc2k", smaller);
  }

  {
    write_4k_object("trunc0_trunc4k");
    ObjectWriteOperation op;
    op.truncate(0);
    op.truncate(obj_size);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "trunc0_trunc4k", &op));
    expect_object("trunc0_trunc4k", obj_size);
  }

  {
    write_4k_object("trunc0_trunc8k");
    ObjectWriteOperation op;
    op.truncate(0);
    op.truncate(larger);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "trunc0_trunc8k", &op));
    expect_object("trunc0_trunc8k", larger);
  }

  {
    // Truncate to 0 on a non-existent object is successful but doesn't create
    // the object. See comments on https://tracker.ceph.com/issues/78340 and
    // commit 86cab4aecc40
    ObjectWriteOperation op;
    op.truncate(0);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "missing_trunc0", &op));
    stat_object("missing_trunc0", -ENOENT);
  }

  {
    // Slightly surprisingly truncate to 4K on a non-existent object is successful
    // but doesn't create the object.
    ObjectWriteOperation op;
    op.truncate(obj_size);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "missing_trunc4k", &op));
    stat_object("missing_trunc4k", -ENOENT);
  }

  {
    // Similarly for multiple truncates on a non-existent object
    ObjectWriteOperation op;
    op.truncate(0);
    op.truncate(obj_size);
    ASSERT_TRUE(AssertOperateWithoutSplitOp(0, "missing_trunc0_trunc4k", &op));
    stat_object("missing_trunc0_trunc4k", -ENOENT);
  }
}

// An op with the flag FAILOK can fail without failing the request. It must not
// hide that another op of the request did fail.
static void check_failok_hides_no_other_error(IoCtx& ioctx)
{
  const std::string oid = "failok";
  bufferlist bl, new_bl;
  bl.append("ceph");
  new_bl.append("CEPH");
  ASSERT_EQ(0, write_full_copy(ioctx, oid, bl));

  auto expect_unchanged = [&] {
    bufferlist read_bl;
    ASSERT_EQ((int)bl.length(), ioctx.read(oid, read_bl, 0, 0));
    ASSERT_TRUE(bl.contents_equal(read_bl));
  };

  {
    ObjectWriteOperation op;
    op.create(true);
    op.write_full(new_bl);
    op.set_alloc_hint(4096, 4096); // librados gives it FAILOK
    ASSERT_EQ(-EEXIST, ioctx.operate(oid, &op));
    ASSERT_NO_FATAL_FAILURE(expect_unchanged());
  }
  {
    ObjectWriteOperation op;
    op.cmpext(0, new_bl, nullptr);
    op.write_full(new_bl);
    op.set_alloc_hint(4096, 4096);
    ASSERT_EQ(-MAX_ERRNO, ioctx.operate(oid, &op));
    ASSERT_NO_FATAL_FAILURE(expect_unchanged());
  }
  {
    // the error is the one of the op that failed the request
    ObjectWriteOperation op;
    op.create(true);
    op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    op.cmpext(0, new_bl, nullptr);
    op.write_full(new_bl);
    ASSERT_EQ(-MAX_ERRNO, ioctx.operate(oid, &op));
    ASSERT_NO_FATAL_FAILURE(expect_unchanged());
  }
}

TEST_P(LibRadosIoPP, FailokHidesNoOtherError) {
  check_failok_hides_no_other_error(ioctx);
}

TEST_P(LibRadosIoECPP, FailokHidesNoOtherError) {
  check_failok_hides_no_other_error(ioctx);
}

// A CMPEXT behind a write of the same request sees the object as it was before
// the request. The data that the write adds is not there yet: it is compared
// as zeros.
static void check_cmpext_behind_write(IoCtx& ioctx, size_t size)
{
  const std::string oid = "cmpext_behind_write";
  bufferlist bl;
  bl.append(std::string(size, 'x'));
  bufferlist zeros;
  zeros.append_zero(size);
  ASSERT_EQ(0, write_full_copy(ioctx, oid, bl));

  uint64_t stat_size;
  time_t mtime;
  {
    ObjectWriteOperation op;
    op.append(bl);
    op.cmpext(size, bl, nullptr);
    ASSERT_EQ(-MAX_ERRNO, ioctx.operate(oid, &op));
    ASSERT_EQ(0, ioctx.stat(oid, &stat_size, &mtime));
    ASSERT_EQ(size, stat_size);
  }
  {
    ObjectWriteOperation op;
    op.append(bl);
    op.cmpext(size, zeros, nullptr);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
    ASSERT_EQ(0, ioctx.stat(oid, &stat_size, &mtime));
    ASSERT_EQ(size * 2, stat_size);
  }
  {
    const std::string new_oid = "cmpext_behind_create";
    ObjectWriteOperation op;
    op.append(bl);
    op.cmpext(0, bl, nullptr);
    ASSERT_EQ(-MAX_ERRNO, ioctx.operate(new_oid, &op));
    ASSERT_EQ(-ENOENT, ioctx.stat(new_oid, &stat_size, &mtime));
  }
}

TEST_P(LibRadosIoPP, CmpExtBehindWrite) {
  check_cmpext_behind_write(ioctx, 4096);
}

TEST_P(LibRadosIoECPP, CmpExtBehindWrite) {
  if (!fast_ec && !is_crimson_cluster()) {
    // crimson pools always have EC optimizations
    GTEST_SKIP() << "only for pools with EC optimizations";
  }
  check_cmpext_behind_write(ioctx, alignment);
}

INSTANTIATE_TEST_SUITE_P_REPLICA(LibRadosIoPP);
INSTANTIATE_TEST_SUITE_P_EC(LibRadosIoECPP);
