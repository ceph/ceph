// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>
#include <map>
#include <sstream>
#include <string>
#include <regex>

#include "gtest/gtest.h"

#include "include/err.h"
#include "include/buffer.h"
#include "include/rbd_types.h"
#include "include/rados.h"
#include "include/rados/librados.hpp"
#include "include/scope_guard.h"
#include "include/stringify.h"
#include "librados/ObjectOperationImpl.h"
#include "common/Checksummer.h"
#include "common/config_proxy.h" // for class ConfigProxy
#include "mds/mdstypes.h"
#include "global/global_context.h"
#include "test/librados/testcase_cxx.h"
#include "test/librados/test_cxx.h"
#include "test/librados/test_pool_types.h"
#include "cls/hello/cls_hello_ops.h"
#include "cls/lua/cls_lua_ops.h"
#include "cls/version/cls_version_ops.h"
#include "cls/rbd/cls_rbd_types.h"
#include "erasure-code/consistency/RadosCommands.h"

#include "crimson_utils.h"

using namespace std;
using namespace librados;

typedef RadosTestPP LibRadosMiscPP;
typedef RadosTestECPP LibRadosMiscECPP;

TEST(LibRadosMiscVersion, VersionPP) {
  int major, minor, extra;
  Rados::version(&major, &minor, &extra);
}

TEST_P(LibRadosMiscPP, WaitOSDMapPP) {
  ASSERT_EQ(0, cluster.wait_for_latest_osdmap());
}

TEST_P(LibRadosMiscPP, LongNamePP) {
  bufferlist bl;
  bl.append("content");
  int maxlen = g_conf()->osd_max_object_name_len;
  ASSERT_EQ(0, ioctx.write(string(maxlen/2, 'a').c_str(), bl, bl.length(), 0));
  ASSERT_EQ(0, ioctx.write(string(maxlen-1, 'a').c_str(), bl, bl.length(), 0));
  ASSERT_EQ(0, ioctx.write(string(maxlen, 'a').c_str(), bl, bl.length(), 0));
  ASSERT_EQ(-ENAMETOOLONG, ioctx.write(string(maxlen+1, 'a').c_str(), bl, bl.length(), 0));
  ASSERT_EQ(-ENAMETOOLONG, ioctx.write(string(maxlen*2, 'a').c_str(), bl, bl.length(), 0));
}

TEST_P(LibRadosMiscPP, LongLocatorPP) {
  SKIP_IF_CRIMSON();
  bufferlist bl;
  bl.append("content");
  int maxlen = g_conf()->osd_max_object_name_len;
  ioctx.locator_set_key(
    string((maxlen/2), 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.locator_set_key(
    string(maxlen - 1, 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.locator_set_key(
    string(maxlen, 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.locator_set_key(
    string(maxlen+1, 'a'));
  ASSERT_EQ(
    -ENAMETOOLONG,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.locator_set_key(
    string((maxlen*2), 'a'));
  ASSERT_EQ(
    -ENAMETOOLONG,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
}

TEST_P(LibRadosMiscPP, LongNSpacePP) {
  bufferlist bl;
  bl.append("content");
  int maxlen = g_conf()->osd_max_object_namespace_len;
  ioctx.set_namespace(
    string((maxlen/2), 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.set_namespace(
    string(maxlen - 1, 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.set_namespace(
    string(maxlen, 'a'));
  ASSERT_EQ(
    0,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.set_namespace(
    string(maxlen+1, 'a'));
  ASSERT_EQ(
    -ENAMETOOLONG,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
  ioctx.set_namespace(
    string((maxlen*2), 'a'));
  ASSERT_EQ(
    -ENAMETOOLONG,
    ioctx.write(
      string("a").c_str(),
      bl, bl.length(), 0));
}

TEST_P(LibRadosMiscPP, LongAttrNamePP) {
  bufferlist bl;
  bl.append("content");
  int maxlen = g_conf()->osd_max_attr_name_len;
  ASSERT_EQ(0, ioctx.setxattr("bigattrobj", string(maxlen/2, 'a').c_str(), bl));
  ASSERT_EQ(0, ioctx.setxattr("bigattrobj", string(maxlen-1, 'a').c_str(), bl));
  ASSERT_EQ(0, ioctx.setxattr("bigattrobj", string(maxlen, 'a').c_str(), bl));
  ASSERT_EQ(-ENAMETOOLONG, ioctx.setxattr("bigattrobj", string(maxlen+1, 'a').c_str(), bl));
  ASSERT_EQ(-ENAMETOOLONG, ioctx.setxattr("bigattrobj", string(maxlen*2, 'a').c_str(), bl));
}

TEST_P(LibRadosMiscPP, ExecPP) {
  bufferlist bl;
  ASSERT_EQ(0, ioctx.write("foo", bl, 0, 0));
  bufferlist bl2, out;
  int r = ioctx.exec("foo", cls::rbd::method::get_all_features, bl2, out);
  ASSERT_EQ(0, r);
  auto iter = out.cbegin();
  uint64_t all_features;
  decode(all_features, iter);
  // make sure *some* features are specified; don't care which ones
  ASSERT_NE(all_features, (unsigned)0);
}

// A method that may write returns its result and its data if it has changed
// nothing. If it has, the client gets them only if it asks for them. The OSD
// must be allowed to load the class lua.
TEST_P(LibRadosMiscPP, ExecWriteMethodReturnsPP) {
  const string script = R"(
function look(input, output)
  output:append('data')
  return 7
end
function change(input, output)
  objclass.write_full(input)
  output:append('data')
  return 7
end
function write(data)
  local bl = bufferlist.new()
  bl:append(data)
  objclass.write_full(bl)
end
function look_long(input, output)
  output:append(string.rep('data', 1000))
  return 7
end
function change_long(input, output)
  write('long')
  output:append(string.rep('data', 1000))
  return 7
end
function fail(input, output)
  write('failed')
  output:append('data')
  return -39
end
objclass.register(look)
objclass.register(change)
objclass.register(look_long)
objclass.register(change_long)
objclass.register(fail)
)";
  auto exec = [&](const string& handler, int flags, bufferlist *out,
		  int *rval) {
    cls_lua_eval_op call;
    call.script = script;
    call.handler = handler;
    call.input.append("hello");
    bufferlist in;
    encode(call, in);
    ObjectWriteOperation op;
    op.exec(cls::lua::method::eval_bufferlist, in, out, rval);
    return ioctx.operate("foo", &op, flags);
  };
  // If the connection was lost, the client gets the reply to a resent request.
  // Without RETURNVEC this has the result, but the output can be missing, and
  // so can rval. For a method that changes nothing, just call it again.
  auto exec_until_output = [&](const string& handler, int flags,
			       bufferlist *out, int *rval) {
    int r = 0;
    for (int i = 0; i < 10; ++i) {
      out->clear();
      *rval = 0;
      r = exec(handler, flags, out, rval);
      if (r != 7 || out->length() > 0 || (flags & OPERATION_RETURNVEC)) {
	break;
      }
    }
    return r;
  };

  {
    bufferlist out;
    int rval = 0;
    EXPECT_EQ(7, exec_until_output("look", 0, &out, &rval));
    EXPECT_EQ(7, rval);
    EXPECT_EQ("data", out.to_str());
    EXPECT_EQ(-ENOENT, ioctx.stat("foo", nullptr, nullptr));
  }
  {
    bufferlist out;
    int rval = 0;
    EXPECT_EQ(0, exec("change", 0, &out, &rval));
    // 0 is from the reply to a resent request
    EXPECT_TRUE(rval == 7 || rval == 0) << rval;
    EXPECT_EQ("", out.to_str());
    bufferlist content;
    EXPECT_EQ(5, ioctx.read("foo", content, 0, 0));
    EXPECT_EQ("hello", content.to_str());
  }
  {
    bufferlist out;
    int rval = 0;
    EXPECT_EQ(7, exec("change", OPERATION_RETURNVEC, &out, &rval));
    EXPECT_EQ(7, rval);
    EXPECT_EQ("data", out.to_str());
  }
  for (int flags : {0, (int)OPERATION_RETURNVEC}) {
    SCOPED_TRACE(flags);
    // only the output of a request that changes something is limited
    bufferlist out;
    int rval = 0;
    EXPECT_EQ(7, exec_until_output("look_long", flags, &out, &rval));
    EXPECT_EQ(7, rval);
    EXPECT_EQ(4000u, out.length());

    out.clear();
    EXPECT_EQ(-39, exec("fail", flags, &out, &rval));
    EXPECT_EQ(-39, rval);
    EXPECT_EQ("data", out.to_str());
  }
  {
    bufferlist out;
    int rval = 0;
    EXPECT_EQ(-EOVERFLOW,
	      exec("change_long", OPERATION_RETURNVEC, &out, &rval));
    EXPECT_EQ(-EOVERFLOW, rval);
    EXPECT_EQ("", out.to_str());
  }
  // the last three have not written anything
  bufferlist content;
  EXPECT_EQ(5, ioctx.read("foo", content, 0, 0));
  EXPECT_EQ("hello", content.to_str());
}

void set_completion_complete(rados_completion_t cb, void *arg)
{
  bool *my_aio_complete = (bool*)arg;
  *my_aio_complete = true;
}

TEST_P(LibRadosMiscPP, BadFlagsPP) {
  unsigned badflags = CEPH_OSD_FLAG_PARALLELEXEC;
  {
    bufferlist bl;
    bl.append("data");
    ASSERT_EQ(0, ioctx.write("badfoo", bl, bl.length(), 0));
  }
  {
    ASSERT_EQ(-EINVAL, ioctx.remove("badfoo", badflags));
  }
}

TEST_P(LibRadosMiscPP, Operate1PP) {
  ObjectWriteOperation o;
  {
    bufferlist bl;
    o.write(0, bl);
  }
  std::string val1("val1");
  {
    bufferlist bl;
    bl.append(val1.c_str(), val1.size() + 1);
    o.setxattr("key1", bl);
    o.omap_clear(); // shouldn't affect attrs!
  }
  ASSERT_EQ(0, ioctx.operate("foo", &o));

  ObjectWriteOperation empty;
  ASSERT_EQ(0, ioctx.operate("foo", &empty));

  {
    bufferlist bl;
    ASSERT_GT(ioctx.getxattr("foo", "key1", bl), 0);
    ASSERT_EQ(0, strcmp(bl.c_str(), val1.c_str()));
  }
  ObjectWriteOperation o2;
  {
    bufferlist bl;
    bl.append(val1);
    o2.cmpxattr("key1", CEPH_OSD_CMPXATTR_OP_EQ, bl);
    o2.rmxattr("key1");
  }
  ASSERT_EQ(-ECANCELED, ioctx.operate("foo", &o2));
  ObjectWriteOperation o3;
  {
    bufferlist bl;
    bl.append(val1);
    o3.cmpxattr("key1", CEPH_OSD_CMPXATTR_OP_EQ, bl);
  }
  ASSERT_EQ(-ECANCELED, ioctx.operate("foo", &o3));
}

TEST_P(LibRadosMiscPP, Operate2PP) {
  ObjectWriteOperation o;
  {
    bufferlist bl;
    bl.append("abcdefg");
    o.write(0, bl);
  }
  std::string val1("val1");
  {
    bufferlist bl;
    bl.append(val1.c_str(), val1.size() + 1);
    o.setxattr("key1", bl);
    o.truncate(0);
  }
  ASSERT_EQ(0, ioctx.operate("foo", &o));
  uint64_t size;
  time_t mtime;
  ASSERT_EQ(0, ioctx.stat("foo", &size, &mtime));
  ASSERT_EQ(0U, size);
}

TEST_P(LibRadosMiscPP, BigObjectPP) {
  bufferlist bl;
  bl.append("abcdefg");
  ASSERT_EQ(0, ioctx.write("foo", bl, bl.length(), 0));

  {
    ObjectWriteOperation o;
    o.truncate(500000000000ull);
    ASSERT_EQ(-EFBIG, ioctx.operate("foo", &o));
  }
  {
    ObjectWriteOperation o;
    o.zero(500000000000ull, 1);
    ASSERT_EQ(-EFBIG, ioctx.operate("foo", &o));
  }
  {
    ObjectWriteOperation o;
    o.zero(1, 500000000000ull);
    ASSERT_EQ(-EFBIG, ioctx.operate("foo", &o));
  }
  {
    ObjectWriteOperation o;
    o.zero(500000000000ull, 500000000000ull);
    ASSERT_EQ(-EFBIG, ioctx.operate("foo", &o));
  }

#ifdef __LP64__
  // this test only works on 64-bit platforms
  ASSERT_EQ(-EFBIG, ioctx.write("foo", bl, bl.length(), 500000000000ull));
#endif
}

TEST_P(LibRadosMiscPP, AioOperatePP) {
  bool my_aio_complete = false;
  AioCompletion *my_completion = cluster.aio_create_completion(
	  (void*)&my_aio_complete, set_completion_complete);
  AioCompletion *my_completion_null = NULL;
  ASSERT_NE(my_completion, my_completion_null);

  ObjectWriteOperation o;
  {
    bufferlist bl;
    o.write(0, bl);
  }
  std::string val1("val1");
  {
    bufferlist bl;
    bl.append(val1.c_str(), val1.size() + 1);
    o.setxattr("key1", bl);
    bufferlist bl2;
    char buf2[1024];
    memset(buf2, 0xdd, sizeof(buf2));
    bl2.append(buf2, sizeof(buf2));
    o.append(bl2);
  }
  ASSERT_EQ(0, ioctx.aio_operate("foo", my_completion, &o));
  ASSERT_EQ(0, my_completion->wait_for_complete_and_cb());
  ASSERT_EQ(my_aio_complete, true);
  my_completion->release();

  uint64_t size;
  time_t mtime;
  ASSERT_EQ(0, ioctx.stat("foo", &size, &mtime));
  ASSERT_EQ(1024U, size);
}

TEST_P(LibRadosMiscPP, AssertExistsPP) {
  char buf[64];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));

  ObjectWriteOperation op;
  op.assert_exists();
  op.write(0, bl);
  ASSERT_EQ(-ENOENT, ioctx.operate("asdffoo", &op));
  ASSERT_EQ(0, ioctx.create("asdffoo", true));
  ASSERT_EQ(0, ioctx.operate("asdffoo", &op));
  ASSERT_EQ(-EEXIST, ioctx.create("asdffoo", true));
}

TEST_P(LibRadosMiscPP, AssertVersionPP) {
  char buf[64];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));

  // Create test object...
  ASSERT_EQ(0, ioctx.create("asdfbar", true));
  // ...then write it again to guarantee that the
  // (unsigned) version must be at least 1 (not 0)
  // since we want to decrement it by 1 later.
  ASSERT_EQ(0, ioctx.write_full("asdfbar", bl));

  uint64_t v = ioctx.get_last_version();
  ObjectWriteOperation op1;
  op1.assert_version(v+1);
  op1.write(0, bl);
  ASSERT_EQ(-EOVERFLOW, ioctx.operate("asdfbar", &op1));
  ObjectWriteOperation op2;
  op2.assert_version(v-1);
  op2.write(0, bl);
  ASSERT_EQ(-ERANGE, ioctx.operate("asdfbar", &op2));
  ObjectWriteOperation op3;
  op3.assert_version(v);
  op3.write(0, bl);
  ASSERT_EQ(0, ioctx.operate("asdfbar", &op3));
}

TEST_P(LibRadosMiscPP, BigAttrPP) {
  char buf[64];
  memset(buf, 0xcc, sizeof(buf));
  bufferlist bl;
  bl.append(buf, sizeof(buf));

  ASSERT_EQ(0, ioctx.create("foo", true));

  bufferlist got;

  cout << "osd_max_attr_size = " << g_conf()->osd_max_attr_size << std::endl;
  if (g_conf()->osd_max_attr_size) {
    bl.clear();
    got.clear();
    bl.append(buffer::create(g_conf()->osd_max_attr_size));
    ASSERT_EQ(0, ioctx.setxattr("foo", "one", bl));
    ASSERT_EQ((int)bl.length(), ioctx.getxattr("foo", "one", got));
    ASSERT_TRUE(bl.contents_equal(got));

    bl.clear();
    bl.append(buffer::create(g_conf()->osd_max_attr_size+1));
    ASSERT_EQ(-EFBIG, ioctx.setxattr("foo", "one", bl));
  } else {
    cout << "osd_max_attr_size == 0; skipping test" << std::endl;
  }

  for (int i=0; i<1000; i++) {
    bl.clear();
    got.clear();
    bl.append(buffer::create(std::min<uint64_t>(g_conf()->osd_max_attr_size,
						1024)));
    char n[10];
    snprintf(n, sizeof(n), "a%d", i);
    ASSERT_EQ(0, ioctx.setxattr("foo", n, bl));
    ASSERT_EQ((int)bl.length(), ioctx.getxattr("foo", n, got));
    ASSERT_TRUE(bl.contents_equal(got));
  }
}

// SeaStore keeps one xattr or omap entry only if key + value is at most
// 16,382 B, and one omap key only if it is at most 2,030 B. It keeps the
// omap header as an xattr with the 11 B key "omap_header".
namespace {
constexpr size_t large_entry_max_kv = 16382;  // get_max_kv_length()
constexpr size_t large_entry_max_key = 2030;  // get_max_key_length()
constexpr size_t large_entry_max_header = large_entry_max_kv - 11;

bufferlist make_filled_bl(size_t len, char c)
{
  bufferlist bl;
  bl.append(std::string(len, c));
  return bl;
}

// The OSD applies its own osd_max_attr_size, which can differ from the
// client's, so ask the primary OSD of the object. 0 means no limit.
void get_osd_max_attr_size(Rados &cluster, IoCtx &ioctx,
                           const std::string &oid, uint64_t *max_attr_size)
{
  ceph::consistency::RadosCommands rados_commands(cluster);
  const int primary = rados_commands.get_primary_osd(
    ioctx.get_pool_name(), oid, ioctx.get_namespace());
  bufferlist outbl;
  ASSERT_EQ(0, cluster.osd_command(
    primary,
    R"({"prefix": "config get", "var": "osd_max_attr_size"})",
    {}, &outbl, nullptr));
  std::smatch m;
  const std::string out = outbl.to_str();
  ASSERT_TRUE(std::regex_search(
    out, m, std::regex(R"("osd_max_attr_size"\s*:\s*"?(\d+))"))) << out;
  *max_attr_size = std::stoull(m[1].str());
}

void check_xattr_set(IoCtx &ioctx, const std::string &oid,
                     const std::string &name, bufferlist bl)
{
  bufferlist got;
  ASSERT_EQ(0, ioctx.setxattr(oid, name.c_str(), bl));
  ASSERT_EQ((int)bl.length(), ioctx.getxattr(oid, name.c_str(), got));
  ASSERT_TRUE(bl.contents_equal(got));
}

void check_omap_set(IoCtx &ioctx, const std::string &oid,
                    const std::map<std::string, bufferlist> &to_set)
{
  ASSERT_EQ(0, ioctx.omap_set(oid, to_set));
  std::set<std::string> keys;
  for (auto &[k, v] : to_set) {
    keys.insert(k);
  }
  std::map<std::string, bufferlist> got;
  ASSERT_EQ(0, ioctx.omap_get_vals_by_keys(oid, keys, &got));
  ASSERT_EQ(to_set.size(), got.size());
  for (auto &[k, v] : to_set) {
    ASSERT_TRUE(v.contents_equal(got[k])) << "key length " << k.size();
  }
}

void check_omap_header_set(IoCtx &ioctx, const std::string &oid,
                           const bufferlist &bl)
{
  bufferlist got;
  ASSERT_EQ(0, ioctx.omap_set_header(oid, bl));
  ASSERT_EQ(0, ioctx.omap_get_header(oid, &got));
  ASSERT_TRUE(bl.contents_equal(got));
}
} // anonymous namespace

// Entries at the SeaStore limit. All object stores must keep them.
TEST_P(LibRadosMiscPP, LargeEntryAtLimitPP) {
  const std::string oid = "large_entry_at_limit";
  ASSERT_EQ(0, ioctx.create(oid, true));

  // xattr: the OSD stores the name as "_" + name
  uint64_t max_attr_size = 0;
  ASSERT_NO_FATAL_FAILURE(
    get_osd_max_attr_size(cluster, ioctx, oid, &max_attr_size));
  const std::string name = "a";
  bufferlist xattr_bl = make_filled_bl(
    large_entry_max_kv - 1 - name.size(), 'a');
  if (max_attr_size == 0 || xattr_bl.length() <= max_attr_size) {
    ASSERT_NO_FATAL_FAILURE(check_xattr_set(ioctx, oid, name, xattr_bl));
  }

  const std::string key(16, 'k');
  ASSERT_NO_FATAL_FAILURE(check_omap_set(ioctx, oid, {
    {key, make_filled_bl(large_entry_max_kv - key.size(), 'v')},
    {std::string(large_entry_max_key, 'l'), make_filled_bl(1, 'v')}}));

  ASSERT_NO_FATAL_FAILURE(check_omap_header_set(
    ioctx, oid, make_filled_bl(large_entry_max_header, 'h')));
}

// Entries above the SeaStore limit. Classic keeps them.
TEST_P(LibRadosMiscPP, LargeEntryOverLimitPP) {
  // SeaStore cannot keep them yet: the crimson OSD returns -EFBIG/-ENAMETOOLONG
  SKIP_IF_CRIMSON();
  const std::string oid = "large_entry_over_limit";
  ASSERT_EQ(0, ioctx.create(oid, true));

  uint64_t max_attr_size = 0;
  ASSERT_NO_FATAL_FAILURE(
    get_osd_max_attr_size(cluster, ioctx, oid, &max_attr_size));
  bufferlist xattr_bl = make_filled_bl(20 << 10, 'b');
  if (max_attr_size == 0 || xattr_bl.length() <= max_attr_size) {
    ASSERT_NO_FATAL_FAILURE(check_xattr_set(ioctx, oid, "b", xattr_bl));
  }

  // value too large, and key too large
  ASSERT_NO_FATAL_FAILURE(check_omap_set(ioctx, oid, {
    {"small", make_filled_bl(8, 's')},
    {"m", make_filled_bl(20 << 10, 'v')},
    {std::string(3 << 10, 'n'), make_filled_bl(1, 'v')}}));

  for (size_t len : {large_entry_max_header + 1, size_t(20 << 10)}) {
    ASSERT_NO_FATAL_FAILURE(
      check_omap_header_set(ioctx, oid, make_filled_bl(len, 'i')))
      << "len = " << len;
  }
}

// The size of an object that copy_from reads in several chunks. SeaStore takes
// objects of up to 16 MiB.
static uint64_t big_copy_size() {
  const uint64_t chunk = g_conf()->osd_copyfrom_max_chunk;
  return is_crimson_cluster() ? chunk * 3 / 2 : chunk * 3;
}

TEST_P(LibRadosMiscPP, CopyPP) {
  bufferlist bl, x;
  bl.append("hi there");
  x.append("bar");

  // small object
  bufferlist blc = bl;
  bufferlist xc = x;
  ASSERT_EQ(0, ioctx.write_full("foo", blc));
  ASSERT_EQ(0, ioctx.setxattr("foo", "myattr", xc));

  version_t uv = ioctx.get_last_version();
  {
    // pass future version
    ObjectWriteOperation op;
    op.copy_from("foo", ioctx, uv + 1, LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    ASSERT_EQ(-EOVERFLOW, ioctx.operate("foo.copy", &op));
  }
  {
    // pass old version
    ObjectWriteOperation op;
    op.copy_from("foo", ioctx, uv - 1, LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    ASSERT_EQ(-ERANGE, ioctx.operate("foo.copy", &op));
  }
  {
    ObjectWriteOperation op;
    op.copy_from("foo", ioctx, uv, LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    ASSERT_EQ(0, ioctx.operate("foo.copy", &op));

    bufferlist bl2, x2;
    ASSERT_EQ((int)bl.length(), ioctx.read("foo.copy", bl2, 10000, 0));
    ASSERT_TRUE(bl.contents_equal(bl2));
    ASSERT_EQ((int)x.length(), ioctx.getxattr("foo.copy", "myattr", x2));
    ASSERT_TRUE(x.contents_equal(x2));
  }

  // small object without a version
  {
    ObjectWriteOperation op;
    op.copy_from("foo", ioctx, 0, LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    ASSERT_EQ(0, ioctx.operate("foo.copy2", &op));

    bufferlist bl2, x2;
    ASSERT_EQ((int)bl.length(), ioctx.read("foo.copy2", bl2, 10000, 0));
    ASSERT_TRUE(bl.contents_equal(bl2));
    ASSERT_EQ((int)x.length(), ioctx.getxattr("foo.copy2", "myattr", x2));
    ASSERT_TRUE(x.contents_equal(x2));
  }

  // do a big object
  bl.append(buffer::create(big_copy_size()));
  bl.zero();
  bl.append("tail");
  blc = bl;
  xc = x;
  ASSERT_EQ(0, ioctx.write_full("big", blc));
  ASSERT_EQ(0, ioctx.setxattr("big", "myattr", xc));

  {
    ObjectWriteOperation op;
    op.copy_from("big", ioctx, ioctx.get_last_version(), LIBRADOS_OP_FLAG_FADVISE_DONTNEED);
    ASSERT_EQ(0, ioctx.operate("big.copy", &op));

    bufferlist bl2, x2;
    ASSERT_EQ((int)bl.length(), ioctx.read("big.copy", bl2, bl.length(), 0));
    ASSERT_TRUE(bl.contents_equal(bl2));
    ASSERT_EQ((int)x.length(), ioctx.getxattr("foo.copy", "myattr", x2));
    ASSERT_TRUE(x.contents_equal(x2));
  }

  {
    ObjectWriteOperation op;
    op.copy_from("big", ioctx, 0, LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL);
    ASSERT_EQ(0, ioctx.operate("big.copy2", &op));

    bufferlist bl2, x2;
    ASSERT_EQ((int)bl.length(), ioctx.read("big.copy2", bl2, bl.length(), 0));
    ASSERT_TRUE(bl.contents_equal(bl2));
    ASSERT_EQ((int)x.length(), ioctx.getxattr("foo.copy2", "myattr", x2));
    ASSERT_TRUE(x.contents_equal(x2));
  }
}

// A copy has the version of its source, which can be ahead of the PG of the
// copy. The version must not go back with the next write.
TEST_P(LibRadosMiscPP, VersionAfterCopyPP) {
  bufferlist bl;
  bl.append("hi there");
  for (int i = 0; i < 100; ++i) {
    ASSERT_EQ(0, ioctx.write("foo", bl, bl.length(), 0));
  }
  const uint64_t version = ioctx.get_last_version();

  // several, as one can be in the PG of the source
  for (int i = 0; i < 16; ++i) {
    const std::string oid = "foo.copy" + std::to_string(i);
    ObjectWriteOperation copy;
    copy.copy_from("foo", ioctx, version, 0);
    ASSERT_EQ(0, ioctx.operate(oid, &copy));
    ASSERT_EQ(0, ioctx.stat(oid, nullptr, nullptr));
    ASSERT_EQ(version, ioctx.get_last_version());

    ASSERT_EQ(0, ioctx.append(oid, bl, bl.length()));
    ASSERT_LT(version, ioctx.get_last_version());
    ObjectWriteOperation op;
    op.assert_version(version);
    op.write_full(bl);
    ASSERT_EQ(-ERANGE, ioctx.operate(oid, &op));
  }
}

// A change of the data after a copy_from in the same request. The source needs
// more than one chunk, so the OSD collects the copy in a temporary object. EC
// pools must refuse the change and leave the target as it is.
TEST_P(LibRadosMiscECPP, ChangeAfterLargeCopyFrom) {
  set_allow_ec_overwrites();
  bufferlist big, small;
  big.append(std::string(g_conf()->osd_copyfrom_max_chunk + 10000, 'a'));
  small.append("small");
  {
    // write_full() takes the data out of the list
    bufferlist data = big;
    ASSERT_EQ(0, ioctx.write_full("big", data));
    data = small;
    ASSERT_EQ(0, ioctx.write_full("target", data));
  }
  {
    ObjectWriteOperation op;
    op.copy_from("big", ioctx, 0, 0);
    op.write(100, small);
    const int r = ioctx.operate("target", &op);
    EXPECT_EQ(-EOPNOTSUPP, r);
    // If it was done, although it should not, it must at least be right.
    std::string changed = big.to_str();
    changed.replace(100, small.length(), small.to_str());
    EXPECT_TRUE(object_has_data(ioctx, "target",
                                r < 0 ? small.to_str() : changed));
  }
  {
    // the copy alone
    ObjectWriteOperation op;
    op.copy_from("big", ioctx, 0, 0);
    EXPECT_EQ(0, ioctx.operate("target", &op));
    EXPECT_TRUE(object_has_data(ioctx, "target", big.to_str()));
  }
}

class LibRadosTwoPoolsECPP : public RadosTestECPP
{
public:
  LibRadosTwoPoolsECPP() {};
  ~LibRadosTwoPoolsECPP() override {};
protected:
  static void SetUpTestCase() {
    SKIP_IF_CRIMSON();
    pool_name_default = get_temp_pool_name();
    pool_name_fast = get_temp_pool_name();
    src_pool_name = get_temp_pool_name();
    ASSERT_EQ("", connect_cluster_pp(s_cluster));
    ASSERT_EQ(0, s_cluster.pool_create(src_pool_name.c_str()));

    ASSERT_EQ("", create_ec_pool_pp(pool_name_default, s_cluster, false));
    ASSERT_EQ("", create_ec_pool_pp(pool_name_fast, s_cluster, true));

    librados::IoCtx ioctx;
    ASSERT_EQ(0, s_cluster.ioctx_create(src_pool_name.c_str(), ioctx));
    ioctx.application_enable("rados", true);
  }
  static void TearDownTestCase() {
    SKIP_IF_CRIMSON();
    for (const std::string& pool_name : {pool_name_default, pool_name_fast, src_pool_name}) {
      ASSERT_EQ(0, destroy_pool_pp(pool_name, s_cluster));
    }
    s_cluster.shutdown();
  }
  static std::string src_pool_name;

  void SetUp() override {
    SKIP_IF_CRIMSON();
    RadosTestECPP::SetUp();
    ASSERT_EQ(0, cluster.ioctx_create(src_pool_name.c_str(), src_ioctx));
    src_ioctx.set_namespace(nspace);
  }
  void TearDown() override {
    SKIP_IF_CRIMSON();
    // wait for maps to settle before next test
    cluster.wait_for_latest_osdmap();

    RadosTestECPP::TearDown();

    cleanup_default_namespace(src_ioctx);
    cleanup_namespace(src_ioctx, nspace);

    src_ioctx.close();
  }

  librados::IoCtx src_ioctx;
};
std::string LibRadosTwoPoolsECPP::src_pool_name;

//copy_from between ecpool and no-ecpool.
TEST_P(LibRadosTwoPoolsECPP, CopyFrom) {
  SKIP_IF_CRIMSON();
  bufferlist z;
  z.append_zero(4194304*2);
  bufferlist b;
  b.append("copyfrom");

  // Check if target pool supports omap
  bool target_supports_omap = false;
  ASSERT_EQ(0, ceph::test::get_pool_supports_omap(
    cluster, ioctx.get_pool_name(), &target_supports_omap));

  // create big object w/ omapheader
  {
    ASSERT_EQ(0, src_ioctx.write_full("foo", z));
    ASSERT_EQ(0, src_ioctx.omap_set_header("foo", b));
    version_t uv = src_ioctx.get_last_version();
    ObjectWriteOperation op;
    op.copy_from("foo", src_ioctx, uv, 0);
    int expected = target_supports_omap ? 0 : -EOPNOTSUPP;
    ASSERT_EQ(expected, ioctx.operate("foo.copy", &op));
  }

  // same with small object
  {
    ASSERT_EQ(0, src_ioctx.omap_set_header("bar", b));
    version_t uv = src_ioctx.get_last_version();
    ObjectWriteOperation op;
    op.copy_from("bar", src_ioctx, uv, 0);
    int expected = target_supports_omap ? 0 : -EOPNOTSUPP;
    ASSERT_EQ(expected, ioctx.operate("bar.copy", &op));
  }
}

TEST_P(LibRadosMiscPP, CopyScrubPP) {
  bufferlist bl, x;
  for (int i=0; i<100; ++i)
    x.append("barrrrrrrrrrrrrrrrrrrrrrrrrr");
  bl.append(buffer::create(big_copy_size()));
  bl.zero();
  bl.append("tail");
  bufferlist cbl;

  map<string, bufferlist> to_set;
  for (int i=0; i<1000; ++i)
    to_set[string("foo") + stringify(i)] = x;

  // small
  cbl = x;
  ASSERT_EQ(0, ioctx.write_full("small", cbl));
  ASSERT_EQ(0, ioctx.setxattr("small", "myattr", x));

  // big
  cbl = bl;
  ASSERT_EQ(0, ioctx.write_full("big", cbl));

  // without header
  cbl = bl;
  ASSERT_EQ(0, ioctx.write_full("big2", cbl));
  ASSERT_EQ(0, ioctx.setxattr("big2", "myattr", x));
  ASSERT_EQ(0, ioctx.setxattr("big2", "myattr2", x));
  ASSERT_EQ(0, ioctx.omap_set("big2", to_set));

  // with header
  cbl = bl;
  ASSERT_EQ(0, ioctx.write_full("big3", cbl));
  ASSERT_EQ(0, ioctx.omap_set_header("big3", x));
  ASSERT_EQ(0, ioctx.omap_set("big3", to_set));

  // deep scrub to ensure digests are in place
  {
    for (int i=0; i<10; ++i) {
      ostringstream ss;
      ss << "{\"prefix\": \"pg deep-scrub\", \"pgid\": \""
	 << ioctx.get_id() << "." << i
	 << "\"}";
      cluster.mon_command(ss.str(), {}, NULL, NULL);
    }

    // give it a few seconds to go.  this is sloppy but is usually enough time
    cout << "waiting for initial deep scrubs..." << std::endl;
    sleep(30);
    cout << "done waiting, doing copies" << std::endl;
  }

  {
    ObjectWriteOperation op;
    op.copy_from("small", ioctx, 0, 0);
    ASSERT_EQ(0, ioctx.operate("small.copy", &op));
  }

  {
    ObjectWriteOperation op;
    op.copy_from("big", ioctx, 0, 0);
    ASSERT_EQ(0, ioctx.operate("big.copy", &op));
  }

  {
    ObjectWriteOperation op;
    op.copy_from("big2", ioctx, 0, 0);
    ASSERT_EQ(0, ioctx.operate("big2.copy", &op));
  }

  {
    ObjectWriteOperation op;
    op.copy_from("big3", ioctx, 0, 0);
    ASSERT_EQ(0, ioctx.operate("big3.copy", &op));
  }

  // deep scrub to ensure digests are correct
  {
    for (int i=0; i<10; ++i) {
      ostringstream ss;
      ss << "{\"prefix\": \"pg deep-scrub\", \"pgid\": \""
	 << ioctx.get_id() << "." << i
	 << "\"}";
      cluster.mon_command(ss.str(), {}, NULL, NULL);
    }

    // give it a few seconds to go.  this is sloppy but is usually enough time
    cout << "waiting for final deep scrubs..." << std::endl;
    sleep(30);
    cout << "done waiting" << std::endl;
  }
}

TEST_P(LibRadosMiscPP, WriteSamePP) {
  bufferlist bl;
  char buf[128];
  bufferlist fl;
  char full[128 * 4];
  char *cmp;

  /* zero the full range before using writesame */
  memset(full, 0, sizeof(full));
  fl.append(full, sizeof(full));
  ASSERT_EQ(0, ioctx.write("ws", fl, fl.length(), 0));

  memset(buf, 0xcc, sizeof(buf));
  bl.clear();
  bl.append(buf, sizeof(buf));
  /* write the same buf four times */
  ASSERT_EQ(0, ioctx.writesame("ws", bl, sizeof(full), 0));

  /* read back the full buffer and confirm that it matches */
  fl.clear();
  fl.append(full, sizeof(full));
  ASSERT_EQ((int)fl.length(), ioctx.read("ws", fl, fl.length(), 0));

  for (cmp = fl.c_str(); cmp < fl.c_str() + fl.length(); cmp += sizeof(buf)) {
    ASSERT_EQ(0, memcmp(cmp, buf, sizeof(buf)));
  }

  /* write_len not a multiple of data_len should throw error */
  bl.clear();
  bl.append(buf, sizeof(buf));
  ASSERT_EQ(-EINVAL, ioctx.writesame("ws", bl, (sizeof(buf) * 4) - 1, 0));
  ASSERT_EQ(-EINVAL,
	    ioctx.writesame("ws", bl, bl.length() / 2, 0));
  /* write_len = data_len, i.e. same as write() */
  ASSERT_EQ(0, ioctx.writesame("ws", bl, sizeof(buf), 0));
  bl.clear();
  ASSERT_EQ(-EINVAL,
	    ioctx.writesame("ws", bl, sizeof(buf), 0));
}

template <typename T>
class LibRadosChecksum : public RadosTestPPNS {
public:
  typedef typename T::alg_t alg_t;
  typedef typename T::value_t value_t;
  typedef typename alg_t::init_value_t init_value_t;

  static const rados_checksum_type_t type = T::type;

  bufferlist content_bl;

  using RadosTestPPNS::SetUpTestCase;
  using RadosTestPPNS::TearDownTestCase;

  void SetUp() override {
    RadosTestPPNS::SetUp();

    std::string content(4096, '\0');
    for (size_t i = 0; i < content.length(); ++i) {
      content[i] = static_cast<char>(rand() % (126 - 33) + 33);
    }
    content_bl.append(content);
    ASSERT_EQ(0, ioctx.write("foo", content_bl, content_bl.length(), 0));
  }
};

template <rados_checksum_type_t _type, typename AlgT, typename ValueT>
class LibRadosChecksumParams {
public:
  typedef AlgT alg_t;
  typedef ValueT value_t;
  static const rados_checksum_type_t type = _type;
};

typedef ::testing::Types<
    LibRadosChecksumParams<LIBRADOS_CHECKSUM_TYPE_XXHASH32,
			   Checksummer::xxhash32, ceph_le32>,
    LibRadosChecksumParams<LIBRADOS_CHECKSUM_TYPE_XXHASH64,
			   Checksummer::xxhash64, ceph_le64>,
    LibRadosChecksumParams<LIBRADOS_CHECKSUM_TYPE_CRC32C,
			   Checksummer::crc32c, ceph_le32>
  > LibRadosChecksumTypes;

TYPED_TEST_SUITE(LibRadosChecksum, LibRadosChecksumTypes);

TYPED_TEST(LibRadosChecksum, Subset) {
  uint32_t chunk_size = 1024;
  uint32_t csum_count = this->content_bl.length() / chunk_size;

  typename TestFixture::init_value_t init_value = -1;
  bufferlist init_value_bl;
  encode(init_value, init_value_bl);

  std::vector<bufferlist> checksum_bls(csum_count);
  std::vector<int> checksum_rvals(csum_count);

  // individual checksum ops for each chunk
  ObjectReadOperation op;
  for (uint32_t i = 0; i < csum_count; ++i) {
    op.checksum(TestFixture::type, init_value_bl, i * chunk_size, chunk_size,
		0, &checksum_bls[i], &checksum_rvals[i]);
  }
  ASSERT_EQ(0, this->ioctx.operate("foo", &op, NULL));

  for (uint32_t i = 0; i < csum_count; ++i) {
    ASSERT_EQ(0, checksum_rvals[i]);

    auto bl_it = checksum_bls[i].cbegin();
    uint32_t count;
    decode(count, bl_it);
    ASSERT_EQ(1U, count);

    typename TestFixture::value_t value;
    decode(value, bl_it);

    bufferlist content_sub_bl;
    content_sub_bl.substr_of(this->content_bl, i * chunk_size, chunk_size);

    typename TestFixture::value_t expected_value;
    bufferptr expected_value_bp = buffer::create_static(
      sizeof(expected_value), reinterpret_cast<char*>(&expected_value));
    Checksummer::template calculate<typename TestFixture::alg_t>(
      init_value, chunk_size, 0, chunk_size, content_sub_bl,
      &expected_value_bp);
    ASSERT_EQ(expected_value, value);
  }
}

TYPED_TEST(LibRadosChecksum, Chunked) {
  uint32_t chunk_size = 1024;
  uint32_t csum_count = this->content_bl.length() / chunk_size;

  typename TestFixture::init_value_t init_value = -1;
  bufferlist init_value_bl;
  encode(init_value, init_value_bl);

  bufferlist checksum_bl;
  int checksum_rval;

  // single op with chunked checksum results
  ObjectReadOperation op;
  op.checksum(TestFixture::type, init_value_bl, 0, this->content_bl.length(),
	      chunk_size, &checksum_bl, &checksum_rval);
  ASSERT_EQ(0, this->ioctx.operate("foo", &op, NULL));
  ASSERT_EQ(0, checksum_rval);

  auto bl_it = checksum_bl.cbegin();
  uint32_t count;
  decode(count, bl_it);
  ASSERT_EQ(csum_count, count);

  std::vector<typename TestFixture::value_t> expected_values(csum_count);
  bufferptr expected_values_bp = buffer::create_static(
    csum_count * sizeof(typename TestFixture::value_t),
    reinterpret_cast<char*>(&expected_values[0]));

  Checksummer::template calculate<typename TestFixture::alg_t>(
    init_value, chunk_size, 0, this->content_bl.length(), this->content_bl,
    &expected_values_bp);

  for (uint32_t i = 0; i < csum_count; ++i) {
    typename TestFixture::value_t value;
    decode(value, bl_it);
    ASSERT_EQ(expected_values[i], value);
  }
}

// Of a range that passes the end of the object, the part in the object counts.
TYPED_TEST(LibRadosChecksum, PastEnd) {
  typename TestFixture::init_value_t init_value = -1;
  bufferlist init_value_bl;
  encode(init_value, init_value_bl);
  const uint64_t size = this->content_bl.length();

  auto checksum = [&](uint64_t off, uint64_t len, uint32_t chunk_size,
		      bufferlist *out) {
    ObjectReadOperation op;
    op.checksum(TestFixture::type, init_value_bl, off, len, chunk_size, out,
		nullptr);
    return this->ioctx.operate("foo", &op, nullptr);
  };

  // one checksum, and one for each chunk
  for (uint32_t chunk_size : {0, 1024}) {
    bufferlist expected, got;
    ASSERT_EQ(0, checksum(1024, size - 1024, chunk_size, &expected));
    EXPECT_EQ(0, checksum(1024, 2 * size, chunk_size, &got));
    EXPECT_TRUE(expected.contents_equal(got)) << "chunk size " << chunk_size;
  }
  // the part in the object is no multiple of the chunk size
  bufferlist unaligned;
  EXPECT_EQ(-EINVAL, checksum(0, 6000, 3000, &unaligned));
  // nothing of the range is in the object
  bufferlist none;
  EXPECT_EQ(0, checksum(size, 1024, 1024, &none));
  EXPECT_EQ(0u, none.length());
}

TEST_P(LibRadosMiscPP, CmpExtPP) {
  bufferlist cmp_bl, bad_cmp_bl, write_bl;
  char stored_str[] = "1234567891";
  char mismatch_str[] = "1234577777";

  write_bl.append(stored_str);
  ioctx.write("cmpextpp", write_bl, write_bl.length(), 0);
  cmp_bl.append(stored_str);
  ASSERT_EQ(0, ioctx.cmpext("cmpextpp", 0, cmp_bl));

  bad_cmp_bl.append(mismatch_str);
  ASSERT_EQ(-MAX_ERRNO - 5, ioctx.cmpext("cmpextpp", 0, bad_cmp_bl));
}

TEST_P(LibRadosMiscPP, Applications) {
  // Applications are pool-level, not namespace-level, so they persist across
  // parameterized test runs. Skip this test for split_ops to avoid conflicts.
  if (split_ops) {
    GTEST_SKIP() << "Applications test not relevant for split_ops";
  }

  bufferlist outbl;
  string outs;
  ASSERT_EQ(0, cluster.mon_command("{\"prefix\": \"osd dump\"}",
				   {}, &outbl, &outs));
  ASSERT_LT(0u, outbl.length());
  ASSERT_LE(0u, outs.length());
  if (!std::regex_search(outbl.to_str(),
			 std::regex("require_osd_release [l-z]"))) {
    std::cout << "SKIPPING";
    return;
  }

  std::set<std::string> expected_apps = {"rados"};
  std::set<std::string> apps;
  ASSERT_EQ(0, ioctx.application_list(&apps));
  ASSERT_EQ(expected_apps, apps);

  ASSERT_EQ(0, ioctx.application_enable("app1", true));
  ASSERT_EQ(-EPERM, ioctx.application_enable("app2", false));
  ASSERT_EQ(0, ioctx.application_enable("app2", true));

  expected_apps = {"app1", "app2", "rados"};
  ASSERT_EQ(0, ioctx.application_list(&apps));
  ASSERT_EQ(expected_apps, apps);

  std::map<std::string, std::string> expected_meta;
  std::map<std::string, std::string> meta;
  ASSERT_EQ(-ENOENT, ioctx.application_metadata_list("dne", &meta));
  ASSERT_EQ(0, ioctx.application_metadata_list("app1", &meta));
  ASSERT_EQ(expected_meta, meta);

  ASSERT_EQ(-ENOENT, ioctx.application_metadata_set("dne", "key1", "value1"));
  ASSERT_EQ(0, ioctx.application_metadata_set("app1", "key1", "value1"));
  ASSERT_EQ(0, ioctx.application_metadata_set("app1", "key2", "value2"));

  expected_meta = {{"key1", "value1"}, {"key2", "value2"}};
  ASSERT_EQ(0, ioctx.application_metadata_list("app1", &meta));
  ASSERT_EQ(expected_meta, meta);

  ASSERT_EQ(0, ioctx.application_metadata_remove("app1", "key1"));

  expected_meta = {{"key2", "value2"}};
  ASSERT_EQ(0, ioctx.application_metadata_list("app1", &meta));
  ASSERT_EQ(expected_meta, meta);
}

// An object that is created again must not have the xattrs of the
// removed object.
static void check_xattrs_after_recreate(IoCtx& ioctx)
{
  const std::string oid = "xattr_recreate";
  bufferlist data, v1, got;
  data.append("ceph");
  v1.append("value1");

  ObjectWriteOperation create;
  create.write_full(data);
  create.setxattr("key", v1);
  ASSERT_EQ(0, ioctx.operate(oid, &create));
  ASSERT_EQ((int)v1.length(), ioctx.getxattr(oid, "key", got));

  ASSERT_EQ(0, ioctx.remove(oid));
  got.clear();
  ASSERT_EQ(-ENOENT, ioctx.getxattr(oid, "key", got));

  ASSERT_EQ(0, ioctx.write_full(oid, data));
  got.clear();
  ASSERT_EQ(-ENODATA, ioctx.getxattr(oid, "key", got));
  std::map<std::string, bufferlist> attrs;
  ASSERT_EQ(0, ioctx.getxattrs(oid, attrs));
  ASSERT_TRUE(attrs.empty());
}

TEST_P(LibRadosMiscPP, XattrsAfterRecreate) {
  check_xattrs_after_recreate(ioctx);
}

TEST_P(LibRadosMiscECPP, XattrsAfterRecreate) {
  check_xattrs_after_recreate(ioctx);
}

// Read one integer value of a pool, such as "size", from the monitor.
static int pool_get_int(Rados& cluster, const std::string& pool_name,
                        const std::string& var, int* val)
{
  bufferlist outbl;
  int r = cluster.mon_command(
    "{\"prefix\": \"osd pool get\", \"pool\": \"" + pool_name +
    "\", \"var\": \"" + var + "\", \"format\": \"json\"}",
    {}, &outbl, nullptr);
  if (r < 0) {
    return r;
  }
  std::smatch m;
  const std::string out = outbl.to_str();
  if (!std::regex_search(out, m, std::regex("\"" + var + "\":([0-9]+)"))) {
    return -EINVAL;
  }
  *val = std::stoi(m[1]);
  return 0;
}

// Change min_size and set it back. Each change starts a new interval for
// the PGs of this pool, so their primaries drop all obcs and load them
// again from the store on the next op.
static void force_new_interval(Rados& cluster, const std::string& pool_name)
{
  int size, min_size;
  ASSERT_EQ(0, pool_get_int(cluster, pool_name, "size", &size));
  ASSERT_EQ(0, pool_get_int(cluster, pool_name, "min_size", &min_size));
  if (size < 2) {
    GTEST_SKIP() << "min_size of a pool with size " << size
                 << " cannot change";
  }
  const int other = min_size < size ? min_size + 1 : min_size - 1;
  for (int v : {other, min_size}) {
    ASSERT_EQ(0, cluster.mon_command(
      "{\"prefix\": \"osd pool set\", \"pool\": \"" + pool_name +
      "\", \"var\": \"min_size\", \"val\": \"" + std::to_string(v) +
      "\"}", {}, nullptr, nullptr));
  }
  // ops sent from now on wait until the OSDs have the new map
  ASSERT_EQ(0, cluster.wait_for_latest_osdmap());
}

static void expect_omap_header(IoCtx& ioctx, const std::string& oid,
                               const std::string& expected)
{
  bufferlist got;
  ASSERT_EQ(0, ioctx.omap_get_header(oid, &got));
  ASSERT_EQ(expected, got.to_str());
}

static bufferlist bl_of(const std::string& s)
{
  bufferlist bl;
  bl.append(s);
  return bl;
}

// librados has no function to read in a write operation, but a class method
// can do the same.
class ReadingWriteOperation : public ObjectWriteOperation {
public:
  void read(uint64_t off, uint64_t len, bufferlist* data, int* rval) {
    impl->o.read(off, len, data, rval, nullptr);
  }
  void sparse_read(uint64_t off, uint64_t len,
                   std::map<uint64_t, uint64_t>* extents, bufferlist* data,
                   int* rval) {
    impl->o.sparse_read(off, len, extents, data, rval);
  }
};

// EC pools read asynchronously, and the classic OSD executes the request again
// when the read is done. It must still change and log the object only once.
TEST_P(LibRadosMiscECPP, ReadAndChange) {
  const std::string oid = "read_and_change";
  // small, as a write request returns little data
  const std::string data(32, 'a');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full(oid, bl));
  for (bool read_first : {true, false}) {
    SCOPED_TRACE(read_first);
    bufferlist in, out, read_bl, attr;
    int exec_rval = 0, read_rval = -1;
    ReadingWriteOperation op;
    if (read_first) {
      op.read(0, data.length(), &read_bl, &read_rval);
    }
    op.exec(cls::hello::method::write_return_data, in, &out, &exec_rval);
    if (!read_first) {
      op.read(0, data.length(), &read_bl, &read_rval);
    }
    ASSERT_LE(0, ioctx.operate(oid, &op, librados::OPERATION_RETURNVEC));
    EXPECT_EQ(42, exec_rval);
    EXPECT_EQ("you might see this", out.to_str());
    EXPECT_EQ(0, read_rval);
    EXPECT_EQ(data, read_bl.to_str());
    ASSERT_EQ(3, ioctx.getxattr(oid, "foo", attr));
    EXPECT_EQ("bar", attr.to_str());
    ASSERT_EQ(0, ioctx.rmxattr(oid, "foo"));
  }

  ReadingWriteOperation op;
  bufferlist read_bl;
  int read_rval = 0;
  op.read(0, data.length(), &read_bl, &read_rval);
  op.write_full(bl_of("new"));
  ASSERT_EQ(0, ioctx.operate(oid, &op));
  EXPECT_TRUE(object_has_data(ioctx, oid, "new"));
}

// A request that changes something can return only little data. If it would
// return more, the object stays as it is, also for the requests that follow.
TEST_P(LibRadosMiscPP, LongReadInWriteWithReturnVec) {
  const std::string oid = "long_read_in_write";
  const std::string data(4000, 'a');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full(oid, bl));
  ReadingWriteOperation op;
  bufferlist read_bl;
  int rval = 0;
  op.read(0, data.length(), &read_bl, &rval);
  op.write_full(bl_of("new"));
  EXPECT_EQ(-EOVERFLOW,
	    ioctx.operate(oid, &op, librados::OPERATION_RETURNVEC));
  EXPECT_EQ(-EOVERFLOW, rval);
  EXPECT_EQ(0u, read_bl.length());
  EXPECT_TRUE(object_has_data(ioctx, oid, data));
}

// An omap header read must return the header after all the earlier
// requests: after writes, OMAP_CLEAR, DELETE and CREATE, a clone, a
// ROLLBACK, and after the primary loads the obc again from the store.
// Replicated pools only: crimson has no omap on EC pools. RMATTRS is not
// a librados op, so unittest-crimson-attr-cache-update covers it.
TEST_P(LibRadosMiscPP, OmapHeaderAfterWrites) {
  const std::string oid = "omap_header_after_writes";
  const bufferlist data = bl_of("ceph");

  {
    ObjectWriteOperation op;
    op.write_full(data);
    op.omap_set_header(bl_of("h1"));
    ASSERT_EQ(0, ioctx.operate(oid, &op));
  }
  expect_omap_header(ioctx, oid, "h1");

  ASSERT_EQ(0, ioctx.omap_set_header(oid, bl_of("h2")));
  expect_omap_header(ioctx, oid, "h2");

  ASSERT_EQ(0, ioctx.omap_clear(oid));
  expect_omap_header(ioctx, oid, "");

  // DELETE and CREATE in one request, as RGW does
  ASSERT_EQ(0, ioctx.omap_set_header(oid, bl_of("h3")));
  {
    ObjectWriteOperation op;
    op.remove();
    op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    op.create(false);
    op.write_full(data);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
  }
  expect_omap_header(ioctx, oid, "");
  {
    ObjectWriteOperation op;
    op.remove();
    op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    op.create(false);
    op.omap_set_header(bl_of("h4"));
    op.write_full(data);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
  }
  expect_omap_header(ioctx, oid, "h4");

  // the omap header is not an xattr
  std::map<std::string, bufferlist> attrs;
  ASSERT_EQ(0, ioctx.getxattrs(oid, attrs));
  ASSERT_TRUE(attrs.empty());

  // a write after a snapshot makes a clone with the header from before
  // the write
  uint64_t snap;
  ASSERT_EQ(0, ioctx.selfmanaged_snap_create(&snap));
  auto remove_snap = make_scope_guard([&] {
    std::vector<snap_t> no_snaps;
    ioctx.selfmanaged_snap_set_write_ctx(0, no_snaps);
    ioctx.snap_set_read(LIBRADOS_SNAP_HEAD);
    ioctx.selfmanaged_snap_remove(snap);
  });
  std::vector<snap_t> snaps{snap};
  ASSERT_EQ(0, ioctx.selfmanaged_snap_set_write_ctx(snap, snaps));
  ASSERT_EQ(0, ioctx.omap_set_header(oid, bl_of("h5")));
  expect_omap_header(ioctx, oid, "h5");
  ioctx.snap_set_read(snap);
  expect_omap_header(ioctx, oid, "h4");
  ioctx.snap_set_read(LIBRADOS_SNAP_HEAD);

  ASSERT_EQ(0, ioctx.selfmanaged_snap_rollback(oid, snap));
  expect_omap_header(ioctx, oid, "h4");

  // read after the obc is loaded again
  force_new_interval(cluster, pool_name);
  if (HasFatalFailure() || IsSkipped()) {
    return;
  }
  expect_omap_header(ioctx, oid, "h4");

  // write after the obc is loaded again
  ASSERT_EQ(0, ioctx.omap_set_header(oid, bl_of("h6")));
  expect_omap_header(ioctx, oid, "h6");
  force_new_interval(cluster, pool_name);
  if (HasFatalFailure()) {
    return;
  }
  expect_omap_header(ioctx, oid, "h6");
}

// The writes and truncates of CephFS have a truncate_seq, because a truncate
// by the MDS can get to the OSD before a write that a client sent earlier.
// librados has no functions for them.
class CephFSWriteOperation : public ObjectWriteOperation {
public:
  // cut off what is behind size, as the MDS does
  void trimtrunc(uint32_t truncate_seq, uint64_t size) {
    OSDOp& osd_op = impl->o.add_op(CEPH_OSD_OP_TRIMTRUNC);
    osd_op.op.extent.truncate_seq = truncate_seq;
    osd_op.op.extent.truncate_size = size;
  }
  void write_seq(uint64_t off, const std::string& data,
                 uint32_t truncate_seq, uint64_t truncate_size) {
    bufferlist bl;
    bl.append(data);
    impl->o.add_data(CEPH_OSD_OP_WRITE, off, data.length(), bl);
    OSDOp& osd_op = impl->o.ops.back();
    osd_op.op.extent.truncate_seq = truncate_seq;
    osd_op.op.extent.truncate_size = truncate_size;
  }
  void read(uint64_t off, uint64_t len, bufferlist* data, int* rval) {
    impl->o.read(off, len, data, rval, nullptr);
  }
};

static void expect_data(IoCtx& ioctx, const std::string& oid,
                        const std::string& expected)
{
  bufferlist got;
  ASSERT_EQ((int)expected.length(),
            ioctx.read(oid, got, expected.length() + 4096, 0));
  ASSERT_EQ(expected, got.to_str());
}

static void check_trimtrunc(IoCtx& ioctx)
{
  const std::string oid = "trimtrunc";
  std::string data(8192, 'x');
  {
    // a file can have holes
    CephFSWriteOperation op;
    op.trimtrunc(2, 5000);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
    ASSERT_EQ(-ENOENT, ioctx.stat(oid, nullptr, nullptr));
  }
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full(oid, bl));
  {
    CephFSWriteOperation op;
    op.trimtrunc(2, 5000);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
    data.resize(5000);
    ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, oid, data));
  }
  {
    // an older write: only the part before the end is written
    CephFSWriteOperation op;
    op.write_seq(4000, std::string(4000, 'y'), 1, 8192);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
    data.replace(4000, 1000, 1000, 'y');
    ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, oid, data));
  }
  {
    // The same behind a read. On an EC pool, a classic OSD executes the request
    // again when it has the data for the read.
    bufferlist got;
    int rval = 0;
    CephFSWriteOperation op;
    op.read(0, 100, &got, &rval);
    op.write_seq(4000, std::string(4000, 'z'), 1, 8192);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
    data.replace(4000, 1000, 1000, 'z');
    ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, oid, data));
  }
  {
    // an older truncate
    CephFSWriteOperation op;
    op.trimtrunc(1, 100);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
    ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, oid, data));
  }
  {
    // the object can be shorter than its part of the file
    CephFSWriteOperation op;
    op.trimtrunc(3, 6000);
    ASSERT_EQ(0, ioctx.operate(oid, &op));
    data.resize(6000, '\0');
    ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, oid, data));
  }
}

TEST_P(LibRadosMiscPP, TrimTrunc) {
  check_trimtrunc(ioctx);
}

TEST_P(LibRadosMiscECPP, TrimTrunc) {
  ASSERT_NO_FATAL_FAILURE(set_allow_ec_overwrites());
  check_trimtrunc(ioctx);
}

// The read gets the data from before the request, so the OSD must not check it
// against the digest of the new data.
static void check_read_behind_write_full(IoCtx& ioctx)
{
  if (!is_crimson_cluster()) {
    GTEST_SKIP() << "checks how crimson reads behind a write";
  }
  const std::string oid = "read_behind_write_full";
  // small, as a write request returns little data
  std::string data(32, 'a');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full(oid, bl));
  char c = 'a';
  for (size_t size : {32, 20, 32}) {
    for (bool sparse : {false, true}) {
      SCOPED_TRACE((sparse ? "sparse read, size " : "read, size ") +
                   std::to_string(size));
      const std::string old_data = data;
      data.assign(size, ++c);
      ReadingWriteOperation op;
      op.write_full(bl_of(data));
      bufferlist read_bl;
      std::map<uint64_t, uint64_t> extents;
      int rval = -1;
      if (sparse) {
        op.sparse_read(0, size, &extents, &read_bl, &rval);
      } else {
        op.read(0, size, &read_bl, &rval);
      }
      ASSERT_EQ(0, ioctx.operate(oid, &op, librados::OPERATION_RETURNVEC));
      EXPECT_EQ(0, rval);
      EXPECT_EQ(old_data.substr(0, size), read_bl.to_str());
      ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, oid, data));
    }
  }
}

TEST_P(LibRadosMiscPP, ReadBehindWriteFull) {
  check_read_behind_write_full(ioctx);
}

TEST_P(LibRadosMiscECPP, ReadBehindWriteFull) {
  check_read_behind_write_full(ioctx);
}

// What a read returns is treated like the output of a class method, see
// ExecWriteMethodReturnsPP: a request that has changed something returns it
// only with RETURNVEC, and then it must be small.
TEST_P(LibRadosMiscPP, ReadInWriteWithoutReturnVec) {
  const std::string oid = "read_in_write";
  bufferlist bl = bl_of(std::string(4000, 'a'));
  ASSERT_EQ(0, ioctx.write_full(oid, bl));
  ReadingWriteOperation op;
  bufferlist read_bl;
  int rval = 0;
  op.read(0, 4000, &read_bl, &rval);
  op.write_full(bl_of("new"));
  ASSERT_EQ(0, ioctx.operate(oid, &op));
  EXPECT_EQ(0u, read_bl.length());
  ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, oid, "new"));
}

static bufferlist tmap_set(const std::string& key, const std::string& val)
{
  bufferlist bl;
  encode((__u8)CEPH_OSD_TMAP_SET, bl);
  encode(key, bl);
  encode(bl_of(val), bl);
  return bl;
}

// A TMAPUP behind a write that makes the object empty begins with an empty map.
TEST_P(LibRadosMiscPP, TmapUpdateAfterEmptyWrite) {
  const std::string oid = "tmap_after_empty_write";
  ObjectWriteOperation first;
  first.tmap_update(tmap_set("old", "1"));
  ASSERT_EQ(0, ioctx.operate(oid, &first));

  ObjectWriteOperation second;
  second.write_full(bufferlist{});
  second.tmap_update(tmap_set("new", "2"));
  ASSERT_EQ(0, ioctx.operate(oid, &second));

  bufferlist bl;
  ASSERT_LT(0, ioctx.read(oid, bl, 4096, 0));
  auto p = bl.cbegin();
  bufferlist header;
  std::map<std::string, bufferlist> keys;
  decode(header, p);
  decode(keys, p);
  ASSERT_EQ(1u, keys.size());
  ASSERT_EQ(1u, keys.count("new"));
  ASSERT_EQ("2", keys["new"].to_str());
}

// WRITESAME has no truncate_seq, so it counts as older than any truncate that
// has one, as a write by librados does.
TEST_P(LibRadosMiscPP, WriteSameAfterTrimTrunc) {
  const std::string oid = "writesame_trimtrunc";
  std::string data(8192, 'x');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full(oid, bl));
  CephFSWriteOperation trunc;
  trunc.trimtrunc(2, 5000);
  ASSERT_EQ(0, ioctx.operate(oid, &trunc));
  data.resize(5000);

  ObjectWriteOperation behind_end;
  behind_end.writesame(8192, 4096, bl_of(std::string(512, 'y')));
  ASSERT_EQ(0, ioctx.operate(oid, &behind_end));
  ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, oid, data));

  ObjectWriteOperation across_end;
  across_end.writesame(4096, 4096, bl_of(std::string(512, 'y')));
  ASSERT_EQ(0, ioctx.operate(oid, &across_end));
  data.replace(4096, 5000 - 4096, 5000 - 4096, 'y');
  ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, oid, data));
}

TEST_P(LibRadosMiscECPP, TrimTruncWithoutOverwrites) {
  bufferlist bl = bl_of(std::string(alignment, 'x'));
  ASSERT_EQ(0, write_full_copy(ioctx, "foo", bl));
  {
    CephFSWriteOperation op;
    op.trimtrunc(2, 0);
    ASSERT_EQ(-EOPNOTSUPP, ioctx.operate("foo", &op));
  }
  ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, "foo", bl.to_str()));

  // An OSD that does not know the op says the same. So check that the pool was
  // the reason.
  ASSERT_NO_FATAL_FAILURE(set_allow_ec_overwrites());
  {
    CephFSWriteOperation op;
    op.trimtrunc(2, 0);
    ASSERT_EQ(0, ioctx.operate("foo", &op));
  }
  ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, "foo", ""));
}

// A truncate to the size that the object has changes only its truncate_seq.
// Check that it is stored: the new interval drops what the OSD has in memory.
static void check_trimtrunc_same_size(Rados& cluster, IoCtx& ioctx,
                                      const std::string& pool_name)
{
  const std::string oid = "trimtrunc_same_size";
  const std::string data(5000, 'x');
  bufferlist bl = bl_of(data);
  ASSERT_EQ(0, ioctx.write_full(oid, bl));
  {
    CephFSWriteOperation op;
    op.trimtrunc(2, data.length());
    ASSERT_EQ(0, ioctx.operate(oid, &op));
  }
  force_new_interval(cluster, pool_name);
  if (::testing::Test::HasFatalFailure() || ::testing::Test::IsSkipped()) {
    return;
  }
  CephFSWriteOperation old_write;
  old_write.write_seq(data.length(), "old", 1, 8192);
  ASSERT_EQ(0, ioctx.operate(oid, &old_write));
  ASSERT_NO_FATAL_FAILURE(expect_data(ioctx, oid, data));
}

TEST_P(LibRadosMiscPP, TrimTruncSameSize) {
  check_trimtrunc_same_size(cluster, ioctx, pool_name);
}

TEST_P(LibRadosMiscECPP, TrimTruncSameSize) {
  ASSERT_NO_FATAL_FAILURE(set_allow_ec_overwrites());
  check_trimtrunc_same_size(cluster, ioctx, pool_name);
}

TEST_P(LibRadosMiscECPP, CompareExtentRange) {
  bufferlist bl1;
  bl1.append("ceph");
  ObjectWriteOperation write;
  write.write(0, bl1);
  ASSERT_EQ(0, ioctx.operate("foo", &write));

  bufferlist bl2;
  bl2.append("ph");
  bl2.append(std::string(2, '\0'));
  ObjectReadOperation read1;
  read1.cmpext(2, bl2, nullptr);
  ASSERT_EQ(0, ioctx.operate("foo", &read1, nullptr));

  bufferlist bl3;
  bl3.append(std::string(4, '\0'));
  ObjectReadOperation read2;
  read2.cmpext(2097152, bl3, nullptr);
  ASSERT_EQ(0, ioctx.operate("foo", &read2, nullptr));
}

// An op that the OSD cannot execute gets an error, and not no answer at all.
TEST_P(LibRadosMiscECPP, MapExtNotSupported) {
  bufferlist bl;
  bl.append("ceph");
  ASSERT_EQ(0, write_full_copy(ioctx, "foo", bl));
  std::map<uint64_t, uint64_t> extents;
  ASSERT_EQ(-EOPNOTSUPP, ioctx.mapext("foo", 0, bl.length(), extents));
}

TEST_P(LibRadosMiscPP, WriteSameLengthNotMultiple) {
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation op;
  op.writesame(0, 6, bl);
  ASSERT_EQ(-EINVAL, ioctx.operate("foo", &op));
  ASSERT_EQ(-ENOENT, ioctx.stat("foo", nullptr, nullptr));
}

// The same for an op on a PG. The crimson OSD has no hit sets.
TEST_P(LibRadosMiscPP, HitSetListWithoutHitSets) {
  std::list<std::pair<time_t, time_t>> ls;
  AioCompletion *c = cluster.aio_create_completion();
  ASSERT_EQ(0, ioctx.hit_set_list(123, c, &ls));
  c->wait_for_complete();
  EXPECT_EQ(is_crimson_cluster() ? -EOPNOTSUPP : 0, c->get_return_value());
  EXPECT_TRUE(ls.empty());
  c->release();
}

TEST_P(LibRadosMiscPP, OmapRemoveFromMissingObject) {
  ObjectWriteOperation rm_keys;
  rm_keys.omap_rm_keys({"key"});
  EXPECT_EQ(-ENOENT, ioctx.operate("foo", &rm_keys));
  ObjectWriteOperation rm_range;
  rm_range.omap_rm_range("a", "z");
  EXPECT_EQ(-ENOENT, ioctx.operate("foo", &rm_range));
  EXPECT_EQ(-ENOENT, ioctx.stat("foo", nullptr, nullptr));
}

TEST_P(LibRadosMiscPP, MinCompatOSD) {
  int8_t require_osd_release;
  ASSERT_EQ(0, cluster.get_min_compatible_osd(&require_osd_release));
  ASSERT_LE(-1, require_osd_release);
  ASSERT_GT(CEPH_RELEASE_MAX, require_osd_release);
}

TEST_P(LibRadosMiscPP, MinCompatClient) {
  int8_t min_compat_client;
  int8_t require_min_compat_client;
  ASSERT_EQ(0, cluster.get_min_compatible_client(&min_compat_client,
                                                 &require_min_compat_client));
  ASSERT_LE(-1, min_compat_client);
  ASSERT_GT(CEPH_RELEASE_MAX, min_compat_client);

  ASSERT_LE(-1, require_min_compat_client);
  ASSERT_GT(CEPH_RELEASE_MAX, require_min_compat_client);
}

TEST_P(LibRadosMiscPP, Conf) {
  const char* const option = "bluestore_throttle_bytes";
  size_t new_size = 1 << 20;
  std::string original;
  ASSERT_EQ(0, cluster.conf_get(option, original));
  auto restore_setting = make_scope_guard([&] {
    cluster.conf_set(option, original.c_str());
  });
  std::string expected = std::to_string(new_size);
  ASSERT_EQ(0, cluster.conf_set(option, expected.c_str()));
  std::string actual;
  ASSERT_EQ(0, cluster.conf_get(option, actual));
  ASSERT_EQ(expected, actual);
}

TEST_P(LibRadosMiscPP, NoVer) {
  bufferlist bl;
  bl.append("ceph");
  ObjectWriteOperation write, write2;
  ObjectReadOperation read, read2;

  write.write_full(bl);
  ASSERT_EQ(0, ioctx.operate("foo", &write));
  uint64_t version = ioctx.get_last_version();

  ioctx.set_no_version_on_read(true);
  bl.append("moreceph");
  write2.write_full(bl);
  ASSERT_EQ(0, ioctx.operate("foo", &write2));

  // Write versioning should still work.
  ASSERT_EQ(++version, ioctx.get_last_version());

  // Asserting the version should still work.
  read.assert_version(version);
  read.read(0, bl.length(), NULL, NULL);
  ASSERT_EQ(0, ioctx.operate("foo", &read, &bl));

  // However, version read should be invalid.
  ASSERT_EQ(std::numeric_limits<version_t>::max(), ioctx.get_last_version());

  // Re-enable versioning and check we can re-establish the version on a read.
  ioctx.set_no_version_on_read(false);
  read2.read(0, bl.length(), NULL, NULL);
  ASSERT_EQ(0, ioctx.operate("foo", &read2, &bl));
  ASSERT_EQ(0, memcmp(bl.c_str(), "ceph", 4));

  // last version should now have been corrected.
  ASSERT_EQ(version, ioctx.get_last_version());
}

INSTANTIATE_TEST_SUITE_P_REPLICA(LibRadosMiscPP);
INSTANTIATE_TEST_SUITE_P_EC(LibRadosTwoPoolsECPP);
INSTANTIATE_TEST_SUITE_P_EC(LibRadosMiscECPP);
