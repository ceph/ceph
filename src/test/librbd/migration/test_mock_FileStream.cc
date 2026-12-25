// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/librbd/test_mock_fixture.h"
#include "test/librbd/test_support.h"
#include "include/rbd_types.h"
#include "common/ceph_mutex.h"
#include "librbd/migration/FileStream.h"
#include "librbd/migration/LocalFileSource.h"
#include "gtest/gtest.h"
#include "gmock/gmock.h"
#include "json_spirit/json_spirit.h"
#include <filesystem>
#include <system_error>

namespace fs = std::filesystem;

namespace librbd {
namespace {

struct MockTestImageCtx : public MockImageCtx {
  MockTestImageCtx(ImageCtx &image_ctx) : MockImageCtx(image_ctx) {
  }
};

} // anonymous namespace
} // namespace librbd

#include "librbd/migration/FileStream.cc"

namespace librbd {
namespace migration {

using ::testing::Invoke;

class TestMockMigrationFileStream : public TestMockFixture {
public:
  typedef FileStream<MockTestImageCtx> MockFileStream;

  librbd::ImageCtx *m_image_ctx;

  void SetUp() override {
    TestMockFixture::SetUp();

    ASSERT_EQ(0, open_image(m_image_name, &m_image_ctx));
    file_name = fs::temp_directory_path() / "TestMockMigrationFileStream";
    file_name += stringify(getpid());
    json_object["file_path"] = file_name;
  }

  void TearDown() override {
    fs::remove(file_name);
    TestMockFixture::TearDown();
  }

  // Prepare records identity only when the stream type is "file".
  void stamp() {
    json_object["type"] = "file";
    json_spirit::mObject spec;
    spec["type"] = "raw";
    spec["stream"] = json_object;
    std::string encoded = json_spirit::write(spec);
    ASSERT_EQ(0, stamp_file_source_spec(&encoded));
    json_spirit::mValue root;
    ASSERT_TRUE(json_spirit::read(encoded, root));
    ASSERT_EQ(json_spirit::obj_type, root.type());
    json_object = root.get_obj().at("stream").get_obj();
    ASSERT_EQ(json_spirit::str_type, json_object.at("file_path").type());
    ASSERT_EQ(json_spirit::str_type, json_object.at("file_dev").type());
    ASSERT_EQ(json_spirit::str_type, json_object.at("file_ino").type());
    ASSERT_EQ(json_spirit::str_type, json_object.at("file_fsid").type());
  }

  std::string file_name;
  json_spirit::mObject json_object;
};

TEST_F(TestMockMigrationFileStream, OpenClose) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx1;
  mock_file_stream.open(&ctx1);
  ASSERT_EQ(0, ctx1.wait());

  C_SaferCond ctx2;
  mock_file_stream.close(&ctx2);
  ASSERT_EQ(0, ctx2.wait());
}

TEST_F(TestMockMigrationFileStream, GetSize) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist expect_bl;
  expect_bl.append(std::string(128, '1'));
  ASSERT_EQ(0, expect_bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx1;
  mock_file_stream.open(&ctx1);
  ASSERT_EQ(0, ctx1.wait());

  C_SaferCond ctx2;
  uint64_t size;
  mock_file_stream.get_size(&size, &ctx2);
  ASSERT_EQ(0, ctx2.wait());
  ASSERT_EQ(128, size);

  C_SaferCond ctx3;
  mock_file_stream.close(&ctx3);
  ASSERT_EQ(0, ctx3.wait());
}

TEST_F(TestMockMigrationFileStream, Read) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist expect_bl;
  expect_bl.append(std::string(128, '1'));
  ASSERT_EQ(0, expect_bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx1;
  mock_file_stream.open(&ctx1);
  ASSERT_EQ(0, ctx1.wait());

  C_SaferCond ctx2;
  bufferlist bl;
  mock_file_stream.read({{0, 128}}, &bl, &ctx2);
  ASSERT_EQ(0, ctx2.wait());
  ASSERT_EQ(expect_bl, bl);

  C_SaferCond ctx3;
  mock_file_stream.close(&ctx3);
  ASSERT_EQ(0, ctx3.wait());
}

TEST_F(TestMockMigrationFileStream, SeekRead) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist write_bl;
  write_bl.append(std::string(32, '1'));
  write_bl.append(std::string(64, '2'));
  write_bl.append(std::string(16, '3'));
  ASSERT_EQ(0, write_bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx1;
  mock_file_stream.open(&ctx1);
  ASSERT_EQ(0, ctx1.wait());

  C_SaferCond ctx2;
  bufferlist bl;
  mock_file_stream.read({{96, 16}, {32, 64}, {0, 32}}, &bl, &ctx2);
  ASSERT_EQ(0, ctx2.wait());

  bufferlist expect_bl;
  expect_bl.append(std::string(16, '3'));
  expect_bl.append(std::string(64, '2'));
  expect_bl.append(std::string(32, '1'));
  ASSERT_EQ(expect_bl, bl);

  C_SaferCond ctx3;
  mock_file_stream.close(&ctx3);
  ASSERT_EQ(0, ctx3.wait());
}

TEST_F(TestMockMigrationFileStream, OpenRejectedWithoutIdentity) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-EINVAL, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenRejectedWhenNothingRecorded) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx1;
  mock_file_stream.open(&ctx1);
  ASSERT_EQ(-EINVAL, ctx1.wait());

  C_SaferCond ctx2;
  mock_file_stream.close(&ctx2);
  ASSERT_EQ(0, ctx2.wait());
}

TEST_F(TestMockMigrationFileStream, OpenMissingAfterStamp) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());
  ASSERT_TRUE(fs::remove(file_name));

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-ENOENT, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenRejectedWhenInodeDiffers) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  bl.append(std::string("raw"));
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());
  json_object["file_ino"] = "0";

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-EPERM, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenAllowsDifferentDeviceSameFilesystem) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  bl.append(std::string("raw"));
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());
  auto dev = json_object["file_dev"].get_str();
  json_object["file_dev"] = dev == "0" ? "1" : "0";

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(0, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenRejectedWhenDeviceAndFilesystemDiffer) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  bl.append(std::string("raw"));
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());
  auto dev = json_object["file_dev"].get_str();
  auto fsid = json_object["file_fsid"].get_str();
  json_object["file_dev"] = dev == "0" ? "1" : "0";
  json_object["file_fsid"] = fsid == "0" ? "1" : "0";

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-EPERM, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, SeekError) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx1;
  mock_file_stream.open(&ctx1);
  ASSERT_EQ(0, ctx1.wait());

  C_SaferCond ctx2;
  mock_file_stream.read({{128, 128}}, &bl, &ctx2);
  ASSERT_EQ(-ERANGE, ctx2.wait());

  C_SaferCond ctx3;
  mock_file_stream.close(&ctx3);
  ASSERT_EQ(0, ctx3.wait());
}

TEST_F(TestMockMigrationFileStream, ShortReadError) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist expect_bl;
  expect_bl.append(std::string(128, '1'));
  ASSERT_EQ(0, expect_bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx1;
  mock_file_stream.open(&ctx1);
  ASSERT_EQ(0, ctx1.wait());

  C_SaferCond ctx2;
  bufferlist bl;
  mock_file_stream.read({{0, 256}}, &bl, &ctx2);
  ASSERT_EQ(-ERANGE, ctx2.wait());

  C_SaferCond ctx3;
  mock_file_stream.close(&ctx3);
  ASSERT_EQ(0, ctx3.wait());
}

TEST_F(TestMockMigrationFileStream, ListSparseExtents) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  ASSERT_NO_FATAL_FAILURE(stamp());

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx1;
  mock_file_stream.open(&ctx1);
  ASSERT_EQ(0, ctx1.wait());

  C_SaferCond ctx2;
  io::SparseExtents sparse_extents;
  mock_file_stream.list_sparse_extents({{0, 128}, {256, 64}}, &sparse_extents,
                                       &ctx2);
  ASSERT_EQ(0, ctx2.wait());

  io::SparseExtents expected_sparse_extents;
  expected_sparse_extents.insert(0, 128, {io::SPARSE_EXTENT_STATE_DATA, 128});
  expected_sparse_extents.insert(256, 64, {io::SPARSE_EXTENT_STATE_DATA, 64});
  ASSERT_EQ(expected_sparse_extents, sparse_extents);

  C_SaferCond ctx3;
  mock_file_stream.close(&ctx3);
  ASSERT_EQ(0, ctx3.wait());
}

} // namespace migration
} // namespace librbd
