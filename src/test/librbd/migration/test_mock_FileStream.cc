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
    clear_file_source_prefix();
    librbd::migration::allow_local_file_source(true);
    file_name = fs::temp_directory_path() / "TestMockMigrationFileStream";
    file_name += stringify(getpid());
    json_object["file_path"] = file_name;
  }

  void TearDown() override {
    clear_file_source_prefix();
    librbd::migration::allow_local_file_source(false);
    fs::remove(file_name);
    TestMockFixture::TearDown();
  }

  void clear_file_source_prefix() {
    ASSERT_EQ(0, m_image_ctx->cct->_conf.set_val(
        "rbd_migration_file_source_prefix", ""));
    ASSERT_EQ(0, m_image_ctx->config.set_val(
        "rbd_migration_file_source_prefix", ""));
  }

  std::string file_name;
  json_spirit::mObject json_object;
};

TEST_F(TestMockMigrationFileStream, OpenClose) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));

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

TEST_F(TestMockMigrationFileStream, OpenDeniedWithoutOptIn) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  librbd::migration::allow_local_file_source(false);

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-EPERM, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, DNE) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  MockFileStream mock_file_stream(&mock_image_ctx, json_object);

  C_SaferCond ctx1;
  mock_file_stream.open(&ctx1);
  ASSERT_EQ(-ENOENT, ctx1.wait());

  C_SaferCond ctx2;
  mock_file_stream.close(&ctx2);
  ASSERT_EQ(0, ctx2.wait());
}

TEST_F(TestMockMigrationFileStream, SeekError) {
  MockTestImageCtx mock_image_ctx(*m_image_ctx);

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));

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

TEST_F(TestMockMigrationFileStream, OpenAllowedUnderPrefix) {
  auto dir = fs::temp_directory_path() /
             ("rbd-prefix-" + stringify(getpid()));
  struct Cleanup {
    fs::path path;
    ~Cleanup() {
      std::error_code ec;
      fs::remove_all(path, ec);
    }
  } cleanup{dir};
  ASSERT_TRUE(fs::create_directory(dir));
  auto allowed = dir / "image.raw";
  bufferlist bl;
  bl.append(std::string("raw"));
  ASSERT_EQ(0, bl.write_file(allowed.c_str()));

  librbd::migration::allow_local_file_source(false);
  ASSERT_EQ(0, m_image_ctx->cct->_conf.set_val(
      "rbd_migration_file_source_prefix", dir.string()));
  json_object["file_path"] = allowed.string();

  MockTestImageCtx mock_image_ctx(*m_image_ctx);
  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(0, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenDeniedOutsidePrefix) {
  auto dir = fs::temp_directory_path() /
             ("rbd-prefix-out-" + stringify(getpid()));
  struct Cleanup {
    fs::path path;
    ~Cleanup() {
      std::error_code ec;
      fs::remove_all(path, ec);
    }
  } cleanup{dir};
  ASSERT_TRUE(fs::create_directory(dir));

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  librbd::migration::allow_local_file_source(false);
  ASSERT_EQ(0, m_image_ctx->cct->_conf.set_val(
      "rbd_migration_file_source_prefix", dir.string()));

  MockTestImageCtx mock_image_ctx(*m_image_ctx);
  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-EPERM, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenDeniedSymlinkOutsidePrefix) {
  auto dir = fs::temp_directory_path() /
             ("rbd-prefix-link-" + stringify(getpid()));
  struct Cleanup {
    fs::path path;
    ~Cleanup() {
      std::error_code ec;
      fs::remove_all(path, ec);
    }
  } cleanup{dir};
  ASSERT_TRUE(fs::create_directory(dir));

  bufferlist bl;
  bl.append(std::string("secret"));
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  auto link = dir / "link.raw";
  fs::create_symlink(file_name, link);

  librbd::migration::allow_local_file_source(false);
  ASSERT_EQ(0, m_image_ctx->cct->_conf.set_val(
      "rbd_migration_file_source_prefix", dir.string()));
  json_object["file_path"] = link.string();

  MockTestImageCtx mock_image_ctx(*m_image_ctx);
  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-EPERM, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenDeniedDotDotOutsidePrefix) {
  auto dir = fs::temp_directory_path() /
             ("rbd-prefix-dotdot-" + stringify(getpid()));
  struct Cleanup {
    fs::path path;
    ~Cleanup() {
      std::error_code ec;
      fs::remove_all(path, ec);
    }
  } cleanup{dir};
  ASSERT_TRUE(fs::create_directory(dir));

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  librbd::migration::allow_local_file_source(false);
  ASSERT_EQ(0, m_image_ctx->cct->_conf.set_val(
      "rbd_migration_file_source_prefix", dir.string()));
  json_object["file_path"] = (dir / ".." / fs::path(file_name).filename()).string();

  MockTestImageCtx mock_image_ctx(*m_image_ctx);
  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-EPERM, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenDeniedWhenOnlyImageConfigSetsPrefix) {
  auto dir = fs::temp_directory_path() /
             ("rbd-prefix-meta-" + stringify(getpid()));
  struct Cleanup {
    fs::path path;
    ~Cleanup() {
      std::error_code ec;
      fs::remove_all(path, ec);
    }
  } cleanup{dir};
  ASSERT_TRUE(fs::create_directory(dir));
  auto allowed = dir / "image.raw";
  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(allowed.c_str()));

  librbd::migration::allow_local_file_source(false);
  ASSERT_EQ(0, m_image_ctx->config.set_val(
      "rbd_migration_file_source_prefix", dir.string()));
  json_object["file_path"] = allowed.string();

  MockTestImageCtx mock_image_ctx(*m_image_ctx);
  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-EPERM, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenAllowedByOptInOutsidePrefix) {
  auto dir = fs::temp_directory_path() /
             ("rbd-prefix-cli-" + stringify(getpid()));
  struct Cleanup {
    fs::path path;
    ~Cleanup() {
      std::error_code ec;
      fs::remove_all(path, ec);
    }
  } cleanup{dir};
  ASSERT_TRUE(fs::create_directory(dir));

  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  ASSERT_TRUE(librbd::migration::local_file_source_allowed());
  ASSERT_EQ(0, m_image_ctx->cct->_conf.set_val(
      "rbd_migration_file_source_prefix", dir.string()));

  MockTestImageCtx mock_image_ctx(*m_image_ctx);
  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(0, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenDeniedMissingPathOutsidePrefix) {
  auto dir = fs::temp_directory_path() /
             ("rbd-prefix-miss-" + stringify(getpid()));
  struct Cleanup {
    fs::path path;
    ~Cleanup() {
      std::error_code ec;
      fs::remove_all(path, ec);
    }
  } cleanup{dir};
  ASSERT_TRUE(fs::create_directory(dir));

  librbd::migration::allow_local_file_source(false);
  ASSERT_EQ(0, m_image_ctx->cct->_conf.set_val(
      "rbd_migration_file_source_prefix", dir.string()));
  json_object["file_path"] = "/no/such/rbd-migration-outside";

  MockTestImageCtx mock_image_ctx(*m_image_ctx);
  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-EPERM, ctx.wait());
}

TEST_F(TestMockMigrationFileStream, OpenDeniedRootPrefix) {
  bufferlist bl;
  ASSERT_EQ(0, bl.write_file(file_name.c_str()));
  librbd::migration::allow_local_file_source(false);
  ASSERT_EQ(0, m_image_ctx->cct->_conf.set_val(
      "rbd_migration_file_source_prefix", "/"));

  MockTestImageCtx mock_image_ctx(*m_image_ctx);
  MockFileStream mock_file_stream(&mock_image_ctx, json_object);
  C_SaferCond ctx;
  mock_file_stream.open(&ctx);
  ASSERT_EQ(-EPERM, ctx.wait());
}

} // namespace migration
} // namespace librbd
