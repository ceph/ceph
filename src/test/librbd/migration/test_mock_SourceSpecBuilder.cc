// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/librbd/test_mock_fixture.h"
#include "librbd/migration/LocalFileSource.h"
#include "librbd/migration/SourceSpecBuilder.h"
#include "librbd/migration/StreamInterface.h"
#include "gtest/gtest.h"
#include "json_spirit/json_spirit.h"
#include <filesystem>
#include <fstream>
#include <memory>
#include <unistd.h>

namespace librbd {
namespace migration {

class TestMockMigrationSourceSpecBuilder : public TestMockFixture {
public:
  librbd::ImageCtx *m_image_ctx = nullptr;

  void SetUp() override {
    TestMockFixture::SetUp();
    ASSERT_EQ(0, open_image(m_image_name, &m_image_ctx));
    clear_file_source_prefix();
    allow_local_file_source(false);
  }

  void TearDown() override {
    clear_file_source_prefix();
    allow_local_file_source(false);
    TestMockFixture::TearDown();
  }

  void clear_file_source_prefix() {
    ASSERT_EQ(0, m_image_ctx->cct->_conf.set_val(
        "rbd_migration_file_source_prefix", ""));
    ASSERT_EQ(0, m_image_ctx->config.set_val(
        "rbd_migration_file_source_prefix", ""));
  }

  static json_spirit::mObject file_spec() {
    json_spirit::mObject stream;
    stream["type"] = "file";
    stream["file_path"] = "/tmp/rbd-migration-file-source";
    json_spirit::mObject spec;
    spec["type"] = "raw";
    spec["stream"] = stream;
    return spec;
  }
};

TEST_F(TestMockMigrationSourceSpecBuilder, FileStreamDeniedByDefault) {
  ASSERT_FALSE(local_file_source_allowed());

  SourceSpecBuilder<ImageCtx> builder(m_image_ctx);
  std::shared_ptr<StreamInterface> stream;
  ASSERT_EQ(-EPERM, builder.build_stream(file_spec(), &stream));
  ASSERT_EQ(nullptr, stream);
}

TEST_F(TestMockMigrationSourceSpecBuilder, FileStreamAllowedAfterOptIn) {
  allow_local_file_source(true);
  ASSERT_TRUE(local_file_source_allowed());

  SourceSpecBuilder<ImageCtx> builder(m_image_ctx);
  std::shared_ptr<StreamInterface> stream;
  ASSERT_EQ(0, builder.build_stream(file_spec(), &stream));
  ASSERT_NE(nullptr, stream);
}

TEST_F(TestMockMigrationSourceSpecBuilder, HttpStreamUnaffected) {
  ASSERT_FALSE(local_file_source_allowed());

  json_spirit::mObject http_stream;
  http_stream["type"] = "http";
  http_stream["url"] = "http://example.invalid/image.raw";
  json_spirit::mObject spec;
  spec["type"] = "raw";
  spec["stream"] = http_stream;

  SourceSpecBuilder<ImageCtx> builder(m_image_ctx);
  std::shared_ptr<StreamInterface> stream;
  ASSERT_EQ(0, builder.build_stream(spec, &stream));
  ASSERT_NE(nullptr, stream);
}

TEST_F(TestMockMigrationSourceSpecBuilder, OptInApiTogglesFlag) {
  ASSERT_FALSE(local_file_source_allowed());
  librbd::RBD::allow_local_file_source(true);
  ASSERT_TRUE(local_file_source_allowed());
  librbd::RBD::allow_local_file_source(false);
  ASSERT_FALSE(local_file_source_allowed());
}

TEST_F(TestMockMigrationSourceSpecBuilder, FileStreamPermittedByProcessPrefix) {
  ASSERT_FALSE(local_file_source_allowed());
  ASSERT_EQ(0, m_image_ctx->cct->_conf.set_val(
      "rbd_migration_file_source_prefix", "/var/lib/rbd-import"));
  ASSERT_TRUE(file_source_permitted(m_image_ctx->cct));

  SourceSpecBuilder<ImageCtx> builder(m_image_ctx);
  std::shared_ptr<StreamInterface> stream;
  ASSERT_EQ(0, builder.build_stream(file_spec(), &stream));
  ASSERT_NE(nullptr, stream);
}

TEST_F(TestMockMigrationSourceSpecBuilder, ImageConfigPrefixDoesNotPermit) {
  ASSERT_FALSE(local_file_source_allowed());
  ASSERT_EQ(0, m_image_ctx->config.set_val(
      "rbd_migration_file_source_prefix", "/var/lib/rbd-import"));
  ASSERT_FALSE(file_source_permitted(m_image_ctx->cct));

  SourceSpecBuilder<ImageCtx> builder(m_image_ctx);
  std::shared_ptr<StreamInterface> stream;
  ASSERT_EQ(-EPERM, builder.build_stream(file_spec(), &stream));
  ASSERT_EQ(nullptr, stream);
}

TEST(MigrationFileSourceSpec, AbsolutizeRelativeFilePath) {
  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"file\",\"file_path\":\"image.raw\"}}";
  ASSERT_EQ(0, absolutize_file_source_spec(&spec));

  json_spirit::mValue root;
  ASSERT_TRUE(json_spirit::read(spec, root));
  auto path = root.get_obj()["stream"].get_obj()["file_path"].get_str();
  auto expected = (std::filesystem::current_path() / "image.raw").lexically_normal();
  ASSERT_EQ(expected.string(), path);
}

TEST(MigrationFileSourceSpec, AbsolutizeCollapsesDotDot) {
  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"file\","
      "\"file_path\":\"subdir/../image.raw\"}}";
  ASSERT_EQ(0, absolutize_file_source_spec(&spec));

  json_spirit::mValue root;
  ASSERT_TRUE(json_spirit::read(spec, root));
  auto path = root.get_obj()["stream"].get_obj()["file_path"].get_str();
  auto expected = (std::filesystem::current_path() / "image.raw").lexically_normal();
  ASSERT_EQ(expected.string(), path);
}

TEST(MigrationFileSourceSpec, AbsolutizeKeepsSymlinkComponent) {
  auto dir = std::filesystem::temp_directory_path() /
             ("rbd-abs-link-" + std::to_string(getpid()));
  struct Cleanup {
    std::filesystem::path path;
    ~Cleanup() {
      std::error_code ec;
      std::filesystem::remove_all(path, ec);
    }
  } cleanup{dir};
  std::filesystem::create_directory(dir);
  auto target = dir / "target.raw";
  auto link = dir / "link.raw";
  ASSERT_TRUE(std::ofstream(target).put('x'));
  std::filesystem::create_symlink(target, link);

  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"file\",\"file_path\":\"" +
      link.string() + "\"}}";
  ASSERT_EQ(0, absolutize_file_source_spec(&spec));

  json_spirit::mValue root;
  ASSERT_TRUE(json_spirit::read(spec, root));
  auto path = root.get_obj()["stream"].get_obj()["file_path"].get_str();
  ASSERT_EQ(std::filesystem::path(link).lexically_normal().string(), path);
}

TEST(MigrationFileSourceSpec, AbsolutizeSnapshotFilePath) {
  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"file\",\"file_path\":\"head.raw\"},"
      "\"snapshots\":[{\"type\":\"raw\",\"stream\":{\"type\":\"file\","
      "\"file_path\":\"snap.raw\"}}]}";
  ASSERT_EQ(0, absolutize_file_source_spec(&spec));

  json_spirit::mValue root;
  ASSERT_TRUE(json_spirit::read(spec, root));
  auto head = root.get_obj()["stream"].get_obj()["file_path"].get_str();
  auto snap = root.get_obj()["snapshots"].get_array()[0]
                  .get_obj()["stream"].get_obj()["file_path"].get_str();
  auto cwd = std::filesystem::current_path();
  ASSERT_EQ((cwd / "head.raw").lexically_normal().string(), head);
  ASSERT_EQ((cwd / "snap.raw").lexically_normal().string(), snap);
}

TEST(MigrationFileSourceSpec, NonFileSpecUnchanged) {
  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"http\",\"url\":\"http://example.invalid/\"}}";
  std::string original = spec;
  ASSERT_EQ(0, absolutize_file_source_spec(&spec));
  ASSERT_EQ(original, spec);
}

TEST(MigrationFileSourceSpec, MissingFilePathIsInvalid) {
  std::string spec = "{\"type\":\"raw\",\"stream\":{\"type\":\"file\"}}";
  ASSERT_EQ(-EINVAL, absolutize_file_source_spec(&spec));
}

} // namespace migration
} // namespace librbd
