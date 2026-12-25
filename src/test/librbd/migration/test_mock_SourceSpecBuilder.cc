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

namespace {

struct DirCleanup {
  std::filesystem::path path;
  std::filesystem::path previous_cwd;
  ~DirCleanup() {
    std::error_code ec;
    if (!previous_cwd.empty()) {
      std::filesystem::current_path(previous_cwd, ec);
    }
    std::filesystem::remove_all(path, ec);
  }
};

json_spirit::mObject stream_of(const std::string& spec) {
  json_spirit::mValue root;
  EXPECT_TRUE(json_spirit::read(spec, root));
  return root.get_obj()["stream"].get_obj();
}

} // anonymous namespace

class TestMockMigrationSourceSpecBuilder : public TestMockFixture {
public:
  librbd::ImageCtx *m_image_ctx = nullptr;

  void SetUp() override {
    TestMockFixture::SetUp();
    ASSERT_EQ(0, open_image(m_image_name, &m_image_ctx));
  }
};

TEST_F(TestMockMigrationSourceSpecBuilder, FileStreamBuilds) {
  json_spirit::mObject stream;
  stream["type"] = "file";
  stream["file_path"] = "/tmp/rbd-migration-file-source";
  json_spirit::mObject spec;
  spec["type"] = "raw";
  spec["stream"] = stream;

  SourceSpecBuilder<ImageCtx> builder(m_image_ctx);
  std::shared_ptr<StreamInterface> built;
  ASSERT_EQ(0, builder.build_stream(spec, &built));
  ASSERT_NE(nullptr, built);
}

TEST_F(TestMockMigrationSourceSpecBuilder, HttpStreamUnaffected) {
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

TEST(MigrationFileSourceSpec, StampRelativeFilePath) {
  auto dir = std::filesystem::temp_directory_path() /
             ("rbd-stamp-rel-" + std::to_string(getpid()));
  DirCleanup cleanup{dir, std::filesystem::current_path()};
  std::filesystem::create_directory(dir);
  std::filesystem::current_path(dir);
  ASSERT_TRUE(std::ofstream("image.raw").put('x'));

  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"file\",\"file_path\":\"image.raw\"}}";
  ASSERT_EQ(0, stamp_file_source_spec(&spec));

  auto stream = stream_of(spec);
  auto expected = (dir / "image.raw").lexically_normal().string();
  ASSERT_EQ(expected, stream["file_path"].get_str());
  ASSERT_EQ(json_spirit::str_type, stream["file_ino"].type());
  ASSERT_EQ(json_spirit::str_type, stream["file_dev"].type());
  ASSERT_EQ(json_spirit::str_type, stream["file_fsid"].type());
  ASSERT_FALSE(stream["file_ino"].get_str().empty());
}

TEST(MigrationFileSourceSpec, StampCollapsesDotDot) {
  auto dir = std::filesystem::temp_directory_path() /
             ("rbd-stamp-dot-" + std::to_string(getpid()));
  DirCleanup cleanup{dir, {}};
  std::filesystem::create_directory(dir);
  auto image = dir / "image.raw";
  ASSERT_TRUE(std::ofstream(image).put('x'));

  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"file\",\"file_path\":\"" +
      (dir / "subdir" / ".." / "image.raw").string() + "\"}}";
  ASSERT_EQ(0, stamp_file_source_spec(&spec));

  auto stream = stream_of(spec);
  ASSERT_EQ(image.lexically_normal().string(), stream["file_path"].get_str());
}

TEST(MigrationFileSourceSpec, StampKeepsSymlinkComponent) {
  auto dir = std::filesystem::temp_directory_path() /
             ("rbd-stamp-link-" + std::to_string(getpid()));
  DirCleanup cleanup{dir, {}};
  std::filesystem::create_directory(dir);
  auto target = dir / "target.raw";
  auto link = dir / "link.raw";
  ASSERT_TRUE(std::ofstream(target).put('x'));
  std::filesystem::create_symlink(target, link);

  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"file\",\"file_path\":\"" +
      link.string() + "\"}}";
  ASSERT_EQ(0, stamp_file_source_spec(&spec));

  auto stream = stream_of(spec);
  ASSERT_EQ(std::filesystem::path(link).lexically_normal().string(),
            stream["file_path"].get_str());

  std::string target_spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"file\",\"file_path\":\"" +
      target.string() + "\"}}";
  ASSERT_EQ(0, stamp_file_source_spec(&target_spec));
  auto target_stream = stream_of(target_spec);
  ASSERT_EQ(target_stream["file_ino"].get_str(), stream["file_ino"].get_str());
  ASSERT_EQ(target_stream["file_dev"].get_str(), stream["file_dev"].get_str());
  ASSERT_EQ(target_stream["file_fsid"].get_str(), stream["file_fsid"].get_str());
}

TEST(MigrationFileSourceSpec, StampSnapshotFilePath) {
  auto dir = std::filesystem::temp_directory_path() /
             ("rbd-stamp-snap-" + std::to_string(getpid()));
  DirCleanup cleanup{dir, {}};
  std::filesystem::create_directory(dir);
  auto head = dir / "head.raw";
  auto snap = dir / "snap.raw";
  ASSERT_TRUE(std::ofstream(head).put('h'));
  ASSERT_TRUE(std::ofstream(snap).put('s'));

  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"file\",\"file_path\":\"" +
      head.string() + "\"},\"snapshots\":[{\"type\":\"raw\",\"stream\":{"
      "\"type\":\"file\",\"file_path\":\"" + snap.string() + "\"}}]}";
  ASSERT_EQ(0, stamp_file_source_spec(&spec));

  json_spirit::mValue root;
  ASSERT_TRUE(json_spirit::read(spec, root));
  auto head_stream = root.get_obj()["stream"].get_obj();
  auto snap_stream = root.get_obj()["snapshots"].get_array()[0]
                         .get_obj()["stream"].get_obj();
  ASSERT_EQ(head.lexically_normal().string(), head_stream["file_path"].get_str());
  ASSERT_EQ(snap.lexically_normal().string(), snap_stream["file_path"].get_str());
  ASSERT_NE(head_stream["file_ino"].get_str(), snap_stream["file_ino"].get_str());
}

TEST(MigrationFileSourceSpec, NonFileSpecUnchanged) {
  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"http\",\"url\":\"http://example.invalid/\"}}";
  std::string original = spec;
  ASSERT_EQ(0, stamp_file_source_spec(&spec));
  ASSERT_EQ(original, spec);
}

TEST(MigrationFileSourceSpec, MissingFilePathIsInvalid) {
  std::string spec = "{\"type\":\"raw\",\"stream\":{\"type\":\"file\"}}";
  ASSERT_EQ(-EINVAL, stamp_file_source_spec(&spec));
}

TEST(MigrationFileSourceSpec, MissingFileIsNotFound) {
  auto missing = std::filesystem::temp_directory_path() /
                 ("rbd-stamp-missing-" + std::to_string(getpid()) + ".raw");
  std::string spec =
      "{\"type\":\"raw\",\"stream\":{\"type\":\"file\",\"file_path\":\"" +
      missing.string() + "\"}}";
  ASSERT_EQ(-ENOENT, stamp_file_source_spec(&spec));
}

} // namespace migration
} // namespace librbd
