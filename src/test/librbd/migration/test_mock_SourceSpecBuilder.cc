// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "test/librbd/test_mock_fixture.h"
#include "librbd/migration/LocalFileSource.h"
#include "librbd/migration/SourceSpecBuilder.h"
#include "librbd/migration/StreamInterface.h"
#include "gtest/gtest.h"
#include "json_spirit/json_spirit.h"
#include <memory>

namespace librbd {
namespace migration {

class TestMockMigrationSourceSpecBuilder : public TestMockFixture {
public:
  librbd::ImageCtx *m_image_ctx = nullptr;

  void SetUp() override {
    TestMockFixture::SetUp();
    ASSERT_EQ(0, open_image(m_image_name, &m_image_ctx));
    allow_local_file_source(false);
  }

  void TearDown() override {
    allow_local_file_source(false);
    TestMockFixture::TearDown();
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

} // namespace migration
} // namespace librbd
