// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

#include "global/global_context.h"
#include "rgw_common.h"
#include "rgw_op.h"
#include "rgw_process_env.h"

namespace {

// Drives the per-entry handlers without a driver: every name tested here
// must be refused before the handler touches the driver.
class TestBulkUploadOp : public RGWBulkUploadOp {
  class EmptyStream : public StreamGetter {
  public:
    ssize_t get_at_most(size_t, ceph::bufferlist&) override { return 0; }
    ssize_t get_exactly(size_t, ceph::bufferlist&) override { return 0; }
  };

  std::unique_ptr<StreamGetter> create_stream() override { return nullptr; }

public:
  void send_response() override {}

  int file(std::string_view path) {
    EmptyStream stream;
    AlignedStreamGetter body(0, 0, 512, stream);
    return handle_file(path, 0, body, null_yield);
  }

  int dir(std::string_view path) {
    return handle_dir(path, null_yield);
  }
};

class BulkUploadEntryName : public ::testing::Test {
protected:
  RGWProcessEnv penv;
  RGWEnv env;
  req_state s{g_ceph_context, penv, &env, 0};
  TestBulkUploadOp op;

  void SetUp() override {
    op.init(nullptr, &s, nullptr);
  }
};

} // anonymous namespace

TEST_F(BulkUploadEntryName, FileWithoutContainer)
{
  for (const auto& path : std::vector<std::string>{"", "/", "//",
                                                  std::string(100, '/'),
                                                  "/a/x"}) {
    EXPECT_EQ(-EINVAL, op.file(path)) << "path=\"" << path << "\"";
  }
}

TEST_F(BulkUploadEntryName, FileWithoutObject)
{
  for (const auto& path : std::vector<std::string>{"c", "c/", "/c", "//c"}) {
    EXPECT_EQ(-EINVAL, op.file(path)) << "path=\"" << path << "\"";
  }
}

TEST_F(BulkUploadEntryName, DirWithoutContainer)
{
  for (const auto& path : std::vector<std::string>{"", "/", "//",
                                                  std::string(100, '/'),
                                                  "/a/", "//ab/"}) {
    EXPECT_EQ(-EINVAL, op.dir(path)) << "path=\"" << path << "\"";
  }
}
