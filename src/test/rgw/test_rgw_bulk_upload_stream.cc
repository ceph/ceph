// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <cstring>
#include <memory>
#include <string>
#include <system_error>

#include "global/global_context.h"
#include "rgw_client_io.h"
#include "rgw_process_env.h"
#include "rgw_ratelimit.h"
#include "rgw_rest_swift.h"

namespace {

// Serves a request body, then throws the way the beast frontend does when the
// connection ends, resets or times out before Content-Length bytes arrived.
class ShortBodyClient : public rgw::io::RestfulClient {
  RGWEnv env;
  const std::string body;
  const int error;
  size_t pos = 0;

protected:
  int init_env(CephContext*) override { return 0; }

public:
  int reads = 0;

  ShortBodyClient(std::string body, int error)
    : body(std::move(body)), error(error) {}

  RGWEnv& get_env() noexcept override { return env; }
  size_t complete_request() override { return 0; }
  size_t send_100_continue() override { return 0; }
  size_t send_status(int, const char*) override { return 0; }
  size_t send_header(const std::string_view&,
                     const std::string_view&) override { return 0; }
  size_t send_content_length(uint64_t) override { return 0; }
  size_t complete_header() override { return 0; }
  size_t send_body(const char*, size_t len) override { return len; }
  void flush() override {}

  size_t recv_body(char* buf, size_t max) override {
    ++reads;
    const size_t len = std::min(max, body.size() - pos);
    std::memcpy(buf, body.data() + pos, len);
    pos += len;
    if (len < max) {
      throw rgw::io::Exception(error, std::system_category());
    }
    return len;
  }
};

class BulkUploadStream : public ::testing::Test {
protected:
  std::atomic_bool replacing{false};
  std::condition_variable cv;
  RGWProcessEnv penv;
  RGWEnv env;
  req_state s{g_ceph_context, penv, &env, 0};
  std::string content_length;
  std::unique_ptr<ShortBodyClient> client;
  RGWBulkUploadOp_ObjStore_SWIFT op;

  // A request declaring `declared` bytes of body whose client sends `body`
  // and then fails with `error`.
  void start(std::string body, size_t declared, int error) {
    client = std::make_unique<ShortBodyClient>(std::move(body), error);
    s.cio = client.get();
    content_length = std::to_string(declared);
    s.length = content_length.c_str();
    s.ratelimit_data = std::make_shared<RateLimiter>(g_ceph_context,
                                                     replacing, cv);
    op.init(nullptr, &s, nullptr);
  }
};

// A tar header block of an entry type the bulk upload skips (a symlink).
std::string skipped_entry()
{
  std::string block(512, '\0');
  block.replace(0, 4, "link");
  block[156] = '2';
  return block;
}

} // anonymous namespace

TEST_F(BulkUploadStream, ReadErrorBeforeAnyByte)
{
  start("", 1024, ECONNRESET);
  auto stream = op.create_stream();
  ASSERT_TRUE(stream);

  ceph::bufferlist bl;
  EXPECT_EQ(-ECONNRESET, stream->get_exactly(512, bl));
  EXPECT_EQ(0u, bl.length());
}

TEST_F(BulkUploadStream, ReadErrorAfterSomeBytes)
{
  start(std::string(512, 'a'), 1024, ECONNRESET);
  auto stream = op.create_stream();
  ASSERT_TRUE(stream);

  ceph::bufferlist bl;
  EXPECT_EQ(512, stream->get_exactly(512, bl));
  EXPECT_EQ(512u, bl.length());

  ceph::bufferlist rest;
  EXPECT_EQ(-ECONNRESET, stream->get_at_most(512, rest));
  EXPECT_EQ(0u, rest.length());
}

TEST_F(BulkUploadStream, ReadErrorIsNotRetried)
{
  start("", 1024, ECONNRESET);
  auto stream = op.create_stream();
  ASSERT_TRUE(stream);

  ceph::bufferlist bl;
  EXPECT_EQ(-ECONNRESET, stream->get_at_most(512, bl));
  EXPECT_EQ(1, client->reads);
  EXPECT_EQ(-ECONNRESET, stream->get_exactly(512, bl));
  EXPECT_EQ(-ECONNRESET, stream->get_at_most(512, bl));
  EXPECT_EQ(1, client->reads);
  EXPECT_EQ(0u, bl.length());
}

TEST_F(BulkUploadStream, BodyEndsAtContentLength)
{
  start(std::string(100, 'a'), 100, ECONNRESET);
  auto stream = op.create_stream();
  ASSERT_TRUE(stream);

  ceph::bufferlist bl;
  EXPECT_EQ(-EINVAL, stream->get_exactly(512, bl));
  EXPECT_EQ(100u, bl.length());
}

TEST_F(BulkUploadStream, ExecuteAnswersReadError)
{
  start(skipped_entry(), 4096, EPIPE);
  op.execute(null_yield);
  EXPECT_EQ(-EPIPE, op.get_ret());
}
