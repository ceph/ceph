// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <gtest/gtest.h>

#include "common/ceph_argparse.h"
#include "global/global_init.h"

#include "rgw_client_io.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_ratelimit.h"
#include "rgw_rest_s3.h"
#include "rgw_sal_filter.h"

namespace {
using namespace rgw::sal;
using rgw::get_part::UploadStatus;

struct Client : rgw::io::RestfulClient {
  RGWEnv env;
  std::vector<int> statuses;
  std::map<std::string, std::string> headers;
  std::string body;
  uint64_t length = 0;

  int init_env(CephContext* cct) override
  {
    env.init(cct);
    return 0;
  }

  RGWEnv& get_env() noexcept override { return env; }

  size_t complete_request() override { return 0; }

  size_t send_100_continue() override { return 0; }

  size_t send_status(int status, const char*) override
  {
    statuses.push_back(status);
    return 0;
  }

  size_t send_header(const std::string_view& name,
                     const std::string_view& value) override
  {
    headers.emplace(name, value);
    return 0;
  }

  size_t send_content_length(uint64_t len) override
  {
    length = len;
    return 0;
  }

  size_t complete_header() override { return 0; }

  size_t recv_body(char*, size_t) override { return 0; }

  size_t send_body(const char* data, size_t len) override
  {
    body.append(data, len);
    return len;
  }

  void flush() override {}
};

struct Part : MultipartPart {
  RGWUploadPartInfo info;

  Part()
  {
    info.num = 2;
    info.size = info.accounted_size = 6;
    info.etag = "active-etag";
  }

  const RGWUploadPartInfo* get_read_info() const override { return &info; }

  uint32_t get_num() override { return info.num; }

  uint64_t get_size() override { return info.size; }

  const std::string& get_etag() override { return info.etag; }

  ceph::real_time& get_mtime() override { return info.modified; }

  const std::optional<rgw::cksum::Cksum>& get_cksum() override
  {
    return info.cksum;
  }
};

struct Upload : FilterMultipartUpload {
  Upload() : FilterMultipartUpload(nullptr, nullptr) {}

  int list_parts(const DoutPrefixProvider*, CephContext*, int count, int marker,
                 int*, bool*, optional_yield, bool) override
  {
    EXPECT_EQ(1, count);
    // An ordered listing can return the next part after a missing number.
    if (marker < 2) {
      parts[2] = std::make_unique<Part>();
    }
    return 0;
  }
};

struct TestObject : FilterObject {
  TestObject() : FilterObject(nullptr) {}

  struct Reader : FilterReadOp {
    Reader() : FilterReadOp(nullptr) {}

    int prepare_part(const DoutPrefixProvider*, optional_yield, uint32_t number,
                     const RGWUploadPartInfo* active, Attrs& attrs,
                     uint64_t& size) override
    {
      if (number == 1 && !active) {
        attrs[RGW_ATTR_ETAG].append("empty-etag");
        size = 0;
        return 0;
      }
      if (number != 2) {
        return -ERR_NO_SUCH_PART;
      }
      size = 6;
      if (!active) {
        attrs[RGW_ATTR_ETAG].append("completed-etag");
        rgw::cksum::Cksum crc(rgw::cksum::Type::crc32, "abcd",
                              rgw::cksum::Cksum::CtorStyle::raw);
        crc.encode(attrs[RGW_ATTR_CKSUM]);
      }
      return 0;
    }

    int iterate(const DoutPrefixProvider*, int64_t first, int64_t last,
                RGWGetDataCB* cb, optional_yield) override
    {
      bufferlist bl;
      bl.append("abcdef");
      for (int64_t offset = first; offset <= last; ++offset) {
        int ret = cb->handle_data(bl, offset, 1);
        if (ret < 0) {
          return ret;
        }
      }
      return 0;
    }
  };

  std::unique_ptr<ReadOp> get_read_op() override
  {
    return std::make_unique<Reader>();
  }
};

struct Operation : RGWGetPart_ObjStore_S3 {
  void setup(UploadStatus status, std::string storage)
  {
    upload_status = status;
    storage_class = std::move(storage);
    if (status == UploadStatus::IN_PROGRESS) {
      upload = std::make_unique<Upload>();
    } else {
      version_id = "older-version";
    }
  }

  void encrypted() { attrs[RGW_ATTR_CRYPT_MODE].append("SSE-KMS"); }
};

class GetPart : public testing::Test {
protected:
  Client client;
  RGWProcessEnv penv;
  RGWRestfulIO io{g_ceph_context, &client};
  std::atomic_bool replacing{false};
  std::condition_variable cv;
  std::unique_ptr<req_state> state;
  Operation op;

  void SetUp() override
  {
    client.init_env(g_ceph_context);
    client.env.set("REQUEST_METHOD", "GET");
    state = std::make_unique<req_state>(g_ceph_context, penv, &client.env, 0);
    state->cio = &io;
    state->prot_flags = RGW_REST_S3;
    state->formatter = ceph::Formatter::create("xml");
    state->format = RGWFormat::XML;
    state->ratelimit_data = std::make_shared<RateLimiter>(g_ceph_context,
                                                          replacing, cv);
    state->object = std::make_unique<TestObject>();
    op.init(nullptr, state.get(), nullptr);
  }

  void run(int expected, UploadStatus status, const char* range = nullptr,
           uint32_t number = 2, std::string storage = "STANDARD",
           bool checksum = false)
  {
    state->info.args.append("uploadId", "test-upload");
    state->info.args.append("partNumber", std::to_string(number));
    if (range) {
      client.env.set("HTTP_RANGE", range);
    }
    if (checksum) {
      client.env.set("HTTP_X_AMZ_CHECKSUM_MODE", "ENABLED");
    }
    ASSERT_EQ(0, op.get_params(null_yield));
    op.setup(status, std::move(storage));
    op.pre_exec();
    op.execute(null_yield);
    op.complete();
    EXPECT_EQ(std::vector<int>{expected}, client.statuses);
  }
};

TEST_F(GetPart, InProgress)
{
  run(200, UploadStatus::IN_PROGRESS, nullptr, 2, "GLACIER");
  EXPECT_EQ("abcdef", client.body);
  EXPECT_EQ(6u, client.length);
  EXPECT_EQ("IN_PROGRESS", client.headers["x-amz-multipart-upload-status"]);
  EXPECT_EQ("GLACIER", client.headers["x-amz-storage-class"]);
  EXPECT_EQ("\"active-etag\"", client.headers["ETag"]);
  EXPECT_FALSE(client.headers.contains("x-amz-version-id"));
}

TEST_F(GetPart, CompletedRange)
{
  run(206, UploadStatus::COMPLETED, "bytes=1-3");
  EXPECT_EQ("bcd", client.body);
  EXPECT_EQ(3u, client.length);
  EXPECT_EQ("bytes 1-3/6", client.headers["Content-Range"]);
  EXPECT_EQ("bytes", client.headers["Accept-Ranges"]);
  EXPECT_EQ("COMPLETED", client.headers["x-amz-multipart-upload-status"]);
  EXPECT_EQ("older-version", client.headers["x-amz-version-id"]);
  EXPECT_EQ("\"completed-etag\"", client.headers["ETag"]);
  EXPECT_FALSE(client.headers.contains("x-amz-checksum-crc32"));
}

TEST_F(GetPart, StoredChecksum)
{
  run(200, UploadStatus::COMPLETED, nullptr, 2, "STANDARD", true);
  EXPECT_EQ("YWJjZA==", client.headers["x-amz-checksum-crc32"]);
}

TEST_F(GetPart, ChecksumUnavailable)
{
  run(200, UploadStatus::IN_PROGRESS, nullptr, 2, "STANDARD", true);
  EXPECT_FALSE(client.headers.contains("x-amz-checksum-crc32"));
}

TEST_F(GetPart, EmptyPart)
{
  run(200, UploadStatus::COMPLETED, nullptr, 1);
  EXPECT_TRUE(client.body.empty());
  EXPECT_EQ(0u, client.length);
  EXPECT_EQ("\"empty-etag\"", client.headers["ETag"]);
}

TEST_F(GetPart, EmptyPartRange)
{
  run(416, UploadStatus::COMPLETED, "bytes=0-", 1);
  EXPECT_EQ("InvalidRange", state->err.err_code);
}

TEST_F(GetPart, MissingActivePart)
{
  run(404, UploadStatus::IN_PROGRESS, nullptr, 1);
  EXPECT_EQ("NoSuchPart", state->err.err_code);
}

TEST_F(GetPart, MissingCompletedPart)
{
  run(404, UploadStatus::COMPLETED, nullptr, 3);
  EXPECT_EQ("NoSuchPart", state->err.err_code);
}

TEST_F(GetPart, Archive)
{
  run(403, UploadStatus::COMPLETED, nullptr, 2, "DEEP_ARCHIVE");
  EXPECT_EQ("InvalidObjectState", state->err.err_code);
}

TEST_F(GetPart, IntelligentTiering)
{
  run(403, UploadStatus::COMPLETED, nullptr, 2, "INTELLIGENT_TIERING");
  EXPECT_EQ("InvalidObjectState", state->err.err_code);
}

TEST_F(GetPart, Glacier)
{
  run(403, UploadStatus::COMPLETED, nullptr, 2, "GLACIER");
  EXPECT_EQ("InvalidObjectState", state->err.err_code);
}

TEST_F(GetPart, CustomerEncryptionHeader)
{
  client.env.set("HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5", "x");
  run(400, UploadStatus::IN_PROGRESS);
  EXPECT_EQ("InvalidArgument", state->err.err_code);
}

TEST_F(GetPart, KmsEncryptionHeader)
{
  op.encrypted();
  client.env.set("HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_AWS_KMS_KEY_ID", "x");
  run(400, UploadStatus::COMPLETED);
  EXPECT_EQ("InvalidArgument", state->err.err_code);
}

TEST_F(GetPart, Suffix)
{
  run(206, UploadStatus::IN_PROGRESS, "bytes=-2");
  EXPECT_EQ("ef", client.body);
}

TEST_F(GetPart, OpenEnd)
{
  run(206, UploadStatus::COMPLETED, "bytes=4-");
  EXPECT_EQ("ef", client.body);
}

TEST_F(GetPart, ClampEnd)
{
  run(206, UploadStatus::COMPLETED, "bytes=3-999");
  EXPECT_EQ("def", client.body);
  EXPECT_EQ("bytes 3-5/6", client.headers["Content-Range"]);
}

TEST_F(GetPart, ZeroSuffix) { run(416, UploadStatus::IN_PROGRESS, "bytes=-0"); }

TEST_F(GetPart, OutsidePart) { run(416, UploadStatus::COMPLETED, "bytes=6-7"); }

TEST_F(GetPart, MultipleRanges)
{
  run(400, UploadStatus::IN_PROGRESS, "bytes=0-1,4-5");
}
} // namespace

int main(int argc, char** argv)
{
  auto args = argv_to_vec(argc, argv);
  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY,
                         CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  common_init_finish(g_ceph_context);
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
