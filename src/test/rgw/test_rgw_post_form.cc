// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "global/global_context.h"
#include "rgw_client_io.h"
#include "rgw_common.h"
#include "rgw_process_env.h"
#include "rgw_ratelimit.h"
#include "rgw_rest.h"

namespace {

const std::string delim = "--b0undary";

// Serves a request body as the beast frontend does: a receive returns
// fewer bytes than asked for only at the end of the body.
class BodyClient : public rgw::io::RestfulClient {
public:
  RGWEnv env;
  std::string body;
  size_t sent = 0;
  std::vector<size_t> receives;

  int init_env(CephContext* cct) override { env.init(cct); return 0; }
  RGWEnv& get_env() noexcept override { return env; }
  size_t complete_request() override { return 0; }
  size_t send_100_continue() override { return 0; }
  size_t send_status(int, const char*) override { return 0; }
  size_t send_header(const std::string_view&,
                     const std::string_view&) override { return 0; }
  size_t send_content_length(uint64_t) override { return 0; }
  size_t complete_header() override { return 0; }
  size_t recv_body(char* buf, size_t max) override {
    receives.push_back(max);
    const size_t n = std::min(max, body.size() - sent);
    body.copy(buf, n, sent);
    sent += n;
    return n;
  }
  size_t send_body(const char*, size_t size) override { return size; }
  void flush() override {}
};

class FormReader : public RGWPostObj_ObjStore {
public:
  using RGWPostObj_ObjStore::get_params;
  using RGWPostObj_ObjStore::read_line;
  using RGWPostObj_ObjStore::read_data;
  using RGWPostObj_ObjStore::read_form_part_header;
  using RGWPostObj_ObjStore::in_pre_data;
  using RGWPostObj_ObjStore::in_data;

  std::string get_current_filename() const override { return {}; }
  std::string get_current_content_type() const override { return {}; }
  int get_data(ceph::bufferlist&, bool&) override { return 0; }
  void send_response() override {}
};

// A part followed by another one.
std::string part(const std::string& name, const std::string& value)
{
  return "Content-Disposition: form-data; name=\"" + name + "\"\r\n\r\n" +
         value + "\r\n" + delim + "\r\n";
}

// The last part of the body.
std::string last_part(const std::string& name, const std::string& value)
{
  return "Content-Disposition: form-data; name=\"" + name + "\"\r\n\r\n" +
         value + "\r\n" + delim + "--\r\n";
}

std::string small_fields(int n)
{
  std::string body;
  for (int i = 0; i < n; ++i) {
    body += part("x-amz-meta-f" + std::to_string(i), "v" + std::to_string(i));
  }
  return body;
}

const std::string file_header =
  "Content-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n"
  "Content-Type: text/plain\r\n\r\n";

class PostForm : public ::testing::Test {
protected:
  RGWProcessEnv penv;
  BodyClient client;
  RGWRestfulIO io{g_ceph_context, &client};
  std::atomic_bool replacing{false};
  std::condition_variable cv;
  std::unique_ptr<req_state> state;
  FormReader reader;
  uint64_t chunk = 0;

  void start(std::string body, uint64_t limit, uint64_t chunk_size,
             const std::string& boundary = "b0undary") {
    chunk = chunk_size;
    auto& conf = g_ceph_context->_conf;
    conf.set_val_or_die("rgw_max_post_pre_data_length", std::to_string(limit));
    conf.set_val_or_die("rgw_max_chunk_size", std::to_string(chunk_size));
    conf.apply_changes(nullptr);
    client.body = std::move(body);
    ASSERT_EQ(0, client.init(g_ceph_context));
    client.env.set("REQUEST_METHOD", "POST");
    client.env.set("CONTENT_TYPE", "multipart/form-data; boundary=" + boundary);
    state = std::make_unique<req_state>(g_ceph_context, penv, &client.env, 0);
    state->cio = &io;
    state->ratelimit_data =
      std::make_shared<RateLimiter>(g_ceph_context, replacing, cv);
    reader.init(nullptr, state.get(), nullptr);
    ASSERT_EQ(0, reader.get_params(null_yield));
  }

  // Reads the parts before the file as the S3 and Swift parsers do, then
  // the file's header.
  int read_fields(std::vector<FormReader::post_form_part>& fields) {
    bool done = false;
    do {
      FormReader::post_form_part p;
      int r = reader.read_form_part_header(&p, done);
      if (r < 0) {
        return r;
      }
      if (done) {
        return -EINVAL;
      }
      if (p.name == "file") {
        reader.in_pre_data = false;
        return 0;
      }
      bool boundary = false;
      r = reader.read_data(p.data, chunk, boundary, done);
      if (r < 0) {
        return r;
      }
      if (!boundary) {
        return -EINVAL;
      }
      fields.push_back(std::move(p));
    } while (!done);
    return -EINVAL;
  }

  // Reads the content of the current data part as the S3 and Swift
  // get_data() do.
  std::string read_file(bool& done) {
    std::string content;
    bool boundary = false;
    do {
      ceph::bufferlist bl;
      EXPECT_EQ(0, reader.read_data(bl, chunk, boundary, done));
      if (bl.length() == 0 && !boundary) {
        ADD_FAILURE() << "no boundary before the end of the body";
        break;
      }
      content += bl.to_str();
    } while (!boundary);
    return content;
  }
};

TEST_F(PostForm, FieldsAndFile)
{
  const std::string content(1000, 'c');
  ASSERT_NO_FATAL_FAILURE(start(delim + "\r\n" + part("key", "k") +
                                part("empty", "") + file_header + content +
                                "\r\n" + delim + "--\r\n",
                                20480, 4 << 20));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  ASSERT_EQ(2u, fields.size());
  EXPECT_EQ("key", fields[0].name);
  EXPECT_EQ("k", fields[0].data.to_str());
  EXPECT_EQ("empty", fields[1].name);
  EXPECT_EQ("", fields[1].data.to_str());
  bool done = false;
  EXPECT_EQ(content, read_file(done));
  EXPECT_TRUE(done);
}

TEST_F(PostForm, LimitReachedExactly)
{
  const std::string before =
    delim + "\r\n" + part("key", "k") + part("pad", std::string(500, 'p')) +
    file_header;
  ASSERT_NO_FATAL_FAILURE(start(before + "content\r\n" + delim + "--\r\n",
                                before.size(), 4 << 20));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  ASSERT_EQ(2u, fields.size());
  EXPECT_EQ(std::string(500, 'p'), fields[1].data.to_str());
  bool done = false;
  EXPECT_EQ("content", read_file(done));
  EXPECT_TRUE(done);
}

TEST_F(PostForm, LimitExceededByOneByte)
{
  const std::string before =
    delim + "\r\n" + part("key", "k") + part("pad", std::string(500, 'p')) +
    file_header;
  ASSERT_NO_FATAL_FAILURE(start(before + "content\r\n" + delim + "--\r\n",
                                before.size() - 1, 4 << 20));
  std::vector<FormReader::post_form_part> fields;
  EXPECT_EQ(-ERR_MAX_POST_PRE_DATA_LENGTH_EXCEEDED, read_fields(fields));
}

// With the limit above rgw_max_chunk_size, reads before the file are not
// capped until less than a chunk is left.
const std::string before_file_above_chunk =
  delim + "\r\n" + small_fields(20) + file_header;

TEST_F(PostForm, LimitAboveTheChunkSizeReachedExactly)
{
  ASSERT_NO_FATAL_FAILURE(start(before_file_above_chunk + "content\r\n" +
                                delim + "--\r\n",
                                before_file_above_chunk.size(), 64));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  EXPECT_EQ(20u, fields.size());
  bool done = false;
  EXPECT_EQ("content", read_file(done));
  EXPECT_TRUE(done);
}

TEST_F(PostForm, LimitAboveTheChunkSizeExceededByOneByte)
{
  ASSERT_NO_FATAL_FAILURE(start(before_file_above_chunk + "content\r\n" +
                                delim + "--\r\n",
                                before_file_above_chunk.size() - 1, 64));
  std::vector<FormReader::post_form_part> fields;
  EXPECT_EQ(-ERR_MAX_POST_PRE_DATA_LENGTH_EXCEEDED, read_fields(fields));
}

// A part header packed with parameters is refused before more than one
// byte past the limit, plus what one search needs, is received.
TEST_F(PostForm, LimitBoundsWhatIsReceived)
{
  const std::string params(1 << 20, 'a');
  ASSERT_NO_FATAL_FAILURE(start(delim + "\r\nContent-Disposition: form-data; " +
                                params + "\r\n\r\nv\r\n" + delim + "--\r\n",
                                1000, 4 << 20));
  std::vector<FormReader::post_form_part> fields;
  EXPECT_EQ(-ERR_MAX_POST_PRE_DATA_LENGTH_EXCEEDED, read_fields(fields));
  EXPECT_LE(client.sent, 1000 + 1 + 2 + delim.size());
}

TEST_F(PostForm, NoLimitAfterTheFile)
{
  const std::string content(100000, 'c');
  ASSERT_NO_FATAL_FAILURE(start(delim + "\r\n" + file_header + content +
                                "\r\n" + delim + "\r\n" +
                                last_part("late", std::string(50000, 'l')),
                                1000, 4096));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  bool done = false;
  EXPECT_EQ(content, read_file(done));
  EXPECT_FALSE(done);
  FormReader::post_form_part p;
  ASSERT_EQ(0, reader.read_form_part_header(&p, done));
  EXPECT_EQ("late", p.name);
  EXPECT_EQ(std::string(50000, 'l'), read_file(done));
}

// The small parts after the file are read from what is buffered, without
// a receive for each one.
TEST_F(PostForm, BufferedPartsNeedNoReceive)
{
  ASSERT_NO_FATAL_FAILURE(start(delim + "\r\n" + file_header + "content\r\n" +
                                delim + "\r\n" + small_fields(50) +
                                last_part("big", std::string(20000, 'b')),
                                20480, 8192));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  bool done = false;
  EXPECT_EQ("content", read_file(done));
  const size_t receives = client.receives.size();
  for (int i = 0; i < 50; ++i) {
    FormReader::post_form_part p;
    ASSERT_EQ(0, reader.read_form_part_header(&p, done));
    EXPECT_EQ("x-amz-meta-f" + std::to_string(i), p.name);
    EXPECT_EQ("v" + std::to_string(i), read_file(done));
  }
  EXPECT_EQ(receives, client.receives.size());
  FormReader::post_form_part p;
  ASSERT_EQ(0, reader.read_form_part_header(&p, done));
  EXPECT_EQ(std::string(20000, 'b'), read_file(done));
  EXPECT_TRUE(done);
}

// The fields kept before the file refer to the receive buffer they were
// read from rather than to a copy each.
TEST_F(PostForm, KeptFieldsShareTheReceiveBuffer)
{
  ASSERT_NO_FATAL_FAILURE(start(delim + "\r\n" + small_fields(3) +
                                file_header + "content\r\n" + delim + "--\r\n",
                                20480, 4 << 20));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  ASSERT_EQ(3u, fields.size());
  EXPECT_EQ(fields[0].data.front().raw_c_str(),
            fields[2].data.front().raw_c_str());
}

// A part header whose lines are spread over several receives.
TEST_F(PostForm, PartHeaderOverSeveralReceives)
{
  std::string header =
    "Content-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n";
  for (int i = 0; i < 8; ++i) {
    header += "X-Header-" + std::to_string(i) + ": " + std::string(40, 'h') +
              "\r\n";
  }
  header += "\r\n";
  ASSERT_NO_FATAL_FAILURE(start(delim + "\r\n" + header + "content\r\n" +
                                delim + "--\r\n", 20480, 64));
  FormReader::post_form_part p;
  bool done = false;
  ASSERT_EQ(0, reader.read_form_part_header(&p, done));
  EXPECT_EQ("file", p.name);
  EXPECT_EQ(9u, p.fields.size());
  EXPECT_EQ(std::string(40, 'h'), p.fields["X-Header-7"].val);
  reader.in_pre_data = false;
  EXPECT_EQ("content", read_file(done));
  EXPECT_TRUE(done);
}

// A file one byte shorter than the chunk size, read after its header as
// the parsers read it: the CRLF before the boundary is not part of it.
TEST_F(PostForm, FileOneByteShorterThanAChunk)
{
  const uint64_t chunk_size = 256;
  const std::string content(chunk_size - 1, 'c');
  ASSERT_NO_FATAL_FAILURE(start(delim + "\r\n" + file_header + content +
                                "\r\n" + delim + "--\r\n",
                                20480, chunk_size));
  reader.in_pre_data = false;
  FormReader::post_form_part p;
  bool done = false;
  ASSERT_EQ(0, reader.read_form_part_header(&p, done));
  EXPECT_EQ("file", p.name);
  EXPECT_EQ(content, read_file(done));
  EXPECT_TRUE(done);
}

// The same after a field, with every read before the file asking for a
// whole chunk, as when rgw_max_post_pre_data_length is above
// rgw_max_chunk_size.
TEST_F(PostForm, FileOneByteShorterThanAChunkAfterAField)
{
  const uint64_t chunk_size = 256;
  const std::string content(chunk_size - 1, 'c');
  ASSERT_NO_FATAL_FAILURE(start(
      delim + "\r\n" + part("key", std::string(130, 'k')) +
      "Content-Disposition: form-data; name=\"file\"; filename=\"f\"\r\n\r\n" +
      content + "\r\n" + delim + "--\r\n",
      20480, chunk_size));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  ASSERT_EQ(1u, fields.size());
  bool done = false;
  EXPECT_EQ(content, read_file(done));
  EXPECT_TRUE(done);
}

// A field one byte shorter than the chunk size after another field, with
// every read before the file asking for a whole chunk.
TEST_F(PostForm, FieldOneByteShorterThanAChunkAfterAField)
{
  const uint64_t chunk_size = 256;
  const std::string value(chunk_size - 1, 'v');
  ASSERT_NO_FATAL_FAILURE(start(delim + "\r\n" +
                                part("key", std::string(141, 'k')) +
                                part("field", value) + file_header +
                                "content\r\n" + delim + "--\r\n",
                                20480, chunk_size));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  ASSERT_EQ(2u, fields.size());
  EXPECT_EQ(value, fields[1].data.to_str());
}

// The CRLF and boundary after a value cross the end of what is buffered,
// with at least max bytes buffered.
TEST_F(PostForm, BoundaryAcrossTheEndOfTheBuffer)
{
  const std::string value(86, 'v');
  ASSERT_NO_FATAL_FAILURE(start(std::string(10, 'a') + "\r\n" + delim +
                                "\r\n" + value + "\r\n" + delim + "--\r\n",
                                20480, 4 << 20));
  reader.in_pre_data = false;
  ceph::bufferlist bl;
  bool boundary = false;
  bool done = false;
  ASSERT_EQ(0, reader.read_data(bl, 100, boundary, done));
  EXPECT_EQ(std::string(10, 'a'), bl.to_str());
  EXPECT_TRUE(boundary);
  ASSERT_EQ(value.size() + 2, reader.in_data.length());

  bl.clear();
  ASSERT_EQ(0, reader.read_data(bl, value.size() + 1, boundary, done));
  EXPECT_EQ(value, bl.to_str());
  EXPECT_TRUE(boundary);
  EXPECT_TRUE(done);
}

// A line whose CRLF crosses the end of what is buffered, with at least
// max bytes buffered.
TEST_F(PostForm, LineEndAcrossTheEndOfTheBuffer)
{
  const std::string line = "X-Header: " + std::string(77, 'h');
  ASSERT_NO_FATAL_FAILURE(start(std::string(10, 'a') + "\r\n" + delim +
                                "\r\n" + line + "\r\nnext\r\n" + delim +
                                "--\r\n",
                                20480, 4 << 20));
  reader.in_pre_data = false;
  ceph::bufferlist bl;
  bool boundary = false;
  bool done = false;
  ASSERT_EQ(0, reader.read_data(bl, 100, boundary, done));
  ASSERT_TRUE(boundary);
  ASSERT_EQ(line.size() + 1, reader.in_data.length());

  bl.clear();
  ASSERT_EQ(0, reader.read_line(bl, line.size(), boundary, done));
  EXPECT_EQ(line + "\r\n", bl.to_str());
  bl.clear();
  ASSERT_EQ(0, reader.read_line(bl, line.size(), boundary, done));
  EXPECT_EQ("next\r\n", bl.to_str());
}

TEST_F(PostForm, LastBoundaryWithoutCRLF)
{
  ASSERT_NO_FATAL_FAILURE(start(delim + "\r\n" + file_header + "content\r\n" +
                                delim + "--", 20480, 4 << 20));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  bool done = false;
  EXPECT_EQ("content", read_file(done));
  EXPECT_TRUE(done);
}

// A body that ends right after a boundary: nothing past the body is taken
// for the "--" of the last boundary or for a CRLF.
TEST_F(PostForm, BodyEndsAfterABoundary)
{
  ASSERT_NO_FATAL_FAILURE(start(delim + "\r\n" + file_header + "content\r\n" +
                                delim, 20480, 4 << 20));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  bool done = true;
  EXPECT_EQ("content", read_file(done));
  EXPECT_FALSE(done);
  EXPECT_EQ(0u, reader.in_data.length());
}

// A form with the part headers curl sends and a 46-byte delimiter: the
// last header line, with its CRLF, is shorter than the delimiter.
// Every read before the file asks for a whole chunk, as when
// rgw_max_post_pre_data_length is above rgw_max_chunk_size.
const std::string curl_boundary =
  std::string(24, '-') + "0123456789abcdefghij";
const std::string curl_delim = "--" + curl_boundary;

std::string curl_part(const std::string& name, const std::string& value)
{
  return "Content-Disposition: form-data; name=\"" + name + "\"\r\n\r\n" +
         value + "\r\n" + curl_delim + "\r\n";
}

const std::string curl_file_header =
  "Content-Disposition: form-data; name=\"file\"; filename=\"f.bin\"\r\n"
  "Content-Type: application/octet-stream\r\n\r\n";

std::string curl_content(size_t n)
{
  const std::string pattern = "0123456789abcdefghijklmnopqrstuvwxyz";
  std::string content;
  while (content.size() < n) {
    content += pattern;
  }
  content.resize(n);
  return content;
}

constexpr uint64_t curl_chunk = 256;

std::string chunk_offset_name(const ::testing::TestParamInfo<int>& info)
{
  if (info.param < 0) {
    return "ChunkMinus" + std::to_string(-info.param);
  }
  return "ChunkPlus" + std::to_string(info.param);
}

class PostFormCurlFile : public PostForm,
                         public ::testing::WithParamInterface<int> {};

// A file of the chunk size plus the parameter, after a part header whose
// last line is 40 bytes long.
TEST_P(PostFormCurlFile, StoredAsSent)
{
  const std::string content = curl_content(curl_chunk + GetParam());
  ASSERT_NO_FATAL_FAILURE(start(curl_delim + "\r\n" +
                                curl_part("acl", "public-read") +
                                curl_part("key", "k") + curl_file_header +
                                content + "\r\n" + curl_delim + "--\r\n",
                                20480, curl_chunk, curl_boundary));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  bool done = false;
  EXPECT_EQ(content, read_file(done));
  EXPECT_TRUE(done);
}

INSTANTIATE_TEST_SUITE_P(Sizes, PostFormCurlFile,
                         ::testing::Values(-42, -41, -20, -3, -2, -1, 0),
                         chunk_offset_name);

class PostFormCurlField : public PostForm,
                          public ::testing::WithParamInterface<int> {};

// A field of the chunk size plus the parameter, whose header line is 42
// bytes long.
TEST_P(PostFormCurlField, ReadWhole)
{
  const std::string value = curl_content(curl_chunk + GetParam());
  ASSERT_NO_FATAL_FAILURE(start(curl_delim + "\r\n" +
                                curl_part("acl", "public-read") +
                                curl_part("x", value) + curl_file_header +
                                "content\r\n" + curl_delim + "--\r\n",
                                20480, curl_chunk, curl_boundary));
  std::vector<FormReader::post_form_part> fields;
  ASSERT_EQ(0, read_fields(fields));
  ASSERT_EQ(2u, fields.size());
  EXPECT_EQ(value, fields[1].data.to_str());
}

INSTANTIATE_TEST_SUITE_P(Sizes, PostFormCurlField,
                         ::testing::Values(-44, -43, -20, -1, 0),
                         chunk_offset_name);

} // anonymous namespace
