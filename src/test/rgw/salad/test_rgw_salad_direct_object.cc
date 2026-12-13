#include "salad/integration/direct_object.h"
#include "codec/payload.h"
#include "operation/index_batch.h"
#include "include/encoding.h"

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace integration = rgw::salad::integration;
namespace idx = rgw::salad::index;
namespace payload = rgw::salad::payload;

namespace {

idx::cell head(std::string metadata)
{
  payload::prepared_body body {7, "salad-direct-v1/test", "body/one", "content"};

  return {.revision = 19, .generation = 17, .token = "request",
    .current = idx::value {.listing = {.size = 7, .accounted_size = 7, .etag = "etag"},
      .payload = payload::pack(body.description()), .metadata = std::move(metadata)}};
}

std::string frame(const ceph::buffer::list& native)
{
  std::string result {"SM\1\1", 4};
  for (auto i = 0u; i < 4; ++i) {
    result.push_back(static_cast<char>(native.length() >> (8 * i)));
  }
  result += native.to_str();

  return result;
}

} // anonymous namespace

TEST_CASE("Direct native attributes own decoded bytes and preserve tombstone revisions",
  "[salad][direct-object]")
{
  std::map<std::string, ceph::buffer::list> attrs;
  attrs["user.rgw.acl"].append("\0binary\0", 8);
  attrs["user.rgw.etag"].append("etag\0", 5);
  const auto encoded = integration::encode_direct_object_attrs(attrs);
  REQUIRE(encoded);
  ceph::buffer::list oracle;
  encode(attrs, oracle);
  CHECK(frame(oracle) == *encoded);

  auto observed = integration::decode_direct_object(head(*encoded));
  REQUIRE(observed);
  REQUIRE(observed->current);
  CHECK(19 == observed->revision);
  CHECK("etag" == observed->current->listing.etag);
  CHECK("body/one" == observed->current->body.object);
  CHECK(attrs == observed->current->attrs);
  auto retained = std::move(observed->current->attrs);
  observed = {};
  // Reuse the encoded HEAD allocation's size class after its owner is gone:
  const std::vector<std::string> recycled(256, std::string(encoded->size(), 'x'));
  CHECK(std::string("\0binary\0", 8) == retained.at("user.rgw.acl").to_str());
  CHECK('x' == recycled.back().back());

  const auto absent = integration::decode_direct_object(idx::cell {.revision = 29});
  REQUIRE(absent);
  CHECK(29 == absent->revision);
  CHECK_FALSE(absent->current);
}

TEST_CASE("Direct attribute framing rejects corruption, duplicates and ambiguous names",
  "[salad][direct-object]")
{
  std::map<std::string, ceph::buffer::list> attrs;
  attrs["key"].append("value");
  const auto encoded = integration::encode_direct_object_attrs(attrs);
  REQUIRE(encoded);
  for (const auto size : {0uz, 1uz, 4uz, 7uz, 8uz, encoded->size() - 1}) {
    CHECK(-EIO == integration::decode_direct_object(head(encoded->substr(0, size))).error());
  }
  for (const auto offset : {0uz, 1uz, 2uz, 3uz, 4uz, 7uz}) {
    auto bytes = *encoded;
    bytes[offset] ^= 1;
    CHECK(-EIO == integration::decode_direct_object(head(std::move(bytes))).error());
  }
  auto trailing = *encoded + "extra";
  CHECK(-EIO == integration::decode_direct_object(head(std::move(trailing))).error());

  ceph::buffer::list duplicate;
  encode(std::uint32_t {2}, duplicate);
  for (auto i = 0; i < 2; ++i) {
    encode(std::string {"key"}, duplicate);
    encode(attrs.at("key"), duplicate);
  }
  CHECK(-EIO == integration::decode_direct_object(head(frame(duplicate))).error());
  for (const auto& key : {std::string {}, std::string {"bad\0key", 7}}) {
    attrs.clear();
    attrs[key].append("value");
    CHECK(-EINVAL == integration::encode_direct_object_attrs(attrs).error());
    ceph::buffer::list native;
    encode(attrs, native);
    CHECK(-EIO == integration::decode_direct_object(head(frame(native))).error());
  }
  auto invalid_payload = head(*encoded);
  invalid_payload.current->payload = "invalid";
  CHECK(-EIO == integration::decode_direct_object(std::move(invalid_payload)).error());
}

TEST_CASE("Direct attribute values enforce the complete encoded size before allocation",
  "[salad][direct-object]")
{
  std::map<std::string, ceph::buffer::list> attrs;
  REQUIRE(integration::encode_direct_object_attrs(attrs));
  const auto maximum = idx::maximum_value_bytes;
  attrs["k"].append(std::string(maximum - 8 - 4 - 8 - 1, 'v'));
  const auto encoded = integration::encode_direct_object_attrs(attrs);
  REQUIRE(encoded);
  CHECK(maximum == encoded->size());
  const auto decoded = integration::decode_direct_object(head(*encoded));
  REQUIRE(decoded);
  CHECK(attrs == decoded->current->attrs);
  attrs["k"].append('v');
  CHECK(-E2BIG == integration::encode_direct_object_attrs(attrs).error());
}
