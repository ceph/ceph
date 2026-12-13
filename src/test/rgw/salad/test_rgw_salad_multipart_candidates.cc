#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include "cls/rgw/cls_rgw_multipart_protocol.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "driver/rados/rgw_multipart_candidates.h"
#include "driver/rados/rgw_multipart_index.h"
#include "driver/rados/rgw_tools.h"
#include "rgw_multipart_meta_filter.h"
#include "services/svc_bi_rados.h"

namespace multipart = rgw::multipart;
using bytes = ceph::buffer::list;
using query = cls::rgw::multipart_candidates_request;
using reply = cls::rgw::multipart_candidates_reply;

namespace {

auto row(std::string_view key, std::uint64_t time, std::string_view id)
  -> rgw_bucket_dir_entry
{
  rgw_bucket_dir_entry result;
  result.key.name = "_multipart_" + std::string {key} + "." + std::string {id} + ".meta";
  result.exists = true;
  result.multipart.emplace();
  result.multipart->creation.initiated = ceph::real_time {std::chrono::nanoseconds {time}};
  result.multipart->creation.actor = multipart::initiator {"actor", "Actual Actor"};
  result.multipart->storage_class = "COLD";
  result.meta.owner = "RGW12345678901234567";
  return result;
}

auto tuple(const rgw_bucket_dir_entry& row)
{
  const auto identity = multipart::parse_metadata_index_name(row.key.name);
  return std::tuple {std::string {identity->key},
    row.multipart->creation.initiated.time_since_epoch().count(),
    std::string {identity->upload_id}};
}

auto order(const rgw_bucket_dir_entry& row) -> std::string
{
  const auto [key, time, id] = tuple(row);
  return *multipart::encode_upload_order(key, time, id);
}

struct shard final
{
  std::vector<rgw_bucket_dir_entry> rows;
  std::uint64_t epoch = 17;
  std::vector<query> requests;
  int error = 0;
};

struct transport final
{
  std::vector<shard> shards;
  unsigned maximum = 1;
  unsigned opens = 0;
  int open_error = 0;
  bool invalid_topology = false;
  bool malformed_wire = false;
  std::function<void(reply&, unsigned, unsigned)> alter;
  std::unique_ptr<librados::ObjectOperationCompletion> completion;
  std::optional<query> staged;
};

transport effect;

auto respond(unsigned id, query request) -> std::expected<reply, int>
{
  auto& source = effect.shards.at(id);
  source.requests.push_back(request);
  if (source.error) {
    return std::unexpected {source.error};
  }
  if (request.expected_epoch && source.epoch != request.expected_epoch) {
    return std::unexpected {-ESTALE};
  }
  reply output;
  output.epoch = source.epoch;
  std::sort(source.rows.begin(), source.rows.end(), [](const auto& a, const auto& b) {
    return tuple(a) < tuple(b);
  });
  const auto after = request.after.empty()
    ? std::optional<multipart::upload_order_position> {}
    : std::optional {*multipart::decode_upload_order(request.after)};
  for (const auto& entry : source.rows) {
    const auto [key, time, upload] = tuple(entry);
    if (!key.starts_with(request.prefix) ||
        (!request.key_marker.empty() &&
         (key < request.key_marker || (!request.inclusive && key == request.key_marker) ||
          (request.skip_key_prefix && key.starts_with(request.key_marker))))) {
      continue;
    }
    if (after) {
      const auto bound = std::tie(after->key, after->initiated_ns, after->upload_id);
      if (tuple(entry) < bound || (!request.inclusive && tuple(entry) == bound)) {
        continue;
      }
    }
    if (output.candidates.size() == std::min(effect.maximum, request.maximum)) {
      output.truncated = true;
      output.next = order(output.candidates.back());
      break;
    }
    output.candidates.push_back(entry);
  }
  if (effect.alter) {
    effect.alter(output, id, source.requests.size());
  }
  return output;
}

struct fixture
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  NoDoutPrefix dpp {&context, ceph_subsys_rgw};
  RGWSI_BucketIndex_RADOS index {&context};
  RGWBucketInfo bucket;

  fixture()
  {
    effect = {};
    effect.maximum = 1;
    bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
    bucket.layout.current_index.gen = 42;
    REQUIRE(0 == context._conf.set_val("rgw_bucket_index_max_aio", "2"));
  }

  auto read(const multipart::candidate_request& request = {})
  {
    return multipart::read_candidates(dpp, index, bucket, bucket.layout.current_index,
                                       request, null_yield);
  }
};

} // namespace

extern "C" int SALAD_CANDIDATE_OPEN_WRAPPER(
  RGWSI_BucketIndex_RADOS *, const DoutPrefixProvider *, const RGWBucketInfo& bucket,
  std::optional<int> shard_id, const rgw::bucket_index_layout_generation& layout,
  librados::IoCtx *, std::map<int, std::string> *objects,
  std::map<int, std::string> *instances)
{
  ++effect.opens;
  CHECK_FALSE(shard_id);
  CHECK(42 == layout.gen);
  CHECK("instance" == bucket.bucket.bucket_id);
  CHECK(nullptr == instances);
  if (effect.open_error) {
    return effect.open_error;
  }
  for (unsigned i = 0; i < effect.shards.size(); ++i) {
    objects->emplace(i, std::to_string(i));
  }
  if (effect.invalid_topology) {
    objects->emplace(-1, "invalid");
  }
  return 0;
}

extern "C" void SALAD_CANDIDATE_EXEC_WRAPPER(
  librados::ObjectOperation *, const char *class_name, const char *method,
  bytes& input, librados::ObjectOperationCompletion *completion)
{
  CHECK("rgw" == std::string_view {class_name});
  CHECK("bucket_list_multipart_candidates" == std::string_view {method});
  CHECK_FALSE(effect.completion);
  effect.completion.reset(completion);
  query request;
  auto position = input.cbegin();
  decode(request, position);
  CHECK(position.end());
  effect.staged = std::move(request);
}

extern "C" int SALAD_CANDIDATE_IO_WRAPPER(
  librados::IoCtx *, const std::string& object, librados::AioCompletion *completion,
  librados::ObjectReadOperation *, int flags, bytes *)
{
  CHECK(0 == flags);
  CHECK(effect.staged.has_value());
  const auto result = respond(std::stoul(object), std::move(*effect.staged));
  effect.staged.reset();
  bytes encoded;
  if (result) {
    encode(*result, encoded);
  }
  if (effect.malformed_wire) {
    encoded.clear();
  }
  auto callback = std::move(effect.completion);
  callback->handle_completion(result ? 0 : result.error(), encoded);
  callback.reset();
  rgw_complete_aio_completion(completion, result ? 0 : result.error());
  return 0;
}

TEST_CASE_METHOD(fixture, "Native candidate merge refills before another shard advances",
                 "[rgw][multipart][candidates]")
{
  effect.shards = {
    {.rows = {row("a", 1, "z"), row("a", 2, "a"), row("b", 1, "x")}},
    {.rows = {row("a", 1, "a"), row("c", 1, "a")}},
    {.rows = {}}
  };
  // A pending candidate is not dropped, settled, or rewritten by ordering.
  auto& pending = effect.shards[0].rows[1];
  pending.exists = false;
  pending.pending_map.emplace("unknown-add", rgw_bucket_pending_info {})->second.op =
    CLS_RGW_OP_ADD;
  const auto result = read();
  REQUIRE(result);
  REQUIRE(5 == result->candidates.size());
  CHECK_FALSE(result->truncated);
  CHECK(result->next.empty());
  CHECK(tuple(result->candidates[0]) == tuple(row("a", 1, "a")));
  CHECK(tuple(result->candidates[1]) == tuple(row("a", 1, "z")));
  CHECK(tuple(result->candidates[2]) == tuple(row("a", 2, "a")));
  CHECK(tuple(result->candidates[3]) == tuple(row("b", 1, "x")));
  CHECK(tuple(result->candidates[4]) == tuple(row("c", 1, "a")));
  CHECK_FALSE(result->candidates[2].exists);
  CHECK(result->candidates[2].pending_map.contains("unknown-add"));
  CHECK("COLD" == result->candidates[2].multipart->storage_class);
  CHECK("Actual Actor" == result->candidates[2].multipart->creation.actor->display_name);
  REQUIRE(3 == effect.shards[0].requests.size());
  CHECK(0 == effect.shards[0].requests[0].expected_epoch);
  CHECK(17 == effect.shards[0].requests[1].expected_epoch);
  CHECK(order(row("a", 1, "z")) == effect.shards[0].requests[1].after);
  CHECK_FALSE(effect.shards[0].requests[1].inclusive);
  CHECK(1 == effect.shards[2].requests.size());
}

TEST_CASE_METHOD(fixture, "Native candidate pages continue across deleted boundaries and key groups",
                 "[rgw][multipart][candidates]")
{
  const std::string binary {"a\0z", 3};
  effect.shards = {
    {.rows = {row("a", 1, "z"), row(binary, 1, "x"), row("b", 0, "a")}},
    {.rows = {row("a", 2, "a"), row("a", 2, "z")}}
  };
  auto first = read({.maximum = 2});
  REQUIRE(first);
  REQUIRE(2 == first->candidates.size());
  REQUIRE(first->truncated);
  CHECK(order(row("a", 2, "a")) == first->next);
  effect.shards[1].rows.erase(effect.shards[1].rows.begin());
  const auto second = read({.after = first->next, .maximum = 3});
  REQUIRE(second);
  REQUIRE(3 == second->candidates.size());
  CHECK(tuple(row("a", 2, "z")) == tuple(second->candidates[0]));
  CHECK(tuple(row(binary, 1, "x")) == tuple(second->candidates[1]));
  CHECK_FALSE(second->truncated);
  CHECK(second->next.empty());
  const auto bounded = read({.prefix = "a", .key_marker = "a"});
  REQUIRE(bounded);
  REQUIRE(1 == bounded->candidates.size());
  CHECK(tuple(row(binary, 1, "x")) == tuple(bounded->candidates[0]));
  const auto included = read({.prefix = "a", .key_marker = "a", .inclusive = true});
  REQUIRE(included);
  CHECK(3 == included->candidates.size());
  const auto tuple_included = read({.after = first->next, .inclusive = true});
  REQUIRE(tuple_included);
  CHECK(3 == tuple_included->candidates.size());
}

TEST_CASE_METHOD(fixture, "Native candidate merge completes an empty bucket after one fanout",
                 "[rgw][multipart][candidates]")
{
  effect.shards.resize(3);
  const auto result = read();
  REQUIRE(result);
  CHECK(result->candidates.empty());
  CHECK_FALSE(result->truncated);
  CHECK(result->next.empty());
  for (const auto& source : effect.shards) {
    CHECK(1 == source.requests.size());
  }
}

TEST_CASE_METHOD(fixture, "Native candidate merge seeks past a group before normal tuple refills",
                 "[rgw][multipart][candidates][bounds]")
{
  effect.shards = {
    {.rows = {row("a/", 0, "x"), row("a/child", 1, "x"), row("b", 1, "x"), row("d", 1, "x")}},
    {.rows = {row("a/other", 1, "x"), row("c", 1, "x")}}
  };
  const auto first = read({.key_marker = "a/", .skip_key_prefix = true, .maximum = 2});
  REQUIRE(first);
  REQUIRE(2 == first->candidates.size());
  CHECK(tuple(row("b", 1, "x")) == tuple(first->candidates[0]));
  CHECK(tuple(row("c", 1, "x")) == tuple(first->candidates[1]));
  CHECK(first->truncated);
  const auto last = read({.after = first->next});
  REQUIRE(last);
  REQUIRE(1 == last->candidates.size());
  CHECK(tuple(row("d", 1, "x")) == tuple(last->candidates[0]));
  CHECK_FALSE(last->truncated);
  for (const auto& source : effect.shards) {
    REQUIRE(1 < source.requests.size());
    CHECK(source.requests.front().skip_key_prefix);
    CHECK("a/" == source.requests.front().key_marker);
    for (const auto& request : source.requests | std::views::drop(1)) {
      CHECK_FALSE(request.skip_key_prefix);
      CHECK(request.key_marker.empty());
    }
  }
}

TEST_CASE_METHOD(fixture, "Native candidate merge preserves equal-time order and full-width times",
                 "[rgw][multipart][candidates]")
{
  effect.shards.resize(7);
  std::vector<rgw_bucket_dir_entry> expected;
  for (unsigned i = 0; i < 73; ++i) {
    auto entry = row(i % 2 ? "same" : "next", i % 3 ? i % 5 : UINT64_MAX,
                     "2~" + std::to_string(100 - i));
    expected.push_back(entry);
    effect.shards[(i * 3) % effect.shards.size()].rows.push_back(std::move(entry));
  }
  std::sort(expected.begin(), expected.end(), [](const auto& a, const auto& b) {
    return tuple(a) < tuple(b);
  });
  for (const unsigned batch : {1, 3, 9}) {
    effect.maximum = batch;
    const auto result = read();
    REQUIRE(result);
    REQUIRE(expected.size() == result->candidates.size());
    for (unsigned i = 0; i < expected.size(); ++i) {
      CHECK(tuple(expected[i]) == tuple(result->candidates[i]));
    }
  }
}

TEST_CASE_METHOD(fixture, "Native candidate byte budget returns a usable continuation",
                 "[rgw][multipart][candidates]")
{
  effect.shards = {{.rows = {row("a", 1, "x"), row("b", 2, "x"), row("c", 3, "x")}}};
  bytes encoded;
  encode(effect.shards[0].rows[0], encoded);
  const auto limit = static_cast<std::uint32_t>(encoded.length());
  const auto result = read({.byte_limit = limit});
  REQUIRE(result);
  REQUIRE(1 == result->candidates.size());
  CHECK(limit == result->encoded_bytes);
  CHECK(result->truncated);
  CHECK(order(row("a", 1, "x")) == result->next);
  const auto next = read({.after = result->next, .byte_limit = limit});
  REQUIRE(next);
  REQUIRE(1 == next->candidates.size());
  CHECK(limit == next->encoded_bytes);
  CHECK(tuple(row("b", 2, "x")) == tuple(next->candidates[0]));
  const auto too_small = read({.byte_limit = limit - 1});
  REQUIRE_FALSE(too_small);
  CHECK(-E2BIG == too_small.error());
}

TEST_CASE_METHOD(fixture, "Native candidate record limit resumes an uneven shard distribution",
                 "[rgw][multipart][candidates]")
{
  effect.maximum = 128;
  effect.shards.resize(5);
  for (unsigned i = 0; i < 1031; ++i) {
    effect.shards[3].rows.push_back(row("same", i, "2~upload" + std::to_string(i)));
  }
  const auto first = read();
  REQUIRE(first);
  REQUIRE(1024 == first->candidates.size());
  REQUIRE(first->truncated);
  CHECK(1023 == std::get<1>(tuple(first->candidates.back())));
  const auto last = read({.after = first->next, .maximum = 13});
  REQUIRE(last);
  REQUIRE(7 == last->candidates.size());
  CHECK(1024 == std::get<1>(tuple(last->candidates.front())));
  CHECK(1030 == std::get<1>(tuple(last->candidates.back())));
  CHECK_FALSE(last->truncated);
}

TEST_CASE_METHOD(fixture, "Native candidate merge discards partial output on errors",
                 "[rgw][multipart][candidates]")
{
  effect.shards = {{.rows = {row("a", 1, "x"), row("b", 2, "x")}}};
  SECTION("server epoch conflict on refill") {
    effect.alter = [](auto&, unsigned id, unsigned calls) {
      if (1 == calls) {
        ++effect.shards[id].epoch;
      }
    };
  }
  SECTION("client rejects a changed epoch even if the server accepts it") {
    effect.alter = [](auto& page, unsigned, unsigned calls) {
      if (2 == calls) {
        ++page.epoch;
      }
    };
  }
  const auto result = read();
  REQUIRE_FALSE(result);
  CHECK(-ESTALE == result.error());
}

TEST_CASE_METHOD(fixture, "Native candidate refill propagates native failures after progress",
                 "[rgw][multipart][candidates]")
{
  for (const auto error : {-EIO, -ECANCELED, -EBUSY, -E2BIG}) {
    effect.shards = {{.rows = {row("a", 1, "x"), row("b", 2, "x")}}};
    effect.alter = [error](auto&, unsigned id, unsigned calls) {
      if (1 == calls) {
        effect.shards[id].error = error;
      }
    };
    const auto result = read();
    REQUIRE_FALSE(result);
    CHECK(error == result.error());
  }
}

TEST_CASE_METHOD(fixture, "Native candidate merge rejects malformed frontiers",
                 "[rgw][multipart][candidates]")
{
  effect.shards = {{.rows = {row("a", 1, "x"), row("b", 2, "x")}}};
  SECTION("empty nonterminal page") {
    effect.alter = [](auto& page, unsigned, unsigned) { page.candidates.clear(); };
  }
  SECTION("zero epoch") {
    effect.alter = [](auto& page, unsigned, unsigned) { page.epoch = 0; };
  }
  SECTION("cursor differs from final row") {
    effect.alter = [](auto& page, unsigned, unsigned) { page.next = "wrong"; };
  }
  SECTION("nonadvancing refill") {
    effect.alter = [](auto& page, unsigned, unsigned calls) {
      if (2 == calls) {
        page.candidates = {row("a", 1, "x")};
      }
    };
  }
  SECTION("empty terminal refill at the unchanged epoch") {
    effect.alter = [](auto& page, unsigned, unsigned calls) {
      if (2 == calls) {
        page.candidates.clear();
      }
    };
  }
  SECTION("out-of-order buffered rows") {
    effect.maximum = 2;
    effect.alter = [](auto& page, unsigned, unsigned) {
      std::swap(page.candidates[0], page.candidates[1]);
    };
  }
  SECTION("more rows than requested") {
    effect.alter = [](auto& page, unsigned, unsigned) {
      page.candidates.resize(129, page.candidates.front());
    };
  }
  SECTION("missing cached creation") {
    effect.alter = [](auto& page, unsigned, unsigned) { page.candidates[0].multipart.reset(); };
  }
  SECTION("invalid identity") {
    effect.alter = [](auto& page, unsigned, unsigned) { page.candidates[0].key.name = "ordinary"; };
  }
  SECTION("duplicate across shards") {
    effect.shards.push_back(effect.shards[0]);
  }
  SECTION("malformed native reply") {
    effect.malformed_wire = true;
  }
  const auto result = read();
  REQUIRE_FALSE(result);
  CHECK(-EIO == result.error());
}

TEST_CASE_METHOD(fixture, "Native candidate merge rejects replies outside the requested interval",
                 "[rgw][multipart][candidates]")
{
  effect.shards = {{.rows = {row("a", 1, "x"), row("a", 2, "x")}}};
  effect.alter = [](auto& page, unsigned, unsigned) {
    page.candidates[0] = row("b", 1, "x");
    page.next = order(page.candidates[0]);
  };
  const auto result = read({.prefix = "a"});
  REQUIRE_FALSE(result);
  CHECK(-EIO == result.error());
}

TEST_CASE_METHOD(fixture, "Native candidate merge validates bounds and topology before reads",
                 "[rgw][multipart][candidates]")
{
  SECTION("invalid count") {
    const auto result = read({.maximum = 0});
    REQUIRE_FALSE(result);
    CHECK(-EINVAL == result.error());
    CHECK(0 == effect.opens);
  }
  SECTION("incompatible bounds") {
    const auto result = read({.key_marker = "a", .after = "tuple"});
    REQUIRE_FALSE(result);
    CHECK(-EINVAL == result.error());
    CHECK(0 == effect.opens);
  }
  SECTION("group seek without a group") {
    const auto result = read({.skip_key_prefix = true});
    REQUIRE_FALSE(result);
    CHECK(-EINVAL == result.error());
    CHECK(0 == effect.opens);
  }
  SECTION("inclusive group seek") {
    const auto result = read({.key_marker = "a/", .inclusive = true, .skip_key_prefix = true});
    REQUIRE_FALSE(result);
    CHECK(-EINVAL == result.error());
    CHECK(0 == effect.opens);
  }
  SECTION("empty topology") {
    const auto result = read();
    REQUIRE_FALSE(result);
    CHECK(-EIO == result.error());
  }
  SECTION("invalid topology IDs") {
    effect.invalid_topology = true;
    const auto result = read();
    REQUIRE_FALSE(result);
    CHECK(-EIO == result.error());
  }
  SECTION("topology error") {
    effect.open_error = -ENOENT;
    const auto result = read();
    REQUIRE_FALSE(result);
    CHECK(-ENOENT == result.error());
  }
  SECTION("transport cancellation") {
    effect.shards = {{.error = -ECANCELED}};
    const auto result = read();
    REQUIRE_FALSE(result);
    CHECK(-ECANCELED == result.error());
  }
  SECTION("zero concurrency") {
    effect.shards.resize(1);
    REQUIRE(0 == context._conf.set_val("rgw_bucket_index_max_aio", "0"));
    const auto result = read();
    REQUIRE_FALSE(result);
    CHECK(-EINVAL == result.error());
    CHECK(effect.shards[0].requests.empty());
  }
}

TEST_CASE_METHOD(fixture, "Native candidate merge supports coroutine execution and fair-share requests",
                 "[rgw][multipart][candidates]")
{
  effect.shards.resize(100);
  effect.shards[99].rows = {row("last", 0, "x")};
  boost::asio::io_context io;
  std::optional<std::expected<multipart::candidate_page, int>> result;
  boost::asio::spawn(io, [&](boost::asio::yield_context yield) {
    result = multipart::read_candidates(dpp, index, bucket, bucket.layout.current_index,
                                         {.maximum = 1}, yield);
  }, boost::asio::detached);
  io.run();
  REQUIRE(result.has_value());
  REQUIRE(result->has_value());
  CHECK(1 == (*result)->candidates.size());
  for (const auto& source : effect.shards) {
    REQUIRE(1 == source.requests.size());
    CHECK(1 == source.requests[0].maximum);
    CHECK((64 << 20) / 100 == source.requests[0].byte_limit);
  }
}
