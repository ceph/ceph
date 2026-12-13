// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <catch2/catch_test_macros.hpp>

#include "common/ceph_context.h"
#include "driver/rados/rgw_obj_manifest.h"
#include "driver/rados/rgw_object_layout.h"
#include "driver/rados/rgw_object_layout_accessor.h"
#include "operation/object_write.h"
#include "rgw_bucket.h"
#include "rgw_sal.h"
#include "salad/attachment/rados/rgw_object_write.h"
#include "salad/include/plumbing/rgw_bridge.h"

#include <algorithm>
#include <array>
#include <cerrno>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>

namespace data = rgw::salad::data;
namespace integration = rgw::salad::integration;
namespace operation = rgw::salad::operation;
namespace bridge = rgw::salad::plumbing::rgw_bridge;

namespace {

static_assert(!std::constructible_from<
  rgw::object_layout::accessor, RGWObjManifest&&>);
static_assert(!std::constructible_from<
  rgw::object_layout::accessor, const RGWObjManifest&&>);

constexpr auto benchmark_etag =
  "4f6dddf7423d04b6d36e23d7c4d5c8b7";
constexpr auto benchmark_chunk_bytes = 4uz << 10;
constexpr auto mebibyte = std::uint64_t {1} << 20;
constexpr auto manifest_stripe_bytes = 4 * mebibyte;

struct write_observation final {
  std::uint64_t process_calls = 0;
  std::uint64_t bytes = 0;
  bool prepared = false;
  bool completed = false;
};

const rgw_obj& benchmark_object()
{
  static const auto object = rgw_obj {
    rgw_bucket {
      "benchmark-tenant", "benchmark-bucket", "benchmark-instance"
    },
    rgw_obj_key {
      "benchmark-object-with-a-non-small-string-name",
      "benchmark-version-instance",
      {}
    }
  };

  return object;
}

const data::object_identity& benchmark_identity()
{
  static const auto identity = bridge::object_identity_for(
    benchmark_object().bucket, benchmark_object().key);

  return identity;
}

auto& benchmark_chunks()
{
  static auto chunks = [] {
    std::array<buffer::list, 64> result;

    for (auto& chunk : result) {
      chunk.append(std::string(benchmark_chunk_bytes, 'x'));
    }

    return result;
  }();

  return chunks;
}

std::uint64_t write_fingerprint(
  const write_observation& observation,
  const data::object_identity& object,
  const std::string_view etag,
  const std::uint64_t size)
{
  return observation.process_calls * 101u +
         observation.bytes * 103u +
         std::size(object.bucket.tenant) * 107u +
         std::size(object.bucket.name) * 109u +
         std::size(object.bucket.instance) * 113u +
         std::size(object.name) * 127u +
         std::size(object.instance) * 131u +
         std::size(etag) * 137u +
         size * 139u +
         observation.prepared * 149u +
         observation.completed * 151u;
}

// The in-memory leaf observes processing and completion while retaining
// the writer ownership, dispatch, argument, and result contracts:
class memory_sal_writer final : public rgw::sal::Writer {
  write_observation& observation;
  rgw_obj object;

 public:
  memory_sal_writer(write_observation& observation, rgw_obj object)
    : observation(observation), object(std::move(object))
  {
  }

  [[gnu::noinline]] int prepare(optional_yield) override
  {
    observation.prepared = true;
    return 0;
  }

  [[gnu::noinline]] int process(
    buffer::list&& input, const std::uint64_t) override
  {
    ++observation.process_calls;
    observation.bytes += input.length();
    return 0;
  }

  [[gnu::noinline]] int complete(
    const std::size_t,
    const std::string&,
    ceph::real_time *mtime,
    ceph::real_time,
    std::map<std::string, buffer::list>&,
    const std::optional<rgw::cksum::Cksum>&,
    ceph::real_time,
    const char *,
    const char *,
    const std::string *,
    rgw_zone_set *,
    bool *canceled,
    const req_context&,
    const std::uint32_t) override
  {
    observation.completed = true;
    *mtime = {};

    if (canceled) {
      *canceled = false;
    }

    return 0;
  }
};

struct memory_salad_write_state final {
  write_observation& observation;
  rgw_obj object;
  std::string etag;

  memory_salad_write_state(write_observation& observation, rgw_obj object)
    : observation(observation),
      object(std::move(object))
  {
    observation.prepared = true;
  }
};

// This has the same move-only PIMPL, DataProcessor, and typed-completion shape
// as the native SALAD write session while substituting only its RADOS leaf:
class memory_salad_write_session final : public rgw::DataProcessor {
  std::unique_ptr<memory_salad_write_state> state;

 public:
  memory_salad_write_session(write_observation& observation, rgw_obj object)
    : state(std::make_unique<memory_salad_write_state>(
        observation, std::move(object)))
  {
  }

  memory_salad_write_session(memory_salad_write_session&&) noexcept = default;
  memory_salad_write_session(const memory_salad_write_session&) = delete;

  memory_salad_write_session& operator=(
    memory_salad_write_session&&) noexcept = default;
  memory_salad_write_session& operator=(
    const memory_salad_write_session&) = delete;

  [[gnu::noinline]] int process(
    buffer::list&& input, const std::uint64_t) override
  {
    ++state->observation.process_calls;
    state->observation.bytes += input.length();
    return 0;
  }

  [[gnu::noinline]] operation::object_write_result complete(
    const integration::rados_object_write_completion& completion) &&
  {
    state->observation.completed = true;
    state->etag = completion.etag;

    return operation::object_write_receipt {
      .object = bridge::object_identity_for(std::move(state->object)),
      .mtime = {},
      .etag = std::move(state->etag),
      .size = completion.size,
      .disposition = operation::object_write_disposition::committed,
      .post_commit_error = std::nullopt
    };
  }
};

[[gnu::noinline]] std::unique_ptr<rgw::sal::Writer> prepare_sal_write(
  write_observation& observation)
{
  return std::make_unique<memory_sal_writer>(
    observation, benchmark_object());
}

[[gnu::noinline]] std::optional<memory_salad_write_session>
prepare_salad_write(write_observation& observation)
{
  return std::optional<memory_salad_write_session> {
    std::in_place, observation, benchmark_object()
  };
}

[[gnu::noinline]] void process_chunks(
  rgw::DataProcessor& processor, const std::size_t count)
{
  auto& input = benchmark_chunks();

  // Both sinks only inspect the supplied rvalue reference; reuse prepared chunks:
  for (auto index = 0uz; index < count; ++index) {
    std::ignore = processor.process(std::move(input[index]),
                                    index * benchmark_chunk_bytes);
  }

  std::ignore = processor.process({}, count * benchmark_chunk_bytes);
}

[[gnu::noinline]] std::uint64_t run_sal_write(const std::size_t chunks)
{
  write_observation observation;
  auto writer = prepare_sal_write(observation);
  std::ignore = writer->prepare(null_yield);
  process_chunks(*writer, chunks);

  auto attrs = std::map<std::string, buffer::list> {};
  const auto checksum = std::optional<rgw::cksum::Cksum> {};
  const auto context = req_context {
    .dpp = nullptr,
    .y = null_yield,
    .span = nullptr
  };
  auto mtime = ceph::real_time {};
  auto canceled = false;
  const auto size = chunks * benchmark_chunk_bytes;
  const auto result = writer->complete(
    size, benchmark_etag, &mtime, {}, attrs, checksum, {}, nullptr, nullptr,
    nullptr, nullptr, &canceled, context, rgw::sal::FLAG_LOG_OP);

  if (0 != result || canceled) {
    return 0;
  }

  return write_fingerprint(
    observation, benchmark_identity(), benchmark_etag, size);
}

[[gnu::noinline]] std::uint64_t run_salad_write(const std::size_t chunks)
{
  write_observation observation;
  auto session = prepare_salad_write(observation);
  process_chunks(*session, chunks);

  auto attrs = std::map<std::string, buffer::list> {};
  const auto checksum = std::optional<rgw::cksum::Cksum> {};
  const auto context = req_context {
    .dpp = nullptr,
    .y = null_yield,
    .span = nullptr
  };
  const auto size = chunks * benchmark_chunk_bytes;
  const auto completion = integration::rados_object_write_completion {
    .attrs = attrs,
    .checksum = checksum,
    .context = context,
    .etag = benchmark_etag,
    .user_data = std::nullopt,
    .if_match = nullptr,
    .if_none_match = nullptr,
    .set_mtime = {},
    .delete_at = {},
    .size = size,
    .log_operation = true
  };
  auto result = std::move(*session).complete(completion);

  if (!result) {
    return 0;
  }

  return write_fingerprint(
    observation, result->object, result->etag, result->size);
}

class manifest_benchmark_fixture final {
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  rgw_bucket bucket {
    "benchmark-tenant", "benchmark-bucket", "benchmark-instance"
  };
  rgw_obj object {
    bucket,
    rgw_obj_key {
      "benchmark-object-with-a-non-small-string-name",
      "benchmark-version-instance",
      {}
    }
  };
  rgw_placement_rule placement {"default-placement", "STANDARD"};

  int generate(RGWObjManifest& manifest, const std::uint64_t object_size)
  {
    manifest.set_trivial_rule(
      manifest_stripe_bytes, manifest_stripe_bytes);
    rgw::object_layout::mutator layout;

    if (const auto result = layout.start(
          context, manifest, placement, std::nullopt, bucket, object);
        0 != result) {
      return result;
    }

    auto offset = std::uint64_t {0};

    while (offset < object_size) {
      offset = std::min(
        object_size, offset + layout.stripe_capacity());

      if (const auto result = layout.advance(offset); 0 != result) {
        return result;
      }
    }

    return 0;
  }

  static std::uint64_t fingerprint(const RGWObjManifest& manifest)
  {
    return manifest.get_obj_size() * 3u +
           manifest.get_head_size() * 5u +
           manifest.has_tail() * 7u;
  }

 public:
  [[gnu::noinline]] std::uint64_t build(const std::uint64_t object_size)
  {
    RGWObjManifest manifest;

    return 0 == generate(manifest, object_size)
      ? fingerprint(manifest)
      : 0;
  }

  RGWObjManifest make_manifest(const std::uint64_t object_size)
  {
    RGWObjManifest manifest;

    if (0 != generate(manifest, object_size)) {
      throw std::runtime_error {"could not construct benchmark manifest"};
    }

    return manifest;
  }

  static buffer::list serialize_manifest(const RGWObjManifest& manifest)
  {
    buffer::list encoded;
    ::encode(manifest, encoded);

    return encoded;
  }

  static RGWObjManifest deserialize_manifest(const buffer::list& encoded)
  {
    RGWObjManifest manifest;
    auto input = std::cbegin(encoded);

    ::decode(manifest, input);

    return manifest;
  }

  static std::size_t stripe_count(const RGWObjManifest& manifest)
  {
    auto count = 0uz;
    const auto end = manifest.obj_end(nullptr);

    for (auto current = manifest.obj_begin(nullptr);
         current != end; ++current) {
      ++count;
    }

    return count;
  }
};

} // namespace

TEST_CASE("SAL and SALAD in-memory write fixtures are equivalent",
          "[rgw][salad][write-machinery]")
{
  for (const auto chunks : {0uz, 1uz, 64uz}) {
    CAPTURE(chunks);
    CHECK(run_sal_write(chunks) == run_salad_write(chunks));
  }

  manifest_benchmark_fixture fixture;
  CHECK(0 != fixture.build(mebibyte));
  CHECK(0 != fixture.build(9 * mebibyte));
}

TEST_CASE("RADOS object-layout fixtures cover storage boundaries",
          "[rgw][salad][write-machinery][manifest]")
{
  struct manifest_case final {
    std::uint64_t bytes;
    std::size_t stripes;
    bool has_tail;
  };

  constexpr std::array cases {
    manifest_case {0, 0, false},
    manifest_case {manifest_stripe_bytes - 1, 1, false},
    manifest_case {manifest_stripe_bytes, 1, false},
    manifest_case {1 + manifest_stripe_bytes, 2, true},
    manifest_case {2 * manifest_stripe_bytes, 2, true},
    manifest_case {16 * manifest_stripe_bytes, 16, true},
    manifest_case {64 * manifest_stripe_bytes, 64, true}
  };

  manifest_benchmark_fixture fixture;
  std::optional<std::size_t> implicit_encoded_bytes;
  std::optional<unsigned> implicit_encoded_buffers;

  for (const auto [bytes, stripes, has_tail] : cases) {
    CAPTURE(bytes, stripes, has_tail);
    const auto manifest = fixture.make_manifest(bytes);
    const auto encoded = fixture.serialize_manifest(manifest);
    const auto decoded = fixture.deserialize_manifest(encoded);
    const auto expected_encoded_bytes = implicit_encoded_bytes.value_or(
      encoded.length());
    const auto expected_encoded_buffers = implicit_encoded_buffers.value_or(
      encoded.get_num_buffers());

    CHECK(bytes == decoded.get_obj_size());
    CHECK(std::min(bytes, manifest_stripe_bytes) == decoded.get_head_size());
    CHECK(has_tail == decoded.has_tail());
    CHECK(stripes == fixture.stripe_count(decoded));
    CHECK(expected_encoded_bytes == encoded.length());
    CHECK(expected_encoded_buffers == encoded.get_num_buffers());

    implicit_encoded_bytes = expected_encoded_bytes;
    implicit_encoded_buffers = expected_encoded_buffers;

    const rgw::object_layout::accessor layout {decoded};
    auto native = decoded.obj_begin(nullptr);

    for (const auto position : layout) {
      REQUIRE(native != decoded.obj_end(nullptr));
      CHECK(native.get_stripe_ofs() == position.logical_first);
      CHECK(native.get_stripe_size() == position.length);
      CHECK(native.location_ofs() == position.physical_first);
      ++native;
    }

    CHECK(native == decoded.obj_end(nullptr));
    if (0 != bytes) {
      const std::array offsets {
        std::uint64_t {0},
        std::min(bytes - 1, manifest_stripe_bytes - 1),
        bytes - 1
      };

      for (const auto offset : offsets) {
        const auto expected = decoded.obj_find(nullptr, offset);
        const auto actual = *layout.find(offset);

        CHECK(expected.get_stripe_ofs() == actual.logical_first);
        CHECK(expected.get_stripe_size() == actual.length);
        CHECK(expected.location_ofs() == actual.physical_first);
      }
    }
  }
}

TEST_CASE("SALAD object layout represents objects without a durable manifest",
          "[rgw][salad][write-machinery][manifest]")
{
  const rgw::object_layout::accessor empty {0};
  const rgw::object_layout::accessor layout {10};
  const auto first = *std::begin(layout);
  const auto found = *layout.find(7);
  const auto borrowed = std::ranges::begin(
    rgw::object_layout::accessor {10});

  CHECK((rgw::object_layout::extent {0, 0, 10} == first));
  CHECK(first == found);
  CHECK(first == *borrowed);
  CHECK_FALSE(std::begin(layout).location().has_value());
  CHECK(std::begin(empty) == std::end(empty));
  CHECK(layout.find(10) == std::end(layout));
  CHECK(layout.find(11) == std::end(layout));

  auto end = std::begin(layout);
  ++end;
  CHECK(end == std::end(layout));
}

TEST_CASE("SALAD object layout preserves native explicit extents",
          "[rgw][salad][write-machinery][manifest]")
{
  rgw_bucket bucket {
    "benchmark-tenant", "benchmark-bucket", "benchmark-instance"
  };
  auto parts = std::map<std::uint64_t, RGWObjManifestPart> {};
  auto& first_part = parts[0];
  first_part.loc = rgw_obj {bucket, "first"};
  first_part.loc_ofs = 17;
  first_part.size = 4;

  auto& second_part = parts[4];
  second_part.loc = rgw_obj {bucket, "second"};
  second_part.loc_ofs = 29;
  second_part.size = 6;

  RGWObjManifest manifest;
  manifest.set_explicit(10, parts);
  const rgw::object_layout::accessor layout {manifest};
  const auto first_position = std::begin(layout);
  const auto second_position = layout.find(7);
  const auto first = *first_position;
  const auto second = *second_position;
  const auto first_location = first_position.location()->get().get_head_obj();
  const auto second_location = second_position.location()->get().get_head_obj();
  const auto borrowed = std::ranges::begin(
    rgw::object_layout::accessor {manifest});

  CHECK((rgw::object_layout::extent {0, 17, 4} == first));
  CHECK(first == *borrowed);
  REQUIRE(first_location);
  CHECK("first" == first_location->key.name);
  CHECK((rgw::object_layout::extent {4, 29, 6} == second));
  REQUIRE(second_location);
  CHECK("second" == second_location->key.name);
}

TEST_CASE("RADOS object layout names ordinary and multipart extents",
          "[rgw][salad][write-machinery][manifest]")
{
  rgw_bucket bucket {
    "benchmark-tenant", "benchmark-bucket", "benchmark-instance"
  };
  const auto object = rgw_obj {
    bucket,
    rgw_obj_key {"object", "version", {}}
  };
  const rgw_placement_rule placement {"default-placement", "STANDARD"};
  RGWObjManifest ordinary;
  ordinary.set_trivial_rule(4, 4);
  ordinary.set_prefix("ordinary-");
  ordinary.set_head(placement, object, 4);
  ordinary.set_tail_placement(placement, bucket);
  ordinary.set_tail_instance(object.key.instance);

  const auto head = rgw::object_layout::location(
    ordinary, 0, 0, 0).get_head_obj();
  const auto tail = rgw::object_layout::location(
    ordinary, 0, 1, 4).get_head_obj();

  REQUIRE(head);
  CHECK(object == *head);
  REQUIRE(tail);
  CHECK("ordinary-1" == tail->key.name);
  CHECK(RGW_OBJ_NS_SHADOW == tail->key.ns);
  CHECK("version" == tail->key.instance);

  RGWObjManifest multipart;
  multipart.set_multipart_part_rule(4, 2);
  multipart.set_prefix("multipart");
  multipart.set_head(placement, object, 0);
  multipart.set_tail_placement(placement, bucket);
  multipart.set_tail_instance(object.key.instance);

  const auto first = rgw::object_layout::location(
    multipart, 2, 0, 0).get_head_obj();
  const auto second = rgw::object_layout::location(
    multipart, 2, 1, 4, "replacement").get_head_obj();

  REQUIRE(first);
  CHECK("multipart.2" == first->key.name);
  CHECK(RGW_OBJ_NS_MULTIPART == first->key.ns);
  REQUIRE(second);
  CHECK("replacement.2_1" == second->key.name);
  CHECK(RGW_OBJ_NS_SHADOW == second->key.ns);
}

TEST_CASE("RADOS object layout reuses a selection across head and tail positions",
          "[rgw][salad][write-machinery][manifest]")
{
  const rgw_bucket head_bucket {"head-tenant", "head-bucket", "head-bucket-instance"};
  const rgw_bucket tail_bucket {"tail-tenant", "tail-bucket", "tail-bucket-instance"};
  const rgw_placement_rule head_placement {"head-placement", "STANDARD"};
  const rgw_placement_rule tail_placement {"tail-placement", "COLD"};
  auto head = rgw_obj {
    head_bucket, rgw_obj_key {"head-object-with-a-long-name", "head-version-instance", {}}
  };
  head.in_extra_data = true;
  head.index_hash_source = "head-index-hash-source";

  RGWObjManifest manifest;
  manifest.set_trivial_rule(4, 4);
  manifest.set_prefix("tail-object-with-a-long-prefix_");
  manifest.set_head(head_placement, head, 4);
  manifest.set_tail_placement(tail_placement, tail_bucket);
  manifest.set_tail_instance("tail-version-instance");
  manifest.set_obj_size(12);

  const auto snapshot = [](const rgw_obj_select& selected) {
    JSONFormatter formatter;
    formatter.open_object_section("location");
    selected.dump(&formatter);
    formatter.close_section();

    std::ostringstream output;
    formatter.flush(output);

    return std::move(output).str();
  };

  auto position = manifest.obj_begin(nullptr);
  const auto saved_head = position.get_location().get_head_obj();
  REQUIRE(saved_head);

  for (const auto offset : {0u, 4u, 8u, 0u, 8u, 4u}) {
    position.seek(offset);

    const auto expected_object = 0 == offset ? head : rgw_obj {
      tail_bucket,
      rgw_obj_key {
        "tail-object-with-a-long-prefix_" + std::to_string(offset / 4),
        "tail-version-instance", RGW_OBJ_NS_SHADOW
      }
    };
    rgw_obj_select expected {expected_object};
    expected.set_placement_rule(0 == offset ? head_placement : tail_placement);

    const auto& actual = position.get_location();
    const auto object = actual.get_head_obj();
    REQUIRE(object);
    CHECK(snapshot(expected) == snapshot(actual));
    CHECK(expected_object.in_extra_data == object->in_extra_data);
    CHECK(expected_object.index_hash_source == object->index_hash_source);
    CHECK(std::addressof(actual) == std::addressof(position.get_location()));
  }

  CHECK(head == *saved_head);
  CHECK(head.in_extra_data == saved_head->in_extra_data);
  CHECK(head.index_hash_source == saved_head->index_hash_source);
}

TEST_CASE("RADOS object-layout construction only advances",
          "[rgw][salad][write-machinery][manifest]")
{
  CephContext context {CEPH_ENTITY_TYPE_CLIENT};
  rgw_bucket bucket {
    "benchmark-tenant", "benchmark-bucket", "benchmark-instance"
  };
  const rgw_obj object {bucket, "object"};
  const rgw_placement_rule placement {"default-placement", "STANDARD"};
  RGWObjManifest manifest;
  manifest.set_trivial_rule(4, 4);
  rgw::object_layout::mutator layout;

  REQUIRE(0 == layout.start(
    context, manifest, placement, std::nullopt, bucket, object));
  REQUIRE(0 == layout.advance(8));
  CHECK(-EINVAL == layout.advance(4));
}
