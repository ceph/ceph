#include "render/direct_object.h"
#include "operation/direct_bucket.h"
#include "codec/direct_bucket.h"
#include "codec/publication.h"
#include "codec/payload.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <string>

namespace direct = rgw::salad::direct;
namespace pub = rgw::salad::publication;
namespace payload = rgw::salad::payload;

namespace {

direct::bucket_binding binding()
{
  direct::bucket_binding value {
    .bucket = {.tenant = "tenant", .name = "bucket", .instance = "instance"},
    .cluster_fsid = "7e8384c0-ada7-46ca-972c-34b3defd64b0", .metadata_pool = 7,
    .storage = {17, 8, {}}};
  value.storage.ns = "salad-direct-v1/" + direct::scope_identity(value);

  return value;
}

} // anonymous namespace

TEST_CASE("Direct bucket bindings own an explicit backend and physical scope",
  "[salad][direct-bucket]")
{
  auto value = binding();
  REQUIRE(direct::has_valid_fields(value));
  CHECK_FALSE(fmt::format("{}", direct::object_snapshot {value, "object", 17}).empty());
  // Independently encoded as LE u32-sized strings, u8 backend and signed LE i64 pools:
  CHECK("d46f3f20accbeb8e0d450483fd25b32d7c633bb5533dd3f94da709e8b2ad9270" ==
    direct::scope_identity(value));
  CHECK(value == direct::unpack<direct::bucket_binding>(direct::pack(value)));
  value.backend = direct::catalog_backend::foundationdb;
  CHECK_FALSE(direct::has_valid_fields(value));
  value.metadata_pool = -1;
  value.storage.ns = "salad-direct-v1/" + direct::scope_identity(value);
  CHECK(direct::has_valid_fields(value));
  value.storage.ns += "-other";
  CHECK_FALSE(direct::has_valid_fields(value));
  value = binding();
  value.bucket.instance = "name:instance";
  CHECK_FALSE(direct::has_valid_fields(value));
  value = binding();
  value.bucket.tenant = "tenant:other";
  value.storage.ns = "salad-direct-v1/" + direct::scope_identity(value);
  CHECK_FALSE(direct::has_valid_fields(value));
  value = binding();
  value.bucket.name = "bucket/other";
  value.storage.ns = "salad-direct-v1/" + direct::scope_identity(value);
  CHECK_FALSE(direct::has_valid_fields(value));
  value = binding();
  value.backend = static_cast<direct::catalog_backend>(255);
  CHECK_FALSE(direct::has_valid_fields(value));
}

TEST_CASE("Bucket profile frames retain opaque native information without reinterpretation",
  "[salad][direct-bucket]")
{
  const auto profile = binding();
  const std::string native {"native\0bytes", 12};
  const direct::bucket_envelope envelope {profile, native};
  const auto encoded = direct::pack(profile, native);
  CHECK(encoded == direct::pack(envelope));
  CHECK(envelope == direct::unpack<direct::bucket_envelope>(encoded));
  CHECK_THROWS(direct::unpack<direct::bucket_binding>(encoded));
  CHECK_THROWS(pub::unpack<pub::descriptor>(encoded));
  CHECK_THROWS(payload::unpack<payload::ownership>(encoded));
  CHECK_THROWS(direct::pack(profile, ""));
  CHECK_THROWS(direct::pack(profile, std::string(1 + direct::maximum_native_info_bytes, 'x')));

  for (auto length = 0uz; length < encoded.size(); ++length) {
    CHECK_THROWS(direct::unpack<direct::bucket_envelope>(
      std::string_view {encoded}.substr(0, length)));
  }
  auto invalid = encoded;
  invalid.push_back(0);
  CHECK_THROWS(direct::unpack<direct::bucket_envelope>(invalid));
  invalid = encoded;
  invalid[2] = 2;
  CHECK_THROWS(direct::unpack<direct::bucket_envelope>(invalid));
  invalid = encoded;
  invalid[4] ^= 1;
  CHECK_THROWS(direct::unpack<direct::bucket_envelope>(invalid));
}

TEST_CASE("Immutable bucket identity determines exclusive catalog and body scope",
  "[salad][direct-bucket]")
{
  const auto original = binding();
  auto changed = original;
  switch (GENERATE(0, 1, 2, 3, 4, 5, 6)) {
  case 0: changed.bucket.tenant += "other"; break;
  case 1: changed.bucket.name += "other"; break;
  case 2: changed.bucket.instance += "other"; break;
  case 3: changed.cluster_fsid += "other"; break;
  case 4: changed.metadata_pool += 1; break;
  case 5: changed.storage.pool += 1; break;
  case 6:
    changed.backend = direct::catalog_backend::foundationdb;
    changed.metadata_pool = -1;
    break;
  }
  CHECK(direct::scope_identity(original) != direct::scope_identity(changed));
  CHECK_FALSE(direct::has_valid_fields(changed));
  changed.storage.ns = "salad-direct-v1/" + direct::scope_identity(changed);
  CHECK(direct::has_valid_fields(changed));
  changed.storage.generation += 1;
  CHECK(direct::has_valid_fields(changed));
}
