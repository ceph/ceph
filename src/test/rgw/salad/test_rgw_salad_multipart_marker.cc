// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <cstdint>
#include <limits>
#include <random>
#include <string>
#include <string_view>

#include <catch2/catch_test_macros.hpp>

#include "common/armor.h"
#include "rgw_multipart_marker.h"

namespace multipart = rgw::multipart;

namespace {

auto armored_payload(const std::string_view payload) -> std::string
{
    std::string encoded((payload.size() + 2) / 3 * 4, '\0');
    const auto count = ::ceph_armor(
        encoded.data(), encoded.data() + encoded.size(),
        payload.data(), payload.data() + payload.size());
    REQUIRE(0 <= count);
    encoded.resize(count);
    while (encoded.ends_with('=')) {
        encoded.pop_back();
    }
    std::ranges::replace(encoded, '+', '-');
    std::ranges::replace(encoded, '/', '_');

    return std::string {multipart::continuation_prefix} + encoded;
}

auto continuation_from(const std::string_view key, const std::string_view token)
    -> multipart::upload_continuation
{
    const auto parsed = multipart::parse_upload_marker(key, token);
    REQUIRE(parsed.has_value());
    const auto continuation = std::get_if<multipart::upload_continuation>(&*parsed);
    REQUIRE(nullptr != continuation);

    return *continuation;
}

} // anonymous namespace

TEST_CASE("Multipart marker alternatives preserve direct selection meanings",
          "[rgw][salad][multipart][marker]")
{
    for (const auto id : {"", "2~raw", "MPUv1.!invalid", "MPUv2."}) {
        const auto parsed = multipart::parse_upload_marker({}, id);
        REQUIRE(parsed.has_value());
        CHECK(std::holds_alternative<multipart::listing_start>(*parsed));
    }
    const auto key_only = multipart::parse_upload_marker("key", {});
    REQUIRE(key_only.has_value());
    REQUIRE(std::holds_alternative<multipart::key_marker>(*key_only));
    CHECK("key" == std::get<multipart::key_marker>(*key_only).key);
    for (const auto id : {"2~raw", "2/old", "unknown", "MPUv1_raw", "MPUv1",
                          "mpuv1.payload", "MPUv0.", "MPUv01.payload", ".mpu1_draft"}) {
        const auto parsed = multipart::parse_upload_marker("key", id);
        REQUIRE(parsed.has_value());
        REQUIRE(std::holds_alternative<multipart::upload_id_selection>(*parsed));
        const auto& selected = std::get<multipart::upload_id_selection>(*parsed);
        CHECK("key" == selected.key);
        CHECK(id == selected.upload_id);
    }
    for (const auto id : {"MPUv1.", "MPUv2.", "MPUv9999999999999999999999999999."}) {
        const auto parsed = multipart::parse_upload_marker("key", id);
        REQUIRE_FALSE(parsed.has_value());
        CHECK(-EINVAL == parsed.error());
    }
}

TEST_CASE("Multipart continuation matches the retained independent wire vectors",
          "[rgw][salad][multipart][marker][codec]")
{
    struct wire_vector final
    {
        std::uint64_t time;
        std::string id;
        std::optional<std::string> raw;
        bool inclusive;
        std::string_view token;
    };
    // Retained phase379 vectors; these are wire examples, not a service oracle.
    for (const auto& example : std::array {
        wire_vector {1'761'000'000'000'000'000ULL, "2~" + std::string(32, 'z'),
            std::nullopt, false,
            "MPUv1.ABhwVCt5doAAAAAAIjJ-enp6enp6enp6enp6enp6enp6enp6enp6enp6enp6eno"},
        wire_vector {1'761'000'000'000'000'000ULL, "2~" + std::string(32, 'z'),
            "2~" + std::string(32, 'b'), false,
            "MPUv1.AhhwVCt5doAAAAAAIjJ-enp6enp6enp6enp6enp6enp6enp6enp6enp6enp6enoAAAAiMn5iYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYmJiYg"},
        wire_vector {0, "2/" + std::string(32, 'a'), std::nullopt, true,
            "MPUv1.AQAAAAAAAAAAAAAAIjIvYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE"},
        wire_vector {std::numeric_limits<std::uint64_t>::max(),
            "2~" + std::string(32, 'z'), std::nullopt, false,
            "MPUv1.AP__________AAAAIjJ-enp6enp6enp6enp6enp6enp6enp6enp6enp6enp6eno"}
    }) {
        const multipart::upload_continuation original {
            .key = "key",
            .initiated_ns = example.time,
            .upload_id = example.id,
            .inclusive = example.inclusive,
            .raw_id_bound = example.raw
        };
        const auto encoded = multipart::encode_upload_continuation(original, 4096);
        REQUIRE(encoded.has_value());
        CHECK(example.token == *encoded);
        CHECK((original == continuation_from("key", example.token)));
    }
}

TEST_CASE("Multipart continuation rejects malformed fields and noncanonical armor",
          "[rgw][salad][multipart][marker][codec]")
{
    std::string payload(13, '\0');
    const auto valid = armored_payload(payload);
    CHECK(std::empty(continuation_from("key", valid).upload_id));
    for (const auto suffix : {"=", "==", "!", " ", "\n", ".", "+", "/", "%00"}) {
        const auto parsed = multipart::parse_upload_marker("key", valid + suffix);
        REQUIRE_FALSE(parsed.has_value());
        CHECK(-EINVAL == parsed.error());
    }
    for (const auto byte : {'\0', '\t', '\n', '+', '/', '%', '.'}) {
        auto invalid = valid;
        invalid.insert(multipart::continuation_prefix.size() + 1, 1, byte);
        CHECK_FALSE(multipart::parse_upload_marker("key", invalid).has_value());
    }
    for (const bool second_byte : {false, true}) {
        auto bytes = payload;
        if (second_byte) {
            bytes[12] = 1;
            bytes.push_back('x');
        }
        auto invalid = armored_payload(bytes);
        REQUIRE(multipart::parse_upload_marker("key", invalid).has_value());
        ++invalid.back(); // Both examples have unused bits and end in a letter.
        CHECK_FALSE(multipart::parse_upload_marker("key", invalid).has_value());
    }
    for (std::size_t length = 0; 13 > length; ++length) {
        const auto invalid = armored_payload(std::string(length, '\0'));
        CHECK_FALSE(multipart::parse_upload_marker("key", invalid).has_value());
    }
    SECTION("Unknown flags") {
        payload[0] = 4;
        CHECK_FALSE(multipart::parse_upload_marker("key", armored_payload(payload)).has_value());
    }
    SECTION("An oversized claimed ID is rejected before its allocation") {
        std::fill(std::begin(payload) + 9, std::end(payload), '\xFF');
        CHECK_FALSE(multipart::parse_upload_marker("key", armored_payload(payload)).has_value());
    }
    SECTION("A flagged residual must include its length") {
        payload[0] = 2;
        CHECK_FALSE(multipart::parse_upload_marker("key", armored_payload(payload)).has_value());
    }
    SECTION("Trailing bytes do not become another field") {
        payload.push_back('x');
        CHECK_FALSE(multipart::parse_upload_marker("key", armored_payload(payload)).has_value());
    }
}

TEST_CASE("Multipart continuation honors request size bounds without a new ID limit",
          "[rgw][salad][multipart][marker][codec]")
{
    multipart::upload_continuation original {
        .key = "key", .upload_id = "2~" + std::string(32, 'a')
    };
    const auto encoded = multipart::encode_upload_continuation(original, 4096);
    REQUIRE(encoded.has_value());
    CHECK(69 == encoded->size());
    CHECK(multipart::encode_upload_continuation(original, encoded->size()).has_value());
    const auto short_budget = multipart::encode_upload_continuation(original, encoded->size() - 1);
    REQUIRE_FALSE(short_budget.has_value());
    CHECK(-E2BIG == short_budget.error());
    original.upload_id.assign(32'768, 'x');
    original.raw_id_bound.emplace(32'768, 'y');
    CHECK_FALSE(multipart::encode_upload_continuation(original, 80).has_value());
    const auto large = multipart::encode_upload_continuation(original, 100'000);
    REQUIRE(large.has_value());
    CHECK((original == continuation_from("key", *large)));
    original.key.clear();
    const auto missing_key = multipart::encode_upload_continuation(original, 100'000);
    REQUIRE_FALSE(missing_key.has_value());
    CHECK(-EINVAL == missing_key.error());
}

TEST_CASE("Multipart continuation is independent of its paired key and owns decoded state",
          "[rgw][salad][multipart][marker][codec]")
{
    multipart::upload_continuation original {
        .key = "first-key", .initiated_ns = 17, .upload_id = "cut",
        .raw_id_bound = "bound"
    };
    auto encoded = multipart::encode_upload_continuation(original, 4096);
    REQUIRE(encoded.has_value());
    original.key = "other-key";
    const auto rebased = multipart::encode_upload_continuation(original, 4096);
    REQUIRE(rebased.has_value());
    CHECK(*encoded == *rebased);
    auto decoded = continuation_from(original.key, *encoded);
    original.key.clear();
    encoded->clear();
    CHECK("other-key" == decoded.key);
    CHECK("cut" == decoded.upload_id);
    REQUIRE(decoded.raw_id_bound.has_value());
    CHECK("bound" == *decoded.raw_id_bound);
}

TEST_CASE("Multipart continuation round trips every flag combination and binary field bytes",
          "[rgw][salad][multipart][marker][codec]")
{
    std::mt19937_64 random {0xB4};
    const auto bytes = [&random](const std::size_t length) {
        std::string value(length, '\0');
        std::ranges::generate(value, [&random] {
            return std::bit_cast<char>(static_cast<std::uint8_t>(random()));
        });
        return value;
    };
    for (std::size_t length = 0; 128 > length; ++length) {
        for (const auto flags : {0, 1, 2, 3}) {
            multipart::upload_continuation original {
                .key = "key/λ",
                .initiated_ns = random(),
                .upload_id = bytes(length),
                .inclusive = 0 != (flags & 1)
            };
            if (flags & 2) {
                original.raw_id_bound = bytes(127 - length);
            }
            const auto encoded = multipart::encode_upload_continuation(original, 4096);
            REQUIRE(encoded.has_value());
            CHECK((original == continuation_from(original.key, *encoded)));
        }
    }
}

TEST_CASE("Continuation request budgets preserve paths and unrelated query fields",
          "[rgw][salad][multipart][marker][budget]")
{
    constexpr auto syntax = std::string_view {"?key-marker=&upload-id-marker="}.size();
    for (const auto target : {"/bucket", "/bucket?key-marker=old&upload-id-marker=old"}) {
        CHECK(200 - std::string_view {"/bucket"}.size() - syntax ==
              multipart::continuation_request_budget(target, 200));
    }
    CHECK(200 - std::string_view {"/bucket"}.size() - syntax -
          std::string_view {"&uploads&prefix=a%20b&max-uploads=2"}.size() ==
          multipart::continuation_request_budget(
              "/bucket?uploads&key-marker=old&prefix=a%20b&upload-id-marker=old&max-uploads=2", 200));
    CHECK(200 - 7 - syntax - std::string_view {"&&prefix=a&prefix=b&"}.size() ==
          multipart::continuation_request_budget("/bucket?&prefix=a&prefix=b&", 200));
    CHECK(200 - 7 - syntax - std::string_view {"&key%2Dmarker=old"}.size() ==
          multipart::continuation_request_budget("/bucket?key%2Dmarker=old", 200));
    CHECK(0 == multipart::continuation_request_budget("/bucket", 0));
    CHECK(0 == multipart::continuation_request_budget("/bucket", 6));
    CHECK(0 == multipart::continuation_request_budget("/bucket", 7 + syntax - 1));
    CHECK(0 == multipart::continuation_request_budget("/bucket?prefix=" + std::string(200, 'x'), 200));
}
