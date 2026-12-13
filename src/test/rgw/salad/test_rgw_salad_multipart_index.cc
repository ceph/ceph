#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <limits>
#include <random>
#include <string>
#include <tuple>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include "driver/rados/rgw_multipart_index.h"
#include "rgw_multipart_meta_filter.h"
#include "services/svc_tier_rados.h"

namespace multipart = rgw::multipart;

TEST_CASE("Multipart candidate bytes follow independent logical tuple order",
          "[rgw][multipart][index]")
{
    using position = std::tuple<std::string, std::uint64_t, std::string>;
    std::vector<position> positions;
    const std::array keys {std::string {}, std::string {"a"}, std::string {"a."},
        std::string {"a\0", 2}, std::string {"a\0\xFF", 3}, std::string {"a/λ"},
        std::string {"\xFF", 1}};
    for (const auto& object : keys) {
        for (const auto timestamp_ns : {std::uint64_t {0}, std::uint64_t {1}, UINT64_MAX}) {
            for (const auto& id : keys) {
                positions.emplace_back(object, timestamp_ns, id);
            }
        }
    }
    std::mt19937_64 random {0xB400};
    const auto bytes = [&random] {
        std::string value(random() % 48, '\0');
        std::ranges::generate(value, [&random] {
            return std::bit_cast<char>(static_cast<std::uint8_t>(random()));
        });
        return value;
    };
    for (unsigned count = 0; 1024 > count; ++count) {
        positions.emplace_back(bytes(), random(), bytes());
    }
    std::ranges::sort(positions);
    std::vector<std::pair<std::string, position>> encoded;
    for (const auto& [object, timestamp_ns, id] : positions) {
        const auto key = multipart::encode_upload_order(object, timestamp_ns, id);
        REQUIRE(key.has_value());
        CHECK(key->starts_with(multipart::ordered_upload_prefix));
        const auto decoded = multipart::decode_upload_order(*key);
        REQUIRE(decoded.has_value());
        CHECK((std::tuple {decoded->key, decoded->initiated_ns, decoded->upload_id} ==
               std::tuple {object, timestamp_ns, id}));
        encoded.emplace_back(*key, position {object, timestamp_ns, id});
    }
    std::ranges::sort(encoded);
    for (std::size_t index = 0; positions.size() > index; ++index) {
        CHECK((positions[index] == encoded[index].second));
    }
}

TEST_CASE("Multipart candidate decoding rejects a different or incomplete native schema",
          "[rgw][multipart][index]")
{
    const auto encoded = multipart::encode_upload_order("key", 17, "2~id");
    REQUIRE(encoded.has_value());
    for (std::size_t length = 0; encoded->size() > length; ++length) {
        CHECK_FALSE(multipart::decode_upload_order(std::string_view {*encoded}.substr(0, length)).has_value());
    }
    CHECK_FALSE(multipart::decode_upload_order(*encoded + '\0').has_value());
    auto other_space = *encoded;
    other_space[4] = '9';
    CHECK_FALSE(multipart::decode_upload_order(other_space).has_value());
    auto invalid_time = *encoded;
    const auto timestamp = invalid_time.find("0000000000000011");
    REQUIRE(std::string::npos != timestamp);
    invalid_time[timestamp] = 'G';
    CHECK_FALSE(multipart::decode_upload_order(invalid_time).has_value());
}

TEST_CASE("Accepted multipart candidate bytes always have a unique canonical spelling",
          "[rgw][multipart][index][canonical]")
{
    for (const auto& position : std::array {
        multipart::upload_order_position {},
        multipart::upload_order_position {"key.with.dots", UINT64_MAX, "2~upload"},
        multipart::upload_order_position {std::string {"a\0\xFF", 3}, 17, "a/λ"}
    }) {
        auto encoded = multipart::encode_upload_order(
            position.key, position.initiated_ns, position.upload_id);
        REQUIRE(encoded.has_value());
        for (std::size_t offset = 0; encoded->size() > offset; ++offset) {
            const auto original = (*encoded)[offset];
            for (unsigned value = 0; 256 > value; ++value) {
                (*encoded)[offset] = std::bit_cast<char>(static_cast<std::uint8_t>(value));
                const auto decoded = multipart::decode_upload_order(*encoded);
                if (!decoded) {
                    continue;
                }
                const auto canonical = multipart::encode_upload_order(
                    decoded->key, decoded->initiated_ns, decoded->upload_id);
                REQUIRE(canonical.has_value());
                CHECK(*canonical == *encoded);
            }
            (*encoded)[offset] = original;
        }
    }
}

TEST_CASE("Multipart scan bounds match independent logical key and prefix predicates",
          "[rgw][multipart][index][bounds]")
{
    const std::array keys {std::string {}, std::string {"a"}, std::string {"a."},
        std::string {"a\0", 2}, std::string {"a\0\xFF", 3}, std::string {"a/λ"},
        std::string {"b"}, std::string {"\xFF", 1}, std::string {"\xFF\xFF", 2}};
    for (const auto& prefix : keys) {
        for (const auto& marker : keys) {
            for (const bool inclusive : {false, true}) {
                if (inclusive && marker.empty()) {
                    continue;
                }
                const auto scan = multipart::compile_upload_order_scan(prefix, marker, {}, inclusive);
                REQUIRE(scan.has_value());
                for (const auto& object : keys) {
                    for (const auto timestamp_ns : {std::uint64_t {0}, std::uint64_t {1}, UINT64_MAX}) {
                        for (const auto& id : keys) {
                            const auto encoded = multipart::encode_upload_order(object, timestamp_ns, id);
                            REQUIRE(encoded.has_value());
                            const bool expected = object.starts_with(prefix) &&
                                (marker.empty() || object > marker || (inclusive && object == marker));
                            const bool selected = encoded->starts_with(scan->prefix) &&
                                (scan->after.empty() || *encoded > scan->after ||
                                 (scan->inclusive && *encoded == scan->after));
                            CHECK(expected == selected);
                        }
                    }
                }
            }
        }
    }
}

TEST_CASE("Multipart tuple starts preserve exact inclusion within prefix bounds",
          "[rgw][multipart][index][bounds]")
{
    for (const auto& prefix : {"", "a", "a/", "b"}) {
        for (const bool inclusive : {false, true}) {
            const auto marker = multipart::encode_upload_order("a", 7, "z");
            REQUIRE(marker.has_value());
            const auto scan = multipart::compile_upload_order_scan(prefix, {}, *marker, inclusive);
            REQUIRE(scan.has_value());
            for (const auto& object : {"a", "a/λ", "b"}) {
                for (const auto timestamp_ns : {std::uint64_t {0}, std::uint64_t {7}, UINT64_MAX}) {
                    for (const auto& id : {"a", "z", "zz"}) {
                        const auto encoded = multipart::encode_upload_order(object, timestamp_ns, id);
                        REQUIRE(encoded.has_value());
                        const auto position = std::tuple {std::string {object}, timestamp_ns, std::string {id}};
                        const auto bound = std::tuple {std::string {"a"}, std::uint64_t {7}, std::string {"z"}};
                        const bool expected = std::string_view {object}.starts_with(prefix) &&
                            (position > bound || (inclusive && position == bound));
                        const bool selected = encoded->starts_with(scan->prefix) &&
                            (*encoded > scan->after || (scan->inclusive && *encoded == scan->after));
                        CHECK(expected == selected);
                    }
                }
            }
        }
    }
}

TEST_CASE("Multipart group seeks exclude every key sharing the consumed prefix",
          "[rgw][multipart][index][bounds]")
{
    const std::array keys {std::string {}, std::string {"a"}, std::string {"a/"},
        std::string {"a/λ"}, std::string {"a\0", 2}, std::string {"a\0\xFF", 3},
        std::string {"a\xFF", 2}, std::string {"b"}, std::string {"\xFF", 1},
        std::string {"\xFF\xFF", 2}};
    for (const auto& prefix : keys) {
        for (const auto& group : keys) {
            if (group.empty()) {
                continue;
            }
            const auto scan = multipart::compile_upload_order_scan(prefix, group, {}, false, true);
            REQUIRE(scan.has_value());
            CHECK_FALSE(scan->inclusive);
            for (const auto& object : keys) {
                for (const auto time : {std::uint64_t {0}, UINT64_MAX}) {
                    const auto encoded = multipart::encode_upload_order(object, time, "id");
                    REQUIRE(encoded.has_value());
                    const bool expected = object.starts_with(prefix) &&
                        object > group && !object.starts_with(group);
                    CHECK(expected == (encoded->starts_with(scan->prefix) && *encoded > scan->after));
                }
            }
        }
    }
    CHECK_FALSE(multipart::compile_upload_order_scan({}, {}, {}, false, true));
    CHECK_FALSE(multipart::compile_upload_order_scan({}, "a/", {}, true, true));
    CHECK_FALSE(multipart::compile_upload_order_scan({}, "a/", "tuple", false, true));
}

TEST_CASE("Shared metadata splitting preserves both existing native consumers",
          "[rgw][multipart][identity]")
{
    struct example final {
        std::string name;
        bool accepted;
        std::string key;
        std::string id;
        bool filtered;
    };
    for (const auto& item : std::array {
        example {"key.with.dots.2~id.meta", true, "key.with.dots", "2~id", true},
        example {"key.2/id.meta", true, "key", "2/id", true},
        example {"key.id.other", true, "key", "id", false},
        example {"a..meta", true, "a", "", true},
        example {".id.meta", true, "", "", true},
        example {".meta", true, "", "", false},
        example {".", true, "", "", false},
        example {"key.meta", false, "unchanged", "previous", false},
        example {"plain", false, "unchanged", "previous", false},
        example {"", false, "unchanged", "previous", false}
    }) {
        RGWMPObj native {"unchanged", std::string {"previous"}};
        CHECK(item.accepted == native.from_meta(item.name));
        CHECK(item.key == native.get_key());
        CHECK(item.id == native.get_upload_id());
        std::string filtered {"unchanged"};
        CHECK(item.filtered == MultipartMetaFilter(item.name, filtered));
        if (item.filtered) {
            const auto split = multipart::parse_metadata_name(item.name);
            REQUIRE(split.has_value());
            CHECK(split->key == filtered);
        }
        CHECK_FALSE(multipart::parse_metadata_index_name("__multipart_" + item.name).has_value());
    }
    const auto borrowed = multipart::parse_metadata_index_name("_multipart_key.id.meta");
    REQUIRE(borrowed.has_value());
    CHECK("key" == borrowed->key);
    CHECK("id" == borrowed->upload_id);
}
