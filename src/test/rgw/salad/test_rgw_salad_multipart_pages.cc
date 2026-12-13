#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include <catch2/catch_test_macros.hpp>

#include "common/ceph_context.h"
#include "common/dout.h"
#include "driver/rados/rgw_multipart_candidates.h"
#include "driver/rados/rgw_multipart_index.h"
#include "driver/rados/rgw_multipart_observation.h"
#include "driver/rados/rgw_multipart_pages.h"
#include "driver/rados/rgw_rados.h"
#include "rgw_multipart_marker.h"
#include "rgw_multipart_meta_filter.h"
#include "services/svc_bi_rados.h"

namespace multipart = rgw::multipart;

namespace {

using position = std::tuple<std::string, std::uint64_t, std::string>;

auto tuple(const rgw_bucket_dir_entry& row) -> position
{
    const auto identity = multipart::parse_metadata_index_name(row.key.name);
    REQUIRE(identity.has_value());
    REQUIRE(row.multipart.has_value());
    return {std::string {identity->key},
            row.multipart->creation.initiated.time_since_epoch().count(),
            std::string {identity->upload_id}};
}

auto row(const std::string& key, const std::uint64_t time, const std::string& id)
    -> rgw_bucket_dir_entry
{
    rgw_bucket_dir_entry result;
    result.key.name = "_multipart_" + key + "." + id + ".meta";
    result.exists = true;
    result.ver.pool = 9;
    result.ver.epoch = 17;
    result.meta.owner = "RGW12345678901234567";
    result.meta.owner_display_name = "resource owner";
    result.multipart.emplace();
    result.multipart->creation.initiated = ceph::real_time {std::chrono::nanoseconds {time}};
    result.multipart->creation.actor = multipart::initiator {"actual-actor", "Actual Actor"};
    result.multipart->storage_class = "COLD";
    result.multipart->checksum_type = rgw::cksum::Type::crc32c;
    return result;
}

struct scan final
{
    std::string key;
    bool inclusive = false;
    bool skip_group = false;
    std::uint32_t maximum = 0;
};

struct backend final
{
    std::vector<rgw_bucket_dir_entry> rows;
    std::vector<scan> scans;
    std::vector<std::string> admitted;
    std::size_t batch = 2;
    int read_error = 0;
    int admission_error = 0;
    std::vector<std::string> absent;
    std::function<void(multipart::candidate_page&)> alter;
};

backend effect;

struct fixture
{
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};
    NoDoutPrefix dpp {&context, ceph_subsys_rgw};
    RGWRados rados;
    RGWSI_BucketIndex_RADOS index {&context};
    RGWBucketInfo bucket;
    multipart::ordered_listing_limits limits;
    std::size_t marker_budget = 8192;

    fixture()
    {
        effect = {};
        bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
        bucket.layout.current_index.gen = 42;
        rados.set_context(&context);
        rados.svc.bi_rados = &index;
    }

    auto list(multipart::upload_listing_request request = {})
    {
        if (!request.maximum_continuation_bytes) { request.maximum_continuation_bytes = marker_budget; }
        return multipart::read_multipart_upload_listing(
            dpp, rados, bucket, bucket.layout.current_index, request, limits, null_yield);
    }

    auto walk(multipart::upload_listing_request request, const bool remove_pages = false)
        -> std::vector<position>
    {
        std::vector<position> result;
        std::string next_key;
        std::string next_id;
        for (unsigned page = 0; page < 100; ++page) {
            auto listed = list(request);
            REQUIRE(listed.has_value());
            std::vector<position> selected;
            for (const auto& upload : listed->uploads) {
                REQUIRE(upload.descriptor.has_value());
                selected.emplace_back(upload.key,
                    upload.descriptor->creation.initiated.time_since_epoch().count(), upload.upload_id);
                if (remove_pages) {
                    std::erase_if(effect.rows, [&](const auto& entry) {
                        return tuple(entry) == selected.back();
                    });
                }
            }
            for (const auto& [prefix, present] : listed->common_prefixes) {
                CHECK(present);
                selected.emplace_back(prefix, 0, "");
            }
            std::ranges::sort(selected);
            result.insert(result.end(), selected.begin(), selected.end());
            if (!listed->truncated) {
                CHECK(listed->next_key_marker.empty());
                CHECK(listed->next_upload_id_marker.empty());
                return result;
            }
            REQUIRE_FALSE(selected.empty());
            CHECK(std::pair {next_key, next_id} !=
                  std::pair {listed->next_key_marker, listed->next_upload_id_marker});
            next_key = std::move(listed->next_key_marker);
            next_id = std::move(listed->next_upload_id_marker);
            request.key_marker = next_key;
            request.upload_id_marker = next_id;
            request.maximum = 1 + page % 3;
        }
        FAIL("Ordered walk did not terminate");
        return result;
    }
};

} // anonymous namespace

extern "C" auto SALAD_ORDERED_READ_WRAPPER(
    const DoutPrefixProvider&, RGWSI_BucketIndex_RADOS&, const RGWBucketInfo&,
    const rgw::bucket_index_layout_generation& layout,
    const multipart::candidate_request& request, optional_yield)
    -> std::expected<multipart::candidate_page, int>
{
    CHECK(42 == layout.gen);
    effect.scans.push_back({std::string {request.key_marker}, request.inclusive,
                            request.skip_key_prefix, request.maximum});
    if (effect.read_error) {
        return std::unexpected {effect.read_error};
    }
    std::optional<position> after;
    if (!request.after.empty()) {
        const auto decoded = multipart::decode_upload_order(request.after);
        REQUIRE(decoded.has_value());
        after = {decoded->key, decoded->initiated_ns, decoded->upload_id};
    }
    std::ranges::sort(effect.rows, {}, tuple);
    multipart::candidate_page page;
    for (const auto& entry : effect.rows) {
        const auto value = tuple(entry);
        const auto& key = std::get<0>(value);
        if (!key.starts_with(request.prefix)) {
            continue;
        }
        if (!request.key_marker.empty() &&
            (key < request.key_marker || (!request.inclusive && key == request.key_marker) ||
             (request.skip_key_prefix && key.starts_with(request.key_marker)))) {
            continue;
        }
        if (after && (value < *after || (!request.inclusive && value == *after))) {
            continue;
        }
        ceph::buffer::list bytes;
        encode(entry, bytes);
        if (std::min<std::size_t>(effect.batch, request.maximum) == page.candidates.size() ||
            request.byte_limit < page.encoded_bytes + bytes.length()) {
            if (page.candidates.empty()) {
                return std::unexpected {-E2BIG};
            }
            page.truncated = true;
            const auto [key, time, id] = tuple(page.candidates.back());
            page.next = *multipart::encode_upload_order(key, time, id);
            break;
        }
        page.encoded_bytes += bytes.length();
        page.candidates.push_back(entry);
    }
    if (effect.alter) {
        effect.alter(page);
    }
    return page;
}

extern "C" auto SALAD_ORDERED_ADMIT_REAL(
    const DoutPrefixProvider&, RGWRados&, const RGWBucketInfo&,
    rgw_bucket_dir_entry, std::uint32_t, optional_yield)
    -> std::expected<rgw_bucket_dir_entry, int>;

extern "C" auto SALAD_ORDERED_ADMIT_WRAPPER(
    const DoutPrefixProvider& dpp, RGWRados& rados, const RGWBucketInfo& bucket,
    rgw_bucket_dir_entry candidate, std::uint32_t attempts, optional_yield y)
    -> std::expected<rgw_bucket_dir_entry, int>
{
    effect.admitted.push_back(candidate.key.name);
    if (effect.admission_error) {
        return std::unexpected {effect.admission_error};
    }
    if (std::ranges::find(effect.absent, candidate.key.name) != effect.absent.end()) {
        candidate.exists = false;
        candidate.pending_map.clear();
        return candidate;
    }
    return SALAD_ORDERED_ADMIT_REAL(dpp, rados, bucket, std::move(candidate), attempts, y);
}

TEST_CASE_METHOD(fixture, "Dense pages bound candidate reads without narrowing sparse scans",
                 "[rgw][multipart][ordered][batch]")
{
    effect.batch = 128;
    effect.rows = {row("a", 1, "id"), row("b", 2, "id"),
                   row("c", 3, "id"), row("d", 4, "id")};
    multipart::upload_listing_request request {.maximum = 1};
    std::vector<std::uint32_t> expected {2};
    SECTION("One output and its witness") {}
    SECTION("A full page uses one final lookahead after a shorter backend page") {
        effect.batch = 2;
        request.maximum = 2;
        expected = {3, 1};
    }
    SECTION("Settled omissions restore a broad scan") {
        effect.absent = {effect.rows[0].key.name, effect.rows[1].key.name};
        expected = {2, 128};
    }
    SECTION("Raw selection keeps broad reads from its first page") {
        effect.rows = {row("key", 1, "a"), row("key", 2, "b"),
                       row("key", 3, "c"), row("later", 4, "a")};
        request.key_marker = "key";
        request.upload_id_marker = "b";
        expected = {128};
    }
    const auto page = list(request);
    REQUIRE(page.has_value());
    CHECK(page->truncated);
    CHECK(static_cast<std::size_t>(request.maximum) == page->uploads.size());
    std::vector<std::uint32_t> maximums;
    for (const auto& scan : effect.scans) { maximums.push_back(scan.maximum); }
    CHECK(expected == maximums);
}

TEST_CASE_METHOD(fixture, "Ordered pages preserve chronological cuts and raw selection",
                 "[rgw][multipart][ordered]")
{
    std::string ids = "abcd";
    do {
        for (const bool remove_pages : {false, true}) {
            for (const std::string bound : {"", "a", "bb", "z"}) {
                effect.rows.clear();
                std::vector<position> expected;
                for (std::size_t i = 0; i < ids.size(); ++i) {
                    effect.rows.push_back(row("k", i + 1, ids.substr(i, 1)));
                    if (bound.empty() || ids.substr(i, 1) > bound) {
                        expected.emplace_back("k", i + 1, ids.substr(i, 1));
                    }
                }
                effect.rows.push_back(row("z", 1, "later"));
                expected.emplace_back("z", 1, "later");
                CHECK(expected == walk({.key_marker = bound.empty() ? "" : "k",
                                        .upload_id_marker = bound, .maximum = 1}, remove_pages));
            }
        }
    } while (std::next_permutation(ids.begin(), ids.end()));
}

TEST_CASE_METHOD(fixture, "Ordered groups require a selected admitted witness",
                 "[rgw][multipart][ordered][group]")
{
    effect.rows = {row("p/a/one", 1, "a"), row("p/a/two", 2, "z"),
                   row("p/b/one", 1, "b"), row("p/plain", 1, "c"), row("q", 1, "d")};
    CHECK((walk({.prefix = "p/", .delimiter = "/", .maximum = 1}) ==
           std::vector<position> {{"p/a/", 0, ""}, {"p/b/", 0, ""}, {"p/plain", 1, "c"}}));
    auto grouped = list({.prefix = "p/", .delimiter = "/", .maximum = 1});
    REQUIRE(grouped.has_value());
    CHECK("p/a/" == grouped->next_key_marker);
    CHECK(grouped->next_upload_id_marker.empty());
    // Removing the delimiter re-evaluates descendants from the logical group boundary.
    CHECK((walk({.prefix = "p/", .key_marker = grouped->next_key_marker, .maximum = 1}) ==
           std::vector<position> {{"p/a/one", 1, "a"}, {"p/a/two", 2, "z"},
                                  {"p/b/one", 1, "b"}, {"p/plain", 1, "c"}}));
}

TEST_CASE_METHOD(fixture, "Ordered group seeks skip witnessed subtrees across native pages",
                 "[rgw][multipart][ordered][group]")
{
    effect.batch = 1;
    for (unsigned i = 0; i < 100; ++i) {
        effect.rows.push_back(row("a/member" + std::to_string(i), i, "upload"));
    }
    effect.rows.push_back(row("b/member", 1, "upload"));
    auto listed = list({.delimiter = "/", .maximum = 1});
    REQUIRE(listed.has_value());
    CHECK(listed->truncated);
    REQUIRE(2 == effect.scans.size());
    CHECK(effect.scans.back().skip_group);
    CHECK("a/" == effect.scans.back().key);
    CHECK(2 == effect.admitted.size());
}

TEST_CASE_METHOD(fixture, "Ordered raw predicates precede group admission",
                 "[rgw][multipart][ordered][group]")
{
    effect.rows = {row("a/member", 1, "a"), row("a/member", 2, "z"), row("b/member", 1, "x")};
    CHECK((walk({.delimiter = "/", .key_marker = "a/member", .upload_id_marker = "a",
                 .maximum = 1}) == std::vector<position> {{"b/", 0, ""}}));
    CHECK(1 == effect.admitted.size());
}

TEST_CASE_METHOD(fixture, "Ordered continuation rebases and prunes raw bounds",
                 "[rgw][multipart][ordered][marker]")
{
    effect.rows = {row("a", 1, "z"), row("a", 2, "b"), row("b", 1, "a"), row("b", 2, "z")};
    auto first = list({.key_marker = "a", .upload_id_marker = "a", .maximum = 1});
    REQUIRE(first.has_value());
    auto parsed = multipart::parse_upload_marker(first->next_key_marker, first->next_upload_id_marker);
    REQUIRE(parsed.has_value());
    const auto& continued = std::get<multipart::upload_continuation>(*parsed);
    REQUIRE(continued.raw_id_bound.has_value());
    CHECK("a" == *continued.raw_id_bound);
    CHECK((walk({.key_marker = "b", .upload_id_marker = first->next_upload_id_marker,
                 .maximum = 1}) == std::vector<position> {{"b", 2, "z"}}));
    auto later = list({.key_marker = "a", .upload_id_marker = "zz", .maximum = 1});
    REQUIRE(later.has_value());
    parsed = multipart::parse_upload_marker(later->next_key_marker, later->next_upload_id_marker);
    REQUIRE(parsed.has_value());
    CHECK_FALSE(std::get<multipart::upload_continuation>(*parsed).raw_id_bound.has_value());
}

TEST_CASE_METHOD(fixture, "Ordered admission never converts uncertainty into a partial page",
                 "[rgw][multipart][ordered][failure]")
{
    effect.rows = {row("a/member", 1, "a"), row("b/member", 1, "b")};
    int expected = -EAGAIN;
    SECTION("An unresolved group witness") { effect.admission_error = -EAGAIN; }
    SECTION("A failed metadata observation") { effect.admission_error = expected = -EIO; }
    SECTION("A failed candidate read") { effect.read_error = expected = -ESTALE; }
    SECTION("An invalid settled witness") {
        effect.rows.front().flags = rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
        expected = -EIO;
    }
    SECTION("A pending witness has no work budget") {
        effect.rows.front().pending_map.emplace("uncertain", rgw_bucket_pending_info {});
        limits.maximum_attempts = 0;
    }
    const auto listed = list({.delimiter = "/", .maximum = 1});
    REQUIRE_FALSE(listed.has_value());
    CHECK(expected == listed.error());
}

TEST_CASE_METHOD(fixture, "Ordered pages bound visits bytes and continuation size",
                 "[rgw][multipart][ordered][bounds]")
{
    effect.rows = {row("a", 1, "z"), row("a", 2, "a"), row("b", 1, "z")};
    int expected = -EAGAIN;
    SECTION("Candidate exhaustion does not fabricate a last page") { limits.maximum_candidates = 1; }
    SECTION("Sparse residual exhaustion does not advance a marker") {
        limits.maximum_candidates = 1;
        const auto listed = list({.key_marker = "a", .upload_id_marker = "zz", .maximum = 1});
        REQUIRE_FALSE(listed.has_value());
        CHECK(-EAGAIN == listed.error());
        return;
    }
    SECTION("A row larger than the remaining byte budget") {
        limits.maximum_bytes = 1;
        expected = -E2BIG;
    }
    SECTION("The byte budget spans native pages") {
        ceph::buffer::list encoded;
        encode(effect.rows.front(), encoded);
        limits.maximum_bytes = encoded.length();
        effect.batch = 1;
    }
    SECTION("The actual request cannot hold the next token") {
        marker_budget = 1;
        expected = -E2BIG;
    }
    SECTION("The frontend supplied no continuation allowance") {
        marker_budget = 0;
        expected = -E2BIG;
    }
    SECTION("No candidate budget") { limits.maximum_candidates = 0; }
    SECTION("No byte budget") { limits.maximum_bytes = 0; }
    const auto listed = list({.maximum = 1});
    REQUIRE_FALSE(listed.has_value());
    CHECK(expected == listed.error());
}

TEST_CASE_METHOD(fixture, "Ordered input handling precedes native access",
                 "[rgw][multipart][ordered][marker]")
{
    SECTION("A malformed reserved marker fails") {
        const auto listed = list({.key_marker = "a", .upload_id_marker = "MPUv1.!"});
        REQUIRE_FALSE(listed.has_value());
        CHECK(-EINVAL == listed.error());
    }
    SECTION("Negative limits fail") {
        const auto listed = list({.maximum = -1});
        REQUIRE_FALSE(listed.has_value());
        CHECK(-EINVAL == listed.error());
    }
    SECTION("Zero is the existing empty-page extension") {
        const auto listed = list({.maximum = 0});
        REQUIRE(listed.has_value());
        CHECK(listed->uploads.empty());
        CHECK_FALSE(listed->truncated);
    }
    CHECK(effect.scans.empty());
    CHECK(effect.admitted.empty());
}

TEST_CASE_METHOD(fixture, "Continuation budgets include the URL encoded next key",
                 "[rgw][multipart][ordered][bounds]")
{
    const std::string key = "a space/λ%";
    effect.rows = {row(key, 1, "first"), row(key, 2, "second")};
    multipart::upload_listing_request request {.maximum = 1};
    auto listed = list(request);
    REQUIRE(listed.has_value());
    REQUIRE(listed->truncated);
    const auto token_size = listed->next_upload_id_marker.size();
    // The UTF-8 bytes, space, slash and percent all require escaping.
    const auto encoded_key_size = std::string_view {"a%20space%2F%CE%BB%25"}.size();
    request.maximum_continuation_bytes = encoded_key_size + token_size;
    listed = list(request);
    REQUIRE(listed.has_value());
    CHECK(token_size == listed->next_upload_id_marker.size());
    --request.maximum_continuation_bytes;
    listed = list(request);
    REQUIRE_FALSE(listed.has_value());
    CHECK(-E2BIG == listed.error());
    request.maximum = 2;
    request.maximum_continuation_bytes = 1;
    listed = list(request);
    REQUIRE(listed.has_value());
    CHECK_FALSE(listed->truncated);
    CHECK(listed->next_upload_id_marker.empty());
}

TEST_CASE_METHOD(fixture, "Common prefix continuations obey the encoded key budget",
                 "[rgw][multipart][ordered][bounds][group]")
{
    effect.rows = {row("prefix λ/one", 1, "first"), row("z", 1, "second")};
    multipart::upload_listing_request request {.delimiter = "/", .maximum = 1};
    request.maximum_continuation_bytes = std::string_view {"prefix%20%CE%BB%2F"}.size();
    auto listed = list(request);
    REQUIRE(listed.has_value());
    REQUIRE(listed->truncated);
    CHECK("prefix λ/" == listed->next_key_marker);
    CHECK(listed->next_upload_id_marker.empty());
    --request.maximum_continuation_bytes;
    listed = list(request);
    REQUIRE_FALSE(listed.has_value());
    CHECK(-E2BIG == listed.error());
    marker_budget = request.maximum_continuation_bytes = 0;
    listed = list(request);
    REQUIRE_FALSE(listed.has_value());
    CHECK(-E2BIG == listed.error());
    request.maximum = 2;
    listed = list(request);
    REQUIRE(listed.has_value());
    CHECK_FALSE(listed->truncated);
}

TEST_CASE_METHOD(fixture, "Ordered composition rejects inconsistent candidate envelopes",
                 "[rgw][multipart][ordered][failure]")
{
    effect.rows = {row("a", 1, "id")};
    SECTION("Unaccounted candidate bytes") {
        effect.alter = [](auto& page) { page.encoded_bytes = 0; };
    }
    SECTION("A truncated page without a candidate") {
        effect.alter = [](auto& page) {
            page.candidates.clear();
            page.encoded_bytes = 0;
            page.truncated = true;
        };
    }
    SECTION("A malformed identity") {
        effect.alter = [](auto& page) { page.candidates.front().key.name = "invalid"; };
    }
    const auto listed = list();
    REQUIRE_FALSE(listed.has_value());
    CHECK(-EIO == listed.error());
    CHECK(effect.admitted.empty());
}

TEST_CASE_METHOD(fixture, "Ordered selection handles ignored IDs binary keys and full-width times",
                 "[rgw][multipart][ordered][marker]")
{
    const std::string binary {"a\0extension", 11};
    effect.rows = {row("a", UINT64_MAX, "z"), row("a", UINT64_MAX, "a"),
                   row(binary, 0, "a"), row("a!", 1, "a")};
    CHECK((walk({.upload_id_marker = "MPUv1.!", .maximum = 1}) ==
           std::vector<position> {{"a", UINT64_MAX, "a"}, {"a", UINT64_MAX, "z"},
                                  {binary, 0, "a"}, {"a!", 1, "a"}}));
}

TEST_CASE_METHOD(fixture, "Ordered pages omit only settled absences and require a real group witness",
                 "[rgw][multipart][ordered][absence]") {
    effect.rows = {row("a/empty", 1, "u"), row("a/live", 2, "v")};
    effect.absent.push_back(effect.rows.front().key.name);
    multipart::upload_listing_request request;
    bool exhausted = false;
    bool empty = false;
    SECTION("An absent row is omitted from an ordinary page") {}
    SECTION("A group requires its later usable witness") { request.delimiter = "/"; }
    SECTION("An entirely absent terminal page has no continuation") {
        effect.absent.push_back(effect.rows.back().key.name);
        empty = true;
    }
    SECTION("An absent row still consumes the candidate budget") {
        limits.maximum_candidates = 1;
        effect.batch = 1;
        exhausted = true;
    }
    const auto result = list(request);
    if (exhausted) {
        REQUIRE_FALSE(result.has_value());
        CHECK(-EAGAIN == result.error());
        CHECK(1 == effect.admitted.size());
    } else {
        REQUIRE(result.has_value());
        CHECK_FALSE(result->truncated);
        CHECK(2 == effect.admitted.size());
        CHECK(result->next_key_marker.empty());
        CHECK(result->next_upload_id_marker.empty());
        CHECK((empty || !request.delimiter.empty() ? 0 : 1) == result->uploads.size());
        CHECK((!empty && !request.delimiter.empty() ? 1 : 0) == result->common_prefixes.size());
    }
}
