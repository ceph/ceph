// Native C++23 codecs independently check borrowed CLS Datum write bindings.
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_salad_completion.h"
#include "rgw/datum/adapters/cls/write.h"

#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <concepts>
#include <cstdint>
#include <limits>

#include <algorithm>
#include <array>
#include <ranges>
#include <string>
#include <vector>

static_assert(__cplusplus < 202400L, "Native wire consumers must remain usable with C++23");

namespace {

namespace binding = cls::rgw::write_datum;
using bytes = ceph::buffer::list;

bytes canonical(const auto& value)
{
    using ceph::encode;
    bytes output;
    encode(value, output);
    return output;
}

bytes fragmented(const bytes& input)
{
    bytes output;
    for (const char value : input.to_str()) {
        output.append(ceph::buffer::copy(&value, 1));
    }
    return output;
}

TEST_CASE("PG version request retains legacy bytes and requires its scalar reply profile",
          "[cls][wire][pg-version]")
{
    for (const auto& attr : {std::string {}, std::string {"user.rgw.pg_ver"}, std::string(1024, 'x')}) {
        for (const bool report : {false, true}) {
            INFO("attribute bytes=" << attr.size() << " report=" << report);
            const std::uint8_t version = report ? 2 : 1;
            bytes expected;
            ENCODE_START(version, version, expected);
            ceph::encode(attr, expected);
            ENCODE_FINISH(expected);
            const auto encoded = binding::encode_store_pg_ver(attr, report);
            CHECK(expected.contents_equal(encoded));
            const auto input = fragmented(encoded);
            auto cursor = input.cbegin();
            rgw_cls_obj_store_pg_ver_op decoded;
            bool returned = !report;
            decoded.decode(cursor, returned);
            CHECK(attr == decoded.attr);
            CHECK(report == returned);
            CHECK(cursor.end());
            cursor = input.cbegin();
            if (report) {
                CHECK_THROWS_AS(decoded.decode(cursor), ceph::buffer::error);
            }
            if (!report) {
                CHECK_NOTHROW(decoded.decode(cursor));
                CHECK(canonical(decoded).contents_equal(encoded));
            }
        }
    }
}

bytes envelope(const std::uint8_t version, const bool old, auto body)
{
    bytes output;
    if (old) {
        ceph::encode(version, output);
        body(output);

        return output;
    }
    ENCODE_START(version, 1, output);
    body(output);
    if (version > 15) {
        ceph::encode(std::uint64_t {0xDEADBEEF}, output);
    }
    ENCODE_FINISH(output);

    return output;
}

bytes encoded(const ::rgw_cls_obj_prepare_op& value, const std::uint8_t version)
{
    return envelope(version, version < 3, [&](bytes& output) {
        ceph::encode(static_cast<std::uint8_t>(value.op), output);
        if (version < 5) { ceph::encode(value.key.name, output); }
        ceph::encode(value.tag, output);
        if (version >= 2) { ceph::encode(value.locator, output); }
        if (version >= 4) { ceph::encode(std::uint8_t {0x80}, output); }
        if (version >= 5) { ::encode(value.key, output); }
        if (version >= 6) { ceph::encode(value.bilog_flags, output); }
        if (version >= 7) { ::encode(value.zones_trace, output); }
        if (version >= 8) { ceph::encode(value.salad_source, output); }
        if (version >= 9) { ceph::encode(value.multipart, output); }
        if (version >= 13) {
            ceph::encode(value.source_pool, output);
            ceph::encode(value.source_namespace, output);
        }
    });
}

bytes encoded(const ::rgw_cls_obj_complete_op& value, const std::uint8_t version,
              const bool impossible_count = false)
{
    return envelope(version, version < 3, [&](bytes& output) {
        ceph::encode(static_cast<std::uint8_t>(value.op), output);
        if (version < 7) { ceph::encode(value.key.name, output); }
        ceph::encode(value.ver.epoch, output);
        ::encode(value.meta, output);
        ceph::encode(value.op_tag, output);
        if (version >= 2) { ceph::encode(value.locator, output); }
        ceph::encode(impossible_count ? std::numeric_limits<std::uint32_t>::max()
                                        : static_cast<std::uint32_t>(value.remove_objs.size()), output);
        if (!impossible_count) {
            for (const auto& key : value.remove_objs) {
                if (version >= 4 && version < 7) { ceph::encode(key.name, output); }
                if (version < 4 || version >= 7) { ::encode(key, output); }
            }
        }
        if (version >= 5) { ::encode(value.ver, output); }
        if (version >= 6) { ceph::encode(std::uint8_t {0x80}, output); }
        if (version >= 7) { ::encode(value.key, output); }
        if (version >= 8) { ceph::encode(value.bilog_flags, output); }
        if (version >= 9) { ::encode(value.zones_trace, output); }
        if (version >= 10) { ceph::encode(value.salad_outbox, output); }
        if (version >= 11) { ceph::encode(value.multipart, output); }
        if (version >= 12) { ceph::encode(value.creation_tag, output); }
        if (version >= 13) { ceph::encode(value.source_fenced, output); }
        if (version >= 14) { ceph::encode(value.source_namespace, output); }
        if (version >= 15) { ceph::encode(value.catalog_reply, output); }
    });
}

bytes encoded(const rgw_cls_salad_source_work& value, const std::uint8_t version)
{
    return envelope(version, false, [&value, version](bytes& output) {
        ceph::encode(value.schema_version, output);
        ceph::encode(value.position, output);
        encode(value.identity, output);
        ceph::encode(static_cast<uint8_t>(value.state), output);
        ceph::encode(value.attempts, output);
        ceph::encode(value.retry_after, output);
        ceph::encode(value.event_position, output);
        if (2 <= version) { ceph::encode(value.invalidation_generation, output); }
        ceph::encode(value.invalidation_reason, output);
        if (3 <= version) { ceph::encode(*value.olh_epoch, output); }
    });
}

auto native(const binding::prepare_request& value)
{
    ::rgw_cls_obj_prepare_op result;
    result.key = value.key;
    result.tag = value.tag;
    result.locator = value.locator;
    result.op = value.op;
    result.log_op = value.log_op;
    result.bilog_flags = value.bilog_flags;
    result.zones_trace = value.zones_trace;
    result.salad_source = value.salad_source;
    result.source_pool = value.source_pool;
    result.source_namespace = value.source_namespace;
    result.multipart = value.multipart;
    result.require_catalog_reply = value.require_catalog_reply;

    return result;
}

auto native(const binding::complete_request& value)
{
    ::rgw_cls_obj_complete_op result;
    result.key = value.key;
    result.ver = value.ver;
    result.meta = value.meta;
    result.remove_objs.assign(value.remove_objs.begin(), value.remove_objs.end());
    result.op_tag = value.op_tag;
    result.locator = value.locator;
    result.zones_trace = value.zones_trace;
    result.op = value.op;
    result.log_op = value.log_op;
    result.bilog_flags = value.bilog_flags;
    result.salad_outbox = value.salad_outbox;
    result.multipart = value.multipart;
    result.creation_tag = value.creation_tag;
    result.source_fenced = value.source_fenced;
    result.source_namespace = value.source_namespace;
    result.catalog_reply = value.catalog_reply;

    return result;
}

template <typename ModuleT, typename NativeT>
void check_versions(const NativeT& fixture, const unsigned maximum)
{
    for (unsigned version = 0; version <= maximum; ++version) {
        INFO("version=" << version);
        const auto input = fragmented(encoded(fixture, version));
        NativeT expected;
        auto expected_cursor = input.cbegin();
        ::decode(expected, expected_cursor);
        ModuleT actual;
        auto cursor = input.cbegin();
        binding::decode(actual, cursor);
        CHECK(cursor.get_remaining() == expected_cursor.get_remaining());
        CHECK(canonical(native(actual)).contents_equal(canonical(expected)));
        if constexpr (std::same_as<ModuleT, binding::prepare_request>) {
            CHECK(actual.source_pool == expected.source_pool);
            CHECK(actual.source_namespace == expected.source_namespace);
        }
        if constexpr (std::same_as<ModuleT, binding::complete_request>) {
            CHECK(actual.ver.epoch == expected.ver.epoch);
            CHECK(actual.ver.pool == expected.ver.pool);
            CHECK(actual.source_namespace == expected.source_namespace);
            CHECK(std::ranges::equal(actual.remove_objs, expected.remove_objs));
        }

        const auto preserved = canonical(native(actual));
        const bool has_header = version >= 3;
        if (has_header) {
            for (const bool incompatible : {false, true}) {
                auto invalid = input.to_str();
                if (incompatible) {
                    invalid[1] = static_cast<char>(255);
                }
                if (!incompatible) {
                    std::fill_n(invalid.begin() + 2, 4, char {0});
                }
                bytes malformed;
                malformed.append(invalid);
                auto rejected = malformed.cbegin();
                CHECK_THROWS_AS(binding::decode(actual, rejected), ceph::buffer::error);
                CHECK(rejected.get_remaining() == malformed.length());
                CHECK(canonical(native(actual)).contents_equal(preserved));
            }
        }
        for (unsigned length = 0; length < input.length(); ++length) {
            bytes prefix;
            prefix.substr_of(input, 0, length);
            auto truncated = prefix.cbegin();
            CHECK_THROWS_AS(binding::decode(actual, truncated), ceph::buffer::error);
            CHECK(truncated.get_remaining() == prefix.length());
            CHECK(canonical(native(actual)).contents_equal(preserved));
        }

        bytes compound = input;
        ceph::encode(std::uint64_t {0x12345678}, compound);
        cursor = compound.cbegin();
        binding::decode(actual, cursor);
        CHECK(cursor.get_remaining() == sizeof(std::uint64_t));

        bytes prefixed;
        ceph::encode(std::uint16_t {17}, prefixed);
        prefixed.append(input);
        cursor = prefixed.cbegin();
        cursor += 2;
        binding::decode(actual, cursor);
        CHECK(cursor.end());
        CHECK(canonical(native(actual)).contents_equal(preserved));
    }
}

} // anonymous namespace

TEST_CASE("Borrowed CLS prepare preserves existing and extended wire versions",
          "[rgw][cls][datum][write]")
{
    ::rgw_cls_obj_prepare_op request;
    request.op = ::CLS_RGW_OP_DEL;
    request.key = {std::string {"n\0m", 3}, "instance"};
    request.tag = std::string {"t\0g", 3};
    request.locator = "locator";
    request.bilog_flags = 0xFEDC;
    request.zones_trace.insert("zone", "location");
    request.source_pool = 41;
    request.source_namespace = std::string {"physical\0scope", 14};
    request.salad_source.emplace().token = "source";
    request.multipart.emplace().storage_class = "cold";
    request.multipart->creation.actor.emplace().id = "actor";
    check_versions<binding::prepare_request>(request, 18);
}

TEST_CASE("Borrowed CLS complete preserves native list and multipart extensions", "[rgw][cls][datum][write]")
{
    static_assert(std::same_as<decltype(binding::complete_request::remove_objs),
                              std::vector<::cls_rgw_obj_key>>);
    ::rgw_cls_obj_complete_op request;
    request.key = {std::string {"n\0m", 3}, "instance"};
    request.op_tag = std::string {"t\0g", 3};
    request.locator = "locator";
    request.ver.pool = 123;
    request.ver.epoch = 65536;
    request.meta.size = 17;
    request.meta.accounted_size = 23;
    request.meta.owner = "owner";
    request.remove_objs = {{"remove", "v1"}, {"remove", "v1"}, {"last", "v2"}};
    request.bilog_flags = 0xFEDC;
    request.zones_trace.insert("zone", "location");
    request.salad_outbox.emplace().source.token = "source";
    request.salad_outbox->mutations.append("opaque-mutations");
    request.multipart.emplace().storage_class = "cold";
    request.creation_tag = "actual-creation-tag";
    request.source_fenced = true;
    request.source_namespace = std::string {"physical\0scope", 14};
    request.catalog_reply = true;
    check_versions<binding::complete_request>(request, 16);
    const auto input = encoded(request, 9, true);
    auto cursor = input.cbegin();
    binding::complete_request result;
    CHECK_THROWS_AS(binding::decode(result, cursor), ceph::buffer::error);
    CHECK(cursor.get_remaining() == input.length());
}

TEST_CASE("Borrowed CLS prepare builders retain ordinary bytes and role floors", "[rgw][cls][datum][write]")
{
    for (unsigned mode = 0; mode < 13; ++mode) {
        INFO("mode=" << mode);
        ::rgw_cls_obj_prepare_op request;
        request.op = ::CLS_RGW_OP_ADD;
        request.key = {std::string {"key\0λ", 6}, "instance"};
        request.tag = "tag";
        request.locator = "locator";
        if (mode == 1 || mode >= 9) { request.salad_source.emplace().token = "source"; }
        request.require_catalog_reply = mode >= 9;
        if (mode == 2 || mode == 4 || mode == 6) { request.multipart.emplace().storage_class = "cold"; }
        if (mode == 3) { request.op = ::CLS_RGW_OP_OBSERVE; }
        if (mode == 4) { request.op = ::CLS_RGW_OP_CREATE; }
        if (mode == 5) { request.op = ::CLS_RGW_OP_RETIRE; }
        if (mode == 6) {
            request.op = ::CLS_RGW_OP_INITIALIZE;
            request.source_pool = 23;
            request.source_namespace = "initializer namespace";
        }
        if (mode == 7) {
            request.op = ::CLS_RGW_OP_RETIRE;
            request.source_pool = 23;
            request.source_namespace = "retirement namespace";
        }
        if (mode == 8) {
            request.op = ::CLS_RGW_OP_OBSERVE;
            request.source_pool = 23;
            request.source_namespace = "inventory namespace";
        }
        if (mode == 10) { request.op = CLS_RGW_OP_LINK_OLH; }
        if (mode == 11) { request.op = CLS_RGW_OP_LINK_OLH_DM; }
        if (mode == 12) { request.op = CLS_RGW_OP_UNLINK_INSTANCE; }
        const auto output = binding::encode_prepare(request.op, request.tag, request.key,
            request.locator, request.salad_source, request.multipart, request.source_pool,
            request.source_namespace, request.require_catalog_reply);
        CHECK(output.contents_equal(canonical(request)));
        const auto borrowed = binding::encode_prepare(request.op, request.tag, request.key,
            request.locator, request.salad_source ? &*request.salad_source : nullptr,
            request.multipart, request.source_pool, request.source_namespace,
            request.require_catalog_reply);
        CHECK(borrowed.contents_equal(canonical(request)));
        const std::array versions {7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 17, 17};
        const std::array compatible {5, 5, 9, 10, 11, 12, 13, 14, 15, 16, 17, 17, 17};
        CHECK(static_cast<unsigned char>(output[0]) == versions[mode]);
        CHECK(static_cast<unsigned char>(output[1]) == compatible[mode]);
        binding::prepare_request module;
        auto cursor = output.cbegin();
        binding::decode(module, cursor);
        CHECK(cursor.end());
        CHECK(canonical(native(module)).contents_equal(output));
        request.tag.assign("changed");
        CHECK(module.tag == "tag");
    }
}

TEST_CASE("Borrowed CLS complete builders retain extension bytes and owned output", "[rgw][cls][datum][write]")
{
    for (unsigned mode = 0; mode < 9; ++mode) {
        INFO("mode=" << mode);
        ::rgw_cls_obj_complete_op request;
        request.key = {std::string {"key\0λ", 6}, "instance"};
        request.op_tag = "tag";
        request.locator = "locator";
        request.meta.size = 9;
        request.meta.owner = "owner";
        request.ver.pool = 23;
        request.ver.epoch = std::numeric_limits<std::uint64_t>::max();
        request.remove_objs = {{"part", "v1"}, {"part", "v1"}, {"last", "v2"}};
        request.zones_trace.insert("zone", "location");
        request.log_op = true;
        request.bilog_flags = 0x100;
        if (mode == 0) {
            request.remove_objs.clear();
            request.zones_trace = {};
        }
        if (mode == 1 || mode == 6 || mode == 8) { request.salad_outbox.emplace().source.token = "source"; }
        if (mode >= 2 && mode != 5 && mode != 8) { request.multipart.emplace().storage_class = "cold"; }
        if (mode == 3 || mode == 4) { request.creation_tag = "creation-tag"; }
        if (mode == 4 || mode == 5 || mode == 7) { request.source_fenced = true; }
        if (mode == 7) { request.source_namespace = "actual physical namespace"; }
        request.catalog_reply = 8 == mode;
        const auto output = binding::encode(binding::complete_view {
            .operation = request.op,
            .operation_tag = request.op_tag,
            .locator = request.locator,
            .key = request.key,
            .version = request.ver,
            .metadata = request.meta,
            .removed_keys = mode ? &request.remove_objs : nullptr,
            .zones_trace = mode ? &request.zones_trace : nullptr,
            .log = request.log_op,
            .bilog_flags = request.bilog_flags,
            .salad_outbox = request.salad_outbox ? &*request.salad_outbox : nullptr,
            .multipart = request.multipart ? &*request.multipart : nullptr,
            .creation_tag = request.creation_tag,
            .source_fenced = request.source_fenced,
            .source_namespace = request.source_namespace
                ? std::optional<std::string_view> {*request.source_namespace} : std::nullopt,
            .catalog_reply = request.catalog_reply
        });
        CHECK(output.contents_equal(canonical(request)));
        const std::array versions {9, 10, 11, 12, 13, 13, 11, 14, 15};
        const std::array compatible {7, 7, 11, 12, 13, 13, 11, 14, 15};
        CHECK(static_cast<unsigned char>(output[0]) == versions[mode]);
        CHECK(static_cast<unsigned char>(output[1]) == compatible[mode]);
        binding::complete_request module;
        auto cursor = output.cbegin();
        binding::decode(module, cursor);
        CHECK(cursor.end());
        CHECK(canonical(native(module)).contents_equal(output));
        const auto saved = output.to_str();
        request.op_tag.assign("changed");
        request.remove_objs.clear();
        CHECK(output.to_str() == saved);
        CHECK(module.op_tag == "tag");
    }
}

TEST_CASE("Canonical CLS completion replies survive fragmentation and reject truncation",
          "[rgw][cls][salad][completion][wire]")
{
    using state = rgw_cls_salad_source_work_state;
    bytes event;
    rgw_cls_salad_outbox_entry native_event;
    native_event.source.token = "canonical-token";
    encode(native_event, event);
    bytes output;
    REQUIRE(0 == cls::rgw::salad::encode_completion_reply(
        state::published, 41, event, std::numeric_limits<uint64_t>::max(), output));
    const auto input = fragmented(output);
    cls::rgw::salad::completion_reply reply;
    auto cursor = input.cbegin();
    reply.decode(cursor);
    REQUIRE(cursor.end());
    CHECK(state::published == reply.state);
    CHECK(41 == reply.event_position);
    REQUIRE(reply.event.has_value());
    CHECK(native_event.source == reply.event->source);
    CHECK(canonical(*reply.event).contents_equal(event));

    for (unsigned length = 0; length < input.length(); ++length) {
        bytes prefix;
        prefix.substr_of(input, 0, length);
        auto position = prefix.cbegin();
        CHECK_THROWS_AS(reply.decode(position), ceph::buffer::error);
    }

    output.clear();
    REQUIRE(0 == cls::rgw::salad::encode_completion_reply(
        state::published, 41, {}, cls::rgw::salad::minimum_completion_reply_bytes, output));
    cursor = output.cbegin();
    reply.decode(cursor);
    CHECK(cursor.end());
    CHECK(state::published == reply.state);
    CHECK(41 == reply.event_position);
    CHECK_FALSE(reply.event.has_value());
}

TEST_CASE("Canonical CLS completion respects per-op write reply budgets",
          "[rgw][cls][salad][completion][budget]")
{
    namespace completion = cls::rgw::salad;
    using state = rgw_cls_salad_source_work_state;
    rgw_cls_salad_outbox_entry native_event;
    native_event.source.token = "canonical-token";
    const auto event = canonical(native_event);
    const auto full_size = completion::minimum_completion_reply_bytes + event.length();
    const std::array<uint64_t, 8> budgets {
        0, completion::minimum_completion_reply_bytes - 1,
        completion::minimum_completion_reply_bytes, 64, full_size - 1,
        full_size, full_size + 1, std::numeric_limits<uint64_t>::max()
    };

    for (const auto maximum : budgets) {
        INFO("maximum=" << maximum);
        bytes output;
        const auto result = completion::encode_completion_reply(
            state::published, 41, event, maximum, output);
        if (maximum < completion::minimum_completion_reply_bytes) {
            CHECK(-EOPNOTSUPP == result);
            CHECK(0 == output.length());
            continue;
        }

        REQUIRE(0 == result);
        CHECK(output.length() <= maximum);
        CHECK((full_size <= maximum ? full_size : completion::minimum_completion_reply_bytes)
              == output.length());
        completion::completion_reply reply;
        auto cursor = output.cbegin();
        reply.decode(cursor);
        CHECK(cursor.end());
        CHECK(state::published == reply.state);
        CHECK(41 == reply.event_position);
        CHECK((full_size <= maximum) == reply.event.has_value());
        if (reply.event) {
            CHECK(canonical(*reply.event).contents_equal(event));
        }
    }
}

TEST_CASE("Native source work retains optional OLH results without changing older profiles",
          "[rgw][cls][salad][olh][epoch][wire]")
{
    rgw_cls_salad_source_work work;
    work.identity.token = "native-result";
    work.identity.kind = rgw_cls_salad_source_work_kind::link;
    work.position = 7;
    work.state = rgw_cls_salad_source_work_state::published;
    work.event_position = 11;
    const auto ordinary = canonical(work);
    CHECK(2 == ordinary[0]);
    CHECK(ordinary.contents_equal(encoded(work, 2)));

    for (const auto version : {1, 2}) {
        const auto old = fragmented(encoded(work, version));
        rgw_cls_salad_source_work restored;
        restored.olh_epoch = 999;
        auto cursor = old.cbegin();
        decode(restored, cursor);
        CHECK(cursor.end());
        CHECK_FALSE(restored.olh_epoch.has_value());
        CHECK(work == restored);
    }

    for (const auto epoch : std::array<uint64_t, 3> {0, 17, std::numeric_limits<uint64_t>::max()}) {
        work.olh_epoch = epoch;
        const auto output = canonical(work);
        CHECK(3 == output[0]);
        CHECK(1 == output[1]);
        CHECK(8 + ordinary.length() == output.length());
        CHECK(output.contents_equal(encoded(work, 3)));
        const auto input = fragmented(output);
        rgw_cls_salad_source_work restored;
        auto cursor = input.cbegin();
        decode(restored, cursor);
        CHECK(cursor.end());
        CHECK(work == restored);

        const auto older_frame_reader = [&input] {
            auto position = input.cbegin();
            DECODE_START(2, position);
            DECODE_FINISH(position);
            CHECK(position.end());
        };
        CHECK_NOTHROW(older_frame_reader());

        for (unsigned length = 0; length < input.length(); ++length) {
            bytes prefix;
            prefix.substr_of(input, 0, length);
            auto position = prefix.cbegin();
            CHECK_THROWS_AS(restored.decode(position), ceph::buffer::error);
        }
    }
}

TEST_CASE("Borrowed CLS OLH link preserves native fields and SALAD extensions",
          "[rgw][cls][datum][write][olh]")
{
    for (unsigned mode = 0; mode < 256; ++mode) {
        INFO("mode=" << mode);
        rgw_cls_link_olh_op expected;
        expected.catalog_reply = mode & 128;
        expected.key = {std::string {"key\0name", 8}, "version"};
        expected.op_tag = std::string {"op\0tag", 6};
        expected.olh_tag = mode & 64 ? std::string {} : std::string {"olh\0tag", 7};
        expected.delete_marker = mode & 1;
        expected.log_op = mode & 2;
        expected.high_precision_time = mode & 4;
        expected.olh_epoch = mode & 32 ? std::numeric_limits<std::uint64_t>::max() : 17;
        expected.unmod_since = ceph::real_clock::from_time_t(123) + std::chrono::nanoseconds {456};
        const bool with_metadata = mode & 8;
        if (with_metadata) {
            expected.meta.category = RGWObjCategory::Main;
            expected.meta.size = 1234;
            expected.meta.owner = "owner";
            expected.meta.etag = "etag";
        }
        if (mode & 16) {
            expected.salad_outbox.emplace().source.token = expected.op_tag;
            expected.salad_outbox->source.kind = rgw_cls_salad_source_work_kind::link;
            expected.salad_outbox->mutations.append("canonical mutations");
        }
        if (mode & 32) {
            expected.zones_trace.insert("zone", "location");
        }
        bytes tag_bytes;
        tag_bytes.append(expected.olh_tag);
        auto tag = fragmented(tag_bytes);
        const auto output = binding::encode(binding::link_view {
            .key = expected.key,
            .olh_tag = tag,
            .operation_tag = expected.op_tag,
            .metadata = with_metadata ? &expected.meta : nullptr,
            .zones_trace = expected.zones_trace,
            .olh_epoch = expected.olh_epoch,
            .unmodified_since = expected.unmod_since,
            .delete_marker = expected.delete_marker,
            .high_precision_time = expected.high_precision_time,
            .log = expected.log_op,
            .salad_outbox = expected.salad_outbox ? &*expected.salad_outbox : nullptr,
            .catalog_reply = expected.catalog_reply
        });
        const auto native_bytes = canonical(expected);
        CHECK(output.contents_equal(native_bytes));
        CHECK((expected.catalog_reply ? 7 : expected.salad_outbox ? 6 : 5) ==
              static_cast<unsigned char>(output[0]));
        CHECK((expected.catalog_reply ? 7 : 1) == static_cast<unsigned char>(output[1]));
        rgw_cls_link_olh_op decoded;
        const auto fragmented_output = fragmented(output);
        auto cursor = fragmented_output.cbegin();
        decode(decoded, cursor);
        CHECK(cursor.end());
        CHECK(canonical(decoded).contents_equal(native_bytes));

        expected.key.name.assign("changed");
        expected.op_tag.assign("changed");
        expected.meta.owner.assign("changed");
        expected.zones_trace = {};
        expected.salad_outbox.reset();
        tag.clear();
        CHECK(output.contents_equal(native_bytes));
    }
}

TEST_CASE("Borrowed CLS OLH unlink preserves native controls and SALAD extensions",
          "[rgw][cls][datum][write][olh]")
{
    for (unsigned mode = 0; mode < 64; ++mode) {
        INFO("mode=" << mode);
        rgw_cls_unlink_instance_op expected;
        expected.catalog_reply = mode & 32;
        expected.key = {std::string {"key\0name", 8}, "version"};
        expected.op_tag = std::string {"op\0tag", 6};
        expected.olh_tag = mode & 1 ? std::string {} : std::string {"olh\0tag", 7};
        expected.log_op = mode & 2;
        expected.bilog_flags = mode & 4 ? 0xFEDC : 0;
        expected.olh_epoch = mode & 8 ? std::numeric_limits<std::uint64_t>::max() : 17;
        if (mode & 8) {
            expected.zones_trace.insert("zone", "location");
        }
        if (mode & 16) {
            expected.salad_outbox.emplace().source.token = expected.op_tag;
            expected.salad_outbox->source.kind = rgw_cls_salad_source_work_kind::unlink;
            expected.salad_outbox->mutations.append("canonical mutations");
        }
        const auto output = binding::encode_unlink(
            expected.key, expected.op_tag, expected.olh_tag, expected.olh_epoch,
            expected.log_op, expected.bilog_flags, expected.zones_trace,
            expected.salad_outbox ? &*expected.salad_outbox : nullptr, expected.catalog_reply);
        const auto native_bytes = canonical(expected);
        CHECK(output.contents_equal(native_bytes));
        CHECK((expected.catalog_reply ? 5 : expected.salad_outbox ? 4 : 3) ==
              static_cast<unsigned char>(output[0]));
        CHECK((expected.catalog_reply ? 5 : 1) == static_cast<unsigned char>(output[1]));
        rgw_cls_unlink_instance_op decoded;
        const auto fragmented_output = fragmented(output);
        auto cursor = fragmented_output.cbegin();
        decode(decoded, cursor);
        CHECK(cursor.end());
        CHECK(canonical(decoded).contents_equal(native_bytes));

        expected.key.name.assign("changed");
        expected.op_tag.assign("changed");
        expected.olh_tag.assign("changed");
        expected.zones_trace = {};
        expected.salad_outbox.reset();
        CHECK(output.contents_equal(native_bytes));
    }
}

TEST_CASE("Canonical OLH frames preserve unknown and suppressed epochs and account for prefixes",
          "[rgw][cls][salad][olh][completion][budget]")
{
    namespace completion = cls::rgw::salad;
    using state = rgw_cls_salad_source_work_state;
    static_assert(25 == completion::minimum_olh_completion_reply_bytes);
    const std::array<std::optional<uint64_t>, 3> epochs {std::nullopt, 0, 17};
    rgw_cls_salad_outbox_entry native_event;
    native_event.source.token = "canonical-olh";
    const auto event = canonical(native_event);
    for (const auto epoch : epochs) {
        const auto minimum = (epoch ? 9u : 1u) + completion::minimum_completion_reply_bytes;
        for (const uint64_t maximum : {0u, 16u, 24u, 25u, 64u, 4096u}) {
            INFO("epoch present=" << epoch.has_value() << " budget=" << maximum);
            bytes output;
            completion::encode_olh_epoch(epoch, true, output);
            const auto prefix = output.length();
            const auto result = completion::encode_completion_reply(
                state::published, 41, event, maximum, output);
            if (minimum > maximum) {
                CHECK(-EOPNOTSUPP == result);
                CHECK(prefix == output.length());
                continue;
            }
            REQUIRE(0 == result);
            CHECK(output.length() <= maximum);
            const auto input = fragmented(output);
            completion::olh_completion_reply reply;
            auto cursor = input.cbegin();
            reply.decode(cursor);
            CHECK(cursor.end());
            CHECK(epoch == reply.epoch);
            CHECK(state::published == reply.completion.state);
            CHECK(41 == reply.completion.event_position);
            CHECK((minimum + event.length() <= maximum) == reply.completion.event.has_value());
            for (unsigned length = 0; length < input.length(); ++length) {
                bytes truncated;
                truncated.substr_of(input, 0, length);
                auto position = truncated.cbegin();
                CHECK_THROWS_AS(reply.decode(position), ceph::buffer::error);
            }
        }
    }
}

TEST_CASE("Old OLH readers reject canonical reply request profiles",
          "[rgw][cls][salad][olh][compatibility]")
{
    rgw_cls_link_olh_op link;
    link.catalog_reply = true;
    auto input = canonical(link);
    auto cursor = input.cbegin();
    const auto old_link = [&cursor] {
        DECODE_START(6, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(old_link(), ceph::buffer::error);
    rgw_cls_unlink_instance_op unlink;
    unlink.catalog_reply = true;
    input = canonical(unlink);
    cursor = input.cbegin();
    const auto old_unlink = [&cursor] {
        DECODE_START(4, cursor);
        DECODE_FINISH(cursor);
    };
    CHECK_THROWS_AS(old_unlink(), ceph::buffer::error);
}

TEST_CASE("Source publication preserves legacy requests and requires its reply profile",
          "[cls][wire][source-publication]")
{
    for (const bool report : {false, true}) {
        rgw_cls_salad_source_resolve_op request {
            .token = "token", .expected_attempts = 3,
            .resolution = rgw_cls_salad_source_resolution::publish,
            .catalog_reply = report};
        bytes expected;
        const uint8_t version = report ? 2 : 1;
        ENCODE_START(version, version, expected);
        ceph::encode(request.token, expected);
        ceph::encode(request.expected_attempts, expected);
        ceph::encode(static_cast<uint8_t>(request.resolution), expected);
        ceph::encode(request.retry_after, expected);
        ceph::encode(request.invalidation_reason, expected);
        ceph::encode(request.event, expected);
        ceph::encode(request.assertion, expected);
        if (report) {
            ceph::encode(true, expected);
        }
        ENCODE_FINISH(expected);
        CHECK(expected.contents_equal(canonical(request)));
        auto input = fragmented(expected);
        auto cursor = input.cbegin();
        rgw_cls_salad_source_resolve_op decoded;
        decoded.catalog_reply = !report;
        decode(decoded, cursor);
        CHECK(cursor.end());
        CHECK(report == decoded.catalog_reply);
        CHECK(expected.contents_equal(canonical(decoded)));
        const auto old_reader = [](bytes::const_iterator input) {
            DECODE_START(1, input);
            DECODE_FINISH(input);
        };
        if (report) {
            CHECK_THROWS_AS(old_reader(input.cbegin()), ceph::buffer::error);
        }
        if (!report) {
            CHECK_NOTHROW(old_reader(input.cbegin()));
        }
    }
}

TEST_CASE("Source publication counters and replay fit the native 64 byte limit",
          "[cls][wire][source-publication][reply]")
{
    for (const bool replayed : {false, true}) {
        const cls::rgw::salad::publication_reply reply {
            .work_high_water = 1'000, .event_high_water = 900, .invalidation_generation = 4,
            .work_position = 444, .event_position = 333, .attempts = 7, .replayed = replayed};
        const auto output = fragmented(canonical(reply));
        CHECK(cls::rgw::salad::publication_reply_bytes == output.length());
        CHECK(output.length() <= 64);
        auto cursor = output.cbegin();
        cls::rgw::salad::publication_reply decoded;
        decode(decoded, cursor);
        CHECK(cursor.end());
        CHECK(reply.work_high_water == decoded.work_high_water);
        CHECK(reply.event_high_water == decoded.event_high_water);
        CHECK(reply.invalidation_generation == decoded.invalidation_generation);
        CHECK(reply.work_position == decoded.work_position);
        CHECK(reply.event_position == decoded.event_position);
        CHECK(reply.attempts == decoded.attempts);
        CHECK(reply.replayed == decoded.replayed);
        for (std::size_t length = 0; length < output.length(); ++length) {
            bytes truncated;
            truncated.substr_of(output, 0, length);
            cursor = truncated.cbegin();
            CHECK_THROWS_AS(decode(decoded, cursor), ceph::buffer::error);
        }
    }
}
