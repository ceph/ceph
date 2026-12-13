// Execute foreground catalog delivery with native transport and FDB effects interposed
#include "salad/attachment/rados/rgw_catalog_mutation.h"
#include "salad/attachment/rados/fdb_catalog_catch_up.h"
#include "salad/integration/libfdb_metadata_runtime.h"
#include "salad/integration/rgw_metadata_source_work.h"
#include "cls/rgw/cls_rgw_salad_completion.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "services/svc_zone.h"
#include "rgw_zone.h"

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace attachment = rgw::salad::attachment;
namespace integration = rgw::salad::integration;
namespace operation = rgw::salad::operation;
namespace data = rgw::salad::data;

namespace {

struct effects final
{
    std::vector<rgw_cls_salad_outbox_record> rows;
    std::vector<std::string> calls;
    std::vector<std::uint32_t> limits;

    ceph::buffer::list *output = nullptr;

    int *method_status = nullptr;

    std::string method;
    rgw_cls_salad_outbox_range_op range;
    rgw_cls_salad_retention_advance_op retention;
    std::vector<rgw_cls_salad_outbox_range_op> collections;
    int retention_status = -ENOENT;
    int collection_status = 0;
    std::uint32_t collection_pages_remaining = 0;
    bool collection_blocked = false;
    std::function<void()> on_collection;
    rgw_cls_salad_source_work_get_op work_query;
    std::optional<rgw_cls_salad_source_work> work;
    std::optional<rgw_cls_salad_outbox_entry> staged;
    std::optional<operation::metadata_source_repair_failure_kind> join_failure;
    std::uint64_t joined_position = 3;
    int placement_status = 0;
    int publication_status = 0;
    bool malformed_publication_reply = false;
    rgw_cls_salad_source_resolve_op resolution;
    cls::rgw::salad::publication_reply publication {
        .work_high_water = 8, .event_high_water = 7, .invalidation_generation = 3,
        .work_position = 5, .event_position = 6, .attempts = 2, .replayed = false};

    std::uint64_t frontier = 0;

    int apply_status = 0;
    int observe_status = 0;
    int read_status = 0;

    bool live_authority = true;
};

effects effect;

rgw_cls_salad_outbox_entry native_event(const std::uint64_t position)
{
    rgw_cls_salad_outbox_entry event;
    event.source = {
        .token = "event-" + std::to_string(position), .tenant = "tenant", .bucket_name = "bucket",
        .bucket_instance = "instance", .object_name = "object", .object_instance = "version",
        .kind = rgw_cls_salad_source_work_kind::remove
    };
    event.apply_mutations = false;
    event.current_action = rgw_cls_salad_current_action::clear;
    event.exact_changes.push_back({
        .key = {"object", "version"}, .versioned_epoch = position,
        .action = rgw_cls_salad_source_exact_action::remove
    });
    return event;
}

struct fixture final
{
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};

    NoDoutPrefix dpp {&context, ceph_subsys_rgw};

    RGWSI_Zone zone {&context, nullptr, nullptr};

    librados::Rados cluster;

    librados::IoCtx source;

    rgw_bucket bucket {"tenant", "bucket", "instance"};

    ceph::buffer::list prefix;

    std::string source_object {"index-shard"};
    std::string token {"event-3"};

    operation::catalog_operation_binding binding {
        .store = operation::catalog_store_id_for<operation::foundationdb_catalog_store>(),
        .generation = {7}
    };

    bool defer_source_cleanup = false;

    const operation::metadata_capture_name capture {
        .scope = {.cluster_fsid = "cluster", .zone_id = "zone"},
        .bucket = {.tenant = "tenant", .name = "bucket", .instance = "instance"},
        .name = "capture"
    };

public:
    fixture()
    {
        effect = {};
        for (const auto position : {1u, 2u, 3u}) {
            effect.rows.push_back({
                .marker = integration::rgw_metadata_event_marker_for({position}),
                .event = native_event(position)
            });
        }
    }

public:
    auto deliver(const bool full = false,
                 const rgw_cls_salad_source_work_state state = rgw_cls_salad_source_work_state::published,
                 const bool intermediate = false, const bool canonical = true) -> int
    {
        ceph::buffer::list completion;
        completion.append(prefix);
        ceph::buffer::list payload;
        if (full) {
            encode(effect.rows.back().event, payload);
        }
        REQUIRE(0 == cls::rgw::salad::encode_completion_reply(
            state, rgw_cls_salad_source_work_state::published == state ? 3 : 0,
            payload, 100'000, completion));
        return attachment::apply_catalog_mutation({
            .dpp = dpp, .y = null_yield, .cluster = cluster, .zone = zone, .bucket = bucket,
            .source = source, .source_object = source_object, .source_partition = 0,
            .binding = binding, .token = token, .completion = canonical ? &completion : nullptr,
            .completion_prefix_bytes = prefix.length(), .allow_awaiting_join = intermediate,
            .defer_source_cleanup = defer_source_cleanup
        });
    }
};

auto progress() -> std::expected<operation::catalog_mutation_progress, int>
{
    if (!effect.live_authority) {
        return std::unexpected(-ESTALE);
    }
    return operation::catalog_mutation_progress {"capture", {effect.frontier}};
}

} // anonymous namespace

bool librados::IoCtx::is_valid() const { return true; }
void librados::IoCtx::dup(const IoCtx&) {}

int librados::Rados::cluster_fsid(std::string *fsid)
{
    *fsid = "cluster";
    return 0;
}

const RGWZoneParams& RGWSI_Zone::get_zone_params() const
{
    static const RGWZoneParams zone;
    return zone;
}

void librados::ObjectOperation::exec_impl(
    const char *class_name, const char *method, ceph::buffer::list& input,
    ceph::buffer::list *output, int *method_status)
{
    CHECK("rgw" == std::string_view {class_name});
    effect.method = method;
    effect.output = output;
    effect.method_status = method_status;
    if ("bucket_salad_source_resolve" == effect.method) {
        auto cursor = input.cbegin();
        decode(effect.resolution, cursor);
        CHECK(cursor.end());
    }
    if ("bucket_salad_source_work_get" == effect.method) {
        auto cursor = input.cbegin();
        decode(effect.work_query, cursor);
        CHECK(cursor.end());
    }
    if ("bucket_salad_outbox_list" == effect.method) {
        auto cursor = input.cbegin();
        decode(effect.range, cursor);
        CHECK(cursor.end());
    }
    if ("bucket_salad_outbox_ack" == effect.method) {
        auto cursor = input.cbegin();
        decode(effect.range, cursor);
        CHECK(cursor.end());
    }
    if ("bucket_salad_retention_advance" == effect.method) {
        auto cursor = input.cbegin();
        decode(effect.retention, cursor);
        CHECK(cursor.end());
    }
}

int rgw_rados_operate(
    const DoutPrefixProvider *, librados::IoCtx&, const std::string& object,
    librados::ObjectReadOperation&&, ceph::buffer::list *, optional_yield, int,
    const jspan_context *, version_t *)
{
    CHECK("index-shard" == object);
    if ("bucket_salad_source_work_get" == effect.method) {
        CHECK("event-3" == effect.work_query.token);
        effect.calls.push_back(effect.work_query.include_staged ? "work:staged" : "work:event");
        rgw_cls_salad_source_work_get_ret reply;
        reply.partition.work_high_water = 1;
        reply.partition.event_high_water = effect.joined_position;
        reply.work = effect.work;
        if (effect.work_query.include_staged) {
            reply.staged = effect.staged;
        }
        encode(reply, *effect.output);
        *effect.method_status = 0;
        return 0;
    }
    CHECK("bucket_salad_outbox_list" == effect.method);
    const auto after = integration::rgw_metadata_event_position_from(effect.range.marker);
    REQUIRE(after.has_value());
    effect.calls.push_back("read:" + std::to_string(after->value));
    effect.limits.push_back(effect.range.maximum);
    if (effect.read_status < 0) {
        return effect.read_status;
    }
    rgw_cls_salad_outbox_list_ret reply;
    for (const auto& row : effect.rows) {
        if (effect.range.marker < row.marker && reply.records.size() < effect.range.maximum) {
            reply.records.push_back(row);
        }
    }
    REQUIRE(nullptr != effect.output);
    REQUIRE(nullptr != effect.method_status);
    encode(reply, *effect.output);
    *effect.method_status = 0;
    return 0;
}

int rgw_rados_operate(
    const DoutPrefixProvider *, librados::IoCtx&, const std::string&,
    librados::ObjectWriteOperation&&, optional_yield, int flags, const jspan_context *, version_t *)
{
    if ("bucket_salad_source_resolve" == effect.method) {
        effect.calls.push_back("publish");
        CHECK(librados::OPERATION_RETURNVEC == flags);
        CHECK(effect.resolution.catalog_reply);
        if (effect.publication_status) {
            return effect.publication_status;
        }
        if (effect.malformed_publication_reply) {
            effect.output->append("short");
            *effect.method_status = 0;
            return 0;
        }
        encode(effect.publication, *effect.output);
        *effect.method_status = 0;
        return 0;
    }
    if ("bucket_salad_retention_advance" == effect.method) {
        effect.calls.push_back("cleanup");
        if (effect.retention_status) {
            return effect.retention_status;
        }
        encode(rgw_cls_salad_retention_update_ret {
            .event_lower = effect.retention.event_lower,
            .state = rgw_cls_salad_retention_state::active
        }, *effect.output);
        *effect.method_status = 0;
        return 0;
    }
    CHECK("bucket_salad_outbox_ack" == effect.method);
    effect.calls.push_back("collect");
    effect.collections.push_back(effect.range);
    if (effect.collection_status) {
        return effect.collection_status;
    }
    if (!effect.collection_blocked && effect.collection_pages_remaining) {
        --effect.collection_pages_remaining;
    }
    encode(rgw_cls_salad_outbox_ack_ret {
        .truncated = !effect.collection_blocked && 0 != effect.collection_pages_remaining
    }, *effect.output);
    *effect.method_status = 0;
    if (effect.on_collection) {
        effect.on_collection();
    }
    return 0;
}

int cls_rgw_bucket_salad_source_resolve(
    librados::IoCtx&, const std::string&, const rgw_cls_salad_source_resolve_op& request,
    rgw_cls_salad_source_resolve_ret& result)
{
    effect.calls.push_back("legacy-publish");
    CHECK_FALSE(request.catalog_reply);
    CHECK("event-3" == request.token);
    REQUIRE(request.event.has_value());
    CHECK("opaque-native-mutations" == request.event->mutations.to_str());
    result = {
        .partition = {.work_high_water = 1, .event_high_water = 3},
        .work = {.position = 1, .identity = request.event->source,
                 .state = rgw_cls_salad_source_work_state::published, .event_position = 3},
        .replayed = true};
    return 0;
}

namespace rgw::salad::integration {

std::shared_ptr<ceph::libfdb::database> fdb_metadata_database()
{
    // Only interposed transaction entry points receive this opaque lifetime token:
    auto owner = std::make_shared<std::byte>();
    return {owner, reinterpret_cast<ceph::libfdb::database *>(owner.get())};
}

auto observe_fdb_catalog_mutation(
    std::shared_ptr<ceph::libfdb::database>, data::metadata_source_scope, data::bucket_identity,
    operation::catalog_authority_binding<operation::foundationdb_catalog_store> binding,
    const operation::metadata_source_epoch_partition& partition,
    std::chrono::steady_clock::time_point, std::stop_token, optional_yield)
    -> std::expected<operation::catalog_mutation_progress, int>
{
    CHECK(7 == binding.generation.value);
    CHECK("index-shard" == partition.object);
    effect.calls.push_back("observe");
    if (effect.observe_status < 0) {
        return std::unexpected(effect.observe_status);
    }
    return progress();
}

auto apply_fdb_catalog_mutation(
    std::shared_ptr<ceph::libfdb::database>, data::metadata_source_scope, data::bucket_identity,
    operation::catalog_authority_binding<operation::foundationdb_catalog_store> binding,
    const operation::metadata_source_epoch_partition& partition,
    const std::span<const operation::metadata_capture_event_record> events,
    const operation::metadata_source_event_position target, std::string_view token,
    std::chrono::steady_clock::time_point, std::stop_token, optional_yield)
    -> std::expected<operation::catalog_mutation_progress, int>
{
    CHECK(7 == binding.generation.value);
    CHECK("index-shard" == partition.object);
    REQUIRE_FALSE(events.empty());
    CHECK(target == events.back().position);
    CHECK(token == events.back().event.token);
    effect.calls.push_back("apply:" + std::to_string(events.front().position.value));
    if (effect.apply_status < 0) {
        return std::unexpected(effect.apply_status);
    }
    if (!effect.live_authority) {
        return std::unexpected(-ESTALE);
    }
    for (const auto& event : events) {
        if (event.position.value == effect.frontier + 1) {
            effect.frontier = event.position.value;
        }
    }
    return progress();
}

} // rgw::salad::integration

namespace rgw::salad::fdb {

auto placement_for(
    std::shared_ptr<ceph::libfdb::database>, const data::metadata_source_scope& scope,
    const data::bucket_identity& bucket,
    operation::catalog_authority_binding<operation::foundationdb_catalog_store> binding,
    std::chrono::steady_clock::time_point deadline, std::stop_token cancellation_token, optional_yield)
    -> std::expected<std::shared_ptr<const operation::catalog_placement>, int>
{
    CHECK("cluster" == scope.cluster_fsid);
    CHECK("bucket" == bucket.name);
    CHECK(7 == binding.generation.value);
    CHECK_FALSE(cancellation_token.stop_requested());
    CHECK(std::chrono::steady_clock::now() < deadline);
    effect.calls.push_back("placement");
    if (effect.placement_status) {
        return std::unexpected(effect.placement_status);
    }
    return std::make_shared<const operation::catalog_placement>();
}

} // namespace rgw::salad::fdb

namespace rgw::salad::rados {

operation::metadata_source_repair_result join_metadata_work(
    librados::Rados&, integration::rgw_metadata_source_partition&,
    const data::bucket_identity& bucket, const operation::catalog_placement&,
    integration::rgw_metadata_source_work_detail detail,
    std::chrono::steady_clock::time_point deadline, std::stop_token cancellation_token)
{
    CHECK("bucket" == bucket.name);
    CHECK_FALSE(cancellation_token.stop_requested());
    CHECK(std::chrono::steady_clock::now() < deadline);
    REQUIRE(detail.work.has_value());
    REQUIRE(detail.staged.has_value());
    CHECK(std::holds_alternative<operation::metadata_source_work_awaiting_join>(detail.work->state));
    effect.calls.push_back("join");
    if (effect.join_failure) {
        return std::unexpected(operation::metadata_source_repair_failure {
            .kind = *effect.join_failure, .reason = "interposed native join failure"});
    }
    detail.work->state = operation::metadata_source_work_published {{effect.joined_position}};
    return operation::metadata_source_work_transition {
        .partition = std::move(detail.partition), .work = std::move(*detail.work)};
}

} // namespace rgw::salad::rados

TEST_CASE("Bounded catalog completion applies its target event without an upfront FDB read",
          "[rgw][salad][catalog][catch-up][target]")
{
    fixture scenario;
    effect.frontier = 2;
    CHECK(0 == scenario.deliver());
    CHECK(3 == effect.frontier);
    CHECK(std::vector<std::string> {"read:2", "apply:3", "cleanup"} == effect.calls);
    CHECK(std::vector<std::uint32_t> {1} == effect.limits);
}

TEST_CASE("A target ahead of the frontier still fills earlier publication gaps",
          "[rgw][salad][catalog][catch-up][gap]")
{
    fixture scenario;
    effect.frontier = 1;
    CHECK(0 == scenario.deliver());
    CHECK(3 == effect.frontier);
    CHECK(std::vector<std::string> {"read:2", "apply:3", "read:1", "apply:2", "cleanup"}
          == effect.calls);
    CHECK(std::vector<std::uint32_t> {1, 2} == effect.limits);
}

TEST_CASE("Native event pages bound their request to the known interval",
          "[rgw][salad][catalog][catch-up][range]")
{
    for (const auto after : {std::uint64_t {0}, std::uint64_t {2},
                            std::numeric_limits<std::uint64_t>::max() - 2}) {
        for (const auto maximum : std::array<std::uint32_t, 3> {
                1, 2, operation::maximum_metadata_capture_page_records}) {
            INFO("after=" << after << " maximum=" << maximum);
            fixture scenario;
            effect.rows.clear();
            const auto through = after ? after + 2 : 3;
            const auto limit = std::min<std::uint64_t>(maximum, through - after);
            const auto count = through - after;
            for (auto n = std::uint64_t {1}; n <= count; ++n) {
                effect.rows.push_back({
                    .marker = integration::rgw_metadata_event_marker_for({after + n}),
                    .event = native_event(after + n)
                });
            }
            if (through < std::numeric_limits<std::uint64_t>::max()) {
                effect.rows.push_back({
                    .marker = integration::rgw_metadata_event_marker_for({through + 1}),
                    .event = native_event(through + 1)
                });
            }
            integration::rgw_metadata_source_partition source {
                scenario.source, scenario.source_object, null_yield
            };
            const auto events = source.read_events({after}, {through},
                {.tenant = "tenant", .name = "bucket", .instance = "instance"}, maximum);
            REQUIRE(limit == events.size());
            CHECK(after + 1 == events.front().position.value);
            CHECK(after + limit == events.back().position.value);
            CHECK(std::vector<std::uint32_t> {static_cast<std::uint32_t>(limit)} == effect.limits);
        }
    }
}

TEST_CASE("A collected completion target retains authoritative frontier recovery",
          "[rgw][salad][catalog][catch-up][collection]")
{
    fixture scenario;
    effect.rows.clear();
    effect.frontier = 3;
    CHECK(0 == scenario.deliver());
    CHECK(std::vector<std::string> {"read:2", "observe", "cleanup"} == effect.calls);
}

TEST_CASE("Completion fallback cannot accept a missing event or obsolete authority",
          "[rgw][salad][catalog][catch-up][failure]")
{
    fixture scenario;
    auto expected = -EIO;
    SECTION("A missing source event is not a no-op") { effect.rows.clear(); }
    SECTION("An apply failure remains an error") { effect.apply_status = expected = -ETIMEDOUT; }
    SECTION("Changed authority rejects an available event") { effect.live_authority = false; expected = -ESTALE; }
    SECTION("Changed authority rejects a collected event") {
        effect.rows.clear();
        effect.live_authority = false;
        expected = -ESTALE;
    }
    SECTION("An observation failure is not swallowed") {
        effect.rows.clear();
        effect.observe_status = expected = -ETIMEDOUT;
    }
    SECTION("Native transport errors retain fallback failure") { effect.read_status = expected = -ETIMEDOUT; }

    CHECK(expected == scenario.deliver());
    CHECK(effect.calls.end() == std::ranges::find(effect.calls, std::string {"cleanup"}));
}

TEST_CASE("A complete direct event needs neither a source read nor an upfront observation",
          "[rgw][salad][catalog][catch-up][direct]")
{
    fixture scenario;
    effect.frontier = 2;
    CHECK(0 == scenario.deliver(true));
    CHECK(std::vector<std::string> {"apply:3", "cleanup"} == effect.calls);
    CHECK(effect.limits.empty());
}

TEST_CASE("Catalog publication borrows a canonical frame after its native OLH epoch",
          "[rgw][salad][catalog][catch-up][olh]")
{
    for (const auto epoch : std::array<std::optional<std::uint64_t>, 3> {
            std::nullopt, 0, 17}) {
        for (const bool full : {false, true}) {
            INFO("known=" << epoch.has_value() << " epoch=" << epoch.value_or(0)
                 << " full=" << full);
            fixture scenario;
            effect.frontier = 2;
            cls::rgw::salad::encode_olh_epoch(epoch, true, scenario.prefix);
            CHECK((epoch ? 9u : 1u) == scenario.prefix.length());
            CHECK(0 == scenario.deliver(full));
            CHECK(3 == effect.frontier);
            const auto expected = full
                ? std::vector<std::string> {"apply:3", "cleanup"}
                : std::vector<std::string> {"read:2", "apply:3", "cleanup"};
            CHECK(expected == effect.calls);
        }
    }
}

TEST_CASE("Final foreground catalog delivery joins staged successor work once",
          "[rgw][salad][catalog][catch-up][join]")
{
    for (const bool canonical : {true, false}) {
        fixture scenario;
        effect.work = rgw_cls_salad_source_work {
            .position = 1, .identity = effect.rows.back().event.source,
            .state = rgw_cls_salad_source_work_state::awaiting_join};
        effect.staged = effect.rows.back().event;
        effect.frontier = 3;
        effect.joined_position = 4;
        auto event = native_event(4);
        event.source.token = scenario.token;
        effect.rows.push_back({integration::rgw_metadata_event_marker_for({4}), std::move(event)});
        auto expected = std::vector<std::string> {"work:staged", "placement", "join",
                                                "read:3", "apply:4", "cleanup"};
        if (!canonical) {
            expected.insert(std::begin(expected), "work:event");
        }
        CHECK(0 == scenario.deliver(false, rgw_cls_salad_source_work_state::awaiting_join,
                                   false, canonical));
        CHECK(expected == effect.calls);
        CHECK(4 == effect.frontier);
    }
}

TEST_CASE("A terminal source race uses its recorded result without joining again",
          "[rgw][salad][catalog][catch-up][join][replay]")
{
    for (const auto state : {rgw_cls_salad_source_work_state::published,
                             rgw_cls_salad_source_work_state::no_op}) {
        fixture scenario;
        effect.frontier = 2;
        effect.work = rgw_cls_salad_source_work {
            .position = 1, .identity = effect.rows.back().event.source,
            .state = state,
            .event_position = rgw_cls_salad_source_work_state::published == state ? 3u : 0u};
        CHECK(0 == scenario.deliver(false, rgw_cls_salad_source_work_state::awaiting_join));
        CHECK(std::end(effect.calls) == std::ranges::find(effect.calls, std::string {"placement"}));
        CHECK(std::end(effect.calls) == std::ranges::find(effect.calls, std::string {"join"}));
        CHECK("work:staged" == effect.calls.front());
        CHECK((rgw_cls_salad_source_work_state::no_op == state ? 1 : 4) == effect.calls.size());
    }
}

TEST_CASE("Intermediate version completion defers its join without I/O",
          "[rgw][salad][catalog][catch-up][join][intermediate]")
{
    fixture scenario;
    CHECK(0 == scenario.deliver(false, rgw_cls_salad_source_work_state::awaiting_join, true));
    CHECK(effect.calls.empty());
}

TEST_CASE("Failed foreground joins retain an error instead of acknowledging the catalog",
          "[rgw][salad][catalog][catch-up][join][failure]")
{
    for (const auto failure : {operation::metadata_source_repair_failure_kind::retry,
                               operation::metadata_source_repair_failure_kind::invalidate}) {
        fixture scenario;
        effect.work = rgw_cls_salad_source_work {
            .position = 1, .identity = effect.rows.back().event.source,
            .state = rgw_cls_salad_source_work_state::awaiting_join};
        effect.staged = effect.rows.back().event;
        effect.join_failure = failure;
        CHECK((operation::metadata_source_repair_failure_kind::retry == failure ? -EAGAIN : -ESTALE)
              == scenario.deliver(false, rgw_cls_salad_source_work_state::awaiting_join));
        CHECK(std::vector<std::string> {"work:staged", "placement", "join"} == effect.calls);
        CHECK(0 == effect.frontier);
    }
}

TEST_CASE("Foreground join rejects a receipt for another operation before placement lookup",
          "[rgw][salad][catalog][catch-up][join][identity]")
{
    fixture scenario;
    effect.work = rgw_cls_salad_source_work {
        .position = 1, .identity = effect.rows.back().event.source,
        .state = rgw_cls_salad_source_work_state::awaiting_join};
    effect.work->identity.object_name = "foreign-object";
    effect.work->identity.bucket_instance = "foreign-bucket";
    CHECK(-EIO == scenario.deliver(false, rgw_cls_salad_source_work_state::awaiting_join));
    CHECK(std::vector<std::string> {"work:staged"} == effect.calls);
}

TEST_CASE("Native publication uses one RPC and the authoritative compact result",
          "[rgw][salad][catalog][publish][reply]")
{
    fixture scenario;
    integration::rgw_metadata_source_partition source {scenario.source, scenario.source_object};
    auto event = effect.rows.back().event;
    // The native publisher encodes trusted mutation bytes without a validation-only domain conversion:
    event.mutations.append("opaque-native-mutations");
    auto work = integration::metadata_source_work_for(rgw_cls_salad_source_work {
        .position = 1, .identity = event.source,
        .state = rgw_cls_salad_source_work_state::awaiting_join});
    for (const bool replayed : {false, true}) {
        effect.calls.clear();
        effect.publication.replayed = replayed;
        const auto result = source.publish(work, event, {});
        REQUIRE(result.has_value());
        CHECK(std::vector<std::string> {"publish"} == effect.calls);
        CHECK("event-3" == result->work.token);
        CHECK(5 == result->work.position.value);
        CHECK(2 == result->work.attempts);
        CHECK(0 == result->work.retry_after);
        CHECK(6 == std::get<operation::metadata_source_work_published>(result->work.state).event.value);
        CHECK(8 == result->partition.work_high_water.value);
        CHECK(7 == result->partition.event_high_water.value);
        CHECK(3 == result->partition.invalidation_generation);
        CHECK(replayed == result->replayed);
    }
}

TEST_CASE("Native publication retries legacy only after a definitive request rejection",
          "[rgw][salad][catalog][publish][compatibility]")
{
    for (const int status : {0, -EINVAL, -EOPNOTSUPP, -EIO, -ETIMEDOUT, -ECANCELED}) {
        fixture scenario;
        integration::rgw_metadata_source_partition source {scenario.source, scenario.source_object};
        auto event = effect.rows.back().event;
        event.mutations.append("opaque-native-mutations");
        auto work = integration::metadata_source_work_for(rgw_cls_salad_source_work {
            .position = 1, .identity = event.source,
            .state = rgw_cls_salad_source_work_state::awaiting_join});
        effect.publication_status = status;
        effect.malformed_publication_reply = 0 == status;
        const auto result = source.publish(std::move(work), std::move(event), {});
        const bool compatible = -EINVAL == status || -EOPNOTSUPP == status;
        CHECK(compatible == result.has_value());
        auto expected = std::vector<std::string> {"publish"};
        if (compatible) {
            REQUIRE(result.has_value());
            expected.push_back("legacy-publish");
            CHECK(result->replayed);
            CHECK(3 == std::get<operation::metadata_source_work_published>(result->work.state).event.value);
        }
        CHECK(expected == effect.calls);
    }
}

TEST_CASE("A running recovery worker removes cleanup from foreground acknowledgement",
          "[rgw][salad][catalog][catch-up][collection][deferred]")
{
    for (const bool full : {false, true}) {
        fixture scenario;
        scenario.defer_source_cleanup = true;
        effect.frontier = 2;
        effect.retention_status = -ETIMEDOUT;
        CHECK(0 == scenario.deliver(full));
        CHECK(3 == effect.frontier);
        CHECK(std::end(effect.calls) == std::ranges::find(effect.calls, std::string {"cleanup"}));
        CHECK(std::end(effect.calls) == std::ranges::find(effect.calls, std::string {"collect"}));
    }

    fixture failed;
    failed.defer_source_cleanup = true;
    effect.apply_status = -ETIMEDOUT;
    CHECK(-ETIMEDOUT == failed.deliver(true));
    CHECK(0 == effect.frontier);
}

TEST_CASE("Foreground publication without a worker retains one collection page",
          "[rgw][salad][catalog][collection][foreground]")
{
    fixture scenario;
    effect.frontier = 2;
    effect.retention_status = 0;
    effect.collection_pages_remaining = 3;
    CHECK(0 == scenario.deliver(true));
    CHECK(3 == effect.frontier);
    CHECK(std::vector<std::string> {"apply:3", "cleanup", "collect"} == effect.calls);
    CHECK(2 == effect.collection_pages_remaining);
}

TEST_CASE("Source collection drains bounded pages and resumes a retained frontier",
          "[rgw][salad][catalog][collection][bounded]")
{
    fixture scenario;
    integration::rgw_metadata_source_partition source {scenario.source, scenario.source_object};
    const auto& capture = scenario.capture;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds {5};
    effect.retention_status = 0;
    effect.collection_pages_remaining = 3;

    const auto first = rgw::salad::rados::collect_catalog_source(
        source, capture, {600}, deadline, {}, 2);
    REQUIRE(first.has_value());
    CHECK(2 == first->pages);
    CHECK(first->more);
    CHECK(1 == effect.collection_pages_remaining);

    const auto next = rgw::salad::rados::collect_catalog_source(
        source, capture, {600}, deadline, {}, 2);
    REQUIRE(next.has_value());
    CHECK(1 == next->pages);
    CHECK_FALSE(next->more);
    CHECK(0 == effect.collection_pages_remaining);
    for (const auto& page : effect.collections) {
        CHECK(integration::rgw_metadata_event_marker_for({600}) == page.marker);
        CHECK(operation::maximum_metadata_capture_page_records == page.maximum);
    }
}

TEST_CASE("Retention-blocked collection yields instead of spinning on ineligible history",
          "[rgw][salad][catalog][collection][retention]")
{
    fixture scenario;
    integration::rgw_metadata_source_partition source {scenario.source, scenario.source_object};
    const auto& capture = scenario.capture;
    effect.retention_status = 0;
    effect.collection_pages_remaining = 3;
    effect.collection_blocked = true;
    const auto result = rgw::salad::rados::collect_catalog_source(
        source, capture, {600}, std::chrono::steady_clock::now() + std::chrono::seconds {5}, {});
    REQUIRE(result.has_value());
    CHECK(1 == result->pages);
    CHECK_FALSE(result->more);
    CHECK(3 == effect.collection_pages_remaining);
    CHECK(1 == effect.collections.size());
}

TEST_CASE("Collection respects cancellation and deadlines between native calls",
          "[rgw][salad][catalog][collection][control]")
{
    fixture scenario;
    integration::rgw_metadata_source_partition source {scenario.source, scenario.source_object};
    const auto& capture = scenario.capture;
    effect.retention_status = 0;
    effect.collection_pages_remaining = 3;
    std::stop_source cancellation;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds {5};
    auto expected_error = 0;
    auto expected_pages = std::uint32_t {0};

    SECTION("Already cancelled calls perform no native work") {
        cancellation.request_stop();
        expected_error = -ECANCELED;
    }
    SECTION("An elapsed budget leaves maintenance pending without native work") {
        deadline = std::chrono::steady_clock::now();
    }
    SECTION("Cancellation after a page prevents another native call") {
        effect.on_collection = [&] { cancellation.request_stop(); };
        expected_error = -ECANCELED;
        expected_pages = 1;
    }
    SECTION("The budget is checked again after a native call") {
        deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds {100};
        effect.on_collection = [&] { std::this_thread::sleep_until(deadline); };
        expected_pages = 1;
    }

    const auto result = rgw::salad::rados::collect_catalog_source(
        source, capture, {600}, deadline, cancellation.get_token());
    if (expected_error) {
        REQUIRE_FALSE(result.has_value());
        CHECK(expected_error == result.error());
    }
    if (!expected_error) {
        REQUIRE(result.has_value());
        CHECK(result->more);
        CHECK(expected_pages == result->pages);
    }
    CHECK(expected_pages == effect.collections.size());
    CHECK(3 - expected_pages == effect.collection_pages_remaining);
}

TEST_CASE("Collection errors retain retryable work and do not become successful drain",
          "[rgw][salad][catalog][collection][failure]")
{
    for (const int status : {-ENOENT, -ERANGE, -ESTALE, -EIO, -ETIMEDOUT}) {
        fixture scenario;
        integration::rgw_metadata_source_partition source {scenario.source, scenario.source_object};
        const auto& capture = scenario.capture;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds {5};
        effect.retention_status = status;
        auto retained = rgw::salad::rados::collect_catalog_source(source, capture, {600}, deadline, {});
        REQUIRE_FALSE(retained.has_value());
        const auto unavailable = -ENOENT == status || -ERANGE == status || -ESTALE == status;
        CHECK((unavailable ? -ESTALE : status) == retained.error());
        CHECK(effect.collections.empty());

        effect.retention_status = 0;
        effect.collection_status = status;
        effect.collection_pages_remaining = 3;
        const auto failed = rgw::salad::rados::collect_catalog_source(source, capture, {600}, deadline, {});
        REQUIRE_FALSE(failed.has_value());
        CHECK(status == failed.error());
        CHECK(3 == effect.collection_pages_remaining);

        effect.collection_status = 0;
        const auto resumed = rgw::salad::rados::collect_catalog_source(source, capture, {600}, deadline, {});
        REQUIRE(resumed.has_value());
        CHECK(3 == resumed->pages);
        CHECK_FALSE(resumed->more);
    }
}
