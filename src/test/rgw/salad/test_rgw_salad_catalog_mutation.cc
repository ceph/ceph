// Execute production acknowledgement policy with native source I/O interposed
#include "salad/attachment/rados/rgw_catalog_mutation.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_salad_completion.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "driver/rados/rgw_tools.h"
#include "services/svc_zone.h"

#include <catch2/catch_test_macros.hpp>

#include <cerrno>
#include <initializer_list>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace ceph::libfdb {

class database;

} // ceph::libfdb

namespace attachment = rgw::salad::attachment;
namespace operation = rgw::salad::operation;
using state = rgw_cls_salad_source_work_state;

namespace {

struct transport final
{
    std::optional<rgw_cls_salad_source_work> work;

    ceph::buffer::list *output = nullptr;

    int *method_status = nullptr;

    unsigned lookups = 0;
    unsigned source_copies = 0;
    unsigned database_borrows = 0;

    int status = 0;
};

transport effect;

struct fixture final
{
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};

    NoDoutPrefix dpp {&context, ceph_subsys_rgw};

    RGWSI_Zone zone {&context, nullptr, nullptr};

    librados::Rados cluster;

    librados::IoCtx source;

    rgw_bucket bucket {"tenant", "bucket", "instance"};

    std::string source_object {"index-shard"};
    std::string token {"link-token"};

    operation::catalog_operation_binding binding {
        .store = operation::catalog_store_id_for<operation::foundationdb_catalog_store>(),
        .generation = {1}
    };

public:
    fixture() { effect = {}; }

public:
    auto request() -> attachment::catalog_mutation_request
    {
        return {
            .dpp = dpp, .y = null_yield, .cluster = cluster, .zone = zone, .bucket = bucket,
            .source = source, .source_object = source_object, .source_partition = 0,
            .binding = binding, .token = token
        };
    }

    auto reply(const state outcome) -> ceph::buffer::list
    {
        ceph::buffer::list output;
        REQUIRE(0 == cls::rgw::salad::encode_completion_reply(
            outcome, state::published == outcome ? 1 : 0, {}, 64, output));

        return output;
    }

    void stored(const state outcome)
    {
        effect.work.emplace();
        auto& work = *effect.work;
        work.position = 1;
        work.identity = {
            .token = token, .tenant = bucket.tenant, .bucket_name = bucket.name,
            .bucket_instance = bucket.bucket_id, .object_name = "object",
            .object_instance = "version-1", .kind = rgw_cls_salad_source_work_kind::link
        };
        work.state = outcome;
        work.event_position = state::published == outcome ? 1 : 0;
        if (state::invalidated == outcome) {
            work.invalidation_generation = 1;
            work.invalidation_reason = "source invalidated";
        }
    }

};

} // anonymous namespace

bool librados::IoCtx::is_valid() const { return true; }
void librados::IoCtx::dup(const IoCtx&) { ++effect.source_copies; }

void librados::ObjectOperation::exec_impl(
    const char *class_name, const char *method, ceph::buffer::list& input,
    ceph::buffer::list *output, int *method_status)
{
    CHECK("rgw" == std::string_view {class_name});
    CHECK("bucket_salad_source_work_get" == std::string_view {method});
    rgw_cls_salad_source_work_get_op request;
    auto cursor = input.cbegin();
    decode(request, cursor);
    CHECK(cursor.end());
    CHECK("link-token" == request.token);
    CHECK_FALSE(request.include_staged);
    CHECK(request.include_event);
    effect.output = output;
    effect.method_status = method_status;
}

int rgw_rados_operate(
    const DoutPrefixProvider *, librados::IoCtx&, const std::string& object,
    librados::ObjectReadOperation&&, ceph::buffer::list *, optional_yield, int,
    const jspan_context *, version_t *)
{
    CHECK("index-shard" == object);
    ++effect.lookups;
    if (0 > effect.status) {
        return effect.status;
    }

    REQUIRE(nullptr != effect.output);
    REQUIRE(nullptr != effect.method_status);
    rgw_cls_salad_source_work_get_ret reply;
    reply.partition.work_high_water = 1;
    reply.partition.event_high_water = effect.work ? effect.work->event_position : 0;
    reply.work = effect.work;
    encode(reply, *effect.output);
    *effect.method_status = 0;
    return 0;
}

namespace rgw::salad::integration {

std::shared_ptr<ceph::libfdb::database> fdb_metadata_database()
{
    ++effect.database_borrows;
    return {};
}

} // rgw::salad::integration

TEST_CASE("Only intermediate version completion accepts an unfinished catalog join",
          "[rgw][salad][catalog][acknowledgement][join]")
{
    for (const bool direct : {false, true}) {
        for (const bool allow_awaiting_join : {false, true}) {
            INFO("direct=" << direct << " intermediate=" << allow_awaiting_join);
            fixture scenario;
            scenario.stored(state::awaiting_join);
            const auto completion = scenario.reply(state::awaiting_join);
            auto request = scenario.request();
            CHECK_FALSE(request.allow_awaiting_join);
            request.completion = direct ? &completion : nullptr;
            request.allow_awaiting_join = allow_awaiting_join;

            CHECK((allow_awaiting_join ? 0 : -EAGAIN) == attachment::apply_catalog_mutation(request));
            CHECK((direct ? 0u : 1u) == effect.lookups);
            CHECK((direct && allow_awaiting_join ? 0u : 1u) == effect.source_copies);
            CHECK((allow_awaiting_join ? 0u : 1u) == effect.database_borrows);
        }
    }
}

TEST_CASE("Catalog join permission cannot turn other unfinished outcomes into success",
          "[rgw][salad][catalog][acknowledgement][outcome]")
{
    for (const auto outcome : {state::no_op, state::open, state::invalidated, state::published}) {
        for (const bool direct : {false, true}) {
            for (const bool allow_awaiting_join : {false, true}) {
                INFO("state=" << static_cast<unsigned>(outcome) << " direct=" << direct
                     << " intermediate=" << allow_awaiting_join);
                fixture scenario;
                scenario.stored(outcome);
                const auto completion = scenario.reply(outcome);
                auto request = scenario.request();
                request.completion = direct ? &completion : nullptr;
                request.allow_awaiting_join = allow_awaiting_join;
                const auto expected = state::no_op == outcome ? 0
                    : state::invalidated == outcome ? -EIO : -EAGAIN;

                CHECK(expected == attachment::apply_catalog_mutation(request));
                CHECK((direct ? 0u : 1u) == effect.lookups);
                CHECK((direct && state::published != outcome ? 0u : 1u) == effect.source_copies);
                CHECK((state::published == outcome ? 1u : 0u) == effect.database_borrows);
            }
        }
    }
}

TEST_CASE("Final catalog acknowledgement preserves source and completion errors",
          "[rgw][salad][catalog][acknowledgement][failure]")
{
    fixture scenario;
    auto request = scenario.request();
    int expected = -EIO;
    ceph::buffer::list completion;
    SECTION("Missing source work") {}
    SECTION("Native read failure") { effect.status = expected = -ETIMEDOUT; }
    SECTION("Truncated direct result") { request.completion = &completion; }
    SECTION("Trailing direct result") {
        completion = scenario.reply(state::awaiting_join);
        completion.append("x", 1);
        request.completion = &completion;
    }
    SECTION("Prefix consumes the complete result") {
        completion = scenario.reply(state::no_op);
        request.completion = &completion;
        request.completion_prefix_bytes = completion.length();
    }
    SECTION("Prefix extends beyond the result") {
        completion = scenario.reply(state::no_op);
        request.completion = &completion;
        request.completion_prefix_bytes = completion.length() + 1;
    }
    SECTION("Maximum prefix cannot wrap into a result") {
        completion = scenario.reply(state::no_op);
        request.completion = &completion;
        request.completion_prefix_bytes = std::numeric_limits<unsigned>::max();
    }

    CHECK(expected == attachment::apply_catalog_mutation(request));
    CHECK(0 == effect.database_borrows);
}

TEST_CASE("RADOS catalog acknowledgement stays independent of FDB join policy",
          "[rgw][salad][catalog][acknowledgement][rados]")
{
    fixture scenario;
    scenario.binding.store = operation::catalog_store_id_for<operation::rados_catalog_store>();
    CHECK(0 == attachment::apply_catalog_mutation(scenario.request()));
    CHECK(0 == effect.lookups);
    CHECK(0 == effect.database_borrows);
}
