// Run native OLH cleanup policy with head and index effects interposed
#include "driver/rados/rgw_rados.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "salad/attachment/rados/rados_catalog_generation.h"
#include "services/svc_zone.h"

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <initializer_list>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace {

using mutation = RGWRados::Object::Delete::MutationState;
using catalog_binding = rgw::salad::operation::catalog_operation_binding;

struct effects final
{
    RGWObjState state;

    std::optional<catalog_binding> binding;
    std::optional<catalog_binding> admitted_binding;

    std::vector<std::string> calls;

    mutation outcome = mutation::not_committed;

    int admission_status = 0;
    int index_status = -EIO;

    std::vector<std::string> initialized_tags;
    std::vector<ceph::real_time> initialized_times;
    std::string submitted_tag;
    std::string cancelled_tag;
    bool actual_initializer = false;

    unsigned admissions = 0;
    unsigned frozen_submissions = 0;
    unsigned head_conflicts = 0;
    unsigned initializations = 0;
    unsigned submissions = 0;
    unsigned cancellations = 0;
    unsigned updates = 0;
    unsigned head_writes = 0;

    bool rotate_binding = false;
};

effects observed;

int submit(mutation *outcome)
{
    observed.calls.push_back("index");
    ++observed.submissions;
    CHECK(nullptr != outcome);
    if (outcome) {
        *outcome = observed.outcome;
    }

    return observed.index_status;
}

} // anonymous namespace

librados::Rados *RGWRados::get_rados_handle()
{
    static librados::Rados client;
    return &client;
}

namespace rgw::salad::attachment {

auto catalog_binding_for_object(
    const DoutPrefixProvider&, optional_yield, librados::Rados&, RGWSI_Zone&,
    const RGWBucketInfo&, const rgw_obj& object, rgw_rados_ref *)
    -> std::expected<std::optional<catalog_binding>, int>
{
    CHECK("object" == object.key.name);
    CHECK("version" == object.key.instance);
    ++observed.admissions;
    observed.calls.push_back("admit");
    if (observed.admission_status < 0) {
        return std::unexpected(observed.admission_status);
    }
    observed.admitted_binding = observed.binding;
    return observed.binding;
}

} // namespace rgw::salad::attachment

int RGWRados::prepare_olh_modification(
    const DoutPrefixProvider *, const RGWBucketInfo&, const rgw_obj&,
    OLHModification&, RGWModifyOp, const rgw_bucket_dir_entry_meta *, optional_yield)
{
    return 0;
}

int RGWRados::get_obj_state(
    const DoutPrefixProvider *, RGWObjectCtx *, RGWBucketInfo&, const rgw_obj&,
    RGWObjState **state, RGWObjManifest **manifest, const bool follow, optional_yield, bool)
{
    observed.calls.push_back("state");
    CHECK_FALSE(follow);
    *state = &observed.state;
    *manifest = nullptr;
    return 0;
}

int RGWRados::olh_init_modification(
    const DoutPrefixProvider *, const RGWBucketInfo&, RGWObjState& state, const rgw_obj&,
    std::string *tag, optional_yield)
{
    observed.calls.push_back("init");
    ++observed.initializations;
    if (observed.initializations <= observed.head_conflicts) {
        return -ECANCELED;
    }
    if (observed.rotate_binding && observed.binding) {
        ++observed.binding->generation.value;
    }
    *tag = "olh-operation";
    state.olh_tag.append("olh-tag");
    state.exists = state.is_olh = true;
    return 0;
}

int RGWRados::olh_init_modification(
    const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket, RGWObjState& state,
    const rgw_obj& object, const OLHModification& modification, optional_yield y)
{
    observed.calls.push_back("init");
    ++observed.initializations;
    observed.initialized_tags.push_back(modification.operation_tag());
    observed.initialized_times.push_back(modification.pending.time);
    if (observed.initializations <= observed.head_conflicts) {
        return -ECANCELED;
    }
    if (observed.rotate_binding && observed.binding) {
        ++observed.binding->generation.value;
    }
    if (observed.actual_initializer) {
        return olh_init_modification_impl(dpp, bucket, state, object, modification, y);
    }
    state.olh_tag.append("olh-tag");
    state.exists = state.is_olh = true;
    return 0;
}

int RGWRados::obj_operate(
    const DoutPrefixProvider *, const RGWBucketInfo&, const rgw_obj&,
    librados::ObjectWriteOperation&&, optional_yield)
{
    ++observed.head_writes;
    return 0;
}

int RGWRados::bucket_index_link_olh(
    const DoutPrefixProvider *, RGWBucketInfo&, RGWObjState&, const rgw_obj&, bool,
    const std::string&, rgw_bucket_dir_entry_meta *, uint64_t, ceph::real_time, bool,
    optional_yield, rgw_zone_set *, bool, mutation *outcome)
{
    return submit(outcome);
}

int RGWRados::bucket_index_unlink_instance(
    const DoutPrefixProvider *, RGWBucketInfo&, const rgw_obj&, const std::string&,
    const std::string&, uint64_t, optional_yield, uint16_t, rgw_zone_set *, bool,
    mutation *outcome)
{
    return submit(outcome);
}

int RGWRados::bucket_index_link_olh(
    OLHModification& modification, const DoutPrefixProvider *,
    RGWBucketInfo&, RGWObjState&, const rgw_obj&, bool, const std::string& op_tag,
    rgw_bucket_dir_entry_meta *, uint64_t, ceph::real_time, bool, optional_yield,
    rgw_zone_set *, bool, mutation *outcome)
{
    ++observed.frozen_submissions;
    CHECK((modification.binding == observed.admitted_binding));
    observed.submitted_tag = op_tag;
    return submit(outcome);
}

int RGWRados::bucket_index_unlink_instance(
    OLHModification& modification, const DoutPrefixProvider *,
    RGWBucketInfo&, const rgw_obj&, const std::string& op_tag, const std::string&,
    uint64_t, optional_yield, uint16_t, rgw_zone_set *, bool, mutation *outcome)
{
    ++observed.frozen_submissions;
    CHECK((modification.binding == observed.admitted_binding));
    observed.submitted_tag = op_tag;
    return submit(outcome);
}

void RGWRados::olh_cancel_modification(
    const DoutPrefixProvider *, const RGWBucketInfo&, RGWObjState&, const rgw_obj&,
    const std::string& tag, optional_yield)
{
    observed.cancelled_tag = tag;
    ++observed.cancellations;
}

int RGWRados::update_olh(
    const DoutPrefixProvider *, RGWObjectCtx&, RGWObjState *, RGWBucketInfo&,
    const rgw_obj&, optional_yield, rgw_zone_set *, bool, bool, bool)
{
    ++observed.updates;
    return 0;
}

namespace {

struct native_fixture final
{
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};

    NoDoutPrefix dpp {&context, ceph_subsys_rgw};

    RGWSI_Zone zone {&context, nullptr, nullptr};

    RGWRados rados;

    RGWBucketInfo bucket;

    RGWObjectCtx objects {nullptr};

public:
    native_fixture()
    {
        observed = {};
        rados.set_context(&context);
        rados.svc.zone = &zone;
        bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
    }

public:
    int apply(const bool unlink, mutation *outcome)
    {
        const rgw_obj object {bucket.bucket, rgw_obj_key {"object", "version"}};
        return unlink
            ? rados.unlink_obj_instance(&dpp, objects, bucket, object, 17,
                null_yield, 0, false, nullptr, false, false, true, outcome)
            : rados.set_olh(&dpp, objects, bucket, object, false, nullptr, 17,
                {}, false, null_yield, nullptr, false, true, outcome);
    }
};

} // anonymous namespace

TEST_CASE("OLH catalog admission failure precedes physical head initialization",
          "[rgw][salad][olh][pre-head-binding][failure]")
{
    for (const auto error : {-EAGAIN, -ESTALE, -EIO, -ENOTSUP, -ETIMEDOUT}) {
        for (const bool unlink : {false, true}) {
            for (const bool receipt : {false, true}) {
                INFO("error=" << error << " unlink=" << unlink << " receipt=" << receipt);
                native_fixture scenario;
                observed.admission_status = error;
                auto outcome = mutation::not_committed;
                CHECK(error == scenario.apply(unlink, receipt ? &outcome : nullptr));
                CHECK(mutation::not_committed == outcome);
                CHECK(1 == observed.admissions);
                CHECK(0 == observed.initializations);
                CHECK(0 == observed.submissions);
                CHECK(0 == observed.cancellations);
                CHECK(0 == observed.updates);
                CHECK(std::vector<std::string> {"admit"} == observed.calls);
            }
        }
    }
}

TEST_CASE("OLH retries reuse the catalog admitted before physical head initialization",
          "[rgw][salad][olh][pre-head-binding][reuse]")
{
    namespace operation = rgw::salad::operation;
    const auto bindings = std::array<std::optional<catalog_binding>, 3> {
        std::nullopt,
        catalog_binding {operation::catalog_store_id_for<operation::rados_catalog_store>(), {17}},
        catalog_binding {operation::catalog_store_id_for<operation::foundationdb_catalog_store>(), {31}}
    };
    for (const auto& binding : bindings) {
        for (const bool unlink : {false, true}) {
            for (const auto conflicts : {0u, 1u}) {
                INFO("enrolled=" << binding.has_value() << " unlink=" << unlink
                     << " conflicts=" << conflicts);
                native_fixture scenario;
                observed.binding = binding;
                observed.rotate_binding = true;
                observed.head_conflicts = conflicts;
                observed.index_status = 0;
                observed.outcome = mutation::committed;
                auto outcome = mutation::not_committed;
                CHECK(0 == scenario.apply(unlink, &outcome));
                CHECK(mutation::committed == outcome);
                CHECK(1 == observed.admissions);
                CHECK(conflicts + 1 == observed.initializations);
                CHECK(1 == observed.submissions);
                CHECK(1 == observed.frozen_submissions);
                CHECK(0 == observed.cancellations);
                CHECK(0 == observed.updates);
                REQUIRE_FALSE(observed.calls.empty());
                CHECK("admit" == observed.calls.front());
            }
        }
    }
}

TEST_CASE("Native OLH head and index share the caller-owned pending identity",
          "[rgw][salad][olh][token-owner]")
{
    for (const bool unlink : {false, true}) {
        for (const auto conflicts : {0u, 1u}) {
            for (const auto status : {0, -EIO}) {
                INFO("unlink=" << unlink << " conflicts=" << conflicts << " status=" << status);
                native_fixture scenario;
                observed.actual_initializer = true;
                observed.head_conflicts = conflicts;
                observed.index_status = status;
                observed.outcome = status ? mutation::not_committed : mutation::committed;
                auto outcome = mutation::not_committed;
                CHECK(status == scenario.apply(unlink, &outcome));
                CHECK(observed.outcome == outcome);
                REQUIRE(conflicts + 1 == observed.initialized_tags.size());
                REQUIRE(conflicts + 1 == observed.initialized_times.size());
                CHECK(1 == observed.head_writes);
                CHECK(1 == observed.submissions);
                CHECK(observed.initialized_tags.back() == observed.submitted_tag);
                const auto pending = observed.state.attrset.find(
                    std::string {RGW_ATTR_OLH_PENDING_PREFIX} + observed.submitted_tag);
                REQUIRE(observed.state.attrset.end() != pending);
                RGWOLHPendingInfo info;
                auto cursor = pending->second.cbegin();
                decode(info, cursor);
                CHECK(cursor.end());
                CHECK(observed.initialized_times.back() == info.time);
                for (std::size_t i = 0; i < observed.initialized_tags.size(); ++i) {
                    const auto& tag = observed.initialized_tags[i];
                    REQUIRE(32 == tag.size());
                    uint64_t seconds = 0;
                    const auto parsed = std::from_chars(tag.data(), tag.data() + 16, seconds, 16);
                    CHECK(std::errc {} == parsed.ec);
                    CHECK(tag.data() + 16 == parsed.ptr);
                    CHECK(utime_t {observed.initialized_times[i]}.sec() == seconds);
                }
                CHECK((status ? 1u : 0u) == observed.cancellations);
                if (status) {
                    CHECK(observed.submitted_tag == observed.cancelled_tag);
                }
            }
        }
    }
}

TEST_CASE("Native OLH cleanup does not depend on requesting an outcome receipt",
          "[rgw][salad][olh][outcome][cleanup]")
{
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};
    NoDoutPrefix dpp {&context, ceph_subsys_rgw};
    RGWRados rados;
    rados.set_context(&context);
    RGWSI_Zone zone {&context, nullptr, nullptr};
    rados.svc.zone = &zone;
    RGWBucketInfo bucket;
    bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
    const rgw_obj object {bucket.bucket, rgw_obj_key {"object", "version"}};
    RGWObjectCtx objects {nullptr};
    for (const auto outcome : {mutation::not_committed, mutation::indeterminate,
                               mutation::publication_pending, mutation::committed}) {
        for (const bool unlink : {false, true}) {
            for (const bool receipt : {false, true}) {
                for (const bool skip_update : {false, true}) {
                    INFO("outcome=" << static_cast<unsigned>(outcome) << " unlink=" << unlink
                         << " receipt=" << receipt << " skip_update=" << skip_update);
                    observed = {};
                    observed.outcome = outcome;
                    auto result = mutation::not_committed;
                    auto *output = receipt ? &result : nullptr;
                    const auto status = unlink
                        ? rados.unlink_obj_instance(&dpp, objects, bucket, object, 17,
                            null_yield, 0, false, nullptr, false, false, skip_update, output)
                        : rados.set_olh(&dpp, objects, bucket, object, false, nullptr, 17,
                            {}, false, null_yield, nullptr, false, skip_update, output);
                    CHECK(-EIO == status);
                    CHECK(1 == observed.initializations);
                    CHECK(1 == observed.submissions);
                    CHECK((mutation::not_committed == outcome ? 1u : 0u) == observed.cancellations);
                    CHECK((skip_update ? 0u : 1u) == observed.updates);
                    if (receipt) {
                        CHECK(outcome == result);
                    }
                }
            }
        }
    }
}

TEST_CASE("Native OLH tags preserve their pending timestamp and fixed-length random fields",
          "[rgw][salad][olh][tag-format]")
{
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};
    NoDoutPrefix dpp {&context, ceph_subsys_rgw};
    RGWRados rados;
    rados.set_context(&context);
    RGWBucketInfo bucket;
    bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
    const rgw_obj object {bucket.bucket, rgw_obj_key {"object", ""}};
    RGWObjState state;
    std::string tag(100, 'x');
    observed = {};
    const auto lower_alphanumeric = [](const char c) {
        return ('0' <= c && c <= '9') || ('a' <= c && c <= 'z');
    };
    for (const auto attempt : {1u, 2u, 3u}) {
        REQUIRE(0 == rados.olh_init_modification_impl(
            &dpp, bucket, state, object, &tag, null_yield));
        REQUIRE(32 == tag.size());
        CHECK(std::ranges::all_of(std::string_view {tag}.substr(16), lower_alphanumeric));
        const auto pending = state.attrset.find(std::string {RGW_ATTR_OLH_PENDING_PREFIX} + tag);
        REQUIRE(state.attrset.end() != pending);
        RGWOLHPendingInfo info;
        auto cursor = pending->second.cbegin();
        decode(info, cursor);
        CHECK(cursor.end());
        uint64_t seconds = 0;
        const auto parsed = std::from_chars(tag.data(), tag.data() + 16, seconds, 16);
        CHECK(std::errc {} == parsed.ec);
        CHECK(tag.data() + 16 == parsed.ptr);
        CHECK(utime_t {info.time}.sec() == seconds);
        CHECK(32 == state.obj_tag.length());
        CHECK(32 == state.olh_tag.length());
        CHECK(std::ranges::all_of(state.obj_tag.to_str(), lower_alphanumeric));
        CHECK(std::ranges::all_of(state.olh_tag.to_str(), lower_alphanumeric));
        CHECK(attempt == observed.head_writes);
    }
}
