// Native retry and submission policies run in librgw; backend effects are replaced.
#include <algorithm>
#include <cerrno>
#include <functional>
#include <iterator>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <dlfcn.h>

#include <catch2/catch_test_macros.hpp>

#include "cls/version/cls_version_ops.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "driver/rados/rgw_rados.h"
#include "driver/rados/rgw_multipart.h"
#include "driver/rados/rgw_sal_rados.h"
#include "rgw_quota.h"
#include "salad/implementation/mutation.h"
#include "services/svc_zone_utils.h"

namespace {

struct submission_effect final {
    std::vector<bool> assume_absent;
    std::vector<std::pair<int, rgw::mutation_state>> outcomes;
};

submission_effect effect;

} // anonymous namespace

extern "C" int SALAD_MULTIPART_WRITE_BODY(
    RGWRados::Object::Write *write, const uint64_t size, const uint64_t accounted,
    std::map<std::string, ceph::buffer::list>&, const bool assume_absent,
    void *, const req_context&, jspan_context&, const bool)
{
    CHECK(17 == size);
    CHECK(0 == accounted);
    const auto attempt = effect.assume_absent.size();
    effect.assume_absent.push_back(assume_absent);
    REQUIRE(attempt < effect.outcomes.size());
    const auto [status, mutation] = effect.outcomes[attempt];
    write->result.mutation_state = mutation;
    return status;
}

TEST_CASE("Exclusive metadata creation never retries a collision as an overwrite",
          "[rgw][multipart][creation][retry]")
{
    RGWRados rados;
    RGWBucketInfo bucket;
    RGWObjectCtx context {nullptr};
    const rgw_obj metadata {bucket.bucket, rgw_obj_key {"upload.meta"}};
    RGWRados::Object target {&rados, bucket, context, metadata};
    RGWRados::Object::Write write {&target};
    std::map<std::string, ceph::buffer::list> attrs;
    const req_context request {nullptr, null_yield, nullptr};
    jspan_context trace {false, false};
    write.meta.flags = PUT_OBJ_CREATE_EXCL;

    SECTION("A known collision remains not committed") {
        effect = {.outcomes = {{-EEXIST, rgw::mutation_state::not_committed}}};
        CHECK(-EEXIST == write.write_meta(17, 0, attrs, request, trace, false));
        CHECK(rgw::mutation_state::not_committed == write.result.mutation_state);
    }
    SECTION("An indeterminate submission is not retried") {
        effect = {.outcomes = {{-ETIMEDOUT, rgw::mutation_state::indeterminate}}};
        CHECK(-ETIMEDOUT == write.write_meta(17, 0, attrs, request, trace, false));
        CHECK(rgw::mutation_state::indeterminate == write.result.mutation_state);
    }
    SECTION("Ordinary writes retain their existing fallback") {
        write.meta.flags = PUT_OBJ_CREATE;
        effect = {.outcomes = {{-EEXIST, rgw::mutation_state::not_committed},
                               {-EIO, rgw::mutation_state::not_committed}}};
        CHECK(-EIO == write.write_meta(17, 0, attrs, request, trace, false));
        CHECK((effect.assume_absent == std::vector<bool> {true, false}));
        return;
    }
    SECTION("An unpublished committed write is never retried as an overwrite") {
        write.meta.flags = PUT_OBJ_CREATE;
        effect = {.outcomes = {{-EEXIST, rgw::mutation_state::publication_pending}}};
        CHECK(-EEXIST == write.write_meta(17, 0, attrs, request, trace, false));
        CHECK(rgw::mutation_state::publication_pending == write.result.mutation_state);
    }
    SECTION("An unacknowledged index collision is never retried as an overwrite") {
        write.meta.flags = PUT_OBJ_CREATE;
        effect = {.outcomes = {{-EEXIST, rgw::mutation_state::indeterminate}}};
        CHECK(-EEXIST == write.write_meta(17, 0, attrs, request, trace, false));
        CHECK(rgw::mutation_state::indeterminate == write.result.mutation_state);
    }
    CHECK((effect.assume_absent == std::vector<bool> {true}));
}

namespace {

struct native_submission final {
    std::unique_ptr<RGWObjState> state;
    std::vector<std::string> calls;
    std::vector<int> index_outcomes;
    std::vector<bool> index_waits;
    RGWModifyOp operation = CLS_RGW_OP_ADD;
    int source_status = 0;
    int publication_status = -EIO;
    int index_admission_status = 0;
    int prepare_status = 0;
    bool publication_committed = false;
    bool publication_pending = false;
    bool commit_on_error = false;
    bool body_exists = false;
    bool pending = false;
    bool multipart_metadata = true;
    bool actual_completion = false;
    bool actual_prepare = false;
    bool foundationdb_catalog = false;
    bool rados_catalog = false;
    std::vector<bool> required_catalog_replies;
    std::vector<bool> prepared_sources;
    bool actual_atomic = false;
    bool reset_head = false;
    bool supplied_tag = false;
    std::string staged_tag;
    unsigned typed_completions = 0;
    unsigned typed_retirements = 0;
    unsigned version_checks = 0;
    unsigned source_creates = 0;
    unsigned source_existence_checks = 0;
    unsigned reservation_comparisons = 0;
    unsigned reservation_removals = 0;
    bool alter_initialization_during_state = false;
    std::optional<obj_version> deletion_version;
    std::optional<obj_version> initialization_version;
    obj_version *caller_initialization_version = nullptr;
    obj_version submitted_version;
    bool advance_version_at_prepare = false;
    std::string retirement_tag;
    std::list<rgw_obj_index_key> removed_parts;
    unsigned typed_retirement_cancels = 0;
    unsigned shard_initializations = 0;
    unsigned cancellations = 0;
    unsigned quota_updates = 0;
    unsigned atomic_completions = 0;

    std::map<std::string, ceph::buffer::list> completion_attrs;

    uint64_t completion_head_bytes = 0;

    std::vector<bool> pg_requests;

    ceph::buffer::list *pg_reply = nullptr;

    uint64_t native_pg_version = 11;
    uint64_t supplied_pg_version = 17;

    unsigned pg_reply_bytes = sizeof(uint64_t);

    int head_flags = 0;

    bool supply_pg_version = true;
};

native_submission native;

int index_completion(const bool wait)
{
    const auto attempt = native.index_waits.size();
    native.index_waits.push_back(wait);
    if (!wait) {
        return native.index_admission_status;
    }
    const auto status = attempt < native.index_outcomes.size()
        ? native.index_outcomes[attempt] : native.publication_status;
    if (0 <= status) {
        native.pending = false;
    }
    return status;
}

struct quota_effect final : RGWQuotaHandler {
    int check_quota(const DoutPrefixProvider *, const rgw_owner&, const rgw_bucket&,
                    const RGWQuota&, uint64_t, uint64_t, optional_yield) override
    {
        FAIL("Submission does not perform a quota admission check");
        return -EIO;
    }

    void update_stats(const rgw_owner&, rgw_bucket&, int, uint64_t, uint64_t) override
    {
        ++native.quota_updates;
    }
};

struct native_fixture final : RGWRados {
    CephContext context {CEPH_ENTITY_TYPE_CLIENT};
    NoDoutPrefix dpp {&context, ceph_subsys_rgw};
    ::librados::Rados tracing_client;
    std::unique_ptr<rgw::sal::RadosStore> tracing_driver;
    RGWSI_ZoneUtils zone_utils {&context};
    quota_effect quota;
    RGWBucketInfo bucket;

    native_fixture()
    {
        native = {};
        native.state = std::make_unique<RGWObjState>();
        native.state->is_atomic = true;
        native.state->write_tag = "creation-attempt";
        set_context(&context);
        // Reuse an unconnected native driver for the compiled tracing path.
        REQUIRE(0 == tracing_client.init_with_context(&context));
        tracing_driver = std::make_unique<rgw::sal::RadosStore>(
            neorados::RADOS::make_with_librados(tracing_client));
        set_store(tracing_driver.get());
        svc.zone_utils = &zone_utils;
        quota_handler = &quota;
        bucket.bucket = rgw_bucket {"tenant", "bucket", "instance"};
    }

    struct outcome final {
        int status;
        rgw::mutation_state mutation;
        bool cancelled;
    };

    void enable_metadata_journal() { salad_metadata_journal = true; }

    auto submit(const RGWObjCategory category = RGWObjCategory::MultiMeta,
                const bool report_mutation = true, const bool exclusive = true) -> outcome
    {
        using actual_body = int (*)(RGWRados::Object::Write *, uint64_t, uint64_t,
            std::map<std::string, ceph::buffer::list>&, bool, void *,
            const req_context&, jspan_context&, bool);
        const auto function = reinterpret_cast<actual_body>(
            ::dlsym(RTLD_NEXT, SALAD_MULTIPART_WRITE_BODY_NAME));
        REQUIRE(nullptr != function);

        native.multipart_metadata = RGWObjCategory::MultiMeta == category;
        native.operation = native.multipart_metadata
            ? (native.initialization_version ? CLS_RGW_OP_INITIALIZE : CLS_RGW_OP_CREATE)
            : CLS_RGW_OP_ADD;
        RGWObjectCtx objects {nullptr};
        rgw_obj_key key {"key.2~upload.meta"};
        if (native.multipart_metadata || RGWObjCategory::MultiPart == category) {
            key.ns = RGW_OBJ_NS_MULTIPART;
        }
        const rgw_obj metadata {bucket.bucket, key};
        RGWRados::Object target {this, bucket, objects, metadata};
        target.set_versioning_disabled(true);
        RGWRados::Bucket index {this, bucket};
        RGWRados::Bucket::UpdateIndex update {&index, metadata};
        RGWRados::Object::Write write {&target};
        write.meta.flags = native.initialization_version ? 0 :
            exclusive ? PUT_OBJ_CREATE_EXCL : PUT_OBJ_CREATE;
        native.reset_head = !exclusive && !native.initialization_version;
        write.meta.multipart_reservation = native.initialization_version;
        if (write.meta.multipart_reservation) {
            native.submitted_version = *write.meta.multipart_reservation;
            native.caller_initialization_version = &*write.meta.multipart_reservation;
            native.state->exists = true;
            native.state->attrset[rgw::multipart::metadata_reservation_attribute].append("\1", 1);
        }
        write.meta.report_mutation_state = report_mutation;
        write.meta.category = category;
        if (native.multipart_metadata) {
            write.meta.multipart.emplace();
        }
        ceph::buffer::list body;
        body.append("metadata body");
        write.meta.data = &body;
        std::map<std::string, ceph::buffer::list> attrs;
        if (native.supply_pg_version) {
            encode(native.supplied_pg_version, attrs[RGW_ATTR_PG_VER]);
        }
        encode(std::uint32_t {1}, attrs[RGW_ATTR_SOURCE_ZONE]);
        if (native.supplied_tag) {
            attrs[RGW_ATTR_ID_TAG].append("caller-tag");
        }
        const req_context request {&dpp, null_yield, nullptr};
        jspan_context trace {false, false};
        // Bypass only the retry-test interposition above, executing native submission.
        const auto status = function(&write, body.length(), 0, attrs, true,
                                     &update, request, trace, false);
        native.caller_initialization_version = nullptr;
        return {status, write.result.mutation_state, write.meta.canceled};
    }

    auto remove(const rgw_obj_key& key, const bool report_mutation = true) -> outcome
    {
        native.operation = RGW_OBJ_NS_MULTIPART == key.ns && key.name.ends_with(".meta") &&
          native.deletion_version && native.deletion_version->ver &&
          !native.deletion_version->tag.empty() &&
          std::ranges::all_of(native.removed_parts, [](const auto& part) {
              return part.name.starts_with("_multipart_") && !part.name.ends_with(".meta");
          }) ? CLS_RGW_OP_RETIRE : CLS_RGW_OP_DEL;
        native.multipart_metadata = false; // Deletion prepares no creation descriptor.
        native.state->exists = native.body_exists = true;
        RGWObjectCtx objects {nullptr};
        const rgw_obj metadata {bucket.bucket, key};
        RGWRados::Object target {this, bucket, objects, metadata};
        target.set_versioning_disabled(true);
        RGWRados::Object::Delete deletion {&target};
        deletion.params.report_mutation_state = report_mutation;
        deletion.params.remove_objs = native.removed_parts.empty() ? nullptr : &native.removed_parts;
        if (native.deletion_version) {
            native.submitted_version = *native.deletion_version;
            deletion.params.check_objv = &*native.deletion_version;
        }
        const auto status = deletion.delete_obj(null_yield, &dpp, false, false, false);
        return {status, deletion.result.mutation_state, 0 != native.cancellations};
    }
};

} // anonymous namespace

extern "C" std::string SALAD_SUBMISSION_TRACE_ID(RGWSI_ZoneUtils *, uint64_t)
{
    return "submission-trace";
}

extern "C" int SALAD_SUBMISSION_STATE(
    RGWRados::Object *, const DoutPrefixProvider *, RGWObjState **state,
    RGWObjManifest **manifest, bool, optional_yield, bool)
{
    if (native.alter_initialization_during_state && native.caller_initialization_version) {
        ++native.caller_initialization_version->ver;
    }
    *state = native.state.get();
    *manifest = nullptr;
    return 0;
}

extern "C" int SALAD_SUBMISSION_HEAD(
    RGWRados *, const DoutPrefixProvider *, const rgw_placement_rule&,
    const rgw_obj&, rgw_rados_ref *reference)
{
    reference->obj.oid = "metadata-head";
    return 0;
}

extern "C" int SALAD_SUBMISSION_HEAD_BUCKET(
    RGWRados *rados, const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket,
    const rgw_obj& object, rgw_rados_ref *reference)
{
    return SALAD_SUBMISSION_HEAD(rados, dpp, bucket.placement_rule, object, reference);
}

extern "C" void SALAD_SUBMISSION_FULL_TRY(::librados::IoCtx *) {}

extern "C" int SALAD_SUBMISSION_ATOMIC(
    RGWRados::Object *object, const DoutPrefixProvider *dpp, ::librados::ObjectWriteOperation& op,
    const bool reset, const std::string *tag, bool modify_tail, bool set_tag, optional_yield y)
{
    CHECK(native.reset_head == reset);
    if (native.actual_atomic) {
        const auto function = reinterpret_cast<decltype(&SALAD_SUBMISSION_ATOMIC)>(
            ::dlsym(RTLD_NEXT, SALAD_SUBMISSION_ATOMIC_NAME));
        REQUIRE(nullptr != function);
        return function(object, dpp, op, reset, tag, modify_tail, set_tag, y);
    }
    return 0;
}

extern "C" void SALAD_SUBMISSION_XATTR(
    ::librados::ObjectWriteOperation *, const char *name, const ceph::buffer::list& value)
{
    if (RGW_ATTR_ID_TAG == std::string_view {name}) {
        native.staged_tag = value.to_str();
    }
}

extern "C" void SALAD_SUBMISSION_EXEC(
    ::librados::ObjectOperation *operation, const char *class_name, const char *method,
    ceph::buffer::list& input)
{
    if (std::string_view {class_name} == "rgw" &&
        std::string_view {method} == "obj_store_pg_ver") {
        rgw_cls_obj_store_pg_ver_op request;
        auto cursor = input.cbegin();
        decode(request, cursor);
        CHECK(cursor.end());
        native.pg_requests.push_back(false);
    }
    if (std::string_view {class_name} == "version" && std::string_view {method} == "check_conds") {
        cls_version_check_op request;
        auto cursor = input.cbegin();
        decode(request, cursor);
        CHECK(native.submitted_version.compare(&request.objv));
        REQUIRE(1 == request.conds.size());
        CHECK(VER_COND_EQ == request.conds.front().cond);
        CHECK(native.submitted_version.compare(&request.conds.front().ver));
        ++native.version_checks;
    }
    const auto function = reinterpret_cast<decltype(&SALAD_SUBMISSION_EXEC)>(
        ::dlsym(RTLD_NEXT, SALAD_SUBMISSION_EXEC_NAME));
    REQUIRE(nullptr != function);
    function(operation, class_name, method, input);
}

extern "C" void SALAD_SUBMISSION_OUTPUT(
    ::librados::ObjectOperation *operation, const char *class_name, const char *method,
    ceph::buffer::list& input, ceph::buffer::list *output, int *method_status)
{
    if (std::string_view {class_name} == "rgw" &&
        std::string_view {method} == "obj_store_pg_ver" && output) {
        rgw_cls_obj_store_pg_ver_op request;
        auto cursor = input.cbegin();
        bool return_version = false;
        request.decode(cursor, return_version);
        CHECK(cursor.end());
        CHECK(return_version);
        native.pg_requests.push_back(true);
        native.pg_reply = output;
    }
    const auto function = reinterpret_cast<decltype(&SALAD_SUBMISSION_OUTPUT)>(
        ::dlsym(RTLD_NEXT, SALAD_SUBMISSION_OUTPUT_NAME));
    REQUIRE(nullptr != function);
    function(operation, class_name, method, input, output, method_status);
}

extern "C" int SALAD_SUBMISSION_FINISH(
    RGWRados::Object *, const DoutPrefixProvider *, bool, optional_yield)
{
    ++native.atomic_completions;
    CHECK((CLS_RGW_OP_DEL != complete_modify_op(native.operation)) == native.body_exists);
    return 0;
}

extern "C" int SALAD_SUBMISSION_PREPARE(
    RGWRados::Bucket::UpdateIndex *update, const DoutPrefixProvider *dpp,
    const RGWModifyOp operation, const std::string *tag, optional_yield y,
    const std::optional<rgw::multipart::listing_descriptor>& descriptor, const int64_t source_pool,
    const std::string& source_namespace)
{
    native.calls.push_back("prepare");
    CHECK(native.operation == operation);
    CHECK((CLS_RGW_OP_INITIALIZE == operation || CLS_RGW_OP_RETIRE == operation ? 9 : -1) == source_pool);
    CHECK(source_namespace.empty());
    REQUIRE(nullptr != tag);
    if (CLS_RGW_OP_RETIRE == operation) {
        CHECK(32 == tag->size());
        CHECK(native.state->write_tag != *tag);
        native.retirement_tag = *tag;
    } else {
        CHECK(native.state->write_tag == *tag);
    }
    CHECK(native.multipart_metadata == descriptor.has_value());
    if (native.actual_completion || native.actual_prepare) {
        const auto function = reinterpret_cast<decltype(&SALAD_SUBMISSION_PREPARE)>(
            ::dlsym(RTLD_NEXT, SALAD_SUBMISSION_PREPARE_NAME));
        REQUIRE(nullptr != function);
        return function(update, dpp, operation, tag, y, descriptor, source_pool, source_namespace);
    }
    native.pending = 0 <= native.prepare_status;
    return native.prepare_status;
}

extern "C" int SALAD_SUBMISSION_PREPARE_OP(
    RGWRados *, const DoutPrefixProvider *, RGWRados::BucketShard&, RGWModifyOp operation,
    std::string& tag, rgw_obj& object, optional_yield,
    const std::optional<rgw_cls_salad_source_identity>& source,
    const std::optional<uint64_t> generation,
    const std::optional<rgw::multipart::listing_descriptor>& descriptor,
    const int64_t source_pool, const std::string& source_namespace,
    const bool require_catalog_reply)
{
    native.required_catalog_replies.push_back(require_catalog_reply);
    native.prepared_sources.push_back(source.has_value());
    CHECK((object.key.ns.empty() && native.foundationdb_catalog) == require_catalog_reply);
    CHECK((native.rados_catalog ? std::optional<uint64_t> {1} : std::nullopt) == generation);
    CHECK(native.operation == operation);
    CHECK((CLS_RGW_OP_INITIALIZE == operation || CLS_RGW_OP_RETIRE == operation ? 9 : -1) == source_pool);
    CHECK(source_namespace.empty());
    CHECK((CLS_RGW_OP_RETIRE == operation ? native.retirement_tag : native.state->write_tag) == tag);
    CHECK(native.multipart_metadata == descriptor.has_value());
    if (native.advance_version_at_prepare) {
        if (native.caller_initialization_version) {
            ++native.caller_initialization_version->ver;
        }
        if (!native.caller_initialization_version) {
            ++native.deletion_version->ver;
        }
    }
    native.pending = 0 <= native.prepare_status;
    return native.prepare_status;
}

extern "C" std::int64_t SALAD_SUBMISSION_POOL(::librados::IoCtx *) { return 9; }

extern "C" int SALAD_SUBMISSION_OPERATE(
    const DoutPrefixProvider *, ::librados::IoCtx&, const std::string& object,
    ::librados::ObjectWriteOperation&& operation, optional_yield, int flags,
    const jspan_context *, std::uint64_t *epoch)
{
    native.head_flags = flags;
    native.calls.push_back(CLS_RGW_OP_DEL == complete_modify_op(native.operation) ? "remove" : "create");
    REQUIRE(native.pending);
    CHECK("metadata-head" == object);
    CHECK(0 < operation.size());
    if (0 <= native.source_status || native.commit_on_error) {
        native.body_exists = CLS_RGW_OP_DEL != complete_modify_op(native.operation);
        *epoch = 17;
    }
    if (0 <= native.source_status && native.pg_reply) {
        ceph::buffer::list encoded;
        encode(native.native_pg_version, encoded);
        native.pg_reply->substr_of(encoded, 0, native.pg_reply_bytes);
    }
    return native.source_status;
}

extern "C" int SALAD_SUBMISSION_COMPLETE(
    RGWRados::Bucket::UpdateIndex *update, const DoutPrefixProvider *dpp,
    const RGWRados::Bucket::UpdateIndex::CommittedMetadata& committed,
    uint64_t size, uint64_t accounted_size, const ceph::real_time& mtime,
    const std::string& etag, const std::string& content_type, const std::string& storage_class,
    const ACLOwner& owner, RGWObjCategory category, std::list<rgw_obj_index_key> *remove_objs,
    optional_yield y, const std::string *user_data, bool appendable, bool log_op,
    uint8_t restore_status, ceph::real_time restore_expiry, bool defer_outbox,
    rgw::mutation_state *mutation)
{
    native.calls.push_back("complete");
    REQUIRE(native.body_exists);
    CHECK(17 == committed.epoch);
    CHECK(9 == committed.pool);
    native.completion_attrs = committed.attrs;
    native.completion_head_bytes = committed.head_data_bytes;
    if (native.actual_completion) {
        const auto function = reinterpret_cast<decltype(&SALAD_SUBMISSION_COMPLETE)>(
            ::dlsym(RTLD_NEXT, SALAD_SUBMISSION_COMPLETE_NAME));
        REQUIRE(nullptr != function);
        return function(update, dpp, committed, size, accounted_size, mtime, etag, content_type,
                        storage_class, owner, category, remove_objs, y, user_data, appendable,
                        log_op, restore_status, restore_expiry, defer_outbox, mutation);
    }
    if (0 <= native.publication_status || native.publication_committed) {
        native.pending = false;
        REQUIRE(nullptr != mutation);
        *mutation = native.publication_pending
            ? rgw::mutation_state::publication_pending : rgw::mutation_state::committed;
    }
    return native.publication_status;
}

int RGWRados::Bucket::UpdateIndex::bind_salad_catalog(const DoutPrefixProvider *, optional_yield)
{
    salad_catalog_binding.reset();
    if (native.foundationdb_catalog || native.rados_catalog) {
        salad_catalog_binding = salad_op::catalog_operation_binding {
            .store = native.foundationdb_catalog
                ? salad_op::catalog_store_id_for<salad_op::foundationdb_catalog_store>()
                : salad_op::catalog_store_id_for<salad_op::rados_catalog_store>(),
            .generation = {1}
        };
    }

    return 0;
}

extern "C" int SALAD_SUBMISSION_SHARD(
    RGWRados::BucketShard *shard, const rgw_bucket& bucket, const rgw_obj&,
    RGWBucketInfo *, const DoutPrefixProvider *, optional_yield)
{
    ++native.shard_initializations;
    shard->bucket = bucket;
    return 0;
}

extern "C" int SALAD_SUBMISSION_ADD(
    RGWRados *, const DoutPrefixProvider *, const RGWBucketInfo&, RGWRados::BucketShard&,
    const rgw_obj&, std::string&, int64_t pool, uint64_t epoch, rgw_bucket_dir_entry& entry,
    RGWObjCategory category, std::list<rgw_obj_index_key> *, uint16_t, optional_yield,
    rgw_zone_set *, bool, const rgw_cls_salad_outbox_entry *outbox,
    std::optional<uint64_t> generation,
    const bool wait, std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>> reply,
    ceph::buffer::list *catalog_reply)
{
    CHECK(category == entry.meta.category);
    CHECK(native.foundationdb_catalog == (nullptr != catalog_reply));
    if (native.foundationdb_catalog) {
        REQUIRE(nullptr != outbox);
    }

    CHECK(9 == pool);
    CHECK(17 == epoch);
    CHECK((native.rados_catalog ? std::optional<uint64_t> {1} : std::nullopt) == generation);
    CHECK_FALSE(reply.has_value());
    return index_completion(wait);
}

extern "C" int SALAD_SUBMISSION_DEL(
    RGWRados *, const DoutPrefixProvider *, const RGWBucketInfo&, RGWRados::BucketShard&,
    std::string&, int64_t pool, uint64_t epoch, rgw_obj&, ceph::real_time&,
    std::list<rgw_obj_index_key> *, uint16_t, optional_yield, rgw_zone_set *, bool,
    const rgw_cls_salad_outbox_entry *, std::optional<uint64_t> generation, const bool wait,
    ceph::buffer::list *catalog_reply)
{
    CHECK(nullptr == catalog_reply);
    CHECK(9 == pool);
    CHECK(17 == epoch);
    CHECK_FALSE(generation.has_value());
    return index_completion(wait);
}

extern "C" int SALAD_SUBMISSION_CREATE(
    RGWRados *, const DoutPrefixProvider *, const RGWBucketInfo&, RGWRados::BucketShard&,
    const rgw_obj&, const std::string& tag, int64_t pool, uint64_t epoch, rgw_bucket_dir_entry&,
    RGWObjCategory category, std::list<rgw_obj_index_key> *, uint16_t, optional_yield,
    rgw_zone_set *, bool, const rgw_cls_salad_outbox_entry *, std::optional<uint64_t> generation,
    bool wait, std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>> reply,
    ceph::buffer::list *catalog_reply)
{
    CHECK(nullptr == catalog_reply);
    ++native.typed_completions;
    CHECK(9 == pool);
    CHECK(17 == epoch);
    CHECK(RGWObjCategory::MultiMeta == category);
    CHECK(native.state->write_tag == tag);
    CHECK_FALSE(generation.has_value());
    CHECK_FALSE(reply.has_value());
    return index_completion(wait);
}

extern "C" int SALAD_SUBMISSION_INITIALIZE(
    RGWRados *store, const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket,
    RGWRados::BucketShard& shard, const rgw_obj& object, const std::string& tag,
    int64_t pool, uint64_t epoch, rgw_bucket_dir_entry& entry, RGWObjCategory category,
    std::list<rgw_obj_index_key> *removed, uint16_t flags, optional_yield y,
    rgw_zone_set *zones, bool log, const rgw_cls_salad_outbox_entry *outbox,
    std::optional<uint64_t> generation, bool wait,
    std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>> reply,
    ceph::buffer::list *catalog_reply)
{
    CHECK(nullptr == catalog_reply);
    CHECK(1 == native.version_checks);
    return SALAD_SUBMISSION_CREATE(store, dpp, bucket, shard, object, tag, pool, epoch,
        entry, category, removed, flags, y, zones, log, outbox, generation, wait, reply, catalog_reply);
}

extern "C" int SALAD_SUBMISSION_CANCEL_INITIALIZE(
    RGWRados *, const DoutPrefixProvider *, const RGWBucketInfo&, RGWRados::BucketShard&,
    const rgw_obj&, const std::string& tag, int64_t pool, uint64_t epoch, rgw_bucket_dir_entry&,
    RGWObjCategory category, std::list<rgw_obj_index_key> *removed, uint16_t, optional_yield,
    rgw_zone_set *, bool, const rgw_cls_salad_outbox_entry *, std::optional<uint64_t>,
    bool wait, std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>> reply,
    ceph::buffer::list *catalog_reply)
{
    CHECK(nullptr == catalog_reply);
    CHECK(native.state->write_tag == tag);
    CHECK(-1 == pool);
    CHECK(0 == epoch);
    CHECK(RGWObjCategory::None == category);
    CHECK(nullptr == removed);
    CHECK(wait);
    CHECK_FALSE(reply.has_value());
    native.pending = false;
    return 0;
}

extern "C" int SALAD_SUBMISSION_CANCEL(
    RGWRados::Bucket::UpdateIndex *update, const DoutPrefixProvider *dpp,
    std::list<rgw_obj_index_key> *remove_objs, optional_yield y, bool log_op)
{
    native.calls.push_back("cancel");
    ++native.cancellations;
    if (native.actual_completion &&
        (CLS_RGW_OP_RETIRE == native.operation || CLS_RGW_OP_INITIALIZE == native.operation)) {
        const auto function = reinterpret_cast<decltype(&SALAD_SUBMISSION_CANCEL)>(
            ::dlsym(RTLD_NEXT, SALAD_SUBMISSION_CANCEL_NAME));
        REQUIRE(nullptr != function);
        return function(update, dpp, remove_objs, y, log_op);
    }
    native.pending = false;
    return 0;
}

extern "C" int SALAD_SUBMISSION_RETIRE(
    RGWRados *, const DoutPrefixProvider *, const RGWBucketInfo&, RGWRados::BucketShard&,
    const rgw_obj&, const std::string& tag, int64_t pool, uint64_t epoch, rgw_bucket_dir_entry&,
    RGWObjCategory category, std::list<rgw_obj_index_key> *remove_objs, uint16_t, optional_yield,
    rgw_zone_set *, bool, const rgw_cls_salad_outbox_entry *, std::optional<uint64_t>,
    bool wait, std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>> reply,
    ceph::buffer::list *catalog_reply)
{
    CHECK(nullptr == catalog_reply);
    ++native.typed_retirements;
    CHECK(9 == pool);
    CHECK(17 == epoch);
    CHECK(RGWObjCategory::None == category);
    CHECK(native.retirement_tag == tag);
    CHECK(1 == native.version_checks);
    CHECK((nullptr == remove_objs) == native.removed_parts.empty());
    if (remove_objs) {
        CHECK(native.removed_parts == *remove_objs);
    }
    CHECK_FALSE(reply.has_value());
    return index_completion(wait);
}

extern "C" int SALAD_SUBMISSION_CANCEL_RETIRE(
    RGWRados *, const DoutPrefixProvider *, const RGWBucketInfo&, RGWRados::BucketShard&,
    const rgw_obj&, const std::string& tag, int64_t pool, uint64_t epoch, rgw_bucket_dir_entry&,
    RGWObjCategory category, std::list<rgw_obj_index_key> *remove_objs, uint16_t, optional_yield,
    rgw_zone_set *, bool, const rgw_cls_salad_outbox_entry *, std::optional<uint64_t>,
    bool wait, std::optional<std::reference_wrapper<rgw_cls_multipart_complete_ret>>,
    ceph::buffer::list *catalog_reply)
{
    CHECK(nullptr == catalog_reply);
    ++native.typed_retirement_cancels;
    CHECK(-1 == pool);
    CHECK(0 == epoch);
    CHECK(RGWObjCategory::None == category);
    CHECK(native.retirement_tag == tag);
    REQUIRE(nullptr != remove_objs);
    CHECK(native.removed_parts == *remove_objs);
    return index_completion(wait);
}

TEST_CASE("Committed multipart metadata retains its creation intent after index failure",
          "[rgw][multipart][creation][publication][failure]")
{
    native_fixture state;
    SECTION("Index admission fails") { native.publication_status = -EIO; }
    SECTION("Index topology changed") { native.publication_status = -ESTALE; }
    SECTION("Index completion is cancelled") { native.publication_status = -ECANCELED; }
    SECTION("Index completion reports a collision after creation") { native.publication_status = -EEXIST; }
    SECTION("Index completion times out") { native.publication_status = -ETIMEDOUT; }
    const auto result = state.submit();
    CHECK(native.publication_status == result.status);
    CHECK(rgw::mutation_state::indeterminate == result.mutation);
    CHECK(native.body_exists);
    CHECK(native.pending);
    CHECK_FALSE(result.cancelled);
    CHECK(0 == native.cancellations);
    CHECK(0 == native.quota_updates);
}

TEST_CASE("Journal snapshots retain the native PG xattr rather than the final head epoch",
          "[rgw][salad][head-index][pg-version]")
{
    for (const bool foundationdb : {false, true}) {
        for (const bool supplied : {false, true}) {
            for (const auto version : {uint64_t {0}, uint64_t {11}}) {
                for (const auto category : {RGWObjCategory::Main, RGWObjCategory::CloudTiered}) {
                    INFO("FDB=" << foundationdb << " supplied=" << supplied << " PG=" << version);
                    native_fixture state;
                    state.enable_metadata_journal();
                    native.actual_prepare = true;
                    native.foundationdb_catalog = foundationdb;
                    native.rados_catalog = !foundationdb;
                    native.publication_status = 0;
                    native.supply_pg_version = supplied;
                    native.supplied_pg_version = 77;
                    native.native_pg_version = version;
                    const auto result = state.submit(category);
                    REQUIRE(0 == result.status);
                    CHECK(rgw::mutation_state::committed == result.mutation);
                    REQUIRE(native.completion_attrs.contains(RGW_ATTR_PG_VER));
                    auto cursor = native.completion_attrs.at(RGW_ATTR_PG_VER).cbegin();
                    uint64_t captured = 0;
                    decode(captured, cursor);
                    CHECK((supplied ? uint64_t {77} : version) == captured);
                    CHECK(cursor.end());
                    CHECK((supplied ? 0 : librados::OPERATION_RETURNVEC) == native.head_flags);
                    CHECK((supplied ? std::vector<bool> {} : std::vector<bool> {true}) ==
                          native.pg_requests);
                    CHECK(native.body_exists);
                    CHECK_FALSE(native.pending);
                    CHECK_FALSE(result.cancelled);
                }
            }
        }
    }
}

TEST_CASE("Unconsumed PG values keep the legacy request and omit reply work",
          "[rgw][salad][head-index][pg-version][ordinary]")
{
    for (const bool journal : {false, true}) {
        for (const auto category : {RGWObjCategory::Main, RGWObjCategory::MultiMeta,
                                    RGWObjCategory::MultiPart, RGWObjCategory::None}) {
            if (journal && RGWObjCategory::Main == category) {
                continue;
            }
            native_fixture state;
            if (journal) {
                state.enable_metadata_journal();
            }
            native.actual_prepare = true;
            native.rados_catalog = true;
            native.publication_status = 0;
            native.supply_pg_version = false;
            REQUIRE(0 == state.submit(category).status);
            CHECK((std::vector<bool> {false} == native.pg_requests));
            CHECK(0 == native.head_flags);
            CHECK(native.completion_attrs.empty());
        }
    }
}

TEST_CASE("Missing PG output after a head ACK retains pending publication",
          "[rgw][salad][head-index][pg-version][failure]")
{
    for (const bool foundationdb : {false, true}) {
        for (const auto length : {0u, 7u}) {
            native_fixture state;
            state.enable_metadata_journal();
            native.actual_prepare = true;
            native.foundationdb_catalog = foundationdb;
            native.rados_catalog = !foundationdb;
            native.publication_status = 0;
            native.supply_pg_version = false;
            native.pg_reply_bytes = length;
            const auto result = state.submit(RGWObjCategory::Main);
            CHECK(-EIO == result.status);
            CHECK(rgw::mutation_state::indeterminate == result.mutation);
            CHECK(native.body_exists);
            CHECK(native.pending);
            CHECK_FALSE(result.cancelled);
            CHECK(0 == native.cancellations);
            CHECK(0 == native.quota_updates);
            CHECK((native.calls == std::vector<std::string> {"prepare", "create"}));
            CHECK((native.pg_requests == std::vector<bool> {true}));
            CHECK(librados::OPERATION_RETURNVEC == native.head_flags);
            CHECK(1 == native.atomic_completions);
        }
    }
}

TEST_CASE("An unavailable required PG reply fails before the head commits",
          "[rgw][salad][head-index][pg-version][capability]")
{
    for (const bool foundationdb : {false, true}) {
        for (const int status : {-EINVAL, -EOPNOTSUPP}) {
            for (const bool existing : {false, true}) {
                native_fixture state;
                state.enable_metadata_journal();
                native.actual_prepare = true;
                native.foundationdb_catalog = foundationdb;
                native.rados_catalog = !foundationdb;
                native.publication_status = 0;
                native.supply_pg_version = false;
                native.source_status = status;
                native.state->exists = native.body_exists = existing;
                const auto result = state.submit(RGWObjCategory::Main);
                CHECK(status == result.status);
                CHECK(rgw::mutation_state::not_committed == result.mutation);
                CHECK(existing == native.body_exists);
                CHECK_FALSE(native.pending);
                CHECK(result.cancelled);
                CHECK(1 == native.cancellations);
                CHECK(0 == native.atomic_completions);
                CHECK(0 == native.quota_updates);
                CHECK((native.calls == std::vector<std::string> {"prepare", "create", "cancel"}));
                CHECK((native.pg_requests == std::vector<bool> {true}));
                CHECK(librados::OPERATION_RETURNVEC == native.head_flags);
            }
        }
    }
}

TEST_CASE("Multipart source failures retain uncertain attempts and cancel known noncommits",
          "[rgw][multipart][creation][submission][failure]")
{
    native_fixture state;
    bool uncertain = false;
    SECTION("Known collision") { native.source_status = -EEXIST; }
    SECTION("Known source cancellation") { native.source_status = -ECANCELED; }
    SECTION("Timed out without a known commit") { native.source_status = -ETIMEDOUT; uncertain = true; }
    SECTION("Timed out after the source actually committed") {
        native.source_status = -ETIMEDOUT;
        native.commit_on_error = true;
        uncertain = true;
    }
    const auto result = state.submit();
    CHECK(native.source_status == result.status);
    CHECK((uncertain ? rgw::mutation_state::indeterminate : rgw::mutation_state::not_committed)
          == result.mutation);
    CHECK(uncertain == native.pending);
    CHECK(!uncertain == result.cancelled);
    CHECK((uncertain ? 0 : 1) == native.cancellations);
    CHECK(std::end(native.calls) == std::ranges::find(native.calls, std::string {"complete"}));
}

TEST_CASE("Native metadata completion keeps success and preparation refusal",
          "[rgw][multipart][creation][submission]")
{
    native_fixture state;
    SECTION("A successful publication consumes the intent") {
        native.publication_status = 0;
        SECTION("Publication succeeds") {}
        SECTION("An error follows acknowledged publication") {
            native.publication_status = -EIO;
            native.publication_committed = true;
        }
        const auto result = state.submit();
        CHECK(native.publication_status == result.status);
        CHECK(rgw::mutation_state::committed == result.mutation);
        CHECK(native.body_exists);
        CHECK_FALSE(native.pending);
        CHECK_FALSE(result.cancelled);
        CHECK(1 == native.quota_updates);

        const auto outcome = ceph::salad::domain::rgw::mutation_outcome_for(
            result.mutation, result.status);
        REQUIRE(outcome);
        CHECK(*outcome == (result.status < 0 ? std::optional {result.status} : std::nullopt));
    }
    SECTION("Failed preparation submits no metadata mutation") {
        native.prepare_status = -ENOSPC;
        const auto result = state.submit();
        CHECK(-ENOSPC == result.status);
        CHECK_FALSE(native.body_exists);
        CHECK_FALSE(native.pending);
        CHECK(0 == native.cancellations);
        CHECK((native.calls == std::vector<std::string> {"prepare"}));
    }
}

TEST_CASE("Native multipart creation waits for index acknowledgement",
          "[rgw][multipart][creation][acknowledgement]")
{
    native_fixture state;
    native.actual_completion = true;
    SECTION("Publication succeeds") { native.publication_status = 0; }
    SECTION("Publication fails") { native.publication_status = -EIO; }
    SECTION("Publication reports a collision") { native.publication_status = -EEXIST; }
    SECTION("Publication is cancelled") { native.publication_status = -ECANCELED; }
    SECTION("Publication times out") { native.publication_status = -ETIMEDOUT; }
    const auto result = state.submit();
    const bool published = 0 <= native.publication_status;
    CHECK(native.publication_status == result.status);
    CHECK((published ? rgw::mutation_state::committed : rgw::mutation_state::indeterminate)
          == result.mutation);
    CHECK(native.body_exists);
    CHECK(!published == native.pending);
    CHECK_FALSE(result.cancelled);
    CHECK(0 == native.cancellations);
    CHECK((published ? 1 : 0) == native.quota_updates);
    CHECK((native.index_waits == std::vector<bool> {true}));
    CHECK(1 == native.shard_initializations);
}

TEST_CASE("Catalog publication failure preserves native commit without reporting success",
          "[rgw][salad][catalog][publication][failure]")
{
    native_fixture state;
    native.publication_committed = true;
    native.publication_pending = true;
    SECTION("Backend publication fails") { native.publication_status = -EIO; }
    SECTION("Backend publication outcome is unknown") { native.publication_status = -ETIMEDOUT; }
    SECTION("Generation changed after the native commit") { native.publication_status = -ESTALE; }
    SECTION("A reported collision cannot undo the native commit") { native.publication_status = -EEXIST; }

    for (const auto report_mutation : {false, true}) {
        const auto result = state.submit(RGWObjCategory::Main, report_mutation);
        CHECK(native.publication_status == result.status);
        CHECK(rgw::mutation_state::publication_pending == result.mutation);
        CHECK(native.body_exists);
        CHECK_FALSE(native.pending);
        CHECK_FALSE(result.cancelled);
        CHECK(0 == native.cancellations);

        const auto outcome = ceph::salad::domain::rgw::mutation_outcome_for(
            result.mutation, result.status);
        REQUIRE_FALSE(outcome);
        CHECK(native.publication_status == outcome.error().code);
        CHECK(rgw::salad::operation::mutation_failure_kind::indeterminate == outcome.error().kind);
    }
    CHECK(2 == native.quota_updates);
}

TEST_CASE("Native metadata publication retries a replaced index shard",
          "[rgw][multipart][creation][acknowledgement][reshard]")
{
    native_fixture state;
    native.actual_completion = true;
    int expected_status = 0;
    unsigned attempts = 2;
    SECTION("A replacement shard becomes available") { native.index_outcomes = {-ENOENT, 0}; }
    SECTION("Repeated absence exhausts the existing retry bound") {
        native.publication_status = expected_status = -ENOENT;
        attempts = 10;
    }
    const auto result = state.submit();
    const bool published = 0 == expected_status;
    CHECK(expected_status == result.status);
    CHECK((published ? rgw::mutation_state::committed : rgw::mutation_state::indeterminate)
          == result.mutation);
    CHECK(!published == native.pending);
    CHECK(native.body_exists);
    CHECK_FALSE(result.cancelled);
    CHECK(0 == native.cancellations);
    CHECK((published ? 1 : 0) == native.quota_updates);
    CHECK(std::vector<bool>(attempts, true) == native.index_waits);
    CHECK(attempts == native.shard_initializations);
}

TEST_CASE("Native index completion preserves ordinary asynchronous writes",
          "[rgw][multipart][creation][acknowledgement][ordinary]")
{
    native_fixture state;
    native.actual_completion = true;
    auto category = RGWObjCategory::Main;
    SECTION("Ordinary objects") {}
    SECTION("Multipart parts") { category = RGWObjCategory::MultiPart; }
    const auto result = state.submit(category);
    CHECK(0 == result.status);
    CHECK(rgw::mutation_state::committed == result.mutation);
    CHECK(native.body_exists);
    CHECK(native.pending);
    CHECK_FALSE(result.cancelled);
    CHECK(0 == native.cancellations);
    CHECK(1 == native.quota_updates);
    CHECK((native.index_waits == std::vector<bool> {false}));
    CHECK(1 == native.shard_initializations);
}

TEST_CASE("Native multipart retirement waits for index acknowledgement",
          "[rgw][multipart][retirement][acknowledgement]")
{
    native_fixture state;
    const rgw_obj_key metadata {"key.2~upload.meta", "", RGW_OBJ_NS_MULTIPART};
    SECTION("Publication succeeds") { native.publication_status = 0; }
    SECTION("Publication fails") { native.publication_status = -EIO; }
    SECTION("Publication reports stale state") { native.publication_status = -ESTALE; }
    SECTION("Publication is cancelled") { native.publication_status = -ECANCELED; }
    SECTION("Publication times out") { native.publication_status = -ETIMEDOUT; }
    const auto result = state.remove(metadata);
    const bool published = 0 <= native.publication_status;
    CHECK(native.publication_status == result.status);
    CHECK((published ? rgw::mutation_state::committed : rgw::mutation_state::indeterminate)
          == result.mutation);
    CHECK_FALSE(native.body_exists);
    CHECK(!published == native.pending);
    CHECK_FALSE(result.cancelled);
    CHECK(0 == native.cancellations);
    CHECK((published ? 1 : 0) == native.quota_updates);
    CHECK((native.index_waits == std::vector<bool> {true}));
    CHECK(1 == native.shard_initializations);
}

TEST_CASE("Native metadata retirement retries a replaced index shard",
          "[rgw][multipart][retirement][acknowledgement][reshard]")
{
    native_fixture state;
    const rgw_obj_key metadata {"key.2~upload.meta", "", RGW_OBJ_NS_MULTIPART};
    int expected_status = 0;
    unsigned attempts = 2;
    SECTION("A replacement shard becomes available") { native.index_outcomes = {-ENOENT, 0}; }
    SECTION("Repeated absence exhausts the existing retry bound") {
        native.publication_status = expected_status = -ENOENT;
        attempts = 10;
    }
    const auto result = state.remove(metadata);
    const bool published = 0 == expected_status;
    CHECK(expected_status == result.status);
    CHECK((published ? rgw::mutation_state::committed : rgw::mutation_state::indeterminate)
          == result.mutation);
    CHECK(!published == native.pending);
    CHECK_FALSE(native.body_exists);
    CHECK_FALSE(result.cancelled);
    CHECK(0 == native.cancellations);
    CHECK((published ? 1 : 0) == native.quota_updates);
    CHECK(std::vector<bool>(attempts, true) == native.index_waits);
    CHECK(attempts == native.shard_initializations);
}

TEST_CASE("Native retirement keeps ordinary and part deletions asynchronous",
          "[rgw][multipart][retirement][acknowledgement][ordinary]")
{
    native_fixture state;
    rgw_obj_key key {"key.2~upload.meta"};
    SECTION("Ordinary object with a metadata suffix") {}
    SECTION("Multipart part") {
        key.ns = RGW_OBJ_NS_MULTIPART;
        key.name = "key.2~upload.1";
    }
    SECTION("Another namespace with a metadata suffix") { key.ns = "shadow"; }
    const auto result = state.remove(key);
    CHECK(0 == result.status);
    CHECK(rgw::mutation_state::committed == result.mutation);
    CHECK_FALSE(native.body_exists);
    CHECK(native.pending);
    CHECK_FALSE(result.cancelled);
    CHECK(0 == native.cancellations);
    CHECK(1 == native.quota_updates);
    CHECK((native.index_waits == std::vector<bool> {false}));
    CHECK(1 == native.shard_initializations);
}

TEST_CASE("Native source deletion retains uncertain attempts and cancels known noncommits",
          "[rgw][multipart][retirement][submission]")
{
    native_fixture state;
    const rgw_obj_key metadata {"key.2~upload.meta", "", RGW_OBJ_NS_MULTIPART};
    bool uncertain = false;
    SECTION("Source deletion fails") { native.source_status = -EIO; }
    SECTION("Source deletion is cancelled") { native.source_status = -ECANCELED; }
    SECTION("Source deletion times out without committing") {
        native.source_status = -ETIMEDOUT;
        uncertain = true;
    }
    SECTION("Source deletion times out after committing") {
        native.source_status = -ETIMEDOUT;
        native.commit_on_error = uncertain = true;
    }
    const auto result = state.remove(metadata);
    CHECK(native.source_status == result.status);
    CHECK((uncertain ? rgw::mutation_state::indeterminate : rgw::mutation_state::not_committed)
          == result.mutation);
    CHECK(!native.commit_on_error == native.body_exists);
    CHECK(uncertain == native.pending);
    CHECK(!uncertain == result.cancelled);
    CHECK((uncertain ? 0 : 1) == native.cancellations);
    CHECK(0 == native.quota_updates);
    CHECK(native.index_waits.empty());
}

TEST_CASE("Native multipart retirement without mutation reporting awaits acknowledgement",
          "[rgw][multipart][retirement][acknowledgement]")
{
    native_fixture state;
    const rgw_obj_key metadata {"key.2~upload.meta", "", RGW_OBJ_NS_MULTIPART};
    SECTION("Publication succeeds") { native.publication_status = 0; }
    SECTION("Publication fails") { native.publication_status = -EIO; }
    const auto result = state.remove(metadata, false);
    CHECK(native.publication_status == result.status);
    CHECK_FALSE(native.body_exists);
    CHECK((0 > native.publication_status) == native.pending);
    CHECK_FALSE(result.cancelled);
    CHECK(0 == native.cancellations);
    CHECK((0 <= native.publication_status ? 1 : 0) == native.quota_updates);
    CHECK((native.index_waits == std::vector<bool> {true}));
}

TEST_CASE("Native exclusive creation binds its intent to the actual atomic source tag",
          "[rgw][multipart][creation][source-tag]")
{
    native_fixture state;
    native.actual_atomic = native.actual_completion = true;
    native.publication_status = 0;
    const auto previous_tag = native.state->write_tag;
    const auto result = state.submit();
    CHECK(0 == result.status);
    CHECK(rgw::mutation_state::committed == result.mutation);
    CHECK_FALSE(native.state->write_tag.empty());
    CHECK(previous_tag != native.state->write_tag);
    CHECK(native.state->write_tag + std::string(1, '\0') == native.staged_tag);
    CHECK(1 == native.typed_completions);
    CHECK_FALSE(native.pending);
}

TEST_CASE("Native exclusive creation rejects an unbound or caller-supplied source tag",
          "[rgw][multipart][creation][source-tag]")
{
    native_fixture state;
    SECTION("Nonatomic creation") { native.state->is_atomic = false; }
    SECTION("An overridden source tag") { native.supplied_tag = true; }
    const auto result = state.submit();
    CHECK(-EINVAL == result.status);
    CHECK_FALSE(native.body_exists);
    CHECK(native.calls.empty());
}

TEST_CASE("Native tagged retirement binds its role to the predicate captured before preparation",
          "[rgw][multipart][retirement][source-fence]")
{
    native_fixture state;
    native.actual_completion = true;
    native.deletion_version.emplace();
    native.deletion_version->tag = "observed-incarnation";
    native.deletion_version->ver = 7;
    native.publication_status = 0;
    SECTION("A tagged version is checked") {}
    SECTION("Native part-index cleanup is retained") {
        native.removed_parts.push_back({"_multipart_key.2~upload.1", ""});
    }
    SECTION("A yielded preparation cannot replace its captured predicate") {
        native.advance_version_at_prepare = true;
    }
    const auto result = state.remove({"key.2~upload.meta", "", RGW_OBJ_NS_MULTIPART});
    CHECK(0 == result.status);
    CHECK(rgw::mutation_state::committed == result.mutation);
    CHECK(1 == native.typed_retirements);
    CHECK(1 == native.version_checks);
    CHECK_FALSE(native.body_exists);
    CHECK_FALSE(native.pending);
    CHECK((native.index_waits == std::vector<bool> {true}));
}

TEST_CASE("Native retirement preserves untracked and older zero-version roles",
          "[rgw][multipart][retirement][source-fence]")
{
    native_fixture state;
    native.deletion_version.emplace();
    SECTION("An older zero version") {}
    SECTION("An untagged nonzero version") { native.deletion_version->ver = 7; }
    SECTION("A missing predicate") { native.deletion_version.reset(); }
    SECTION("Cleanup outside the multipart part namespace retains its ordinary path") {
        native.deletion_version->ver = 7;
        native.deletion_version->tag = "observed-incarnation";
        native.removed_parts.push_back({"ordinary", ""});
    }
    const auto result = state.remove({"key.2~upload.meta", "", RGW_OBJ_NS_MULTIPART});
    CHECK(CLS_RGW_OP_DEL == native.operation);
    CHECK(0 == native.typed_retirements);
    CHECK((native.deletion_version ? 1 : 0) == native.version_checks);
    CHECK(-EIO == result.status);
    CHECK(native.pending);
}

TEST_CASE("Conditional retirement cancellation retains native part-index cleanup",
          "[rgw][multipart][retirement][source-fence]")
{
    native_fixture state;
    native.actual_completion = true;
    native.deletion_version.emplace();
    native.deletion_version->tag = "observed-incarnation";
    native.deletion_version->ver = 7;
    native.removed_parts.push_back({"_multipart_key.2~upload.1", ""});
    native.source_status = -ECANCELED;
    native.publication_status = 0;
    const auto result = state.remove({"key.2~upload.meta", "", RGW_OBJ_NS_MULTIPART});
    CHECK(-ECANCELED == result.status);
    CHECK(rgw::mutation_state::not_committed == result.mutation);
    CHECK(native.body_exists);
    CHECK_FALSE(native.pending);
    CHECK(1 == native.typed_retirement_cancels);
    CHECK(0 == native.typed_retirements);
    CHECK(0 == native.quota_updates);
    CHECK((native.index_waits == std::vector<bool> {true}));
}

TEST_CASE("Native initialization requires the captured reservation version", "[rgw][multipart][initialization]")
{
    native_fixture state;
    native.actual_completion = true;
    native.actual_atomic = true;
    native.initialization_version = obj_version {2, "actual-reservation"};
    native.publication_status = 0;
    const auto result = state.submit();
    CHECK(0 == result.status);
    CHECK(rgw::mutation_state::committed == result.mutation);
    CHECK(1 == native.version_checks);
    CHECK(0 == native.source_creates);
    CHECK(1 == native.source_existence_checks);
    CHECK(1 == native.reservation_comparisons);
    CHECK(1 == native.reservation_removals);
    CHECK(1 == native.typed_completions);
    CHECK((native.index_waits == std::vector<bool> {true}));
    CHECK(native.body_exists);
    CHECK_FALSE(native.pending);
}

TEST_CASE("Native initialization preserves known failure and uncertainty", "[rgw][multipart][initialization]")
{
    native_fixture state;
    native.actual_completion = true;
    native.actual_atomic = true;
    native.initialization_version = obj_version {2, "actual-reservation"};
    int failed = -ECANCELED;
    SECTION("A fenced body must not normalize to success") {}
    SECTION("A definite source collision cancels its own initialization") { failed = -EEXIST; }
    SECTION("A removed reservation must not normalize to success") { failed = -ENOENT; }
    SECTION("A lost source acknowledgement retains its initialization intent") {
        failed = -ETIMEDOUT;
        native.commit_on_error = true;
    }
    SECTION("Mutation of caller predicate during prepare cannot change the submitted condition") {
        native.advance_version_at_prepare = true;
    }
    SECTION("The source predicate is captured before yielding state work") {
        native.alter_initialization_during_state = true;
    }
    native.source_status = failed;
    const auto result = state.submit();
    CHECK(failed == result.status);
    CHECK(1 == native.version_checks);
    if (failed == -ETIMEDOUT) {
        CHECK(rgw::mutation_state::indeterminate == result.mutation);
        CHECK(native.pending);
        CHECK(native.body_exists);
    }
    if (failed != -ETIMEDOUT) {
        CHECK(rgw::mutation_state::not_committed == result.mutation);
        CHECK_FALSE(native.pending);
        CHECK_FALSE(native.body_exists);
    }
    CHECK(0 == native.typed_completions);
}

TEST_CASE("The initialization wrapper never retries a reservation as an ordinary overwrite", "[rgw][multipart][initialization][retry]")
{
    RGWRados rados;
    RGWBucketInfo bucket;
    RGWObjectCtx context {nullptr};
    const rgw_obj metadata {bucket.bucket, rgw_obj_key {"upload.meta"}};
    RGWRados::Object target {&rados, bucket, context, metadata};
    RGWRados::Object::Write write {&target};
    write.meta.multipart_reservation = obj_version {2, "reservation"};
    std::map<std::string, ceph::buffer::list> attrs;
    const req_context request {nullptr, null_yield, nullptr};
    jspan_context trace {false, false};
    effect = {.outcomes = {{-EEXIST, rgw::mutation_state::not_committed}}};
    CHECK(-EEXIST == write.write_meta(17, 0, attrs, request, trace, false));
    CHECK((effect.assume_absent == std::vector<bool> {true}));
}

extern "C" void SALAD_SUBMISSION_CREATE_OBJECT(librados::ObjectWriteOperation *op, bool exclusive)
{
    ++native.source_creates;
    const auto actual = reinterpret_cast<decltype(&SALAD_SUBMISSION_CREATE_OBJECT)>(
        ::dlsym(RTLD_NEXT, SALAD_SUBMISSION_CREATE_OBJECT_NAME));
    REQUIRE(nullptr != actual);
    actual(op, exclusive);
}

extern "C" void SALAD_SUBMISSION_EXISTS(librados::ObjectOperation *op)
{
    ++native.source_existence_checks;
    const auto actual = reinterpret_cast<decltype(&SALAD_SUBMISSION_EXISTS)>(
        ::dlsym(RTLD_NEXT, SALAD_SUBMISSION_EXISTS_NAME));
    REQUIRE(nullptr != actual);
    actual(op);
}

extern "C" void SALAD_SUBMISSION_RESERVATION_CHECK(
    librados::ObjectOperation *op, const char *name, std::uint8_t comparison,
    const ceph::buffer::list& value)
{
    if (rgw::multipart::metadata_reservation_attribute == std::string_view {name}) {
        ++native.reservation_comparisons;
        CHECK(LIBRADOS_CMPXATTR_OP_EQ == comparison);
        CHECK(value.to_str() == std::string(1, '\1'));
    }
    const auto actual = reinterpret_cast<decltype(&SALAD_SUBMISSION_RESERVATION_CHECK)>(
        ::dlsym(RTLD_NEXT, SALAD_SUBMISSION_RESERVATION_CHECK_NAME));
    REQUIRE(nullptr != actual);
    actual(op, name, comparison, value);
}

extern "C" void SALAD_SUBMISSION_RESERVATION_REMOVE(
    librados::ObjectWriteOperation *op, const char *name)
{
    if (rgw::multipart::metadata_reservation_attribute == std::string_view {name}) {
        ++native.reservation_removals;
    }
    const auto actual = reinterpret_cast<decltype(&SALAD_SUBMISSION_RESERVATION_REMOVE)>(
        ::dlsym(RTLD_NEXT, SALAD_SUBMISSION_RESERVATION_REMOVE_NAME));
    REQUIRE(nullptr != actual);
    actual(op, name);
}

TEST_CASE("FDB prepare rejects unsupported completion before ordinary head submission",
          "[rgw][salad][catalog][prepare][capability]")
{
    int rejected = -EINVAL;
    SECTION("An older CLS module rejects the required profile") {}
    SECTION("An unsupported completion profile is refused") { rejected = -EOPNOTSUPP; }
    for (const bool report_mutation : {false, true}) {
        native_fixture state;
        state.enable_metadata_journal();
        native.actual_completion = true;
        native.foundationdb_catalog = true;
        native.prepare_status = rejected;
        const auto result = state.submit(RGWObjCategory::Main, report_mutation);
        CHECK(rejected == result.status);
        CHECK(rgw::mutation_state::not_committed == result.mutation);
        CHECK((native.required_catalog_replies == std::vector<bool> {true}));
        CHECK((native.prepared_sources == std::vector<bool> {true}));
        CHECK_FALSE(native.body_exists);
        CHECK_FALSE(native.pending);
        CHECK_FALSE(result.cancelled);
        CHECK(0 == native.cancellations);
        CHECK(0 == native.quota_updates);
        CHECK((native.calls == std::vector<std::string> {"prepare"}));
    }
}

TEST_CASE("FDB prepare refusal preserves an existing ordinary head",
          "[rgw][salad][catalog][prepare][capability][delete]")
{
    native_fixture state;
    state.enable_metadata_journal();
    native.actual_completion = true;
    native.foundationdb_catalog = true;
    native.prepare_status = -EINVAL;
    const auto result = state.remove(rgw_obj_key {"ordinary"});
    CHECK(-EINVAL == result.status);
    CHECK(rgw::mutation_state::not_committed == result.mutation);
    CHECK((native.required_catalog_replies == std::vector<bool> {true}));
    CHECK((native.prepared_sources == std::vector<bool> {true}));
    CHECK(native.body_exists);
    CHECK_FALSE(native.pending);
    CHECK_FALSE(result.cancelled);
    CHECK(0 == native.cancellations);
    CHECK(0 == native.quota_updates);
    CHECK((native.calls == std::vector<std::string> {"prepare"}));
}

TEST_CASE("FDB preparation cannot downgrade its profile when source capture is absent",
          "[rgw][salad][catalog][prepare][capability]")
{
    native_fixture state;
    native.actual_completion = true;
    native.foundationdb_catalog = true;
    native.prepare_status = -EINVAL;
    const auto result = state.submit(RGWObjCategory::Main);
    CHECK(-EINVAL == result.status);
    CHECK((native.required_catalog_replies == std::vector<bool> {true}));
    CHECK((native.prepared_sources == std::vector<bool> {false}));
    CHECK_FALSE(native.body_exists);
    CHECK(0 == native.quota_updates);
    CHECK(0 == native.cancellations);
}

TEST_CASE("Ordinary head commits retain pending index work after completion failure",
          "[rgw][salad][head-index][failure]")
{
    for (const int failure : {-EIO, -ESTALE, -EINVAL, -EOPNOTSUPP, -ECANCELED, -EEXIST, -ENOENT,
                             -ETIMEDOUT, -EOVERFLOW}) {
        for (const bool exclusive : {false, true}) {
            for (const bool report_mutation : {false, true}) {
                INFO("failure=" << failure << " exclusive=" << exclusive
                     << " report=" << report_mutation);
                native_fixture state;
                native.publication_status = failure;
                const auto result = state.submit(RGWObjCategory::Main, report_mutation, exclusive);
                CHECK(failure == result.status);
                CHECK(rgw::mutation_state::indeterminate == result.mutation);
                CHECK(native.body_exists);
                CHECK(native.pending);
                CHECK_FALSE(result.cancelled);
                CHECK(0 == native.cancellations);
                CHECK(0 == native.quota_updates);
                CHECK((native.calls == std::vector<std::string> {"prepare", "create", "complete"}));

                const auto outcome = ceph::salad::domain::rgw::mutation_outcome_for(
                    result.mutation, result.status);
                REQUIRE_FALSE(outcome);
                CHECK(failure == outcome.error().code);
                CHECK(rgw::salad::operation::mutation_failure_kind::indeterminate == outcome.error().kind);
            }
        }
    }
}

TEST_CASE("Catalog-bound head commits preserve pending work without an index acknowledgement",
          "[rgw][salad][head-index][catalog][failure]")
{
    for (const bool foundationdb : {false, true}) {
        for (const bool journal : {false, true}) {
            if (foundationdb && !journal) {
                continue;
            }

            for (const int failure : {-EIO, -EEXIST, -ETIMEDOUT, -EOVERFLOW}) {
                INFO("FDB=" << foundationdb << " journal=" << journal << " failure=" << failure);
                native_fixture state;
                if (journal) {
                    state.enable_metadata_journal();
                }

                native.foundationdb_catalog = foundationdb;
                native.rados_catalog = !foundationdb;
                native.actual_completion = true;
                native.publication_status = failure;
                const auto result = state.submit(RGWObjCategory::Main, true, false);
                CHECK(failure == result.status);
                CHECK(rgw::mutation_state::indeterminate == result.mutation);
                CHECK(native.body_exists);
                CHECK(native.pending);
                CHECK_FALSE(result.cancelled);
                CHECK(0 == native.cancellations);
                CHECK(0 == native.quota_updates);
                CHECK((native.prepared_sources == std::vector<bool> {journal}));
                CHECK((native.index_waits == std::vector<bool> {true}));
                CHECK((native.calls == std::vector<std::string> {"prepare", "create", "complete"}));
            }
        }
    }
}

TEST_CASE("Only visible journal completions assemble acknowledged object attributes",
          "[rgw][salad][head-index][metadata-snapshot]")
{
    for (const auto subject : {0, 1, 2}) {
        for (const bool journal : {false, true}) {
            if (2 == subject && !journal) {
                continue;
            }

            for (const auto category : {RGWObjCategory::Main, RGWObjCategory::CloudTiered,
                    RGWObjCategory::MultiMeta, RGWObjCategory::MultiPart, RGWObjCategory::None}) {
                INFO("subject=" << subject << " journal=" << journal
                     << " category=" << static_cast<unsigned>(category));
                native_fixture state;
                native.actual_prepare = true;
                native.rados_catalog = 1 == subject;
                native.foundationdb_catalog = 2 == subject;
                native.publication_status = 0;
                if (journal) {
                    state.enable_metadata_journal();
                }

                const auto result = state.submit(
                    category, true, RGWObjCategory::MultiMeta == category);
                REQUIRE(0 == result.status);
                CHECK(rgw::mutation_state::committed == result.mutation);
                const auto visible = RGWObjCategory::Main == category ||
                    RGWObjCategory::CloudTiered == category;
                if (journal && visible) {
                    CHECK(native.completion_attrs.contains(RGW_ATTR_ID_TAG));
                    CHECK(native.completion_attrs.contains(RGW_ATTR_PG_VER));
                    CHECK(native.completion_attrs.contains(RGW_ATTR_SOURCE_ZONE));
                    CHECK(13 == native.completion_head_bytes);
                    continue;
                }

                CHECK(native.completion_attrs.empty());
                CHECK(0 == native.completion_head_bytes);
            }
        }
    }
}

TEST_CASE("Ordinary asynchronous index admission failure retains the committed head and pending work",
          "[rgw][salad][head-index][admission][failure]")
{
    for (const int failure : {-EIO, -EEXIST, -ETIMEDOUT, -EOVERFLOW}) {
        native_fixture state;
        native.actual_completion = true;
        native.index_admission_status = failure;
        const auto result = state.submit(RGWObjCategory::Main, true, false);
        CHECK(failure == result.status);
        CHECK(rgw::mutation_state::indeterminate == result.mutation);
        CHECK(native.body_exists);
        CHECK(native.pending);
        CHECK_FALSE(result.cancelled);
        CHECK(0 == native.cancellations);
        CHECK(0 == native.quota_updates);
        CHECK((native.index_waits == std::vector<bool> {false}));
        CHECK((native.calls == std::vector<std::string> {"prepare", "create", "complete"}));
    }
}
